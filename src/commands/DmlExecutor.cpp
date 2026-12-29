// ============================================================================
#include "expression/ArrayDatumInput.h"
#include "expression/ArrayUpdate.h"
// DML AST Executor — Phase 4 Wave 0.4
// ============================================================================

#include "commands/DmlExecutor.h"
#include "catalog/RelationSearchPath.h"

#include "access/BPTree.h"
#include "access/HashIndex.h"
#include "access/PrimaryKeyIndex.h"
#include "catalog/catalog.h"
#include "catalog/InlineUniqueNames.h"
#include "catalog/KeyName.h"
#include "catalog/CatalogService.h"
#include "catalog/type_registry.h"
#include "commands/TableManage.h"
#include "commands/PartialBtreePredicate.h"
#include "commands/TriggerTransitionScope.h"
#include "commands/StoredRecordArrayPoint.h"
#include "commands/StoredRowNull.h"
#include "commands/StoredDomainColumn.h"
#include "commands/ViewWriteShape.h"
#include "common/BooleanCodec.h"
#include "common/DbError.h"
#include "common/UniqueViolation.h"
#include "common/Config.h"
#include "common/IntegerTextCodec.h"
#include "common/SqlSyntax.h"
#include "expression/ExprEvaluator.h"
#include "expression/IdentityValue.h"
#include "expression/RecordFieldUpdate.h"
#include "expression/ArrayUpdate.h"
#include "expression/StoredRegtypeValue.h"
#include "expression/assignment_input.h"
#include "expression/expr_helper.h"
#include "expression/prepared_query_execution.h"
#include "executor/ExecutionPlan.h"
#include "executor/PreparedTableSource.h"
#include "executor/CompositeKeyLookup.h"
#include "parser/parser.h"
#include "parser/MergeActionSyntax.h"
#include "parser/UpdateAssignmentTarget.h"
#include "process/RuntimeStats.h"
#include "permissions.h"
#include "storage/StoredIntegerField.h"
#include "types/bit_string.h"
#include "types/numeric.h"
#include "utils/interval.h"
#include "utils/interval_type.h"
#include "utils/numeric_type.h"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <charconv>
#include <functional>
#include <iostream>
#include <iterator>
#include <map>
#include <limits>
#include <numeric>
#include <optional>
#include <sstream>
#include <set>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <variant>

extern dbms::StorageEngine g_engine;
extern dbms::Config g_config;

namespace dbms {

namespace {
thread_local DmlResult g_lastDmlResult;
thread_local bool typedResultCapture = false;
thread_local bool typedExplicitReceiver = false;
}
bool typedResultCaptureRequested() noexcept { return typedResultCapture; }
bool typedResultCaptureExplicitReceiver() noexcept { return typedExplicitReceiver; }
ScopedTypedResultCapture::ScopedTypedResultCapture(bool enabled, bool explicitReceiver) noexcept
    : previous_(typedResultCapture),previousExplicit_(typedExplicitReceiver) {
    typedResultCapture=enabled;typedExplicitReceiver=enabled && explicitReceiver;
}
ScopedTypedResultCapture::~ScopedTypedResultCapture() {
    typedResultCapture=previous_;typedExplicitReceiver=previousExplicit_;
}

void publishLastDmlResult(DmlResult result) {
    g_lastDmlResult = std::move(result);
}

DmlResult takeLastDmlResult() {
    DmlResult result = std::move(g_lastDmlResult);
    g_lastDmlResult = {};
    return result;
}

void clearLastDmlResult() {
    g_lastDmlResult = {};
}

namespace {

std::string canonicalSetType(std::string type) {
    const size_t modifier = type.find('(');
    if (modifier != std::string::npos) type.resize(modifier);
    while (!type.empty() && std::isspace(static_cast<unsigned char>(type.back())))
        type.pop_back();
    size_t start = 0;
    while (start < type.size() &&
           std::isspace(static_cast<unsigned char>(type[start]))) ++start;
    if (start != 0) type.erase(0, start);
    const std::string normalized =
        TypeRegistry::instance().normalizeTypeName(type);
    if (!normalized.empty()) return normalized;
    std::transform(type.begin(), type.end(), type.begin(), [](unsigned char c) {
        return static_cast<char>(std::tolower(c));
    });
    return type;
}

int setNumericRank(const std::string& type) {
    if (type == "smallint") return 0;
    if (type == "integer") return 1;
    if (type == "bigint") return 2;
    if (type == "numeric") return 3;
    if (type == "real") return 4;
    if (type == "double precision") return 5;
    return -1;
}

bool resolveSetType(const std::string& leftType,
                    const std::string& rightType,
                    std::string& result) {
    const std::string left = canonicalSetType(leftType);
    const std::string right = canonicalSetType(rightType);
    if (left.empty() || right.empty()) return false;
    if (left == "unknown") {
        result = right == "unknown" ? "text" : right;
        return true;
    }
    if (right == "unknown" || left == right) {
        result = left;
        return true;
    }

    if (left == "name" || right == "name") {
        const std::string& other = left == "name" ? right : left;
        const auto* otherEntry = TypeRegistry::instance().findType(other);
        if (other == "name" ||
            (otherEntry && otherEntry->category == TypeCategory::String)) {
            result = "text";
            return true;
        }
        return false;
    }

    const auto* leftEntry = TypeRegistry::instance().findType(left);
    const auto* rightEntry = TypeRegistry::instance().findType(right);
    if (!leftEntry || !rightEntry ||
        leftEntry->category != rightEntry->category) return false;

    if (leftEntry->category == TypeCategory::Numeric) {
        const int leftRank = setNumericRank(left);
        const int rightRank = setNumericRank(right);
        if (leftRank < 0 || rightRank < 0) return false;
        result = leftRank >= rightRank ? left : right;
        return true;
    }
    if (leftEntry->category == TypeCategory::String) {
        if (left == "text" || right == "text" || left == "name" || right == "name")
            result = "text";
        else if (left == "character varying" || right == "character varying")
            result = "character varying";
        else
            result = left;
        return true;
    }
    if (leftEntry->category == TypeCategory::DateTime) {
        const bool leftTimestamp = left == "date" || left == "timestamp" ||
                                   left == "timestamptz";
        const bool rightTimestamp = right == "date" || right == "timestamp" ||
                                    right == "timestamptz";
        if (leftTimestamp && rightTimestamp) {
            if (left == "timestamptz" || right == "timestamptz")
                result = "timestamptz";
            else if (left == "timestamp" || right == "timestamp")
                result = "timestamp";
            else
                result = "date";
            return true;
        }
        const bool leftTime = left == "time" || left == "timetz";
        const bool rightTime = right == "time" || right == "timetz";
        if (leftTime && rightTime) {
            result = left == "timetz" || right == "timetz" ? "timetz" : "time";
            return true;
        }
    }
    return false;
}

bool validateStructuredSetInput(const DmlResult& input,
                                StructuredSetError& error) {
    const size_t width = input.columns.size();
    if (!input.available || input.metadataOnly || width == 0 ||
        input.columnTypes.size() != width ||
        input.rows.size() != input.nulls.size()) {
        error = {"0A000", "set operation operand did not publish a complete structured result"};
        return false;
    }
    for (size_t row = 0; row < input.rows.size(); ++row) {
        if (input.rows[row].size() != width || input.nulls[row].size() != width) {
            error = {"0A000", "set operation operand has inconsistent row metadata"};
            return false;
        }
    }
    return true;
}

std::string quoteSetLiteral(const std::string& value) {
    std::string quoted = "'";
    quoted.reserve(value.size() + 2);
    for (char c : value) {
        if (c == '\'') quoted += "''";
        else quoted += c;
    }
    quoted += '\'';
    return quoted;
}

bool coerceSetRows(const DmlResult& input,
                   const std::vector<std::string>& resultTypes,
                   const std::string& database, const std::string& username,
                   std::vector<std::vector<std::string>>& rows,
                   std::vector<std::vector<bool>>& nulls,
                   StructuredSetError& error) {
    rows = input.rows;
    nulls = input.nulls;
    for (size_t row = 0; row < rows.size(); ++row) {
        for (size_t column = 0; column < resultTypes.size(); ++column) {
            if (nulls[row][column]) {
                rows[row][column].clear();
                continue;
            }
            const std::string sourceType = canonicalSetType(input.columnTypes[column]);
            const std::string& targetType = resultTypes[column];
            if (sourceType == targetType ||
                (TypeRegistry::instance().findType(sourceType) &&
                 TypeRegistry::instance().findType(targetType) &&
                 TypeRegistry::instance().findType(sourceType)->category == TypeCategory::String &&
                 TypeRegistry::instance().findType(targetType)->category == TypeCategory::String)) {
                continue;
            }
            const ExprEvalResult evaluated = ExprHelper::evalString(
                "CAST(" + quoteSetLiteral(rows[row][column]) + " AS " +
                    targetType + ")",
                {}, {}, database, username);
            if (!evaluated.ok || evaluated.isNull ||
                canonicalSetType(evaluated.typeName) != targetType) {
                error = {"0A000", "set operation type coercion is not supported"};
                return false;
            }
            rows[row][column] = evaluated.value;
        }
    }
    return true;
}

std::string structuredSetRowKey(const std::vector<std::string>& row,
                                const std::vector<bool>& nulls,
                                const std::vector<std::string>& columnTypes) {
    std::string key;
    for (size_t column = 0; column < row.size(); ++column) {
        if (nulls[column]) {
            key += "N;";
        } else {
            std::string value = row[column];
            if (columnTypes[column] == "numeric") {
                // NUMERIC output retains its display scale, but set equality
                // compares values: 1.0 and 1.00 must have the same key.
                try {
                    value = Numeric(value).toString();
                    if (value.find('.') != std::string::npos) {
                        while (!value.empty() && value.back() == '0')
                            value.pop_back();
                        if (!value.empty() && value.back() == '.')
                            value.pop_back();
                    }
                } catch (const std::exception&) {
                    // Keep the original value if a malformed typed row slips
                    // through; this path must not change its displayed value.
                }
            }
            key += "V" + std::to_string(value.size()) + ":" + value + ";";
        }
    }
    return key;
}

} // namespace

bool combineStructuredSetResults(
    const DmlResult& left, const DmlResult& right,
    StructuredSetOperation operation, bool all,
    const std::string& database, const std::string& username,
    DmlResult& output, StructuredSetError& error) {
    output = {};
    error = {};
    if (!validateStructuredSetInput(left, error) ||
        !validateStructuredSetInput(right, error)) return false;
    if (left.columns.size() != right.columns.size()) {
        error = {"42601", "each set operation query must have the same number of columns"};
        return false;
    }

    std::vector<std::string> resultTypes(left.columns.size());
    for (size_t column = 0; column < resultTypes.size(); ++column) {
        if (!resolveSetType(left.columnTypes[column], right.columnTypes[column],
                            resultTypes[column])) {
            error = {"42804", "set operation types " +
                       canonicalSetType(left.columnTypes[column]) + " and " +
                       canonicalSetType(right.columnTypes[column]) +
                       " cannot be matched"};
            return false;
        }
    }

    std::vector<std::vector<std::string>> leftRows;
    std::vector<std::vector<bool>> leftNulls;
    std::vector<std::vector<std::string>> rightRows;
    std::vector<std::vector<bool>> rightNulls;
    if (!coerceSetRows(left, resultTypes, database, username,
                       leftRows, leftNulls, error) ||
        !coerceSetRows(right, resultTypes, database, username,
                       rightRows, rightNulls, error)) return false;

    output.available = true;
    output.columns = left.columns;
    output.columnTypes = std::move(resultTypes);
    auto append = [&](std::vector<std::string> row,
                      std::vector<bool> rowNulls) {
        output.rows.push_back(std::move(row));
        output.nulls.push_back(std::move(rowNulls));
    };

    if (operation == StructuredSetOperation::Union) {
        if (all) {
            for (size_t i = 0; i < leftRows.size(); ++i)
                append(std::move(leftRows[i]), std::move(leftNulls[i]));
            for (size_t i = 0; i < rightRows.size(); ++i)
                append(std::move(rightRows[i]), std::move(rightNulls[i]));
        } else {
            std::set<std::string> seen;
            auto appendDistinct = [&](std::vector<std::vector<std::string>>& rows,
                                      std::vector<std::vector<bool>>& nulls) {
                for (size_t i = 0; i < rows.size(); ++i) {
                    if (seen.insert(structuredSetRowKey(
                            rows[i], nulls[i], output.columnTypes)).second)
                        append(std::move(rows[i]), std::move(nulls[i]));
                }
            };
            appendDistinct(leftRows, leftNulls);
            appendDistinct(rightRows, rightNulls);
        }
    } else {
        std::map<std::string, size_t> rightCounts;
        for (size_t i = 0; i < rightRows.size(); ++i)
            ++rightCounts[structuredSetRowKey(
                rightRows[i], rightNulls[i], output.columnTypes)];
        std::set<std::string> emitted;
        for (size_t i = 0; i < leftRows.size(); ++i) {
            const std::string key = structuredSetRowKey(
                leftRows[i], leftNulls[i], output.columnTypes);
            auto found = rightCounts.find(key);
            const size_t available = found == rightCounts.end() ? 0 : found->second;
            if (operation == StructuredSetOperation::Intersect) {
                if (available == 0) continue;
                if (all) {
                    append(std::move(leftRows[i]), std::move(leftNulls[i]));
                    --found->second;
                } else if (emitted.insert(key).second) {
                    append(std::move(leftRows[i]), std::move(leftNulls[i]));
                }
            } else if (available > 0) {
                if (all) --found->second;
            } else if (all || emitted.insert(key).second) {
                append(std::move(leftRows[i]), std::move(leftNulls[i]));
            }
        }
    }
    output.commandTag = "SELECT " + std::to_string(output.rows.size());
    return true;
}

namespace {

using SqlCell = StorageEngine::SqlCell;
using SqlRow = StorageEngine::SqlRow;

// Preserve actual array values through the text-based storage boundary.
// Numeric assignment uses the source element type (e.g. numeric -> int
// rounds, whereas an unknown string containing a fraction is invalid).
void prepareDomainElements(ExprValue& value, const Column& target, const std::string& database) {
    if (!stored_domain::hasDomainElements(target) || value.isNull || !value.compound ||
        !value.compound->arrayElements) return;
    const auto& declaration = value.compound->type;
    if (declaration && declaration->arrayElement &&
        declaration->arrayElement->qualifiedScalarName == stored_domain::name(target)) return;
    const auto source = common_type_detail::canonical(value.typeName);
    if (!common_type_detail::array(source)) return;
    auto element = source.substr(0, source.size() - 2);
    if (declaration && declaration->arrayElement)
        element = compound_value_detail::storageElementType(ExprValue{}, *declaration->arrayElement);
    if (element == stored_domain::name(target)) return;
    const auto base = common_type_detail::canonical(target.dataType);
    if (base == element || common_type_detail::numericRank(base) == 0) return;
    if (common_type_detail::numericRank(element) == 0)
        throw DbError("42804", "incompatible array element type for column " + target.dataName);
    ExprEvaluator converter;
    converter.setCurrentDB(database);
    converter.bindScalarFunctions(nullptr, &g_engine);
    value = converter.convertArrayDomainBase(base + "[]", value);
}

const std::string& structuredNullValue() {
    // Internal-only marker used by structured DML row snapshots. SQL text
    // cannot contain a zero byte, so this distinguishes NULL from both the
    // empty string and the ordinary text value "NULL" without leaking into
    // storage APIs.
    static const std::string marker("\0DBMS_STRUCTURED_NULL", 21);
    return marker;
}

bool isStructuredNull(const std::string& value) {
    return value == structuredNullValue();
}

std::map<std::string, std::string> logicalValues(const SqlRow& row) {
    std::map<std::string, std::string> values;
    for (const auto& [column, value] : row) {
        values[column] = value.value_or(structuredNullValue());
    }
    return values;
}

class DmlStatementScope {
public:
    DmlStatementScope(StorageEngine& engine, const std::string& database)
        : engine_(engine) {
        if (!engine_.inTransaction()) {
            ready_ = engine_.beginTransaction(database) == DBStatus::OK;
            ownsTransaction_ = ready_;
            return;
        }

        static std::atomic<uint64_t> sequence{0};
        savepointName_ = "__dbms_dml_statement_" +
            std::to_string(sequence.fetch_add(1));
        hasSavepoint_ =
            engine_.createStatementSavepoint(savepointName_) == DBStatus::OK;
        // Snapshot-backed DDL cannot currently create a savepoint. DML may
        // still proceed, but a later error must roll back the transaction
        // rather than leave a partially applied statement.
        ready_ = true;
        rollbackWholeTransaction_ = !hasSavepoint_;
    }

    DmlStatementScope(const DmlStatementScope&) = delete;
    DmlStatementScope& operator=(const DmlStatementScope&) = delete;

    ~DmlStatementScope() {
        if (!completed_) rollback();
    }

    bool ready() const { return ready_; }

    bool finish() {
        if (!ready_ || completed_) return ready_ && completed_;
        DBStatus status = DBStatus::OK;
        if (ownsTransaction_) {
            status = engine_.commitTransaction();
        } else if (hasSavepoint_) {
            status = engine_.releaseSavepoint(savepointName_);
        }
        if (status == DBStatus::OK) {
            completed_ = true;
            return true;
        }
        rollback();
        completed_ = true;
        return false;
    }

private:
    void rollback() {
        if (!ready_ || !engine_.inTransaction()) return;
        if (ownsTransaction_ || rollbackWholeTransaction_) {
            (void)engine_.rollbackTransaction();
            return;
        }
        const DBStatus rollbackStatus =
            engine_.rollbackToSavepoint(savepointName_);
        if (rollbackStatus == DBStatus::OK) {
            (void)engine_.releaseSavepoint(savepointName_);
        } else if (engine_.inTransaction()) {
            (void)engine_.rollbackTransaction();
        }
    }

    StorageEngine& engine_;
    std::string savepointName_;
    bool ready_ = false;
    bool ownsTransaction_ = false;
    bool hasSavepoint_ = false;
    bool rollbackWholeTransaction_ = false;
    bool completed_ = false;
};

std::string lower(std::string value) {
    std::transform(value.begin(), value.end(), value.begin(), [](unsigned char c) {
        return static_cast<char>(std::tolower(c));
    });
    return value;
}

std::string identifier(std::string value) {
    std::string decoded;
    decoded.reserve(value.size());
    bool quoted = false;
    for (size_t i = 0; i < value.size(); ++i) {
        const char c = value[i];
        if (c == '"') {
            if (quoted && i + 1 < value.size() && value[i + 1] == '"') {
                decoded += '"';
                ++i;
            } else {
                quoted = !quoted;
            }
            continue;
        }
        decoded += quoted
            ? c
            : static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    return quoted ? lower(value) : decoded;
}

bool isTempTable(const Session& s, const std::string& name) {
    return s.tempTables.count(name) != 0 || s.transientTempTables.count(name) != 0;
}

bool checkDatabase(const Session& s) {
    if (s.currentDB == "information_schema") return true;
    if (!g_engine.databaseExists(s.currentDB)) {
        std::cout << "Invalid Database name:" << s.currentDB << std::endl;
        return false;
    }
    return true;
}

std::string resolveTable(Session& s, const std::string& name,
                         bool foldUnquoted = false,
                         bool* viewTarget = nullptr,
                         bool* materializedTarget = nullptr,
                         bool writeTarget = false) {
    if (viewTarget) *viewTarget = false;
    if (materializedTarget) *materializedTarget = false;
    const auto temporaryPhysicalName = [&](const std::string& table) {
        const std::string physical = tempTablePrefix(s, table);
        g_engine.noteTemporaryRelationAccess(s.currentDB, physical);
        if (viewTarget) *viewTarget = g_engine.viewExists(s.currentDB, physical);
        return physical;
    };
    CatalogManager::QualifiedName qualified;
    if (!CatalogManager::parseQualifiedName(name, qualified,
                                            foldUnquoted)) return name;
    const bool checkCatalogTarget = writeTarget &&
        (qualified.name == "pg_type" || qualified.name == "pg_cast" || qualified.name == "pg_description");
    if (!qualified.schema.empty()) {
        const std::string& schema = qualified.schema;
        const std::string& table = qualified.name;
        if (checkCatalogTarget) requireWritableBuiltinRelation(schema, table);
        const bool temporary = schema == "pg_temp" ||
            (schema.rfind("pg_temp_", 0) == 0 &&
             (!checkCatalogTarget || schema == sessionTempSchemaName(s)));
        if (temporary && isTempTable(s, table)) {
            return temporaryPhysicalName(table);
        }
        if (g_engine.schemaExists(s.currentDB, schema)) {
            std::string physical = schema == "public"
                ? table : schema + "__" + table;
            // CREATE VIEW's metadata uses logical schema.name, unlike heap
            // tables' schema__name. Resolve that real identity before the
            // physical-table spelling, including quoted relation names.
            const std::string viewName = schema == "public"
                ? table : schema + "." + table;
            if (g_engine.viewExists(s.currentDB, viewName)) {
                if (viewTarget) *viewTarget = true;
                return viewName;
            }
            if (const auto materialized = g_engine.resolveMaterializedView(
                    s.currentDB, schema, table)) {
                if (materializedTarget) *materializedTarget = true;
                if (viewTarget) {
                    *viewTarget = true;
                    return materialized->backingTable;
                }
                if (!materialized->populated) {
                    throw DbError(
                        "55000", "materialized view \"" + schema + "." +
                                     table + "\" has not been populated");
                }
                return materialized->backingTable;
            }
            const std::string legacyPublic = "public__" + table;
            if (schema == "public" &&
                !g_engine.tableExists(s.currentDB, physical) &&
                !g_engine.viewExists(s.currentDB, physical) &&
                !g_engine.isMaterializedView(s.currentDB, physical) &&
                (g_engine.tableExists(s.currentDB, legacyPublic) ||
                 g_engine.viewExists(s.currentDB, legacyPublic) ||
                 g_engine.isMaterializedView(s.currentDB, legacyPublic))) {
                physical = legacyPublic;
            }
            if (g_engine.isMaterializedView(s.currentDB, physical)) {
                if (materializedTarget) *materializedTarget = true;
                if (viewTarget) *viewTarget = true;
                return StorageEngine::materializedViewPrefix(physical);
            }
            if (viewTarget) *viewTarget = g_engine.viewExists(s.currentDB, physical);
            return physical;
        }
        return name;
    }
    const std::string& table = qualified.name;
    std::vector<std::string> entries;
    if (checkCatalogTarget) {
        entries = effectiveRelationSearchPath(&s);
    } else {
        std::string canonical;
        if (!parseSessionSearchPath(s.searchPath, entries, canonical)) entries = {"public"};
    }
    const std::string temporarySchema = sessionTempSchemaName(s);
    const bool explicitTemporary = checkCatalogTarget || std::any_of(entries.begin(), entries.end(),
        [&](const std::string& entry) {
            const auto schema = expandSessionSearchPathEntry(entry, s.username);
            return schema == "pg_temp" || schema == temporarySchema;
        });
    // The implicit TEMP namespace is first only when it was not explicitly
    // positioned in search_path. Keep target selection and the writer aligned.
    if (!explicitTemporary && isTempTable(s, table))
        return temporaryPhysicalName(table);
    std::string firstCandidate;
    for (const auto& rawSchema : entries) {
        const std::string schema = checkCatalogTarget ? rawSchema :
            expandSessionSearchPathEntry(rawSchema, s.username);
        if (checkCatalogTarget) requireWritableBuiltinRelation(schema, table);
        if (schema == "pg_temp" || schema == temporarySchema) {
            if (isTempTable(s, table)) return temporaryPhysicalName(table);
            continue;
        }
        if (schema == "pg_catalog" || schema == "pg_temp" ||
            schema.rfind("pg_temp_", 0) == 0 ||
            !g_engine.schemaExists(s.currentDB, schema)) {
            continue;
        }
        std::string physical = schema == "public"
            ? table : schema + "__" + table;
        const std::string viewName = schema == "public"
            ? table : schema + "." + table;
        if (g_engine.viewExists(s.currentDB, viewName)) {
            if (viewTarget) *viewTarget = true;
            return viewName;
        }
        if (const auto materialized = g_engine.resolveMaterializedView(
                s.currentDB, schema, table)) {
            if (materializedTarget) *materializedTarget = true;
            if (viewTarget) {
                *viewTarget = true;
                return materialized->backingTable;
            }
            if (!materialized->populated) {
                throw DbError(
                    "55000", "materialized view \"" + schema + "." +
                                 table + "\" has not been populated");
            }
            return materialized->backingTable;
        }
        const std::string legacyPublic = "public__" + table;
        if (schema == "public" &&
            !g_engine.tableExists(s.currentDB, physical) &&
            !g_engine.viewExists(s.currentDB, physical) &&
            !g_engine.isMaterializedView(s.currentDB, physical) &&
            (g_engine.tableExists(s.currentDB, legacyPublic) ||
             g_engine.viewExists(s.currentDB, legacyPublic) ||
             g_engine.isMaterializedView(s.currentDB, legacyPublic))) {
            physical = legacyPublic;
        }
        if (firstCandidate.empty()) firstCandidate = physical;
        if (g_engine.isMaterializedView(s.currentDB, physical)) {
            if (materializedTarget) *materializedTarget = true;
            if (viewTarget) *viewTarget = true;
            return StorageEngine::materializedViewPrefix(physical);
        }
        if (g_engine.tableExists(s.currentDB, physical) ||
            g_engine.viewExists(s.currentDB, physical)) {
            if (viewTarget) *viewTarget = g_engine.viewExists(s.currentDB, physical);
            return physical;
        }
    }
    return firstCandidate.empty() ? table : firstCandidate;
}

// Classify the same resolved physical target used by the legacy writer,
// not the spelling of a qualified name or the mere existence of a TEMP peer.
// The registry also owns native transient tables, which need not have a
// persistent catalog row. Do not change the separate ACL helper's contract.
std::optional<std::string> ownedTemporaryWriteName(Session& session, const std::string& spelling) {
    CatalogManager::QualifiedName name;
    if (!CatalogManager::parseQualifiedName(spelling, name, true) ||
        !isTempTable(session, name.name)) return std::nullopt;
    if (!name.schema.empty() && name.schema != "pg_temp" &&
        name.schema != sessionTempSchemaName(session)) return std::nullopt;
    return tempTablePrefix(session, name.name);
}

bool readOnlyTargetIsTemporary(Session& session, const std::string& spelling) {
    const auto temporary = ownedTemporaryWriteName(session, spelling);
    if (!temporary) return false;
    bool view = false, materialized = false;
    const auto physical = resolveTable(session, spelling, true, &view, &materialized);
    return physical == *temporary;
}

bool checkInsertTablePermission(Session& s, const std::string& table, bool physical = false) {
    if (sessionIsAdmin(s) || (!physical && isTempTable(s, table))) return true;
    if (g_engine.hasPermission(s.currentDB, table, effectiveSessionRole(s),
                               StorageEngine::TablePrivilege::Insert)) {
        return true;
    }
    for (const auto& permission : g_engine.getUserPermissions(
             s.currentDB, table, effectiveSessionRole(s))) {
        if (permission == "insert" || permission == "all") return true;
    }
    std::cout << "permission denied on table " << table << " (SQLSTATE 42501)" << std::endl;
    return false;
}

bool isDefaultValue(const ExprPtr& expr) {
    const auto* literal = expr ? dynamic_cast<const LiteralExpr*>(expr.get()) : nullptr;
    return literal && lower(literal->value) == "default";
}

bool supportsConflict(const InsertStmt& stmt) {
    const std::string action = lower(stmt.conflictAction);
    const bool hasArbiter = !stmt.conflictTarget.empty() ||
        !stmt.conflictConstraint.empty();
    // DO NOTHING may omit the target. DO UPDATE requires an inferred key or
    // a named constraint and an input this bridge can materialize.
    if (action.empty()) return true;
    if (action == "do nothing") {
        if (!hasArbiter) return !stmt.conflictWhere;
        return !stmt.conflictWhere &&
               (stmt.defaultValues || stmt.selectSource != nullptr || !stmt.values.empty());
    }
    return action == "do update" && hasArbiter &&
           ((stmt.defaultValues && stmt.conflictTargetPredicate) ||
            stmt.selectSource != nullptr || !stmt.values.empty());
}

bool supportsInsert(const InsertStmt& stmt) {
    // The bridge owns ordinary VALUES inserts, simple single-table SELECT
    // sources, column-projection RETURNING, and narrow conflict actions.
    // Every feature outside this contract remains on the established
    // implementation until its AST semantics are migrated.
    const std::string identityOverride = lower(stmt.override_);
    return !stmt.tableName.empty() &&
           supportsConflict(stmt) &&
           (identityOverride.empty() || identityOverride == "system" ||
            identityOverride == "user") &&
           (stmt.defaultValues || !stmt.values.empty() || stmt.selectSource != nullptr);
}

bool checkInsertColumns(Session& s, const std::string& table,
                        const std::vector<std::string>& columns, bool physical = false) {
    if (sessionIsAdmin(s) || (!physical && isTempTable(s, table))) return true;
    if (!g_engine.hasColumnPermission(s.currentDB, table, effectiveSessionRole(s),
                                      StorageEngine::TablePrivilege::Insert,
                                      columns)) {
        std::cout << "permission denied: INSERT on restricted columns of table "
                  << table << " (SQLSTATE 42501)" << std::endl;
        return false;
    }
    return true;
}

bool evaluateValue(const ExprPtr& expr, const std::string& currentDB,
                   SqlCell& value, const std::string& assignmentType = {});
ExprValue coerceEvaluatedAssignment(ExprValue value, const std::string& assignmentType,
                                    const std::string& currentDB);
bool evaluateValue(const ExprPtr& expr, const std::string& currentDB,
                   std::string& value);
bool referencesColumn(const Expr* expr);

bool findTableColumn(const TableSchema& table, const std::string& column) {
    // Callers already pass the canonical column identity. Folding it again
    // would make a quoted uppercase target resolve to a different SQL name.
    for (size_t i = 0; i < table.len(); ++i) {
        if (table.cols[i].dataName == column) return true;
    }
    return false;
}

std::string columnAssignmentType(const TableSchema& table, const std::string& column) {
    for (size_t i=0;i<table.len();++i)
        if (table.cols[i].dataName==column) return table.cols[i].dataType;
    return {};
}

// Storage's public primitive API deliberately reports INVALID_VALUE. SQL
// input errors retain the pure parser's structured classification instead of
// converting that status (or parsing a rendered diagnostic) after mutation.
std::string targetInputState(const TableSchema& table,
                             const std::string& column,
                             const SqlCell& value) {
    if (!value) return {};
    for (size_t i = 0; i < table.len(); ++i) {
        const auto& target = table.cols[i];
        if (target.dataName != column) continue;
        if (!target.isArray && !target.enumValues.empty()) {
            return std::find(target.enumValues.begin(), target.enumValues.end(), *value)
                == target.enumValues.end() ? "22P02" : "";
        }
        const auto targetType = canonicalSetType(target.dataType);
        if (!target.isArray && (targetType == "bit" || targetType == "bit varying")) {
            std::string bits;
            if (!decodeBitStringInput(*value, bits)) return "22P02";
            if (targetType == "bit" && bits.size() != target.dsize) return "22026";
            if (targetType == "bit varying" && bits.size() > target.dsize) return "22001";
            return {};
        }
        if ((!target.isArray && targetType == "interval") || targetType == "numeric") {
            try {
                CastExpr cast;
                cast.typeName = targetType + std::string(target.isArray ? "[]" : "");
                cast.typeMods = targetType == "numeric" ? numeric_type_detail::unpack(target.typeMod)
                                                       : interval_type_detail::unpack(target.typeMod);
                auto parameter = std::make_unique<ParameterExpr>();
                parameter->origin = ParameterOrigin::RuntimeCell;
                parameter->declaredType = "unknown";
                cast.operand = std::move(parameter);
                RowContext context;
                context.setParameters({ExprValue("unknown", *value, false)});
                ExprEvaluator evaluator;
                (void)evaluator.eval(&cast, context);
                return {};
            } catch (const DbError& error) { return error.sqlState(); }
        }
        break;
    }
    return {};
}

[[noreturn]] void rejectTargetInput(const std::string& state) {
    if (state == "22026") throw DbError(state, "bit string length does not match type bit");
    if (state == "22001") throw DbError(state, "bit string too long for type bit varying");
    if (state == "22003") throw DbError(state, "numeric field overflow");
    if (state == "22P02") throw DbError(state, "invalid input syntax for target column");
    throw DbError(state, state == "22007"
        ? "invalid input syntax for type interval" : "interval value out of range");
}

void validateTargetInputs(const TableSchema& table, const SqlRow& values) {
    for (const auto& value : values) {
        const auto state = targetInputState(table, value.first, value.second);
        if (!state.empty()) rejectTargetInput(state);
    }
}

// INSERT transforms and coerces each complete VALUES row in source order.
// A later row's unresolved name must not supersede an earlier row's invalid
// target input, but all siblings in the failing row still bind first. Keep
// original bytes rather than rendering/reparsing canonical expression names.
std::string insertValuesPrefix(const std::string& sql, size_t rowIndex,
                               size_t expectedRows) {
    SQLParser parser;
    const auto parsed = parser.parseForBinding(sql);
    const auto* insert = dynamic_cast<const InsertStmt*>(parsed.stmt.get());
    if (!parsed.success)
        throw DbError("42601", parsed.error.empty() ? "invalid INSERT syntax" : parsed.error);
    if (!insert || insert->values.size() != expectedRows || rowIndex >= expectedRows)
        throw DbError("XX000", "INSERT VALUES provenance does not match the original statement");
    const auto keyword = findTopLevelSqlKeyword(sql, "values");
    if (keyword == std::string::npos)
        throw DbError("XX000", "INSERT VALUES has no original grammar boundary");
    const auto protectedBytes = sqlProtectedBytes(sql);
    size_t position = keyword + 6;
    for (size_t index = 0; index <= rowIndex; ++index) {
        position = skipLeadingSqlTrivia(sql, position);
        if (position == std::string::npos || position >= sql.size() || sql[position] != '(')
            throw DbError("XX000", "INSERT VALUES has an invalid row boundary");
        const size_t begin = position;
        size_t depth = 0;
        for (; position < sql.size(); ++position) {
            if (protectedBytes[position]) continue;
            if (sql[position] == '(') ++depth;
            else if (sql[position] == ')' && --depth == 0) break;
        }
        if (position == sql.size())
            throw DbError("XX000", "INSERT VALUES has no closing row boundary");
        // The strict AST and protected grammar must agree on every known
        // expression span; parenthesized expressions need not span brackets.
        for (const auto& expression : insert->values[index]) {
            if (expression && expression->sourceBegin != std::string::npos &&
                (expression->sourceBegin <= begin || expression->sourceEnd > position ||
                 expression->sourceEnd <= expression->sourceBegin))
                throw DbError("XX000", "INSERT VALUES expression escaped its original row");
        }
        ++position;
        if (index == rowIndex) return sql.substr(0, position);
        position = skipLeadingSqlTrivia(sql, position);
        if (position == std::string::npos || position >= sql.size() || sql[position] != ',')
            throw DbError("XX000", "INSERT VALUES has no row separator");
        ++position;
    }
    throw DbError("XX000", "INSERT VALUES has no requested row");
}

// Conflict expressions are evaluated once for each conflicting input row.
// SET expressions require the explicit EXCLUDED namespace; WHERE expressions
// additionally opt into the target row through the target table name or an
// unqualified column reference.
bool validateConflictExpression(const Expr* expr, const TableSchema& table,
                                ExprEvaluator& evaluator,
                                std::set<std::string>& sourceColumns,
                                const std::string& targetTable = {}) {
    if (!expr) return false;
    if (const auto* literal = dynamic_cast<const LiteralExpr*>(expr)) {
        return lower(literal->value) != "default";
    }
    if (const auto* ref = dynamic_cast<const ColumnRefExpr*>(expr)) {
        if (!ref->schema.empty()) return false;
        const std::string& sourceColumn = ref->column;
        if (!findTableColumn(table, sourceColumn)) return false;
        if (lower(ref->table) == "excluded") {
            sourceColumns.insert(sourceColumn);
            return true;
        }
        if (targetTable.empty() ||
            (!ref->table.empty() && identifier(ref->table) != identifier(targetTable))) {
            return false;
        }
        return true;
    }
    if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(expr)) {
        static const std::set<std::string> supported = {
            "+", "-", "not", "is null", "is not null",
            "is true", "is not true", "is false", "is not false"
        };
        return supported.count(lower(unary->op)) != 0 &&
               validateConflictExpression(unary->operand.get(), table,
                                           evaluator, sourceColumns, targetTable);
    }
    if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(expr)) {
        static const std::set<std::string> supported = {
            "and", "or", "=", "<>", "!=", "<", ">", "<=", ">=",
            "+", "-", "*", "/", "%", "^", "||", "like", "not like",
            "ilike", "not ilike", "similar to", "not similar to", "in", "::"
        };
        return supported.count(lower(binary->op)) != 0 &&
               validateConflictExpression(binary->left.get(), table,
                                           evaluator, sourceColumns, targetTable) &&
               validateConflictExpression(binary->right.get(), table,
                                           evaluator, sourceColumns, targetTable);
    }
    if (const auto* call = dynamic_cast<const FunctionCallExpr*>(expr)) {
        if (identity_value_detail::bound(call)) {
            identity_value_detail::validate(*call);
            return true;
        }
        if (!evaluator.hasFunction(call->funcName) || call->distinct || call->filter ||
            call->hasOver || !call->namedArgs.empty() || !call->orderBy.empty() || !call->aggregateOrderKeys.empty()) {
            return false;
        }
        for (const auto& arg : call->args) {
            if (!validateConflictExpression(arg.get(), table, evaluator,
                                             sourceColumns, targetTable)) return false;
        }
        return true;
    }
    if (const auto* cast = dynamic_cast<const CastExpr*>(expr)) {
        return validateConflictExpression(cast->operand.get(), table,
                                           evaluator, sourceColumns, targetTable);
    }
    if (const auto* caseExpr = dynamic_cast<const CaseExpr*>(expr)) {
        if (caseExpr->switchExpr &&
            !validateConflictExpression(caseExpr->switchExpr.get(), table,
                                        evaluator, sourceColumns, targetTable)) {
            return false;
        }
        for (const auto& clause : caseExpr->whenClauses) {
            if (!validateConflictExpression(clause.first.get(), table, evaluator,
                                             sourceColumns, targetTable) ||
                !validateConflictExpression(clause.second.get(), table, evaluator,
                                             sourceColumns, targetTable)) {
                return false;
            }
        }
        return !caseExpr->elseExpr ||
               validateConflictExpression(caseExpr->elseExpr.get(), table,
                                           evaluator, sourceColumns, targetTable);
    }
    if (const auto* array = dynamic_cast<const ArrayExpr*>(expr)) {
        for (const auto& element : array->elements) {
            if (!validateConflictExpression(element.get(), table, evaluator,
                                             sourceColumns, targetTable)) return false;
        }
        return true;
    }
    if (const auto* row = dynamic_cast<const RowExpr*>(expr)) {
        for (const auto& element : row->elements) {
            if (!validateConflictExpression(element.get(), table, evaluator,
                                             sourceColumns, targetTable)) return false;
        }
        return true;
    }
    return false;
}

bool validateUpdateExpression(const Expr* expr, const TableSchema& table,
                              ExprEvaluator& evaluator,
                              const std::string& targetTable) {
    std::set<std::string> excludedColumns;
    // UPDATE expressions may reference the current target row, but EXCLUDED
    // is only defined inside ON CONFLICT DO UPDATE.
    return validateConflictExpression(expr, table, evaluator, excludedColumns,
                                      targetTable) && excludedColumns.empty();
}

bool sameColumnSet(const std::vector<size_t>& left,
                   const std::vector<size_t>& right) {
    if (left.size() != right.size()) return false;
    std::multiset<size_t> lhs(left.begin(), left.end());
    std::multiset<size_t> rhs(right.begin(), right.end());
    return lhs == rhs;
}

std::unique_ptr<LiteralExpr> conflictTargetLiteralCast(const Expr* expression) {
    if (!expression || expression->preparedSubquery) return {};
    const Expr* operand;
    std::string spelling;
    if (const auto* cast = dynamic_cast<const CastExpr*>(expression)) {
        if (!cast->typeMods.empty()) return {};
        operand = cast->operand.get();
        spelling = cast->typeName;
    } else {
        const auto* postfix = dynamic_cast<const BinaryOpExpr*>(expression);
        if (!postfix || postfix->op != "::") return {};
        const auto* type = dynamic_cast<const LiteralExpr*>(postfix->right.get());
        if (!type) return {};
        operand = postfix->left.get();
        spelling = type->value;
    }
    CatalogManager::QualifiedName name;
    if (!CatalogManager::parseQualifiedName(spelling, name, true)) return {};
    const auto type = ExprHelper::canonicalResultTypeName(name.name);
    if (name.schema != "pg_catalog" && (!name.schema.empty() || spelling != type)) return {};
    const auto* input = dynamic_cast<const LiteralExpr*>(operand);
    const bool literal = input && !input->preparedSubquery && input->typeName.empty();
    auto text = literal ? input->value : std::string{};
    const bool quoted = text.size() >= 2 && text.front() == '\'' && text.back() == '\'';
    if (quoted) text = text.substr(1, text.size() - 2);
    auto folded = std::make_unique<LiteralExpr>();
    if (type == "boolean") {
        std::optional<bool> value;
        if (quoted) value = parsePostgresBoolean(text);
        else if (const auto boolean = partial_btree::booleanLiteral(input)) value = *boolean != 0;
        if (!value) return {};
        folded->value = *value ? "true" : "false";
    } else {
        const auto oid = partial_btree::integerOid(type);
        if (!oid) return {};
        if (!quoted) {
            const auto value = index_predicate::integerLiteral(operand);
            if (!value) return {};
            text = std::to_string(*value);
        }
        const auto parsed = parsePostgresIntegerText(text, oid == 21 ? 16 : oid == 23 ? 32 : 64);
        if (parsed.error != IntegerTextError::None) return {};
        folded->value = std::to_string(parsed.value);
    }
    return folded;
}

std::optional<partial_btree::Atom> conflictTargetCastComparison(const BinaryOpExpr* binary,
    const TableSchema& table, size_t source) {
    if (!binary || binary->preparedSubquery || binary->predicateCollation || binary->rowComparison)
        return {};
    const auto* left = dynamic_cast<const ColumnRefExpr*>(binary->left.get());
    const auto* field = left ? left : dynamic_cast<const ColumnRefExpr*>(binary->right.get());
    if (!field) return {};
    auto literal = conflictTargetLiteralCast(left ? binary->right.get() : binary->left.get());
    if (!literal) return {};
    // Wire and SQL prepared inputs arrive as typed literal casts. Retain the
    // original comparison identity and give the proof the decoded primitive.
    BinaryOpExpr folded;
    folded.op = binary->op;
    folded.comparison = binary->comparison;
    (left ? folded.left : folded.right) = std::make_unique<ColumnRefExpr>(*field);
    (left ? folded.right : folded.left) = std::move(literal);
    return partial_btree::atom(&folded, table, source);
}

std::optional<partial_btree::Alternatives> conflictTargetFacts(const Expr* input,
    const TableSchema& table, size_t source, size_t depth = 0) {
    if (!input || input->preparedSubquery || depth >= 32) return {};
    if (const auto literal = partial_btree::booleanLiteral(input))
        return *literal ? partial_btree::Alternatives(1) : partial_btree::Alternatives{};
    if (const auto atom = partial_btree::atom(input, table, source))
        return partial_btree::Alternatives{{{atom->column, atom->values}}};
    const auto* binary = dynamic_cast<const BinaryOpExpr*>(input);
    if (const auto atom = conflictTargetCastComparison(binary, table, source))
        return partial_btree::Alternatives{{{atom->column, atom->values}}};
    const bool both = partial_btree::junction(binary, "and");
    if (!both && !partial_btree::junction(binary, "or")) return {};
    auto left = conflictTargetFacts(binary->left.get(), table, source, depth + 1);
    auto right = conflictTargetFacts(binary->right.get(), table, source, depth + 1);
    if (both) {
        // Unproved conjuncts can only narrow the target. Every branch of an
        // OR still needs proof before it can choose a partial index.
        if (!left) return right;
        if (!right) return left;
        if (!partial_btree::conjoin(*left, *right)) return {};
    } else {
        if (!left || !right || left->size() + right->size() > partial_btree::maxAlternatives) return {};
        left->insert(left->end(), std::make_move_iterator(right->begin()), std::make_move_iterator(right->end()));
    }
    return left;
}

bool resolveConflictTarget(const InsertStmt& stmt, const TableSchema& table,
                           const std::string& currentDB,
                           const std::string& tableName,
                           std::vector<std::string>& targetColumns,
                           bool* namedConstraintFound, bool* matchingPartialIndex,
                           const std::optional<partial_btree::Alternatives>& targetFacts,
                           std::vector<std::string>& partialPredicates) {
    if (namedConstraintFound) *namedConstraintFound = false;
    if (matchingPartialIndex) *matchingPartialIndex = false;
    targetColumns.clear();
    if (!stmt.conflictConstraint.empty()) {
        const std::string requested = identifier(stmt.conflictConstraint);
        if (requested.empty()) return false;

        std::vector<size_t> primaryKey = table.pkColIndices;
        if (primaryKey.empty()) {
            for (size_t i = 0; i < table.len(); ++i) {
                if (table.cols[i].isPrimaryKey) primaryKey.push_back(i);
            }
        }
        std::string primaryName = table.tablename + "_pkey";
        const auto storedPrimaryName = table.storageParams.find(
            PRIMARY_KEY_CONSTRAINT_NAME_PARAM);
        if (storedPrimaryName != table.storageParams.end() &&
            !storedPrimaryName->second.empty()) {
            primaryName = storedPrimaryName->second;
        }
        if (!primaryKey.empty() && identifier(primaryName) == requested) {
            if (namedConstraintFound) *namedConstraintFound = true;
            for (const size_t index : primaryKey) {
                if (index >= table.len()) return false;
                targetColumns.push_back(table.cols[index].dataName);
            }
            return true;
        }

        for (size_t constraintIndex = 0;
             constraintIndex < table.uniqueConstraints.size();
             ++constraintIndex) {
            const auto& columns = table.uniqueConstraints[constraintIndex];
            std::string name;
            if (constraintIndex < table.uniqueConstraintNames.size()) {
                name = table.uniqueConstraintNames[constraintIndex];
            }
            if (name.empty()) {
                name = table.tablename;
                for (const size_t index : columns) {
                    if (index >= table.len()) {
                        name.clear();
                        break;
                    }
                    name += "_" + table.cols[index].dataName;
                }
                if (!name.empty()) name += "_key";
            }
            if (!name.empty() && identifier(name) == requested) {
                if (namedConstraintFound) *namedConstraintFound = true;
                for (const size_t index : columns) {
                    if (index >= table.len()) return false;
                    targetColumns.push_back(table.cols[index].dataName);
                }
                return !targetColumns.empty();
            }
        }

        for (size_t columnIndex = 0; columnIndex < table.len(); ++columnIndex) {
            if (!table.cols[columnIndex].isUnique) continue;
            const std::string defaultName = table.tablename + "_" +
                table.cols[columnIndex].dataName + "_key";
            if (identifier(defaultName) == requested) {
                if (namedConstraintFound) *namedConstraintFound = true;
                targetColumns.push_back(table.cols[columnIndex].dataName);
                return true;
            }
        }

        const auto matches = [&](const std::string& name) {
            return !name.empty() && identifier(name) == requested;
        };
        for (size_t i = 0; i < table.len(); ++i) {
            if (matches(table.cols[i].checkConstraintName)) {
                if (namedConstraintFound) *namedConstraintFound = true;
                return false;
            }
        }
        for (const auto& check : table.additionalCheckConstraints) {
            if (matches(check.name)) {
                if (namedConstraintFound) *namedConstraintFound = true;
                return false;
            }
        }
        for (size_t i = 0; i < table.fkLen(); ++i) {
            if (matches(table.fks[i].name)) {
                if (namedConstraintFound) *namedConstraintFound = true;
                return false;
            }
        }
        for (const auto& exclusion :
             g_engine.getExclusionConstraints(currentDB, tableName)) {
            if (matches(exclusion.name)) {
                if (namedConstraintFound) *namedConstraintFound = true;
                return false;
            }
        }
        return false;
    }

    if (stmt.conflictTarget.empty()) return false;

    std::set<std::string> seen;
    std::vector<size_t> targetIndices;
    targetColumns.reserve(stmt.conflictTarget.size());
    for (const auto& rawColumn : stmt.conflictTarget) {
        const std::string column = identifier(rawColumn);
        if (column.empty() || !seen.insert(column).second) return false;
        size_t index = table.len();
        for (size_t i = 0; i < table.len(); ++i) {
            if (table.cols[i].dataName == column) {
                index = i;
                break;
            }
        }
        if (index >= table.len()) return false;
        targetColumns.push_back(column);
        targetIndices.push_back(index);
    }

    std::vector<size_t> primaryKey;
    if (!table.pkColIndices.empty()) {
        primaryKey = table.pkColIndices;
    } else {
        for (size_t i = 0; i < table.len(); ++i) {
            if (table.cols[i].isPrimaryKey) primaryKey.push_back(i);
        }
    }
    if (sameColumnSet(targetIndices, primaryKey)) return true;

    for (const auto& uniqueConstraint : table.uniqueConstraints) {
        if (sameColumnSet(targetIndices, uniqueConstraint)) return true;
    }

    // Column-level UNIQUE/PRIMARY KEY constraints are not duplicated in
    // uniqueConstraints, so recognize their single-column form here.
    if (targetIndices.size() == 1) {
        const Column& column = table.cols[targetIndices.front()];
        if (column.isUnique || column.isPrimaryKey) return true;
    }

    // Standalone CREATE UNIQUE INDEX definitions live in the index sidecar,
    // not TableSchema.  They participate in PostgreSQL-style conflict target
    // inference just like table-level UNIQUE constraints.
    const auto coversTarget = [&](const std::string& predicate) {
        if (predicate.empty()) {
            partialPredicates.clear();
            return true;
        }
        *matchingPartialIndex = true;
        if (!targetFacts || targetFacts->empty()) return false;
        const auto required = GeneratedColumnProgram::parseDefinition(predicate);
        if (std::all_of(targetFacts->begin(), targetFacts->end(), [&](const auto& branch) {
                return partial_btree::implies(required.get(), table, branch) == true;
            }) && std::find(partialPredicates.begin(), partialPredicates.end(), predicate) == partialPredicates.end())
            partialPredicates.push_back(predicate);
        return false;
    };
    for (const auto& index :
         g_engine.getIndexMetadata(currentDB, tableName)) {
        if (!index.isUnique || index.isExpression) {
            continue;
        }
        for (size_t columnIndex = 0; columnIndex < table.len();
             ++columnIndex) {
            if (table.cols[columnIndex].dataName == index.name &&
                targetIndices.size() == 1 &&
                targetIndices.front() == columnIndex) {
                if (coversTarget(index.whereCondition)) return true;
            }
        }
    }
    for (const auto& index :
         g_engine.getCompositeIndexes(currentDB, tableName)) {
        if (!index.isUnique) continue;
        std::vector<size_t> indexColumns;
        for (const auto& columnName : index.columns) {
            size_t columnIndex = table.len();
            for (size_t candidate = 0; candidate < table.len(); ++candidate) {
                if (table.cols[candidate].dataName == columnName) {
                    columnIndex = candidate;
                    break;
                }
            }
            if (columnIndex >= table.len()) {
                indexColumns.clear();
                break;
            }
            indexColumns.push_back(columnIndex);
        }
        if (!indexColumns.empty() &&
            sameColumnSet(targetIndices, indexColumns)) {
            if (coversTarget(index.whereCondition)) return true;
        }
    }
    return !partialPredicates.empty();
}

bool buildConflictUpdatePlan(const InsertStmt& stmt, const InsertStmt& boundStmt,
                             const TableSchema& table,
                             const std::string& currentDB,
                             const std::string& targetTable,
                             SqlRow& updates,
                             std::map<std::string, const Expr*>& expressionUpdates,
                             std::map<std::string, std::set<std::string>>& expressionSources,
                             std::set<std::string>& whereExcludedColumns) {
    if (lower(stmt.conflictAction) != "do update" ||
        stmt.conflictUpdateSet.empty()) {
        return false;
    }

    std::set<std::string> seen;
    if (boundStmt.conflictUpdateSet.size() != stmt.conflictUpdateSet.size())
        throw DbError("XX000", "ON CONFLICT lost its bound assignments");
    for (size_t index = 0; index < stmt.conflictUpdateSet.size(); ++index) {
        const auto& rawColumn = stmt.conflictUpdateSet[index].first;
        const bool isDefault = isDefaultValue(stmt.conflictUpdateSet[index].second);
        // Stored defaults have already been bound in their independent value
        // namespace. Keep that exact root, including an identity sequence OID,
        // until a conflict passes WHERE; planning must not allocate a value.
        const auto& expr = isDefault ? boundStmt.conflictUpdateSet[index].second
                                     : stmt.conflictUpdateSet[index].second;
        const std::string column = identifier(rawColumn);
        if (column.empty() || !seen.insert(column).second || isDefaultValue(expr)) {
            return false;
        }
        if (!findTableColumn(table, column)) return false;

        if (isDefault || referencesColumn(expr.get())) {
            ExprEvaluator evaluator;
            std::set<std::string> sourceColumns;
            if (!validateConflictExpression(expr.get(), table, evaluator,
                                             sourceColumns)) {
                return false;
            }
            expressionUpdates[column] = expr.get();
            expressionSources[column] = std::move(sourceColumns);
            continue;
        }

        SqlCell value;
        if (!evaluateValue(expr, currentDB, value, columnAssignmentType(table,column))) return false;
        updates[column] = std::move(value);
    }
    if (stmt.conflictWhere) {
        ExprEvaluator evaluator;
        if (!validateConflictExpression(stmt.conflictWhere.get(), table, evaluator,
                                         whereExcludedColumns, targetTable)) {
            return false;
        }
    }
    return !updates.empty() || !expressionUpdates.empty();
}

bool checkTablePrivilege(Session& s, const std::string& table,
                         StorageEngine::TablePrivilege privilege, bool physical = false) {
    if (sessionIsAdmin(s) || (!physical && isTempTable(s, table))) return true;
    if (g_engine.hasPermission(s.currentDB, table, effectiveSessionRole(s), privilege)) {
        return true;
    }
    for (const auto& permission : g_engine.getUserPermissions(
             s.currentDB, table, effectiveSessionRole(s))) {
        const bool matches =
            (privilege == StorageEngine::TablePrivilege::Select && permission == "select") ||
            (privilege == StorageEngine::TablePrivilege::Update && permission == "update") ||
            (privilege == StorageEngine::TablePrivilege::Delete && permission == "delete") ||
            permission == "all";
        if (matches) return true;
    }
    std::cout << "permission denied on table " << table << " (SQLSTATE 42501)" << std::endl;
    return false;
}

// Convert the deliberately small predicate subset owned by this executor to
// the StorageEngine condition contract.  AND is safe because the engine
// accepts a conjunction of independent conditions; OR, subqueries, functions
// and column-to-column comparisons remain on the legacy path until they have
// a structured plan representation.
void appendColumnCondition(const ColumnRefExpr& column,
                           const std::string& sqlOperator,
                           const std::string& storageOperator,
                           const std::string& value,
                           std::vector<std::string>& conditions) {
    const std::string& name = column.column;
    const bool compactSafe = !name.empty() &&
        (std::isalpha(static_cast<unsigned char>(name.front())) || name.front() == '_') &&
        std::all_of(name.begin(), name.end(), [](unsigned char ch) {
            return std::isalnum(ch) || ch == '_' || ch == '$';
        });
    if (compactSafe) {
        conditions.push_back(storageOperator + name +
                             (value.empty() ? "" : " " + value));
        return;
    }
    // The compact condition format uses whitespace as its column delimiter.
    // Preserve every byte of quoted/non-simple names via the existing typed
    // predicate contract rather than silently splitting them into two fields.
    std::string quoted = "\"";
    for (const char ch : name) {
        if (ch == '"') quoted += '"';
        quoted += ch;
    }
    quoted += '"';
    conditions.push_back("typedexpr " + quoted + " " + sqlOperator +
                         (value.empty() ? "" : " " + value));
}

bool appendCondition(const Expr* expr, std::vector<std::string>& conditions) {
    if (!expr) return true;
    if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(expr)) {
        const std::string op = lower(binary->op);
        if (op == "and") {
            return appendCondition(binary->left.get(), conditions) &&
                   appendCondition(binary->right.get(), conditions);
        }
        static const std::set<std::string> supported = {
            "=", "<>", "!=", "<", ">", "<=", ">=", "like"
        };
        if (!supported.count(op)) return false;
        const auto* column = dynamic_cast<const ColumnRefExpr*>(binary->left.get());
        const auto* literal = dynamic_cast<const LiteralExpr*>(binary->right.get());
        if (!column || !column->schema.empty() || !column->table.empty()) {
            return false;
        }
        std::string value;
        if (literal) {
            if (lower(literal->value) == "null") return false;
            value = literal->value;
        } else {
            // The parser represents -1 and +1 as unary expressions, not
            // LiteralExpr. Keep signed integer predicates on the same typed
            // DML path, including INT64_MIN whose positive magnitude is too
            // large for int64_t. Do not fold casts, text or other expressions.
            const auto* unary =
                dynamic_cast<const UnaryOpExpr*>(binary->right.get());
            const auto* magnitude = unary
                ? dynamic_cast<const LiteralExpr*>(unary->operand.get())
                : nullptr;
            if (!unary || (unary->op != "+" && unary->op != "-") ||
                !magnitude || !magnitude->typeName.empty() ||
                magnitude->value.empty() ||
                !std::all_of(magnitude->value.begin(), magnitude->value.end(),
                    [](unsigned char ch) { return ch >= '0' && ch <= '9'; })) {
                return false;
            }
            value = unary->op + magnitude->value;
        }
        appendColumnCondition(*column, op, op, value, conditions);
        return true;
    }
    if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(expr)) {
        const auto* column = dynamic_cast<const ColumnRefExpr*>(unary->operand.get());
        if (!column || !column->schema.empty() || !column->table.empty()) return false;
        const std::string op = lower(unary->op);
        if (op == "is null") {
            appendColumnCondition(*column, op, "isnull", "", conditions);
            return true;
        }
        if (op == "is not null") {
            appendColumnCondition(*column, op, "isnotnull", "", conditions);
            return true;
        }
    }
    return false;
}

bool buildConditions(const ExprPtr& expr, std::vector<std::string>& conditions) {
    return appendCondition(expr.get(), conditions);
}

// Private legacy RETURNING namespace: slots 0/1/2 retain their original
// target/default/OLD/NEW roles; action role 3 remains reserved. Each added slot names a real USING FromItem
// occurrence and attribute of this same MERGE statement, never a fake range.
using ReturningSourceKey=std::tuple<std::string,std::string,std::string>;
struct ReturningSourceColumn {
    std::string qualifier;
    std::string name;
    QueryColumnBinding binding;
};
struct ReturningSourceBindings {
    std::map<ReturningSourceKey, QueryColumnBinding> named;
    std::vector<ReturningSourceColumn> columns;
};
struct ReturningSourceCell { QueryColumnBinding binding; ExprValue value; GeneratedReadPtr generated; bool present=false; };
using ReturningSourceCells=std::vector<ReturningSourceCell>;
using ReturningSourceCellsPtr=std::shared_ptr<const ReturningSourceCells>;

struct ReturningProjection {
    enum class Source { Default, Old, New, Action };
    ExprPtr expression;
    std::string column;
    std::string name;
    std::string typeName;
    Source source = Source::Default;
    DatumTypePtr typeMetadata;
    DatumMetadataContextPtr datumMetadata; // original pure analysis only
    std::optional<QueryColumnBinding> sourceColumn = std::nullopt;
};

struct ReturningBinding {
    std::string oldName;
    std::string newName;
    std::set<std::string> defaultQualifiers;
    bool allowMergeAction = false;
};

struct ReturningRowImage {
    SqlRow oldRow;
    SqlRow newRow;
    ReturningProjection::Source defaultSource =
        ReturningProjection::Source::New;
    std::string action;
    StorageEngine::OwningRowImagePtr generated;
    bool oldPresent=false,newPresent=false; // actual mutation/version facts
};

// A statement-local data receiver, never a source provider or parameter frame.
// Default/all-text and tables without a virtual expression allocate no vector
// payload or value maps. The storage loop appends at the original row-image
// publication site, and its exact output count is checked before association.
class CapturedVirtualRows {
    bool enabled_=false;
    StorageEngine::OwningMutationRows rows_;
public:
    explicit CapturedVirtualRows(const TableSchema& table,bool hasReturning=true) {
        if(!hasReturning || !typedResultCaptureRequested())return;
        for(size_t i=0;i<table.len();++i)
            if(table.cols[i].generatedKind=='v' && !table.cols[i].generatedExpr.empty()) {
                enabled_=true;break;
            }
    }
    StorageEngine::OwningMutationRows* output(){return enabled_?&rows_:nullptr;}
    StorageEngine::OwningRowImagePtr get(size_t position,size_t total) const {
        if(!enabled_)return {};
        if(rows_.size()!=total || position>=total)
            throw DbError("XX000","RETURNING generated-value row-image count mismatch");
        return rows_[position];
    }
};

// A generated expression's actual result is not a declaration-owned
// assignment coercion. Preserve the original slot unless its canonical type
// already agrees; never relabel a datum or raise errors for an unused column.
static bool compatibleGeneratedDatum(const ExprValue& actual,const std::string& declared) {
    return !actual.typeName.empty() &&
        ExprHelper::canonicalResultTypeName(actual.typeName)==
        ExprHelper::canonicalResultTypeName(declared);
}

const StorageEngine::OwningSqlRow* returningGeneratedValues(
    const ReturningRowImage& image,ReturningProjection::Source source) {
    if(!image.generated)return nullptr;
    if(source==ReturningProjection::Source::Default)source=image.defaultSource;
    return source==ReturningProjection::Source::Old
        ?&image.generated->oldRow:&image.generated->newRow;
}

std::string unqualifiedRelationName(const std::string& name);

ReturningBinding returningBinding(const ReturningOptions& options,
                                  const std::string& tableName,
                                  const std::string& tableAlias,
                                  bool allowMergeAction = false) {
    ReturningBinding binding;
    binding.oldName = identifier(
        options.oldAliased ? options.oldAlias : "old");
    binding.newName = identifier(
        options.newAliased ? options.newAlias : "new");
    if (tableAlias.empty()) {
        binding.defaultQualifiers.insert(
            unqualifiedRelationName(identifier(tableName)));
    } else {
        binding.defaultQualifiers.insert(identifier(tableAlias));
    }
    // Defaults are introduced only if no actual relation or explicit
    // transition alias already uses that name (PostgreSQL 18 RETURNING).
    const auto masksDefault = [&](const std::string& name) {
        return binding.defaultQualifiers.count(name) ||
            (options.oldAliased && binding.oldName == name) ||
            (options.newAliased && binding.newName == name);
    };
    if (!options.oldAliased && masksDefault("old")) binding.oldName.clear();
    if (!options.newAliased && masksDefault("new")) binding.newName.clear();
    binding.allowMergeAction = allowMergeAction;
    return binding;
}

std::optional<ReturningProjection::Source> returningSourceForQualifier(
    const std::string& rawQualifier, const ReturningBinding& binding) {
    if (rawQualifier.empty()) return ReturningProjection::Source::Default;
    // ColumnRefExpr qualifiers have already been decoded by the parser.
    const std::string& qualifier = rawQualifier;
    if (qualifier == binding.oldName) return ReturningProjection::Source::Old;
    if (qualifier == binding.newName) return ReturningProjection::Source::New;
    if (binding.defaultQualifiers.count(qualifier) != 0) {
        return ReturningProjection::Source::Default;
    }
    return std::nullopt;
}

bool returningBindingIsValid(const ReturningBinding& binding) {
    if (!binding.oldName.empty() && binding.oldName == binding.newName) {
        return false;
    }
    return binding.defaultQualifiers.count(binding.oldName) == 0 &&
           binding.defaultQualifiers.count(binding.newName) == 0;
}

ExprPtr copyReturningExpression(const Expr* expression, const TableSchema& table,
                                const ReturningBinding& binding,
                                const DatumMetadataContext* datumMetadata = nullptr,
                                const ReturningSourceBindings* sourceBindings = nullptr);

bool supportsReturningExpression(const Expr* expr, const TableSchema& table,
                                 const ReturningBinding& binding,
                                 ExprEvaluator& evaluator,
                                 const ReturningSourceBindings* sourceBindings = nullptr) {
    if (!expr) return false;
    if (const auto* literal = dynamic_cast<const LiteralExpr*>(expr))
        return !binding.allowMergeAction || (!literal->parenthesizedQuery() && !literal->preparedSubquery);
    if (const auto* ref = dynamic_cast<const ColumnRefExpr*>(expr)) {
        if(sourceBindings && sourceBindings->named.count({ref->schema,ref->table,ref->column}))return true;
        if (!ref->schema.empty() ||
            !returningSourceForQualifier(ref->table, binding)) return false;
        const std::string& column = ref->column;
        for (size_t i = 0; i < table.len(); ++i) {
            if (table.cols[i].dataName == column) return true;
        }
        return false;
    }
    if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(expr)) {
        static const std::set<std::string> supported = {
            "+", "-", "not", "is null", "is not null",
            "is true", "is not true", "is false", "is not false"
        };
        return supported.count(lower(unary->op)) != 0 &&
               supportsReturningExpression(
                   unary->operand.get(), table, binding,evaluator,sourceBindings);
    }
    if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(expr)) {
        static const std::set<std::string> supported = {
            "and", "or", "=", "<>", "!=", "<", ">", "<=", ">=",
            "+", "-", "*", "/", "%", "^", "||", "like", "not like",
            "ilike", "not ilike", "similar to", "not similar to", "in", "::"
        };
        return supported.count(lower(binary->op)) != 0 &&
               supportsReturningExpression(
                   binary->left.get(), table, binding,evaluator,sourceBindings) &&
               supportsReturningExpression(
                   binary->right.get(), table, binding,evaluator,sourceBindings);
    }
    if (const auto* call = dynamic_cast<const FunctionCallExpr*>(expr)) {
        if (isMergeAction(*call)) {
            if (!binding.allowMergeAction)
                throw DbError("42601", "MERGE_ACTION() can only be used in the RETURNING list of a MERGE command");
            return true;
        }
        if (!evaluator.hasFunction(call->funcName) || call->distinct || call->filter ||
            call->hasOver || !call->namedArgs.empty() || !call->orderBy.empty() || !call->aggregateOrderKeys.empty()) {
            return false;
        }
        for (const auto& arg : call->args) {
            if (!supportsReturningExpression(arg.get(), table, binding,evaluator,sourceBindings)) return false;
        }
        return true;
    }
    if (const auto* cast = dynamic_cast<const CastExpr*>(expr)) {
        return supportsReturningExpression(
            cast->operand.get(), table, binding,evaluator,sourceBindings);
    }
    if (const auto* caseExpr = dynamic_cast<const CaseExpr*>(expr)) {
        if (caseExpr->switchExpr &&
            !supportsReturningExpression(
                caseExpr->switchExpr.get(), table, binding,evaluator,sourceBindings)) {
            return false;
        }
        for (const auto& clause : caseExpr->whenClauses) {
            if (!supportsReturningExpression(
                    clause.first.get(), table, binding,evaluator,sourceBindings) ||
                !supportsReturningExpression(
                    clause.second.get(), table, binding,evaluator,sourceBindings)) {
                return false;
            }
        }
        return !caseExpr->elseExpr ||
               supportsReturningExpression(
                   caseExpr->elseExpr.get(), table, binding,evaluator,sourceBindings);
    }
    if (const auto* array = dynamic_cast<const ArrayExpr*>(expr)) {
        for (const auto& element : array->elements) {
            if (!supportsReturningExpression(
                    element.get(), table, binding,evaluator,sourceBindings)) return false;
        }
        return true;
    }
    if (const auto* row = dynamic_cast<const RowExpr*>(expr)) {
        for (const auto& element : row->elements) {
            if (!supportsReturningExpression(
                    element.get(), table, binding,evaluator,sourceBindings)) return false;
        }
        return true;
    }
    return false;
}

bool buildReturningProjections(const std::vector<SelectItem>& returning,
                               const TableSchema& table,
                               const ReturningBinding& binding,
                               std::vector<ReturningProjection>& projections,
                               const std::string& currentDB, const ReturningSourceBindings* sourceBindings = nullptr) {
    projections.clear();
    if (!returningBindingIsValid(binding)) return false;
    ExprEvaluator evaluator;
    DatumMetadataContextPtr metadata;
    const auto metadataOwner=[&]() -> DatumMetadataContextPtr {
        if((typedResultCaptureRequested() || std::any_of(table.cols.begin(),table.cols.end(),[](const Column& c){return c.generatedKind=='v';})) && !metadata)
            metadata=g_engine.prepareDatumMetadataContext(currentDB,table.tablename);
        return metadata;
    };
    const auto columnMetadata=[&](const std::string& column) -> DatumTypePtr {
        const auto owner=metadataOwner();if(!owner)return {};
        const auto found=owner->columns.find(column);
        return found==owner->columns.end()?DatumTypePtr{}:found->second;
    };
    const auto appendSource = [&](const ReturningSourceColumn& column, const std::string& name) {
        const auto& source = column.binding;
        projections.push_back({nullptr, {}, name, source.declaredType,
                               ReturningProjection::Source::Default, source.typeMetadata, {}, source});
    };
    for (const auto& item : returning) {
        if (!item.expr) return false;
        const auto* star = item.expr ? dynamic_cast<const LiteralExpr*>(item.expr.get()) : nullptr;
        if (star && star->value == "*") {
            if (!item.alias.empty() && !binding.allowMergeAction) return false;
            if (sourceBindings) for (const auto& column : sourceBindings->columns)
                appendSource(column, column.name);
            for (size_t i = 0; i < table.len(); ++i) {
                projections.push_back({nullptr, table.cols[i].dataName,
                                       table.cols[i].dataName,
                                       table.cols[i].dataType + (table.cols[i].isArray ? "[]" : ""),
                                       ReturningProjection::Source::Default,
                                       columnMetadata(table.cols[i].dataName),metadata});
            }
            continue;
        }
        const auto* ref = dynamic_cast<const ColumnRefExpr*>(item.expr.get());
        if (ref && ref->isWildcard) {
            if (!item.alias.empty() && !binding.allowMergeAction) return false;
            const auto before = projections.size();
            if (sourceBindings && ref->schema.empty()) {
                for (const auto& column : sourceBindings->columns)
                    if (column.qualifier == ref->table) appendSource(column, column.name);
                if (projections.size() != before) continue;
            }
            const auto source = returningSourceForQualifier(ref->table, binding);
            if (!ref->schema.empty() || !source) {
                if (binding.allowMergeAction)
                    throw DbError("42P01", "missing FROM-clause entry for table \"" + ref->table + "\"");
                return false;
            }
            for (size_t i = 0; i < table.len(); ++i) {
                projections.push_back({nullptr, table.cols[i].dataName,
                                       table.cols[i].dataName,
                                       table.cols[i].dataType + (table.cols[i].isArray ? "[]" : ""), *source,
                                       columnMetadata(table.cols[i].dataName),metadata});
            }
            continue;
        }
        const auto* call = dynamic_cast<const FunctionCallExpr*>(item.expr.get());
        const bool mergeAction = call && isMergeAction(*call);
        const std::string name = item.alias.empty()
            ? (mergeAction ? "merge_action" : ref ? ref->column : item.expr->toString())
            : identifier(item.alias);
        if (ref && sourceBindings) {
            const auto column = sourceBindings->named.find({ref->schema, ref->table, ref->column});
            if (column != sourceBindings->named.end()) {
                appendSource({ref->table, ref->column, column->second}, name);
                continue;
            }
        }
        if (!supportsReturningExpression(item.expr.get(), table, binding, evaluator, sourceBindings)) {
            return false;
        }
        ExprPtr expression;
        DatumTypePtr declaration;
        const auto owner = metadataOwner();
        std::string type = "text";
        if (mergeAction) {
            if (owner && owner->declaration) declaration = owner->declaration("text", 25);
        } else {
            expression = copyReturningExpression(item.expr.get(), table, binding, owner.get(), sourceBindings);
            ExprHelper::prepareArrayTypes(expression.get(), {}, currentDB, &g_engine, owner.get(), &declaration);
            const auto inferred = ExprHelper::inferParsedResultType(expression.get(), {}, currentDB, &g_engine);
            if (!inferred.empty() && inferred != "unknown") type = inferred;
        }
        projections.push_back({std::move(expression), {},
                               name.empty() ? "?column?" : name,type,
                               mergeAction ? ReturningProjection::Source::Action
                                   : ReturningProjection::Source::Default,
                               std::move(declaration),owner});
    }
    return !projections.empty();
}

bool isStarProjection(const Expr* expr) {
    const auto* literal = expr ? dynamic_cast<const LiteralExpr*>(expr) : nullptr;
    return literal && literal->value == "*";
}

bool supportsDmlJoinSource(const SelectStmt& select, const PreparedQuery& query) {
    const auto* source = select.fromClause.get();
    if (!source || !select.ctes.empty()) return false;
    if (source->type == FromItem::Type::Join || source->type == FromItem::Type::Function)
        return QueryPlanner::supportsPreparedSourceSelectPlan(select);
    if (source->type == FromItem::Type::Table) {
        return std::any_of(query.sourceRanges.begin(), query.sourceRanges.end(), [&](const auto& range) {
            return range.owner == &select && range.source == source && range.viewQuery;
        }) && QueryPlanner::supportsPreparedSourceSelectPlan(select);
    }
    if (source->type != FromItem::Type::Subquery) return false;
    const auto* derived = dynamic_cast<const SelectStmt*>(source->subquery.get());
    return derived && supportsDmlJoinSource(*derived, query) &&
           QueryPlanner::supportsPreparedSourceSelectPlan(select);
}

OpPtr buildPreparedDmlJoinSource(const std::shared_ptr<PreparedQuery>& query,
    SelectStmt* select, Session& session,
    const std::shared_ptr<PreparedQueryExecution>& execution);

static OpPtr buildPreparedDmlSourceQuery(const std::shared_ptr<PreparedQuery>& query, Session& session) {
    auto* select = dynamic_cast<SelectStmt*>(query->ast.get());
    if (select && supportsDmlJoinSource(*select, *query))
        return buildPreparedDmlJoinSource(query, select, session,
            std::make_shared<PreparedQueryExecution>(query, &g_engine, session.currentDB));
    return QueryPlanner::buildPreparedQueryPlan(&g_engine, session.currentDB, query, query->ast.get());
}

void checkPreparedDmlSources(const PreparedQuery& query, Session& session) {
    if (sessionIsAdmin(session)) return;
    std::map<size_t, std::set<size_t>> referenced;
    const std::function<bool(const FromItem*, const FromItem*)> contains =
        [&](const FromItem* root, const FromItem* item) {
            return root && item && (root == item || contains(root->left.get(), item) || contains(root->right.get(), item));
        };
    const auto add = [&](const QueryColumnBinding& binding) {
        const auto& range = query.sourceRanges.at(binding.sourceOrdinal);
        if (binding.columnOrdinal >= range.columns.size())
            throw DbError("XX000", "statement source lost its bound column descriptor");
        const auto& name = range.columns[binding.columnOrdinal].name;
        if (!range.mergedUsing) referenced[range.ordinal].insert(binding.columnOrdinal);
        else for (const auto& source : query.sourceRanges)
            if (source.owner == range.owner && !source.mergedUsing && contains(range.source, source.source))
                for (size_t i = 0; i < source.columns.size(); ++i)
                    if (source.columns[i].name == name) referenced[source.ordinal].insert(i);
    };
    std::function<void(const Expr*)> expression;
    const auto window = [&](const WindowDef& definition) {
        for (const auto& value : definition.partitionBy) expression(value.get());
        for (const auto& value : definition.orderBy) expression(value.first.get());
        expression(definition.frameStart.get()); expression(definition.frameEnd.get());
    };
    expression = [&](const Expr* value) {
        if (!value || value->preparedSubquery) return;
        if (const auto* column = dynamic_cast<const ColumnRefExpr*>(value)) {
            if (column->binding) add(*column->binding);
        } else if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(value)) expression(unary->operand.get());
        else if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(value)) {
            expression(binary->left.get()); if (binary->op != "::") expression(binary->right.get());
        } else if (const auto* quantified = dynamic_cast<const QuantifiedComparisonExpr*>(value)) {
            expression(quantified->left.get()); expression(quantified->right.get());
        } else if (const auto* cast = dynamic_cast<const CastExpr*>(value)) expression(cast->operand.get());
        else if (const auto* call = dynamic_cast<const FunctionCallExpr*>(value)) {
            for (const auto& argument : call->args) expression(argument.get());
            for (const auto& argument : call->namedArgs) expression(argument.value.get());
            for (const auto& key : call->aggregateOrderKeys) expression(key.expr.get());
            expression(call->filter.get()); if (call->hasOver) window(call->over);
        } else if (const auto* conditional = dynamic_cast<const CaseExpr*>(value)) {
            expression(conditional->switchExpr.get()); expression(conditional->elseExpr.get());
            for (const auto& arm : conditional->whenClauses) { expression(arm.first.get()); expression(arm.second.get()); }
        } else if (const auto* array = dynamic_cast<const ArrayExpr*>(value))
            for (const auto& item : array->elements) expression(item.get());
        else if (const auto* row = dynamic_cast<const RowExpr*>(value))
            for (const auto& item : row->elements) expression(item.get());
    };
    std::function<void(const FromItem*, const SelectStmt*)> from = [&](const FromItem* source, const SelectStmt* owner) {
        if (!source) return;
        expression(source->joinCondition.get());
        if (source->tableSample) {
            for (const auto& argument : source->tableSample->arguments) expression(argument.get());
            expression(source->tableSample->repeatable.get());
        }
        // The binder's actual merged-key descriptor covers both USING and
        // NATURAL, even when the key is absent from the projection. Restrict
        // it to this JOIN subtree, not unrelated ranges with the same name.
        for (const auto& merged : query.sourceRanges)
            if (merged.owner == owner && merged.source == source && merged.mergedUsing)
                for (size_t i = 0; i < merged.columns.size(); ++i)
                    add(QueryColumnBinding{0, merged.ordinal, i, merged.columns[i].type, true});
        from(source->left.get(), owner); from(source->right.get(), owner);
    };
    // All retained SELECT bodies, including real scalar/derived/CTE children,
    // are bound already. Inspect declarations, never open or evaluate rows.
    for (const auto& output : query.statementOutputs) {
        const auto* select = dynamic_cast<const SelectStmt*>(output.first);
        if (!select) continue;
        const auto projections = query.projectionBindings.find(select);
        if (projections != query.projectionBindings.end())
            for (const auto& projected : projections->second)
                if (projected.column) add(*projected.column);
        for (const auto& item : select->selectList) expression(item.expr.get());
        for (const auto& row : select->valuesRows)
            for (const auto& item : row) expression(item.get());
        expression(select->whereClause.get()); expression(select->having.get());
        for (const auto& item : select->groupBy) expression(item.get());
        for (const auto& group : select->groupByElems) for (const auto& item : group.exprs) expression(item.get());
        for (const auto& item : select->distinctOn) expression(item.get());
        for (const auto& item : select->orderBy) expression(item.expr.get());
        expression(select->limitExpr.get()); expression(select->offsetExpr.get());
        for (const auto& definition : select->windowDefs) window(definition);
        from(select->fromClause.get(), select);
    }
    for (const auto& range : query.sourceRanges) {
        if (!range.source || range.mergedUsing || range.cteStatement || range.relationName.empty()) continue;
        const bool temporary = range.relationSchema == sessionTempSchemaName(session) || range.relationSchema == "pg_temp";
        if (temporary) continue;
        const auto table = range.relationSchema.empty() || range.relationSchema == "public"
            ? range.relationName : range.relationSchema + "__" + range.relationName;
        if (!checkTablePrivilege(session, table, StorageEngine::TablePrivilege::Select))
            throw DbError("42501", "permission denied for statement source");
        const auto& ordinals = referenced[range.ordinal];
        if (ordinals.empty()) continue;
        std::vector<PgAttributeRow> attributes;
        // SQL aliases are visible names, while grants refer to original attributes.
        if (*ordinals.begin() < range.source->columnAliases.size()) {
            const auto& catalog = g_engine.catalogService().get(session.currentDB);
            const auto relation = catalog.resolveRelationSnapshot(SQLParser::quoteIdentifier(range.relationName),
                {range.relationSchema.empty() ? "public" : range.relationSchema});
            if (!relation) throw DbError("42501", "cannot verify aliased statement source columns");
            attributes = catalog.findAttributesByNum(relation->oid);
            attributes.erase(std::remove_if(attributes.begin(), attributes.end(),
                [](const PgAttributeRow& column) { return column.attisdropped; }), attributes.end());
            if (attributes.size() != range.columns.size())
                throw DbError("42501", "cannot verify aliased statement source columns");
        }
        std::vector<std::string> names;
        names.reserve(ordinals.size());
        for (const size_t ordinal : ordinals)
            names.push_back(attributes.empty() ? range.columns[ordinal].name : attributes[ordinal].attname);
        if (!g_engine.hasColumnPermission(session.currentDB, table, effectiveSessionRole(session),
                StorageEngine::TablePrivilege::Select, names))
            throw DbError("42501", "permission denied for statement source columns");
    }
}

void addReturningRowToContext(RowContext& context, const SqlRow& source,
                              const TableSchema& table, size_t sourceOrdinal,
                              const DatumMetadataContext* datumMetadata,
                              const StorageEngine::OwningSqlRow* generated = nullptr,bool present=true) {
    for (size_t i = 0; i < table.len(); ++i) {
        const Column& column = table.cols[i];
        if(column.generatedKind=='v') {
            if(!datumMetadata || !datumMetadata->generatedSource || i>=datumMetadata->generatedSource->columns.size())
                throw DbError("XX000","RETURNING omitted virtual input lost its frozen source declaration");
            context.setGeneratedBound(sourceOrdinal,i,bindGeneratedColumn(datumMetadata->generatedSource->columns[i],sourceOrdinal),present);
            continue;
        }
        const auto it = source.find(column.dataName);
        if(present && datumMetadata && datumMetadata->generatedSource && it==source.end())
            throw DbError("XX000","present RETURNING generated source omitted a real stored input");
        const bool isNull = it == source.end() || !it->second;
        ExprValue value(
            column.dataType + (column.isArray ? "[]" : ""),
            isNull ? std::string{} : *it->second, isNull);
        if(column.generatedKind!='v' &&
           stored_regtype_detail::columnType(column.dataType)) {
            // This is the actual stored OLD/NEW source, including all-text
            // RETURNING. Its OID identity precedes optional wire metadata.
            const auto* session=currentSession();
            const auto catalog=regtype_detail::metadata(g_engine,session?session->currentDB:std::string{});
            DatumTypePtr declaration;
            if(datumMetadata) {
                const auto found=datumMetadata->columns.find(column.dataName);
                if(found!=datumMetadata->columns.end())declaration=found->second;
            }
            value=stored_regtype_detail::load(isNull?std::string{}:*it->second,column.isArray,isNull,
                catalog,session,std::move(declaration),column.dataType);
        }
        if(generated) {
            const auto actual=generated->find(column.dataName);
            if(actual!=generated->end() && compatibleGeneratedDatum(actual->second,value.typeName))
                value=actual->second;
        }
        value.collation=column.collation;
        if(column.isArray && column.generatedKind!='v' && datumMetadata &&
           datumMetadata->storedColumns.count(column.dataName)) {
            const auto declaration=datumMetadata->columns.find(column.dataName);
            if(declaration!=datumMetadata->columns.end())
                (void)compound_value_detail::decodeArrayStorageInput(value,declaration->second);
        }
        context.setBoundColumn(sourceOrdinal, i, value);
    }
}

const SqlRow& returningSourceRow(
    const ReturningRowImage& image, ReturningProjection::Source source) {
    if (source == ReturningProjection::Source::Old) return image.oldRow;
    if (source == ReturningProjection::Source::New) return image.newRow;
    return image.defaultSource == ReturningProjection::Source::Old
        ? image.oldRow : image.newRow;
}

bool returningSourcePresent(const ReturningRowImage& image,ReturningProjection::Source source) {
    if(source==ReturningProjection::Source::Default)source=image.defaultSource;
    return source==ReturningProjection::Source::Old?image.oldPresent:image.newPresent;
}

static void addReturningSourceCells(RowContext& context, const ReturningSourceCells* sourceCells) {
    if (!sourceCells) return;
    for (const auto& source : *sourceCells) {
        const auto& key = source.binding;
        if (source.generated)
            context.setGeneratedBound(key.sourceOrdinal, key.columnOrdinal, source.generated, source.present);
        else context.setBoundColumn(key.sourceOrdinal, key.columnOrdinal, source.value);
    }
}

RowContext returningContext(const ReturningRowImage& image,
                            const TableSchema& table,const DatumMetadataContext* datumMetadata,
                            const ReturningSourceCells* sourceCells=nullptr) {
    RowContext context;
    const SqlRow& defaultRow = returningSourceRow(
        image, ReturningProjection::Source::Default);
    addReturningRowToContext(context, defaultRow, table,
        static_cast<size_t>(ReturningProjection::Source::Default),datumMetadata,
        returningGeneratedValues(image,ReturningProjection::Source::Default),returningSourcePresent(image,ReturningProjection::Source::Default));
    addReturningRowToContext(
        context, image.oldRow, table, static_cast<size_t>(ReturningProjection::Source::Old),datumMetadata,
        returningGeneratedValues(image,ReturningProjection::Source::Old),image.oldPresent);
    addReturningRowToContext(
        context, image.newRow, table, static_cast<size_t>(ReturningProjection::Source::New),datumMetadata,
        returningGeneratedValues(image,ReturningProjection::Source::New),image.newPresent);
    addReturningSourceCells(context, sourceCells);
    if (!image.action.empty())
        context.setBoundColumn(static_cast<size_t>(ReturningProjection::Source::Action), 0,
                               ExprValue("text", image.action));
    return context;
}

// Legacy DML retains parsed RETURNING expressions. Compile an execution-owned
// copy against exact canonical qualifiers and descriptor ordinals, rather
// than normalizing user names through RowContext or mutating the shared AST.
ExprPtr copyReturningExpression(const Expr* expression, const TableSchema& table,
                                const ReturningBinding& binding,
                                const DatumMetadataContext* datumMetadata,
                                const ReturningSourceBindings* sourceBindings) {
    if (!expression) return {};
    ExprPtr result;
    const auto copy = [&](const ExprPtr& child) {
        return copyReturningExpression(child.get(), table, binding,datumMetadata,sourceBindings);
    };
    if (const auto* node = dynamic_cast<const LiteralExpr*>(expression)) {
        result = std::make_unique<LiteralExpr>(*node);
    } else if (const auto* node = dynamic_cast<const ColumnRefExpr*>(expression)) {
        const auto source = returningSourceForQualifier(node->table, binding);
        auto column = std::make_unique<ColumnRefExpr>(*node);
        if(sourceBindings) {
            const auto actual=sourceBindings->named.find({node->schema,node->table,node->column});
            if(actual!=sourceBindings->named.end()) {
                column->binding=actual->second;
                column->sourceBegin=expression->sourceBegin;column->sourceEnd=expression->sourceEnd;
                return column;
            }
        }
        size_t ordinal = 0;
        while (ordinal < table.len() && table.cols[ordinal].dataName != node->column) ++ordinal;
        if (!source || !node->schema.empty() || ordinal == table.len())
            throw DbError("XX000", "validated RETURNING column has no row-image binding");
        const auto& descriptor = table.cols[ordinal];
        column->binding = QueryColumnBinding{0, static_cast<size_t>(*source), ordinal,
            descriptor.dataType + (descriptor.isArray ? "[]" : ""), false};
        if(datumMetadata) {
            const auto declared=datumMetadata->columns.find(descriptor.dataName);
            if(declared!=datumMetadata->columns.end())column->binding->typeMetadata=declared->second;
        }
        result = std::move(column);
    } else if (const auto* node = dynamic_cast<const UnaryOpExpr*>(expression)) {
        auto target = std::make_unique<UnaryOpExpr>(); target->op = node->op;
        target->operand = copy(node->operand); result = std::move(target);
    } else if (const auto* node = dynamic_cast<const BinaryOpExpr*>(expression)) {
        auto target = std::make_unique<BinaryOpExpr>(); target->op = node->op;
        target->compositeField = node->compositeField;
        target->arrayConcat = node->arrayConcat;
        target->comparison = node->comparison;
        target->rowComparison = node->rowComparison;
        target->rowComparisons = node->rowComparisons;
        target->left = copy(node->left); target->right = copy(node->right); result = std::move(target);
    } else if (const auto* node = dynamic_cast<const CastExpr*>(expression)) {
        auto target = std::make_unique<CastExpr>(); target->typeName = node->typeName;
        target->typeMods = node->typeMods; target->implicit = node->implicit;
        target->operand = copy(node->operand); result = std::move(target);
    } else if (const auto* node = dynamic_cast<const CaseExpr*>(expression)) {
        auto target = std::make_unique<CaseExpr>();
        target->simpleComparisonTypes = node->simpleComparisonTypes;
        target->simpleEnumComparisons = node->simpleEnumComparisons;
        target->resolvedResultType = node->resolvedResultType;
        target->commonResultMetadata = node->commonResultMetadata;
        target->switchExpr = copy(node->switchExpr); target->elseExpr = copy(node->elseExpr);
        for (const auto& arm : node->whenClauses)
            target->whenClauses.emplace_back(copy(arm.first), copy(arm.second));
        result = std::move(target);
    } else if (const auto* node = dynamic_cast<const FunctionCallExpr*>(expression)) {
        if (isMergeAction(*node)) {
            auto action = std::make_unique<ColumnRefExpr>();
            action->column = "merge_action";
            action->binding = QueryColumnBinding{0, static_cast<size_t>(ReturningProjection::Source::Action),
                                                 0, "text", false, 25};
            action->sourceBegin = node->sourceBegin;
            action->sourceEnd = node->sourceEnd;
            return action;
        }
        // supportsReturningExpression already excludes aggregate/window and
        // named-argument roles from this legacy consumer.
        auto target = std::make_unique<FunctionCallExpr>();
        target->schema = node->schema; target->funcName = node->funcName;
        target->sqlValue = node->sqlValue; target->sqlValuePrecision = node->sqlValuePrecision;
        target->setReturning = node->setReturning;
        target->resolvedResultType = node->resolvedResultType;
        target->commonResultMetadata = node->commonResultMetadata;
        target->identitySequenceOid = node->identitySequenceOid;
        for (const auto& arg : node->args) target->args.push_back(copy(arg));
        result = std::move(target);
    } else if (const auto* node = dynamic_cast<const ArrayExpr*>(expression)) {
        auto target = std::make_unique<ArrayExpr>();
        target->elementType = node->elementType;
        target->nestedElements = node->nestedElements;
        target->typeMetadata = node->typeMetadata;
        for (const auto& item : node->elements) target->elements.push_back(copy(item));
        result = std::move(target);
    } else if (const auto* node = dynamic_cast<const RowExpr*>(expression)) {
        auto target = copyRowOrSliceShape(*node);
        target->constructor = node->constructor;
        target->fieldTypes = node->fieldTypes;
        target->typeMetadata = node->typeMetadata;
        target->resultMetadata = node->resultMetadata;
        for (const auto& item : node->elements) target->elements.push_back(copy(item));
        result = std::move(target);
    } else {
        throw DbError("XX000", "validated RETURNING expression has no structured copy");
    }
    result->sourceBegin = expression->sourceBegin;
    result->sourceEnd = expression->sourceEnd;
    result->preparedSubquery = expression->preparedSubquery;
    return result;
}

SqlRow returningSqlRow(
    const std::map<std::string, std::string>& legacyRow) {
    SqlRow row;
    for (const auto& [column, value] : legacyRow) {
        // Legacy mutation APIs use the sentinel NULL for SQL NULL. New DML
        // paths use SqlRow and therefore keep the ordinary text "NULL"
        // distinct; this conversion is limited to the remaining legacy
        // insert/update entry points.
        row[column] = value == "NULL" ? SqlCell{} : SqlCell{value};
    }
    return row;
}

std::vector<ReturningRowImage> insertedReturningImages(
    const std::vector<std::map<std::string, std::string>>& rows, const CapturedVirtualRows* generated=nullptr) {
    std::vector<ReturningRowImage> images;
    images.reserve(rows.size());
    for (const auto& row : rows) {
        images.push_back(
            {{}, returningSqlRow(row), ReturningProjection::Source::New, {}});
        images.back().newPresent=true;
        if(generated)images.back().generated=generated->get(images.size()-1,rows.size());
    }
    return images;
}

std::vector<ReturningRowImage> insertedReturningImages(
    const std::vector<SqlRow>& rows, const CapturedVirtualRows* generated=nullptr) {
    std::vector<ReturningRowImage> images;
    images.reserve(rows.size());
    for (const auto& row : rows) {
        images.push_back({{}, row, ReturningProjection::Source::New, {}});
        images.back().newPresent=true;
        if(generated)images.back().generated=generated->get(images.size()-1,rows.size());
    }
    return images;
}

std::vector<ReturningRowImage> updatedReturningImages(
    const std::vector<StorageEngine::UpdateRowImage>& rows, const CapturedVirtualRows* generated=nullptr) {
    std::vector<ReturningRowImage> images;
    images.reserve(rows.size());
    for (const auto& row : rows) {
        images.push_back(
            {row.oldRow, row.newRow, ReturningProjection::Source::New, {}});
        images.back().oldPresent=true;images.back().newPresent=true;
        if(generated)images.back().generated=generated->get(images.size()-1,rows.size());
    }
    return images;
}

std::vector<ReturningRowImage> deletedReturningImages(
    const std::vector<SqlRow>& rows, const CapturedVirtualRows* generated=nullptr) {
    std::vector<ReturningRowImage> images;
    images.reserve(rows.size());
    for (const auto& row : rows) {
        images.push_back({row, {}, ReturningProjection::Source::Old, {}});
        images.back().oldPresent=true;
        if(generated)images.back().generated=generated->get(images.size()-1,rows.size());
    }
    return images;
}

// Freeze declarations once at the genuine statement/relation entry.  The
// schema/cache remains a data-only persisted description: no runtime owner is
// installed on TableSchema, and this owner never contains row values.
static GeneratedRelationPtr freezeGeneratedInput(const TableSchema& table,
    const std::string& database,const std::string& physicalRelation) {
    if(!std::any_of(table.cols.begin(),table.cols.end(),
        [](const Column& column){return column.generatedKind=='v';}))return {};
    const auto metadata=g_engine.prepareDatumMetadataContext(database,physicalRelation);
    if(!metadata || !metadata->generatedSource ||
       metadata->generatedSource->columns.size()!=table.len())
        throw DbError("XX000","generated input lost its frozen relation declaration");
    for(size_t i=0;i<table.len();++i)
        if((table.cols[i].generatedKind=='v')!=bool(metadata->generatedSource->columns[i]))
            throw DbError("XX000","generated input changed its authoritative omitted-column set");
    for(size_t i=0;i<table.len();++i)if(const auto& program=metadata->generatedSource->columns[i]) {
        if(program->target.dataName!=table.cols[i].dataName ||
           program->target.generatedExpr!=table.cols[i].generatedExpr ||
           program->target.dataType!=table.cols[i].dataType || program->target.domainName!=table.cols[i].domainName ||
           program->target.isArray!=table.cols[i].isArray || program->target.typeMod!=table.cols[i].typeMod ||
           program->target.dsize!=table.cols[i].dsize ||
           program->inputs.size()!=table.len())
            throw DbError("XX000","generated input declaration differs from its actual schema");
        for(size_t j=0;j<table.len();++j)
            if(program->inputs[j].dataName!=table.cols[j].dataName ||
               program->inputs[j].dataType!=table.cols[j].dataType ||
               program->inputs[j].isArray!=table.cols[j].isArray)
                throw DbError("XX000","generated input declaration lost a real attribute");
    }
    return metadata->generatedSource;
}

static void attachGeneratedNames(RowContext& context,const GeneratedRelationPtr& declaration,
    const std::vector<std::string>& qualifiers,bool unqualified,bool present,size_t sourceOrdinal=0) {
    if(!declaration)return;
    for(const auto& program:declaration->columns)if(program) {
        // Slots 0 and 4+n are the existing genuine legacy target/USING
        // occurrence namespaces, not a synthetic query or parameter range.
        auto read=bindGeneratedColumn(program,sourceOrdinal,{},true);
        if(unqualified)context.setGeneratedNamed(program->target.dataName,read,present);
        for(const auto& qualifier:qualifiers)if(!qualifier.empty())
            context.setGeneratedNamed(qualifier+"."+program->target.dataName,read,present);
    }
}

RowContext updateContext(const SqlRow& source,
                         const TableSchema& table,
                         const std::string& targetTable,const GeneratedRelationPtr& generation) {
    RowContext context;
    for (size_t i = 0; i < table.len(); ++i) {
        const Column& column = table.cols[i];
        if(generation && column.generatedKind=='v')continue;
        const auto it = source.find(column.dataName);
        const bool isNull = it == source.end() || !it->second;
        const ExprValue value(
            column.dataType+(column.generatedKind=='v' && column.isArray?"[]":""),
            isNull ? std::string{} : *it->second, isNull);
        if(generation && column.generatedKind!='v') {
            if(it==source.end())throw DbError("XX000","UPDATE generated source omitted a stored input");
            auto actual=value;actual.typeName=ExprHelper::canonicalResultTypeName(column.dataType+(column.isArray?"[]":""));
            context.setBoundColumn(0,i,std::move(actual));
        }
        context.set(column.dataName, value);
        if (!targetTable.empty()) {
            context.set(targetTable + "." + column.dataName, value);
        }
    }
    attachGeneratedNames(context,generation,{targetTable},true,true);
    return context;
}

std::string unqualifiedRelationName(const std::string& name) {
    const size_t dot = name.rfind('.');
    return identifier(dot == std::string::npos ? name : name.substr(dot + 1));
}

std::string rowValueKey(const std::map<std::string, std::string>& values) {
    std::string key;
    for (const auto& [column, value] : values) {
        key += std::to_string(column.size());
        key += ':';
        key += column;
        key += std::to_string(value.size());
        key += ':';
        key += value;
        key += ';';
    }
    return key;
}

static bool returningNamesSource(const ColumnRefExpr& ref,const FromItem* source) {
    if(!source || !ref.schema.empty())return false;
    if(source->type==FromItem::Type::Subquery)
        return ref.table.empty() || ref.table==identifier(source->alias);
    if(ref.table.empty())return false;
    if(source->type==FromItem::Type::Table) {
        if (!source->alias.empty()) return ref.table == identifier(source->alias);
        CatalogManager::QualifiedName name;
        return CatalogManager::parseQualifiedName(source->tableName, name, true) && ref.table == name.name;
    }
    return returningNamesSource(ref,source->left.get()) || returningNamesSource(ref,source->right.get());
}

static void returningSourceReferences(const Expr* node,const FromItem* sourceSyntax,
                                     std::set<ReturningSourceKey>& keys, bool implicitSource,
                                     bool* hasQuery = nullptr) {
    if (!node) return;
    const auto* literal = dynamic_cast<const LiteralExpr*>(node);
    if (node->preparedSubquery || (literal && (literal->parenthesizedQuery() || literal->arraySubquery))) {
        if (hasQuery) *hasQuery = true;
        return;
    }
    const auto visit = [&](const Expr* child) {
        returningSourceReferences(child, sourceSyntax, keys, implicitSource, hasQuery);
    };
    if(const auto* ref=dynamic_cast<const ColumnRefExpr*>(node)) {
        if ((implicitSource && ref->schema.empty() && ref->table.empty()) || returningNamesSource(*ref,sourceSyntax))
            keys.emplace(ref->schema,ref->table,ref->column);
    } else if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(node))
        visit(unary->operand.get());
    else if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(node)) {
        visit(binary->left.get()); visit(binary->right.get());
    } else if(const auto* cast=dynamic_cast<const CastExpr*>(node)) visit(cast->operand.get());
    else if(const auto* row=dynamic_cast<const RowExpr*>(node)) {
        for(const auto& value:row->elements)visit(value.get());
    } else if(const auto* array=dynamic_cast<const ArrayExpr*>(node)) {
        for(const auto& value:array->elements)visit(value.get());
    } else if(const auto* call=dynamic_cast<const FunctionCallExpr*>(node)) {
        for(const auto& value:call->args)visit(value.get());
        for(const auto& value:call->namedArgs)visit(value.value.get());
        visit(call->filter.get());
    } else if(const auto* conditional=dynamic_cast<const CaseExpr*>(node)) {
        visit(conditional->switchExpr.get());
        for(const auto& arm:conditional->whenClauses) {
            visit(arm.first.get()); visit(arm.second.get());
        }
        visit(conditional->elseExpr.get());
    }
}

static bool mergeReturningHasQuery(const MergeStmt& statement) {
    bool hasQuery = false;
    std::set<ReturningSourceKey> unusedReferences;
    for (const auto& item : statement.returning) {
        returningSourceReferences(item.expr.get(), nullptr, unusedReferences, false, &hasQuery);
        if (hasQuery) return true;
    }
    return false;
}

struct StructuredSourceRelation {
    const FromItem* occurrence = nullptr;
    std::string requestedName;
    std::string resolvedName;
    std::string qualifier;
    TableSchema schema;
    std::vector<std::map<std::string, std::string>> rows;
    GeneratedRelationPtr generation;
    std::optional<QueryRowDescriptor> queryDescriptor;
    PreparedQueryRows queryRows;
    std::function<bool(size_t, std::vector<ExprValue>&)> readQuery;
    TriggerTransitionRelationPtr triggerTransition;
    const PreparedQueryRows& typedRows() const {
        return triggerTransition ? triggerTransition->rows : queryRows;
    }
};

using StructuredSourceCell = std::variant<const std::map<std::string, std::string>*,
                                          const std::vector<ExprValue>*>;
using StructuredSourceTuple = std::vector<StructuredSourceCell>;

using ReturningSourceRow=std::map<size_t,ExprValue>;
struct MergeReturningSourceRows {
    const FromItem* occurrence=nullptr;
    DatumMetadataContextPtr metadata;
    std::set<size_t> columns;
    std::set<size_t> inputColumns; // stored dependencies of genuinely returned virtuals
    TableSchema schema;
    std::vector<ReturningSourceRow> rows;
};
struct MergeReturningSourceStore {
    const std::set<ReturningSourceKey>& references;
    std::map<size_t,MergeReturningSourceRows> sources;
    explicit MergeReturningSourceStore(const std::set<ReturningSourceKey>& value):references(value){}
    bool expands(const std::string& qualifier) const {
        return references.count({"", "", "*"}) || references.count({"", qualifier, "*"});
    }
};

bool validateStructuredExpression(
    Expr* expr, const TableSchema& targetTable,
    const std::string& targetQualifier,
    const std::vector<StructuredSourceRelation>& sources,
    ExprEvaluator& evaluator) {
    if (!expr) return false;
    if (const auto* literal = dynamic_cast<const LiteralExpr*>(expr)) {
        return lower(literal->value) != "default";
    }
    if (auto* ref = dynamic_cast<ColumnRefExpr*>(expr)) {
        if (!ref->schema.empty()) return false;
        const std::string& column = ref->column;
        const std::string& qualifier = ref->table;
        for (size_t i = 0; i < sources.size(); ++i) {
            const auto& source = sources[i];
            if (!source.queryDescriptor ||
                (!qualifier.empty() && qualifier != source.qualifier)) continue;
            for (size_t j = 0; j < source.queryDescriptor->size(); ++j) {
                const auto& output = source.queryDescriptor->at(j);
                if (output.name != column) continue;
                if (ref->binding || (qualifier.empty() && findTableColumn(targetTable, column)))
                    throw DbError("42702", "column reference is ambiguous: " + column);
                ref->binding = QueryColumnBinding{0, 4 + i, j, output.type, false,
                                                  output.typeOid, output.typeMetadata};
            }
            if (ref->binding) return true;
            if (!qualifier.empty()) throw DbError("42703", "column does not exist: " + qualifier + "." + column);
        }
        if (qualifier.empty()) return findTableColumn(targetTable, column);
        if (qualifier == identifier(targetQualifier) ||
            qualifier == unqualifiedRelationName(targetQualifier)) {
            return findTableColumn(targetTable, column);
        }
        for (const auto& source : sources) {
            if (qualifier == source.qualifier) {
                return findTableColumn(source.schema, column);
            }
        }
        return false;
    }
    if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(expr)) {
        static const std::set<std::string> supported = {
            "+", "-", "not", "is null", "is not null",
            "is true", "is not true", "is false", "is not false"
        };
        return supported.count(lower(unary->op)) != 0 &&
               validateStructuredExpression(unary->operand.get(), targetTable,
                                             targetQualifier, sources, evaluator);
    }
    if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(expr)) {
        static const std::set<std::string> supported = {
            "and", "or", "=", "<>", "!=", "<", ">", "<=", ">=",
            "+", "-", "*", "/", "%", "^", "||", "like", "not like",
            "ilike", "not ilike", "similar to", "not similar to", "in", "::"
        };
        return supported.count(lower(binary->op)) != 0 &&
               validateStructuredExpression(binary->left.get(), targetTable,
                                             targetQualifier, sources, evaluator) &&
               validateStructuredExpression(binary->right.get(), targetTable,
                                             targetQualifier, sources, evaluator);
    }
    if (const auto* call = dynamic_cast<const FunctionCallExpr*>(expr)) {
        if (isMergeAction(*call))
            throw DbError("42601", "MERGE_ACTION() can only be used in the RETURNING list of a MERGE command");
        if (!evaluator.hasFunction(call->funcName) || call->distinct || call->filter ||
            call->hasOver || !call->namedArgs.empty() || !call->orderBy.empty() || !call->aggregateOrderKeys.empty()) {
            return false;
        }
        for (const auto& arg : call->args) {
            if (!validateStructuredExpression(arg.get(), targetTable, targetQualifier,
                                               sources, evaluator)) {
                return false;
            }
        }
        return true;
    }
    if (const auto* cast = dynamic_cast<const CastExpr*>(expr)) {
        return validateStructuredExpression(cast->operand.get(), targetTable,
                                            targetQualifier, sources, evaluator);
    }
    if (const auto* caseExpr = dynamic_cast<const CaseExpr*>(expr)) {
        if (caseExpr->switchExpr &&
            !validateStructuredExpression(caseExpr->switchExpr.get(), targetTable,
                                           targetQualifier, sources, evaluator)) {
            return false;
        }
        for (const auto& clause : caseExpr->whenClauses) {
            if (!validateStructuredExpression(clause.first.get(), targetTable,
                                               targetQualifier, sources, evaluator) ||
                !validateStructuredExpression(clause.second.get(), targetTable,
                                               targetQualifier, sources, evaluator)) {
                return false;
            }
        }
        return !caseExpr->elseExpr ||
               validateStructuredExpression(caseExpr->elseExpr.get(), targetTable,
                                            targetQualifier, sources, evaluator);
    }
    if (const auto* array = dynamic_cast<const ArrayExpr*>(expr)) {
        for (const auto& element : array->elements) {
            if (!validateStructuredExpression(element.get(), targetTable,
                                               targetQualifier, sources, evaluator)) {
                return false;
            }
        }
        return true;
    }
    if (const auto* row = dynamic_cast<const RowExpr*>(expr)) {
        for (const auto& element : row->elements) {
            if (!validateStructuredExpression(element.get(), targetTable,
                                               targetQualifier, sources, evaluator)) {
                return false;
            }
        }
        return true;
    }
    return false;
}

bool validateUpdateFromExpression(Expr* expr,
                                  const TableSchema& targetTable,
                                  const std::string& targetQualifier,
                                  const TableSchema& sourceTable,
                                  const std::string& sourceQualifier,
                                  ExprEvaluator& evaluator) {
    StructuredSourceRelation source;
    source.qualifier = sourceQualifier;
    source.schema = sourceTable;
    return validateStructuredExpression(expr, targetTable, targetQualifier,
                                         {source}, evaluator);
}

RowContext structuredRelationContext(
    const std::map<std::string, std::string>& targetValues,
    const TableSchema& targetTable, const std::string& targetQualifier,
    const std::vector<StructuredSourceRelation>& sources,
    const StructuredSourceTuple& sourceRows,
    const std::string& currentDB,bool targetPresent=true,
    const GeneratedRelationPtr& targetGeneration={}) {
    RowContext context;
    auto addValues = [&](const std::map<std::string, std::string>& values,
                         const TableSchema& table,
                         const std::vector<std::string>& qualifiers,
                         bool unqualified,bool present,const GeneratedRelationPtr& generation,size_t sourceOrdinal) {
        const auto& actualGeneration=generation;
        if(!actualGeneration && std::any_of(table.cols.begin(),table.cols.end(),
            [](const Column& column){return column.generatedKind=='v';}))
            throw DbError("XX000","generated relation consumer has no statement declaration");
        for (size_t i = 0; i < table.len(); ++i) {
            const std::string& column = table.cols[i].dataName;
            if(actualGeneration && table.cols[i].generatedKind=='v')continue;
            const auto it = values.find(column);
            const bool isNull = it == values.end() ||
                                isStructuredNull(it->second);
            const ExprValue value(table.cols[i].dataType+(table.cols[i].generatedKind=='v' && table.cols[i].isArray?"[]":""),
                                  isNull ? std::string{} : it->second, isNull);
            if(actualGeneration && table.cols[i].generatedKind!='v') {
                if(present && it==values.end())throw DbError("XX000","generated source omitted a real stored tuple input");
                auto actual=value;actual.typeName=ExprHelper::canonicalResultTypeName(table.cols[i].dataType+(table.cols[i].isArray?"[]":""));
                context.setBoundColumn(sourceOrdinal,i,std::move(actual));
            }
            if (unqualified) context.set(column, value);
            for (const auto& qualifier : qualifiers) {
                if (!qualifier.empty()) context.set(qualifier + "." + column, value);
            }
        }
        attachGeneratedNames(context,actualGeneration,qualifiers,unqualified,present,sourceOrdinal);
    };
    addValues(targetValues, targetTable,
              {identifier(targetQualifier), unqualifiedRelationName(targetQualifier)}, true,targetPresent,targetGeneration,0);
    for (size_t i = 0; i < sources.size(); ++i) {
        if (const auto& descriptor = sources[i].queryDescriptor) {
            const auto* row = i < sourceRows.size()
                ? std::get<const std::vector<ExprValue>*>(sourceRows[i]) : nullptr;
            for (size_t j = 0; j < descriptor->size(); ++j)
                context.setBoundColumn(4 + i, j, row ? row->at(j) :
                    ExprValue(descriptor->at(j).type, "", true));
            continue;
        }
        const std::map<std::string,std::string> absent;
        const auto* row = i < sourceRows.size()
            ? std::get<const std::map<std::string, std::string>*>(sourceRows[i]) : nullptr;
        addValues(row ? *row : absent, sources[i].schema,
                  {identifier(sources[i].qualifier),
                   unqualifiedRelationName(sources[i].qualifier)}, false, row != nullptr, sources[i].generation, 4 + i);
    }
    return context;
}

RowContext updateFromContext(const std::map<std::string, std::string>& targetValues,
                             const TableSchema& targetTable,
                             const std::string& targetQualifier,
                             const std::map<std::string, std::string>& sourceValues,
                             const TableSchema& sourceTable,
                             const std::string& sourceQualifier,const std::string& currentDB,
                             const GeneratedRelationPtr& targetGeneration,
                             const GeneratedRelationPtr& sourceGeneration) {
    StructuredSourceRelation source;
    source.qualifier = sourceQualifier;
    source.schema = sourceTable;
    source.generation=sourceGeneration;
    const StructuredSourceTuple rows = {&sourceValues};
    return structuredRelationContext(targetValues, targetTable, targetQualifier,
                                     {source}, rows,currentDB,true,targetGeneration);
}

struct MergeHeapKeyFilter {
    StoredIntegerField field;
    size_t column;
    const std::vector<int64_t>& keys;
    bool keepNulls;
};

static void decodeStructuredRow(const std::string& database, const TableSchema& table,
        const std::string& row, std::map<std::string, std::string>& values,
        ReturningSourceRow* returned, const DatumMetadataContext* metadata,
        const std::set<size_t>* columns) {
    values.clear();
    if (returned) returned->clear();
    for (size_t i = 0; i < table.len(); ++i) {
        const auto& column = table.cols[i];
        if (column.generatedKind == 'v') continue;
        bool isNull = false;
        auto value = g_engine.extractColumnValue(row, table, i, database, true, &isNull);
        if (returned && columns && columns->count(i)) {
            ExprValue cell(ExprHelper::canonicalResultTypeName(
                column.dataType + (column.isArray ? "[]" : "")), value, isNull);
            DatumTypePtr declaration;
            if (metadata) {
                const auto found = metadata->columns.find(column.dataName);
                if (found != metadata->columns.end()) declaration = found->second;
            }
            if (stored_regtype_detail::columnType(column.dataType)) {
                const auto catalog = regtype_detail::metadata(g_engine, database);
                cell = stored_regtype_detail::load(value, column.isArray, isNull, catalog,
                    currentSession(), declaration, column.dataType);
            }
            if (column.isArray) (void)compound_value_detail::decodeArrayStorageInput(cell, declaration);
            cell.collation = column.collation;
            returned->emplace(i, std::move(cell));
        }
        values.emplace(column.dataName, isNull ? structuredNullValue() : std::move(value));
    }
}

bool collectTableRows(const std::string& currentDB, const std::string& tableName,
                      const TableSchema& table, const std::string& command,
                      std::vector<std::map<std::string, std::string>>& rows,
                      std::vector<ReturningSourceRow>* returningRows=nullptr,
                      const DatumMetadataContext* metadata=nullptr,
                      const std::set<size_t>* returningColumns=nullptr,
                      std::vector<int64_t>* rowIds=nullptr,
                      const MergeHeapKeyFilter* keyFilter=nullptr) {
    std::vector<bool> nulls;
    const bool ok = g_engine.forEachVisibleRow(
        currentDB, tableName, command,
        [&](uint32_t page, uint16_t slot, const char* data, size_t len) {
        std::optional<detail::ScopedStoredRowNullBitmap> bitmap;
        if (keyFilter && StorageEngine::captureCurrentScanNullBitmap(table, data, len, nulls)) {
            if (nulls[keyFilter->column]) {
                if (!keyFilter->keepNulls) return;
            } else if (const auto key = keyFilter->field.read(std::string_view(data, len));
                       key && !std::binary_search(keyFilter->keys.begin(), keyFilter->keys.end(), *key)) {
                return;
            }
            bitmap.emplace(table, nulls);
        }
        auto* cells = returningRows ? &returningRows->emplace_back() : nullptr;
        decodeStructuredRow(currentDB, table, std::string(data, len), rows.emplace_back(),
                            cells, metadata, returningColumns);
        if (rowIds) rowIds->push_back(StorageEngine::encodeRid(page, slot));
    });
    return ok;
}

enum class StructuredRelationResult { Success, Unsupported, Error };

static bool collectStructuredTableRows(const std::string& database, StructuredSourceRelation& source,
                                       MergeReturningSourceRows* capture) {
    return collectTableRows(database, source.resolvedName, source.schema, "SELECT", source.rows,
        capture ? &capture->rows : nullptr, capture ? capture->metadata.get() : nullptr,
        capture ? &capture->inputColumns : nullptr);
}

StructuredRelationResult collectStructuredRelations(
    const FromItem* item, Session& s, const std::string& targetQualifier,
    std::vector<StructuredSourceRelation>& sources,
    std::vector<Expr*>& joinPredicates,
    MergeReturningSourceStore* returningStore=nullptr,
    const std::string* resolvedTable=nullptr, bool routineTransitions = false, bool deferTableRead = false,
    const MergeQueryInputs* querySources = nullptr, const TableSchema* mergeTarget = nullptr) {
    if (!item) return StructuredRelationResult::Unsupported;
    if (querySources && querySources->source) if (auto query = querySources->source(item)) {
        auto& source = sources.emplace_back();
        source.occurrence = item;
        source.qualifier = std::move(query->qualifier);
        source.queryDescriptor = std::move(query->columns);
        source.readQuery = std::move(query->read);
        if (returningStore) for (size_t i = 0; i < source.queryDescriptor->size(); ++i) {
            const auto& column = source.queryDescriptor->at(i);
            const bool unqualified = returningStore->references.count({"", "", column.name}) != 0;
            if (unqualified && mergeTarget && findTableColumn(*mergeTarget, column.name))
                throw DbError("42702", "column reference is ambiguous: " + column.name);
            if (!unqualified && !returningStore->expands(source.qualifier) &&
                !returningStore->references.count({"", source.qualifier, column.name})) continue;
            auto& capture = returningStore->sources[sources.size() - 1];
            capture.occurrence = item;
            capture.columns.insert(i);
        }
        return StructuredRelationResult::Success;
    }
    if (item->type == FromItem::Type::Table) {
        if (routineTransitions) if (auto named = routineTriggerTransition(g_engine, s.currentDB, item->tableName)) {
            StructuredSourceRelation source;
            source.occurrence = item;
            source.qualifier = item->alias.empty() ? named->name : identifier(item->alias);
            if (source.qualifier == targetQualifier ||
                std::any_of(sources.begin(), sources.end(), [&](const auto& other) {
                    return source.qualifier == other.qualifier;
                }))
                throw DbError("42712", "table name specified more than once: " + source.qualifier);
            source.queryDescriptor.emplace(std::move(named->columns));
            source.triggerTransition = std::move(named->triggerTransition);
            auto& fields = *source.queryDescriptor;
            if (item->columnAliases.size() > fields.size())
                throw DbError("42P10", "MERGE source has fewer columns than column aliases");
            for (size_t i = 0; i < item->columnAliases.size(); ++i)
                fields[i].name = identifier(item->columnAliases[i]);
            if (returningStore) for (size_t i = 0; i < fields.size(); ++i) {
                const auto& name = fields[i].name;
                if (!returningStore->expands(source.qualifier) &&
                    !returningStore->references.count({"", source.qualifier, name}) &&
                    !returningStore->references.count({"", "", name})) continue;
                auto& capture = returningStore->sources[sources.size()];
                capture.occurrence = item;
                capture.columns.insert(i);
            }
            sources.push_back(std::move(source));
            return StructuredRelationResult::Success;
        }
        const std::string requestedName = identifier(item->tableName);
        if (requestedName.empty()) return StructuredRelationResult::Unsupported;
        const std::string resolvedName = resolvedTable ? *resolvedTable : resolveTable(s, requestedName);
        if (g_engine.viewExists(s.currentDB, requestedName) ||
            g_engine.isMaterializedView(s.currentDB, requestedName) ||
            !g_engine.tableExists(s.currentDB, resolvedName)) {
            return StructuredRelationResult::Unsupported;
        }
        if (!checkTablePrivilege(s, requestedName,
                                 StorageEngine::TablePrivilege::Select)) {
            return StructuredRelationResult::Error;
        }
        StructuredSourceRelation source;
        source.occurrence = item;
        source.requestedName = requestedName;
        source.resolvedName = resolvedName;
        source.qualifier = item->alias.empty()
            ? unqualifiedRelationName(requestedName)
            : identifier(item->alias);
        if (source.qualifier.empty() ||
            source.qualifier == identifier(targetQualifier) ||
            std::any_of(sources.begin(), sources.end(), [&](const auto& existing) {
                return existing.qualifier == source.qualifier;
            })) {
            return StructuredRelationResult::Unsupported;
        }
        source.schema = g_engine.getTableSchema(s.currentDB, resolvedName);
        if(std::any_of(source.schema.cols.begin(),source.schema.cols.end(),[](const Column& c){return c.generatedKind=='v';}))
            source.generation=freezeGeneratedInput(source.schema,s.currentDB,resolvedName);
        std::set<size_t> returned;
        if(returningStore)for(size_t i=0;i<source.schema.len();++i)
            if(returningStore->expands(source.qualifier) ||
               returningStore->references.count({"",source.qualifier,source.schema.cols[i].dataName}))returned.insert(i);
        MergeReturningSourceRows* capture=nullptr;
        if(!returned.empty()) {
            capture=&returningStore->sources[sources.size()];
            capture->occurrence=item;capture->columns=std::move(returned);
            capture->metadata=g_engine.prepareDatumMetadataContext(s.currentDB,resolvedName);
            capture->schema=source.schema;capture->inputColumns=capture->columns;
            bool generatedRead=false;
            for(const auto ordinal:capture->columns)generatedRead=generatedRead||source.schema.cols[ordinal].generatedKind=='v';
            if(generatedRead)for(size_t ordinal=0;ordinal<source.schema.len();++ordinal)
                if(source.schema.cols[ordinal].generatedKind!='v')capture->inputColumns.insert(ordinal);
        }
        // Capture only requested true attribute ordinals, in either format.
        // In particular REGTYPE identity is required by SQL evaluation too.
        if (!deferTableRead && !collectStructuredTableRows(s.currentDB, source, capture)) {
            return StructuredRelationResult::Unsupported;
        }
        sources.push_back(std::move(source));
        return StructuredRelationResult::Success;
    }

    if (item->type != FromItem::Type::Join || !item->left || !item->right) {
        return StructuredRelationResult::Unsupported;
    }
    const std::string joinType = lower(item->joinType);
    // Outer joins require NULL-extended rows and are deliberately kept on the
    // legacy path until the structured relation executor models them exactly.
    if (joinType != "inner" && joinType != "cross") {
        return StructuredRelationResult::Unsupported;
    }
    if (!item->usingCols.empty()) return StructuredRelationResult::Unsupported;
    const size_t sourceCount = sources.size();
    const auto leftResult = collectStructuredRelations(
        item->left.get(), s, targetQualifier, sources, joinPredicates, returningStore, nullptr,
        routineTransitions, deferTableRead, querySources, mergeTarget);
    if (leftResult != StructuredRelationResult::Success) return leftResult;
    const auto rightResult = collectStructuredRelations(
        item->right.get(), s, targetQualifier, sources, joinPredicates, returningStore, nullptr,
        routineTransitions, deferTableRead, querySources, mergeTarget);
    if (rightResult != StructuredRelationResult::Success) return rightResult;
    if (item->joinCondition) joinPredicates.push_back(item->joinCondition.get());
    if (sources.size() <= sourceCount) return StructuredRelationResult::Unsupported;
    return StructuredRelationResult::Success;
}

bool structuredPredicateMatches(const Expr* expression, const RowContext& context,
                                ExprEvaluator& evaluator, bool& evaluationFailed) {
    if (!expression) return true;
    const ExprValue result = evaluator.eval(expression, context);
    // SQL NULL predicates are valid and simply do not select a row; only an
    // evaluator failure or a non-boolean, non-NULL result is unsupported.
    if (result.isNull) return false;
    if (result.isUnknown() || result.typeName == "unknown" ||
        result.typeName != "boolean") {
        evaluationFailed = true;
        return false;
    }
    return result.asBool();
}

bool findStructuredMatch(
    const std::map<std::string, std::string>& targetValues,
    const TableSchema& targetTable, const std::string& targetQualifier,
    const std::vector<StructuredSourceRelation>& sources,
    const std::vector<Expr*>& joinPredicates, const Expr* whereClause,
    const std::string& currentDB,
    const std::function<bool(const RowContext&, const StructuredSourceTuple&)>& consumer,
    bool& evaluationFailed,const GeneratedRelationPtr& targetGeneration) {
    StructuredSourceTuple sourceRows;
    std::function<bool(size_t)> visit = [&](size_t index) {
        if (index < sources.size()) {
            for (const auto& row : sources[index].rows) {
                sourceRows.push_back(&row);
                if (visit(index + 1)) return true;
                sourceRows.pop_back();
                if (evaluationFailed) return true;
            }
            return false;
        }

        const RowContext context = structuredRelationContext(
            targetValues, targetTable, targetQualifier, sources, sourceRows,currentDB,true,targetGeneration);
        ExprEvaluator evaluator;
        evaluator.setCurrentDB(currentDB);
        for (Expr* predicate : joinPredicates) {
            if (!structuredPredicateMatches(predicate, context, evaluator,
                                            evaluationFailed)) {
                return evaluationFailed;
            }
        }
        if (!structuredPredicateMatches(whereClause, context, evaluator,
                                        evaluationFailed)) {
            return evaluationFailed;
        }
        return consumer(context, sourceRows);
    };
    const bool matched = visit(0);
    return matched && !evaluationFailed;
}

bool evaluateUpdateFromExpression(
    const Expr* expression,
    const std::map<std::string, std::string>& targetValues,
    const TableSchema& targetTable,
    const std::string& targetQualifier,
    const std::map<std::string, std::string>& sourceValues,
    const TableSchema& sourceTable,
    const std::string& sourceQualifier,
    const std::string& currentDB,
    std::string& value,const GeneratedRelationPtr& targetGeneration,
    const GeneratedRelationPtr& sourceGeneration) {
    StructuredSourceRelation source;
    source.qualifier = sourceQualifier;
    source.schema = sourceTable;
    source.generation=sourceGeneration;
    const StructuredSourceTuple rows = {&sourceValues};
    ExprEvaluator evaluator;
    evaluator.setCurrentDB(currentDB);
    const ExprValue result = evaluator.eval(
        expression, structuredRelationContext(targetValues, targetTable, targetQualifier,
                                              {source}, rows,currentDB,true,targetGeneration));
    if (result.isUnknown() || result.typeName == "unknown") return false;
    if (result.isNull) {
        value = "NULL";
        return true;
    }
    value = stored_regtype_detail::storageText(result);
    if (result.typeName == "boolean") {
        if (value == "t") value = "1";
        else if (value == "f") value = "0";
    }
    return true;
}

bool evaluateStructuredExpression(
    const Expr* expression,
    const std::map<std::string, std::string>& targetValues,
    const TableSchema& targetTable, const std::string& targetQualifier,
    const std::vector<StructuredSourceRelation>& sources,
    const StructuredSourceTuple& sourceRows,
    const std::string& currentDB, std::string& value,
    const GeneratedRelationPtr& targetGeneration) {
    ExprEvaluator evaluator;
    evaluator.setCurrentDB(currentDB);
    const ExprValue result = evaluator.eval(
        expression, structuredRelationContext(targetValues, targetTable, targetQualifier,
                                              sources, sourceRows,currentDB,true,targetGeneration));
    if (result.isUnknown() || result.typeName == "unknown") return false;
    if (result.isNull) {
        value = "NULL";
        return true;
    }
    value = stored_regtype_detail::storageText(result);
    if (result.typeName == "boolean") {
        if (value == "t") value = "1";
        else if (value == "f") value = "0";
    }
    return true;
}

bool evaluateStructuredSqlExpression(
    const Expr* expression, const Column& column, const RowContext& context,
    ExprEvaluator& evaluator, const std::string& currentDB, SqlCell& value) {
    ExprValue result = evaluator.eval(expression, context);
    if (column.dataType == "oid" && !result.isUnknown()) {
        const auto* literal = dynamic_cast<const LiteralExpr*>(expression);
        const auto input = assignment_input_detail::unknownLiteral(literal) &&
            ExprHelper::inferParsedInputType(literal) == "unknown"
            ? "unknown" : result.typeName;
        validateAssignmentInput({column.dataName, "oid"}, expression, input);
        result = coerceEvaluatedAssignment(std::move(result), "oid", currentDB);
    }
    if (result.isNull) {
        value = std::nullopt;
        return true;
    }
    if (result.isUnknown() || result.typeName == "unknown") return false;
    std::string evaluated = stored_regtype_detail::storageText(result);
    if (result.typeName == "boolean") {
        if (evaluated == "t") evaluated = "1";
        else if (evaluated == "f") evaluated = "0";
    }
    value = std::move(evaluated);
    return true;
}

bool evaluateUpdateExpression(const Expr* expression,
                              const SqlRow& source,
                              const TableSchema& table,
                              const std::string& targetTable,
                              const std::string& currentDB,
                              SqlCell& value,const GeneratedRelationPtr& generation) {
    ExprEvaluator evaluator;
    evaluator.setCurrentDB(currentDB);
    const ExprValue result = evaluator.eval(
        expression, updateContext(source, table, targetTable,generation));
    if (result.isUnknown() || result.typeName == "unknown") return false;
    if (result.isNull) {
        value = std::nullopt;
        return true;
    }
    std::string evaluated = stored_regtype_detail::storageText(result);
    if (result.typeName == "boolean") {
        if (evaluated == "t") evaluated = "1";
        else if (evaluated == "f") evaluated = "0";
    }
    value = std::move(evaluated);
    return true;
}

bool evaluateReturningExpression(const Expr* expression,
                                 const ReturningRowImage& image,
                                 const TableSchema& table,
                                 const std::string& currentDB,
                                 std::string& value,
                                 bool& isNull,
                                 std::string& typeName,
                                 ExprValue* owningValue = nullptr,
                                 const DatumMetadataContext* datumMetadata = nullptr,
                                 const ReturningSourceCells* sourceCells = nullptr) {
    ExprEvaluator evaluator;
    evaluator.setCurrentDB(currentDB);
    ExprValue result = evaluator.eval(
        expression, returningContext(image,table,datumMetadata,sourceCells));
    if (!result.isNull &&
        (result.isUnknown() || result.typeName == "unknown")) {
        return false;
    }
    isNull = result.isNull;
    value = isNull ? std::string{} : result.value;
    typeName = result.typeName;
    if(owningValue)*owningValue=std::move(result);
    return true;
}

void publishMutationCount(const std::string& command, size_t affectedRows) {
    g_lastDmlResult = {};
    g_lastDmlResult.available = true;
    g_lastDmlResult.metadataOnly = true;
    g_lastDmlResult.commandOnly = true;
    g_lastDmlResult.commandTag = (command == "INSERT" ? "INSERT 0 " : command + " ") +
        std::to_string(affectedRows);
}


bool publishReturning(const std::vector<ReturningProjection>& projections,
                      const TableSchema& table,
                      const std::string& currentDB,
                      const std::vector<ReturningRowImage>& images,
                      const std::string& command,
                      const std::vector<ReturningSourceCellsPtr>* sourceImages=nullptr,
                      DmlResult* bufferedResult=nullptr) {
    auto& result = bufferedResult ? *bufferedResult : g_lastDmlResult;
    if (!bufferedResult || !result.available) {
        result = {};
        result.available = true;
        for (const auto& projection : projections) {
            result.columns.push_back(projection.name);
            result.columnTypes.push_back(projection.typeName);
            if (typedResultCaptureRequested()) {
                if (!result.typedRowDescriptor) result.typedRowDescriptor.emplace();
                const auto& declaration = projection.typeMetadata;
                result.typedRowDescriptor->push_back({projection.name, projection.typeName, false, 0,
                    declaration ? declaration->actualOid : 0, declaration ? declaration->effectiveTypeMod : -1,
                    declaration});
            }
        }
        if (typedResultCaptureRequested()) result.typedRows.emplace();
    }
    const auto totalRows = result.rows.size() + images.size();
    result.commandTag = (command == "INSERT" ? "INSERT 0 " : command + " ") + std::to_string(totalRows);
    if (!bufferedResult) {
        result.rows.reserve(totalRows);
        result.nulls.reserve(totalRows);
    }
    if(sourceImages && sourceImages->size()!=images.size())
        throw DbError("XX000","MERGE RETURNING source image count mismatch");
    size_t imageIndex=0;
    for (const auto& image : images) {
        const auto* sourceCells=sourceImages?sourceImages->at(imageIndex).get():nullptr;
        std::optional<RowContext> sourceContext;
        std::optional<ExprEvaluator> sourceReader;
        std::vector<std::string> row;
        std::vector<bool> nulls;
        row.reserve(projections.size());
        nulls.reserve(projections.size());
        std::vector<ExprValue> owning;
        if(result.typedRows)owning.reserve(projections.size());
        for (size_t i = 0; i < projections.size(); ++i) {
            const auto& projection = projections[i];
            std::string value;
            bool isNull = false;
            ExprValue owned;
            bool loadedStoredReference = false;
            if (projection.expression == nullptr) {
                if (projection.source == ReturningProjection::Source::Action) {
                    isNull = image.action.empty();
                    value = isNull ? "NULL" : image.action;
                } else if (projection.sourceColumn) {
                    if (!sourceContext) {
                        sourceContext.emplace();
                        addReturningSourceCells(*sourceContext, sourceCells);
                        sourceReader.emplace();
                        sourceReader->setCurrentDB(currentDB);
                    }
                    const auto& column = *projection.sourceColumn;
                    owned = sourceReader->readBoundColumn(column.sourceOrdinal, column.columnOrdinal, *sourceContext);
                    isNull = owned.isNull;
                    value = isNull ? "NULL" : owned.value;
                    loadedStoredReference = true;
                } else {
                    const SqlRow& source = returningSourceRow(
                        image, projection.source);
                    const auto it = source.find(projection.column);
                    size_t generatedOrdinal=0;
                    while(generatedOrdinal<table.len() && table.cols[generatedOrdinal].dataName!=projection.column)++generatedOrdinal;
                    const bool virtualColumn=generatedOrdinal<table.len() && table.cols[generatedOrdinal].generatedKind=='v';
                    isNull = it == source.end() || !it->second;
                    value = isNull ? "NULL" : *it->second;
                    if(virtualColumn) {
                        const auto context=returningContext(image,table,projection.datumMetadata.get());
                        ExprEvaluator reader;reader.setCurrentDB(currentDB);
                        owned=reader.readBoundColumn(static_cast<size_t>(projection.source),generatedOrdinal,context);
                        isNull=owned.isNull;value=isNull?"NULL":owned.value;loadedStoredReference=true;
                    }
                    if(!virtualColumn && stored_regtype_detail::columnType(projection.typeName)) {
                        // Star projections consume the same genuine stored source
                        // as expression projections, before rendering its value.
                        for(size_t ordinal=0;ordinal<table.len();++ordinal) {
                            const auto& column=table.cols[ordinal];
                            if(column.dataName!=projection.column)continue;
                            if(column.generatedKind!='v' &&
                               stored_regtype_detail::columnType(column.dataType)) {
                                const auto* session=currentSession();
                                const auto catalog=regtype_detail::metadata(g_engine,currentDB);
                                owned=stored_regtype_detail::load(isNull?std::string{}:*it->second,
                                    column.isArray,isNull,catalog,session,projection.typeMetadata,column.dataType);
                                value=isNull?"NULL":owned.value;
                                loadedStoredReference=true;
                            }
                            break;
                        }
                    }
                }
            } else {
                std::string typeName;
                if (!evaluateReturningExpression(
                        projection.expression.get(), image, table,
                        currentDB, value, isNull, typeName,
                        result.typedRows ? &owned : nullptr,projection.datumMetadata.get(),sourceCells)) {
                    std::cout << "RETURNING expression evaluation failed"
                              << std::endl;
                    result = {};
                    return false;
                }
                if (!typeName.empty() && typeName != "unknown") {
                    result.columnTypes[i] = typeName;
                }
                if (isNull) value = "NULL";
            }
            if(result.typedRows) {
                if(projection.expression == nullptr) {
                    if(projection.source == ReturningProjection::Source::Action)
                        owned=ExprValue("text",value,isNull);
                    else if(!loadedStoredReference) {
                        size_t ordinal=0;
                        while(ordinal<table.len() && table.cols[ordinal].dataName!=projection.column)++ordinal;
                        if(ordinal==table.len())throw DbError("XX000","RETURNING source column lost its ordinal");
                        const auto context=returningContext(image,table,projection.datumMetadata.get());
                        ExprEvaluator reader;reader.setCurrentDB(currentDB);
                        owned=reader.readBoundColumn(static_cast<size_t>(projection.source),ordinal,context);
                    }
                }
                owning.push_back(std::move(owned));
            }
            row.push_back(std::move(value));
            nulls.push_back(isNull);
        }
        result.rows.push_back(std::move(row));
        result.nulls.push_back(std::move(nulls));
        if(result.typedRows)result.typedRows->push_back(std::move(owning));
        ++imageIndex;
    }
    return true;
}

// Legacy INSERT/target-only UPDATE still own their physical mutation loop,
// but RETURNING must consume the same wholly bound AST as the input. A raw
// scalar-query literal is not a text datum, and copying it into ExprEvaluator
// loses its query host, correlations and declared result descriptor.
class PreparedReturningExecution {
    PreparedQueryExecution& execution_;
    const Stmt* statement_;
    const std::vector<SelectItem>& items_;
    const TableSchema& table_;
    const std::string currentDB_;
    const PreparedQuery::SourceRange* target_ = nullptr;
    const PreparedQuery::SourceRange* action_ = nullptr;
    std::vector<size_t> mergeSources_;
    std::vector<std::pair<const PreparedQuery::SourceRange*, ReturningProjection::Source>> images_;
    std::map<const Expr*, std::vector<std::pair<size_t, size_t>>> stars_;

    static bool star(const Expr* expression) {
        const auto* column = dynamic_cast<const ColumnRefExpr*>(expression);
        return isStarProjection(expression) || (column && column->isWildcard);
    }
public:
    PreparedReturningExecution(PreparedQueryExecution& execution, const Stmt* statement,
                               const std::vector<SelectItem>& items,
                               const ReturningBinding& binding,
                               const TableSchema& table, const std::string& currentDB,
                               std::vector<size_t> mergeSources = {})
        : execution_(execution), statement_(statement), items_(items),
          table_(table), currentDB_(currentDB), mergeSources_(std::move(mergeSources)) {
        for (const auto& range : execution_.query().sourceRanges) {
            if (range.owner != statement_ || range.source || range.mergedUsing || range.cteStatement)
                continue;
            if (range.name == mergeActionRangeName()) {
                action_ = &range;
            } else if (!range.relationName.empty()) {
                if (target_) throw DbError("XX000", "RETURNING has multiple physical target occurrences");
                target_ = &range;
            } else if (!binding.oldName.empty() && range.name == binding.oldName) {
                images_.emplace_back(&range, ReturningProjection::Source::Old);
            } else if (!binding.newName.empty() && range.name == binding.newName) {
                images_.emplace_back(&range, ReturningProjection::Source::New);
            }
        }
        if (!target_) throw DbError("XX000", "RETURNING lost its prepared target occurrence");
        for (const auto& item : items_) {
            if (!star(item.expr.get())) {
                // PostgreSQL plans structural constants, including those in
                // scalar children, before a DEFAULT constraint or empty
                // input can hide their errors. This never runs volatile
                // routines or caches row-dependent child query results.
                execution_.planExpressionConstants(item.expr.get());
                execution_.prepareExpression(item.expr.get());
                continue;
            }
            const auto* column = dynamic_cast<const ColumnRefExpr*>(item.expr.get());
            if (!column && statement_->command == SqlCommand::Merge) {
                auto& cells = stars_[item.expr.get()];
                for (const auto ordinal : mergeSources_) {
                    const auto& source = execution_.sourceRange(ordinal);
                    for (size_t i = 0; i < source.columns.size(); ++i)
                        if (!source.hiddenUnqualified.count(source.columns[i].name))
                            cells.emplace_back(source.ordinal, i);
                }
                for (size_t i = 0; i < target_->columns.size(); ++i)
                    cells.emplace_back(target_->ordinal, i);
                continue;
            }
            const PreparedQuery::SourceRange* source = column ? nullptr : target_;
            if (column) for (const auto& range : execution_.query().sourceRanges) {
                if (range.owner != statement_ || range.name != column->table ||
                    (!column->schema.empty() && range.schema != column->schema)) continue;
                if (source) throw DbError("XX000", "RETURNING star has multiple prepared occurrences");
                source = &range;
            }
            if (!source) throw DbError("XX000", "RETURNING star lost its prepared occurrence");
            auto& cells = stars_[item.expr.get()];
            for (size_t i = 0; i < source->columns.size(); ++i)
                if (column || !source->hiddenUnqualified.count(source->columns[i].name))
                    cells.emplace_back(source->ordinal, i);
        }
    }

    DmlResult makeResult() const {
        DmlResult output;
        output.available = true;
        const auto& descriptor = execution_.query().statementOutputs.at(statement_);
        const bool captureTyped = typedResultCaptureRequested();
        if (std::any_of(descriptor.begin(), descriptor.end(), [](const auto& column) {
            return column.typeMetadata && column.typeMetadata->kind == DatumKind::Record &&
                column.typeMetadata->actualOid != 2249;
        })) output.rowDescriptor = descriptor;
        if(captureTyped) {
            output.typedRowDescriptor = descriptor;
            output.typedRows.emplace();
        }
        for (const auto& column : descriptor) {
            output.columns.push_back(column.name);
            output.columnTypes.push_back(column.type == "unknown" ? "text"
                : ExprHelper::canonicalResultTypeName(column.type));
        }
        return output;
    }

    void append(const ReturningRowImage& image, DmlResult& output,
                const std::set<std::string>* columnDemand = nullptr,
                const ReturningSourceCells* mergeCells = nullptr) {
        RowContext row = execution_.context();
        const auto set = [&](const PreparedQuery::SourceRange& source, const SqlRow& values,
                             const StorageEngine::OwningSqlRow* generated,bool present) {
            std::vector<ExprValue> cells;
            for (size_t ordinal=0;ordinal<source.columns.size();++ordinal) {
                const auto& column=source.columns[ordinal];
                if(source.generatedRelation && execution_.generatedSourceRead(source.ordinal,ordinal)){cells.emplace_back();continue;}
                const auto found = values.find(column.name);
                if (found == values.end() && columnDemand && !columnDemand->count(column.name)) {
                    cells.emplace_back(column.type, std::string{}, true);
                    continue;
                }
                if ((source.generatedRelation?present:!values.empty()) && found == values.end())
                    throw DbError("XX000", "RETURNING row image lost a bound column");
                const bool isNull = found == values.end() || !found->second;
                ExprValue value(column.type, isNull ? std::string{} : *found->second, isNull);
                // These are the original stored target/OLD/NEW cells, not
                // rendered query outputs. Bind the actual reference datum
                // once before evaluating the original RETURNING expression.
                if(ordinal<table_.len() && table_.cols[ordinal].dataName==column.name &&
                   table_.cols[ordinal].generatedKind!='v' &&
                   stored_regtype_detail::columnType(table_.cols[ordinal].dataType)) {
                    const auto catalog=regtype_detail::metadata(g_engine,currentDB_);
                    value=stored_regtype_detail::load(isNull?std::string{}:*found->second,
                        table_.cols[ordinal].isArray,isNull,catalog,currentSession(),column.typeMetadata,table_.cols[ordinal].dataType);
                }
                // Only this genuine stored OLD/NEW source may decode
                // its declared array input. An already owning datum is
                // retained by the helper; VIRTUAL display is never storage.
                if(output.typedRows && ordinal<table_.len() &&
                   table_.cols[ordinal].dataName==column.name &&
                   table_.cols[ordinal].generatedKind!='v' && table_.cols[ordinal].isArray)
                    (void)compound_value_detail::decodeArrayStorageInput(value,column.typeMetadata);
                if(generated) {
                    const auto actual=generated->find(column.name);
                    if(actual!=generated->end() && compatibleGeneratedDatum(actual->second,value.typeName))
                        value=actual->second;
                }
                cells.push_back(std::move(value));
            }
            execution_.setSourceInputs(row, source.ordinal, cells,present);
        };
        set(*target_, returningSourceRow(image, ReturningProjection::Source::Default),
            returningGeneratedValues(image,ReturningProjection::Source::Default),returningSourcePresent(image,ReturningProjection::Source::Default));
        for (const auto& channel : images_)
            set(*channel.first, returningSourceRow(image, channel.second),
                returningGeneratedValues(image,channel.second),returningSourcePresent(image,channel.second));
        if (action_)
            row.setBoundColumn(action_->ordinal, 0, ExprValue("text", image.action));
        if (mergeCells) {
            std::vector<std::vector<ExprValue>> cells;
            std::vector<bool> present(mergeSources_.size(), false);
            for (const size_t ordinal : mergeSources_) {
                auto& values = cells.emplace_back();
                for (const auto& column : execution_.sourceRange(ordinal).columns)
                    values.emplace_back(column.type, std::string{}, true);
            }
            for (const auto& cell : *mergeCells) {
                // Structured MERGE uses slots 0 through 3 for the target
                // images and action. Its source slots follow in FROM order.
                const size_t source = cell.binding.sourceOrdinal - 4;
                present.at(source) = cell.present;
                if (!cell.generated)
                    cells.at(source).at(cell.binding.columnOrdinal) = cell.value;
            }
            for (size_t i = 0; i < mergeSources_.size(); ++i)
                execution_.setSourceInputs(row, mergeSources_[i], std::move(cells[i]), present[i]);
        }
        std::vector<ExprValue> values;
        for (const auto& item : items_) {
            if (star(item.expr.get())) {
                for (const auto& cell : stars_.at(item.expr.get()))
                    values.push_back(execution_.readSourceColumn(row,cell.first,cell.second));
            } else values.push_back(execution_.evaluate(item.expr.get(), row));
        }
        if (values.size() != output.columns.size())
            throw DbError("XX000", "RETURNING width differs from its prepared descriptor");
        std::vector<std::string> cells;
        std::vector<bool> nulls;
        for (const auto& value : values) {
            cells.push_back(value.isNull ? "NULL" : value.value);
            nulls.push_back(value.isNull);
        }
        output.rows.push_back(std::move(cells));
        output.nulls.push_back(std::move(nulls));
        if(output.typedRows)output.typedRows->push_back(std::move(values));
    }

    static void publishCollected(DmlResult output, const std::string& command) {
        output.commandTag = command == "INSERT" ? "INSERT 0 " + std::to_string(output.rows.size())
                                                : command + " " + std::to_string(output.rows.size());
        g_lastDmlResult = std::move(output);
    }

    bool publish(const std::vector<ReturningRowImage>& rows, const std::string& command,
                 const std::set<std::string>* columnDemand = nullptr) {
        // Publish only the complete result. The caller's statement savepoint
        // owns errors raised while evaluating a result row.
        g_lastDmlResult = {};
        auto output = makeResult();
        for (const auto& image : rows) append(image, output, columnDemand);
        publishCollected(std::move(output), command);
        return true;
    }
};

void printReturningRows(const DmlResult& result) {
    for (const auto& row : result.rows) {
        std::ostringstream line;
        for (size_t i = 0; i < row.size(); ++i) {
            if (i != 0) line << ' ';
            line << row[i];
        }
        std::cout << line.str() << std::endl;
    }
}

bool referencesColumn(const Expr* expr) {
    if (!expr) return false;
    if (dynamic_cast<const ColumnRefExpr*>(expr)) return true;
    if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(expr)) {
        return referencesColumn(unary->operand.get());
    }
    if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(expr)) {
        return referencesColumn(binary->left.get()) ||
               referencesColumn(binary->right.get());
    }
    if (const auto* call = dynamic_cast<const FunctionCallExpr*>(expr)) {
        for (const auto& arg : call->args) {
            if (referencesColumn(arg.get())) return true;
        }
        return false;
    }
    if (const auto* cast = dynamic_cast<const CastExpr*>(expr)) {
        return referencesColumn(cast->operand.get());
    }
    if (const auto* array = dynamic_cast<const ArrayExpr*>(expr)) {
        for (const auto& element : array->elements) {
            if (referencesColumn(element.get())) return true;
        }
        return false;
    }
    if (const auto* row = dynamic_cast<const RowExpr*>(expr)) {
        for (const auto& element : row->elements) {
            if (referencesColumn(element.get())) return true;
        }
    }
    return false;
}

// Collect only expressions whose row accesses are explicit. Unknown syntax
// and whole-row values keep the ordinary full-row contract.
static bool collectUpdateColumnDemand(const Expr* expression,
                                      const TableSchema& table,
                                      std::set<std::string>& columns) {
    if (!expression || expression->preparedSubquery) return false;
    if (const auto* column = dynamic_cast<const ColumnRefExpr*>(expression)) {
        const auto& name = column->column;
        if (name == "*" || column->generatedRead || !column->binding)
            return false;
        const auto& binding = *column->binding;
        if (binding.scopeDepth || binding.mergedUsing || binding.columnOrdinal >= table.len() ||
            table.cols[binding.columnOrdinal].dataName != name) return false;
        columns.insert(name);
        return true;
    }
    if (const auto* literal = dynamic_cast<const LiteralExpr*>(expression))
        return literal->value != "*" && !literal->arraySubquery;
    if (dynamic_cast<const ParameterExpr*>(expression)) return true;
    if (const auto* cast = dynamic_cast<const CastExpr*>(expression))
        return collectUpdateColumnDemand(cast->operand.get(), table, columns);
    if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(expression)) {
        static const std::set<std::string> supported = {"+", "-", "not", "is null", "is not null"};
        return supported.count(lower(unary->op)) &&
            collectUpdateColumnDemand(unary->operand.get(), table, columns);
    }
    if (const auto* update = dynamic_cast<const ArrayUpdate*>(expression)) {
        return std::all_of(update->elements.begin(), update->elements.end(), [&](const auto& child) {
            return collectUpdateColumnDemand(child.get(), table, columns);
        });
    }
    if (const auto* update = dynamic_cast<const RecordFieldUpdate*>(expression)) {
        return std::all_of(update->elements.begin(), update->elements.end(), [&](const auto& child) {
            return collectUpdateColumnDemand(child.get(), table, columns);
        });
    }
    if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(expression)) {
        if (binary->compositeField || binary->op == "::")
            return collectUpdateColumnDemand(binary->left.get(), table, columns);
        static const std::set<std::string> supported = {
            "+", "-", "*", "/", "%", "=", "<>", "!=", "<", ">", "<=", ">=", "and", "or"
        };
        return !binary->rowComparison && supported.count(lower(binary->op)) &&
            collectUpdateColumnDemand(binary->left.get(), table, columns) &&
            collectUpdateColumnDemand(binary->right.get(), table, columns);
    }
    return false;
}

static std::optional<std::set<std::string>> updateColumnDemand(
        const UpdateStmt& statement, const TableSchema& table) {
    if (!table.hasVariableLength() || std::any_of(table.cols.begin(), table.cols.end(),
            [](const Column& column) { return column.generatedKind || !column.generatedExpr.empty(); }))
        return std::nullopt;
    std::set<std::string> columns;
    for (const auto& [name, expression] : statement.setClauses) {
        if (!collectUpdateColumnDemand(expression.get(), table, columns)) return std::nullopt;
        columns.insert(identifier(name));
    }
    if (statement.whereClause &&
        !collectUpdateColumnDemand(statement.whereClause.get(), table, columns)) return std::nullopt;
    for (const auto& item : statement.returning) {
        if (!collectUpdateColumnDemand(item.expr.get(), table, columns)) return std::nullopt;
    }
    return columns;
}

bool usesReturningRowImage(const Expr* expr,
                           const std::set<std::string>& qualifiers) {
    if (!expr) return false;
    if (const auto* ref = dynamic_cast<const ColumnRefExpr*>(expr)) {
        return !ref->table.empty() &&
               qualifiers.count(identifier(ref->table)) != 0;
    }
    if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(expr)) {
        return usesReturningRowImage(unary->operand.get(), qualifiers);
    }
    if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(expr)) {
        return usesReturningRowImage(binary->left.get(), qualifiers) ||
               usesReturningRowImage(binary->right.get(), qualifiers);
    }
    if (const auto* call = dynamic_cast<const FunctionCallExpr*>(expr)) {
        for (const auto& arg : call->args) {
            if (usesReturningRowImage(arg.get(), qualifiers)) return true;
        }
        for (const auto& arg : call->namedArgs) {
            if (usesReturningRowImage(arg.value.get(), qualifiers)) return true;
        }
        if (usesReturningRowImage(call->filter.get(), qualifiers)) return true;
        for (const auto& key : call->aggregateOrderKeys)
            if (usesReturningRowImage(key.expr.get(), qualifiers)) return true;
        if (call->hasOver) {
            for (const auto& partition : call->over.partitionBy) {
                if (usesReturningRowImage(
                        partition.get(), qualifiers)) return true;
            }
            for (const auto& order : call->over.orderBy) {
                if (usesReturningRowImage(
                        order.first.get(), qualifiers)) return true;
            }
            if (usesReturningRowImage(
                    call->over.frameStart.get(), qualifiers) ||
                usesReturningRowImage(
                    call->over.frameEnd.get(), qualifiers)) {
                return true;
            }
        }
        return false;
    }
    if (const auto* cast = dynamic_cast<const CastExpr*>(expr)) {
        return usesReturningRowImage(cast->operand.get(), qualifiers);
    }
    if (const auto* caseExpr = dynamic_cast<const CaseExpr*>(expr)) {
        if (usesReturningRowImage(
                caseExpr->switchExpr.get(), qualifiers)) return true;
        for (const auto& clause : caseExpr->whenClauses) {
            if (usesReturningRowImage(clause.first.get(), qualifiers) ||
                usesReturningRowImage(clause.second.get(), qualifiers)) {
                return true;
            }
        }
        return usesReturningRowImage(caseExpr->elseExpr.get(), qualifiers);
    }
    if (const auto* array = dynamic_cast<const ArrayExpr*>(expr)) {
        for (const auto& element : array->elements) {
            if (usesReturningRowImage(element.get(), qualifiers)) return true;
        }
    }
    if (const auto* row = dynamic_cast<const RowExpr*>(expr)) {
        for (const auto& element : row->elements) {
            if (usesReturningRowImage(element.get(), qualifiers)) return true;
        }
    }
    return false;
}

bool usesVersionedReturning(const std::vector<SelectItem>& returning,
                            const ReturningOptions& options) {
    if (returning.empty()) return false;
    if (options.oldAliased || options.newAliased) return true;
    const std::set<std::string> qualifiers = {"old", "new"};
    for (const auto& item : returning) {
        if (usesReturningRowImage(item.expr.get(), qualifiers)) return true;
    }
    return false;
}

// Convert a typed datum before the SQL cell loses its declared type.
// The source expression has already run, including for compound SELECTs.
ExprValue coerceEvaluatedAssignment(ExprValue value, const std::string& assignmentType,
                                     const std::string& currentDB) {
    if (assignmentType.empty()) return value;
    const auto target=ExprHelper::canonicalResultTypeName(assignmentType);
    const bool character = target == "text" || target == "character varying" || target == "character";
    if (!character && target!="inet" && target!="cidr" && target!="oid") return value;
    const auto source=ExprHelper::canonicalResultTypeName(value.typeName);
    if (source==target || (target!="oid" && source!="inet" && source!="cidr")) return value;
    ExprEvaluator evaluator;
    evaluator.setCurrentDB(currentDB);
    CastExpr cast;
    // The destination column enforces its own assignment length after formatting.
    cast.typeName=character ? "pg_catalog.text" : target;
    auto parameter=std::make_unique<ParameterExpr>();
    parameter->slot=0; parameter->declaredType=source;
    cast.operand=std::move(parameter);
    RowContext context;
    context.setParameters({std::move(value)});
    return evaluator.eval(&cast,context);
}

bool evaluateValue(const ExprPtr& expr, const std::string& currentDB,
                   SqlCell& value, const std::string& assignmentType) {
    if (referencesColumn(expr.get())) return false;
    ExprEvaluator evaluator;
    evaluator.setCurrentDB(currentDB);
    RowContext emptyContext;
    ExprValue result = evaluator.eval(expr, emptyContext);
    result=coerceEvaluatedAssignment(std::move(result),assignmentType,currentDB);
    if (result.isUnknown()) return false;
    if (result.isNull) {
        value = std::nullopt;
        return true;
    }
    std::string evaluated = stored_regtype_detail::storageText(result);
    // ExprEvaluator uses PostgreSQL-style t/f internally, while the storage
    // validator accepts the canonical on-disk boolean spellings 1/0.
    if (result.typeName == "boolean") {
        if (evaluated == "t") evaluated = "1";
        else if (evaluated == "f") evaluated = "0";
    }
    value = std::move(evaluated);
    return true;
}

bool evaluateValue(const ExprPtr& expr, const std::string& currentDB,
                   std::string& value) {
    SqlCell typedValue;
    if (!evaluateValue(expr, currentDB, typedValue)) return false;
    value = typedValue ? *typedValue : "NULL";
    return true;
}

bool evaluateConflictExpression(
    const Expr* expr, const TableSchema& table, const SqlRow& values,
    const std::string& currentDB, SqlCell& value,
    const SqlRow* targetRow = nullptr,
    const std::string& targetTable = {},
    const std::string& assignmentType = {}) {
    ExprEvaluator evaluator;
    evaluator.setCurrentDB(currentDB);
    RowContext context;
    for (size_t i = 0; i < table.len(); ++i) {
        const std::string& column = table.cols[i].dataName;
        const auto excluded = values.find(column);
        if (targetRow) {
            const auto target = targetRow->find(column);
            const bool targetNull =
                target == targetRow->end() || !target->second;
            const ExprValue targetValue(
                table.cols[i].dataType,
                targetNull ? std::string{} : *target->second, targetNull);
            context.set(column, targetValue);
            if (!targetTable.empty()) {
                context.set(targetTable + "." + column, targetValue);
            }
        }
        const bool excludedNull =
            excluded == values.end() || !excluded->second;
        context.set(
            "excluded." + column,
            ExprValue(table.cols[i].dataType,
                      excludedNull ? std::string{} : *excluded->second,
                      excludedNull));
    }
    ExprValue result = evaluator.eval(expr, context);
    result=coerceEvaluatedAssignment(std::move(result),assignmentType,currentDB);
    if (result.isUnknown()) return false;
    if (result.isNull) {
        value = std::nullopt;
        return true;
    }
    std::string evaluated = stored_regtype_detail::storageText(result);
    if (result.typeName == "boolean") {
        if (evaluated == "t") evaluated = "1";
        else if (evaluated == "f") evaluated = "0";
    }
    value = std::move(evaluated);
    return true;
}

bool conflictTargetMatches(const TableSchema& table,
                           const std::vector<std::string>& targetColumns,
                           const SqlRow& targetValues,
                           const SqlRow& candidate) {
    for (const auto& targetColumn : targetColumns) {
        size_t columnIndex = table.len();
        for (size_t i = 0; i < table.len(); ++i) {
            if (table.cols[i].dataName == targetColumn) {
                columnIndex = i;
                break;
            }
        }
        const auto expected = targetValues.find(targetColumn);
        const auto actual = candidate.find(targetColumn);
        if (columnIndex >= table.len() || expected == targetValues.end() ||
            actual == candidate.end() || !expected->second ||
            !actual->second ||
            StorageEngine::compareValues(
                table.cols[columnIndex], *actual->second, false,
                *expected->second, false, "=") !=
                StorageEngine::PredicateTruth::True) {
            return false;
        }
    }
    return !targetColumns.empty();
}

bool loadConflictTargetRow(const std::string& currentDB,
                           const std::string& tableName,
                           const TableSchema& table,
                           const std::vector<std::string>& targetColumns,
                           const SqlRow& targetValues,
                           SqlRow& rowValues,
                           bool* scanFailed = nullptr, bool conflictUpdate = false) {
    if (scanFailed) *scanFailed = false;
    if (targetColumns.empty()) return false;

    std::vector<size_t> targetIndices;
    targetIndices.reserve(targetColumns.size());
    for (const auto& targetColumn : targetColumns) {
        size_t targetIndex = table.len();
        for (size_t i = 0; i < table.len(); ++i) {
            if (table.cols[i].dataName == targetColumn) {
                targetIndex = i;
                break;
            }
        }
        const auto value = targetValues.find(targetColumn);
        if (targetIndex >= table.len() || value == targetValues.end() ||
            !value->second) {
            return false;
        }
        targetIndices.push_back(targetIndex);
    }

    std::optional<StorageEngine::ReadView> conflictView;
    if (conflictUpdate && table.formatVersion == DATA_FILE_FORMAT_VERSION &&
        table.partitionType == TableSchema::PartitionType::None) {
        if (const auto* snapshot = g_engine.getCurrentReadView(); snapshot && snapshot->commandIdVisibility) {
            // Keep the statement's snapshot of other transactions while
            // admitting this command's own new tuple versions for arbitration.
            conflictView = *snapshot;
            conflictView->commandIdVisibility = false;
        }
    }
    const auto* view = conflictView ? &*conflictView : nullptr;
    const auto checkRepeatedWrite = [](bool writtenByCommand) {
        if (writtenByCommand)
            throw DbError("21000", "ON CONFLICT DO UPDATE command cannot affect row a second time");
    };

    auto captureRow = [&](const std::string& rowBuffer, SqlRow& output) {
        output.clear();
        for (size_t i = 0; i < table.len(); ++i) {
            bool isNull = false;
            std::string value = g_engine.extractColumnValue(
                rowBuffer, table, i, currentDB, true, &isNull);
            output[table.cols[i].dataName] = isNull
                ? SqlCell{} : SqlCell{std::move(value)};
        }
    };

    // A byte-identical single-column key can still use the physical index.
    // Verify the heap row with SQL equality before accepting it, and fall
    // back to a scan when the B-tree cannot represent the column's collation
    // or canonical numeric equality (for example Alpha/aLPHa or -0/0).
    if (targetIndices.size() == 1) {
        const std::string& targetColumn = targetColumns.front();
        BPTree* index = table.cols[targetIndices.front()].isPrimaryKey
            ? g_engine.getPKIndex(currentDB, tableName)
            : g_engine.getSecondaryIndex(currentDB, tableName, targetColumn);
        if (index) {
            int64_t rid = 0;
            if (index->search(*targetValues.at(targetColumn), rid)) {
                std::string rowBuffer;
                bool writtenByCommand = false;
                if (g_engine.readIndexedRowByRid(currentDB, tableName, rid, rowBuffer, table,
                                                 view, nullptr, view ? &writtenByCommand : nullptr)) {
                    SqlRow candidate;
                    captureRow(rowBuffer, candidate);
                    if (conflictTargetMatches(
                            table, targetColumns, targetValues, candidate)) {
                        checkRepeatedWrite(writtenByCommand);
                        rowValues = std::move(candidate);
                        return true;
                    }
                }
            }
        }
    }

    bool found = false;
    bool writtenByCommand = false;
    if (!g_engine.forEachRow(currentDB, tableName,
                        [&](uint32_t, uint16_t, const char* data, size_t len) {
        if (found) return;
        const std::string rowBuffer(data, len);
        SqlRow candidate;
        captureRow(rowBuffer, candidate);
        if (conflictTargetMatches(
                table, targetColumns, targetValues, candidate)) {
            rowValues = std::move(candidate);
            found = true;
            writtenByCommand = view && g_engine.currentScanRowWasWrittenByCommand(table, data, len);
        }
    }, view)) {
        if (scanFailed) *scanFailed = true;
        return false;
    }
    checkRepeatedWrite(writtenByCommand);
    return found;
}

// Build the diagnostic while the statement's effective role and relation
// are still in scope. Never disclose individual fields of a hidden key.
std::optional<UniqueViolation> describeKeyConflict(
        Session& session, const TableSchema& table, std::string schema, std::string logical,
        bool temporary, std::string constraint, const std::vector<std::string>& keyColumns,
        const std::vector<std::string>& keyValues,
        const ScopedUniqueViolationErrors::DeferredWriter* writer = nullptr) {
    if (constraint.empty() || keyColumns.empty() || keyColumns.size() != keyValues.size()) return {};
    const auto& physical = table.tablename;
    if (schema.find('\0') != std::string::npos || logical.find('\0') != std::string::npos ||
        constraint.find('\0') != std::string::npos) return {};
    const auto& db = session.currentDB;
    const auto role = writer ? writer->role : effectiveSessionRole(session);
    const bool restricted = writer ? writer->rowSecurity :
        (table.rowLevelSecurity && g_engine.rlsAppliesTo(db, physical));
    const bool visible = !role.empty() && !restricted &&
        (temporary || table.owner == role ||
         (writer ? permissionQuery(role) == 1 : sessionIsAdmin(session)) ||
         g_engine.hasColumnPermission(db, physical, role,
                                      StorageEngine::TablePrivilege::Select, keyColumns));
    std::string columns, values;
    for (size_t i = 0; i < keyColumns.size(); ++i) {
        const auto& column = keyColumns[i];
        const auto field = std::find_if(table.cols.begin(), table.cols.end(),
            [&](const Column& c) { return c.dataName == column; });
        if (field == table.cols.end()) return {};
        if (keyColumns.size() == 1 && field->isUnique &&
            constraint == physical + "_" + column + "_key") {
            constraint = generatedKeyName(logical, {column}, "_key");
            if (!temporary) {
                const auto names = inlineUniqueNames(g_engine.catalogService().get(db), schema, logical);
                const auto stored = names.find(column);
                if (stored != names.end()) constraint = stored->second;
            }
        }
        if (!visible) continue;
        auto value = keyValues[i];
        if (!field->isArray) {
            const auto type = ExprHelper::canonicalResultTypeName(field->dataType);
            if (type == "smallint" || type == "integer" || type == "bigint") {
                const auto parsed = parsePostgresIntegerText(value, 64);
                if (parsed.error == IntegerTextError::None) value = std::to_string(parsed.value);
            } else if (type == "boolean") {
                if (const auto parsed = parsePostgresBoolean(value)) value = *parsed ? "t" : "f";
            }
        }
        if (i) {
            columns += ", ";
            values += ", ";
        }
        columns += SQLParser::quoteIdentifier(column);
        values += value;
    }
    std::string detail;
    if (visible && columns.find('\0') == std::string::npos && values.find('\0') == std::string::npos)
        detail = "Key (" + columns + ")=(" + values + ") already exists.";
    return UniqueViolation(std::move(schema), std::move(logical), std::move(constraint), std::move(detail));
}

void raiseInsertConflict(Session& session, const std::string& spelling,
                         const std::string& physical, const TableSchema& table,
                         const StorageEngine::InsertBatchSchema& batch) {
    if (!ScopedUniqueViolationErrors::active()) return;
    const auto* key = batch.keyConflict();
    CatalogManager::QualifiedName name;
    if (!key || !CatalogManager::parseQualifiedName(spelling, name, true)) return;
    const bool temporary = ownedTemporaryWriteName(session, spelling) == physical;
    std::string schema = "public";
    if (temporary) {
        schema = sessionTempSchemaName(session);
    } else if (physical != name.name) {
        const auto suffix = "__" + name.name;
        if (physical.size() <= suffix.size() ||
            physical.compare(physical.size() - suffix.size(), suffix.size(), suffix) != 0) return;
        schema = physical.substr(0, physical.size() - suffix.size());
    }

    auto error = describeKeyConflict(session, table, std::move(schema), std::move(name.name),
                                     temporary, key->constraint, key->columns, key->values);
    if (error) throw std::move(*error);
}

bool executeInsert(const InsertStmt& stmt, Session& s, bool& fallback,
                   const std::string& resolvedTable, bool viewTarget,
                   const std::string& originalSql, size_t returningLimit) {
    fallback = false;
    if (!checkDatabase(s)) return true;

    const std::string requestedTable = identifier(stmt.tableName);

    // Views and materialized views have separate rewrite/trigger semantics in
    // main.cpp.  Do not bypass those semantics while this bridge is partial.
    if (viewTarget) {
        fallback = true;
        return false;
    }
    if (!g_engine.tableExists(s.currentDB, resolvedTable)) {
        std::cout << "Table " << requestedTable << " not exist" << std::endl;
        return true;
    }

    const bool temporary = ownedTemporaryWriteName(s, stmt.tableName) == resolvedTable;
    if (!temporary && !checkInsertTablePermission(s, resolvedTable, true)) {
        return true;
    }

    std::optional<DmlStatementScope> statementScope;
    if (stmt.conflictTargetPredicate) {
        statementScope.emplace(g_engine, s.currentDB);
        if (!statementScope->ready())
            throw DbError("58030", "could not start INSERT statement transaction");
        // Keep the inferred definitions stable through the physical write.
        const auto status = g_engine.ensureDatabaseTransactionOwnership(s.currentDB);
        if (status != DBStatus::OK)
            throw DbError(sqlstateForDBStatus(status), "could not acquire database transaction ownership");
    }
    const TableSchema table = g_engine.getTableSchema(s.currentDB, resolvedTable);
    if (table.tablename != resolvedTable)
        throw DbError("42P01", "could not open INSERT target " + requestedTable);
    CapturedVirtualRows virtualRows(table,!stmt.returning.empty());

    StorageEngine::IdentityOverride identityOverride =
        StorageEngine::IdentityOverride::None;
    if (lower(stmt.override_) == "system") {
        identityOverride = StorageEngine::IdentityOverride::System;
    } else if (lower(stmt.override_) == "user") {
        identityOverride = StorageEngine::IdentityOverride::User;
    }

    std::vector<std::string> columns;
    std::vector<const Column*> targets;
    const size_t targetCount = stmt.columns.empty() ? table.len() : stmt.columns.size();
    columns.reserve(targetCount);
    targets.reserve(targetCount);
    const auto addTarget = [&](const Column& column) {
        columns.push_back(column.dataName);
        targets.push_back(&column);
    };
    if (stmt.columns.empty()) {
        for (const auto& column : table.cols) addTarget(column);
    } else {
        std::set<std::string> seen;
        for (const auto& rawColumn : stmt.columns) {
            const std::string column = identifier(rawColumn);
            if (column.empty() || !seen.insert(column).second) {
                std::cout << "SQL syntax error: duplicate or empty INSERT column"
                          << std::endl;
                return true;
            }
            const auto found = std::find_if(table.cols.begin(), table.cols.end(),
                [&](const Column& candidate) { return candidate.dataName == column; });
            if (found == table.cols.end()) {
                std::cout << "Column " << column << " does not exist" << std::endl;
                return true;
            }
            addTarget(*found);
        }
    }

    if (!temporary && !checkInsertColumns(s, resolvedTable, columns, true)) return true;

    const auto rejectGeneratedValue = [&](size_t columnIndex) {
        std::cout << "ERROR: cannot insert a non-DEFAULT value into column \""
                  << columns[columnIndex]
                  << "\" (SQLSTATE 428C9)" << std::endl;
        return true;
    };
    const auto rejectAlwaysIdentityValue = [&](size_t columnIndex) {
        std::cout << "ERROR: cannot insert a non-DEFAULT value into identity "
                     "column \"" << columns[columnIndex]
                  << "\" (SQLSTATE 428C9)\n"
                     "HINT: Use OVERRIDING SYSTEM VALUE to override."
                  << std::endl;
        return true;
    };

    // Unknown literal input is converted during preparation, including a
    // failed statement whose RETURNING/conflict form needs the legacy host.
    // Inspect only actual literals before any volatile VALUES execution.
    std::optional<ExprEvaluator> literalEvaluator;
    for (size_t rowIndex = 0; rowIndex < stmt.values.size(); ++rowIndex) {
        const auto& row = stmt.values[rowIndex];
        // An implicit target list names the physical prefix supplied by
        // this row; only an explicit column list requires exact arity.
        // Keep generated columns in that prefix: DEFAULT may occupy their
        // real position, while a supplied value is rejected below.
        if (row.size() > columns.size() ||
            (!stmt.columns.empty() && row.size() != columns.size())) {
            // Transform this complete original row before its contextual
            // width error. Typed unknown-input casts and unresolved names
            // belong to analysis; do not fold arithmetic/numeric narrowing or
            // let a later row steal an earlier row's input error.
            (void)g_engine.prepareBoundQuery(s.currentDB,
                insertValuesPrefix(originalSql, rowIndex, stmt.values.size()));
            throw DbError("42601", "INSERT expression count does not match target columns");
        }
        for (size_t i = 0; i < row.size(); ++i) {
            if (isDefaultValue(row[i])) continue;
            if (!targets[i]->generatedExpr.empty()) return rejectGeneratedValue(i);
            if (targets[i]->identityKind != 0 &&
                identityOverride == StorageEngine::IdentityOverride::User) continue;
            if (targets[i]->identityKind == 'a' &&
                identityOverride != StorageEngine::IdentityOverride::System)
                return rejectAlwaysIdentityValue(i);
            const auto* literal = dynamic_cast<const LiteralExpr*>(row[i].get());
            if (!literal || literal->preparedSubquery || !literal->typeName.empty() ||
                literal->value.size() < 2 || literal->value.front() != '\'' ||
                literal->value.back() != '\'') continue;
            if (!literalEvaluator) literalEvaluator.emplace();
            const auto datum = literalEvaluator->eval(literal, RowContext{});
            const auto state = targetInputState(table, columns[i],
                datum.isNull ? SqlCell{} : SqlCell{datum.value});
            if (!state.empty()) {
                // Bind siblings in this original row, not later rows or
                // RETURNING/conflict expressions. Full raw grammar was
                // checked before extracting the protected original prefix.
                (void)g_engine.prepareBoundQuery(s.currentDB,
                    insertValuesPrefix(originalSql, rowIndex, stmt.values.size()));
                rejectTargetInput(state);
            }
        }
    }
    std::shared_ptr<PreparedQuery> preparedInsert;
    if (stmt.selectSource || !stmt.values.empty() || !stmt.returning.empty() || stmt.conflictWhere ||
            stmt.conflictTargetPredicate ||
            (stmt.defaultValues && table.partitionType == TableSchema::PartitionType::None &&
             lower(stmt.conflictAction) != "do update") ||
            (stmt.defaultValues && (!stmt.conflictTarget.empty() || !stmt.conflictConstraint.empty()))) {
        // Prepare actual source descriptors and contextual target input before
        // opening a source, testing WHERE, or evaluating any volatile target.
        // The shared metadata callback distinguishes a direct unknown literal
        // from TEXT in a table/derived output; no first-row/value type guessing.
        preparedInsert = std::make_shared<PreparedQuery>(
            g_engine.prepareBoundQuery(s.currentDB, originalSql));
    }
    if (!supportsInsert(stmt)) {
        fallback = true;
        return false;
    }

    const ReturningBinding insertReturningBinding = returningBinding(
        stmt.returningOptions, requestedTable, "");
    std::shared_ptr<PreparedQueryExecution> insertExecution;
    std::unique_ptr<PreparedReturningExecution> returningExecution;
    if (preparedInsert) {
        insertExecution = std::make_shared<PreparedQueryExecution>(preparedInsert, &g_engine, s.currentDB);
        const auto* insert = dynamic_cast<const InsertStmt*>(preparedInsert->ast.get());
        if (!insert) throw DbError("XX000", "INSERT RETURNING lost its prepared statement");
        if (!insert->returning.empty())
            returningExecution = std::make_unique<PreparedReturningExecution>(
                *insertExecution, insert, insert->returning, insertReturningBinding, table, s.currentDB);
        if (insert->conflictWhere) {
            insertExecution->planExpressionConstants(insert->conflictWhere.get());
            insertExecution->prepareExpression(insert->conflictWhere.get());
        }
        for (size_t index = 0; index < stmt.conflictUpdateSet.size(); ++index)
            if (isDefaultValue(stmt.conflictUpdateSet[index].second))
                insertExecution->planExpressionConstants(insert->conflictUpdateSet.at(index).second.get());
    }
    std::vector<std::map<std::string, std::string>> insertedRows;
    const bool ignoreDuplicate = lower(stmt.conflictAction) == "do nothing";
    const bool conflictUpdate = lower(stmt.conflictAction) == "do update";
    const bool hasConflictArbiter = !stmt.conflictTarget.empty() ||
        !stmt.conflictConstraint.empty();
    std::vector<std::string> conflictTarget;
    SqlRow conflictUpdates;
    std::map<std::string, const Expr*> conflictExpressionUpdates;
    std::map<std::string, std::set<std::string>> conflictExpressionSources;
    std::set<std::string> conflictWhereExcludedColumns;
    std::set<std::string> conflictTargetReads;
    std::vector<std::string> partialPredicates;

    if (conflictUpdate || (ignoreDuplicate && hasConflictArbiter)) {
        bool namedConstraintFound = false;
        bool matchingPartialIndex = false;
        std::optional<partial_btree::Alternatives> targetFacts;
        if (stmt.conflictTargetPredicate) {
            const auto* bound = preparedInsert ? dynamic_cast<const InsertStmt*>(preparedInsert->ast.get()) : nullptr;
            if (!bound || !bound->conflictTargetPredicate)
                throw DbError("XX000", "ON CONFLICT lost its bound target predicate");
            const auto source = std::find_if(preparedInsert->sourceRanges.begin(), preparedInsert->sourceRanges.end(),
                [&](const auto& range) { return range.owner == bound && !range.source && !range.relationName.empty(); });
            if (source == preparedInsert->sourceRanges.end())
                throw DbError("XX000", "ON CONFLICT lost its target relation");
            if (!collectUpdateColumnDemand(bound->conflictTargetPredicate.get(), table, conflictTargetReads))
                throw DbError("0A000", "unsupported ON CONFLICT target predicate");
            targetFacts = conflictTargetFacts(bound->conflictTargetPredicate.get(), table, source->ordinal);
        }
        if (!resolveConflictTarget(stmt, table, s.currentDB, resolvedTable,
                conflictTarget, &namedConstraintFound, &matchingPartialIndex, targetFacts, partialPredicates)) {
            if (stmt.conflictTargetPredicate || matchingPartialIndex)
                throw DbError("42P10", "there is no unique or exclusion constraint matching the ON CONFLICT specification");
            if (!stmt.conflictConstraint.empty()) {
                const std::string constraint = identifier(
                    stmt.conflictConstraint);
                if (namedConstraintFound) {
                    std::cout << "ERROR: constraint \"" << constraint
                              << "\" has no associated unique index "
                                 "(SQLSTATE 42809)" << std::endl;
                } else {
                    std::cout << "ERROR: constraint \"" << constraint
                              << "\" for table \"" << requestedTable
                              << "\" does not exist (SQLSTATE 42704)"
                              << std::endl;
                }
                return true;
            }
            fallback = true;
            return false;
        }
    }

    std::optional<StorageEngine::InsertConflictTarget> conflictArbiter;
    if ((ignoreDuplicate || (conflictUpdate && !table.rowLevelSecurity)) && !conflictTarget.empty() &&
            table.partitionType == TableSchema::PartitionType::None &&
            table.formatVersion == DATA_FILE_FORMAT_VERSION) {
        std::vector<size_t> columns;
        for (size_t i = 0; i < table.len(); ++i) {
            const auto& column = table.cols[i];
            if (column.generatedKind != 'v' &&
                    std::find(conflictTarget.begin(), conflictTarget.end(), column.dataName) != conflictTarget.end())
                columns.push_back(i);
        }
        if (columns.size() == conflictTarget.size()) {
            conflictArbiter.emplace(StorageEngine::InsertConflictTarget{
                table.physicalRelationId, std::move(columns), identifier(stmt.conflictConstraint),
                false, conflictUpdate, std::nullopt, std::move(partialPredicates)});
        }
    }
    if (stmt.conflictTargetPredicate && !conflictArbiter)
        throw DbError("0A000", "ON CONFLICT with a target predicate requires a supported ordinary table");

    if (stmt.defaultValues && ignoreDuplicate && hasConflictArbiter && !conflictArbiter) {
        fallback = true;
        return false;
    }
    if (conflictArbiter && !sessionIsAdmin(s) && !isTempTable(s, requestedTable)) {
        conflictTargetReads.insert(conflictTarget.begin(), conflictTarget.end());
        const std::vector<std::string> columns(conflictTargetReads.begin(), conflictTargetReads.end());
        if (!g_engine.hasColumnPermission(s.currentDB, resolvedTable, effectiveSessionRole(s),
                                           StorageEngine::TablePrivilege::Select, columns))
            throw DbError("42501", "permission denied for table " + requestedTable);
    }

    if (conflictUpdate) {
        if (!checkTablePrivilege(s, requestedTable,
                                 StorageEngine::TablePrivilege::Update)) {
            return true;
        }
        const auto* boundInsert = preparedInsert ? dynamic_cast<const InsertStmt*>(preparedInsert->ast.get()) : nullptr;
        if (!boundInsert) throw DbError("XX000", "ON CONFLICT has no bound INSERT");
        if (!buildConflictUpdatePlan(stmt, *boundInsert, table, s.currentDB, requestedTable,
                                     conflictUpdates,
                                     conflictExpressionUpdates, conflictExpressionSources,
                                     conflictWhereExcludedColumns)) {
            fallback = true;
            return false;
        }
        const std::vector<std::string> updateColumns = [&]() {
            std::vector<std::string> result;
            result.reserve(conflictUpdates.size() + conflictExpressionUpdates.size());
            std::set<std::string> seen;
            for (const auto& [column, value] : conflictUpdates) {
                (void)value;
                if (seen.insert(column).second) result.push_back(column);
            }
            for (const auto& [column, expression] : conflictExpressionUpdates) {
                (void)expression;
                if (seen.insert(column).second) result.push_back(column);
            }
            return result;
        }();
        if (updateColumns.empty()) {
            fallback = true;
            return false;
        }
        if (!sessionIsAdmin(s) && !isTempTable(s, requestedTable) &&
            !g_engine.hasColumnPermission(
                s.currentDB, requestedTable, effectiveSessionRole(s),
                StorageEngine::TablePrivilege::Update, updateColumns)) {
            std::cout << "permission denied: UPDATE on restricted columns of table "
                      << requestedTable << std::endl;
            return true;
        }
    }

    const bool plainInsert = !conflictUpdate && table.partitionType == TableSchema::PartitionType::None;
    const bool statementHandlesFailure = !table.rowLevelSecurity &&
        (conflictArbiter.has_value() || (!ignoreDuplicate && !conflictUpdate));
    StorageEngine::InsertBatchSchema batchSchema(statementHandlesFailure);
    bool insertBeforeRan = false;
    bool insertBeforeStarted = false;
    const auto startPlainInsert = [&] {
        if (!plainInsert || insertBeforeStarted) return;
        if (!statementScope) statementScope.emplace(g_engine, s.currentDB);
        if (!statementScope->ready())
            throw DbError("58030", "could not start INSERT statement transaction");
        insertBeforeStarted = true;
        insertBeforeRan = g_engine.beginInsertStatementTriggers(s.currentDB, table, batchSchema);
    };
    const bool limitedReturning = returningLimit && returningExecution;
    struct InsertInput {
        SqlRow values;
        StorageEngine::OwningSqlRow convertedDomains;
    };
    std::vector<InsertInput> pendingRows;
    const auto retainArrayDomainInput = [&](InsertInput& input, size_t index, ExprValue& value) {
        if (!value.compound || !targets[index]->isArray || targets[index]->domainName.empty() ||
            (!value.compound->validatedArrayDomainOid && !stored_domain::hasDomainElements(*targets[index]))) return;
        input.convertedDomains.emplace(columns[index], std::move(value));
    };
    std::unique_ptr<PreparedQueryCursor> selectCursor;
    std::vector<ExprValue> selectedCells;
    const auto readSelected = [&](InsertInput& input) {
        if (!selectCursor->next(selectedCells)) return false;
        if (selectedCells.size() != selectCursor->descriptor().size())
            throw DbError("XX000", "INSERT SELECT lost its structured row width");
        for (size_t i = 0; i < selectedCells.size(); ++i) {
            auto& cell = selectedCells[i];
            prepareDomainElements(cell, *targets[i], s.currentDB);
            if (!targets[i]->isArray && (targets[i]->dataType == "oid" ||
                cell.typeName == "inet" || cell.typeName == "cidr"))
                cell = coerceEvaluatedAssignment(std::move(cell), targets[i]->dataType, s.currentDB);
            if (cell.isNull) input.values[columns[i]] = std::nullopt;
            else {
                auto value = targets[i]->isArray && !targets[i]->domainName.empty()
                    ? stored_regtype_detail::storageText(cell) : cell.value;
                if (ExprHelper::canonicalResultTypeName(cell.typeName) == "boolean")
                    value = cell.asBool() ? "1" : "0";
                input.values[columns[i]] = std::move(value);
            }
            retainArrayDomainInput(input, i, cell);
        }
        if (identityOverride == StorageEngine::IdentityOverride::User)
            for (size_t i = 0; i < targets.size(); ++i)
                if (targets[i]->identityKind) input.values.erase(columns[i]);
        return true;
    };
    if (stmt.selectSource) {
        checkPreparedDmlSources(*preparedInsert, s);
        const auto* typedInsert = dynamic_cast<const InsertStmt*>(preparedInsert->ast.get());
        const auto* select = typedInsert
            ? dynamic_cast<const SelectStmt*>(typedInsert->selectSource.get()) : nullptr;
        if (!select) {
            fallback = true;
            return false;
        }
        // Execute this exact bound source once, retaining real descriptor,
        // parameter and NULL cells. Do not reparse it through the narrower
        // legacy SELECT receiver or retry it after partial evaluation.
        const auto& descriptor = preparedInsert->statementOutputs.at(select);
        if (descriptor.size() > columns.size() ||
            (!stmt.columns.empty() && descriptor.size() != columns.size()))
            throw DbError("XX000", "INSERT SELECT lost its prepared width");
        // The source supplies this exact positional prefix. Omitted target
        // columns retain the original storage/default/generated owner.
        for (size_t i = 0; i < descriptor.size(); ++i) {
            if (!targets[i]->generatedExpr.empty()) return rejectGeneratedValue(i);
            if (targets[i]->identityKind == 'a' &&
                identityOverride != StorageEngine::IdentityOverride::System &&
                identityOverride != StorageEngine::IdentityOverride::User) {
                return rejectAlwaysIdentityValue(i);
            }
        }
        startPlainInsert();
        const bool directJoin = select->fromClause && select->fromClause->type == FromItem::Type::Join;
        auto plan = directJoin || supportsDmlJoinSource(*select, *preparedInsert)
            ? buildPreparedDmlJoinSource(preparedInsert, const_cast<SelectStmt*>(select), s, insertExecution)
            : QueryPlanner::buildPreparedQueryPlan(&g_engine, s.currentDB, preparedInsert, select, insertExecution->context());
        selectCursor = QueryPlanner::makePreparedCursor(std::move(plan), descriptor);
        if (!limitedReturning) {
            InsertInput input;
            while (readSelected(input)) {
                pendingRows.push_back(std::move(input));
                input = {};
            }
            selectCursor->close();
            selectCursor.reset();
        }
        // SELECT and VALUES share the same arbiter, conflict predicate,
        // atomic mutation and RETURNING owner below.
    }

    if (stmt.defaultValues && !conflictArbiter && !plainInsert) {
        if (!stmt.values.empty()) {
            std::cout << "SQL syntax error: invalid DEFAULT VALUES statement"
                      << std::endl;
            return true;
        }
        DmlStatementScope statementScope(g_engine, s.currentDB);
        if (!statementScope.ready()) {
            std::cout << "Could not start INSERT statement transaction"
                      << std::endl;
            return true;
        }
        const DBStatus status = g_engine.insertDefaultValues(
            s.currentDB, resolvedTable, table, &insertedRows, virtualRows.output(), true);
        if (status == DBStatus::DUPLICATE_KEY && ignoreDuplicate) {
            std::cout << "INSERT 0 0 (ON CONFLICT DO NOTHING)" << std::endl;
            if (!stmt.returning.empty()) {
                if (!returningExecution->publish(
                        insertedReturningImages(insertedRows,&virtualRows),
                        "INSERT")) return true;
                printReturningRows(g_lastDmlResult);
            }
            if (!statementScope.finish()) {
                std::cout << "Could not finish INSERT statement transaction"
                          << std::endl;
                return true;
            }
            if (stmt.returning.empty()) publishMutationCount("INSERT", 0);
            return false;
        }
        if (status != DBStatus::OK) {
            std::cout << "ERROR: INSERT DEFAULT VALUES failed (SQLSTATE "
                      << sqlstateForDBStatus(status) << ")" << std::endl;
            return true;
        }
        std::cout << "INSERT 0 " << insertedRows.size() << std::endl;
        if (!stmt.returning.empty()) {
            if (!returningExecution->publish(
                    insertedReturningImages(insertedRows,&virtualRows),
                    "INSERT")) return true;
            printReturningRows(g_lastDmlResult);
        }
        if (!statementScope.finish()) {
            std::cout << "Could not finish INSERT statement transaction"
                      << std::endl;
            return true;
        }
        if (stmt.returning.empty()) publishMutationCount("INSERT", insertedRows.size());
        return false;
    }

    std::vector<SqlRow> sqlInsertedRows;
    const auto* typedInsert = preparedInsert
        ? dynamic_cast<const InsertStmt*>(preparedInsert->ast.get()) : nullptr;
    if (!typedInsert) throw DbError("XX000","INSERT VALUES has no prepared statement");
    PreparedQueryExecution& execution = *insertExecution;
    for (const auto& row : typedInsert->values) {
        for (const auto& value : row)
            if (!isDefaultValue(value)) execution.prepareExpression(value.get());
    }
    const auto invalidValues = [&](const auto& row) {
        // An implicit target list names the physical prefix supplied by
        // this row; only an explicit column list requires exact arity.
        // Keep generated columns in that prefix: DEFAULT may occupy their
        // real position, while a supplied value is rejected below.
        if (row.size() > columns.size() ||
            (!stmt.columns.empty() && row.size() != columns.size())) {
            std::cout << "SQL syntax error: column count mismatch" << std::endl;
            return true;
        }

        for (size_t i = 0; i < row.size(); ++i) {
            if (isDefaultValue(row[i])) continue;
            if (!targets[i]->generatedExpr.empty()) return rejectGeneratedValue(i);
            if (targets[i]->identityKind != 0 &&
                identityOverride == StorageEngine::IdentityOverride::User) {
                continue;
            }
            if (targets[i]->identityKind == 'a' &&
                identityOverride != StorageEngine::IdentityOverride::System) {
                return rejectAlwaysIdentityValue(i);
            }
        }
        return false;
    };
    const auto readValues = [&](size_t index, InsertInput& input) {
        const auto& row = typedInsert->values[index];
        for (size_t i = 0; i < row.size(); ++i) {
            if (isDefaultValue(row[i]) ||
                (targets[i]->identityKind && identityOverride == StorageEngine::IdentityOverride::User))
                continue;
            SqlCell value;
            auto result = execution.evaluate(row[i].get(),execution.context());
            prepareDomainElements(result, *targets[i], s.currentDB);
            if (result.isUnknown()) return false;
            if (!result.isNull) {
                auto text = stored_regtype_detail::storageText(result);
                if (result.typeName == "boolean") {
                    if (text == "t") text = "1";
                    else if (text == "f") text = "0";
                }
                value = std::move(text);
            }
            input.values[columns[i]] = std::move(value);
            retainArrayDomainInput(input, i, result);
        }
        return true;
    };
    if (limitedReturning)
        for (const auto& row : typedInsert->values)
            if (invalidValues(row)) return true;
    startPlainInsert();
    if (!limitedReturning) {
        // The ordinary path evaluates its VALUES before any row is written,
        // so an unsupported expression can still use the legacy executor.
        if (stmt.defaultValues) pendingRows.emplace_back();
        pendingRows.reserve(stmt.values.size());
        for (size_t index = 0; index < typedInsert->values.size(); ++index) {
            if (invalidValues(typedInsert->values[index])) return true;
            InsertInput input;
            if (!readValues(index, input)) {
                if (insertBeforeRan)
                    throw DbError("0A000", "prepared INSERT could not evaluate an input expression");
                fallback = true;
                return false;
            }
            pendingRows.push_back(std::move(input));
        }
        for (const auto& input : pendingRows) validateTargetInputs(table, input.values);
    }

    if (conflictUpdate || (ignoreDuplicate && !conflictTarget.empty())) {
        // The storage insert now retains the final conflicting candidate.
        // Virtual incoming values still need their separate read owner;
        // ordinary defaults, identities and stored generation are captured.
        std::set<std::string> inputs(conflictTarget.begin(),conflictTarget.end());
        inputs.insert(conflictWhereExcludedColumns.begin(),conflictWhereExcludedColumns.end());
        for (const auto& assignment : conflictExpressionSources)
            inputs.insert(assignment.second.begin(),assignment.second.end());
        for (const auto& input : inputs) {
            for (size_t index = 0; index < table.len(); ++index)
                if (table.cols[index].dataName == input && table.cols[index].generatedKind == 'v') {
                    fallback = true;
                    return false;
                }
        }
    }

    if (!statementScope) statementScope.emplace(g_engine, s.currentDB);
    if (!statementScope->ready()) {
        std::cout << "Could not start INSERT statement transaction"
                  << std::endl;
        return true;
    }
    int inserted = 0;
    std::vector<ReturningRowImage> returningImages;
    DmlResult limitedResult = limitedReturning ? returningExecution->makeResult() : DmlResult{};
    const auto addReturningImage = [&](ReturningRowImage image) {
        if (limitedReturning) returningExecution->append(image, limitedResult);
        else returningImages.push_back(std::move(image));
    };
    // An explicit storage arbiter reports skipped or locked rows as success.
    // Its remaining errors abort the entire INSERT statement.
    for (size_t inputIndex = 0; ; ++inputIndex) {
        InsertInput next;
        const InsertInput* input = &next;
        if (!limitedReturning) {
            if (inputIndex == pendingRows.size()) break;
            input = &pendingRows[inputIndex];
        } else {
            // The procedural receiver counts RETURNING rows. A rejected
            // input still reads the next row, without consuming that demand.
            if (limitedResult.rows.size() >= returningLimit) break;
            if (selectCursor) {
                if (!readSelected(next)) break;
            } else if (stmt.defaultValues) {
                if (inputIndex != 0) break;
            } else {
                if (inputIndex == typedInsert->values.size()) break;
                if (!readValues(inputIndex, next))
                    throw DbError("0A000", "prepared INSERT could not evaluate an input expression");
            }
            validateTargetInputs(table, next.values);
        }
        SqlRow conflictingRow;
        const DBStatus status = g_engine.insertRow(
            s.currentDB, resolvedTable, input->values,
            stmt.returning.empty() ? nullptr : &sqlInsertedRows,
            identityOverride,virtualRows.output(),true,
            conflictUpdate || (ignoreDuplicate && !conflictTarget.empty() && !conflictArbiter)
                ? &conflictingRow : nullptr,
            input->convertedDomains.empty() ? nullptr : &input->convertedDomains,
            nullptr, nullptr, &batchSchema, conflictArbiter ? &*conflictArbiter : nullptr);
        if (status == DBStatus::OK && (batchSchema.rowSuppressed() || (conflictArbiter && conflictArbiter->skipped))) continue;
        const auto* lockedConflict = status == DBStatus::OK && conflictArbiter && conflictArbiter->lockedUpdate
            ? &*conflictArbiter->lockedUpdate : nullptr;
        if (status == DBStatus::DUPLICATE_KEY || lockedConflict) {
            if (ignoreDuplicate && !conflictArbiter) {
                if (conflictTarget.empty()) continue;

                SqlRow targetValues;
                bool targetValueUnavailable = false;
                for (const auto& targetColumn : conflictTarget) {
                    const auto targetValue = conflictingRow.find(targetColumn);
                    if (targetValue == conflictingRow.end() || !targetValue->second) {
                        targetValueUnavailable = true;
                        break;
                    }
                    targetValues[targetColumn] = targetValue->second;
                }
                SqlRow targetRow;
                bool targetScanFailed = false;
                if (!targetValueUnavailable &&
                    loadConflictTargetRow(s.currentDB, resolvedTable, table,
                                          conflictTarget, targetValues,
                                          targetRow, &targetScanFailed)) {
                    continue;
                }
                if (targetScanFailed) {
                    std::cout << "ON CONFLICT target scan failed" << std::endl;
                    return true;
                }
                // A target-specific DO NOTHING must not hide a duplicate
                // raised by a different unique constraint.
                raiseInsertConflict(s, stmt.tableName, resolvedTable, table, batchSchema);
                std::cout << "ERROR: Duplicate key (SQLSTATE 23505)" << std::endl;
                return true;
            }
            if (conflictUpdate && (lockedConflict || !conflictArbiter)) {
                SqlRow targetValues;
                for (const auto& targetColumn : conflictTarget) {
                    const auto targetValue = conflictingRow.find(targetColumn);
                    if (targetValue == conflictingRow.end() || !targetValue->second) {
                        std::cout << "ON CONFLICT target value is unavailable" << std::endl;
                        return true;
                    }
                    targetValues[targetColumn] = targetValue->second;
                }
                SqlRow targetRow;
                bool targetScanFailed = false;
                if (lockedConflict) {
                    targetRow = lockedConflict->values();
                } else if (!loadConflictTargetRow(
                        s.currentDB, resolvedTable, table, conflictTarget,
                        targetValues, targetRow, &targetScanFailed, true)) {
                    if (targetScanFailed) {
                        std::cout << "ON CONFLICT target scan failed" << std::endl;
                    } else {
                        // The duplicate came from a different unique key;
                        // this conflict target is not allowed to consume it.
                        std::cout << "ON CONFLICT target row is unavailable"
                                  << std::endl;
                    }
                    return true;
                }
                if (typedInsert->conflictWhere) {
                    auto row = execution.context();
                    for (const auto& range : preparedInsert->sourceRanges) {
                        if (range.owner != typedInsert || range.source || range.mergedUsing || range.cteStatement)
                            continue;
                        const bool incoming = range.relationName.empty() && range.name == "excluded";
                        if (!incoming && range.relationName.empty()) continue;
                        const auto& image = incoming ? conflictingRow : targetRow;
                        std::vector<ExprValue> cells;
                        for (const auto& column : range.columns) {
                            const auto found = image.find(column.name);
                            if(execution.generatedSourceRead(range.ordinal,cells.size())){cells.emplace_back();continue;}
                            if (found == image.end())
                                throw DbError("XX000", "ON CONFLICT predicate lost a bound row column");
                            cells.emplace_back(column.type, found->second.value_or(""), !found->second);
                        }
                        execution.setSourceInputs(row, range.ordinal, cells,true);
                    }
                    const auto whereValue = execution.evaluate(typedInsert->conflictWhere.get(), row);
                    if (ExprHelper::canonicalResultTypeName(whereValue.typeName) != "boolean")
                        throw DbError("42804", "argument of WHERE must be type boolean");
                    if (whereValue.isNull || !whereValue.asBool()) {
                        // PostgreSQL treats a false/NULL conflict WHERE as
                        // "do not update" for this conflicting input row.
                        continue;
                    }
                }
                SqlRow rowConflictUpdates = conflictUpdates;
                for (const auto& [updateColumn, expression] : conflictExpressionUpdates) {
                    SqlCell value;
                    if (!evaluateConflictExpression(expression, table, conflictingRow,
                                                    s.currentDB, value, nullptr, {},
                                                    columnAssignmentType(table,updateColumn))) {
                        std::cout << "ON CONFLICT expression evaluation failed" << std::endl;
                        return true;
                    }
                    rowConflictUpdates[updateColumn] = std::move(value);
                }
                std::vector<SqlRow> updatedRows;
                std::vector<StorageEngine::UpdateRowImage> updateImages;
                CapturedVirtualRows conflictVirtualRows(table,!stmt.returning.empty());
                StorageEngine::SqlUpdateMatcher targetMatcher;
                if (!lockedConflict) {
                    targetMatcher = [&](const SqlRow& candidate) {
                        return conflictTargetMatches(table, conflictTarget, targetValues, candidate);
                    };
                }
                StorageEngine::SqlMutationCallbacks callbacks;
                callbacks.insertConflictRow = lockedConflict;
                bool skippedUpdate = false;
                callbacks.suppressedUpdate = [&](int64_t) { skippedUpdate = true; };
                const DBStatus updateStatus = g_engine.updateRows(
                    s.currentDB, resolvedTable, rowConflictUpdates, {},
                    &updatedRows, {}, targetMatcher, nullptr,
                    stmt.returning.empty() ? nullptr : &updateImages,
                    &callbacks, conflictVirtualRows.output(), true);
                if (updateStatus != DBStatus::OK)
                    throw DbError(sqlstateForDBStatus(updateStatus), "ON CONFLICT DO UPDATE failed");
                if (skippedUpdate && updatedRows.empty()) continue;
                if (updatedRows.size() != 1) {
                    std::cout << "ON CONFLICT DO UPDATE failed" << std::endl;
                    return true;
                }
                if (!stmt.returning.empty()) {
                    auto images = updatedReturningImages(updateImages,&conflictVirtualRows);
                    for (auto& image : images) addReturningImage(std::move(image));
                }
                ++inserted;
                continue;
            }
            raiseInsertConflict(s, stmt.tableName, resolvedTable, table, batchSchema);
            std::cout << "ERROR: Duplicate key (SQLSTATE 23505)" << std::endl;
            return true;
        }
        if (status != DBStatus::OK) {
            if (status == DBStatus::STRING_DATA_RIGHT_TRUNCATION) {
                std::cout << "ERROR: value too long for character column "
                             "(SQLSTATE 22001)" << std::endl;
                return true;
            }
            std::cout << "ERROR: Invalid data, please check (SQLSTATE "
                      << sqlstateForDBStatus(status) << ")" << std::endl;
            return true;
        }
        if (!stmt.returning.empty() && !sqlInsertedRows.empty()) {
            ReturningRowImage image{{}, sqlInsertedRows.back(), ReturningProjection::Source::New,
                {}, virtualRows.get(sqlInsertedRows.size()-1,sqlInsertedRows.size())};
            image.newPresent = true;
            addReturningImage(std::move(image));
        }
        ++inserted;
    }

    if (selectCursor) selectCursor->close();
    // Stopping on a returned row leaves the source end unread, even if it was
    // the last input. Already queued row triggers must still be drained.
    const bool reachedEnd = !limitedReturning || limitedResult.rows.size() < returningLimit;
    if (limitedReturning) {
        PreparedReturningExecution::publishCollected(std::move(limitedResult), "INSERT");
    } else if (!stmt.returning.empty()) {
        if (!returningExecution->publish(returningImages, "INSERT")) return true;
    }
    try {
        g_engine.finishInsertStatementTriggers(batchSchema, reachedEnd);
    } catch (...) {
        clearLastDmlResult();
        throw;
    }
    std::cout << inserted << " row(s) inserted" << std::endl;
    if (!stmt.returning.empty()) printReturningRows(g_lastDmlResult);
    if (!statementScope->finish()) {
        std::cout << "Could not finish INSERT statement transaction"
                  << std::endl;
        return true;
    }
    if (stmt.returning.empty()) publishMutationCount("INSERT", inserted);
    return false;
}

bool executeUpdateFromJoin(const UpdateStmt& stmt, Session& s, bool& fallback) {
    fallback = false;
    if (!stmt.fromClause || stmt.fromClause->type != FromItem::Type::Join) {
        fallback = true;
        return false;
    }
    if (!checkDatabase(s)) return true;

    const std::string requestedTable = identifier(stmt.tableName);
    bool viewTarget = false;
    const std::string resolvedTable =
        resolveTable(s, stmt.tableName, true, &viewTarget, nullptr, true);
    if (viewTarget) {
        fallback = true;
        return false;
    }
    if (!g_engine.tableExists(s.currentDB, resolvedTable)) {
        std::cout << "Table " << requestedTable << " not exist" << std::endl;
        return true;
    }
    if (!checkTablePrivilege(s, requestedTable,
                             StorageEngine::TablePrivilege::Update)) return true;

    const TableSchema targetSchema = g_engine.getTableSchema(s.currentDB, resolvedTable);
    const auto targetGeneration=freezeGeneratedInput(targetSchema,s.currentDB,resolvedTable);
    CapturedVirtualRows virtualRows(targetSchema,!stmt.returning.empty());
    const std::string targetQualifier = stmt.alias.empty()
        ? unqualifiedRelationName(requestedTable)
        : identifier(stmt.alias);
    DmlStatementScope statementScope(g_engine, s.currentDB);
    if (!statementScope.ready()) {
        std::cout << "ERROR: UPDATE FROM could not establish an atomic statement "
                     "boundary (SQLSTATE 58030)" << std::endl;
        return true;
    }
    std::vector<StructuredSourceRelation> sources;
    std::vector<Expr*> joinPredicates;
    const StructuredRelationResult relationResult = collectStructuredRelations(
        stmt.fromClause.get(), s, targetQualifier, sources, joinPredicates);
    if (relationResult == StructuredRelationResult::Unsupported) {
        fallback = true;
        return false;
    }
    if (relationResult == StructuredRelationResult::Error) return true;

    std::vector<std::string> columns;
    std::map<std::string, std::string> staticUpdates;
    std::map<std::string, const Expr*> expressionUpdates;
    for (const auto& [rawColumn, expression] : stmt.setClauses) {
        const std::string column = identifier(rawColumn);
        columns.push_back(column);
        if (!findTableColumn(targetSchema, column)) {
            std::cout << "Column " << column << " does not exist" << std::endl;
            return true;
        }
        if (isDefaultValue(expression)) {
            fallback = true;
            return false;
        }
        ExprEvaluator evaluator;
        if (!validateStructuredExpression(expression.get(), targetSchema,
                                          targetQualifier, sources, evaluator)) {
            fallback = true;
            return false;
        }
        if (referencesColumn(expression.get())) {
            expressionUpdates[column] = expression.get();
        } else {
            std::string value;
            if (!evaluateValue(expression, s.currentDB, value)) {
                fallback = true;
                return false;
            }
            staticUpdates[column] = std::move(value);
        }
    }
    if (staticUpdates.empty() && expressionUpdates.empty()) {
        std::cout << "SQL syntax error: empty UPDATE SET clause" << std::endl;
        return true;
    }
    if (!sessionIsAdmin(s) && !isTempTable(s, requestedTable) &&
        !g_engine.hasColumnPermission(
            s.currentDB, requestedTable, effectiveSessionRole(s),
            StorageEngine::TablePrivilege::Update, columns)) {
        std::cout << "permission denied: UPDATE on restricted columns of table "
                  << requestedTable << std::endl;
        return true;
    }
    for (Expr* predicate : joinPredicates) {
        ExprEvaluator evaluator;
        if (!validateStructuredExpression(predicate, targetSchema, targetQualifier,
                                           sources, evaluator)) {
            fallback = true;
            return false;
        }
    }
    if (stmt.whereClause) {
        ExprEvaluator evaluator;
        if (!validateStructuredExpression(stmt.whereClause.get(), targetSchema,
                                           targetQualifier, sources, evaluator)) {
            fallback = true;
            return false;
        }
    }

    std::vector<std::map<std::string, std::string>> targetRows;
    if (!collectTableRows(s.currentDB, resolvedTable, targetSchema, "UPDATE", targetRows)) {
        fallback = true;
        return false;
    }
    std::map<std::string, std::map<std::string, std::string>> matchedUpdates;
    bool evaluationFailed = false;
    for (const auto& targetValues : targetRows) {
        findStructuredMatch(
            targetValues, targetSchema, targetQualifier, sources, joinPredicates,
            stmt.whereClause.get(), s.currentDB,
            [&](const RowContext&, const StructuredSourceTuple& sourceRows) {
                std::map<std::string, std::string> effectiveUpdates = staticUpdates;
                for (const auto& [column, expression] : expressionUpdates) {
                    std::string value;
                    if (!evaluateStructuredExpression(
                            expression, targetValues, targetSchema, targetQualifier,
                            sources, sourceRows, s.currentDB, value,targetGeneration)) {
                        evaluationFailed = true;
                        return true;
                    }
                    effectiveUpdates[column] = std::move(value);
                }
                matchedUpdates.emplace(rowValueKey(targetValues),
                                      std::move(effectiveUpdates));
                return true;
            }, evaluationFailed,targetGeneration);
        if (evaluationFailed) break;
    }
    if (evaluationFailed) {
        std::cout << "UPDATE FROM expression evaluation failed" << std::endl;
        return true;
    }

    const ReturningBinding updateReturningBinding = returningBinding(
        stmt.returningOptions, requestedTable, stmt.alias);
    std::vector<ReturningProjection> returningProjections;
    if (!stmt.returning.empty() &&
        !buildReturningProjections(stmt.returning, targetSchema,
                                   updateReturningBinding,
                                   returningProjections, s.currentDB)) {
        fallback = true;
        return false;
    }
    std::vector<std::map<std::string, std::string>> updatedRows;
    std::vector<StorageEngine::UpdateRowImage> updateImages;
    StorageEngine::UpdateResolver updateResolver;
    if (!expressionUpdates.empty()) {
        updateResolver = [matchedUpdates](
                             const std::map<std::string, std::string>& oldValues,
                             std::map<std::string, std::string>& effectiveUpdates) {
            const auto it = matchedUpdates.find(rowValueKey(oldValues));
            if (it == matchedUpdates.end()) return false;
            effectiveUpdates = it->second;
            return true;
        };
    }
    const StorageEngine::UpdateMatcher updateMatcher = [matchedUpdates](
        const std::map<std::string, std::string>& oldValues) {
        return matchedUpdates.find(rowValueKey(oldValues)) != matchedUpdates.end();
    };
    size_t affectedRows = 0;
    const DBStatus status = g_engine.update(
        s.currentDB, resolvedTable, staticUpdates, {},
        stmt.returning.empty() ? nullptr : &updatedRows,
        updateResolver, updateMatcher, &affectedRows,
        stmt.returning.empty() ? nullptr : &updateImages,virtualRows.output(),true);
    if (status != DBStatus::OK) {
        std::cout << "ERROR: UPDATE FROM failed (SQLSTATE "
                  << sqlstateForDBStatus(status) << ")" << std::endl;
        return true;
    }
    if (!stmt.returning.empty()) {
        if (!publishReturning(
                returningProjections, targetSchema,
                s.currentDB, updatedReturningImages(updateImages,&virtualRows),
                "UPDATE")) return true;
    }
    if (!statementScope.finish()) {
        clearLastDmlResult();
        std::cout << "ERROR: UPDATE FROM transaction finish failed "
                     "(SQLSTATE 58030)" << std::endl;
        return true;
    }
    std::cout << "Update done" << std::endl;
    if (!stmt.returning.empty()) printReturningRows(g_lastDmlResult);
    else publishMutationCount("UPDATE", affectedRows);
    return false;
}

bool executeUpdateFrom(const UpdateStmt& stmt, Session& s, bool& fallback) {
    fallback = false;
    if (stmt.fromClause && stmt.fromClause->type == FromItem::Type::Join) {
        return executeUpdateFromJoin(stmt, s, fallback);
    }
    if (!stmt.fromClause || stmt.fromClause->type != FromItem::Type::Table) {
        fallback = true;
        return false;
    }
    if (!checkDatabase(s)) return true;

    const std::string requestedTable = identifier(stmt.tableName);
    bool viewTarget = false;
    const std::string resolvedTable =
        resolveTable(s, stmt.tableName, true, &viewTarget, nullptr, true);
    if (viewTarget) {
        fallback = true;
        return false;
    }
    if (!g_engine.tableExists(s.currentDB, resolvedTable)) {
        std::cout << "Table " << requestedTable << " not exist" << std::endl;
        return true;
    }

    const std::string requestedSource = identifier(stmt.fromClause->tableName);
    const std::string resolvedSource = resolveTable(s, requestedSource);
    if (g_engine.viewExists(s.currentDB, requestedSource) ||
        g_engine.isMaterializedView(s.currentDB, requestedSource) ||
        !g_engine.tableExists(s.currentDB, resolvedSource)) {
        fallback = true;
        return false;
    }
    if (!checkTablePrivilege(s, requestedTable,
                             StorageEngine::TablePrivilege::Update) ||
        !checkTablePrivilege(s, requestedSource,
                             StorageEngine::TablePrivilege::Select)) {
        return true;
    }

    const TableSchema targetSchema = g_engine.getTableSchema(s.currentDB, resolvedTable);
    const auto targetGeneration=freezeGeneratedInput(targetSchema,s.currentDB,resolvedTable);
    CapturedVirtualRows virtualRows(targetSchema,!stmt.returning.empty());
    const TableSchema sourceSchema = g_engine.getTableSchema(s.currentDB, resolvedSource);
    const auto sourceGeneration=freezeGeneratedInput(sourceSchema,s.currentDB,resolvedSource);
    const std::string targetQualifier = stmt.alias.empty()
        ? unqualifiedRelationName(requestedTable)
        : identifier(stmt.alias);
    const std::string sourceQualifier = stmt.fromClause->alias.empty()
        ? unqualifiedRelationName(requestedSource)
        : identifier(stmt.fromClause->alias);

    std::vector<std::string> columns;
    std::map<std::string, std::string> staticUpdates;
    std::map<std::string, const Expr*> expressionUpdates;
    for (const auto& [rawColumn, expression] : stmt.setClauses) {
        const std::string column = identifier(rawColumn);
        columns.push_back(column);
        if (!findTableColumn(targetSchema, column)) {
            std::cout << "Column " << column << " does not exist" << std::endl;
            return true;
        }
        if (isDefaultValue(expression)) {
            fallback = true;
            return false;
        }
        ExprEvaluator evaluator;
        if (!validateUpdateFromExpression(expression.get(), targetSchema,
                                           targetQualifier, sourceSchema,
                                           sourceQualifier, evaluator)) {
            fallback = true;
            return false;
        }
        if (referencesColumn(expression.get())) {
            expressionUpdates[column] = expression.get();
        } else {
            std::string value;
            if (!evaluateValue(expression, s.currentDB, value)) {
                fallback = true;
                return false;
            }
            staticUpdates[column] = std::move(value);
        }
    }
    if (staticUpdates.empty() && expressionUpdates.empty()) {
        std::cout << "SQL syntax error: empty UPDATE SET clause" << std::endl;
        return true;
    }
    if (!sessionIsAdmin(s) && !isTempTable(s, requestedTable) &&
        !g_engine.hasColumnPermission(
            s.currentDB, requestedTable, effectiveSessionRole(s),
            StorageEngine::TablePrivilege::Update, columns)) {
        std::cout << "permission denied: UPDATE on restricted columns of table "
                  << requestedTable << std::endl;
        return true;
    }
    if (stmt.whereClause) {
        ExprEvaluator evaluator;
        if (!validateUpdateFromExpression(stmt.whereClause.get(), targetSchema,
                                           targetQualifier, sourceSchema,
                                           sourceQualifier, evaluator)) {
            fallback = true;
            return false;
        }
    }

    DmlStatementScope statementScope(g_engine, s.currentDB);
    if (!statementScope.ready()) {
        std::cout << "ERROR: UPDATE FROM could not establish an atomic statement "
                     "boundary (SQLSTATE 58030)" << std::endl;
        return true;
    }

    std::vector<std::map<std::string, std::string>> sourceRows;
    if (!collectTableRows(s.currentDB, resolvedSource, sourceSchema, "SELECT", sourceRows)) {
        fallback = true;
        return false;
    }

    std::map<std::string, std::map<std::string, std::string>> matchedUpdates;
    bool evaluationFailed = false;
    std::vector<std::map<std::string, std::string>> targetRows;
    if (!collectTableRows(s.currentDB, resolvedTable, targetSchema, "UPDATE", targetRows)) {
        fallback = true;
        return false;
    }
    for (const auto& targetValues : targetRows) {
        if (evaluationFailed) break;
        for (const auto& sourceValues : sourceRows) {
            ExprEvaluator evaluator;
            evaluator.setCurrentDB(s.currentDB);
            const RowContext context = updateFromContext(
                targetValues, targetSchema, targetQualifier,
                sourceValues, sourceSchema, sourceQualifier,s.currentDB,targetGeneration,sourceGeneration);
            if (stmt.whereClause) {
                const ExprValue predicate = evaluator.eval(stmt.whereClause.get(), context);
                if (predicate.isUnknown() || predicate.isNull || !predicate.asBool()) continue;
            }

            std::map<std::string, std::string> effectiveUpdates = staticUpdates;
            for (const auto& [column, expression] : expressionUpdates) {
                std::string value;
                if (!evaluateUpdateFromExpression(
                        expression, targetValues, targetSchema, targetQualifier,
                        sourceValues, sourceSchema, sourceQualifier,
                        s.currentDB, value,targetGeneration,sourceGeneration)) {
                    evaluationFailed = true;
                    break;
                }
                effectiveUpdates[column] = std::move(value);
            }
            matchedUpdates.emplace(rowValueKey(targetValues), std::move(effectiveUpdates));
            break; // PostgreSQL permits one source row to determine each target row.
        }
    }
    if (evaluationFailed) {
        std::cout << "UPDATE FROM expression evaluation failed" << std::endl;
        return true;
    }

    const ReturningBinding updateReturningBinding = returningBinding(
        stmt.returningOptions, requestedTable, stmt.alias);
    std::vector<ReturningProjection> returningProjections;
    if (!stmt.returning.empty() &&
        !buildReturningProjections(stmt.returning, targetSchema,
                                   updateReturningBinding,
                                   returningProjections, s.currentDB)) {
        fallback = true;
        return false;
    }
    std::vector<std::map<std::string, std::string>> updatedRows;
    std::vector<StorageEngine::UpdateRowImage> updateImages;
    StorageEngine::UpdateResolver updateResolver;
    if (!expressionUpdates.empty()) {
        updateResolver = [matchedUpdates](
                             const std::map<std::string, std::string>& oldValues,
                             std::map<std::string, std::string>& effectiveUpdates) {
            const auto it = matchedUpdates.find(rowValueKey(oldValues));
            if (it == matchedUpdates.end()) return false;
            effectiveUpdates = it->second;
            return true;
        };
    }
    const StorageEngine::UpdateMatcher updateMatcher = [matchedUpdates](
        const std::map<std::string, std::string>& oldValues) {
        return matchedUpdates.find(rowValueKey(oldValues)) != matchedUpdates.end();
    };
    size_t affectedRows = 0;
    const DBStatus status = g_engine.update(
        s.currentDB, resolvedTable, staticUpdates, {},
        stmt.returning.empty() ? nullptr : &updatedRows,
        updateResolver, updateMatcher, &affectedRows,
        stmt.returning.empty() ? nullptr : &updateImages,virtualRows.output(),true);
    if (status != DBStatus::OK) {
        std::cout << "ERROR: UPDATE FROM failed (SQLSTATE "
                  << sqlstateForDBStatus(status) << ")" << std::endl;
        return true;
    }
    if (!stmt.returning.empty()) {
        if (!publishReturning(
                returningProjections, targetSchema,
                s.currentDB, updatedReturningImages(updateImages,&virtualRows),
                "UPDATE")) return true;
    }
    if (!statementScope.finish()) {
        clearLastDmlResult();
        std::cout << "ERROR: UPDATE FROM transaction finish failed "
                     "(SQLSTATE 58030)" << std::endl;
        return true;
    }
    std::cout << "Update done" << std::endl;
    if (!stmt.returning.empty()) printReturningRows(g_lastDmlResult);
    else publishMutationCount("UPDATE", affectedRows);
    return false;
}

bool rejectDuplicateUpdateAssignments(const UpdateStmt& statement, Session& session,
                                      const std::string& originalSql, bool& handled) {
    std::set<std::string> targets;
    std::string duplicate;
    for (const auto& assignment : statement.setClauses) {
        const auto path = update_target_detail::path(assignment.first);
        if (!path.empty() || dynamic_cast<const ArrayUpdate*>(assignment.second.get()))
            continue; // the binder combines validated partial writes
        const auto name = identifier(assignment.first);
        if (!targets.insert(name).second && duplicate.empty()) duplicate = name;
    }
    if (duplicate.empty()) return false;
    handled = true;
    if (!checkDatabase(session) ||
        !checkTablePrivilege(session, identifier(statement.tableName),
                             StorageEngine::TablePrivilege::Update)) return true;
    // A duplicate is a semantic error, not a grammar error: preserve every
    // original RHS and resolve all namespaces/routines before rejecting it.
    // No FROM scan, volatile expression, DEFAULT or RETURNING is executed.
    auto prepared = std::make_shared<PreparedQuery>(
        g_engine.prepareBoundQuery(session.currentDB, originalSql));
    auto* update = dynamic_cast<UpdateStmt*>(prepared->ast.get());
    if (!update) throw DbError("XX000", "duplicate UPDATE preparation changed command");
    const PreparedQuery::SourceRange* target = nullptr;
    for (const auto& range : prepared->sourceRanges)
        if (range.owner == update && !range.source) target = &range;
    if (!target) throw DbError("XX000", "duplicate UPDATE has no target descriptor");
    for (auto& assignment : update->setClauses) {
        const auto name = identifier(assignment.first);
        const auto column = std::find_if(target->columns.begin(), target->columns.end(),
            [&](const auto& item) { return item.name == name; });
        if (column == target->columns.end())
            throw DbError("42703", "column does not exist: " + name);
        const auto* literal = dynamic_cast<LiteralExpr*>(assignment.second.get());
        if (literal && !literal->preparedSubquery && literal->typeName.empty() &&
            !literal->value.empty() && literal->value.front() == '\'') {
            auto cast = std::make_unique<CastExpr>();
            cast->typeName = column->type;
            cast->operand = std::move(assignment.second);
            assignment.second = std::move(cast);
        }
    }
    if (auto* literal = dynamic_cast<LiteralExpr*>(update->whereClause.get())) {
        if (!literal->preparedSubquery && literal->typeName.empty() &&
            (literal->value == "null" || (!literal->value.empty() && literal->value.front() == '\''))) {
            auto cast = std::make_unique<CastExpr>();
            cast->typeName = "boolean";
            cast->operand = std::move(update->whereClause);
            update->whereClause = std::move(cast);
        }
    }
    PreparedQueryExecution execution(prepared, &g_engine, session.currentDB);
    if (update->whereClause && ExprHelper::canonicalResultTypeName(
            ExprHelper::inferParsedResultType(update->whereClause.get(), {},
                                             session.currentDB, &g_engine)) != "boolean")
        throw DbError("42804", "argument of WHERE must be type boolean");
    // PostgreSQL converts unknown input constants during analysis. It does
    // not run constant arithmetic (1/0) or integer narrowing before the
    // duplicate-target error. Validate input casts, not all pure expressions.
    std::function<void(Expr*)> inputConversions;
    std::function<void(Stmt*)> childInputs;
    std::function<void(FromItem*)> sourceInputs;
    const auto windowInputs = [&](WindowDef& window) {
        for (auto& item : window.partitionBy) inputConversions(item.get());
        for (auto& item : window.orderBy) inputConversions(item.first.get());
        inputConversions(window.frameStart.get());
        inputConversions(window.frameEnd.get());
    };
    sourceInputs = [&](FromItem* source) {
        if (!source) return;
        sourceInputs(source->left.get());
        sourceInputs(source->right.get());
        childInputs(source->subquery.get());
        inputConversions(source->joinCondition.get());
    };
    childInputs = [&](Stmt* child) {
        auto* select = dynamic_cast<SelectStmt*>(child);
        if (!select) return;
        for (auto& cte : select->ctes) childInputs(cte.query.get());
        sourceInputs(select->fromClause.get());
        for (auto& item : select->selectList) inputConversions(item.expr.get());
        for (auto& row : select->valuesRows)
            for (auto& item : row) inputConversions(item.get());
        for (auto& item : select->distinctOn) inputConversions(item.get());
        inputConversions(select->whereClause.get());
        for (auto& item : select->groupBy) inputConversions(item.get());
        for (auto& group : select->groupByElems)
            for (auto& item : group.exprs) inputConversions(item.get());
        inputConversions(select->having.get());
        for (auto& item : select->orderBy) inputConversions(item.expr.get());
        for (auto& window : select->windowDefs) windowInputs(window);
        childInputs(select->setOpLhs.get()); childInputs(select->setOpRhs.get());
    };
    inputConversions = [&](Expr* expression) {
        if (!expression) return;
        if (expression->preparedSubquery) {
            childInputs(expression->preparedSubquery.get());
            return;
        }
        if (auto* cast = dynamic_cast<CastExpr*>(expression)) {
            inputConversions(cast->operand.get());
            const auto* literal = dynamic_cast<const LiteralExpr*>(cast->operand.get());
            if (literal && !literal->preparedSubquery && literal->typeName.empty() &&
                !literal->value.empty() && literal->value.front() == '\'') {
                execution.prepareExpression(cast);
                (void)execution.evaluate(cast, execution.context());
            }
        } else if (auto* node = dynamic_cast<UnaryOpExpr*>(expression)) {
            inputConversions(node->operand.get());
        } else if (auto* node = dynamic_cast<BinaryOpExpr*>(expression)) {
            inputConversions(node->left.get()); inputConversions(node->right.get());
        } else if (auto* node = dynamic_cast<CaseExpr*>(expression)) {
            inputConversions(node->switchExpr.get()); inputConversions(node->elseExpr.get());
            for (auto& arm : node->whenClauses) {
                inputConversions(arm.first.get()); inputConversions(arm.second.get());
            }
        } else if (auto* node = dynamic_cast<FunctionCallExpr*>(expression)) {
            for (auto& argument : node->args) inputConversions(argument.get());
            for (auto& argument : node->namedArgs) inputConversions(argument.value.get());
            for (auto& key : node->aggregateOrderKeys) inputConversions(key.expr.get());
            inputConversions(node->filter.get());
            if (node->hasOver) windowInputs(node->over);
        } else if (auto* node = dynamic_cast<ArrayExpr*>(expression)) {
            for (auto& element : node->elements) inputConversions(element.get());
        } else if (auto* node = dynamic_cast<RowExpr*>(expression)) {
            for (auto& element : node->elements) inputConversions(element.get());
        }
    };
    sourceInputs(update->fromClause.get());
    for (auto& assignment : update->setClauses)
        if (!isDefaultValue(assignment.second)) {
            execution.prepareExpression(assignment.second.get());
            inputConversions(assignment.second.get());
        }
    if (update->whereClause) {
        execution.prepareExpression(update->whereClause.get());
        inputConversions(update->whereClause.get());
    }
    for (auto& item : update->returning)
        if (item.expr && !isStarProjection(item.expr.get())) {
            execution.prepareExpression(item.expr.get()); inputConversions(item.expr.get());
        }
    throw DbError("42601", "multiple assignments to column \"" + duplicate + "\"");
}

static std::vector<std::string> boundIntegerPrimaryKeyCandidates(
        const Expr* where, const TableSchema& table, size_t target) {
    const auto isolation = g_engine.getIsolationLevel();
    if (isolation != IsolationLevel::READ_COMMITTED && isolation != IsolationLevel::REPEATABLE_READ)
        return {};
    const auto signedType = [](const std::string& type) {
        return type == "smallint" || type == "integer" || type == "bigint";
    };
    const auto* equality = dynamic_cast<const BinaryOpExpr*>(where);
    if (!equality || equality->op != "=" || equality->preparedSubquery) return {};
    const auto* column = dynamic_cast<const ColumnRefExpr*>(equality->left.get());
    const auto* input = equality->right.get();
    if (!column || column->preparedSubquery || !column->binding || column->binding->scopeDepth ||
        column->binding->mergedUsing || column->binding->sourceOrdinal != target ||
        column->binding->columnOrdinal >= table.len() || !input || input->preparedSubquery) return {};
    const size_t position = column->binding->columnOrdinal;
    const auto& stored = table.cols[position];
    if (!table.pkColIndices.empty()) {
        if (table.pkColIndices.size() != 1 || table.pkColIndices.front() != position) return {};
    } else if (!stored.isPrimaryKey || std::count_if(table.cols.begin(), table.cols.end(),
                   [](const Column& field) { return field.isPrimaryKey; }) != 1) return {};
    const auto type = ExprHelper::canonicalResultTypeName(stored.dataType);
    if (!signedType(type) || stored.isArray || stored.isUnsigned || !stored.domainName.empty() ||
        stored.generatedKind || ExprHelper::canonicalResultTypeName(column->binding->declaredType) != type)
        return {};
    if (equality->comparison) {
        const auto& comparison = *equality->comparison;
        if (!comparison.strict || !signedType(comparison.leftType) || !signedType(comparison.rightType) ||
            comparison.identity != "builtin-comparison:=(" + comparison.leftType + "," + comparison.rightType + ")")
            return {};
    }
    if (const auto* literal = dynamic_cast<const LiteralExpr*>(input);
        literal && !literal->typeName.empty() &&
        !signedType(ExprHelper::canonicalResultTypeName(literal->typeName))) return {};

    std::vector<std::string> conditions;
    if (!appendCondition(where, conditions) || conditions.size() != 1) return {};
    const std::string prefix = "=" + stored.dataName + " ";
    const auto& condition = conditions.front();
    if (condition.compare(0, prefix.size(), prefix) != 0 ||
        !signedType(ExprHelper::inferValuesResultType(condition.substr(prefix.size())))) return {};
    // The typed WHERE stays authoritative. This plain integer comparison
    // can only discard rows that cannot satisfy that bound predicate.
    conditions.front().insert(0, "apicond ");
    return conditions;
}

static std::vector<std::string> boundCompositePrimaryKeyCandidates(
        const Expr* where, const TableSchema& table, size_t target, const PreparedQuery* query = nullptr) {
    const auto values = composite_key_lookup::boundMutationValues(table, where, target, query);
    std::vector<std::string> conditions;
    conditions.reserve(values.size());
    for (const auto& [column, value] : values)
        conditions.push_back("apicond =" + regtype_detail::quoted(column) +
                             " " + quoteSetLiteral(value));
    return conditions;
}

// A necessary predicate only: storage scans the heap and the original bound
// WHERE remains authoritative for every candidate and every locked successor.
static std::optional<StorageEngine::IntegerHeapEqualityCandidate>
boundIntegerHeapEquality(const Expr* where, const TableSchema& table, size_t target) {
    const auto isolation = g_engine.getIsolationLevel();
    if ((isolation != IsolationLevel::READ_COMMITTED && isolation != IsolationLevel::REPEATABLE_READ) ||
        !table.physicalRelationId || table.isUnlogged ||
        table.formatVersion != DATA_FILE_FORMAT_VERSION ||
        std::any_of(table.cols.begin(), table.cols.end(),
                    [](const Column& field) { return field.generatedKind == 'v'; })) return {};
    const auto* equality = dynamic_cast<const BinaryOpExpr*>(where);
    if (!equality || equality->op != "=" || equality->preparedSubquery) return {};
    const auto* column = dynamic_cast<const ColumnRefExpr*>(equality->left.get());
    const bool columnOnLeft = column != nullptr;
    const Expr* input = equality->right.get();
    if (!columnOnLeft) {
        column = dynamic_cast<const ColumnRefExpr*>(equality->right.get());
        input = equality->left.get();
    }
    if (!column || column->preparedSubquery || !column->binding || column->binding->scopeDepth ||
        column->binding->mergedUsing || column->binding->sourceOrdinal != target ||
        column->binding->columnOrdinal >= table.len() || !input || input->preparedSubquery) return {};
    const size_t ordinal = column->binding->columnOrdinal;
    const auto& stored = table.cols[ordinal];
    // Preserve the existing primary-key probe and its fallback unchanged.
    if (stored.isPrimaryKey || std::find(table.pkColIndices.begin(), table.pkColIndices.end(), ordinal)
            != table.pkColIndices.end() || stored.isArray || stored.isUnsigned ||
        stored.isVariableLength || !stored.domainName.empty() || stored.generatedKind ||
        !stored.generatedExpr.empty() || stored.dataName != column->column) return {};
    const auto type = ExprHelper::canonicalResultTypeName(stored.dataType);
    const size_t width = type == "smallint" ? 2 : type == "integer" ? 4 : type == "bigint" ? 8 : 0;
    if (!width || stored.dsize != width ||
        ExprHelper::canonicalResultTypeName(column->binding->declaredType) != type ||
        column->binding->typeOid != mapBuiltinTypeNameToOid(type)) return {};

    std::string text;
    if (const auto* literal = dynamic_cast<const LiteralExpr*>(input)) {
        if (!literal->typeName.empty()) return {};
        text = literal->value;
    } else if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(input)) {
        const auto* literal = dynamic_cast<const LiteralExpr*>(unary->operand.get());
        if ((unary->op != "+" && unary->op != "-") || !literal ||
            literal->preparedSubquery || !literal->typeName.empty() || literal->value.empty() ||
            !std::all_of(literal->value.begin(), literal->value.end(),
                         [](unsigned char c) { return c >= '0' && c <= '9'; })) return {};
        text = unary->op + literal->value;
    } else return {};
    const auto inputType = ExprHelper::canonicalResultTypeName(ExprHelper::inferValuesResultType(text));
    if (inputType != "integer" && inputType != "bigint") return {};
    const char* first = text.data();
    const char* last = first + text.size();
    if (first != last && *first == '+') ++first;
    int64_t value = 0;
    const auto parsed = std::from_chars(first, last, value);
    if (first == last || parsed.ec != std::errc{} || parsed.ptr != last ||
        (type == "smallint" && (value < INT16_MIN || value > INT16_MAX)) ||
        (type == "integer" && (value < INT32_MIN || value > INT32_MAX))) return {};
    const auto integer = [](const std::string& valueType) {
        return valueType == "smallint" || valueType == "integer" || valueType == "bigint";
    };
    QueryComparisonBinding comparison;
    try {
        comparison = equality->comparison ? *equality->comparison :
            ExprEvaluator::resolveComparison("=", columnOnLeft ? type : inputType,
                                                 columnOnLeft ? inputType : type);
    } catch (const DbError&) { return {}; }
    if (!comparison.strict || comparison.op != "=" || !integer(comparison.leftType) ||
        !integer(comparison.rightType) || comparison.identity !=
            "builtin-comparison:=(" + comparison.leftType + "," + comparison.rightType + ")") return {};
    return StorageEngine::IntegerHeapEqualityCandidate{
        ordinal, stored.dataName, type, table.physicalRelationId, value};
}

bool executePreparedUpdate(const UpdateStmt& stmt, Session& s, bool& fallback,
                           const std::string& resolvedTable, bool viewTarget,
                           const std::string& originalSql, size_t returningLimit) {
    fallback = false;
    if (!checkDatabase(s)) return true;
    const std::string requestedTable = identifier(stmt.tableName);
    if (viewTarget) {
        fallback = true;
        return false;
    }
    if (!g_engine.tableExists(s.currentDB, resolvedTable))
        throw DbError("42P01", "relation does not exist: " + requestedTable);
    const bool temporary = ownedTemporaryWriteName(s, stmt.tableName) == resolvedTable;
    if (!temporary && !checkTablePrivilege(s, resolvedTable,
                             StorageEngine::TablePrivilege::Update, true)) return true;
    const TableSchema table = g_engine.getTableSchema(s.currentDB, resolvedTable);
    CapturedVirtualRows virtualRows(table,!stmt.returning.empty());
    std::vector<std::string> columns;
    std::set<std::string> explicitDefaults;
    std::map<std::string, const Column*> arrayDomainTargets;
    for (const auto& assignment : stmt.setClauses) {
        const auto path = update_target_detail::path(assignment.first);
        const auto column = identifier(path.empty() ? assignment.first : path.front());
        if (path.empty() && isDefaultValue(assignment.second)) explicitDefaults.insert(column);
        const auto declaration = std::find_if(table.cols.begin(), table.cols.end(),
            [&](const auto& field) { return field.dataName == column; });
        if (declaration == table.cols.end())
            throw DbError("42703", "column does not exist: " + column);
        if (declaration->isArray && !declaration->domainName.empty())
            arrayDomainTargets.emplace(column, &*declaration);
        if (std::find(columns.begin(), columns.end(), column) == columns.end())
            columns.push_back(column);
    }
    if (columns.empty()) throw DbError("42601", "empty UPDATE SET clause");
    if (!sessionIsAdmin(s) && !temporary &&
        !g_engine.hasColumnPermission(s.currentDB, resolvedTable,
            effectiveSessionRole(s), StorageEngine::TablePrivilege::Update, columns)) {
        std::cout << "permission denied: UPDATE on restricted columns of table "
                  << requestedTable << " (SQLSTATE 42501)" << std::endl;
        return true;
    }

    // Prepare the original whole statement, not a stringified predicate or
    // fictitious routine variables. Every column has an owner/source/ordinal
    // and all names/routine signatures are checked before any SET is run or
    // a legacy RETURNING capability check can silently choose a fallback.
    // Unknown RETURNING names are SQL errors, not unsupported syntax.
    auto prepared = std::make_shared<PreparedQuery>(
        g_engine.prepareBoundQuery(s.currentDB, originalSql));
    auto* update = dynamic_cast<UpdateStmt*>(prepared->ast.get());
    if (!update || update->fromClause || !update->whereCurrentOf.empty())
        throw DbError("XX000", "prepared UPDATE shape differs from dispatch");

    const ReturningBinding binding = returningBinding(
        stmt.returningOptions, requestedTable, stmt.alias);
    // Bare unknown strings and NULL acquire the boolean WHERE context. Typed
    // text/numeric expressions must not pass just because they return NULL.
    if (auto* literal = dynamic_cast<LiteralExpr*>(update->whereClause.get())) {
        if (literal->typeName.empty() &&
            (literal->value == "null" || (!literal->value.empty() &&
                                         literal->value.front() == '\''))) {
            auto cast = std::make_unique<CastExpr>();
            cast->typeName = "boolean";
            cast->operand = std::move(update->whereClause);
            update->whereClause = std::move(cast);
        }
    }
    size_t targetOrdinal = static_cast<size_t>(-1);
    const PreparedQuery::SourceRange* targetRange = nullptr;
    for (const auto& source : prepared->sourceRanges) {
        if (source.owner == update && !source.relationName.empty()) {
            if (targetOrdinal != static_cast<size_t>(-1))
                throw DbError("XX000", "ordinary UPDATE has multiple target ranges");
            targetOrdinal = source.ordinal;
            targetRange = &source;
        }
    }
    if (targetOrdinal == static_cast<size_t>(-1))
        throw DbError("XX000", "prepared UPDATE has no target range");
    for (auto& assignment : update->setClauses) {
        const auto* literal = dynamic_cast<LiteralExpr*>(assignment.second.get());
        if (!literal || !literal->typeName.empty() || literal->value.empty() ||
            literal->value.front() != '\'') continue;
        const auto column = std::find_if(targetRange->columns.begin(), targetRange->columns.end(),
            [&](const auto& candidate) { return candidate.name == identifier(assignment.first); });
        if (column == targetRange->columns.end())
            throw DbError("XX000", "UPDATE target descriptor has no assigned column");
        const auto type = ExprHelper::canonicalResultTypeName(column->type);
        // Unknown string literals acquire the assignment context. Keep
        // character lengths/arrays in storage validation, not explicit CAST
        // truncation rules. This conversion is pure and precedes empty input.
        static const std::set<std::string> contextual = {
            "smallint", "integer", "bigint", "numeric", "real", "double precision",
            "boolean", "date", "time", "timestamp", "timestamptz", "uuid", "money"
        };
        if (!contextual.count(type)) continue;
        auto cast = std::make_unique<CastExpr>();
        cast->typeName = type;
        cast->operand = std::move(assignment.second);
        assignment.second = std::move(cast);
    }
    PreparedQueryExecution execution(prepared, &g_engine, s.currentDB);
    PreparedReturningExecution returningExecution(execution, update, update->returning, binding, table, s.currentDB);
    // A lowered DEFAULT remains this execution's actual value root. Plan its
    // structural constants before row demand, including arguments of a
    // volatile default, without invoking that routine. Non-DEFAULT legacy
    // consumers keep their existing planning entry in this narrow change.
    for (auto& assignment : update->setClauses)
        if (!explicitDefaults.empty() && explicitDefaults.count(identifier(assignment.first)))
            execution.planExpressionConstants(assignment.second.get());
    if (update->whereClause) {
        const auto type = ExprHelper::canonicalResultTypeName(
            ExprHelper::inferParsedResultType(update->whereClause.get(), {},
                                             s.currentDB, &g_engine));
        if (type != "boolean")
            throw DbError("42804", "argument of WHERE must be type boolean");
        execution.prepareExpression(update->whereClause.get());
    }
    DatumMetadataContextPtr castMetadata;
    const auto isArrayDomainCast = [&](const std::string& spelling) {
        if (mapBuiltinTypeNameToOid(ExprHelper::canonicalResultTypeName(spelling))) return false;
        if (!castMetadata) castMetadata = g_engine.prepareDatumMetadataContext(s.currentDB);
        const auto target = castMetadata->declaration(spelling, 0);
        return target && target->kind == DatumKind::Array && target->actualOid != target->codecOid;
    };
    std::function<bool(const Expr*)> constantExpression = [&](const Expr* expression) {
        if (!expression) return true;
        // A scalar child uses a literal wrapper but is an executable query,
        // possibly correlated. Never fold it without the current OLD row.
        if (expression->preparedSubquery) return false;
        if (dynamic_cast<const LiteralExpr*>(expression)) return true;
        if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(expression))
            return constantExpression(unary->operand.get());
        if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(expression)) {
            if (binary->op == "::") {
                const auto* target = dynamic_cast<const LiteralExpr*>(binary->right.get());
                if (target && isArrayDomainCast(target->value)) return false;
            }
            return constantExpression(binary->left.get()) && constantExpression(binary->right.get());
        }
        if (const auto* cast = dynamic_cast<const CastExpr*>(expression))
            return !isArrayDomainCast(cast->typeName) && constantExpression(cast->operand.get());
        if (const auto* conditional = dynamic_cast<const CaseExpr*>(expression)) {
            if (!constantExpression(conditional->switchExpr.get()) ||
                !constantExpression(conditional->elseExpr.get())) return false;
            for (const auto& arm : conditional->whenClauses)
                if (!constantExpression(arm.first.get()) || !constantExpression(arm.second.get())) return false;
            return true;
        }
        // Never fold a function, source column, parameter or scalar child.
        return false;
    };
    if (update->whereClause && constantExpression(update->whereClause.get()))
        (void)execution.evaluate(update->whereClause.get(), execution.context());
    // An unknown string assigned to D[] is one input value for the
    // statement. Check it even when WHERE matches no rows, and preserve
    // the checked children so volatile constraints do not run per row.
    std::map<const Expr*, ExprValue> domainLiterals;
    SqlRow constantUpdates;
    for (auto& assignment : update->setClauses) {
        execution.prepareExpression(assignment.second.get());
        if (constantExpression(assignment.second.get())) {
            auto value = execution.evaluate(assignment.second.get(), execution.context());
            const auto* literal = dynamic_cast<const LiteralExpr*>(assignment.second.get());
            if (literal && literal->typeName.empty() && !literal->value.empty() &&
                literal->value.front() == '\'' && !value.isNull && !arrayDomainTargets.empty()) {
                const auto target = arrayDomainTargets.find(identifier(assignment.first));
                if (target != arrayDomainTargets.end() && stored_domain::hasDomainElements(*target->second) &&
                    !explicitDefaults.count(target->first)) {
                    const auto field = std::find_if(targetRange->columns.begin(), targetRange->columns.end(),
                        [&](const auto& candidate) { return candidate.name == target->first; });
                    if (field == targetRange->columns.end() ||
                        !stored_domain::convertIntegerLiteral(g_engine, s.currentDB, *target->second,
                                                             field->typeMetadata, value)) {
                        ExprEvaluator converter;
                        converter.setCurrentDB(s.currentDB);
                        converter.bindScalarFunctions(nullptr, &g_engine);
                        value = converter.convertArrayDomainBase(target->second->domainName, value);
                    }
                    domainLiterals.emplace(literal, value);
                }
            }
            // Physical input validation also runs for zero matches. NULL is
            // a row-level NOT NULL check, not an error on an empty UPDATE.
            if (!value.isNull) constantUpdates[identifier(assignment.first)] = value.value;
        }
    }
    validateTargetInputs(table, constantUpdates);
    for (auto& item : update->returning) {
        // RETURNING stars are expanded by the existing projection descriptor.
        if (item.expr && !isStarProjection(item.expr.get()))
            execution.prepareExpression(item.expr.get());
    }
    StorageEngine::SqlMutationCallbacks callbacks;
    callbacks.recheckOnConcurrentUpdate = true;
    callbacks.ownsUpdateStatementTriggers = true;
    const bool limitedReturning = returningLimit && !stmt.returning.empty() &&
        table.partitionType == TableSchema::PartitionType::None && !table.rowLevelSecurity;
    DmlResult limitedResult = limitedReturning ? returningExecution.makeResult() : DmlResult{};
    if (arrayDomainTargets.empty() && table.partitionType == TableSchema::PartitionType::None)
        callbacks.updateColumnDemand = updateColumnDemand(*update, table);
    const auto* columnDemand = callbacks.updateColumnDemand ? &*callbacks.updateColumnDemand : nullptr;
    if (limitedReturning) {
        callbacks.receiveUpdatedRow = [&](const SqlRow& oldRow, const SqlRow& newRow,
                                           const StorageEngine::OwningRowImagePtr& generated) {
            const ReturningRowImage image{oldRow, newRow, ReturningProjection::Source::New,
                {}, generated, true, true};
            returningExecution.append(image, limitedResult, columnDemand);
            return limitedResult.rows.size() < returningLimit;
        };
    }
    std::optional<CatalogManager::MetadataSnapshot> oldReferenceCatalog;
    const auto context = [&](const SqlRow& oldValues, bool retainAssignedArrays) {
        RowContext row = execution.context();
        const auto& descriptor = execution.sourceRange(targetOrdinal).columns;
        std::vector<ExprValue> cells;
        cells.reserve(descriptor.size());
        for (const auto& column : descriptor) {
            const auto found = oldValues.find(column.name);
            if(execution.generatedSourceRead(targetOrdinal,cells.size())){cells.emplace_back();continue;}
            if (found == oldValues.end() && columnDemand && !columnDemand->count(column.name)) {
                cells.emplace_back(column.type, std::string{}, true);
                continue;
            }
            if (found == oldValues.end())
                throw DbError("XX000", "UPDATE OLD row has an absent bound column");
            cells.emplace_back(column.type, found->second.value_or(""), !found->second);
            const auto& declaration = column.typeMetadata;
            if (retainAssignedArrays && !arrayDomainTargets.empty() && declaration && declaration->kind == DatumKind::Array &&
                declaration->actualOid != declaration->codecOid && declaration->arrayElement) {
                auto& cell = cells.back();
                const auto elementCodec = declaration->arrayElement->codecOid;
                if (!cell.isNull && (elementCodec == 2206 || elementCodec == 2205)) {
                    if (!oldReferenceCatalog)
                        oldReferenceCatalog = regtype_detail::metadata(g_engine, s.currentDB);
                    cell = stored_regtype_detail::load(cell.value, true, false,
                        *oldReferenceCatalog, &s, declaration, elementCodec == 2206 ? "regtype" : "regclass",
                        declaration->actualOid);
                } else if (!compound_value_detail::decodeArrayStorageInput(
                    cell, declaration, {}, declaration->actualOid)) {
                    throw DbError("XX001", "UPDATE could not decode its stored array domain value");
                }
            }
        }
        execution.setSourceInputs(row, targetOrdinal, cells,true);
        return row;
    };
    StorageEngine::SqlUpdateMatcher matcher;
    if (update->whereClause) matcher = [&](const SqlRow& oldValues) {
        const auto result = execution.evaluate(update->whereClause.get(), context(oldValues, false));
        if (ExprHelper::canonicalResultTypeName(result.typeName) != "boolean")
            throw DbError("42804", "argument of WHERE must be type boolean");
        return !result.isNull && result.asBool();
    };
    const auto resolveAssignments = [&](const SqlRow& oldValues, SqlRow& effectiveUpdates,
                                        StorageEngine::OwningSqlRow* convertedDomains) {
        const RowContext row = context(oldValues, convertedDomains != nullptr);
        // Each assignment reads the same OLD image. A domain cast retains
        // the converted datum alongside its normal physical input text.
        for (const auto& assignment : update->setClauses) {
            const auto literal = domainLiterals.find(assignment.second.get());
            auto value = literal == domainLiterals.end()
                ? execution.evaluate(assignment.second.get(), row) : literal->second;
            const auto target = identifier(assignment.first);
            const auto domain = arrayDomainTargets.find(target);
            if (domain != arrayDomainTargets.end())
                prepareDomainElements(value, *domain->second, s.currentDB);
            effectiveUpdates[target] = value.isNull
                ? SqlCell{} : SqlCell{stored_regtype_detail::storageText(value)};
            if (convertedDomains && domain != arrayDomainTargets.end() && value.compound &&
                (value.compound->validatedArrayDomainOid || stored_domain::hasDomainElements(*domain->second)))
                convertedDomains->emplace(target, std::move(value));
        }
        validateTargetInputs(table, effectiveUpdates);
        return true;
    };
    StorageEngine::SqlUpdateResolver resolver;
    if (arrayDomainTargets.empty()) {
        resolver = [&](const SqlRow& oldValues, SqlRow& updates) {
            return resolveAssignments(oldValues, updates, nullptr);
        };
    } else {
        callbacks.resolveArrayDomains = [&](int64_t, const SqlRow& oldValues,
                SqlRow& updates, StorageEngine::OwningSqlRow& convertedDomains) {
            return resolveAssignments(oldValues, updates, &convertedDomains);
        };
    }
    DmlStatementScope statementScope(g_engine, s.currentDB);
    if (!statementScope.ready())
        throw DbError("58030", "UPDATE could not establish an atomic statement boundary");
    std::vector<SqlRow> updatedRows;
    std::vector<StorageEngine::UpdateRowImage> images;
    size_t affectedRows = 0;
    // The partition root has no tuples of its own. Keep binding and
    // RETURNING metadata, but leave all leaves untouched for ONLY.
    if (!update->only || table.partitionType == TableSchema::PartitionType::None) {
        auto candidates = boundIntegerPrimaryKeyCandidates(update->whereClause.get(), table, targetOrdinal);
        if (candidates.empty())
            candidates = boundCompositePrimaryKeyCandidates(update->whereClause.get(), table, targetOrdinal);
        if (candidates.empty()) {
            callbacks.integerPrimaryKeyRange = preparedMutationPrimaryKeyRange(
                *prepared, update->whereClause.get(), table, targetOrdinal);
            callbacks.integerHeapEquality = boundIntegerHeapEquality(update->whereClause.get(), table, targetOrdinal);
            const auto& equality = callbacks.integerHeapEquality;
            if (table.partitionType == TableSchema::PartitionType::Range && equality &&
                equality->columnName == table.partitionKey &&
                std::all_of(table.partitionKey.begin(), table.partitionKey.end(),
                    [](unsigned char ch) { return std::isalnum(ch) || ch == '_'; })) {
                candidates.push_back("apicond =" + table.partitionKey + " " + std::to_string(equality->value));
            }
        }
        const auto recordArrayLookup = candidates.empty()
            ? bindStoredRecordArrayLookup(table, update->whereClause.get(), targetOrdinal) : std::nullopt;
        if (recordArrayLookup) callbacks.recordArrayLookup = &*recordArrayLookup;
        const DBStatus status = g_engine.updateRows(
            s.currentDB, resolvedTable, constantUpdates, candidates,
            stmt.returning.empty() || limitedReturning ? nullptr : &updatedRows, resolver, matcher,
            &affectedRows, stmt.returning.empty() || limitedReturning ? nullptr : &images,
            &callbacks, virtualRows.output(), true);
        if (status != DBStatus::OK)
            throw DbError(sqlstateForDBStatus(status), "UPDATE failed");
    }
    if (limitedReturning) {
        PreparedReturningExecution::publishCollected(std::move(limitedResult), "UPDATE");
    } else if (!stmt.returning.empty() &&
        !returningExecution.publish(updatedReturningImages(images,&virtualRows), "UPDATE", columnDemand)) return true;
    if (!statementScope.finish()) {
        clearLastDmlResult();
        throw DbError("58030", "UPDATE transaction finish failed");
    }
    std::cout << "Update done" << std::endl;
    if (!stmt.returning.empty()) printReturningRows(g_lastDmlResult);
    else publishMutationCount("UPDATE", affectedRows);
    return false;
}

bool executeUpdate(const UpdateStmt& stmt, Session& s, bool& fallback) {
    fallback = false;
    if (!stmt.whereCurrentOf.empty()) {
        std::cout << "ERROR: WHERE CURRENT OF is not supported for UPDATE "
                     "(SQLSTATE 0A000)" << std::endl;
        return true;
    }
    if (stmt.fromClause) return executeUpdateFrom(stmt, s, fallback);
    if (!checkDatabase(s)) return true;
    const std::string requestedTable = identifier(stmt.tableName);
    bool viewTarget = false;
    const std::string resolvedTable =
        resolveTable(s, stmt.tableName, true, &viewTarget, nullptr, true);
    if (viewTarget) {
        fallback = true;
        return false;
    }
    if (!g_engine.tableExists(s.currentDB, resolvedTable)) {
        std::cout << "Table " << requestedTable << " not exist" << std::endl;
        return true;
    }
    const bool temporary = ownedTemporaryWriteName(s, stmt.tableName) == resolvedTable;
    if (!temporary && !checkTablePrivilege(s, resolvedTable,
                             StorageEngine::TablePrivilege::Update, true)) return true;

    const TableSchema table = g_engine.getTableSchema(s.currentDB, resolvedTable);
    CapturedVirtualRows virtualRows(table,!stmt.returning.empty());
    const std::string targetQualifier = stmt.alias.empty()
        ? unqualifiedRelationName(requestedTable)
        : identifier(stmt.alias);
    std::vector<std::string> columns;
    SqlRow updates;
    std::map<std::string, const Expr*> expressionUpdates;
    for (const auto& [rawColumn, expr] : stmt.setClauses) {
        const std::string column = identifier(rawColumn);
        columns.push_back(column);
        if (isDefaultValue(expr)) {
            fallback = true;
            return false;
        }
        if (referencesColumn(expr.get())) {
            ExprEvaluator evaluator;
            if (!findTableColumn(table, column) ||
                !validateUpdateExpression(expr.get(), table, evaluator,
                                           targetQualifier)) {
                fallback = true;
                return false;
            }
            expressionUpdates[column] = expr.get();
            continue;
        }
        SqlCell value;
        if (!evaluateValue(expr, s.currentDB, value)) {
            fallback = true;
            return false;
        }
        updates[column] = std::move(value);
    }
    if (updates.empty() && expressionUpdates.empty()) {
        std::cout << "SQL syntax error: empty UPDATE SET clause" << std::endl;
        return true;
    }
    if (!sessionIsAdmin(s) && !temporary &&
        !g_engine.hasColumnPermission(
            s.currentDB, resolvedTable, effectiveSessionRole(s),
            StorageEngine::TablePrivilege::Update, columns)) {
        std::cout << "permission denied: UPDATE on restricted columns of table "
                  << requestedTable << " (SQLSTATE 42501)" << std::endl;
        return true;
    }

    std::vector<std::string> conditions;
    if (!buildConditions(stmt.whereClause, conditions)) {
        fallback = true;
        return false;
    }
    const ReturningBinding updateReturningBinding = returningBinding(
        stmt.returningOptions, requestedTable, stmt.alias);
    std::vector<ReturningProjection> returningProjections;
    if (!stmt.returning.empty() &&
        !buildReturningProjections(stmt.returning, table,
                                   updateReturningBinding,
                                   returningProjections, s.currentDB)) {
        fallback = true;
        return false;
    }
    std::vector<SqlRow> updatedRows;
    std::vector<StorageEngine::UpdateRowImage> updateImages;
    StorageEngine::SqlUpdateResolver updateResolver;
    const auto generation=freezeGeneratedInput(table,s.currentDB,resolvedTable);
    if (!expressionUpdates.empty()) {
        updateResolver = [&, targetQualifier](
                             const SqlRow& oldValues,
                             SqlRow& effectiveUpdates) {
            for (const auto& [column, expression] : expressionUpdates) {
                SqlCell value;
                if (!evaluateUpdateExpression(expression, oldValues, table,
                                              targetQualifier, s.currentDB, value,generation)) {
                    return false;
                }
                effectiveUpdates[column] = std::move(value);
            }
            return true;
        };
    }
    DmlStatementScope statementScope(g_engine, s.currentDB);
    if (!statementScope.ready()) {
        std::cout << "ERROR: UPDATE could not establish an atomic statement "
                     "boundary (SQLSTATE 58030)" << std::endl;
        return true;
    }
    size_t affectedRows = 0;
    const DBStatus status = g_engine.updateRows(
        s.currentDB, resolvedTable, updates, conditions,
        stmt.returning.empty() ? nullptr : &updatedRows, updateResolver,
        StorageEngine::SqlUpdateMatcher{}, &affectedRows,
        stmt.returning.empty() ? nullptr : &updateImages,nullptr,virtualRows.output(),true);
    if (status != DBStatus::OK) {
        std::cout << "ERROR: Update failed (SQLSTATE "
                  << sqlstateForDBStatus(status) << ")" << std::endl;
        return true;
    }
    if (!stmt.returning.empty()) {
        if (!publishReturning(
                returningProjections, table,
                s.currentDB, updatedReturningImages(updateImages,&virtualRows),
                "UPDATE")) return true;
    }
    if (!statementScope.finish()) {
        clearLastDmlResult();
        std::cout << "ERROR: UPDATE transaction finish failed "
                     "(SQLSTATE 58030)" << std::endl;
        return true;
    }
    std::cout << "Update done" << std::endl;
    if (!stmt.returning.empty()) printReturningRows(g_lastDmlResult);
    else publishMutationCount("UPDATE", affectedRows);
    return false;
}

static std::shared_ptr<const ReturningSourceBindings> mergeReturningBindings(
    const std::vector<StructuredSourceRelation>& sources,const MergeReturningSourceStore* store) {
    if(!store)return {};
    std::shared_ptr<ReturningSourceBindings> bindings;
    for(const auto& captured:store->sources) {
        const size_t source=captured.first;const auto& relation=sources.at(source);
        const auto& capture=captured.second;
        if(!capture.occurrence)throw DbError("XX000","MERGE source lost its original syntax occurrence");
        for(const size_t i:capture.columns) {
            if(!bindings)bindings=std::make_shared<ReturningSourceBindings>();
            std::string name;
            QueryColumnBinding binding;
            if (relation.queryDescriptor) {
                const auto& output = relation.queryDescriptor->at(i);
                name = output.name;
                binding = QueryColumnBinding{0, 4 + source, i, output.type, false,
                                             output.typeOid, output.typeMetadata};
                const ReturningSourceKey unqualified{"", "", name};
                if (store->references.count(unqualified)) bindings->named.emplace(unqualified, binding);
            } else {
                const auto& column = relation.schema.cols[i];
                name = column.dataName;
                binding = QueryColumnBinding{0,4+source,i,ExprHelper::canonicalResultTypeName(
                    column.dataType+(column.isArray?"[]":"")),false};
                if (capture.metadata) {
                    const auto declared = capture.metadata->columns.find(name);
                    if (declared != capture.metadata->columns.end()) binding.typeMetadata = declared->second;
                }
                if (binding.typeMetadata) binding.typeOid = binding.typeMetadata->actualOid;
            }
            const ReturningSourceKey qualified{"", relation.qualifier, name};
            if (store->references.count(qualified)) bindings->named.emplace(qualified, binding);
            bindings->columns.push_back({relation.qualifier, std::move(name), std::move(binding)});
        }
    }
    return bindings;
}

static ReturningSourceCellsPtr mergeReturningSourceCells(
    const ReturningSourceBindings& bindings,const std::vector<size_t>* positions,
    const MergeReturningSourceStore& store, const std::vector<StructuredSourceRelation>& relations) {
    auto result=std::make_shared<ReturningSourceCells>();
    std::set<std::pair<size_t,size_t>> published;
    for (const auto& column : bindings.columns) {
        const auto& binding=column.binding;const size_t source=binding.sourceOrdinal-4;
        const auto& captured=store.sources.at(source);
        const auto& relation = relations.at(source);
        if (relation.queryDescriptor) {
            ExprValue value(binding.declaredType, "", true);
            if (positions) value = relation.typedRows().at(positions->at(source)).at(binding.columnOrdinal);
            result->push_back({binding, std::move(value), {}, positions != nullptr});
            continue;
        }
        const ReturningSourceRow* row=positions?&captured.rows.at(positions->at(source)):nullptr;
        const auto program=captured.metadata && captured.metadata->generatedSource &&
            binding.columnOrdinal<captured.metadata->generatedSource->columns.size()
            ?captured.metadata->generatedSource->columns[binding.columnOrdinal]:nullptr;
        if(program) {
            if(published.insert({binding.sourceOrdinal,binding.columnOrdinal}).second)
                result->push_back({binding,ExprValue{},bindGeneratedColumn(program,binding.sourceOrdinal),positions!=nullptr});
            // The same actual selected source image owns stored dependencies.
            // They are data inputs, not extra SQL projections or evaluations.
            for(const auto ordinal:captured.inputColumns) {
                if(captured.schema.cols[ordinal].generatedKind=='v' ||
                   !published.insert({binding.sourceOrdinal,ordinal}).second)continue;
                const auto& column=captured.schema.cols[ordinal];
                QueryColumnBinding dependency{0,binding.sourceOrdinal,ordinal,
                    ExprHelper::canonicalResultTypeName(column.dataType+(column.isArray?"[]":"")),false};
                if(captured.metadata) {
                    const auto type=captured.metadata->columns.find(column.dataName);
                    if(type!=captured.metadata->columns.end())dependency.typeMetadata=type->second;
                }
                if(dependency.typeMetadata)dependency.typeOid=dependency.typeMetadata->actualOid;
                ExprValue value(dependency.declaredType,"",true);
                if(row) {
                    const auto actual=row->find(ordinal);
                    if(actual==row->end())throw DbError("XX000","MERGE generated source lost an actual stored dependency");
                    value=actual->second;
                }
                result->push_back({std::move(dependency),std::move(value),{},positions!=nullptr});
            }
        } else if(published.insert({binding.sourceOrdinal,binding.columnOrdinal}).second) {
            ExprValue value(binding.declaredType,"",true);
            if(row) {
                const auto actual=row->find(binding.columnOrdinal);
                if(actual==row->end())throw DbError("XX000","MERGE source lost an actual captured attribute");
                value=actual->second;
            }
            result->push_back({binding,std::move(value),{},positions!=nullptr});
        }
    }
    return result;
}

struct MergeIntegerColumn {
    std::string name;
    unsigned bits;
    std::optional<size_t> source;
    size_t ordinal = 0; // bound VALUES column, if present
};

static unsigned mergeIntegerBits(const std::string& type) {
    const auto canonical = ExprHelper::canonicalResultTypeName(type);
    if (canonical == "smallint") return 16;
    if (canonical == "integer") return 32;
    if (canonical == "bigint") return 64;
    return 0;
}

static std::optional<MergeIntegerColumn> mergeIntegerColumn(
    const Expr* expression, const TableSchema& target, const std::string& targetQualifier,
    const std::vector<StructuredSourceRelation>& sources) {
    const auto* ref = dynamic_cast<const ColumnRefExpr*>(expression);
    if (!ref || !ref->schema.empty() || ref->preparedSubquery || ref->generatedRead) return {};
    if (ref->binding) {
        const auto& binding = *ref->binding;
        if (binding.scopeDepth || binding.mergedUsing || binding.sourceOrdinal < 4 ||
            binding.sourceOrdinal - 4 >= sources.size()) return {};
        const size_t source = binding.sourceOrdinal - 4;
        const auto& descriptor = sources[source].queryDescriptor;
        if (!descriptor || binding.columnOrdinal >= descriptor->size()) return {};
        const auto& output = descriptor->at(binding.columnOrdinal);
        const unsigned bits = mergeIntegerBits(output.type);
        const auto oid = bits == 16 ? 21U : bits == 32 ? 23U : 20U;
        if (!bits || output.name != ref->column || output.typeOid != oid || binding.typeOid != oid)
            return {};
        return MergeIntegerColumn{output.name, bits, source, binding.columnOrdinal};
    }

    // Prove which cell the existing named evaluator would read. Its keys
    // are case-folded, so quoted aliases or columns can collide at runtime.
    const std::string key = lower(ref->table.empty() ? ref->column : ref->table + "." + ref->column);
    const Column* found = nullptr;
    std::optional<size_t> owner;
    const auto find = [&](const TableSchema& table, const std::string& qualifier,
                          std::optional<size_t> source) {
        const auto alias = identifier(qualifier);
        const auto shortAlias = unqualifiedRelationName(qualifier);
        for (const auto& column : table.cols) {
            const auto matches = [&](const std::string& name) {
                return !name.empty() && lower(name + "." + column.dataName) == key;
            };
            if ((source || lower(column.dataName) != key) && !matches(alias) && !matches(shortAlias))
                continue;
            if (found) return false;
            found = &column;
            owner = source;
        }
        return true;
    };
    if (!find(target, targetQualifier, {})) return {};
    for (size_t i = 0; i < sources.size(); ++i) {
        if (!sources[i].queryDescriptor && !find(sources[i].schema, sources[i].qualifier, i))
            return {};
    }
    if (!found || found->dataName != ref->column || found->isArray || found->isUnsigned ||
        found->generatedKind == 'v' || !found->domainName.empty()) return {};
    const unsigned bits = mergeIntegerBits(found->dataType);
    if (!bits) return {};
    return MergeIntegerColumn{found->dataName, bits, owner};
}

static bool readMergeInteger(std::string_view text, unsigned bits, std::optional<int64_t>& key) {
    if (!text.empty() && text.front() == '+') {
        text.remove_prefix(1);
        if (!text.empty() && text.front() == '-') return false;
    }
    if (text.empty()) return false;
    int64_t value = 0;
    const auto end = text.data() + text.size();
    const auto parsed = std::from_chars(text.data(), end, value);
    if (parsed.ec != std::errc{} || parsed.ptr != end ||
        (bits == 16 && (value < INT16_MIN || value > INT16_MAX)) ||
        (bits == 32 && (value < INT32_MIN || value > INT32_MAX))) return false;
    key = value;
    return true;
}

static bool readMergeInteger(const std::map<std::string, std::string>& row,
                             const MergeIntegerColumn& column, std::optional<int64_t>& key) {
    const auto field = row.find(column.name);
    if (field == row.end()) return false;
    return isStructuredNull(field->second) || readMergeInteger(field->second, column.bits, key);
}

static bool readMergeInteger(const StructuredSourceTuple& row, const MergeIntegerColumn& column,
                             std::optional<int64_t>& key) {
    const auto& cell = row.at(*column.source);
    if (const auto* values = std::get_if<const std::vector<ExprValue>*>(&cell)) {
        const auto& value = (*values)->at(column.ordinal);
        return mergeIntegerBits(value.typeName) == column.bits && !value.compound && !value.objectOid &&
            (value.isNull || readMergeInteger(value.value, column.bits, key));
    }
    return readMergeInteger(*std::get<const std::map<std::string, std::string>*>(cell), column, key);
}

struct MergeIntegerJoin {
    MergeIntegerColumn target;
    MergeIntegerColumn source;
    bool trailingPredicate;
};

struct MergeIntegerCandidates {
    std::unordered_map<int64_t, std::vector<size_t>> targets;
    std::vector<size_t> nullTargets;
};

static std::optional<MergeIntegerJoin> mergeIntegerEquality(
    const BinaryOpExpr* equality, const TableSchema& target, const std::string& targetQualifier,
    const std::vector<StructuredSourceRelation>& sources) {
    if (!equality || equality->op != "=" || equality->comparison || equality->predicateCollation ||
        equality->preparedSubquery || equality->rowComparison)
        return {};
    auto left = mergeIntegerColumn(equality->left.get(), target, targetQualifier, sources);
    auto right = mergeIntegerColumn(equality->right.get(), target, targetQualifier, sources);
    if (!left || !right || left->source.has_value() == right->source.has_value()) return {};
    if (left->source) std::swap(left, right);
    return MergeIntegerJoin{std::move(*left), std::move(*right), false};
}

static std::optional<MergeIntegerJoin> mergeIntegerJoin(
    const Expr* condition, const TableSchema& target, const std::string& targetQualifier,
    const std::vector<StructuredSourceRelation>& sources) {
    auto* equality = dynamic_cast<const BinaryOpExpr*>(condition);
    while (equality && lower(equality->op) == "and")
        equality = dynamic_cast<const BinaryOpExpr*>(equality->left.get());
    auto join = mergeIntegerEquality(equality, target, targetQualifier, sources);
    if (join) join->trailingPredicate = equality != condition;
    return join;
}

static std::optional<MergeIntegerCandidates> mergeIntegerCandidates(
    const MergeIntegerJoin& join,
    const std::vector<std::map<std::string, std::string>>& targetRows) {
    MergeIntegerCandidates candidates;
    candidates.targets.reserve(targetRows.size());
    for (size_t i = 0; i < targetRows.size(); ++i) {
        if ((i & 127U) == 0) checkForQueryInterrupt();
        std::optional<int64_t> key;
        if (!readMergeInteger(targetRows[i], join.target, key)) return {};
        if (key) candidates.targets[*key].push_back(i);
        else if (join.trailingPredicate) candidates.nullTargets.push_back(i);
    }
    return candidates;
}

using MergeIntegerTupleKey = std::vector<int64_t>;

enum class MergeTupleRead { Key, Null, Unsupported };

template<typename Row>
static MergeTupleRead readMergeIntegerTuple(const Row& row,
        const std::vector<MergeIntegerJoin>& columns, MergeIntegerColumn MergeIntegerJoin::* side,
        MergeIntegerTupleKey& key) {
    key.clear();
    bool hasNull = false;
    for (const auto& join : columns) {
        std::optional<int64_t> part;
        if (!readMergeInteger(row, join.*side, part)) return MergeTupleRead::Unsupported;
        hasNull |= !part;
        key.push_back(part.value_or(0));
    }
    return hasNull ? MergeTupleRead::Null : MergeTupleRead::Key;
}

struct MergeIntegerTupleCandidates {
    std::vector<MergeIntegerJoin> columns;
    std::map<MergeIntegerTupleKey, std::vector<size_t>> targets;
};

static std::optional<MergeIntegerTupleCandidates> mergeIntegerTupleCandidates(const Session& session,
        const Expr* condition, const TableSchema& schema, const std::string& qualifier,
        const std::vector<StructuredSourceRelation>& sources,
        const std::vector<std::map<std::string, std::string>>& rows) {
    MergeIntegerTupleCandidates candidates;
    const auto collectKeys = [&](const auto& collect, const Expr* expression) -> bool {
        const auto* binary = dynamic_cast<const BinaryOpExpr*>(expression);
        if (binary && lower(binary->op) == "and")
            return collect(collect, binary->left.get()) && collect(collect, binary->right.get());
        auto join = mergeIntegerEquality(binary, schema, qualifier, sources);
        if (!join) return false;
        candidates.columns.push_back(std::move(*join));
        return true;
    };
    // Every term must be a plain integer equality. Any other term may still
    // need to run on a pair with an UNKNOWN equality, including a NULL key.
    if (!collectKeys(collectKeys, condition) || candidates.columns.size() < 2) return {};
    const size_t kb = session.workMem.effective(g_config.workMemKb);
    const size_t budget = std::min(kb, std::numeric_limits<size_t>::max() / 1024) * 1024;
    // Allow for the tree node, separately allocated tuple and row list.
    const size_t rowBytes = 192 + candidates.columns.size() * sizeof(int64_t);
    if (rows.size() > budget / rowBytes) return {};
    MergeIntegerTupleKey key;
    key.reserve(candidates.columns.size());
    for (size_t i = 0; i < rows.size(); ++i) {
        if ((i & 127U) == 0) checkForQueryInterrupt();
        const auto status = readMergeIntegerTuple(rows[i], candidates.columns, &MergeIntegerJoin::target, key);
        if (status == MergeTupleRead::Unsupported) return {};
        if (status == MergeTupleRead::Key) candidates.targets[key].push_back(i);
    }
    return candidates;
}

struct MergeTargetKeys {
    size_t column;
    size_t budget;
    std::vector<int64_t> keys;
};

static std::optional<MergeTargetKeys> prepareMergeTargetKeys(const Session& session,
        const TableSchema& table, const MergeIntegerJoin& join,
        const std::vector<StructuredSourceTuple>& sourceRows) {
    if (table.formatVersion != DATA_FILE_FORMAT_VERSION ||
        table.partitionType != TableSchema::PartitionType::None) return {};
    const auto column = std::find_if(table.cols.begin(), table.cols.end(), [&](const Column& candidate) {
        return candidate.dataName == join.target.name;
    });
    if (column == table.cols.end()) return {};
    const size_t keyColumn = column - table.cols.begin();
    const size_t workMemKb = session.workMem.effective(g_config.workMemKb);
    const size_t budget = std::min(workMemKb, std::numeric_limits<size_t>::max() / 1024) * 1024;
    std::vector<int64_t> keys;
    if (sourceRows.size() > budget / (sizeof(int64_t) + sizeof(std::pair<int64_t, int64_t>))) return {};
    keys.reserve(sourceRows.size());
    for (size_t i = 0; i < sourceRows.size(); ++i) {
        if ((i & 127U) == 0) checkForQueryInterrupt();
        std::optional<int64_t> key;
        if (!readMergeInteger(sourceRows[i], join.source, key)) return {};
        // NULL AND a residual predicate can still evaluate that predicate on
        // every target. Keep the original scan when that evaluation is due.
        if (!key && join.trailingPredicate) return {};
        if (key) keys.push_back(*key);
    }
    std::sort(keys.begin(), keys.end());
    keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
    return MergeTargetKeys{keyColumn, budget, std::move(keys)};
}

static std::map<std::string, std::string> mergeTargetValues(const HeapScanRow& row,
        const TableSchema& table, const std::string& database) {
    detail::ScopedStoredRowNullBitmap bitmap(table, row.nulls);
    std::map<std::string, std::string> values;
    for (size_t i = 0; i < table.len(); ++i) {
        const auto& column = table.cols[i];
        if (column.generatedKind == 'v') continue;
        bool isNull = false;
        auto value = g_engine.extractColumnValue(row.data, table, i, database, true, &isNull);
        values.emplace(column.dataName, isNull ? structuredNullValue() : std::move(value));
    }
    return values;
}

static bool tryReadMergeIndexedTargets(Session& session, const std::string& tableName,
        const TableSchema& table, const MergeIntegerJoin& join, const MergeTargetKeys& probe,
        size_t keyColumn,
        std::vector<std::map<std::string, std::string>>& targetRows,
        StorageEngine::SqlMutationCallbacks& mutationCandidates, std::vector<int64_t>* rowIds) {
    const auto& keys = probe.keys;
    const size_t budget = probe.budget;
    const auto& column = table.cols[keyColumn];
    const bool primary = primary_key_index::singleKeyColumn(table) == keyColumn && !column.isNull;
    // A NULL key can still evaluate an ON condition following the equality.
    // A secondary index probe would omit such a target row.
    if (keys.empty() || (!primary && (!rowIds || (column.isNull && join.trailingPredicate)))) return false;
    std::vector<HeapScanRow> selectedRows;
    if (primary) {
        StorageEngine::IntegerPrimaryKeyMutationRange range{table.physicalRelationId, keyColumn, {}};
        for (const int64_t key : keys) {
            if (range.intervals.empty() || (range.intervals.back().second != INT64_MAX &&
                key > range.intervals.back().second + 1)) {
                range.intervals.emplace_back(key, key);
            } else range.intervals.back().second = key;
        }
        auto selected = g_engine.tryReadOrderedIntegerPrimaryKey(session.currentDB, tableName,
            table, keyColumn, false, keys.size(), budget, {}, {}, {}, true, range.intervals);
        if (!selected) return false;
        selectedRows = std::move(selected->rows);
        mutationCandidates.integerPrimaryKeyRange = std::move(range);
    } else {
        auto selected = g_engine.tryReadIntegerSecondaryKeys(session.currentDB, tableName, table,
                                                            keyColumn, keys, budget);
        if (!selected) return false;
        selectedRows = std::move(*selected);
    }
    targetRows.reserve(selectedRows.size());
    for (const auto& row : selectedRows) {
        if (rowIds) rowIds->push_back(row.rid);
        targetRows.push_back(mergeTargetValues(row, table, session.currentDB));
    }
    return true;
}

QueryRelationMetadata mergeAssignmentRange(const TableSchema& table, const std::string& alias,
                                           const DatumMetadataContext& metadata) {
    QueryRelationMetadata range;
    range.name = alias;
    range.generatedRelation = metadata.generatedSource;
    range.columns.reserve(table.len());
    for (const auto& column : table.cols) {
        std::string type = column.domainName.empty()
            ? column.dataType + (column.isArray ? "[]" : "") : column.domainName;
        type = ExprHelper::canonicalResultTypeName(type);
        const auto datum = metadata.columns.find(column.dataName);
        const auto declaration = datum == metadata.columns.end() ? nullptr : datum->second;
        range.columns.push_back({column.dataName, std::move(type), !column.generatedExpr.empty(),
            column.identityKind, declaration ? declaration->actualOid : 0, column.typeMod, declaration});
    }
    return range;
}

std::vector<ExprValue> readMergeAssignmentQuery(
        const std::function<std::unique_ptr<PreparedQueryCursor>(const RowContext&)>& open,
        const RowContext& outer, std::unique_ptr<PreparedQueryCursor>& cursor) {
    if (cursor && cursor->supportsRestart()) {
        cursor->restart(outer);
    } else {
        cursor = open(outer);
    }
    std::vector<ExprValue> row;
    try {
        if (cursor->next(row)) {
            std::vector<ExprValue> second;
            if (cursor->next(second))
                throw DbError("21000", "more than one row returned by a subquery used as an expression");
        } else {
            for (const auto& column : cursor->descriptor())
                row.emplace_back(column.type, std::string{}, true);
        }
        cursor->close();
    } catch (...) {
        // Release the reader before storage rolls back the failed UPDATE.
        const auto failure = std::current_exception();
        try { cursor->close(); } catch (...) {}
        std::rethrow_exception(failure);
    }
    return row;
}

ExprValue convertMergeAssignmentValue(ExprValue value, const Column& target,
                                      ExprEvaluator& evaluator) {
    if (value.isNull || !target.domainName.empty() || !target.enumValues.empty()) return value;
    const auto type = ExprHelper::canonicalResultTypeName(target.dataType + (target.isArray ? "[]" : ""));
    if (type == ExprHelper::canonicalResultTypeName(value.typeName)) return value;
    CastExpr cast;
    cast.typeName = type;
    auto input = std::make_unique<ParameterExpr>();
    input->slot = 0;
    input->declaredType = value.typeName;
    cast.operand = std::move(input);
    RowContext row;
    row.setParameters({std::move(value)});
    return evaluator.eval(&cast, row);
}

static bool compatibleInheritedWriteField(const Column& parent, const Column& child) {
    return parent.dataType == child.dataType && parent.isArray == child.isArray &&
        parent.isUnsigned == child.isUnsigned && parent.dsize == child.dsize &&
        parent.isVariableLength == child.isVariableLength && parent.storageCodec == child.storageCodec &&
        parent.typeMod == child.typeMod && parent.domainName == child.domainName &&
        parent.enumValues == child.enumValues && parent.collation == child.collation &&
        parent.generatedKind == child.generatedKind;
}

class InheritedMutationLocks {
    const std::string& database_;
    std::vector<std::string> held_;

public:
    explicit InheritedMutationLocks(const std::string& database) : database_(database) {}
    InheritedMutationLocks(const InheritedMutationLocks&) = delete;
    InheritedMutationLocks& operator=(const InheritedMutationLocks&) = delete;

    void acquire(const std::string& parent, const std::vector<std::string>& children) {
        auto ordered = children;
        ordered.push_back(parent);
        std::sort(ordered.begin(), ordered.end());
        held_.reserve(ordered.size());
        auto& locks = g_engine.getLockManager();
        for (auto& name : ordered) {
            if (!g_engine.lockDataRelation(database_, name, LockManager::LockMode::IntentExclusive))
                throw DbError(locks.lastTableLockWasDeadlock() ? "40P01" : "55P03",
                              "could not lock inherited mutation target " + name);
            held_.push_back(std::move(name));
        }
    }

    ~InheritedMutationLocks() {
        if (held_.empty()) return;
        auto& locks = g_engine.getLockManager();
        locks.setResourceNamespace(database_);
        for (auto entry = held_.rbegin(); entry != held_.rend(); ++entry) locks.unlock(*entry);
    }
};

class MergeTriggers {
    struct Event {
        std::vector<StorageEngine::Trigger> before, after;
        std::shared_ptr<TriggerTransitionRelation> oldRows, newRows;
    };
    using RowKey = std::tuple<std::string, std::string, int64_t>;
    const TableSchema& target_;
    DatumMetadataContextPtr metadata_;
    std::map<std::string, Event> events_;
    std::map<RowKey, std::pair<size_t, size_t>> ranks_;
    std::map<std::pair<std::string, std::string>, StorageEngine::Trigger> rowTriggers_;

    std::map<std::string, TriggerTransitionRelationPtr> bindings(const StorageEngine::Trigger& trigger) const {
        std::map<std::string, TriggerTransitionRelationPtr> result;
        if (trigger.transitions.empty()) return result;
        const auto& event = events_.at(trigger.event);
        for (const auto& spec : trigger.transitions) {
            const bool old = spec.rfind("old ", 0) == 0;
            auto relation = old ? event.oldRows : event.newRows;
            CatalogManager::QualifiedName alias;
            if (!relation || (!old && spec.rfind("new ", 0) != 0) ||
                !CatalogManager::parseQualifiedName(spec.substr(4), alias, true) || !alias.schema.empty())
                throw DbError("XX001", "invalid stored MERGE transition declaration");
            result.emplace(std::move(alias.name), std::move(relation));
        }
        return result;
    }

    void append(TriggerTransitionRelation& relation, const SqlRow& row) const {
        RowContext context;
        addReturningRowToContext(context, row, target_, 0, metadata_.get());
        ExprEvaluator reader;
        auto& result = relation.rows.emplace_back();
        result.reserve(target_.len());
        for (size_t i = 0; i < target_.len(); ++i) {
            if (target_.cols[i].generatedKind == 'v') result.emplace_back(relation.columns[i].type, "", true);
            else result.push_back(reader.readBoundColumn(0, i, context));
        }
    }

    bool fireStatements(const char* operation, bool before) const {
        const auto event = events_.find(operation);
        if (event == events_.end()) return false;
        bool fired = false;
        for (const auto& trigger : before ? event->second.before : event->second.after)
            fired |= g_engine.executeStatementTrigger(trigger, bindings(trigger));
        return fired;
    }

public:
    StorageEngine::SqlInheritedTriggerQueue queue;

    MergeTriggers(const std::string& database, const TableSchema& target, const MergeStmt& stmt,
                  const std::vector<std::string>& descendants) : target_(target) {
        if (!g_engine.hasTriggerExecutor()) return;
        std::set<std::string> actions;
        for (const auto& clause : stmt.whenClauses) {
            const auto action = lower(clause.action);
            if (action != "do nothing") actions.insert(action);
        }
        if (actions.empty()) return;
        std::vector<StorageEngine::Trigger> definitions;
        if (!g_engine.tryGetAllTriggers(database, definitions))
            throw DbError("XX001", "could not read MERGE trigger definitions");
        std::sort(definitions.begin(), definitions.end(), [](const auto& left, const auto& right) {
            return left.name < right.name;
        });
        for (const auto& trigger : definitions) {
            if (!trigger.enabled || !actions.count(trigger.event)) continue;
            const bool parent = trigger.tableName == target.tablename;
            if (!parent && (trigger.event == "insert" ||
                std::find(descendants.begin(), descendants.end(), trigger.tableName) == descendants.end())) continue;
            if (!parent && !trigger.forEachRow) {
                events_.try_emplace(trigger.event);  // suppress physical statement firing on the child
                continue;
            }
            if (trigger.forEachRow && trigger.timing == "before") {
                events_.try_emplace(trigger.event);
                continue;
            }
            auto& event = events_[trigger.event];
            if (trigger.forEachRow) rowTriggers_.emplace(std::make_pair(trigger.tableName, trigger.name), trigger);
            else if (trigger.timing == "before") event.before.push_back(trigger);
            else event.after.push_back(trigger);
            for (const auto& spec : trigger.transitions) {
                auto& relation = spec.rfind("old ", 0) == 0 ? event.oldRows : event.newRows;
                if (!relation) relation = g_engine.makeTriggerTransitionRelation(database, target);
                if (!metadata_) metadata_ = g_engine.prepareDatumMetadataContext(database, target.tablename);
            }
        }
    }

    bool before() const {
        bool fired = false;
        for (const char* action : {"insert", "update", "delete"}) fired |= fireStatements(action, true);
        return fired;
    }

    bool owns(const std::string& operation) const { return events_.count(operation) != 0; }
    bool captures(const std::string& operation) const {
        const auto it = events_.find(operation);
        return it != events_.end() && (it->second.oldRows || it->second.newRows);
    }
    void capture(const std::string& operation, const SqlRow& oldRow, const SqlRow& newRow) const {
        const auto& event = events_.at(operation);
        if (event.oldRows) append(*event.oldRows, oldRow);
        if (event.newRows) append(*event.newRows, newRow);
    }

    void rank(const std::string& table, const std::string& operation, int64_t rid, size_t source, size_t target) {
        ranks_.insert_or_assign({table, operation, rid}, std::make_pair(source, target));
    }

    void finish(bool reachedEnd) {
        const auto key = [&](const auto& firing) -> const auto& {
            const auto& vars = firing.context.vars;
            return ranks_.at({vars.at("tg_relname"), lower(vars.at("tg_op")), firing.rowId});
        };
        // Physical writers batch actions by relation and kind. Deferred row
        // events follow the original candidate order, then statement events.
        std::stable_sort(queue.afterRows.begin(), queue.afterRows.end(),
            [&](const auto& left, const auto& right) { return key(left) < key(right); });
        for (auto& firing : queue.afterRows) {
            checkForQueryInterrupt();
            const auto& vars = firing.context.vars;
            const auto& trigger = rowTriggers_.at({vars.at("tg_relname"), vars.at("tg_name")});
            firing.context.namedTransitionRows = bindings(trigger);
            struct RestoreContext {
                StorageEngine::TriggerCtx prior;
                ~RestoreContext() { g_engine.setExecFunctionCtx(std::move(prior)); }
            } restore{std::move(g_engine.getExecFunctionCtxMut())};
            g_engine.setExecFunctionCtx(std::move(firing.context));
            if (g_engine.executeTriggerAction(firing.action)) throw DbError("58030", "MERGE row trigger failed");
        }
        if (reachedEnd)
            for (const char* action : {"delete", "update", "insert"}) fireStatements(action, false);
    }
};

bool executeMerge(const MergeStmt& stmt, Session& s, bool& fallback,
                  const MergeQueryInputs* querySources = nullptr, DmlResult* output = nullptr,
                  size_t returningLimit = 0) {
    fallback = false;
    if (!checkDatabase(s)) return true;
    if (routineTriggerTransition(g_engine, s.currentDB, stmt.targetTable))
        throw DbError("0A000", "cannot modify a trigger transition relation");

    // MERGE is deliberately owned by the typed executor. Unsupported shapes
    // must fail before the statement scope below is opened; returning them to
    // the legacy string slicer can execute only a prefix of the command.
    auto unsupported = [&](const std::string& detail) {
        if (output) throw DbError("0A000", "feature not supported: MERGE " + detail);
        std::cout << "ERROR: feature not supported: MERGE " << detail
                  << " (SQLSTATE 0A000)" << std::endl;
        return true;
    };
    auto mutationFailure = [&](const std::string& action, DBStatus status) {
        if (output) throw DbError(sqlstateForDBStatus(status), "MERGE " + action + " failed");
        std::cout << "ERROR: MERGE " << action << " failed (SQLSTATE "
                  << sqlstateForDBStatus(status) << ")" << std::endl;
        return true;
    };
    if (!stmt.source || !stmt.joinCondition) {
        return unsupported("requires a source relation and an ON predicate");
    }
    if (output && g_engine.isReadOnly() && !readOnlyTargetIsTemporary(s, stmt.targetTable))
        throw DbError("25006", "cannot execute MERGE in a read-only transaction");

    const std::string requestedTarget = identifier(stmt.targetTable);
    bool viewTarget = false;
    const std::string targetTable =
        resolveTable(s, stmt.targetTable, true, &viewTarget, nullptr, true);
    if (requestedTarget.empty()) return unsupported("target table is required");
    if (viewTarget) {
        return unsupported("views are not writable through MERGE");
    }
    if (!g_engine.tableExists(s.currentDB, targetTable)) {
        if (output) throw DbError("42P01", "relation does not exist: " + requestedTarget);
        std::cout << "Table " << requestedTarget << " not exist" << std::endl;
        return true;
    }
    if (!checkTablePrivilege(s, requestedTarget,
                             StorageEngine::TablePrivilege::Select)) {
        if (output) throw DbError("42501", "permission denied for table " + requestedTarget);
        return true;
    }

    const TableSchema targetSchema = g_engine.getTableSchema(s.currentDB, targetTable);
    const auto targetGeneration=freezeGeneratedInput(targetSchema,s.currentDB,targetTable);
    CapturedVirtualRows insertVirtualRows(targetSchema,!stmt.returning.empty());
    const std::string targetQualifier = stmt.targetAlias.empty()
        ? unqualifiedRelationName(requestedTarget)
        : identifier(stmt.targetAlias);
    if (targetQualifier.empty()) return unsupported("target alias is invalid");

    // Establish the command snapshot before reading either relation. Keeping
    // source classification, target matching, and all physical actions in the
    // same transaction prevents a concurrent insert/update from falling into
    // the gap between MERGE planning and mutation. Early capability failures
    // below still unwind this scope without writing anything.
    const bool ownsTransaction = !g_engine.inTransaction();
    DmlStatementScope statementScope(g_engine, s.currentDB);
    if (!statementScope.ready()) {
        if (output) throw DbError("58030", "MERGE could not establish an atomic statement boundary");
        std::cout << "ERROR: MERGE could not establish an atomic statement "
                     "boundary (SQLSTATE 58030)" << std::endl;
        return true;
    }
    if (ownsTransaction && !g_engine.beginSqlCommand())
        throw DbError("58030", "MERGE could not establish a command snapshot");

    const auto lockedHeap = [&](const TableSchema& table) {
        return table.physicalRelationId && !table.rowLevelSecurity &&
            table.formatVersion == DATA_FILE_FORMAT_VERSION &&
            table.partitionType == TableSchema::PartitionType::None &&
            table.tablename.rfind("__tmp_", 0) != 0;
    };
    const auto descendants = stmt.only ? std::vector<std::string>{} :
        inheritedTableDescendants(g_engine, s.currentDB, targetTable);
    InheritedMutationLocks inheritedLocks(s.currentDB);
    std::vector<TableSchema> childTargets;
    if (!descendants.empty()) {
        if (!lockedHeap(targetSchema) || targetSchema.forceRowLevelSecurity)
            return unsupported("inherited targets require ordinary persistent tables without row security");
        childTargets.reserve(descendants.size());
        for (const auto& name : descendants) childTargets.push_back(g_engine.getTableSchema(s.currentDB, name));
        inheritedLocks.acquire(targetTable, descendants);
        if (descendants != inheritedTableDescendants(g_engine, s.currentDB, targetTable))
            throw DbError("40001", "MERGE target inheritance changed while locking");
        const auto currentParent = g_engine.getTableSchema(s.currentDB, targetTable);
        if (currentParent.physicalRelationId != targetSchema.physicalRelationId ||
            currentParent.len() != targetSchema.len() || !lockedHeap(currentParent) || currentParent.forceRowLevelSecurity)
            throw DbError("40001", "MERGE target changed while locking");
        for (size_t i = 0; i < currentParent.len(); ++i) {
            const auto& field = targetSchema.cols[i];
            const auto& current = currentParent.cols[i];
            if (current.dataName != field.dataName || current.generatedExpr != field.generatedExpr ||
                !compatibleInheritedWriteField(field, current))
                throw DbError("40001", "MERGE target columns changed while locking");
        }
        for (size_t i = 0; i < descendants.size(); ++i) {
            auto schema = g_engine.getTableSchema(s.currentDB, descendants[i]);
            if (schema.tablename != descendants[i] || schema.physicalRelationId != childTargets[i].physicalRelationId)
                throw DbError("40001", "MERGE inherited target changed while locking");
            if (!lockedHeap(schema) || schema.forceRowLevelSecurity)
                return unsupported("inherited targets require ordinary persistent tables without row security");
            for (const auto& field : targetSchema.cols) {
                const auto child = std::find_if(schema.cols.begin(), schema.cols.end(),
                    [&](const auto& candidate) { return candidate.dataName == field.dataName; });
                if (child == schema.cols.end() || !compatibleInheritedWriteField(field, *child))
                    throw DbError("42804", "incompatible inherited MERGE column " + field.dataName);
            }
            childTargets[i] = std::move(schema);
        }
    }
    const auto relationSchema = [&](size_t relation) -> const TableSchema& {
        return relation == 0 ? targetSchema : childTargets[relation - 1];
    };

    std::optional<std::string> resolvedSource;
    std::string sourceSql;
    bool directView = false;
    std::vector<std::string> sourceDescendants;
    std::optional<TableSchema> inheritedSource;
    const bool hasBoundSource = querySources && querySources->source &&
        querySources->source(stmt.source.get()).has_value();
    if (!hasBoundSource && stmt.source->type == FromItem::Type::Subquery &&
        dynamic_cast<const SelectStmt*>(stmt.source->subquery.get())) {
        sourceSql = stmt.source->subquerySql;
    } else if (!hasBoundSource && stmt.source->type == FromItem::Type::Table &&
               !routineTriggerTransition(g_engine, s.currentDB, stmt.source->tableName)) {
        resolvedSource = resolveTable(s, stmt.source->tableName, true, &directView);
        if (!directView && !stmt.source->only && g_engine.tableExists(s.currentDB, *resolvedSource)) {
            sourceDescendants = inheritedTableDescendants(g_engine, s.currentDB, *resolvedSource);
            if (!sourceDescendants.empty()) {
                if (!checkTablePrivilege(s, identifier(stmt.source->tableName),
                                         StorageEngine::TablePrivilege::Select)) return true;
                inheritedSource = g_engine.getTableSchema(s.currentDB, *resolvedSource);
                if (!supportsInheritedTableSource(g_engine, s.currentDB, *inheritedSource, sourceDescendants))
                    return unsupported("inherited source requires compatible ordinary tables");
            }
        }
        if (directView || inheritedSource)
            sourceSql = std::string("SELECT * FROM ") + (stmt.source->only ? "ONLY " : "") + stmt.source->tableName;
    }
    std::set<ReturningSourceKey> returningReferences;
    const auto* returningQuery = querySources && querySources->returning && mergeReturningHasQuery(stmt)
        ? &*querySources->returning : nullptr;
    if (returningQuery) {
        checkPreparedDmlSources(*returningQuery->query, s);
        returningReferences.emplace("", "", "*");
    } else for (const auto& item : stmt.returning) {
        if (isStarProjection(item.expr.get())) returningReferences.emplace("", "", "*");
        else returningSourceReferences(item.expr.get(), stmt.source.get(), returningReferences,
                                       querySources || directView || inheritedSource.has_value());
    }
    std::unique_ptr<MergeReturningSourceStore> returningStore;
    if(!returningReferences.empty())returningStore=std::make_unique<MergeReturningSourceStore>(returningReferences);
    std::vector<StructuredSourceRelation> sources;
    std::vector<Expr*> sourceJoinPredicates;
    std::shared_ptr<PreparedQuery> sourceQuery;
    if (!sourceSql.empty()) {
        const auto namedRelation = [&](const std::string& spelling) {
            return routineTriggerTransition(g_engine, s.currentDB, spelling);
        };
        sourceQuery = std::make_shared<PreparedQuery>(
            g_engine.prepareBoundQuery(s.currentDB, sourceSql, {}, true, namedRelation));
        if (std::any_of(sourceQuery->sourceRanges.begin(), sourceQuery->sourceRanges.end(),
                [](const auto& range) { return bool(range.triggerTransition); })) {
            const auto* select = dynamic_cast<const SelectStmt*>(sourceQuery->ast.get());
            if (select && supportsDmlJoinSource(*select, *sourceQuery))
                return unsupported("source join cannot yet read a trigger transition relation");
        }
        for (const auto& [statement, output] : sourceQuery->statementOutputs) {
            const auto* select = dynamic_cast<const SelectStmt*>(statement);
            if (!select) return unsupported("source query cannot contain data-modifying WITH queries");
            if (std::any_of(select->ctes.begin(), select->ctes.end(),
                            [](const auto& cte) { return cte.recursive; }))
                return unsupported("source query cannot contain WITH RECURSIVE");
        }
        checkPreparedDmlSources(*sourceQuery, s);
        auto& source = sources.emplace_back();
        source.occurrence = stmt.source.get();
        source.qualifier = identifier(stmt.source->alias);
        if ((directView || inheritedSource) && stmt.source->alias.empty()) {
            CatalogManager::QualifiedName name;
            if (!CatalogManager::parseQualifiedName(stmt.source->tableName, name, true))
                throw DbError("42601", "invalid MERGE source relation name");
            source.qualifier = std::move(name.name);
        }
        if (!source.qualifier.empty() && source.qualifier == targetQualifier)
            throw DbError("42712", "table name specified more than once: " + source.qualifier);
        auto& descriptor = source.queryDescriptor.emplace(sourceQuery->output);
        if (stmt.source->columnAliases.size() > descriptor.size())
            throw DbError("42P10", "MERGE source has fewer columns than column aliases");
        for (size_t i = 0; i < stmt.source->columnAliases.size(); ++i)
            descriptor[i].name = identifier(stmt.source->columnAliases[i]);
        for (size_t i = 0; returningStore && i < descriptor.size(); ++i) {
            const auto& output = descriptor[i];
            const bool unqualified = returningReferences.count({"", "", output.name}) != 0;
            if (unqualified && findTableColumn(targetSchema, output.name))
                throw DbError("42702", "column reference is ambiguous: " + output.name);
            const bool named = unqualified || returningReferences.count({"", source.qualifier, output.name});
            if (named || returningStore->expands(source.qualifier)) {
                if (named && std::count_if(descriptor.begin(), descriptor.end(),
                    [&](const auto& other) { return output.name == other.name; }) > 1)
                    throw DbError("42702", "column reference is ambiguous: " + output.name);
                auto& capture = returningStore->sources[0];
                capture.occurrence = stmt.source.get();
                capture.columns.insert(i);
            }
        }
    } else {
        const auto status = collectStructuredRelations(stmt.source.get(), s, targetQualifier,
            sources, sourceJoinPredicates, returningStore.get(), resolvedSource ? &*resolvedSource : nullptr,
            true, true, querySources, &targetSchema);
        if (status == StructuredRelationResult::Error) {
            if (output) throw DbError("42501", "permission denied for MERGE source");
            return true;
        }
        if (status != StructuredRelationResult::Success || sources.empty())
            return unsupported("source must be a table, an INNER/CROSS table join, or a SELECT/VALUES query");
    }

    // A JOIN inside USING is a source expression, not a lateral reference to
    // the target. Validate its predicates using only source columns.
    const TableSchema noTargetSchema;
    for (Expr* predicate : sourceJoinPredicates) {
        ExprEvaluator evaluator;
        if (!validateStructuredExpression(predicate, noTargetSchema, "",
                                           sources, evaluator)) {
            return unsupported(
                "source JOIN predicate is outside the supported relation subset");
        }
    }
    const auto returningSourceBindings=mergeReturningBindings(sources,returningStore.get());
    std::vector<std::vector<size_t>> sourcePositions;
    std::vector<size_t> tuplePositions;
    std::vector<StructuredSourceTuple> sourceRows;
    bool evaluationFailed = false;
    const auto matchesSource = [&](const StructuredSourceTuple& tuple) {
        if (sourceJoinPredicates.empty()) return true;
        const RowContext context = structuredRelationContext(
            {}, noTargetSchema, "", sources, tuple, s.currentDB, false);
        ExprEvaluator evaluator;
        evaluator.setCurrentDB(s.currentDB);
        for (Expr* predicate : sourceJoinPredicates)
            if (!structuredPredicateMatches(predicate, context, evaluator, evaluationFailed)) return false;
        return true;
    };
    StructuredSourceTuple sourceTuple;
    std::function<void(size_t)> visitSource = [&](size_t index) {
        if (evaluationFailed) return;
        if (index < sources.size()) {
            const auto visitRows = [&](const auto& rows) {
                for (size_t position = 0; position < rows.size() && !evaluationFailed; ++position) {
                    if (returningSourceBindings) tuplePositions.push_back(position);
                    sourceTuple.emplace_back(&rows[position]);
                    visitSource(index + 1);
                    sourceTuple.pop_back();
                    if (returningSourceBindings) tuplePositions.pop_back();
                }
            };
            if (sources[index].queryDescriptor) visitRows(sources[index].typedRows());
            else visitRows(sources[index].rows);
            return;
        }
        if (!matchesSource(sourceTuple)) return;
        sourceRows.push_back(sourceTuple);
        if (returningSourceBindings) sourcePositions.push_back(tuplePositions);
    };
    ExprEvaluator expressionEvaluator;
    if (!validateStructuredExpression(stmt.joinCondition.get(), targetSchema,
                                       targetQualifier, sources,
                                       expressionEvaluator)) {
        return unsupported("ON expression is outside the supported relation subset");
    }

    enum class BranchKind { Matched, NotMatchedByTarget, NotMatchedBySource };
    auto branchKind = [](const MergeStmt::WhenClause& clause) {
        if (clause.matched) return BranchKind::Matched;
        return lower(clause.bySource) == "source"
            ? BranchKind::NotMatchedBySource
            : BranchKind::NotMatchedByTarget;
    };
    std::vector<const MergeStmt::WhenClause*> matchedClauses;
    std::vector<const MergeStmt::WhenClause*> byTargetClauses;
    std::vector<const MergeStmt::WhenClause*> bySourceClauses;
    struct InsertAction {
        std::vector<const Column*> columns;
        StorageEngine::IdentityOverride identityOverride = StorageEngine::IdentityOverride::None;
    };
    std::map<const MergeStmt::WhenClause*, InsertAction> insertActions;
    struct UpdateAssignment {
        const Column* column;
        const Expr* expression;
        bool useDefault;
        std::optional<size_t> subquery;
        size_t resultColumn = 0;
    };
    struct UpdateQuery {
        std::function<std::unique_ptr<PreparedQueryCursor>(const RowContext&)> open;
        // Bound occurrence in the child and its input position in MERGE.
        // Position zero is the target, followed by the physical source leaves.
        std::vector<std::pair<size_t,size_t>> inputs;
        mutable std::vector<ExprValue> cached;
        mutable std::unique_ptr<PreparedQueryCursor> cursor;
    };
    struct UpdateAction {
        std::vector<UpdateAssignment> assignments;
        std::vector<UpdateQuery> queries;
        bool hasDefault = false;
    };
    std::map<const MergeStmt::WhenClause*, UpdateAction> updateActions;
    std::map<std::string, const Expr*> defaultExpressions;
    const std::vector<StructuredSourceRelation> noSources;
    std::set<std::string> updateColumns;
    std::set<std::string> insertColumns;
    std::vector<DatumMetadataContextPtr> assignmentMetadata;
    std::vector<QueryRelationMetadata> assignmentRanges;
    std::map<size_t,size_t> assignmentSources;
    bool needsArrayDomainAssignments = false;
    bool needsDelete = false;
    for (const auto& clause : stmt.whenClauses) {
        const std::string action = lower(clause.action);
        const BranchKind kind = branchKind(clause);
        if (action != "update" && action != "insert" && action != "delete" &&
            action != "do nothing") {
            return unsupported("WHEN action is not implemented");
        }
        if ((kind == BranchKind::Matched && action == "insert") ||
            (kind == BranchKind::NotMatchedByTarget && action != "insert" &&
             action != "do nothing") ||
            (kind == BranchKind::NotMatchedBySource && action == "insert")) {
            return unsupported("WHEN action is invalid for its match kind");
        }
        auto& clauses = kind == BranchKind::Matched
            ? matchedClauses
            : (kind == BranchKind::NotMatchedBySource
                   ? bySourceClauses : byTargetClauses);
        clauses.push_back(&clause);

        const TableSchema& availableTarget = kind == BranchKind::NotMatchedByTarget
            ? noTargetSchema : targetSchema;
        const std::string availableTargetQualifier =
            kind == BranchKind::NotMatchedByTarget ? std::string{} : targetQualifier;
        const auto& availableSources =
            kind == BranchKind::NotMatchedBySource
                ? noSources : sources;
        if (clause.condition) {
            ExprEvaluator evaluator;
            if (!validateStructuredExpression(
                    clause.condition.get(), availableTarget,
                    availableTargetQualifier, availableSources, evaluator)) {
                return unsupported(
                    "WHEN condition references an unavailable relation or expression");
            }
        }

        if (action == "update") {
            if (clause.updateSet.empty() && clause.updateSubqueries.empty()) {
                return unsupported("UPDATE action has an empty SET list");
            }
            std::set<std::string> clauseColumns;
            auto& update = updateActions[&clause];
            update.assignments.reserve(clause.updateSet.size());
            const auto resolveColumn = [&](const std::string& rawColumn) -> const Column* {
                const std::string name = identifier(rawColumn);
                if (!clauseColumns.insert(name).second)
                    throw DbError("42601", "multiple assignments to column \"" + name + "\"");
                const auto column = std::find_if(targetSchema.cols.begin(), targetSchema.cols.end(),
                    [&](const Column& field) { return field.dataName == name; });
                if (column == targetSchema.cols.end())
                    throw DbError("42703", "column \"" + name + "\" of relation \"" + requestedTarget + "\" does not exist");
                updateColumns.insert(name);
                return &*column;
            };
            const auto requireAssignable = [](const Column& column) {
                if (!column.generatedExpr.empty() || column.identityKind == 'a')
                    throw DbError("428C9", "column \"" + column.dataName + "\" can only be updated to DEFAULT");
            };
            for (const auto& [rawColumn, expression] : clause.updateSet) {
                const auto* column = resolveColumn(rawColumn);
                if (isDefaultValue(expression)) {
                    // Generated values are recomputed by the storage engine
                    // from the resulting row, even for a generated-only SET.
                    if (column->generatedExpr.empty()) {
                        update.assignments.push_back({column, expression.get(), true, {}});
                        defaultExpressions.try_emplace(column->dataName, nullptr);
                        update.hasDefault = true;
                    }
                    continue;
                }
                ExprEvaluator evaluator;
                if (!validateStructuredExpression(
                        expression.get(), targetSchema, targetQualifier,
                        availableSources, evaluator)) {
                    return unsupported(
                        "UPDATE expression references an unavailable relation or expression");
                }
                requireAssignable(*column);
                update.assignments.push_back({column, expression.get(), false, {}});
            }
            if (!clause.updateSubqueries.empty() && assignmentRanges.empty()) {
                if (querySources && querySources->assignment) {
                    assignmentSources.emplace(querySources->sourceOrdinal(nullptr),0);
                    for (size_t i = 0; i < sources.size(); ++i)
                        assignmentSources.emplace(querySources->sourceOrdinal(sources[i].occurrence),i+1);
                }
                assignmentMetadata.push_back(g_engine.prepareDatumMetadataContext(s.currentDB, targetTable));
                assignmentRanges.push_back(mergeAssignmentRange(targetSchema, targetQualifier,
                                                                 *assignmentMetadata.front()));
                for (const auto& source : sources) {
                    if (source.queryDescriptor) {
                        assignmentMetadata.push_back(nullptr);
                        assignmentRanges.push_back({"", source.qualifier, *source.queryDescriptor});
                    } else {
                        assignmentMetadata.push_back(g_engine.prepareDatumMetadataContext(s.currentDB, source.resolvedName));
                        assignmentRanges.push_back(mergeAssignmentRange(source.schema, source.qualifier,
                                                                         *assignmentMetadata.back()));
                    }
                }
            }
            for (const auto& group : clause.updateSubqueries) {
                QueryRowDescriptor targets;
                targets.reserve(group.columns.size());
                for (const auto& name : group.columns) {
                    const auto* column = resolveColumn(name);
                    requireAssignable(*column);
                    update.assignments.push_back({column, nullptr, false, update.queries.size(), targets.size()});
                    targets.push_back(assignmentRanges.front().columns.at(column - targetSchema.cols.data()));
                    needsArrayDomainAssignments |= column->isArray && !column->domainName.empty();
                }
                auto& assignment = update.queries.emplace_back();
                auto scoped = querySources && querySources->assignment ? querySources->assignment(group) : std::nullopt;
                if (scoped) {
                    assignment.open = std::move(scoped->open);
                    for (const auto source : scoped->outerSources) {
                        const auto found = assignmentSources.find(source);
                        if (found == assignmentSources.end())
                            throw DbError("0A000", "MERGE assignment requires a source occurrence that cannot be read");
                        assignment.inputs.emplace_back(source,found->second);
                    }
                } else {
                    const auto outer = kind == BranchKind::NotMatchedBySource
                        ? std::vector<QueryRelationMetadata>{assignmentRanges.front()} : assignmentRanges;
                    auto prepared = g_engine.prepareBoundAssignmentQuery(s.currentDB, group.sql, outer, targets);
                    auto query = std::make_shared<PreparedQuery>(std::move(prepared.query));
                    checkPreparedDmlSources(*query, s);
                    assignment.open = [query = std::move(query), &s](const RowContext& row) {
                        const auto& envelope = static_cast<const WithStmt&>(*query->ast);
                        auto plan = QueryPlanner::buildPreparedQueryPlan(&g_engine, s.currentDB, query, envelope.statement.get(), row);
                        return QueryPlanner::makePreparedCursor(std::move(plan), query->output);
                    };
                    for (const auto source : prepared.outerReferences) assignment.inputs.emplace_back(source,source);
                }
            }
            // PostgreSQL evaluates assignments in physical column order,
            // including expressions from a ROW constructor.
            std::sort(update.assignments.begin(), update.assignments.end(),
                [](const auto& a, const auto& b) { return a.column < b.column; });
        } else if (action == "insert") {
            auto& insert = insertActions[&clause];
            if (clause.insertDefaultValues) continue;
            if (clause.insertOverride == "system")
                insert.identityOverride = StorageEngine::IdentityOverride::System;
            else if (clause.insertOverride == "user")
                insert.identityOverride = StorageEngine::IdentityOverride::User;
            insert.columns.reserve(clause.insertValues.size());
            if (clause.insertColumns.empty()) {
                if (clause.insertValues.size() > targetSchema.len())
                    throw DbError("42601", "MERGE INSERT has more expressions than target columns");
                for (size_t i = 0; i < clause.insertValues.size(); ++i)
                    insert.columns.push_back(&targetSchema.cols[i]);
            } else {
                std::set<std::string> clauseColumns;
                for (const auto& rawName : clause.insertColumns) {
                    const auto name = identifier(rawName);
                    if (!clauseColumns.insert(name).second)
                        throw DbError("42701", "column \"" + name + "\" specified more than once");
                    const auto found = std::find_if(targetSchema.cols.begin(), targetSchema.cols.end(),
                        [&](const Column& candidate) { return candidate.dataName == name; });
                    if (found == targetSchema.cols.end())
                        throw DbError("42703", "column \"" + name + "\" of relation \"" + requestedTarget + "\" does not exist");
                    insert.columns.push_back(&*found);
                }
            }
            for (size_t i = 0; i < insert.columns.size(); ++i) {
                const auto* column = insert.columns[i];
                insertColumns.insert(column->dataName);
                const auto& expression = clause.insertValues[i];
                if (isDefaultValue(expression)) continue;
                ExprEvaluator evaluator;
                if (!validateStructuredExpression(
                        expression.get(), noTargetSchema, "", sources,
                        evaluator)) {
                    return unsupported(
                        "INSERT expression references an unavailable relation or expression");
                }
                const auto* literal = dynamic_cast<const LiteralExpr*>(expression.get());
                if (column->identityKind && assignment_input_detail::unknownLiteral(literal) &&
                    !literal->value.empty() && literal->value.front() == '\'' &&
                    ExprHelper::inferParsedInputType(literal) == "unknown") {
                    // Convert the actual input literal during analysis even
                    // if the action later replaces the supplied identity.
                    CastExpr input;
                    input.typeName = column->dataType;
                    input.operand = std::make_unique<LiteralExpr>(*literal);
                    (void)evaluator.eval(&input, RowContext{});
                }
                if (!column->generatedExpr.empty() || (column->identityKind == 'a' &&
                    insert.identityOverride == StorageEngine::IdentityOverride::None))
                    throw DbError("428C9", "cannot insert a non-DEFAULT value into column \"" + column->dataName + "\"");
            }
        } else if (action == "delete") {
            needsDelete = true;
        }
    }
    if (stmt.whenClauses.empty()) {
        return unsupported("requires at least one WHEN branch");
    }

    if (!updateColumns.empty()) {
        const std::vector<std::string> columns(updateColumns.begin(),
                                                updateColumns.end());
        if (!sessionIsAdmin(s) && !isTempTable(s, requestedTarget) &&
            !g_engine.hasColumnPermission(
                s.currentDB, requestedTarget, effectiveSessionRole(s),
                StorageEngine::TablePrivilege::Update, columns)) {
            throw DbError("42501", "permission denied for UPDATE on table " + requestedTarget);
        }
    }
    if (!insertActions.empty()) {
        const std::vector<std::string> columns(insertColumns.begin(),
                                                insertColumns.end());
        if (!checkInsertTablePermission(s, requestedTarget) ||
            (!columns.empty() && !checkInsertColumns(s, requestedTarget, columns))) {
            throw DbError("42501", "permission denied for INSERT on table " + requestedTarget);
        }
    }
    if (needsDelete &&
        !checkTablePrivilege(s, requestedTarget,
                             StorageEngine::TablePrivilege::Delete)) {
        if (output) throw DbError("42501", "permission denied for DELETE on table " + requestedTarget);
        return true;
    }

    ReturningBinding mergeReturningBinding = returningBinding(
        stmt.returningOptions, requestedTarget, stmt.targetAlias, true);
    std::vector<ReturningProjection> returningProjections;
    std::unique_ptr<PreparedQueryExecution> returningExecution;
    std::optional<PreparedReturningExecution> preparedReturning;
    if (!stmt.returning.empty()) {
        const auto checkAlias = [&](std::string& name, bool explicitAlias) {
            if (!name.empty() && std::any_of(sources.begin(), sources.end(), [&](const auto& source) {
                    return source.qualifier == name;
                })) {
                if (explicitAlias) throw DbError("42712", "table name \"" + name + "\" specified more than once");
                name.clear();
            }
        };
        checkAlias(mergeReturningBinding.oldName, stmt.returningOptions.oldAliased);
        checkAlias(mergeReturningBinding.newName, stmt.returningOptions.newAliased);
        if (returningQuery) {
            returningExecution = std::make_unique<PreparedQueryExecution>(returningQuery->query, &g_engine, s.currentDB);
            returningExecution->setQueryExecutor(returningQuery->reader);
            returningExecution->setChildCursorFactory(returningQuery->cursors);
            std::vector<size_t> sourceOrdinals;
            if (querySources->sourceOrdinal) {
                for (const auto& source : sources)
                    sourceOrdinals.push_back(querySources->sourceOrdinal(source.occurrence));
            } else {
                // The two native parses use the same original FROM tree.
                // Both the binder and the MERGE executor visit leaves in
                // order, omitting the synthetic JOIN namespaces.
                for (const auto& range : returningQuery->query->sourceRanges)
                    if (range.owner == returningQuery->statement && range.source && !range.mergedUsing &&
                        range.source->type != FromItem::Type::Join)
                        sourceOrdinals.push_back(range.ordinal);
            }
            if (sourceOrdinals.size() != sources.size())
                throw DbError("XX000", "MERGE RETURNING lost a source occurrence");
            preparedReturning.emplace(*returningExecution, returningQuery->statement,
                returningQuery->statement->returning, mergeReturningBinding, targetSchema, s.currentDB,
                std::move(sourceOrdinals));
            returningExecution->prepareChildCursors();
        } else if (!buildReturningProjections(stmt.returning, targetSchema,
                                       mergeReturningBinding,
                                       returningProjections, s.currentDB,returningSourceBindings.get())) {
            return unsupported(
                "RETURNING supports target columns and bounded scalar expressions only");
        }
    }

    std::unique_ptr<PreparedQueryExecution> defaultExecution;
    RowContext defaultContext;
    if (!defaultExpressions.empty()) {
        // Bind only the default assignments against the original target
        // spelling. Ordinary UPDATE owns column/domain and identity defaults.
        std::string sql = "UPDATE " + stmt.targetTable + " SET ";
        const size_t firstAssignment = sql.size();
        for (const auto& column : targetSchema.cols) {
            if (!defaultExpressions.count(column.dataName)) continue;
            if (sql.size() != firstAssignment) sql += ", ";
            sql += SQLParser::quoteIdentifier(column.dataName) + " = DEFAULT";
            needsArrayDomainAssignments |= column.isArray && !column.domainName.empty();
        }
        auto prepared = std::make_shared<PreparedQuery>(g_engine.prepareBoundQuery(s.currentDB, sql));
        auto& update = static_cast<UpdateStmt&>(*prepared->ast);
        defaultExecution = std::make_unique<PreparedQueryExecution>(prepared, &g_engine, s.currentDB);
        for (auto& [name, expression] : update.setClauses) {
            defaultExecution->planExpressionConstants(expression.get());
            defaultExecution->prepareExpression(expression.get());
            defaultExpressions.at(identifier(name)) = expression.get();
        }
        defaultContext = defaultExecution->context();
    }

    std::optional<MergeTriggers> triggers;
    StorageEngine::InsertBatchSchema batchSchema;
    if (lockedHeap(targetSchema)) {
        triggers.emplace(s.currentDB, targetSchema, stmt, descendants);
        if (triggers->owns("insert"))
            g_engine.beginInsertStatementTriggers(s.currentDB, targetSchema, batchSchema, &triggers->queue);
        triggers->before();
    }
    const bool useLockedTargets = lockedHeap(targetSchema) &&
        targetTable != tempTablePrefix(s, unqualifiedRelationName(requestedTarget));
    const bool limitedReturning = returningLimit && !stmt.returning.empty() && useLockedTargets;
    const bool streamTables = limitedReturning && std::all_of(sources.begin(), sources.end(), [&](const auto& source) {
        return !source.queryDescriptor && lockedHeap(source.schema);
    });
    const bool streamSource = streamTables || (limitedReturning && sources.size() == 1 &&
        (sourceQuery || sources.front().readQuery));
    const auto sourceCapture = [&](size_t index) -> MergeReturningSourceRows* {
        if (!returningStore) return nullptr;
        const auto found = returningStore->sources.find(index);
        return found == returningStore->sources.end() ? nullptr : &found->second;
    };
    for (size_t i = 0; i < sources.size(); ++i) {
        auto& source = sources[i];
        if (source.readQuery && !streamSource) {
            std::vector<ExprValue> row;
            for (size_t index = 0; source.readQuery(index, row); ++index)
                source.queryRows.push_back(std::move(row));
            source.readQuery = {};
        }
        if (source.queryDescriptor || streamTables) continue;
        if (!collectStructuredTableRows(s.currentDB, source, sourceCapture(i)))
            return unsupported("source relation could not be read");
        recordTableScan(s.currentDB, source.resolvedName, source.rows.size(), false, false);
    }
    std::unique_ptr<PreparedQueryCursor> sourceCursor;
    if (sourceQuery) {
        OpPtr plan;
        if (inheritedSource) {
            auto* select = static_cast<SelectStmt*>(sourceQuery->ast.get());
            const auto range = std::find_if(sourceQuery->sourceRanges.begin(), sourceQuery->sourceRanges.end(),
                [&](const auto& entry) { return entry.owner == select && entry.source == select->fromClause.get(); });
            if (range == sourceQuery->sourceRanges.end())
                throw DbError("XX000", "MERGE inherited source lost its parent declaration");
            auto scan = makeInheritedTableSource(g_engine, s.currentDB, *inheritedSource, *range, sourceDescendants);
            plan = QueryPlanner::buildPreparedSelectPlan(&g_engine, s.currentDB, sourceQuery, select,
                                                        *inheritedSource, std::move(scan));
        } else {
            plan = buildPreparedDmlSourceQuery(sourceQuery, s);
        }
        sourceCursor = QueryPlanner::makePreparedCursor(std::move(plan), sourceQuery->output);
        if (!streamSource) {
            auto& rows = sources.front().queryRows;
            std::vector<ExprValue> row;
            while (sourceCursor->next(row)) rows.push_back(std::move(row));
            sourceCursor.reset();
        }
    }
    StructuredSourceTuple currentSource;
    std::vector<size_t> currentSourcePosition(sources.size(), 0);
    struct MergeTableScan {
        const std::string& database;
        const std::string& table;
        std::unique_ptr<HeapScanCursor> cursor;
        size_t rowsRead = 0;
        bool locked = false;
        bool exhausted = false;
        bool started = false;
        MergeTableScan(const std::string& database, const std::string& table)
            : database(database), table(table) {}
        void open(const TableSchema& schema, bool lockRelation = true) {
            if (lockRelation) {
                if (!g_engine.lockDataRelation(database, table))
                    throw DbError("55P03", "could not lock MERGE relation");
                locked = true;
            }
            const auto current = g_engine.getTableSchema(database, table);
            if (current.physicalRelationId != schema.physicalRelationId || current.len() != schema.len() ||
                current.formatVersion != schema.formatVersion)
                throw DbError("40001", "MERGE relation changed while locking");
            cursor = g_engine.beginHeapScan(database, table, schema);
        }
        bool next(HeapScanRow& row) {
            if (exhausted) return false;
            started = true;
            exhausted = !cursor->next(row);
            if (exhausted) return false;
            ++rowsRead;
            return true;
        }
        void close() {
            if (!cursor && !locked) return;
            cursor.reset();
            std::exception_ptr statsFailure;
            if (started) {
                try { recordTableScan(database, table, rowsRead, false, false); }
                catch (...) { statsFailure = std::current_exception(); }
            }
            if (locked) g_engine.getLockManager().unlock(table);
            locked = false;
            if (statsFailure) std::rethrow_exception(statsFailure);
        }
        ~MergeTableScan() { try { close(); } catch (...) {} }
    };
    std::vector<std::unique_ptr<MergeTableScan>> tableSources;
    std::vector<MergeReturningSourceRows*> tableCaptures;
    const auto readTableRow = [&](size_t depth, size_t position) {
        auto& source = sources[depth];
        // Reuse consumed inner rows when the outer row advances. The outer
        // scan never rewinds and can keep reusing its single slot.
        if (depth != 0 && position < source.rows.size()) return true;
        HeapScanRow row;
        if (!tableSources[depth]->next(row)) return false;
        auto* capture = tableCaptures[depth];
        if (position == source.rows.size()) {
            source.rows.emplace_back();
            if (capture) capture->rows.emplace_back();
        }
        detail::ScopedStoredRowNullBitmap bitmap(source.schema, row.nulls);
        decodeStructuredRow(s.currentDB, source.schema, row.data, source.rows[position],
            capture ? &capture->rows[position] : nullptr,
            capture ? capture->metadata.get() : nullptr,
            capture ? &capture->inputColumns : nullptr);
        return true;
    };
    const auto advanceTableSource = [&] {
        for (size_t depth = sources.size(); depth > 1;) {
            --depth;
            auto& position = currentSourcePosition[depth];
            if (readTableRow(depth, position + 1)) {
                ++position;
                return true;
            }
            position = 0;
        }
        return readTableRow(0, 0);
    };
    const auto readStreamedSource = [&](size_t index) {
        if (streamTables) {
            if (index == 0) {
                for (size_t depth = 0; depth < sources.size(); ++depth)
                    if (!readTableRow(depth, 0)) return false;
            } else if (!advanceTableSource()) {
                return false;
            }
            do {
                if (!sourceJoinPredicates.empty()) checkForQueryInterrupt();
                for (size_t depth = 0; depth < sources.size(); ++depth)
                    currentSource[depth] = &sources[depth].rows[currentSourcePosition[depth]];
                if (matchesSource(currentSource)) return true;
            } while (!evaluationFailed && advanceTableSource());
            return false;
        }
        auto& row = sources.front().queryRows.front();
        return sourceCursor ? sourceCursor->next(row) : sources.front().readQuery(index, row);
    };
    bool firstStreamedSource = false;
    if (streamSource) {
        if (streamTables) {
            currentSource.resize(sources.size());
            // Establish every heap cursor on the statement read view before
            // a MERGE action or its triggers can change any of these tables.
            for (size_t i = 0; i < sources.size(); ++i) {
                const auto& source = sources[i];
                auto scan = std::make_unique<MergeTableScan>(s.currentDB, source.resolvedName);
                scan->open(source.schema);
                tableSources.push_back(std::move(scan));
                tableCaptures.push_back(sourceCapture(i));
            }
        } else {
            currentSource.emplace_back(&sources.front().queryRows.emplace_back());
        }
        firstStreamedSource = readStreamedSource(0);
    } else {
        visitSource(0);
    }
    size_t seenSources = sourceRows.size();
    const auto sourceAt = [&](size_t index) -> const StructuredSourceTuple& {
        return streamSource ? currentSource : sourceRows.at(index);
    };
    const auto sourcePositionAt = [&](size_t index) -> const std::vector<size_t>& {
        return streamSource ? currentSourcePosition : sourcePositions.at(index);
    };
    if (evaluationFailed) return unsupported("source JOIN predicate evaluation failed");

    const auto integerJoin = sourceRows.empty() && !streamSource ? std::nullopt :
        mergeIntegerJoin(stmt.joinCondition.get(), targetSchema, targetQualifier, sources);
    std::vector<std::map<std::string, std::string>> targetRows;
    std::vector<int64_t> targetRids;
    std::vector<size_t> targetRelations;
    auto* rowIds = useLockedTargets ? &targetRids : nullptr;
    struct PendingUpdate {
        SqlRow values;
        const UpdateAction* deferredAction = nullptr;
        const StructuredSourceTuple* source = nullptr;
        size_t targetIndex = 0;
    };
    struct TargetAccess {
        StorageEngine::SqlMutationCallbacks callbacks;
        bool usedIndex = false;
        StorageEngine::MergeTargetLocks locks;
        std::set<int64_t> candidates, updateRids, deleteRids;
        std::map<int64_t, StorageEngine::MergeTargetChange> changes;
        std::map<int64_t, PendingUpdate> updates;
        std::map<int64_t, ReturningSourceCellsPtr> sources;
        size_t expectedUpdates = 0;
        size_t expectedDeletes = 0;
    };
    std::vector<TargetAccess> access(1 + childTargets.size());
    std::vector<HeapScanRow> targetPayloads;
    struct SnapshotKey {
        size_t column;
        StoredIntegerField field;
    };
    struct TargetScan {
        std::unique_ptr<MergeTableScan> heap;
        std::optional<SnapshotKey> key;
        StorageEngine::MergeIndexProbe probe;
        std::optional<MergeIntegerCandidates> candidates;
        std::vector<size_t> heapOrder;
        // Remember only the most recent absent key.
        std::optional<int64_t> lastAbsent;
        size_t misses = 0;
        size_t missLimit = 0;
        size_t groups = 0;
        size_t groupLimit = 0;
    };
    std::vector<TargetScan> targetScans;
    const bool trailingTargetPredicate = integerJoin && integerJoin->trailingPredicate;
    const bool haveSources = streamSource ? firstStreamedSource : !sourceRows.empty();
    const bool streamTargets = limitedReturning && (haveSources || !bySourceClauses.empty());
    if (streamTargets) {
        const size_t kb = s.workMem.effective(g_config.workMemKb);
        const size_t bytes = std::min(kb, std::numeric_limits<size_t>::max() / 1024) * 1024;
        targetScans.resize(access.size());
        // Open every heap on the command view before any target action.
        // The inheritance locks already protect the parent and descendants.
        for (size_t relation = 0; relation < access.size(); ++relation) {
            const auto& table = relationSchema(relation);
            auto& scan = targetScans[relation];
            scan.heap = std::make_unique<MergeTableScan>(s.currentDB, table.tablename);
            scan.heap->open(table, childTargets.empty());
            if (!integerJoin) continue;
            const auto column = std::find_if(table.cols.begin(), table.cols.end(), [&](const auto& field) {
                return field.dataName == integerJoin->target.name;
            });
            if (column == table.cols.end()) continue;
            const size_t ordinal = column - table.cols.begin();
            const auto type = ExprHelper::canonicalResultTypeName(column->dataType);
            const auto field = storedSignedIntegerField(table, ordinal, type);
            if (!field) continue;
            scan.key = SnapshotKey{ordinal, *field};
            scan.candidates.emplace();
            // A NULL target key can still evaluate the remaining ON predicate.
            if (column->isNull && trailingTargetPredicate) continue;
            if (primary_key_index::singleKeyColumn(table) == ordinal)
                scan.probe = g_engine.beginMergePrimaryKeyProbe(s.currentDB, table, ordinal);
            else
                scan.probe = g_engine.beginMergeSecondaryKeyProbe(s.currentDB, table, ordinal, bytes);
        }
    }
    // Bulk sources can use all keys to limit the initial target scan.
    const auto probe = !streamTargets && !streamSource && integerJoin && bySourceClauses.empty()
        ? prepareMergeTargetKeys(s, targetSchema, *integerJoin, sourceRows) : std::nullopt;
    for (size_t relation = 0; relation < access.size(); ++relation) {
        if (streamTargets || (limitedReturning && !haveSources && bySourceClauses.empty())) break;
        const auto& table = relationSchema(relation);
        // The partition root has no physical rows of its own. INSERT later
        // still passes through the original target's partition routing.
        if (stmt.only && table.partitionType != TableSchema::PartitionType::None) continue;
        auto& path = access[relation];
        std::optional<MergeHeapKeyFilter> heapFilter;
        if (probe) {
            const auto column = std::find_if(table.cols.begin(), table.cols.end(), [&](const auto& field) {
                return field.dataName == targetSchema.cols[probe->column].dataName;
            });
            if (column == table.cols.end()) throw DbError("XX000", "MERGE target lost its integer key");
            const size_t ordinal = column - table.cols.begin();
            path.usedIndex = tryReadMergeIndexedTargets(s, table.tablename, table, *integerJoin, *probe, ordinal,
                                                       targetRows, path.callbacks, rowIds);
            if (!path.usedIndex && useLockedTargets) {
                const auto type = ExprHelper::canonicalResultTypeName(column->dataType);
                if (const auto field = storedSignedIntegerField(table, ordinal, type))
                    heapFilter.emplace(MergeHeapKeyFilter{*field, ordinal, probe->keys, integerJoin->trailingPredicate});
            }
        }
        if (!path.usedIndex && !collectTableRows(s.currentDB, table.tablename, table, "SELECT",
                              targetRows, nullptr, nullptr, nullptr, rowIds, heapFilter ? &*heapFilter : nullptr))
            return unsupported("target relation could not be read");
        if (!childTargets.empty()) targetRelations.resize(targetRows.size(), relation);
    }
    const auto targetRelation = [&](size_t index) { return childTargets.empty() ? size_t{0} : targetRelations[index]; };

    const auto tupleCandidates = !streamTargets && integerJoin && integerJoin->trailingPredicate &&
            !targetRows.empty() && (streamSource || sourceRows.size() > 1)
        ? mergeIntegerTupleCandidates(s, stmt.joinCondition.get(), targetSchema, targetQualifier, sources, targetRows)
        : std::nullopt;
    const auto candidateIndex = !tupleCandidates && integerJoin && !targetRows.empty()
        ? mergeIntegerCandidates(*integerJoin, targetRows) : std::nullopt;
    const std::vector<size_t> noCandidates;
    MergeIntegerTupleKey tupleKey;
    if (tupleCandidates) tupleKey.reserve(tupleCandidates->columns.size());
    std::vector<size_t> candidatesWithNulls;
    std::vector<std::vector<size_t>> sourceMatches(limitedReturning ? 0 : sourceRows.size());
    std::vector<bool> targetMatched(targetRows.size(), false);
    std::map<size_t, std::map<std::string, std::string>> originalMatchRows;
    bool orderedTargets = limitedReturning;
    const auto retainTarget = [&](HeapScanRow row, size_t relation) {
        const size_t index = targetRows.size();
        targetRows.emplace_back();
        targetPayloads.push_back(std::move(row));
        targetRids.push_back(targetPayloads.back().rid);
        if (!childTargets.empty()) targetRelations.push_back(relation);
        targetMatched.push_back(false);
        return index;
    };
    const auto loadTarget = [&](size_t index) -> const auto& {
        auto& target = targetRows[index];
        if (!targetPayloads.empty()) {
            auto& payload = targetPayloads[index];
            if (payload.rid) {
                target = mergeTargetValues(payload, relationSchema(targetRelation(index)), s.currentDB);
                payload = {};
            }
        }
        return target;
    };
    const auto visitTargetSnapshot = [&](TargetScan& scan, size_t relation, bool knownSourceKey,
                                         const std::optional<int64_t>& sourceKey, const auto& match) {
        std::unordered_map<int64_t, size_t> previouslyRead;
        // Keep row identities from completed lookups in this physical table.
        // Equal RIDs in different descendants identify different rows.
        if (scan.candidates) {
            for (const auto& bucket : scan.candidates->targets)
                for (const size_t index : bucket.second) previouslyRead.emplace(targetRids[index], index);
            scan.candidates.emplace();
        }
        HeapScanRow row;
        while (scan.heap->next(row)) {
            const bool isNull = scan.key && row.nulls[scan.key->column];
            const auto key = scan.key && !isNull ? scan.key->field.read(row.data) : std::nullopt;
            const auto cached = previouslyRead.find(row.rid);
            const size_t index = cached == previouslyRead.end()
                ? retainTarget(std::move(row), relation) : cached->second;
            scan.heapOrder.push_back(index);
            if (scan.candidates) {
                if (key) scan.candidates->targets[*key].push_back(index);
                else if (!isNull) scan.candidates.reset();
                else if (trailingTargetPredicate) scan.candidates->nullTargets.push_back(index);
            }
            if (knownSourceKey) {
                if (isNull && !trailingTargetPredicate) continue;
                if (key && sourceKey && *key != *sourceKey) continue;
            }
            if (!match(index)) return false;
        }
        return true;
    };
    const auto probeTarget = [&](TargetScan& scan, size_t relation, int64_t key) {
        if (key == scan.lastAbsent || scan.candidates->targets.count(key)) return;
        auto result = scan.probe(key);
        if (auto* row = std::get_if<HeapScanRow>(&result)) {
            scan.candidates->targets[key].push_back(retainTarget(std::move(*row), relation));
        } else if (auto* rows = std::get_if<std::vector<HeapScanRow>>(&result)) {
            const auto& table = relationSchema(relation).tablename;
            // Cap repeated misses and group reads by the cost of scanning
            // this relation. The other relations keep their own access paths.
            if (rows->empty()) {
                if (scan.misses == 0)
                    scan.missLimit = std::max<size_t>(8, g_engine.tableNumPages(s.currentDB, table) / 8);
                if (++scan.misses < scan.missLimit) scan.lastAbsent = key;
                else scan.probe = {};
            } else {
                if (scan.groups == 0)
                    scan.groupLimit = std::max<size_t>(8, g_engine.tableNumPages(s.currentDB, table) / 4);
                if (++scan.groups >= scan.groupLimit) {
                    scan.probe = {};
                } else {
                    auto& bucket = scan.candidates->targets[key];
                    bucket.reserve(rows->size());
                    for (auto& row : *rows) bucket.push_back(retainTarget(std::move(row), relation));
                }
            }
        } else {
            scan.probe = {};
        }
    };
    const auto integerCandidates = [&](const MergeIntegerCandidates& index, int64_t key, bool physicalOrder) {
        const auto bucket = index.targets.find(key);
        const auto& matches = bucket == index.targets.end() ? noCandidates : bucket->second;
        if (index.nullTargets.empty()) return &matches;

        // NULL on the left of AND can still evaluate the right. When an
        // index has filled row slots before scanning, use physical order.
        candidatesWithNulls.clear();
        std::merge(matches.begin(), matches.end(), index.nullTargets.begin(), index.nullTargets.end(),
                   std::back_inserter(candidatesWithNulls), [&](size_t a, size_t b) {
            return physicalOrder ? static_cast<uint64_t>(targetRids[a]) < static_cast<uint64_t>(targetRids[b]) : a < b;
        });
        return static_cast<const std::vector<size_t>*>(&candidatesWithNulls);
    };
    const auto visitMatches = [&](size_t sourceIndex, const auto& consume) {
        checkForQueryInterrupt();
        std::optional<int64_t> key;
        const bool knownKey = integerJoin && !tupleCandidates &&
            readMergeInteger(sourceAt(sourceIndex), integerJoin->source, key);
        if (knownKey && !key && !trailingTargetPredicate) return true;
        const auto match = [&](size_t targetIndex) {
            const auto& target = loadTarget(targetIndex);
            const auto original = originalMatchRows.find(targetIndex);
            const auto& values = original == originalMatchRows.end() ? target : original->second;
            const RowContext context = structuredRelationContext(
                values, targetSchema, targetQualifier,
                sources, sourceAt(sourceIndex),s.currentDB,true,targetGeneration);
            ExprEvaluator evaluator;
            evaluator.setCurrentDB(s.currentDB);
            if (structuredPredicateMatches(stmt.joinCondition.get(), context,
                                            evaluator, evaluationFailed)) {
                if (useLockedTargets && targetMatched[targetIndex]) orderedTargets = true;
                targetMatched[targetIndex] = true;
                return consume(targetIndex);
            }
            return !evaluationFailed;
        };
        for (size_t relation = 0; relation < targetScans.size(); ++relation) {
            auto& scan = targetScans[relation];
            if (scan.probe) {
                if (knownKey && key) probeTarget(scan, relation, *key);
                else scan.probe = {};
            }
            if (!scan.probe && !scan.heap->exhausted) {
                if (!visitTargetSnapshot(scan, relation, knownKey, key, match)) return false;
                continue;
            }
            const auto& candidates = scan.candidates && knownKey && key
                ? *integerCandidates(*scan.candidates, *key, true) : scan.heapOrder;
            for (const size_t index : candidates)
                if (!match(index)) return false;
        }
        if (streamTargets) return true;
        const std::vector<size_t>* candidates = nullptr;
        if (tupleCandidates) {
            const auto status = readMergeIntegerTuple(sourceAt(sourceIndex), tupleCandidates->columns,
                                                      &MergeIntegerJoin::source, tupleKey);
            if (status == MergeTupleRead::Key) {
                const auto bucket = tupleCandidates->targets.find(tupleKey);
                candidates = bucket == tupleCandidates->targets.end() ? &noCandidates : &bucket->second;
            } else if (status == MergeTupleRead::Null) {
                candidates = &noCandidates;
            }
        } else if (candidateIndex && knownKey && key) {
            candidates = integerCandidates(*candidateIndex, *key, false);
        }
        if (candidates) {
            for (const size_t targetIndex : *candidates)
                if (!match(targetIndex)) return false;
        } else {
            for (size_t targetIndex = 0; targetIndex < targetRows.size(); ++targetIndex)
                if (!match(targetIndex)) return false;
        }
        return true;
    };
    if (!limitedReturning) {
        for (size_t sourceIndex = 0; sourceIndex < sourceRows.size(); ++sourceIndex) {
            if (!visitMatches(sourceIndex, [&](size_t targetIndex) {
                    sourceMatches[sourceIndex].push_back(targetIndex);
                    return true;
                })) break;
        }
    }
    if (evaluationFailed) {
        if (output) throw DbError("22023", "MERGE ON expression evaluation failed");
        std::cout << "ERROR: MERGE ON expression evaluation failed "
                     "(SQLSTATE 22023)" << std::endl;
        return true;
    }

    auto chooseClause = [&](const std::vector<const MergeStmt::WhenClause*>& clauses,
                            const std::map<std::string, std::string>& targetValues,
                            const StructuredSourceTuple& rows,bool targetPresent)
        -> const MergeStmt::WhenClause* {
        for (const auto* clause : clauses) {
            if (!clause->condition) return clause;
            const RowContext context = structuredRelationContext(
                targetValues, targetSchema, targetQualifier, sources, rows,s.currentDB,targetPresent,targetGeneration);
            ExprEvaluator evaluator;
            evaluator.setCurrentDB(s.currentDB);
            if (structuredPredicateMatches(clause->condition.get(), context,
                                           evaluator, evaluationFailed)) {
                return clause;
            }
            if (evaluationFailed) return nullptr;
        }
        return nullptr;
    };

    std::map<std::string, PendingUpdate> pendingUpdates;
    std::set<std::string> pendingDeletes;
    struct PendingInsert {
        SqlRow values;
        StorageEngine::IdentityOverride identityOverride;
        size_t source;
    };
    std::vector<PendingInsert> pendingInserts;
    struct PlannedTarget {
        size_t index;
        const MergeStmt::WhenClause* clause;
        std::optional<size_t> source;
    };
    std::vector<PlannedTarget> plannedTargets;
    std::vector<bool> targetModified(targetRows.size(), false);
    std::map<std::string,ReturningSourceCellsPtr> returningSources;
    std::map<std::string,std::vector<size_t>> returningPositions;
    std::vector<ReturningSourceCellsPtr> insertSources;
    const auto retainSource=[&](const std::string& key,const std::vector<size_t>* positions) {
        if(!returningSourceBindings)return true;
        const auto identity=positions?*positions:std::vector<size_t>{};
        const auto old=returningPositions.find(key);
        if(old!=returningPositions.end() && old->second!=identity) {
            std::cout<<"ERROR: MERGE RETURNING cannot distinguish duplicate target values with different source rows (SQLSTATE 0A000)"<<std::endl;
            return false;
        }
        if(old==returningPositions.end()) {
            returningPositions.emplace(key,identity);
            returningSources.emplace(key,mergeReturningSourceCells(*returningSourceBindings,positions,*returningStore,sources));
        }
        return true;
    };
    const auto assignmentInputs = [&](const UpdateQuery& group, size_t targetIndex,
                                      const StructuredSourceTuple& rows) {
        RowContext inputs;
        const auto addPhysical = [&](size_t ordinal, size_t input, const TableSchema& schema, const auto& values) {
            SqlRow cells;
            for (const auto& [name, value] : values)
                cells.emplace(name, isStructuredNull(value) ? SqlCell{} : SqlCell{value});
            addReturningRowToContext(inputs, cells, schema, ordinal, assignmentMetadata.at(input).get());
        };
        for (const auto& [ordinal,input] : group.inputs) {
            if (input == 0) {
                addPhysical(ordinal, input, targetSchema, targetRows[targetIndex]);
            } else if (const auto& source = sources.at(input - 1); source.queryDescriptor) {
                const auto* values = std::get<const std::vector<ExprValue>*>(rows.at(input - 1));
                for (size_t i = 0; i < values->size(); ++i)
                    inputs.setBoundColumn(ordinal, i, values->at(i));
            } else {
                addPhysical(ordinal, input, source.schema,
                    *std::get<const std::map<std::string, std::string>*>(rows.at(input - 1)));
            }
        }
        return inputs;
    };
    const auto evaluateUpdateAssignments = [&](const UpdateAction& action, size_t targetIndex,
            const StructuredSourceTuple& rows, SqlRow& updates, StorageEngine::OwningSqlRow* convertedDomains) {
        std::optional<RowContext> row;
        std::vector<std::vector<ExprValue>> queryRows(action.queries.size());
        ExprEvaluator evaluator;
        evaluator.setCurrentDB(s.currentDB);
        for (const auto& assignment : action.assignments) {
            const auto& column = *assignment.column;
            auto& cell = updates[column.dataName];
            ExprValue value;
            if (assignment.subquery) {
                const auto& group = action.queries[*assignment.subquery];
                auto& values = group.inputs.empty() ? group.cached : queryRows[*assignment.subquery];
                if (values.empty())
                    values = readMergeAssignmentQuery(group.open,
                        assignmentInputs(group, targetIndex, rows), group.cursor);
                value = convertMergeAssignmentValue(values.at(assignment.resultColumn), column, evaluator);
            } else if (!assignment.useDefault) {
                if (!row) row.emplace(structuredRelationContext(
                    targetRows[targetIndex], targetSchema, targetQualifier,
                    sources, rows, s.currentDB, true, targetGeneration));
                if (!evaluateStructuredSqlExpression(
                        assignment.expression, column, *row, evaluator, s.currentDB, cell))
                    return false;
                continue;
            } else {
                value = defaultExecution->evaluate(defaultExpressions.at(column.dataName), defaultContext);
            }
            prepareDomainElements(value, column, s.currentDB);
            cell = value.isNull ? SqlCell{} : SqlCell{stored_regtype_detail::storageText(value)};
            if (convertedDomains && column.isArray && !column.domainName.empty() && value.compound &&
                (value.compound->validatedArrayDomainOid || stored_domain::hasDomainElements(column))) {
                convertedDomains->emplace(column.dataName, std::move(value));
            }
        }
        return true;
    };
    const StructuredSourceTuple noSourceRows;
    const auto materializeTargetAction = [&](const PlannedTarget& target,
                                             std::optional<size_t> returningSource,
                                             TargetAccess& physical, int64_t rid) {
        const auto [targetIndex, clause, sourceIndex] = target;
        if (!clause || lower(clause->action) == "do nothing") return true;
        const auto& rows = sourceIndex ? sourceAt(*sourceIndex) : noSourceRows;
        const auto* positions = returningSourceBindings && returningSource
            ? &sourcePositionAt(*returningSource) : nullptr;
        const std::string action = lower(clause->action);
        const size_t relation = targetRelation(targetIndex);
        std::string key;
        if (useLockedTargets) {
            if (triggers && triggers->owns(action))
                triggers->rank(relationSchema(relation).tablename, action, rid,
                               returningSource.value_or(seenSources), targetIndex);
            if (returningSourceBindings)
                physical.sources.emplace(rid, mergeReturningSourceCells(
                    *returningSourceBindings, positions, *returningStore, sources));
        } else {
            key = rowValueKey(targetRows[targetIndex]);
            if (!retainSource(key, positions)) return false;
        }
        if (action == "delete") {
            if (useLockedTargets) {
                physical.deleteRids.insert(rid);
            } else if (pendingUpdates.count(key) != 0) {
                std::cout << "ERROR: MERGE cannot distinguish duplicate target "
                             "rows with different actions (SQLSTATE 0A000)"
                          << std::endl;
                return false;
            } else {
                pendingDeletes.insert(std::move(key));
            }
            ++physical.expectedDeletes;
            return true;
        }
        if (action != "update") return false;
        if (!useLockedTargets && pendingDeletes.count(key) != 0) {
            std::cout << "ERROR: MERGE cannot distinguish duplicate target "
                         "rows with different actions (SQLSTATE 0A000)"
                      << std::endl;
            return false;
        }
        PendingUpdate update;
        const auto& plan = updateActions.at(clause);
        if (plan.hasDefault || !plan.queries.empty()) {
            update.deferredAction = &plan;
            update.source = &rows;
            update.targetIndex = targetIndex;
        } else if (!evaluateUpdateAssignments(plan, targetIndex, rows, update.values, nullptr)) {
            evaluationFailed = true;
            return false;
        }
        if (useLockedTargets) {
            physical.updates.emplace(rid, std::move(update));
            physical.updateRids.insert(rid);
        } else {
            const auto [it, inserted] = pendingUpdates.try_emplace(std::move(key), std::move(update));
            if (!inserted && (it->second.values != update.values ||
                              it->second.deferredAction != update.deferredAction || it->second.source != update.source)) {
                std::cout << "ERROR: MERGE cannot distinguish duplicate target "
                             "rows with different UPDATE values (SQLSTATE 0A000)"
                          << std::endl;
                return false;
            }
        }
        ++physical.expectedUpdates;
        return true;
    };
    const auto planTargetAction = [&](const PlannedTarget& target) {
        if (!target.clause || lower(target.clause->action) == "do nothing") return true;
        if (targetModified[target.index]) {
            if (output) throw DbError("21000", "MERGE command cannot affect row a second time");
            std::cout << "ERROR: MERGE command cannot affect row a second time "
                         "(SQLSTATE 21000)" << std::endl;
            return false;
        }
        targetModified[target.index] = true;
        if (!useLockedTargets)
            return materializeTargetAction(target, target.source, access[targetRelation(target.index)], 0);
        access[targetRelation(target.index)].candidates.insert(targetRids[target.index]);
        plannedTargets.push_back(target);
        return true;
    };
    const auto planInsert = [&](size_t sourceIndex) {
        if (byTargetClauses.empty()) return true;
        const std::map<std::string, std::string> emptyTarget;
        const auto* clause = chooseClause(byTargetClauses, emptyTarget, sourceAt(sourceIndex), false);
        if (evaluationFailed) return false;
        if (!clause || lower(clause->action) == "do nothing") return true;
        const auto& action = insertActions.at(clause);
        PendingInsert pending{{}, action.identityOverride, sourceIndex};
        std::optional<RowContext> row;
        ExprEvaluator evaluator;
        evaluator.setCurrentDB(s.currentDB);
        for (size_t i = 0; i < action.columns.size(); ++i) {
            const auto& column = *action.columns[i];
            const auto& expression = clause->insertValues[i];
            if (isDefaultValue(expression) || (column.identityKind &&
                action.identityOverride == StorageEngine::IdentityOverride::User)) continue;
            if (!row) row.emplace(structuredRelationContext(
                emptyTarget, noTargetSchema, "", sources, sourceAt(sourceIndex), s.currentDB, false));
            if (!evaluateStructuredSqlExpression(
                    expression.get(), column, *row, evaluator, s.currentDB, pending.values[column.dataName])) {
                evaluationFailed = true;
                return false;
            }
        }
        pendingInserts.push_back(std::move(pending));
        if (returningSourceBindings) insertSources.push_back(
            mergeReturningSourceCells(*returningSourceBindings, &sourcePositionAt(sourceIndex), *returningStore, sources));
        return true;
    };

    const auto visitCandidates = [&](const auto& visitTarget, const auto& visitMissing) {
        const auto nextSource = [&](size_t index) {
            if (!streamSource) return index < sourceRows.size();
            if (!(index == 0 ? firstStreamedSource : readStreamedSource(index))) return false;
            seenSources = index + 1;
            return true;
        };
        for (size_t source = 0; nextSource(source); ++source) {
            const auto visitMatched = [&](size_t index) {
                const auto* clause = chooseClause(matchedClauses, targetRows[index], sourceAt(source), true);
                return !evaluationFailed && visitTarget(PlannedTarget{index, clause, source});
            };
            bool matched = false;
            if (limitedReturning) {
                if (!visitMatches(source, [&](size_t index) {
                        matched = true;
                        return visitMatched(index);
                    })) return false;
            } else {
                matched = !sourceMatches[source].empty();
                for (size_t index : sourceMatches[source])
                    if (!visitMatched(index)) return false;
            }
            if (!matched && !visitMissing(source)) return false;
        }
        if (evaluationFailed) return false;
        if (bySourceClauses.empty()) return true;
        const auto visitUnmatched = [&](size_t index) {
            if (targetMatched[index]) return true;
            const auto* clause = chooseClause(bySourceClauses, loadTarget(index), noSourceRows, true);
            return !evaluationFailed && visitTarget(PlannedTarget{index, clause, std::nullopt});
        };
        // Only after every source has been considered can a target be
        // classified as unmatched. Keep the original heap order, including
        // when some of the rows already have slots from index lookups.
        if (streamTargets) {
            for (size_t relation = 0; relation < targetScans.size(); ++relation) {
                auto& scan = targetScans[relation];
                if (!scan.heap->exhausted) {
                    scan.probe = {};
                    if (!visitTargetSnapshot(scan, relation, false, std::nullopt, visitUnmatched)) return false;
                } else {
                    for (const size_t index : scan.heapOrder)
                        if (!visitUnmatched(index)) return false;
                }
            }
            return true;
        }
        for (size_t index = 0; index < targetRows.size(); ++index) {
            if (!visitUnmatched(index)) return false;
        }
        return true;
    };
    const auto selectionFailed = [&] {
        if (output) throw DbError("22023", "MERGE action expression evaluation failed");
        if (evaluationFailed)
            std::cout << "ERROR: MERGE action expression evaluation failed (SQLSTATE 22023)" << std::endl;
        return true;
    };

    const auto recheckTarget = [&](PlannedTarget& target, const StorageEngine::MergeTargetChange& change) {
        if (change.modifiedByCurrentTransaction)
            throw DbError("27000", "MERGE target was already modified by an operation triggered by this command");
        if (!change.successor) return false;
        const auto source = target.source;
        auto& latest = targetRows[target.index];
        // Lock rechecks use the successor. Later join candidates still use
        // the statement snapshot that produced the original match.
        if (limitedReturning) originalMatchRows.try_emplace(target.index, latest);
        latest = logicalValues(change.row);
        bool stillMatches = false;
        if (source) {
            ExprEvaluator evaluator;
            evaluator.setCurrentDB(s.currentDB);
            const auto context = structuredRelationContext(latest, targetSchema, targetQualifier,
                                                            sources, sourceAt(*source), s.currentDB, true, targetGeneration);
            stillMatches = structuredPredicateMatches(stmt.joinCondition.get(), context, evaluator, evaluationFailed);
            if (evaluationFailed) throw DbError("22023", "MERGE ON expression evaluation failed after locking");
        }
        if (!stillMatches) target.source.reset();
        target.clause = stillMatches
            ? chooseClause(matchedClauses, latest, sourceAt(*source), true)
            : chooseClause(bySourceClauses, latest, noSourceRows, true);
        if (evaluationFailed) throw DbError("22023", "MERGE WHEN expression evaluation failed after locking");
        return true;
    };

    if (!orderedTargets) {
        if (!visitCandidates(planTargetAction, planInsert)) return selectionFailed();
        for (size_t relation = 0; relation < access.size(); ++relation) {
            const auto& table = relationSchema(relation);
            auto& physical = access[relation];
            if (physical.candidates.empty()) continue;
            std::vector<StorageEngine::MergeTargetChange> changes;
            const auto status = g_engine.lockMergeTargets(s.currentDB, table.tablename,
                table.physicalRelationId, physical.candidates, physical.locks, changes);
            if (status != DBStatus::OK) return mutationFailure("row lock", status);
            for (auto& change : changes) physical.changes.emplace(change.original, std::move(change));
            physical.callbacks.mergeLocks = &physical.locks;
        }
        for (auto target : plannedTargets) {
            const auto originalSource = target.source;
            auto& physical = access[targetRelation(target.index)];
            int64_t rid = targetRids[target.index];
            if (const auto found = physical.changes.find(rid); found != physical.changes.end()) {
                if (!recheckTarget(target, found->second)) {
                    if (originalSource && !planInsert(*originalSource))
                        throw DbError("22023", "MERGE source action evaluation failed");
                    continue;
                }
                rid = *found->second.successor;
            }
            // Keep the original source associated with the result after rechecking.
            if (!materializeTargetAction(target, originalSource, physical, rid)) return selectionFailed();
            if (originalSource && !target.source && !planInsert(*originalSource))
                throw DbError("22023", "MERGE source action evaluation failed");
        }
    }

    std::vector<ReturningRowImage> returningImages;
    std::vector<ReturningSourceCellsPtr> returningSourceImages;
    const bool returning = !stmt.returning.empty();
    const auto rowChanged = [] {
        throw DbError("40001", "MERGE target row changed during execution");
    };
    const StorageEngine::SqlDeleteMatcher deleteMatcher = [&](const SqlRow& oldValues) {
        return pendingDeletes.count(rowValueKey(logicalValues(oldValues))) != 0;
    };
    size_t deleted = 0;
    const auto writeDeletes = [&](size_t relation, TargetAccess& physical) {
        const auto& table = relationSchema(relation);
        if (physical.expectedDeletes == 0) return false;
        auto& callbacks = physical.callbacks;
        if (callbacks.mergeLocks) callbacks.mergeTargetRids = &physical.deleteRids;
        const bool triggerDelete = triggers && triggers->owns("delete");
        const bool capture = triggerDelete && triggers->captures("delete");
        callbacks.inheritedTriggerQueue = triggerDelete ? &triggers->queue : nullptr;
        if ((useLockedTargets && returningSourceBindings) || capture) {
            callbacks.observed = [&](int64_t rid, const SqlRow& old, const SqlRow&) {
                if (useLockedTargets && returningSourceBindings)
                    returningSourceImages.push_back(physical.sources.at(rid));
                if (capture) triggers->capture("delete", old, {});
            };
        }
        std::vector<SqlRow> rows;
        CapturedVirtualRows generated(table, returning);
        size_t count = 0;
        size_t suppressed = 0;
        if (triggerDelete) callbacks.suppressedDeletes = &suppressed;
        const auto status = g_engine.removeRows(s.currentDB, table.tablename, {}, returning ? &rows : nullptr,
            deleteMatcher, &count, physical.usedIndex || callbacks.mergeLocks || triggerDelete ? &callbacks : nullptr,
            generated.output(), true);
        callbacks.observed = {};
        callbacks.suppressedDeletes = nullptr;
        if (status != DBStatus::OK) return mutationFailure("DELETE", status);
        if (count + suppressed != physical.expectedDeletes) rowChanged();
        deleted += count;
        for (size_t i = 0; i < rows.size(); ++i) {
            if (returningSourceBindings && !useLockedTargets)
                returningSourceImages.push_back(returningSources.at(rowValueKey(logicalValues(rows[i]))));
            returningImages.push_back({std::move(rows[i]), {}, ReturningProjection::Source::Old,
                                       "DELETE", generated.get(i, rows.size()), true, false});
        }
        return false;
    };

    const StorageEngine::SqlUpdateMatcher updateMatcher = [&](const SqlRow& oldValues) {
        return pendingUpdates.count(rowValueKey(logicalValues(oldValues))) != 0;
    };
    size_t updated = 0;
    const auto writeUpdates = [&](size_t relation, TargetAccess& physical) {
        const auto& table = relationSchema(relation);
        if (physical.expectedUpdates == 0) return false;
        auto& callbacks = physical.callbacks;
        if (callbacks.mergeLocks) callbacks.mergeTargetRids = &physical.updateRids;
        const bool triggerUpdate = triggers && triggers->owns("update");
        const bool capture = triggerUpdate && triggers->captures("update");
        callbacks.inheritedTriggerQueue = triggerUpdate ? &triggers->queue : nullptr;
        if ((useLockedTargets && returningSourceBindings) || capture) {
            callbacks.observed = [&](int64_t rid, const SqlRow& old, const SqlRow& newRow) {
                if (useLockedTargets && returningSourceBindings)
                    returningSourceImages.push_back(physical.sources.at(rid));
                if (capture) triggers->capture("update", old, newRow);
            };
        }
        const auto resolve = [&](int64_t rid, const SqlRow& oldValues, SqlRow& effectiveUpdates,
                                 StorageEngine::OwningSqlRow* convertedDomains) {
            const PendingUpdate* selected;
            if (useLockedTargets) {
                const auto it = physical.updates.find(rid);
                if (it == physical.updates.end()) return false;
                selected = &it->second;
            } else {
                const auto it = pendingUpdates.find(rowValueKey(logicalValues(oldValues)));
                if (it == pendingUpdates.end()) return false;
                selected = &it->second;
            }
            const auto& update = *selected;
            if (!update.deferredAction) {
                effectiveUpdates = update.values;
                return true;
            }
            if (!evaluateUpdateAssignments(*update.deferredAction, update.targetIndex,
                                           *update.source, effectiveUpdates, convertedDomains))
                throw DbError("22023", "MERGE UPDATE expression evaluation failed");
            validateTargetInputs(targetSchema, effectiveUpdates);
            return true;
        };
        StorageEngine::SqlUpdateResolver resolver;
        if (needsArrayDomainAssignments) {
            callbacks.resolveArrayDomains = [&](int64_t rid, const SqlRow& oldValues,
                    SqlRow& effectiveUpdates, StorageEngine::OwningSqlRow& convertedDomains) {
                return resolve(rid, oldValues, effectiveUpdates, &convertedDomains);
            };
        } else if (useLockedTargets) {
            callbacks.resolve = [&](int64_t rid, const SqlRow& oldValues, SqlRow& effectiveUpdates) {
                return resolve(rid, oldValues, effectiveUpdates, nullptr);
            };
        } else {
            resolver = [&](const SqlRow& oldValues, SqlRow& effectiveUpdates) {
                return resolve(0, oldValues, effectiveUpdates, nullptr);
            };
        }
        std::vector<StorageEngine::UpdateRowImage> images;
        CapturedVirtualRows generated(table, returning);
        size_t count = 0;
        size_t suppressed = 0;
        if (triggerUpdate) callbacks.suppressedUpdate = [&](int64_t) { ++suppressed; };
        const auto status = g_engine.updateRows(s.currentDB, table.tablename, {}, {}, nullptr, resolver,
            updateMatcher, &count, returning ? &images : nullptr,
            physical.usedIndex || needsArrayDomainAssignments || callbacks.mergeLocks || triggerUpdate ? &callbacks : nullptr,
            generated.output(), true);
        callbacks.observed = {};
        callbacks.resolve = {};
        callbacks.resolveArrayDomains = {};
        callbacks.suppressedUpdate = {};
        if (status != DBStatus::OK) return mutationFailure("UPDATE", status);
        if (count + suppressed != physical.expectedUpdates) rowChanged();
        updated += count;
        for (size_t i = 0; i < images.size(); ++i) {
            auto& row = images[i];
            if (returningSourceBindings && !useLockedTargets)
                returningSourceImages.push_back(returningSources.at(rowValueKey(logicalValues(row.oldRow))));
            returningImages.push_back({std::move(row.oldRow), std::move(row.newRow), ReturningProjection::Source::New,
                                       "UPDATE", generated.get(i, images.size()), true, true});
        }
        return false;
    };

    std::vector<SqlRow> insertedRows;
    size_t nextInsert = 0;
    const auto writePendingInserts = [&] {
        for (; nextInsert < pendingInserts.size(); ++nextInsert) {
            const auto& pending = pendingInserts[nextInsert];
            const size_t firstEvent = triggers ? triggers->queue.afterRows.size() : 0;
            const DBStatus status = g_engine.insertRow(
                s.currentDB, targetTable, pending.values, &insertedRows,
                pending.identityOverride, insertVirtualRows.output(), true,
                nullptr, nullptr, nullptr, nullptr, &batchSchema);
            if (status == DBStatus::DUPLICATE_KEY)
                raiseInsertConflict(s, stmt.targetTable, targetTable, targetSchema, batchSchema);
            if (status != DBStatus::OK) return mutationFailure("INSERT", status);
            if (batchSchema.rowSuppressed()) continue;
            const auto& row = insertedRows.back();
            if (triggers && triggers->owns("insert")) {
                if (triggers->captures("insert")) triggers->capture("insert", {}, row);
                for (size_t i = firstEvent; i < triggers->queue.afterRows.size(); ++i)
                    triggers->rank(targetTable, "insert", triggers->queue.afterRows[i].rowId, pending.source, targetRows.size());
            }
            if (returning) {
                if (returningSourceBindings) returningSourceImages.push_back(insertSources.at(nextInsert));
                returningImages.push_back({{}, row, ReturningProjection::Source::New, "INSERT",
                    insertVirtualRows.get(insertedRows.size() - 1, insertedRows.size()), false, true});
            }
        }
        return false;
    };

    DmlResult orderedReturning;
    const auto collectReturning = [&] {
        if (preparedReturning) {
            if (!orderedReturning.available) orderedReturning = preparedReturning->makeResult();
            if (returningImages.size() != returningSourceImages.size())
                throw DbError("XX000", "MERGE RETURNING source image count mismatch");
            for (size_t i = 0; i < returningImages.size(); ++i)
                preparedReturning->append(returningImages[i], orderedReturning, nullptr,
                                          returningSourceImages[i].get());
            orderedReturning.commandTag = "MERGE " + std::to_string(orderedReturning.rows.size());
            returningImages.clear();
            returningSourceImages.clear();
            return true;
        }
        const bool ok = publishReturning(returningProjections, targetSchema,
            s.currentDB, returningImages, "MERGE",
            returningSourceBindings ? &returningSourceImages : nullptr,
            orderedTargets || output ? &orderedReturning : nullptr);
        if (!ok) {
            if (output) throw DbError("22023", "MERGE RETURNING expression evaluation failed");
            clearLastDmlResult();
            std::cout << "ERROR: MERGE RETURNING expression evaluation failed (SQLSTATE 22023)" << std::endl;
        }
        returningImages.clear();
        returningSourceImages.clear();
        return ok;
    };

    bool stoppedByReceiver = false;
    try {
        if (orderedTargets) {
            // The first candidate that writes consumes the row. Candidates
            // suppressed by a BEFORE trigger leave it available to later sources.
            std::vector<bool> written(targetRows.size(), false);
            const auto finishCandidate = [&] {
                // Project a successful candidate before executing the next one,
                // but publish no rows if any later candidate aborts the command.
                if (!returningImages.empty() && !collectReturning()) return false;
                stoppedByReceiver = limitedReturning && orderedReturning.rows.size() >= returningLimit;
                return !stoppedByReceiver;
            };
            const auto insertCandidate = [&](size_t source) {
                return planInsert(source) && !writePendingInserts() && finishCandidate();
            };
            const auto writeCandidate = [&](PlannedTarget target) {
                if (!target.clause || lower(target.clause->action) == "do nothing") return true;
                if (target.index >= written.size()) written.resize(targetRows.size(), false);
                const size_t relation = targetRelation(target.index);
                const auto& table = relationSchema(relation);
                const auto originalSource = target.source;
                int64_t rid = targetRids[target.index];
                if (written[target.index]) {
                    if (lower(target.clause->action) == "update") {
                        SqlRow values;
                        const auto& rows = target.source ? sourceAt(*target.source) : noSourceRows;
                        if (!evaluateUpdateAssignments(updateActions.at(target.clause), target.index, rows, values, nullptr))
                            throw DbError("22023", "MERGE UPDATE expression evaluation failed");
                    }
                    throw DbError("21000", "MERGE command cannot affect row a second time");
                }

                TargetAccess physical;
                std::vector<StorageEngine::MergeTargetChange> changes;
                const auto status = g_engine.lockMergeTargets(s.currentDB, table.tablename,
                    table.physicalRelationId, {rid}, physical.locks, changes);
                if (status != DBStatus::OK) {
                    mutationFailure("row lock", status);
                    return false;
                }
                physical.callbacks.mergeLocks = &physical.locks;
                if (!changes.empty()) {
                    const auto& change = changes.front();
                    if (!recheckTarget(target, change)) return !originalSource || insertCandidate(*originalSource);
                    rid = *change.successor;
                }
                if (!materializeTargetAction(target, originalSource, physical, rid)) return false;
                const size_t oldCount = updated + deleted;
                if (writeDeletes(relation, physical) || writeUpdates(relation, physical)) return false;
                written[target.index] = updated + deleted != oldCount;
                if (!finishCandidate()) return false;
                return !originalSource || target.source || insertCandidate(*originalSource);
            };
            if (!visitCandidates(writeCandidate, insertCandidate) && !stoppedByReceiver) return selectionFailed();
        } else {
            for (size_t relation = 0; relation < access.size(); ++relation)
                if (writeDeletes(relation, access[relation])) return true;
            for (size_t relation = 0; relation < access.size(); ++relation)
                if (writeUpdates(relation, access[relation])) return true;
            if (writePendingInserts()) return true;
        }
        if (returning) {
            if (!collectReturning()) return true;
            if ((orderedTargets || preparedReturning) && !output)
                g_lastDmlResult = std::move(orderedReturning);
        }
        if (returningExecution) returningExecution->closeChildCursors();
        for (auto& scan : targetScans) scan.heap->close();
        for (auto& scan : tableSources) scan->close();
        if (sourceCursor) sourceCursor->close();
        if (streamSource) sources.front().readQuery = {};
        if (triggers) triggers->finish(!stoppedByReceiver);
    } catch (...) {
        // A failed publication is not a completed public DML result. Keep
        // the original exception and statement-scope rollback; no result
        // prefix was published by this buffered MERGE receiver.
        if (!output) clearLastDmlResult();
        throw;
    }
    if (!statementScope.finish()) {
        if (output) throw DbError("58030", "MERGE transaction finish failed");
        clearLastDmlResult();
        std::cout << "ERROR: MERGE transaction finish failed "
                     "(SQLSTATE 58030)" << std::endl;
        return true;
    }

    const size_t inserted = insertedRows.size();
    const size_t affected = deleted + updated + inserted;
    if (output) {
        if (!stmt.returning.empty()) *output = std::move(orderedReturning);
        else {
            output->available = true;
            output->metadataOnly = true;
            output->commandOnly = true;
            output->commandTag = "MERGE " + std::to_string(affected);
        }
        return false;
    }
    if (!stmt.returning.empty()) {
        printReturningRows(g_lastDmlResult);
    } else {
        publishMutationCount("MERGE", affected);
    }
    std::cout << "MERGE completed: " << updated << " updated, " << deleted
              << " deleted, " << inserted << " inserted" << std::endl;
    return false;
}

bool executeDeleteUsingJoin(const DeleteStmt& stmt, Session& s, bool& fallback) {
    fallback = false;
    if (!stmt.usingClause || stmt.usingClause->type != FromItem::Type::Join) {
        fallback = true;
        return false;
    }
    if (!checkDatabase(s)) return true;

    const std::string requestedTable = identifier(stmt.tableName);
    bool viewTarget = false;
    const std::string resolvedTable =
        resolveTable(s, stmt.tableName, true, &viewTarget, nullptr, true);
    if (viewTarget) {
        fallback = true;
        return false;
    }
    if (!g_engine.tableExists(s.currentDB, resolvedTable)) {
        std::cout << "Table " << requestedTable << " not exist" << std::endl;
        return true;
    }
    if (!checkTablePrivilege(s, requestedTable,
                             StorageEngine::TablePrivilege::Delete)) return true;

    const TableSchema targetSchema = g_engine.getTableSchema(s.currentDB, resolvedTable);
    const auto targetGeneration=freezeGeneratedInput(targetSchema,s.currentDB,resolvedTable);
    CapturedVirtualRows virtualRows(targetSchema,!stmt.returning.empty());
    const std::string targetQualifier = stmt.alias.empty()
        ? unqualifiedRelationName(requestedTable)
        : identifier(stmt.alias);
    DmlStatementScope statementScope(g_engine, s.currentDB);
    if (!statementScope.ready()) {
        std::cout << "ERROR: DELETE USING could not establish an atomic statement "
                     "boundary (SQLSTATE 58030)" << std::endl;
        return true;
    }
    std::vector<StructuredSourceRelation> sources;
    std::vector<Expr*> joinPredicates;
    const StructuredRelationResult relationResult = collectStructuredRelations(
        stmt.usingClause.get(), s, targetQualifier, sources, joinPredicates);
    if (relationResult == StructuredRelationResult::Unsupported) {
        fallback = true;
        return false;
    }
    if (relationResult == StructuredRelationResult::Error) return true;

    for (Expr* predicate : joinPredicates) {
        ExprEvaluator evaluator;
        if (!validateStructuredExpression(predicate, targetSchema, targetQualifier,
                                           sources, evaluator)) {
            fallback = true;
            return false;
        }
    }
    if (stmt.whereClause) {
        ExprEvaluator evaluator;
        if (!validateStructuredExpression(stmt.whereClause.get(), targetSchema,
                                           targetQualifier, sources, evaluator)) {
            fallback = true;
            return false;
        }
    }

    std::vector<std::map<std::string, std::string>> targetRows;
    if (!collectTableRows(s.currentDB, resolvedTable, targetSchema, "DELETE", targetRows)) {
        fallback = true;
        return false;
    }
    std::set<std::string> matchedTargets;
    bool evaluationFailed = false;
    for (const auto& targetValues : targetRows) {
        findStructuredMatch(
            targetValues, targetSchema, targetQualifier, sources, joinPredicates,
            stmt.whereClause.get(), s.currentDB,
            [&](const RowContext&, const StructuredSourceTuple&) {
                matchedTargets.insert(rowValueKey(targetValues));
                return true;
            }, evaluationFailed,targetGeneration);
        if (evaluationFailed) break;
    }
    if (evaluationFailed) {
        std::cout << "ERROR: DELETE USING expression evaluation failed "
                     "(SQLSTATE 22023)" << std::endl;
        return true;
    }

    const ReturningBinding deleteReturningBinding = returningBinding(
        stmt.returningOptions, requestedTable, stmt.alias);
    std::vector<ReturningProjection> returningProjections;
    if (!stmt.returning.empty() &&
        !buildReturningProjections(stmt.returning, targetSchema,
                                   deleteReturningBinding,
                                   returningProjections, s.currentDB)) {
        fallback = true;
        return false;
    }
    std::vector<SqlRow> deletedRows;
    const StorageEngine::SqlDeleteMatcher deleteMatcher = [matchedTargets](
        const SqlRow& oldValues) {
        return matchedTargets.find(rowValueKey(logicalValues(oldValues))) !=
            matchedTargets.end();
    };
    size_t affectedRows = 0;
    const DBStatus status = g_engine.removeRows(
        s.currentDB, resolvedTable, {},
        stmt.returning.empty() ? nullptr : &deletedRows, deleteMatcher,
        &affectedRows,nullptr,virtualRows.output(),true);
    if (status != DBStatus::OK) {
        std::cout << "ERROR: DELETE USING failed (SQLSTATE "
                  << sqlstateForDBStatus(status) << ")" << std::endl;
        return true;
    }
    if (!stmt.returning.empty()) {
        if (!publishReturning(
                returningProjections, targetSchema,
                s.currentDB, deletedReturningImages(deletedRows,&virtualRows),
                "DELETE")) return true;
    }
    if (!statementScope.finish()) {
        clearLastDmlResult();
        std::cout << "ERROR: DELETE USING transaction finish failed "
                     "(SQLSTATE 58030)" << std::endl;
        return true;
    }
    std::cout << "Delete done" << std::endl;
    if (!stmt.returning.empty()) printReturningRows(g_lastDmlResult);
    else publishMutationCount("DELETE", affectedRows);
    return false;
}

bool executeDeleteUsing(const DeleteStmt& stmt, Session& s, bool& fallback) {
    if (stmt.usingClause && stmt.usingClause->type == FromItem::Type::Join) {
        return executeDeleteUsingJoin(stmt, s, fallback);
    }
    fallback = false;
    if (!stmt.usingClause || stmt.usingClause->type != FromItem::Type::Table) {
        fallback = true;
        return false;
    }
    if (!checkDatabase(s)) return true;

    const std::string requestedTable = identifier(stmt.tableName);
    bool viewTarget = false;
    const std::string resolvedTable =
        resolveTable(s, stmt.tableName, true, &viewTarget, nullptr, true);
    if (viewTarget) {
        fallback = true;
        return false;
    }
    if (!g_engine.tableExists(s.currentDB, resolvedTable)) {
        std::cout << "Table " << requestedTable << " not exist" << std::endl;
        return true;
    }

    const std::string requestedSource = identifier(stmt.usingClause->tableName);
    const std::string resolvedSource = resolveTable(s, requestedSource);
    if (g_engine.viewExists(s.currentDB, requestedSource) ||
        g_engine.isMaterializedView(s.currentDB, requestedSource) ||
        !g_engine.tableExists(s.currentDB, resolvedSource)) {
        fallback = true;
        return false;
    }
    if (!checkTablePrivilege(s, requestedTable,
                             StorageEngine::TablePrivilege::Delete) ||
        !checkTablePrivilege(s, requestedSource,
                             StorageEngine::TablePrivilege::Select)) {
        return true;
    }

    const TableSchema targetSchema = g_engine.getTableSchema(s.currentDB, resolvedTable);
    const auto targetGeneration=freezeGeneratedInput(targetSchema,s.currentDB,resolvedTable);
    CapturedVirtualRows virtualRows(targetSchema,!stmt.returning.empty());
    const TableSchema sourceSchema = g_engine.getTableSchema(s.currentDB, resolvedSource);
    const auto sourceGeneration=freezeGeneratedInput(sourceSchema,s.currentDB,resolvedSource);
    const std::string targetQualifier = stmt.alias.empty()
        ? unqualifiedRelationName(requestedTable)
        : identifier(stmt.alias);
    const std::string sourceQualifier = stmt.usingClause->alias.empty()
        ? unqualifiedRelationName(requestedSource)
        : identifier(stmt.usingClause->alias);

    if (stmt.whereClause) {
        ExprEvaluator evaluator;
        if (!validateUpdateFromExpression(stmt.whereClause.get(), targetSchema,
                                           targetQualifier, sourceSchema,
                                           sourceQualifier, evaluator)) {
            fallback = true;
            return false;
        }
    }

    DmlStatementScope statementScope(g_engine, s.currentDB);
    if (!statementScope.ready()) {
        std::cout << "ERROR: DELETE USING could not establish an atomic statement "
                     "boundary (SQLSTATE 58030)" << std::endl;
        return true;
    }

    std::vector<std::map<std::string, std::string>> sourceRows;
    std::vector<std::map<std::string, std::string>> targetRows;
    if (!collectTableRows(s.currentDB, resolvedSource, sourceSchema, "SELECT", sourceRows) ||
        !collectTableRows(s.currentDB, resolvedTable, targetSchema, "DELETE", targetRows)) {
        fallback = true;
        return false;
    }

    std::set<std::string> matchedTargets;
    bool evaluationFailed = false;
    for (const auto& targetValues : targetRows) {
        for (const auto& sourceValues : sourceRows) {
            if (stmt.whereClause) {
                ExprEvaluator evaluator;
                evaluator.setCurrentDB(s.currentDB);
                const RowContext context = updateFromContext(
                    targetValues, targetSchema, targetQualifier,
                    sourceValues, sourceSchema, sourceQualifier,s.currentDB,targetGeneration,sourceGeneration);
                const ExprValue predicate = evaluator.eval(stmt.whereClause.get(), context);
                if (predicate.isUnknown() || predicate.typeName == "unknown") {
                    evaluationFailed = true;
                    break;
                }
                // DELETE ... USING follows normal SQL three-valued logic:
                // NULL predicates do not select a target row.
                if (predicate.isNull) continue;
                if (predicate.typeName != "boolean") {
                    evaluationFailed = true;
                    break;
                }
                if (!predicate.asBool()) continue;
            }
            matchedTargets.insert(rowValueKey(targetValues));
            break; // one matching source row is enough for DELETE.
        }
        if (evaluationFailed) break;
    }
    if (evaluationFailed) {
        std::cout << "ERROR: DELETE USING expression evaluation failed "
                     "(SQLSTATE 22023)" << std::endl;
        return true;
    }

    const ReturningBinding deleteReturningBinding = returningBinding(
        stmt.returningOptions, requestedTable, stmt.alias);
    std::vector<ReturningProjection> returningProjections;
    if (!stmt.returning.empty() &&
        !buildReturningProjections(stmt.returning, targetSchema,
                                   deleteReturningBinding,
                                   returningProjections, s.currentDB)) {
        fallback = true;
        return false;
    }
    std::vector<SqlRow> deletedRows;
    const StorageEngine::SqlDeleteMatcher deleteMatcher = [matchedTargets](
        const SqlRow& oldValues) {
        return matchedTargets.find(rowValueKey(logicalValues(oldValues))) !=
            matchedTargets.end();
    };
    size_t affectedRows = 0;
    const DBStatus status = g_engine.removeRows(
        s.currentDB, resolvedTable, {},
        stmt.returning.empty() ? nullptr : &deletedRows, deleteMatcher,
        &affectedRows,nullptr,virtualRows.output(),true);
    if (status != DBStatus::OK) {
        std::cout << "ERROR: DELETE USING failed (SQLSTATE "
                  << sqlstateForDBStatus(status) << ")" << std::endl;
        return true;
    }
    if (!stmt.returning.empty()) {
        if (!publishReturning(
                returningProjections, targetSchema,
                s.currentDB, deletedReturningImages(deletedRows,&virtualRows),
                "DELETE")) return true;
    }
    if (!statementScope.finish()) {
        clearLastDmlResult();
        std::cout << "ERROR: DELETE USING transaction finish failed "
                     "(SQLSTATE 58030)" << std::endl;
        return true;
    }
    std::cout << "Delete done" << std::endl;
    if (!stmt.returning.empty()) printReturningRows(g_lastDmlResult);
    else publishMutationCount("DELETE", affectedRows);
    return false;
}

bool executeDelete(const DeleteStmt& stmt, Session& s, bool& fallback) {
    fallback = false;
    if (!stmt.whereCurrentOf.empty()) {
        std::cout << "ERROR: WHERE CURRENT OF is not supported for DELETE "
                     "(SQLSTATE 0A000)" << std::endl;
        return true;
    }
    if (stmt.usingClause) return executeDeleteUsing(stmt, s, fallback);
    if (!checkDatabase(s)) return true;
    const std::string requestedTable = identifier(stmt.tableName);
    bool viewTarget = false;
    const std::string resolvedTable =
        resolveTable(s, stmt.tableName, true, &viewTarget, nullptr, true);
    if (viewTarget) {
        fallback = true;
        return false;
    }
    if (!g_engine.tableExists(s.currentDB, resolvedTable)) {
        std::cout << "Table " << requestedTable << " not exist" << std::endl;
        return true;
    }
    if (!checkTablePrivilege(s, requestedTable,
                             StorageEngine::TablePrivilege::Delete)) return true;

    std::vector<std::string> conditions;
    if (!buildConditions(stmt.whereClause, conditions)) {
        fallback = true;
        return false;
    }
    const TableSchema table = g_engine.getTableSchema(s.currentDB, resolvedTable);
    CapturedVirtualRows virtualRows(table,!stmt.returning.empty());
    const ReturningBinding deleteReturningBinding = returningBinding(
        stmt.returningOptions, requestedTable, stmt.alias);
    std::vector<ReturningProjection> returningProjections;
    if (!stmt.returning.empty() &&
        !buildReturningProjections(stmt.returning, table,
                                   deleteReturningBinding,
                                   returningProjections, s.currentDB)) {
        fallback = true;
        return false;
    }
    std::vector<SqlRow> deletedRows;
    DmlStatementScope statementScope(g_engine, s.currentDB);
    if (!statementScope.ready()) {
        std::cout << "ERROR: DELETE could not establish an atomic statement "
                     "boundary (SQLSTATE 58030)" << std::endl;
        return true;
    }
    size_t affectedRows = 0;
    const DBStatus status = g_engine.removeRows(
        s.currentDB, resolvedTable, conditions,
        stmt.returning.empty() ? nullptr : &deletedRows,
        StorageEngine::SqlDeleteMatcher{}, &affectedRows,nullptr,virtualRows.output(),true);
    if (status != DBStatus::OK) {
        std::cout << "ERROR: DELETE failed (SQLSTATE "
                  << sqlstateForDBStatus(status) << ")" << std::endl;
        return true;
    }
    if (!stmt.returning.empty()) {
        if (!publishReturning(
                returningProjections, table,
                s.currentDB, deletedReturningImages(deletedRows,&virtualRows),
                "DELETE")) return true;
    }
    if (!statementScope.finish()) {
        clearLastDmlResult();
        std::cout << "ERROR: DELETE transaction finish failed "
                     "(SQLSTATE 58030)" << std::endl;
        return true;
    }
    std::cout << "Delete done" << std::endl;
    if (!stmt.returning.empty()) printReturningRows(g_lastDmlResult);
    else publishMutationCount("DELETE", affectedRows);
    return false;
}

// WITH primary DML consumes the original prepared tree. No temporary table,
// invented routine datum, or re-parsed target spelling supplies its rows.
// Whole binding has already checked names and unknown input. Planning uses
// the execution-owned graph and never opens a routine, source or child. A
// materialized target is rejected only after those legitimate earlier errors,
// but before its backing heap/no-data reader or any writer is opened.
void rejectPreparedMaterializedTarget(Stmt* statement, Session& session,
    const std::shared_ptr<PreparedQuery>& query) {
    const PreparedQuery::SourceRange* target=nullptr;
    for(const auto& range:query->sourceRanges)
        if(range.owner==statement && !range.source && !range.mergedUsing && !range.relationName.empty()) {
            if(target)throw DbError("XX000","prepared DML has multiple target occurrences");
            target=&range;
        }
    if(!target || !g_engine.resolveMaterializedView(session.currentDB,
            target->relationSchema,target->relationName))return;
    StorageEngine::TablePrivilege privilege;
    std::string spelling;
    if(const auto* insert=dynamic_cast<const InsertStmt*>(statement)) {
        privilege=StorageEngine::TablePrivilege::Insert;spelling=insert->tableName;
    } else if(const auto* update=dynamic_cast<const UpdateStmt*>(statement)) {
        privilege=StorageEngine::TablePrivilege::Update;spelling=update->tableName;
        std::set<std::string> assigned;
        for(const auto& assignment:update->setClauses) {
            const auto name=identifier(assignment.first);
            if(!assigned.insert(name).second)
                throw DbError("42601","multiple assignments to column \""+name+"\"");
        }
    } else if(const auto* remove=dynamic_cast<const DeleteStmt*>(statement)) {
        privilege=StorageEngine::TablePrivilege::Delete;spelling=remove->tableName;
    } else return; // MERGE is not part of this consumer's supported contract.
    if(!checkTablePrivilege(session,identifier(spelling),privilege))
        throw DbError("42501","permission denied for materialized view target");
    PreparedQueryExecution planning(query,&g_engine,session.currentDB);
    planning.planStatementConstants(query->ast.get());
    throw DbError("42809","cannot change materialized view \""+target->relationName+"\"");
}

// Public native source mutations consume the retained prepared occurrences.
// Construction is pure; next() opens real typed scans/cursors in the mutation's
// owner. No target/source datum is rendered back into SQL.
class NativeMutationStatusError final : public DbError {
public:
    explicit NativeMutationStatusError(DBStatus status)
        :DbError(sqlstateForDBStatus(status),"WITH multi-source mutation failed") {}
};

class NativeBoundDmlSources {
    Session& session_;
    std::shared_ptr<PreparedQuery> query_;
    struct NativeSourceNode {
        using Cell=std::pair<size_t,size_t>;
        std::vector<size_t> occurrences;
        std::vector<std::pair<std::string,Cell>> visible;
        std::vector<RowContext> rows;
        std::function<bool(size_t,RowContext&)> read;
        std::function<void()> close;
        bool loaded=false,closed=false;
        void closeSource() {if(closed)return;closed=true;if(close)close();}
        bool readAt(size_t index,RowContext& row) {
            if(index<rows.size()){row=rows[index];return true;}
            if(loaded)return false;
            if(index!=rows.size())throw DbError("XX000","native source skipped its demand ordinal");
            if(!read(index,row)){loaded=true;closeSource();return false;}
            rows.push_back(row);return true;
        }
        const RowContext* borrowAt(size_t index) {
            if (index < rows.size()) return &rows[index];
            RowContext row;
            return readAt(index,row) ? &rows[index] : nullptr;
        }
        void ensure(){RowContext row;while(readAt(rows.size(),row)) {}}
        ~NativeSourceNode(){try{closeSource();}catch(...) {}}
    };
    const PreparedQuery::SourceRange& sourceRange(const Stmt* owner,const FromItem* source) const {
        const auto found=std::find_if(query_->sourceRanges.begin(),query_->sourceRanges.end(),
            [&](const auto& range){return range.owner==owner && range.source==source && !range.mergedUsing;});
        if(found==query_->sourceRanges.end())throw DbError("XX000","native source lost its prepared occurrence");
        return *found;
    }
    std::string physical(const PreparedQuery::SourceRange& range) const {
        if(range.relationSchema==sessionTempSchemaName(session_) || range.relationSchema=="pg_temp")
            return tempTablePrefix(session_,range.relationName);
        return range.relationSchema=="public"?range.relationName:range.relationSchema+"__"+range.relationName;
    }
public:
    NativeBoundDmlSources(Session& session,std::shared_ptr<PreparedQuery> query)
        :session_(session),query_(std::move(query)) {}
    PreparedChildCursorFactory cursorFactory() const {
        return [query=query_,database=session_.currentDB](const Stmt* child,const RowContext& row) {
            auto plan=QueryPlanner::buildPreparedQueryPlan(&g_engine,database,query,child,row);
            return QueryPlanner::makePreparedCursor(std::move(plan),query->statementOutputs.at(child));
        };
    }
    PreparedDmlSourceFactory factory() {
        return [this](const Stmt* owner,const FromItem* source,const RowContext& outer) {
            auto node=sourceNode(owner,source,outer);
            PreparedDmlSourceRows rows;rows.occurrences=node->occurrences;
            rows.read=[node](size_t index,RowContext& row){node->ensure();if(index>=node->rows.size())return false;row=node->rows[index];return true;};
            rows.materializesOnFirstRead = true;
            return rows;
        };
    }

    static OpPtr insertSelectPlan(const std::shared_ptr<NativeBoundDmlSources>& owner,
            SelectStmt* select, const RowContext& outer,
            QueryPlanner::PreparedExecutionProvider execution = {}) {
        // Only textual FROM subqueries of ordinary INSERT use this owner.
        const bool ordinarySelect = select->ctes.empty() && select->setOp == SetOp::None;
        const auto nestedOwner = ordinarySelect ? owner : nullptr;
        auto node = owner->sourceNode(select, select->fromClause.get(), outer, nestedOwner);
        // A positive LIMIT must request each JOIN row separately. Keep the
        // owner of the source callbacks alive through early close as well.
        auto source = std::make_unique<PreparedSourceContextsOp>(
            [owner, node](size_t index, RowContext& row) {
                return node->readAt(index, row);
            },
            [node] { node->closeSource(); });
        return QueryPlanner::buildPreparedSelectPlan(&g_engine, owner->session_.currentDB,
            owner->query_, select, TableSchema{}, std::move(source), outer,
            {}, owner->cursorFactory(), false, false, std::move(execution));
    }
private:
    std::shared_ptr<NativeSourceNode> sourceNode(const dbms::Stmt* owner,const dbms::FromItem* item,
            const dbms::RowContext& outer,
            const std::shared_ptr<NativeBoundDmlSources>& insertOwner = {}) {
        if(!item)throw dbms::DbError("XX000","mutation source has no retained FROM tree");
        auto node=std::make_shared<NativeSourceNode>();
        auto execution=std::make_shared<dbms::PreparedQueryExecution>(query_,&g_engine,session_.currentDB);
        execution->setChildCursorFactory(cursorFactory());
        if(item->type!=dbms::FromItem::Type::Join) {
            const auto& range=sourceRange(owner,item);
            node->occurrences.push_back(range.ordinal);
            for(size_t i=0;i<range.columns.size();++i)node->visible.push_back({range.columns[i].name,{range.ordinal,i}});
            std::shared_ptr<dbms::PreparedQueryCursor> cursor;
            std::shared_ptr<dbms::TableScanOp> scan;
            dbms::TableSchema scanSchema;
            if (item->type == FromItem::Type::Subquery || item->type == FromItem::Type::Function) {
                auto* select=dynamic_cast<dbms::SelectStmt*>(item->subquery.get());
                if(!select)throw dbms::DbError("0A000","mutation derived source requires a SELECT/VALUES plan");
                auto plan = insertOwner && supportsDmlJoinSource(*select, *query_)
                    ? insertSelectPlan(insertOwner, select, outer)
                    : QueryPlanner::buildPreparedQueryPlan(&g_engine, session_.currentDB, query_, select, outer);
                cursor = QueryPlanner::makePreparedCursor(std::move(plan), query_->statementOutputs.at(select));
            } else if(range.viewQuery) {
                if(!checkTablePrivilege(session_,physical(range),dbms::StorageEngine::TablePrivilege::Select))
                    throw dbms::DbError("42501","permission denied for view source");
                auto* select=dynamic_cast<dbms::SelectStmt*>(range.viewQuery->ast.get());
                if(!select)throw dbms::DbError("0A000","view source requires a genuine SELECT/VALUES plan");
                cursor=dbms::QueryPlanner::makePreparedCursor(buildPreparedDmlSourceQuery(range.viewQuery, session_),range.columns);
            } else if(item->type==dbms::FromItem::Type::Table && !range.cteStatement) {
                if(range.relationName.empty())throw dbms::DbError("XX000","mutation base source has no physical identity");
                const auto table=physical(range);
                if(!checkTablePrivilege(session_,table,dbms::StorageEngine::TablePrivilege::Select))
                    throw dbms::DbError("42501","permission denied for mutation source");
                auto scanTable = table;
                const bool temporary = range.relationSchema == sessionTempSchemaName(session_) ||
                    range.relationSchema == "pg_temp";
                if (!temporary) {
                    const auto materialized = g_engine.resolveMaterializedView(session_.currentDB,
                        range.relationSchema.empty() ? "public" : range.relationSchema,
                        range.relationName);
                    if (materialized) {
                        if (!materialized->populated)
                            throw dbms::DbError("55000", "materialized view has not been populated");
                        scanTable = materialized->backingTable;
                    }
                }
                scanSchema=g_engine.getTableSchema(session_.currentDB,scanTable);
                if(scanSchema.len()!=range.columns.size())throw dbms::DbError("XX000","mutation source descriptor differs from physical relation");
                scan=std::make_shared<dbms::TableScanOp>(&g_engine,session_.currentDB,scanTable);
                if (const auto& sample = item->tableSample) {
                    if (!item->only && scanTable == table &&
                        !inheritedTableDescendants(g_engine, session_.currentDB, table).empty())
                        throw DbError("0A000", "this mutation plan cannot sample an inheritance tree");
                    scan->setTableSample(heapSampleMethod(*sample), prepareHeapSample(*item, scanSchema,
                        [execution] { return execution; }, [outer]() -> const RowContext& { return outer; }));
                }
            } else
                throw dbms::DbError("0A000","mutation source requires additional std::function-range lowering");
            auto scanOpened=std::make_shared<bool>(false);
            node->close=[cursor,scan,scanOpened] {
                if(cursor)cursor->close();
                if(scan && *scanOpened){*scanOpened=false;scan->close();}
            };
            node->read=[this,execution,outer,rangePointer=&range,cursor,scan,scanSchema,scanOpened,
                        ordinality=item->withOrdinality](size_t index,dbms::RowContext& row) {
                std::vector<dbms::ExprValue> cells;
                bool found=false;
                if(cursor)found=cursor->next(cells);
                else {
                    if(!*scanOpened){*scanOpened=true;if(!scan->open())throw dbms::DbError("XX000",scan->errorMessage());}
                    std::string raw;
                    found=scan->next(raw);
                    if(!found && scan->hasError())throw dbms::DbError("XX000",scan->errorMessage());
                    if(found)for(size_t i=0;i<scanSchema.len();++i) {
                        const auto& column = scanSchema.cols[i];
                        if(column.generatedKind=='v'){cells.emplace_back();continue;}
                        bool computedNull=false;
                        const auto value=g_engine.extractColumnValue(raw,scanSchema,i,session_.currentDB,true,&computedNull);
                        const auto& field = rangePointer->columns[i];
                        const auto& declaration = field.typeMetadata;
                        const bool isNull = computedNull || scan->lastColumnIsNull(i);
                        cells.emplace_back(field.type, value, isNull);

                        bool ownsArray = false;
                        uint32_t validatedDomain = 0;
                        if (column.isArray && declaration && declaration->kind == DatumKind::Array &&
                            declaration->actualOid && declaration->codecOid && declaration->arrayElement &&
                            declaration->arrayElement->kind == DatumKind::Scalar && declaration->arrayElement->actualOid &&
                            !declaration->arrayElement->enumType &&
                            mapBuiltinTypeNameToOid(field.type) == declaration->codecOid) {
                            const auto origin = scan->scanOrigin();
                            ownsArray = origin.engine == &g_engine && origin.dbname == session_.currentDB &&
                                        origin.tablename == scanSchema.tablename;
                            if (ownsArray && !column.domainName.empty() && declaration->actualOid == field.typeOid &&
                                declaration->actualOid != declaration->codecOid)
                                validatedDomain = declaration->actualOid;
                        }
                        if(stored_regtype_detail::columnType(column.dataType)) {
                            const auto catalog=dbms::regtype_detail::metadata(g_engine,session_.currentDB);
                            cells.back()=dbms::stored_regtype_detail::load(value,column.isArray,
                                isNull,catalog,&session_,declaration,column.dataType,validatedDomain);
                        } else if (ownsArray && !compound_value_detail::decodeArrayStorageInput(
                                       cells.back(), declaration, {}, validatedDomain) && validatedDomain) {
                            throw DbError("XX001", "could not decode stored array domain value");
                        }
                        cells.back().collation=column.collation;
                    }
                }
                if(!found)return false;
                if (ordinality) cells.emplace_back("bigint", std::to_string(index + 1), false);
                row=outer;execution->setSourceInputs(row,rangePointer->ordinal,cells,true);
                return true;
            };
            return node;
        }
        auto left=sourceNode(owner,item->left.get(),outer,insertOwner);
        auto right=sourceNode(owner,item->right.get(),outer,insertOwner);
        node->close=[left,right] {
            std::exception_ptr failure;
            try{left->closeSource();}catch(...){failure=std::current_exception();}
            try{right->closeSource();}catch(...){if(!failure)failure=std::current_exception();}
            if(failure)std::rethrow_exception(failure);
        };
        const auto joinType=lower(item->joinType);
        const bool leftJoin=joinType.find("left")!=std::string::npos || joinType.find("full")!=std::string::npos;
        const bool rightJoin=joinType.find("right")!=std::string::npos || joinType.find("full")!=std::string::npos;
        const dbms::PreparedQuery::SourceRange* merged=nullptr;
        for(const auto& range:query_->sourceRanges)
            if(range.owner==owner && range.source==item && range.mergedUsing)merged=&range;
        bool deferMerged = merged != nullptr;
        if (merged) for (size_t i = 0; i < merged->columns.size(); ++i)
            if (!query_->arrayUsingKeys.count({merged->ordinal,i})) deferMerged = false;
        std::vector<std::pair<NativeSourceNode::Cell,NativeSourceNode::Cell>> keys;
        if(merged) {
            node->occurrences.push_back(merged->ordinal);
            for(size_t i=0;i<merged->columns.size();++i) {
                const auto& name=merged->columns[i].name;
                const auto findKey=[&](const std::shared_ptr<NativeSourceNode>& side) {
                    std::vector<NativeSourceNode::Cell> found;
                    for(const auto& cell:side->visible)if(cell.first==name)found.push_back(cell.second);
                    if(found.size()!=1)throw dbms::DbError("XX000","prepared USING key lost its visible occurrence");
                    return found.front();
                };
                keys.emplace_back(findKey(left),findKey(right));
                node->visible.push_back({name,{merged->ordinal,i}});
            }
        }
        node->occurrences.insert(node->occurrences.end(),left->occurrences.begin(),left->occurrences.end());
        node->occurrences.insert(node->occurrences.end(),right->occurrences.begin(),right->occurrences.end());
        const auto addVisible=[&](const std::shared_ptr<NativeSourceNode>& side) {
            for(const auto& cell:side->visible)
                if(!merged || std::none_of(merged->columns.begin(),merged->columns.end(),[&](const auto& key){return key.name==cell.first;}))
                    node->visible.push_back(cell);
        };
        addVisible(left);addVisible(right);
        if(item->joinCondition) {
            const auto type=dbms::ExprHelper::canonicalResultTypeName(dbms::ExprHelper::inferParsedResultType(item->joinCondition.get(),{},session_.currentDB,&g_engine));
            const auto* literal=dynamic_cast<const dbms::LiteralExpr*>(item->joinCondition.get());
            const bool contextual=literal && !literal->preparedSubquery && literal->typeName.empty() &&
                (lower(literal->value)=="null" || (!literal->value.empty() && literal->value.front()=='\''));
            if(type!="boolean" && !contextual)throw dbms::DbError("42804","argument of JOIN/ON must be type boolean");
            if(contextual && lower(literal->value)!="null") {
                dbms::CastExpr cast;cast.typeName="boolean";cast.operand=std::make_unique<dbms::LiteralExpr>(*literal);
                dbms::ExprEvaluator evaluator;(void)evaluator.eval(&cast,dbms::RowContext{});
            }
            execution->prepareExpression(item->joinCondition.get());
        }
        auto comparisons=std::make_shared<std::vector<dbms::ExprPtr>>();
        for(size_t keyIndex=0;keyIndex<keys.size();++keyIndex) {
            const auto& key=keys[keyIndex];
            auto comparison=std::make_unique<dbms::BinaryOpExpr>();comparison->op="=";
            const auto operand=[&](NativeSourceNode::Cell cell)->dbms::ExprPtr {
                auto column=std::make_unique<dbms::ColumnRefExpr>();
                const auto& range=execution->sourceRange(cell.first);
                column->column=range.columns.at(cell.second).name;
                column->binding=dbms::QueryColumnBinding{0,cell.first,cell.second,range.columns.at(cell.second).type,range.mergedUsing};
                if(dbms::ExprHelper::canonicalResultTypeName(range.columns.at(cell.second).type)!=
                    dbms::ExprHelper::canonicalResultTypeName(merged->columns[keyIndex].type)) {
                    auto cast=std::make_unique<dbms::CastExpr>();cast->typeName=merged->columns[keyIndex].type;cast->implicit=true;
                    cast->operand=std::move(column);return cast;
                }
                return column;
            };
            comparison->left=operand(key.first);comparison->right=operand(key.second);
            comparisons->push_back(std::move(comparison));
        }
        auto arrayFilter = deferMerged && !item->joinCondition
            ? PreparedJoinKeyFilter::prepareArrayUsing(*query_,*comparisons) : nullptr;
        struct JoinPosition {
            size_t left=0,right=0,unmatchedRight=0;
            bool matched=false,leftComplete=false;
            std::vector<bool> rightMatched;
        };
        auto position=std::make_shared<JoinPosition>();
        node->read=[execution,outer,left,right,leftJoin,rightJoin,merged,item,comparisons,position,deferMerged,arrayFilter,database=session_.currentDB]
            (size_t,dbms::RowContext& output) {
            dbms::ExprEvaluator comparator;comparator.setCurrentDB(database);
            const auto materializeUsing = [&](RowContext& row) {
                std::vector<dbms::ExprValue> cells;
                cells.reserve(comparisons->size());
                for (size_t i = 0; i < comparisons->size(); ++i) {
                    const auto& operands = static_cast<const BinaryOpExpr&>(*comparisons->at(i));
                    cells.push_back(execution->evaluateMergedUsing(*merged,i,operands,row,comparator));
                }
                execution->setSourceRow(row,merged->ordinal,cells);
            };
            const auto combine=[&](const dbms::RowContext* a,const dbms::RowContext* b) {
                auto row=outer;
                const auto fill=[&](const std::shared_ptr<NativeSourceNode>& side,const dbms::RowContext* input) {
                    for(const auto ordinal:side->occurrences) {
                        const auto& range=execution->sourceRange(ordinal);
                        execution->copySourceInputs(row,ordinal,input);
                    }
                };
                fill(left,a);fill(right,b);
                if (merged && !deferMerged) materializeUsing(row);
                return row;
            };
            const auto emit = [&](RowContext row) {
                if (deferMerged) materializeUsing(row);
                output=std::move(row);
                return true;
            };
            dbms::RowContext a,b;
            const auto input = [&](NativeSourceNode& node, size_t i, RowContext& scratch) {
                if (arrayFilter) return node.borrowAt(i);
                return node.readAt(i,scratch) ? static_cast<const RowContext*>(&scratch) : nullptr;
            };
            while(!position->leftComplete) {
                const auto* leftRow = input(*left,position->left,a);
                if(!leftRow){position->leftComplete=true;break;}
                while (true) {
                    if (arrayFilter)
                        position->right = arrayFilter->nextRight(position->left,*leftRow,position->right);
                    const auto* rightRow = input(*right,position->right,b);
                    if (!rightRow) break;
                    const auto occurrence=position->right++;
                    if(position->rightMatched.size()<=occurrence)position->rightMatched.resize(occurrence+1,false);
                    if (arrayFilter && !arrayFilter->mayMatch(position->left,*leftRow,occurrence,*rightRow)) continue;
                    auto row=combine(leftRow,rightRow);bool valid=true;
                    for(const auto& comparison:*comparisons) {
                        const auto value=comparator.eval(comparison.get(),row);
                        if(value.isNull || !value.asBool()){valid=false;break;}
                    }
                    if(valid && item->joinCondition) {
                        const auto value=execution->evaluate(item->joinCondition.get(),row);
                        valid=!value.isNull && value.asBool();
                    }
                    if(valid) {
                        position->matched=true;position->rightMatched[occurrence]=true;
                        return emit(std::move(row));
                    }
                }
                if (arrayFilter) arrayFilter->finishRightScan();
                const bool unmatched=!position->matched && leftJoin;
                ++position->left;position->right=0;position->matched=false;
                if(unmatched)return emit(combine(leftRow,nullptr));
            }
            if(rightJoin)while(right->readAt(position->unmatchedRight,b)) {
                const auto occurrence=position->unmatchedRight++;
                if(occurrence>=position->rightMatched.size() || !position->rightMatched[occurrence]) {
                    return emit(combine(nullptr,&b));
                }
            }
            return false;
        };
        return node;
    }
};

OpPtr buildPreparedDmlJoinSource(const std::shared_ptr<PreparedQuery>& query,
    SelectStmt* select, Session& session,
    const std::shared_ptr<PreparedQueryExecution>& execution) {
    auto owner = std::make_shared<NativeBoundDmlSources>(session, query);
    return NativeBoundDmlSources::insertSelectPlan(owner, select, execution->context(),
        [execution] { return execution; });
}

// Normalize only an owned RETURNING descriptor copy. Source/assignment
// declarations retain their original raw physical identity. Root enum and
// enum-array/domain-enum families keep the complete existing R151 path;
// record elements may contain genuine nested enum fields independently.
static bool ordinaryBoundReturningArray(const DatumType& root) noexcept {
    if(root.kind!=DatumKind::Array || !root.actualOid || !root.codecOid)return false;
    const auto next=[](const DatumType* type) noexcept -> const DatumType* {
        return type && type->kind==DatumKind::Array?type->arrayElement.get():nullptr;
    };
    const DatumType* current=&root;const DatumType* slow=&root;const DatumType* fast=&root;
    for(;;) {
        if(!current || !current->codecOid)return false;
        if(current->kind!=DatumKind::Array)
            return current->kind!=DatumKind::Scalar || !current->enumType;
        current=next(current);slow=next(slow);fast=next(next(fast));
        if(slow && fast && slow==fast)return false;
    }
}
static void normalizeBoundReturningArrayDescriptors(QueryRowDescriptor& output) {
    for(auto& column:output) {
        const auto& type=column.typeMetadata;
        if(!type || !ordinaryBoundReturningArray(*type))continue;
        column.typeOid=type->actualOid;
        if(column.typeMod<0)column.typeMod=type->effectiveTypeMod;
    }
}

// The view's public columns and the heap columns can have different names
// and positions. Keep the caller's existing bindings and route only the row
// reads and writes through the projection's actual source columns.
struct WritableViewProjection {
    std::shared_ptr<PreparedQuery> query;
    const PreparedQuery::SourceRange* source;
    const std::vector<PreparedQuery::ProjectionBinding>* bindings;
    std::vector<size_t> inputColumns;
    std::vector<size_t> columns;
};

struct WritableViewFilter {
    std::shared_ptr<PreparedQuery> query;
    const PreparedQuery::SourceRange* source;
    std::vector<size_t> columns;
    Expr* condition;
    std::string viewName;
    bool checkNewRow;
    size_t inputProjections = 0;
};

struct WritableViewTarget {
    const PreparedQuery::SourceRange* source;
    std::vector<size_t> columns;
    std::vector<WritableViewFilter> filters;
    std::vector<WritableViewProjection> projections;
};

std::string_view viewWriteEvent(const Stmt& statement) {
    switch (statement.command) {
        case SqlCommand::Insert: return "insert";
        case SqlCommand::Update: return "update";
        case SqlCommand::Delete: return "delete";
        default: return {};
    }
}

[[noreturn]] void rejectReadOnlyView(const std::string& name, std::string_view event) {
    const auto verb = event == "insert" ? "insert into" :
        event == "delete" ? "delete from" : "update";
    throw DbError("55000", std::string("cannot ") + verb + " view \"" + name + "\"");
}

std::string viewStorageName(const PreparedQuery::SourceRange& source) {
    return source.relationSchema == "public" ? source.relationName :
        source.relationSchema + "." + source.relationName;
}

const PreparedQuery::SourceRange& requireViewWriteSource(Session& session,
    const PreparedQuery::SourceRange& view, std::string_view event) {
    const auto& query = *view.viewQuery;
    const auto* source = view_write::singleSource(query);
    if (!source || (!source->viewQuery &&
            !view_write::supportsSource(g_engine.catalogService().get(session.currentDB), *source)))
        rejectReadOnlyView(view.relationName, event);
    if (event != "delete") {
        const auto* select = static_cast<const SelectStmt*>(query.ast.get());
        const auto& columns = query.projectionBindings.at(select);
        if (std::none_of(columns.begin(), columns.end(),
                [&](const auto& column) { return view_write::directColumn(column, *source); }))
            rejectReadOnlyView(view.relationName, event);
    }
    return *source;
}

bool hasInsteadOfViewTrigger(Session& session, const std::string& storageName,
                            std::string_view event) {
    std::vector<StorageEngine::Trigger> triggers;
    if (!g_engine.tryGetTriggers(session.currentDB, storageName, "instead of", std::string(event), triggers))
        throw DbError("58030", "could not read view trigger definitions");
    return !triggers.empty();
}

size_t suppliedInsertColumns(const InsertStmt& insert, const PreparedQuery& query) {
    if (insert.defaultValues) return 0;
    return insert.selectSource ? query.statementOutputs.at(insert.selectSource.get()).size() :
        insert.values.at(0).size();
}

size_t viewColumnOrdinal(const PreparedQuery::SourceRange& view, const std::string& name) {
    const auto column = std::find_if(view.columns.begin(), view.columns.end(),
        [&](const auto& field) { return field.name == name; });
    if (column == view.columns.end())
        throw DbError("42703", "view column does not exist: " + name);
    return static_cast<size_t>(column - view.columns.begin());
}

constexpr size_t computedViewColumn = std::numeric_limits<size_t>::max();

std::vector<size_t> assignedViewColumns(const PreparedQuery::SourceRange& target,
                                       const Stmt& statement, const PreparedQuery& query) {
    std::vector<size_t> columns;
    if (const auto* insert = dynamic_cast<const InsertStmt*>(&statement)) {
        const size_t supplied = suppliedInsertColumns(*insert, query);
        columns.reserve(supplied);
        for (size_t i = 0; i < supplied; ++i)
            columns.push_back(insert->columns.empty() ? i :
                viewColumnOrdinal(target, identifier(insert->columns.at(i))));
    } else if (const auto* update = dynamic_cast<const UpdateStmt*>(&statement)) {
        columns.reserve(update->setClauses.size());
        for (const auto& assignment : update->setClauses)
            columns.push_back(viewColumnOrdinal(target, identifier(assignment.first)));
    }
    return columns;
}

void mapViewAssignments(std::vector<size_t>& assigned, const PreparedQuery::SourceRange& view,
                        const PreparedQuery::SourceRange& input, std::string_view event) {
    const auto& query = *view.viewQuery;
    const auto& bindings = query.projectionBindings.at(static_cast<const SelectStmt*>(query.ast.get()));
    for (auto& ordinal : assigned) {
        const auto& binding = bindings.at(ordinal);
        if (!view_write::directColumn(binding, input)) {
            const auto verb = event == "insert" ? "insert into" : "update";
            throw DbError("0A000", std::string("cannot ") + verb + " column \"" +
                view.columns.at(ordinal).name + "\" of view \"" + view.relationName + "\"");
        }
        ordinal = binding.column->columnOrdinal;
    }
}

WritableViewTarget writableViewTarget(Session& session,
    const PreparedQuery::SourceRange& target, const std::string& name,
    const Stmt& statement, const PreparedQuery& mutation,
    bool descendedFromPreparedStatement = false) {
    struct Layer {
        WritableViewProjection projection;
        const PreparedQuery::SourceRange* view;
        bool checkNewRow;
    };
    std::vector<Layer> layers;
    const auto* source = &target;
    std::string storageName = name;
    bool cascaded = false;
    const auto event = viewWriteEvent(statement);
    auto assigned = assignedViewColumns(target, statement, mutation);
    while (source->viewQuery) {
        if ((!layers.empty() || descendedFromPreparedStatement) &&
            hasInsteadOfViewTrigger(session, storageName, event))
            throw DbError("0A000", "this write through a view trigger requires additional rewriting");

        const auto& boundView = *source->viewQuery;
        const auto* input = &requireViewWriteSource(session, *source, event);
        const auto* select = static_cast<const SelectStmt*>(boundView.ast.get());
        const auto& bindings = boundView.projectionBindings.at(select);
        if (select->fromClause->only || !select->fromClause->columnAliases.empty() ||
            !select->locking.empty() || input->generatedRelation)
            throw DbError("0A000", "this write form requires additional view rewriting");

        mapViewAssignments(assigned, *source, *input, event);
        const auto option = event == "delete" ? std::string{} :
            lower(g_engine.getViewCheckOption(session.currentDB, storageName));
        cascaded |= option == "cascaded";
        layers.push_back({{source->viewQuery, input, &bindings, {}, {}}, source, cascaded || !option.empty()});
        source = input;
        storageName = viewStorageName(*source);
    }

    WritableViewTarget result{source, std::vector<size_t>(source->columns.size()), {}, {}};
    std::iota(result.columns.begin(), result.columns.end(), 0);
    // Each input may itself be a view. Compose positions down to the final
    // heap and keep predicates bound to their original query and occurrence.
    // PostgreSQL checks the innermost view's new-row condition first.
    const auto hasComputed = [](const auto& columns) {
        return std::find(columns.begin(), columns.end(), computedViewColumn) != columns.end();
    };
    for (auto layer = layers.rbegin(); layer != layers.rend(); ++layer) {
        auto& projection = layer->projection;
        const auto* select = static_cast<const SelectStmt*>(projection.query->ast.get());
        if (auto* condition = select->whereClause.get()) {
            result.filters.push_back({projection.query, projection.source, result.columns,
                                      condition, layer->view->relationName, layer->checkNewRow,
                                      hasComputed(result.columns) ? result.projections.size() : 0});
        }
        std::vector<size_t> mapped;
        mapped.reserve(projection.bindings->size());
        for (const auto& item : *projection.bindings)
            mapped.push_back(view_write::directColumn(item, *projection.source) ?
                result.columns.at(item.column->columnOrdinal) : computedViewColumn);
        if (hasComputed(mapped) || !result.projections.empty()) {
            if (result.projections.empty()) projection.inputColumns = std::move(result.columns);
            projection.columns = mapped;
            result.projections.push_back(std::move(projection));
        }
        result.columns = std::move(mapped);
    }
    return result;
}

std::unique_ptr<PreparedQueryExecution> prepareViewExpression(
    const std::shared_ptr<PreparedQuery>& query, const std::string& database, Expr* expression = nullptr) {
    auto execution = std::make_unique<PreparedQueryExecution>(query, &g_engine, database);
    execution->setChildCursorFactory([query,database](const Stmt* child, const RowContext& row) {
        auto plan = QueryPlanner::buildPreparedQueryPlan(&g_engine, database, query, child, row);
        return QueryPlanner::makePreparedCursor(std::move(plan), query->statementOutputs.at(child));
    });
    if (expression) {
        execution->prepareExpression(expression);
        execution->prepareChildCursors();
    }
    return execution;
}

class WritableViewExpressions : public std::enable_shared_from_this<WritableViewExpressions> {
    using CellRow = ProjectedColumnSource::Cells;
    using ReadSite = std::tuple<size_t, size_t, std::uintptr_t>;
    const WritableViewTarget& target_;
    const std::string database_;
    std::vector<std::shared_ptr<const ProjectedColumnSource>> readers_;
    std::shared_ptr<const ProjectedColumnSource> inputReader_;
    std::vector<std::unique_ptr<PreparedQueryExecution>> executions_;
    std::vector<ReadSite> readPath_;
    std::map<std::pair<size_t, std::vector<ReadSite>>, std::unique_ptr<PreparedQueryExecution>> subqueries_;
    const bool tracksReads_;

    ExprValue read(size_t layer, const CellRow& cells, ProjectedColumnSite site) {
        const auto& projection = target_.projections.at(layer);
        const auto physical = projection.columns.at(site.column);
        if (physical != computedViewColumn) return cells->at(physical);
        // Several references can expand the same volatile scalar subquery.
        // Each expansion owns its initplan cache, even through nested views.
        // A correlated child still receives the current row on every read.
        if (tracksReads_)
            readPath_.emplace_back(site.source, site.column, reinterpret_cast<std::uintptr_t>(site.reference));
        struct RestorePath {
            std::vector<ReadSite>& path;
            bool active;
            ~RestorePath() { if (active) path.pop_back(); }
        } restore{readPath_, tracksReads_};
        const auto& binding = projection.bindings->at(site.column);
        if (view_write::directColumn(binding, *projection.source))
            return read(layer - 1, cells, {projection.source->ordinal,
                binding.column->columnOrdinal, binding.expression});
        auto& execution = projection.query->statementOutputs.size() > 1 ?
            subqueries_[{layer, readPath_}] : executions_[layer];
        if (!execution) execution = prepareViewExpression(projection.query, database_);
        auto* expression = const_cast<Expr*>(binding.expression);
        execution->prepareExpression(expression);
        auto row = execution->context();
        if (layer) {
            attach(row, projection.source->ordinal, layer, cells);
        } else {
            if (!inputReader_)
                inputReader_ = std::make_shared<ProjectedColumnSource>(ProjectedColumnSource{
                    target_.source->columns.size(), projection.inputColumns.size(),
                    [ordinals = projection.inputColumns](const CellRow& input, ProjectedColumnSite site) {
                        return input->at(ordinals.at(site.column));
                    }});
            // Each evaluation uses its own scopes, with the same immutable
            // physical row. This also works when an inner query spills.
            row.setProjectedSource(projection.source->ordinal, {inputReader_, cells});
        }
        return execution->evaluate(expression, row);
    }
public:
    WritableViewExpressions(const WritableViewTarget& target, const std::string& database)
        : target_(target), database_(database), readers_(target.projections.size()),
          executions_(target.projections.size()),
          tracksReads_(std::any_of(target.projections.begin(), target.projections.end(),
              [](const auto& projection) { return projection.query->statementOutputs.size() > 1; })) {}

    void attach(RowContext& row, size_t ordinal, size_t projectionCount, const CellRow& cells) {
        auto& reader = readers_.at(projectionCount - 1);
        if (!reader) {
            const size_t layer = projectionCount - 1;
            reader = std::make_shared<ProjectedColumnSource>(ProjectedColumnSource{
                target_.source->columns.size(), target_.projections[layer].columns.size(),
                [owner = weak_from_this(), layer](const CellRow& input, ProjectedColumnSite site) {
                    const auto execution = owner.lock();
                    if (!execution) throw DbError("XX000", "projected row lost its statement owner");
                    return execution->read(layer, input, site);
                }});
        }
        row.setProjectedSource(ordinal, {reader, cells});
    }

    void close() {
        for (const auto& execution : executions_) if (execution) execution->closeChildCursors();
        for (const auto& entry : subqueries_) if (entry.second) entry.second->closeChildCursors();
    }
};

class BoundDmlExecution {
    Stmt* statement_;
    Session& session_;
    std::shared_ptr<PreparedQuery> query_;
    const PreparedQuery::SourceRange* target_ = nullptr;
    TableSchema table_;
    std::string physical_;
    std::shared_ptr<PreparedQueryExecution> execution_;
    const std::vector<SelectItem>* returning_ = nullptr;
    std::vector<std::pair<const PreparedQuery::SourceRange*,ReturningProjection::Source>> transitionSources_;
    std::map<const Expr*,std::vector<std::pair<size_t,size_t>>> returningStarCells_;
    PreparedDmlSourceRows source_;
    bool hasSource_ = false;
    bool ownsChildCursors_ = false;
    std::vector<Expr*> expressions_;
    std::vector<std::string> updateColumns_;
    std::vector<size_t> viewColumns_;
    const PreparedQuery::SourceRange* viewSource_ = nullptr;
    struct ViewFilterExecution {
        const WritableViewFilter* binding;
        std::unique_ptr<PreparedQueryExecution> oldRow;
        std::unique_ptr<PreparedQueryExecution> newRow;
    };
    std::optional<WritableViewTarget> preparedView_;
    std::vector<ViewFilterExecution> viewFilters_;
    std::shared_ptr<WritableViewExpressions> viewOldExpressions_, viewNewChecks_, viewReturningExpressions_;
    size_t viewProjectionCount_ = 0;
    bool projectsComputedTarget_ = false;
    StorageEngine::SqlNewRowCheck viewRowCheck_;
    std::optional<std::vector<size_t>> inheritedColumns_;
    std::optional<size_t> inheritedAffectedRows_;
    struct InheritedTriggers {
        StorageEngine::SqlInheritedTriggerQueue queue;
        bool needOld = false, needNew = false;
        std::vector<std::map<std::string, std::string>> oldRows, newRows;
        std::shared_ptr<TriggerTransitionRelation> oldTransition, newTransition;
    };
    InheritedTriggers* inheritedTriggers_ = nullptr;

    const Column& physicalColumn(size_t ordinal) const {
        if (inheritedColumns_) return table_.cols[inheritedColumns_->at(ordinal)];
        if (!viewSource_) return table_.cols[ordinal];
        const auto physical = viewColumns_.at(ordinal);
        if (physical == computedViewColumn)
            throw DbError("XX000", "computed view column reached a physical row writer");
        return table_.cols[physical];
    }
    std::string physicalColumnName(const std::string& name) const {
        if (!viewSource_) return name;
        return physicalColumn(viewColumnOrdinal(*target_, name)).dataName;
    }

    ProjectedColumnSource::Cells projectViewInputs(const SqlRow& values, bool captureArrays = false) const {
        auto cells = std::make_shared<std::vector<ExprValue>>();
        cells->reserve(table_.cols.size());
        for (size_t i = 0; i < table_.cols.size(); ++i) {
            const auto& stored = table_.cols[i];
            const auto found = values.find(stored.dataName);
            if (found == values.end())
                throw DbError("XX000", "view projection has no bound input column: " + stored.dataName);
            cells->push_back(readPhysicalCell(stored, viewSource_->columns[i], found->second, captureArrays));
        }
        return cells;
    }

    bool matchesViewFilter(const WritableViewFilter& binding, PreparedQueryExecution& execution,
                           WritableViewExpressions* projections, const SqlRow& values,
                           ProjectedColumnSource::Cells& projectedInputs) const {
        auto row = execution.context();
        if (binding.inputProjections) {
            if (!projectedInputs) projectedInputs = projectViewInputs(values);
            projections->attach(row, binding.source->ordinal, binding.inputProjections, projectedInputs);
        } else {
            std::vector<ExprValue> cells;
            cells.reserve(binding.columns.size());
            for (size_t ordinal = 0; ordinal < binding.columns.size(); ++ordinal) {
                const auto& stored = table_.cols[binding.columns[ordinal]];
                const auto value = values.find(stored.dataName);
                if (value == values.end()) throw DbError("XX000", "view filter has no bound input column: " + stored.dataName);
                cells.push_back(readPhysicalCell(stored, binding.source->columns[ordinal], value->second));
            }
            execution.setSourceRow(row, binding.source->ordinal, std::move(cells));
        }
        const auto result = execution.evaluate(binding.condition, row);
        return !result.isNull && result.asBool();
    }

    bool matchesView(const SqlRow& values) const {
        ProjectedColumnSource::Cells inputs;
        return std::all_of(viewFilters_.begin(), viewFilters_.end(),
            [&](const auto& filter) {
                return matchesViewFilter(*filter.binding, *filter.oldRow, viewOldExpressions_.get(), values, inputs);
            });
    }

    ExprValue readPhysicalCell(const Column& stored, const QueryOutputColumn& declared,
                              const SqlCell& value, bool captureArray = false) const {
        ExprValue cell(declared.type, value.value_or(""), !value);
        if (stored.generatedKind != 'v' && stored_regtype_detail::columnType(stored.dataType)) {
            const auto catalog = regtype_detail::metadata(g_engine, session_.currentDB);
            cell = stored_regtype_detail::load(value.value_or(""), stored.isArray,
                !value, catalog, &session_, declared.typeMetadata, stored.dataType);
        }
        if (captureArray && stored.generatedKind != 'v' && stored.isArray)
            (void)compound_value_detail::decodeArrayStorageInput(cell, declared.typeMetadata);
        return cell;
    }

    static bool defaultValue(const Expr* expr) {
        const auto* literal = dynamic_cast<const LiteralExpr*>(expr);
        return literal && !literal->preparedSubquery && literal->typeName.empty() && lower(literal->value)=="default";
    }
    static bool rowIndependentPredicate(const Expr* value) {
        if(!value || value->preparedSubquery)return false;
        if(dynamic_cast<const LiteralExpr*>(value))return true;
        if(const auto* parameter=dynamic_cast<const ParameterExpr*>(value))
            return parameter->origin==ParameterOrigin::StatementInput;
        if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(value))return rowIndependentPredicate(unary->operand.get());
        if(const auto* cast=dynamic_cast<const CastExpr*>(value))return rowIndependentPredicate(cast->operand.get());
        if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(value))
            return rowIndependentPredicate(binary->left.get()) && rowIndependentPredicate(binary->right.get());
        if(const auto* conditional=dynamic_cast<const CaseExpr*>(value)) {
            if(conditional->switchExpr && !rowIndependentPredicate(conditional->switchExpr.get()))return false;
            if(conditional->elseExpr && !rowIndependentPredicate(conditional->elseExpr.get()))return false;
            for(const auto& arm:conditional->whenClauses)
                if(!rowIndependentPredicate(arm.first.get()) || !rowIndependentPredicate(arm.second.get()))return false;
            return true;
        }
        // Functions and child queries are never executed as a preparation
        // shortcut, even when metadata calls them immutable/stable.
        return false;
    }
    void expression(Expr* value) {
        if(value && !isStarProjection(value) && !defaultValue(value)) expressions_.push_back(value);
    }
    void predicate(Expr* value) {
        if(!value)return;
        const auto type=ExprHelper::canonicalResultTypeName(ExprHelper::inferParsedResultType(value,{},session_.currentDB,&g_engine));
        const auto* literal=dynamic_cast<const LiteralExpr*>(value);
        const bool contextual=literal && !literal->preparedSubquery && literal->typeName.empty() &&
            (lower(literal->value)=="null" || (!literal->value.empty() && literal->value.front()=='\''));
        if(type!="boolean" && !contextual)throw DbError("42804","argument of WHERE must be type boolean");
        expression(value);
        if(contextual && lower(literal->value)!="null") {
            // Pure boolean input conversion only; no function/source folding.
            CastExpr cast;cast.typeName="boolean";cast.operand=std::make_unique<LiteralExpr>(*literal);
            ExprEvaluator evaluator;(void)evaluator.eval(&cast,RowContext{});
        }
    }
    RowContext context(const SqlRow& values,const RowContext* source=nullptr,
                       bool captureReturningArrays=false,
                       const StorageEngine::OwningSqlRow* generated=nullptr,bool present=true,
                       const std::set<std::string>* columnDemand=nullptr) const {
        auto row=source?*source:execution_->context();
        if (projectsComputedTarget_) {
            viewOldExpressions_->attach(row, target_->ordinal, viewProjectionCount_, projectViewInputs(values));
            return row;
        }
        std::vector<ExprValue> cells;
        for(const auto& column:target_->columns) {
            if(target_->generatedRelation && execution_->generatedSourceRead(target_->ordinal,cells.size())){cells.emplace_back();continue;}
            const auto position=cells.size();
            const auto& stored=physicalColumn(position);
            const auto found=values.find(stored.dataName);
            if (found==values.end() && columnDemand && !columnDemand->count(stored.dataName)) {
                cells.emplace_back(column.type, std::string{}, true);
                continue;
            }
            if(found==values.end())throw DbError("XX000","DML row has no bound target column: "+column.name);
            cells.push_back(readPhysicalCell(stored, column, found->second, captureReturningArrays));
        }
        if(generated)for(size_t i=0;i<target_->columns.size();++i) {
            const auto actual=generated->find(physicalColumn(i).dataName);
            if(actual!=generated->end() && compatibleGeneratedDatum(actual->second,target_->columns[i].type))
                cells.at(i)=actual->second;
        }
        execution_->setSourceInputs(row,target_->ordinal,cells,present);return row;
    }
    static bool returningStar(const Expr* value) {
        const auto* column=dynamic_cast<const ColumnRefExpr*>(value);
        return isStarProjection(value) || (column && column->isWildcard);
    }
    RowContext returningContext(const ReturningRowImage& image,const RowContext* source=nullptr,
                                const std::set<std::string>* columnDemand=nullptr) const {
        const bool captureArrays=typedResultCaptureRequested();
        if (viewReturningExpressions_) {
            auto row = source ? *source : execution_->context();
            ProjectedColumnSource::Cells oldCells, newCells;
            const auto attach = [&](size_t ordinal, ReturningProjection::Source version) {
                if (version == ReturningProjection::Source::Default) version = image.defaultSource;
                if (!returningSourcePresent(image, version)) {
                    execution_->copySourceInputs(row, ordinal, nullptr);
                    return;
                }
                auto& cells = version == ReturningProjection::Source::Old ? oldCells : newCells;
                if (!cells) cells = projectViewInputs(returningSourceRow(image, version), captureArrays);
                viewReturningExpressions_->attach(row, ordinal, viewProjectionCount_, cells);
            };
            attach(target_->ordinal, ReturningProjection::Source::Default);
            for (const auto& channel : transitionSources_) attach(channel.first->ordinal, channel.second);
            return row;
        }
        auto row=context(returningSourceRow(image,ReturningProjection::Source::Default),source,captureArrays,
            returningGeneratedValues(image,ReturningProjection::Source::Default),
            returningSourcePresent(image,ReturningProjection::Source::Default),columnDemand);
        for(const auto& channel:transitionSources_) {
            const auto& source=*channel.first;
            const auto& values=returningSourceRow(image,channel.second);
            std::vector<ExprValue> cells;
            for(const auto& column:source.columns) {
                if(source.generatedRelation && execution_->generatedSourceRead(source.ordinal,cells.size())){cells.emplace_back();continue;}
                const auto& stored=physicalColumn(cells.size());
                const auto found=values.find(stored.dataName);
                if (found==values.end() && columnDemand && !columnDemand->count(stored.dataName)) {
                    cells.emplace_back(column.type, std::string{}, true);
                    continue;
                }
                // A missing row version is a whole typed NULL row (INSERT
                // OLD / DELETE NEW), not a guessed textual NULL sentinel.
                if((source.generatedRelation?returningSourcePresent(image,channel.second):!values.empty()) && found==values.end())
                    throw DbError("XX000","RETURNING image lost its bound descriptor column");
                const bool isNull=found==values.end() || !found->second;
                cells.emplace_back(column.type,isNull?std::string{}:*found->second,isNull);
                if(stored.generatedKind!='v') {
                    // OLD/NEW aliases are original stored row versions, not
                    // strings rendered by a query or a new parameter frame.
                    // Non-NULL format0 output also needs the original uint32
                    // datum and its catalog display. Missing/NULL versions
                    // keep their previous no-capture path without a lookup.
                    if((captureArrays || !isNull) && stored_regtype_detail::columnType(stored.dataType)) {
                        const auto catalog=regtype_detail::metadata(g_engine,session_.currentDB);
                        cells.back()=stored_regtype_detail::load(isNull?std::string{}:*found->second,
                            stored.isArray,isNull,catalog,&session_,column.typeMetadata,stored.dataType);
                    }
                    if(captureArrays && stored.isArray)
                        (void)compound_value_detail::decodeArrayStorageInput(cells.back(),column.typeMetadata);
                }
            }
            if(const auto* generated=returningGeneratedValues(image,channel.second))
                for(size_t i=0;i<source.columns.size();++i) {
                    const auto actual=generated->find(physicalColumn(i).dataName);
                    if(actual!=generated->end() && compatibleGeneratedDatum(actual->second,source.columns[i].type))
                        cells.at(i)=actual->second;
                }
            execution_->setSourceInputs(row,source.ordinal,cells,returningSourcePresent(image,channel.second));
        }
        return row;
    }
    bool matches(const Expr* where,const SqlRow& values,
                 const std::set<std::string>* columnDemand=nullptr) const {
        if(!matchesView(values))return false;
        if(!where)return true;
        const auto value=execution_->evaluate(where,context(values,nullptr,false,nullptr,true,columnDemand));
        return !value.isNull && value.asBool();
    }
    std::vector<std::string> integerEqualityCandidates(const Expr* where) const {
        const auto* equality=dynamic_cast<const BinaryOpExpr*>(where);
        if(!equality || equality->op!="=" || equality->preparedSubquery)return {};
        const auto* column=dynamic_cast<const ColumnRefExpr*>(equality->left.get());
        const Expr* input=equality->right.get();
        if(!column) {column=dynamic_cast<const ColumnRefExpr*>(equality->right.get());input=equality->left.get();}
        if(!column || column->preparedSubquery || !column->binding || column->binding->scopeDepth ||
            column->binding->mergedUsing || column->binding->sourceOrdinal!=target_->ordinal ||
            column->binding->columnOrdinal>=target_->columns.size() || !input || input->preparedSubquery)return {};
        if (viewSource_ && viewColumns_[column->binding->columnOrdinal] == computedViewColumn) return {};
        const auto& stored=physicalColumn(column->binding->columnOrdinal);
        const auto type=ExprHelper::canonicalResultTypeName(stored.dataType);
        if((type!="smallint" && type!="integer" && type!="bigint") || stored.isArray || stored.isUnsigned ||
            !stored.domainName.empty() || stored.generatedKind || stored.dataName.empty() ||
            !std::all_of(stored.dataName.begin(),stored.dataName.end(),[](unsigned char ch){return std::isalnum(ch) || ch=='_';}) ||
            ExprHelper::canonicalResultTypeName(column->binding->declaredType)!=type)return {};
        if(equality->comparison && (!equality->comparison->strict ||
            equality->comparison->identity!="builtin-comparison:=("+type+","+type+")"))return {};
        std::string value,inputType;
        if(const auto* literal=dynamic_cast<const LiteralExpr*>(input)) {
            value=literal->value;
            inputType=literal->typeName.empty()?ExprHelper::inferValuesResultType(value):literal->typeName;
        } else if(const auto* parameter=dynamic_cast<const ParameterExpr*>(input)) {
            if(parameter->origin!=ParameterOrigin::StatementInput || parameter->slot>=query_->parameters.size() ||
                ExprHelper::canonicalResultTypeName(parameter->declaredType)!=type)return {};
            const auto& bound=query_->parameters[parameter->slot];
            if(bound.isNull)return {};
            value=bound.value;inputType=bound.typeName;
        } else return {};
        if(ExprHelper::canonicalResultTypeName(inputType)!=type)return {};
        int64_t number=0;
        const auto parsed=std::from_chars(value.data(),value.data()+value.size(),number);
        if(parsed.ec!=std::errc{} || parsed.ptr!=value.data()+value.size() ||
            (type=="smallint" && (number<-32768 || number>32767)) ||
            (type=="integer" && (number<std::numeric_limits<int32_t>::min() || number>std::numeric_limits<int32_t>::max())))return {};
        // This is only a necessary heap predicate. The typed WHERE matcher
        // below still owns evaluation and the engine retains MVCC/RLS/SSI.
        // No expression, routine or child query is evaluated to obtain it.
        // The RHS is already bound data. Keep it distinct from a quoted
        // column whose name happens to match the number.
        return {"apicond ="+stored.dataName+" "+std::to_string(number)};
    }
    std::vector<std::string> mutationCandidates(const Expr* where,
            StorageEngine::SqlMutationCallbacks& callbacks,
            std::optional<BoundStoredRecordArrayLookup>& lookup) const {
        auto candidates = integerEqualityCandidates(where);
        // The simple equality above maps the bound ordinal through
        // physicalColumn(). Other probes use the original layout directly.
        if (!candidates.empty() || viewSource_ || inheritedColumns_) return candidates;

        candidates = boundCompositePrimaryKeyCandidates(where, table_, target_->ordinal, query_.get());
        if (!candidates.empty()) return candidates;

        const auto* root = query_->ast.get();
        const auto* with = dynamic_cast<const WithStmt*>(root);
        if (statement_ == root || (with && statement_ == with->statement.get()))
            callbacks.integerPrimaryKeyRange = preparedMutationPrimaryKeyRange(
                *query_, where, table_, target_->ordinal);
        if (!callbacks.integerPrimaryKeyRange)
            callbacks.integerHeapEquality = boundIntegerHeapEquality(where, table_, target_->ordinal);
        if (!callbacks.integerPrimaryKeyRange && !callbacks.integerHeapEquality) {
            lookup = bindStoredRecordArrayLookup(table_, where, target_->ordinal);
            if (lookup) callbacks.recordArrayLookup = &*lookup;
        }
        return {};
    }
    void setJoinedTargetPrimaryKeyProbe(const Expr* where, StorageEngine::SqlMutationCallbacks& callbacks,
                                      StorageEngine::JoinedSourceKeyProbe& sourceProbe) {
        // Keep predicates to the right of an effectful expression in their
        // original order. Virtual target inputs can also execute expressions
        // when an original row is decoded for the join.
        if (std::any_of(table_.cols.begin(), table_.cols.end(),
                       [](const Column& column) { return column.generatedKind == 'v'; })) return;
        // Removing earlier targets must leave source evaluation ahead of all
        // joined WHERE and SET effects. The built-in readers fill their cache
        // on the first read, including any errors from later source rows.
        if (!viewSource_ && !inheritedColumns_ && source_.materializesOnFirstRead) {
            auto conditions = boundCompositePrimaryKeyCandidates(where, table_, target_->ordinal, query_.get());
            if (!conditions.empty()) {
                callbacks.targetPrimaryKeyProbe = std::move(conditions);
                callbacks.materializeJoinedSource = [this] {
                    RowContext source;
                    source_.read(0, source);
                };
                return;
            }
            auto readKey = composite_key_lookup::boundMutationSourceKey(
                table_, where, target_->ordinal, *query_, source_.occurrences);
            if (readKey) {
                callbacks.joinedSourceKeyProbe = &sourceProbe;
                sourceProbe.visit = [this, readKey = std::move(readKey)](
                        const StorageEngine::JoinedSourceKeyProbe::Visitor& visit) {
                    RowContext source;
                    for (size_t i = 0; source_.read(i, source); ++i) {
                        checkForQueryInterrupt();
                        const auto values = readKey(source);
                        if (!values || !visit(i, *values)) return false;
                    }
                    return true;
                };
                return;
            }
        }
        while (const auto* binary = dynamic_cast<const BinaryOpExpr*>(where)) {
            if (binary->op != "AND" || binary->preparedSubquery) break;
            where = binary->left.get();
        }
        callbacks.targetPrimaryKeyProbe = integerEqualityCandidates(where);
    }
    DmlResult makeResult(const std::string& command, size_t count) const {
        DmlResult output;output.available=true;
        output.commandTag=command=="INSERT"?"INSERT 0 "+std::to_string(count):command+" "+std::to_string(count);
        if (returning_->empty()) {
            output.metadataOnly = true;
            output.commandOnly = true;
            return output;
        }
        const auto& descriptor=query_->statementOutputs.at(statement_);
        output.rowDescriptor=descriptor;
        // The frozen actual declaration is authoritative for this result,
        // including legacy element-atttypid array envelopes. No value/payload
        // capture or decoding is introduced on the format0 path.
        normalizeBoundReturningArrayDescriptors(output.rowDescriptor);
        if(typedResultCaptureRequested())output.typedRowDescriptor=output.rowDescriptor;
        if(typedResultCaptureRequested())output.typedRows.emplace();
        for(const auto& column:descriptor) {
            output.columns.push_back(column.name);
            output.columnTypes.push_back(column.type=="unknown"?"text":ExprHelper::canonicalResultTypeName(column.type));
        }
        return output;
    }

    void appendResult(DmlResult& output, const ReturningRowImage& image, const RowContext* source = nullptr,
                      const std::set<std::string>* columnDemand = nullptr) {
        auto row = returningContext(image, source, columnDemand);
        std::vector<ExprValue> values;
        for (const auto& item : *returning_) {
            if (returningStar(item.expr.get())) {
                for (const auto& cell : returningStarCells_.at(item.expr.get()))
                    values.push_back(execution_->readSourceColumn(row, cell.first, cell.second, item.expr.get()));
            } else values.push_back(execution_->evaluate(item.expr.get(), row));
        }
        if (values.size() != output.columns.size())
            throw DbError("XX000", "DML RETURNING width differs from prepared descriptor");
        std::vector<std::string> cells;
        std::vector<bool> nulls;
        for (const auto& value : values) {
            cells.push_back(value.value);
            nulls.push_back(value.isNull);
        }
        output.rows.push_back(std::move(cells));
        output.nulls.push_back(std::move(nulls));
        if (output.typedRows) output.typedRows->push_back(std::move(values));
    }

    DmlResult result(const std::vector<ReturningRowImage>& rows,const std::string& command,size_t count,
                     const std::vector<RowContext>* sources=nullptr,
                     const std::set<std::string>* columnDemand=nullptr) {
        if (inheritedAffectedRows_) {
            if (count > std::numeric_limits<size_t>::max() - *inheritedAffectedRows_)
                throw DbError("54000", "too many affected rows in inherited mutation");
            *inheritedAffectedRows_ += count;
        }
        auto output = makeResult(command, count);
        if (returning_->empty()) return output;
        if (sources && sources->size() != rows.size())
            throw DbError("XX000", "mutation images lost their physical source provenance");
        for (size_t i = 0; i < rows.size(); ++i)
            appendResult(output, rows[i], sources ? &sources->at(i) : nullptr, columnDemand);
        return output;
    }
public:
    BoundDmlExecution(Stmt* statement,Session& session,std::shared_ptr<PreparedQuery> query,
                      PreparedDmlSourceFactory sourceFactory = {},
                      PreparedChildCursorFactory childCursorFactory = {},
                      bool planRootConstants = false,bool deferWriteChecks = false,
                      std::function<PreparedDmlSourceFactory(std::weak_ptr<PreparedQueryExecution>)> sources = {},
                      const WritableViewTarget* view = nullptr)
        :statement_(statement),session_(session),query_(std::move(query)),
         execution_(std::make_shared<PreparedQueryExecution>(query_,&g_engine,session.currentDB)) {
        if(sources)sourceFactory=sources(execution_);
        ownsChildCursors_=static_cast<bool>(childCursorFactory);
        execution_->setChildCursorFactory(std::move(childCursorFactory));
        for(const auto& range:query_->sourceRanges)if(range.owner==statement_ && !range.source && !range.mergedUsing && !range.relationName.empty()) {
            if(target_)throw DbError("XX000","prepared DML has multiple target occurrences");
            target_=&range;
        }
        if(!target_ || target_->cteStatement || target_->relationName.empty())
            throw DbError("XX000","prepared DML has no physical target identity");
        if (!view && target_->viewQuery) {
            const auto event = viewWriteEvent(*statement_);
            if (event.empty()) throw DbError("0A000", "prepared statement cannot write to a view");
            preparedView_ = writableViewTarget(
                session_, *target_, viewStorageName(*target_), *statement_, *query_, true);
            view = &*preparedView_;
        }
        const auto& storedSource = view ? *view->source : *target_;
        const auto& name=storedSource.relationName;
        const bool temporary=storedSource.relationSchema==sessionTempSchemaName(session_) || storedSource.relationSchema=="pg_temp";
        physical_=temporary?tempTablePrefix(session_,name):storedSource.relationSchema=="public"?name:storedSource.relationSchema+"__"+name;
        if(temporary)g_engine.noteTemporaryRelationAccess(session_.currentDB,physical_);
        if(!deferWriteChecks && g_engine.isReadOnly() && !temporary)
            throw DbError("25006","cannot execute DML in a read-only transaction");
        rejectPreparedMaterializedTarget(statement_,session_,query_);
        table_=g_engine.getTableSchema(session_.currentDB,physical_);
        if (table_.tablename != physical_ || table_.len() != storedSource.columns.size())
            throw DbError("0A000", "prepared DML target requires additional view/virtual lowering");
        for(size_t i=0;i<table_.len();++i)if(table_.cols[i].dataName!=storedSource.columns[i].name)
            throw DbError("XX000","physical DML target differs from its prepared descriptor");
        if (view) {
            viewSource_ = view->source;
            viewColumns_ = view->columns;
            if (viewColumns_.size() != target_->columns.size())
                throw DbError("XX000", "view output width differs from its write projection");
            bool needsCheck = false;
            const bool insert = dynamic_cast<const InsertStmt*>(statement_) != nullptr;
            viewProjectionCount_ = view->projections.size();
            projectsComputedTarget_ = std::find(viewColumns_.begin(), viewColumns_.end(),
                computedViewColumn) != viewColumns_.end();
            if (!insert && viewProjectionCount_)
                viewOldExpressions_ = std::make_shared<WritableViewExpressions>(*view, session_.currentDB);
            const auto prepareFilter = [&](const WritableViewFilter& filter) {
                return prepareViewExpression(filter.query, session_.currentDB, filter.condition);
            };
            for (const auto& filter : view->filters) {
                if (insert && !filter.checkNewRow) continue;
                needsCheck |= filter.checkNewRow;
                if (filter.checkNewRow && filter.inputProjections && !viewNewChecks_)
                    viewNewChecks_ = std::make_shared<WritableViewExpressions>(*view, session_.currentDB);
                // Keep snapshots of subquery results separate between old
                // row qualification and the check on the new row.
                viewFilters_.push_back({&filter, insert ? nullptr : prepareFilter(filter),
                                             filter.checkNewRow ? prepareFilter(filter) : nullptr});
            }
            if (needsCheck) {
                if (table_.partitionType != TableSchema::PartitionType::None)
                    throw DbError("0A000", "view CHECK OPTION on partitioned tables requires additional rewriting");
                viewRowCheck_ = [this](const SqlRow& values) {
                    ProjectedColumnSource::Cells inputs;
                    for (const auto& filter : viewFilters_) {
                        if (filter.newRow && !matchesViewFilter(
                                *filter.binding, *filter.newRow, viewNewChecks_.get(), values, inputs))
                            throw DbError("44000", "new row violates check option for view \"" +
                                filter.binding->viewName + "\"");
                    }
                };
            }
        }
        StorageEngine::TablePrivilege privilege;
        const ReturningOptions* options=nullptr;
        std::string returningRelation,returningAlias;
        if(auto* insert=dynamic_cast<InsertStmt*>(statement_)) {
            privilege=StorageEngine::TablePrivilege::Insert;returning_=&insert->returning;
            options=&insert->returningOptions;returningRelation=insert->tableName;
            if(!insert->conflictAction.empty())throw DbError("0A000","prepared WITH conflict action requires additional lowering");
            for(auto& values:insert->values)for(auto& value:values)expression(value.get());
            for(auto& value:insert->preparedDefaults) {
                if(value.first>=target_->columns.size() || target_->columns[value.first].generated ||
                   target_->columns[value.first].identity || !value.second)
                    throw DbError("XX000","prepared INSERT default lost its physical target role");
                expression(value.second.get());
            }
        } else if(auto* update=dynamic_cast<UpdateStmt*>(statement_)) {
            privilege=StorageEngine::TablePrivilege::Update;returning_=&update->returning;
            options=&update->returningOptions;returningRelation=update->tableName;returningAlias=update->alias;
            if(!update->whereCurrentOf.empty())throw DbError("0A000","prepared WITH UPDATE cursor requires additional lowering");
            if(update->fromClause) {
                if(!sourceFactory)throw DbError("0A000","prepared WITH UPDATE FROM requires an actual source provider");
                source_=sourceFactory(statement_,update->fromClause.get(),execution_->context());hasSource_=true;
            }
            predicate(update->whereClause.get());
            for(auto& assignment:update->setClauses) {
                if(defaultValue(assignment.second.get()))throw DbError("XX000","prepared UPDATE default was not lowered by target metadata");
                expression(assignment.second.get());
            }
        } else if(auto* remove=dynamic_cast<DeleteStmt*>(statement_)) {
            privilege=StorageEngine::TablePrivilege::Delete;returning_=&remove->returning;
            options=&remove->returningOptions;returningRelation=remove->tableName;returningAlias=remove->alias;
            if(!remove->whereCurrentOf.empty())throw DbError("0A000","prepared WITH DELETE cursor requires additional lowering");
            if(remove->usingClause) {
                if(!sourceFactory)throw DbError("0A000","prepared WITH DELETE USING requires an actual source provider");
                source_=sourceFactory(statement_,remove->usingClause.get(),execution_->context());hasSource_=true;
            }
            predicate(remove->whereClause.get());
        } else throw DbError("0A000","prepared WITH primary DML is not lowered");
        if (projectsComputedTarget_ && !returning_->empty())
            viewReturningExpressions_ = std::make_shared<WritableViewExpressions>(*view, session_.currentDB);
        const bool canWrite = temporary || (view && privilege == StorageEngine::TablePrivilege::Insert
            ? checkInsertTablePermission(session_, physical_, true)
            : checkTablePrivilege(session_, physical_, privilege, true));
        if(!canWrite)throw DbError("42501","permission denied for DML target");
        if(const auto* insert=dynamic_cast<const InsertStmt*>(statement_); insert && insert->selectSource)
            checkPreparedDmlSources(*query_, session_);
        // Resolve canonical transition names once against the prepared
        // occurrences. Runtime evaluation reads source/column ordinals only.
        const auto binding=returningBinding(*options,returningRelation,returningAlias);
        for(const auto& range:query_->sourceRanges) {
            if(range.owner!=statement_ || range.source || range.mergedUsing ||
               !range.relationName.empty() || range.cteStatement)continue;
            ReturningProjection::Source image;
            if(!binding.oldName.empty() && range.name==binding.oldName)image=ReturningProjection::Source::Old;
            else if(!binding.newName.empty() && range.name==binding.newName)image=ReturningProjection::Source::New;
            else throw DbError("XX000","prepared DML has an unknown transition occurrence");
            if(range.columns.size()!=target_->columns.size())
                throw DbError("XX000","RETURNING transition descriptor differs from its target");
            for(size_t i=0;i<range.columns.size();++i)
                if(range.columns[i].name!=target_->columns[i].name || range.columns[i].type!=target_->columns[i].type)
                    throw DbError("XX000","RETURNING transition column differs from its target");
            transitionSources_.emplace_back(&range,image);
        }
        for(const auto& item:*returning_) {
            if(!returningStar(item.expr.get())){expression(item.expr.get());continue;}
            const auto* star=dynamic_cast<const ColumnRefExpr*>(item.expr.get());
            const PreparedQuery::SourceRange* source=star?nullptr:target_;
            if(star)for(const auto& range:query_->sourceRanges)
                if(range.owner==statement_ && range.name==star->table &&
                   (star->schema.empty() || range.schema==star->schema)) {
                    if(source)throw DbError("XX000","RETURNING star has multiple prepared occurrences");
                    source=&range;
                }
            if(!source)throw DbError("XX000","RETURNING star lost its prepared occurrence");
            std::vector<std::pair<size_t,size_t>> cells;
            const auto append=[&](const PreparedQuery::SourceRange& range,bool qualified) {
                for(size_t i=0;i<range.columns.size();++i)
                    if(qualified || !range.hiddenUnqualified.count(range.columns[i].name))cells.emplace_back(range.ordinal,i);
            };
            append(*source,star!=nullptr);
            if(!star && hasSource_)for(const auto ordinal:source_.occurrences)
                append(execution_->sourceRange(ordinal),false);
            returningStarCells_.emplace(item.expr.get(),std::move(cells));
        }
        // Keep original assignments until metadata has checked every value,
        // WHERE and RETURNING expression. The AST now also preserves exact
        // duplicate spellings; canonical a and "a" are the same target even
        // on older map-backed ASTs. Never let runtime's SqlRow overwrite one.
        if(const auto* update=dynamic_cast<const UpdateStmt*>(statement_)) {
            std::set<std::string> targets;
            for(const auto& assignment:update->setClauses) {
                const auto name=physicalColumnName(identifier(assignment.first));
                if(!targets.insert(name).second)
                    throw DbError("42601","multiple assignments to column \""+name+"\"");
                updateColumns_.push_back(name);
            }
            if (view && !sessionIsAdmin(session_) && !temporary &&
                !g_engine.hasColumnPermission(session_.currentDB, physical_, effectiveSessionRole(session_),
                    privilege, std::vector<std::string>(targets.begin(), targets.end())))
                throw DbError("42501", "permission denied for view's underlying columns");
        }
        // Whole metadata/privileges/duplicate targets precede pure planning.
        // Plan this actual execution-owned carrier before callback binding
        // rewrites routine identities, then consume these same compiled roots.
        if(planRootConstants)execution_->planStatementConstants(statement_);
        for(auto* value:expressions_)execution_->prepareExpression(value);
    }
    DmlResult run(PreparedChildExecutor reader, size_t returningLimit = 0) {
        const bool temporary=target_->relationSchema==sessionTempSchemaName(session_) || target_->relationSchema=="pg_temp";
        if(g_engine.isReadOnly() && !temporary)throw DbError("25006","cannot execute DML in a read-only transaction");
        execution_->setQueryExecutor(reader);
        try {
            if(ownsChildCursors_)execution_->prepareChildCursors();
            auto output=executeTargetRelations(reader, returningLimit);
            for (const auto& filter : viewFilters_) {
                if (filter.oldRow) filter.oldRow->closeChildCursors();
                if (filter.newRow) filter.newRow->closeChildCursors();
            }
            for (const auto& projections : {viewOldExpressions_, viewNewChecks_, viewReturningExpressions_})
                if (projections) projections->close();
            execution_->closeChildCursors();
            return output;
        } catch(...) {
            const auto primary=std::current_exception();
            for (const auto& filter : viewFilters_) {
                try { if (filter.oldRow) filter.oldRow->closeChildCursors(); } catch (...) {}
                try { if (filter.newRow) filter.newRow->closeChildCursors(); } catch (...) {}
            }
            for (const auto& projections : {viewOldExpressions_, viewNewChecks_, viewReturningExpressions_})
                if (projections) try { projections->close(); } catch (...) {}
            try{execution_->closeChildCursors();}catch(...){}
            std::rethrow_exception(primary);
        }
    }
    std::weak_ptr<PreparedQueryExecution> carrier() const {return execution_;}
    void preparePlanChildren() {if(ownsChildCursors_)execution_->prepareChildCursors();}
    void closePlanChildren() {execution_->closeChildCursors();}
    void releasePlanCallbacks() {execution_->releaseQueryCallbacks();source_.read={};}
    std::vector<Operator*> planChildren() const {return execution_->childPlans();}
    std::map<std::string,std::string> planAttributes() const {
        const auto operation=dynamic_cast<const InsertStmt*>(statement_)?"Insert":
            dynamic_cast<const UpdateStmt*>(statement_)?"Update":"Delete";
        return {{"operation",operation},{"schema",target_->relationSchema},
            {"relation",target_->relationName},{"alias",target_->name}};
    }
private:
    void captureInheritedTransitions(const SqlRow& oldRow, const SqlRow& newRow) const {
        if (!inheritedTriggers_) return;
        const auto project = [&](const SqlRow& values, TriggerTransitionRelation& transition) {
            std::map<std::string, std::string> cells;
            auto row = context(values);
            auto& typed = transition.rows.emplace_back();
            typed.reserve(target_->columns.size());
            for (size_t i = 0; i < target_->columns.size(); ++i) {
                // A transition relation exposes the stored tuple, not a
                // catalog scan that would evaluate a virtual column.
                auto value = physicalColumn(i).generatedKind == 'v'
                    ? ExprValue(transition.columns[i].type, "", true)
                    : execution_->readSourceColumn(row, target_->ordinal, i);
                cells.emplace(target_->columns[i].name, value.isNull ? structuredNullValue() : value.value);
                typed.push_back(std::move(value));
            }
            return cells;
        };
        if (inheritedTriggers_->oldTransition)
            inheritedTriggers_->oldRows.push_back(project(oldRow, *inheritedTriggers_->oldTransition));
        if (inheritedTriggers_->newTransition)
            inheritedTriggers_->newRows.push_back(project(newRow, *inheritedTriggers_->newTransition));
    }

    bool needsInheritedTransitions() const {
        return inheritedTriggers_ && (inheritedTriggers_->needOld || inheritedTriggers_->needNew);
    }

    static void fireInheritedTrigger(std::string action, StorageEngine::TriggerCtx context) {
        struct RestoreContext {
            StorageEngine::TriggerCtx prior;
            ~RestoreContext() { g_engine.setExecFunctionCtx(std::move(prior)); }
        } restore{std::move(g_engine.getExecFunctionCtxMut())};
        g_engine.setExecFunctionCtx(std::move(context));
        if (g_engine.executeTriggerAction(action))
            throw DbError("58030", "inherited mutation trigger failed");
    }

    static void fireInheritedStatementTriggers(const std::vector<StorageEngine::Trigger>& triggers,
            const std::string& timing, const std::string& command, const InheritedTriggers& rows) {
        for (const auto& trigger : triggers) {
            if (trigger.timing != timing) continue;
            checkForQueryInterrupt();
            if (!trigger.whenCondition.empty() &&
                !g_engine.evaluateWhenCondition(trigger.whenCondition, {}, {})) continue;
            StorageEngine::TriggerCtx ctx;
            ctx.vars = {{"tg_name", trigger.name}, {"tg_when", timing}, {"tg_op", command},
                        {"tg_relname", trigger.tableName}, {"tg_level", "STATEMENT"}};
            for (const auto& alias : trigger.transitions) {
                if (alias.rfind("old ", 0) == 0) {
                    const auto name = identifier(alias.substr(4));
                    ctx.transitionRows.emplace(name, rows.oldRows);
                    if (rows.oldTransition) ctx.namedTransitionRows.emplace(name, rows.oldTransition);
                }
                if (alias.rfind("new ", 0) == 0) {
                    const auto name = identifier(alias.substr(4));
                    ctx.transitionRows.emplace(name, rows.newRows);
                    if (rows.newTransition) ctx.namedTransitionRows.emplace(name, rows.newTransition);
                }
            }
            std::string action = trigger.action;
            for (const auto& [name, value] : ctx.vars)
                for (size_t pos = 0; (pos = action.find(name, pos)) != std::string::npos; pos += value.size())
                    action.replace(pos, name.size(), value);
            fireInheritedTrigger(std::move(action), std::move(ctx));
        }
    }

    DmlResult executeTargetRelations(const PreparedChildExecutor& reader, size_t returningLimit) {
        const auto* update = dynamic_cast<const UpdateStmt*>(statement_);
        const auto* deletion = dynamic_cast<const DeleteStmt*>(statement_);
        if ((!update && !deletion) || (update && update->only) || (deletion && deletion->only) ||
            viewSource_ || table_.partitionType != TableSchema::PartitionType::None)
            return executeRows(reader, returningLimit);

        const auto& database = session_.currentDB;
        const auto children = inheritedTableDescendants(g_engine, database, physical_);
        if (children.empty()) return executeRows(reader, returningLimit);
        if (!g_engine.inTransaction() || g_engine.transactionDatabase() != database)
            throw DbError("XX000", "inherited mutation requires a statement transaction");
        const auto parentName = physical_;
        std::vector<uint64_t> identities;
        identities.reserve(children.size());
        for (const auto& name : children) {
            const auto child = g_engine.getTableSchema(database, name);
            if (child.tablename != name)
                throw DbError("40001", "inherited mutation target disappeared: " + name);
            identities.push_back(child.physicalRelationId);
        }

        // Lock before the first write and preserve the existing statement
        // transaction. A shared descendant is present once in children.
        InheritedMutationLocks locks(database);
        locks.acquire(parentName, children);
        if (inheritedTableDescendants(g_engine, database, parentName) != children)
            throw DbError("40001", "inheritance links changed while locking mutation targets");
        const auto parent = g_engine.getTableSchema(database, parentName);
        if (parent.tablename != parentName || parent.physicalRelationId != table_.physicalRelationId ||
            parent.len() != table_.len())
            throw DbError("40001", "inherited mutation target changed");
        for (size_t i = 0; i < parent.len(); ++i)
            if (parent.cols[i].dataName != table_.cols[i].dataName ||
                !compatibleInheritedWriteField(parent.cols[i], table_.cols[i]))
                throw DbError("40001", "inherited mutation columns changed while locking");

        struct ChildTarget {
            TableSchema schema;
            std::vector<size_t> columns;
        };
        std::vector<ChildTarget> targets;
        targets.reserve(children.size());
        for (size_t i = 0; i < children.size(); ++i) {
            auto schema = g_engine.getTableSchema(database, children[i]);
            if (schema.tablename != children[i] || schema.physicalRelationId != identities[i])
                throw DbError("40001", "inherited mutation target changed: " + children[i]);
            if (schema.partitionType != TableSchema::PartitionType::None)
                throw DbError("0A000", "inherited mutation target cannot be a partition root");
            std::map<std::string, size_t> byName;
            for (size_t j = 0; j < schema.len(); ++j) byName.emplace(schema.cols[j].dataName, j);
            std::vector<size_t> mapping;
            mapping.reserve(parent.len());
            for (const auto& column : parent.cols) {
                const auto position = byName.find(column.dataName);
                if (position == byName.end() ||
                    !compatibleInheritedWriteField(column, schema.cols[position->second]))
                    throw DbError("42804", "incompatible inherited column " + column.dataName);
                mapping.push_back(position->second);
            }
            targets.push_back({std::move(schema), std::move(mapping)});
        }

        const std::string command = update ? "UPDATE" : "DELETE";
        const std::string event = update ? "update" : "delete";
        std::vector<StorageEngine::Trigger> parentTriggers;
        if (!g_engine.tryGetAllTriggers(database, parentTriggers))
            throw DbError("XX001", "could not read inherited mutation triggers");
        const bool parentRowNeedsOld = deletion && std::any_of(parentTriggers.begin(), parentTriggers.end(),
            [&](const auto& trigger) {
                return trigger.tableName == parentName && trigger.event == "delete" && trigger.enabled &&
                    trigger.forEachRow && trigger.timing == "after" &&
                    std::any_of(trigger.transitions.begin(), trigger.transitions.end(),
                        [](const auto& alias) { return alias.rfind("old ", 0) == 0; });
            });
        parentTriggers.erase(std::remove_if(parentTriggers.begin(), parentTriggers.end(),
            [&](const auto& trigger) {
                return trigger.tableName != parentName || trigger.event != event || !trigger.enabled || trigger.forEachRow;
            }), parentTriggers.end());
        std::sort(parentTriggers.begin(), parentTriggers.end(),
                  [](const auto& a, const auto& b) { return a.name < b.name; });
        InheritedTriggers triggerRows;
        triggerRows.needOld = parentRowNeedsOld;
        for (const auto& trigger : parentTriggers) {
            if (trigger.timing != "after") continue;
            for (const auto& alias : trigger.transitions) {
                triggerRows.needOld |= alias.rfind("old ", 0) == 0;
                triggerRows.needNew |= update && alias.rfind("new ", 0) == 0;
            }
        }
        const auto makeTransition = [&] {
            auto input = std::make_shared<TriggerTransitionRelation>();
            input->columns = target_->columns;
            for (auto& column : input->columns) {
                column.physicalRelationOid = 0;
                column.physicalAttributeNumber = 0;
                column.identity = 0;
                column.generated = false;
            }
            return input;
        };
        if (triggerRows.needOld) triggerRows.oldTransition = makeTransition();
        if (triggerRows.needNew) triggerRows.newTransition = makeTransition();
        struct RestoreTriggers {
            InheritedTriggers*& owner;
            ~RestoreTriggers() { owner = nullptr; }
        } restoreTriggers{inheritedTriggers_};
        inheritedTriggers_ = &triggerRows;
        fireInheritedStatementTriggers(parentTriggers, "before", command, triggerRows);

        inheritedAffectedRows_ = 0;
        auto output = executeRows(reader);
        struct RestoreTarget {
            BoundDmlExecution& plan;
            TableSchema schema;
            std::string name;
            ~RestoreTarget() {
                plan.table_ = std::move(schema);
                plan.physical_ = std::move(name);
                plan.inheritedColumns_.reset();
                plan.inheritedAffectedRows_.reset();
            }
        } restore{*this, std::move(table_), parentName};
        const auto append = [](auto& destination, auto& source) {
            destination.insert(destination.end(), std::make_move_iterator(source.begin()),
                               std::make_move_iterator(source.end()));
        };
        for (auto& child : targets) {
            physical_ = child.schema.tablename;
            table_ = std::move(child.schema);
            inheritedColumns_ = std::move(child.columns);
            auto part = executeRows(reader);
            if (output.columns != part.columns || output.typedRows.has_value() != part.typedRows.has_value())
                throw DbError("XX000", "inherited mutation returned different result columns");
            append(output.rows, part.rows);
            append(output.nulls, part.nulls);
            if (output.typedRows) append(*output.typedRows, *part.typedRows);
        }
        for (auto& invocation : triggerRows.queue.afterRows) {
            checkForQueryInterrupt();
            for (auto& [alias, relation] : invocation.context.namedTransitionRows) {
                if (relation) continue;
                if (invocation.context.vars.at("tg_relname") != parentName)
                    throw DbError("0A000", "row triggers with transition relations are not supported on inheritance children");
                if (!triggerRows.oldTransition)
                    throw DbError("XX000", "inherited DELETE lost its transition rows");
                relation = triggerRows.oldTransition;
            }
            fireInheritedTrigger(std::move(invocation.action), std::move(invocation.context));
        }
        fireInheritedStatementTriggers(parentTriggers, "after", command, triggerRows);
        output.commandTag = command + ' ' + std::to_string(*inheritedAffectedRows_);
        return output;
    }

    DmlResult executeRows(const PreparedChildExecutor& reader, size_t returningLimit = 0) {
        if (const auto* update = dynamic_cast<const UpdateStmt*>(statement_);
            update && update->only && table_.partitionType != TableSchema::PartitionType::None) {
            return result({}, "UPDATE", 0);
        }
        if (const auto* remove = dynamic_cast<const DeleteStmt*>(statement_);
            remove && remove->only && table_.partitionType != TableSchema::PartitionType::None) {
            // ONLY addresses the partitioned root, which owns no rows.
            return result({}, "DELETE", 0);
        }
        CapturedVirtualRows virtualRows(table_,!returning_->empty());
        if(auto* insert=dynamic_cast<InsertStmt*>(statement_)) {
            std::vector<std::string> columns;
            const size_t supplied = viewSource_ ? suppliedInsertColumns(*insert, *query_) : target_->columns.size();
            if(insert->columns.empty())for(size_t i=0;i<supplied;++i)columns.push_back(physicalColumn(i).dataName);
            else for(const auto& column:insert->columns)columns.push_back(physicalColumnName(identifier(column)));
            if (viewSource_) {
                if (!insert->defaultValues) {
                    const std::set<std::string> distinct(columns.begin(), columns.begin() + supplied);
                    if (distinct.size() != supplied)
                        throw DbError("42701", "multiple view columns assign the same underlying column");
                }
                if (!sessionIsAdmin(session_) && !g_engine.hasColumnPermission(
                        session_.currentDB, physical_, effectiveSessionRole(session_),
                        StorageEngine::TablePrivilege::Insert, columns))
                    throw DbError("42501", "permission denied for view's underlying columns");
            }
            StorageEngine::IdentityOverride override=StorageEngine::IdentityOverride::None;
            if(lower(insert->override_)=="system")override=StorageEngine::IdentityOverride::System;
            if(lower(insert->override_)=="user")override=StorageEngine::IdentityOverride::User;
            std::vector<SqlRow> images;size_t count=0;
            StorageEngine::InsertBatchSchema batchSchema;
            // Plain bound INSERT (for example in a stored routine) uses the
            // same statement-local trigger owner as the ordinary SQL entry.
            // This does not change the source plan, its open/close lifetime,
            // or view and partition writes.
            const bool ownTriggers = !viewSource_ && table_.partitionType == TableSchema::PartitionType::None &&
                g_engine.inTransaction() && g_engine.transactionDatabase() == session_.currentDB;
            if (ownTriggers) g_engine.beginInsertStatementTriggers(session_.currentDB, table_, batchSchema);
            const auto write=[&](SqlRow row) {
                for(const auto& value:insert->preparedDefaults) {
                    const auto& column=physicalColumn(value.first).dataName;
                    if(row.find(column)!=row.end())continue;
                    const auto cell=execution_->evaluate(value.second.get(),execution_->context());
                    row[column]=cell.isNull?SqlCell{}:SqlCell{stored_regtype_detail::storageText(cell)};
                }
                const auto status=g_engine.insertRow(session_.currentDB,physical_,row,returning_->empty()?nullptr:&images,
                    override,virtualRows.output(),true,nullptr,nullptr,nullptr,
                    viewRowCheck_ ? &viewRowCheck_ : nullptr, &batchSchema);
                if (status == DBStatus::DUPLICATE_KEY && !viewSource_)
                    raiseInsertConflict(session_, insert->tableName, physical_, table_, batchSchema);
                if(status!=DBStatus::OK)throw DbError(sqlstateForDBStatus(status),"WITH INSERT failed");
                if (!batchSchema.rowSuppressed()) ++count;
            };
            if(insert->defaultValues)write({});
            for(const auto& expressions:insert->values) {
                SqlRow row;
                for(size_t i=0;i<expressions.size();++i) {
                    if(defaultValue(expressions[i].get()))continue;
                    const auto value=execution_->evaluate(expressions[i].get(),execution_->context());
                    row[columns.at(i)]=value.isNull?SqlCell{}:SqlCell{stored_regtype_detail::storageText(value)};
                }
                write(row);
            }
            if(insert->selectSource) {
                // INSERT SELECT retains the full-row source contract; SQL
                // scalar/quantified value children use the paired cursor.
                const auto rows=reader(insert->selectSource.get(),execution_->context(),0);
                for(const auto& values:rows) {
                    if(values.size()>columns.size())throw DbError("XX000","INSERT SELECT lost its prepared width");
                    SqlRow row;
                    for(size_t i=0;i<values.size();++i)row[columns[i]]=values[i].isNull?SqlCell{}:SqlCell{stored_regtype_detail::storageText(values[i])};
                    write(row);
                }
            }
            auto output = result(insertedReturningImages(images,&virtualRows),"INSERT",count);
            if (ownTriggers) g_engine.finishInsertStatementTriggers(batchSchema);
            return output;
        }
        std::vector<SqlRow> images;size_t count=0;
        if(hasSource_) {
            if(!source_.read)throw DbError("XX000","prepared mutation source has no reader");
            struct Match {
                RowContext row;
                SqlRow updates;
            };
            std::map<int64_t,Match> chosen;
            std::vector<size_t> alternatives;
            std::optional<int64_t> originalTarget;
            std::vector<ReturningRowImage> changes;
            std::vector<RowContext> provenance;
            auto* update=dynamic_cast<UpdateStmt*>(statement_);
            auto* remove=dynamic_cast<DeleteStmt*>(statement_);
            const Expr* where=update?update->whereClause.get():remove->whereClause.get();
            const bool oneTimeQualification=where && rowIndependentPredicate(where);
            const auto qualifies = [&](const RowContext& row) {
                if (!where || oneTimeQualification) return true;
                const auto condition = execution_->evaluate(where, row);
                return !condition.isNull && condition.asBool();
            };
            const auto assignments = [&](const RowContext& row) {
                SqlRow values;
                if (update) for (size_t i = 0; i < updateColumns_.size(); ++i) {
                    const auto value = execution_->evaluate(update->setClauses[i].second.get(), row);
                    values[updateColumns_[i]] = value.isNull
                        ? SqlCell{} : SqlCell{stored_regtype_detail::storageText(value)};
                }
                return values;
            };
            StorageEngine::SqlMutationCallbacks callbacks;
            callbacks.checkNewRow = viewRowCheck_;
            if (inheritedTriggers_) callbacks.inheritedTriggerQueue = &inheritedTriggers_->queue;
            StorageEngine::JoinedSourceKeyProbe sourceProbe;
            setJoinedTargetPrimaryKeyProbe(where, callbacks, sourceProbe);
            callbacks.matches=[&](int64_t rid,const SqlRow& old) {
                if(!matchesView(old))return false;
                originalTarget = rid;
                alternatives.clear();
                if(oneTimeQualification) {
                    const auto value=execution_->evaluate(where,context(old));
                    if(value.isNull || !value.asBool())return false;
                }
                Match* match = nullptr;
                RowContext source;
                const auto found = sourceProbe.sourceOrdinals.find(rid);
                const auto* ordinals = found == sourceProbe.sourceOrdinals.end() ? nullptr : &found->second;
                for (size_t pos = 0; !ordinals || pos < ordinals->size(); ++pos) {
                    const size_t i = ordinals ? (*ordinals)[pos] : pos;
                    if (!source_.read(i, source)) {
                        if (ordinals) throw DbError("XX000", "mutation lost an indexed source occurrence");
                        break;
                    }
                    auto row=context(old,&source);
                    if (!qualifies(row)) continue;
                    auto values = assignments(row);
                    // Multiple eligible join tuples still evaluate their
                    // projections/errors. The executor modifies each real
                    // target RID once and retains one eligible row version;
                    // SQL does not specify which of those versions wins.
                    if (!match)
                        match = &chosen.emplace(rid, Match{std::move(row), std::move(values)}).first->second;
                    else
                        alternatives.push_back(i);
                }
                return match != nullptr;
            };
            callbacks.recheckJoinedTarget = [&](int64_t originalRid, int64_t lockedRid, const SqlRow& latest) {
                const auto original = chosen.find(originalRid);
                if (originalTarget != originalRid || original == chosen.end())
                    throw DbError("XX000", "mutation lost its original source match");
                auto row = context(latest, &original->second.row);
                if (!matchesView(latest)) {
                    chosen.erase(original);
                    return false;
                }
                if (!qualifies(row)) {
                    bool matched = false;
                    RowContext source;
                    // Only revisit original join results. Source ordinals
                    // refer to the same rows cached by the statement reader.
                    for (const auto index : alternatives) {
                        if (!source_.read(index, source))
                            throw DbError("XX000", "mutation lost an original source occurrence");
                        row = context(latest, &source);
                        if (qualifies(row)) {
                            matched = true;
                            break;
                        }
                    }
                    if (!matched) {
                        chosen.erase(original);
                        return false;
                    }
                }
                auto values = assignments(row);
                auto match = chosen.extract(original);
                match.key() = lockedRid;
                match.mapped() = {std::move(row), std::move(values)};
                if (!chosen.insert(std::move(match)).inserted)
                    throw DbError("XX000", "mutation found a duplicate locked target");
                return true;
            };
            callbacks.resolve=[&](int64_t rid,const SqlRow&,SqlRow& values) {
                const auto found=chosen.find(rid);
                if(found==chosen.end())throw DbError("XX000","UPDATE target lost its matched physical occurrence");
                values=found->second.updates;return true;
            };
            if(!returning_->empty() || needsInheritedTransitions())callbacks.observed=[&](int64_t rid,const SqlRow& old,const SqlRow& values) {
                captureInheritedTransitions(old, values);
                if (returning_->empty()) return;
                const auto found=chosen.find(rid);
                if(found==chosen.end())throw DbError("XX000","RETURNING target lost its matched physical occurrence");
                changes.push_back({old,values,update?ReturningProjection::Source::New:ReturningProjection::Source::Old,{}});
                changes.back().oldPresent=true;changes.back().newPresent=update;
                provenance.push_back(found->second.row);
            };
            const auto status=update
                ?g_engine.updateRows(session_.currentDB,physical_,{}, {},nullptr,{}, {},&count,nullptr,&callbacks,virtualRows.output())
                :g_engine.removeRows(session_.currentDB,physical_,{},nullptr,{},&count,&callbacks,virtualRows.output(),true);
            if(status!=DBStatus::OK)throw NativeMutationStatusError(status);
            for(size_t i=0;i<changes.size();++i)
                changes[i].generated=virtualRows.get(i,changes.size());
            return result(changes,update?"UPDATE":"DELETE",count,&provenance);
        }
        StorageEngine::SqlMutationCallbacks callbacks;
        callbacks.recheckOnConcurrentUpdate = true;
        callbacks.checkNewRow = viewRowCheck_;
        std::optional<BoundStoredRecordArrayLookup> recordArrayLookup;
        if (inheritedTriggers_) callbacks.inheritedTriggerQueue = &inheritedTriggers_->queue;
        if (needsInheritedTransitions())
            callbacks.observed = [&](int64_t, const SqlRow& old, const SqlRow& values) {
                captureInheritedTransitions(old, values);
            };
        if(auto* update=dynamic_cast<UpdateStmt*>(statement_)) {
            if (!viewSource_ && !inheritedColumns_ && !needsInheritedTransitions())
                callbacks.updateColumnDemand = updateColumnDemand(*update, table_);
            const auto* columnDemand = callbacks.updateColumnDemand ? &*callbacks.updateColumnDemand : nullptr;
            std::vector<StorageEngine::UpdateRowImage> changes;
            StorageEngine::SqlUpdateMatcher matcher;
            if (update->whereClause || !viewFilters_.empty()) {
                matcher = [&](const SqlRow& old) { return matches(update->whereClause.get(), old, columnDemand); };
            }
            const auto resolver=[&](const SqlRow& old,SqlRow& values) {
                const auto row=context(old,nullptr,false,nullptr,true,columnDemand);
                for(size_t i = 0; i < updateColumns_.size(); ++i) {
                    const auto value=execution_->evaluate(update->setClauses[i].second.get(),row);
                    values[updateColumns_[i]]=value.isNull?SqlCell{}:SqlCell{stored_regtype_detail::storageText(value)};
                }
                return true;
            };
            const auto candidates = mutationCandidates(update->whereClause.get(), callbacks, recordArrayLookup);
            const auto status=g_engine.updateRows(session_.currentDB,physical_,{}, candidates,returning_->empty()?nullptr:&images,
                resolver,matcher,&count,returning_->empty()?nullptr:&changes,&callbacks,virtualRows.output(),true);
            if(status!=DBStatus::OK)throw DbError(sqlstateForDBStatus(status),"WITH UPDATE failed");
            return result(updatedReturningImages(changes,&virtualRows),"UPDATE",count,nullptr,columnDemand);
        }
        auto* remove=static_cast<DeleteStmt*>(statement_);
        StorageEngine::SqlDeleteMatcher matcher;
        if (remove->whereClause || !viewFilters_.empty()) {
            matcher = [&](const SqlRow& old) { return matches(remove->whereClause.get(), old); };
        }
        const auto candidates = mutationCandidates(remove->whereClause.get(), callbacks, recordArrayLookup);
        const bool limited = returningLimit && !returning_->empty() && !viewSource_ &&
            table_.partitionType == TableSchema::PartitionType::None && !table_.rowLevelSecurity;
        auto collected = limited ? makeResult("DELETE", 0) : DmlResult{};
        if (limited) {
            callbacks.receiveDeletedRow = [&](const SqlRow& oldRow, const StorageEngine::OwningRowImagePtr& generated) {
                const ReturningRowImage image{oldRow, {}, ReturningProjection::Source::Old, {}, generated, true, false};
                appendResult(collected, image);
                return collected.rows.size() < returningLimit;
            };
        }
        const auto status=g_engine.removeRows(session_.currentDB,physical_,candidates,
            returning_->empty() || limited ? nullptr : &images, matcher, &count, &callbacks,virtualRows.output(),true);
        if(status!=DBStatus::OK)throw DbError(sqlstateForDBStatus(status),"WITH DELETE failed");
        if (limited) {
            collected.commandTag = "DELETE " + std::to_string(count);
            return collected;
        }
        return result(deletedReturningImages(images,&virtualRows),"DELETE",count);
    }
};
} // namespace

void ScopedUniqueViolationErrors::record(const std::string& database, const TableSchema& table,
        const std::string& constraint, const std::vector<size_t>& columns,
        const std::vector<std::string>& values, const DeferredWriter* writer) noexcept {
    if (!current_) return;
    current_->error_.reset();
    try {
        std::vector<std::string> names;
        names.reserve(columns.size());
        for (const auto column : columns) {
            if (column >= table.cols.size()) return;
            names.push_back(table.cols[column].dataName);
        }
        recordNamed(database, table, constraint, names, values, writer);
    } catch (...) {
        // Diagnostic allocation must not interrupt status-based cleanup.
    }
}

void ScopedUniqueViolationErrors::recordNamed(const std::string& database, const TableSchema& table,
        const std::string& constraint, const std::vector<std::string>& columns,
        const std::vector<std::string>& values, const DeferredWriter* writer) noexcept {
    if (!current_) return;
    current_->error_.reset();
    auto& session = current_->session_;
    if (database != session.currentDB || constraint.empty()) return;
    try {
        const auto& physical = table.tablename;
        std::string schema = "public", logical = physical;
        const auto prefix = tempTablePrefix(session, "");
        const bool temporary = physical.rfind(prefix, 0) == 0 &&
            isTempTable(session, physical.substr(prefix.size()));
        if (temporary) {
            schema = sessionTempSchemaName(session);
            logical = physical.substr(prefix.size());
        } else if (physical.find("__") != std::string::npos) {
            // Physical names use "__" as a separator, but SQL identifiers
            // may contain it too. Accept only an actual catalog relation.
            const auto& catalog = g_engine.catalogService().get(database);
            const auto exists = [&] {
                const auto space = catalog.getNamespaceByName(schema);
                return space && catalog.getClassByName(logical, space->oid).has_value();
            };
            for (size_t pos = 0; !exists(); ++pos) {
                pos = physical.find("__", pos);
                if (pos == std::string::npos) return;
                schema = physical.substr(0, pos);
                logical = physical.substr(pos + 2);
            }
        }
        auto error = describeKeyConflict(session, table, std::move(schema), std::move(logical),
                                         temporary, constraint, columns, values, writer);
        if (error) current_->error_ = std::make_shared<UniqueViolation>(std::move(*error));
    } catch (...) {
        // If catalog or ACL lookup failed keep the original status and
        // disclose no information. Commit and COPY must still roll back.
    }
}

DmlResult executeMergeWithSources(const MergeStmt& statement, Session& session,
                                 const MergeQueryInputs& sources, size_t returningLimit) {
    DmlResult result;
    bool fallback = false;
    if (executeMerge(statement, session, fallback, &sources, &result, returningLimit))
        throw DbError("XX000", "prepared MERGE execution failed");
    return result;
}

namespace {
struct PreparedDmlSessionScope {
    Session* previous=currentSession();
    explicit PreparedDmlSessionScope(Session& session){setCurrentSession(&session);}
    ~PreparedDmlSessionScope(){setCurrentSession(previous);}
};
class MutationContextSourceOp final : public Operator {
    PreparedSourceContextsOp::Reader reader_;
    RowContext row_;
    size_t position_=0;
    bool closed_=false;
public:
    explicit MutationContextSourceOp(PreparedSourceContextsOp::Reader reader):reader_(std::move(reader)) {}
    bool open() override {
        OpenInstrument instrument(this);clearError();
        if(closed_)throw DbError("XX000","closed mutation source cannot reopen");
        position_=0;row_=RowContext{};return true;
    }
    bool next(std::string& display) override {
        NextInstrument instrument(this);
        if(closed_)throw DbError("XX000","mutation source is closed");
        if(!reader_(position_,row_))return false;
        ++position_;display.clear();instrument.emitted=true;return true;
    }
    bool lastPreparedContext(RowContext& row) const override {
        if(!position_)return false;
        row=row_;return true;
    }
    bool supportsPreparedContexts() const override {return true;}
    void close() override {closed_=true;row_=RowContext{};reader_={};}
    std::string preparedPlanNodeName() const override {return "TypedSource";}
};
// One genuine source graph supplies positions to several target candidates.
// Retain typed source contexts and real next() counters while preserving the
// original source's random-index reuse contract; no source is opened by bind.
struct MutationSourcePlan {
    OpPtr plan;
    std::vector<RowContext> rows;
    bool opened=false,complete=false,closed=false;
    bool read(size_t index,RowContext& row) {
        while(!complete && rows.size()<=index) {
            if(!opened){opened=true;if(!plan->open())throw DbError("XX000","mutation source failed to open");}
            std::string display;
            if(!plan->next(display)) {
                if(plan->hasError())throw DbError("XX000",plan->errorMessage());
                plan->close();closed=true;complete=true;opened=false;break;
            }
            RowContext value;
            if(!plan->lastPreparedContext(value))throw DbError("XX000","mutation source lost its typed context");
            rows.push_back(std::move(value));
        }
        if(index>=rows.size())return false;
        row=rows[index];return true;
    }
    void close() {
        opened=false;complete=true;rows.clear();
        if(!closed){closed=true;plan->close();}
    }
};
class PreparedDmlMutationOp final : public Operator {
    Session& session_;
    std::unique_ptr<BoundDmlExecution> execution_;
    PreparedChildExecutor reader_;
    std::vector<std::shared_ptr<MutationSourcePlan>> sources_;
    DmlResult result_;
    std::function<void()> finishStatement_;
    std::function<std::vector<std::shared_ptr<Operator>>()> extraChildren_;
    std::vector<std::shared_ptr<Operator>> retainedChildren_;
    bool ownsAtomicUnit_;
    size_t position_=0;
    bool opened_=false,executed_=false,closed_=false;
public:
    PreparedDmlMutationOp(Stmt* statement,Session& session,std::shared_ptr<PreparedQuery> query,
        PreparedChildExecutor reader,PreparedDmlSourceFactory sourceFactory,
        PreparedChildCursorFactory cursorFactory,bool rootPlanning,bool atomic,
        PreparedDmlPlanHooks hooks)
        :session_(session),reader_(std::move(reader)),finishStatement_(std::move(hooks.finishStatement)),
         extraChildren_(std::move(hooks.extraChildren)),ownsAtomicUnit_(atomic) {
        const auto wrapSource=[this](PreparedDmlSourceFactory suppliedFactory) {
            if(!suppliedFactory)return PreparedDmlSourceFactory{};
            return PreparedDmlSourceFactory([this,suppliedFactory](const Stmt* owner,const FromItem* source,const RowContext& outer) {
            auto supplied=suppliedFactory(owner,source,outer);
            auto state=std::make_shared<MutationSourcePlan>();
            state->plan=std::make_unique<MutationContextSourceOp>(std::move(supplied.read));
            sources_.push_back(state);
            supplied.read=[state](size_t index,RowContext& row){return state->read(index,row);};
            return supplied;
            });
        };
        std::function<PreparedDmlSourceFactory(std::weak_ptr<PreparedQueryExecution>)> sourceOwner;
        if(hooks.sources)sourceOwner=[wrapSource,factory=std::move(hooks.sources)](std::weak_ptr<PreparedQueryExecution> owner){
            return wrapSource(factory(std::move(owner)));
        };
        execution_=std::make_unique<BoundDmlExecution>(statement,session,std::move(query),
            wrapSource(std::move(sourceFactory)),std::move(cursorFactory),rootPlanning,true,std::move(sourceOwner));
        if(hooks.reader)reader_=hooks.reader(execution_->carrier());
        execution_->preparePlanChildren();
    }
    ~PreparedDmlMutationOp() override {try{close();}catch(...) {}}
    bool open() override {
        OpenInstrument instrument(this);clearError();
        if(opened_ || executed_ || closed_)throw DbError("XX000","a mutation plan cannot execute twice");
        opened_=true;return true;
    }
    bool next(std::string& row) override {
        NextInstrument instrument(this);
        PreparedDmlSessionScope sessionScope(session_);
        if(!opened_ || closed_)throw DbError("XX000","mutation plan is not open");
        if(!executed_) {
            // Mark before executing: an exception/retry cannot repeat effects.
            executed_=true;
            const auto command=[&] {
                auto result=execution_->run(reader_);
                if(finishStatement_)finishStatement_();
                return result;
            };
            result_=ownsAtomicUnit_?executeAtomicDmlUnit(session_,command):command();
        }
        if(position_>=result_.rows.size())return false;
        row.clear();
        for(size_t i=0;i<result_.rows[position_].size();++i)
            row+=result_.nulls[position_][i]?"NULL ":result_.rows[position_][i]+" ";
        ++position_;instrument.emitted=true;return true;
    }
    bool supportsStructuredRows() const override {return true;}
    bool lastStructuredRow(std::vector<std::string>& cells,std::vector<bool>& nulls) const override {
        if(!position_)return false;
        cells=result_.rows.at(position_-1);nulls=result_.nulls.at(position_-1);return true;
    }
    bool lastStructuredValues(std::vector<ExprValue>& cells) const override {
        if(!position_)return false;
        cells.clear();const auto& row=result_.rows.at(position_-1);
        for(size_t i=0;i<row.size();++i)cells.emplace_back(result_.columnTypes.at(i),row[i],result_.nulls.at(position_-1).at(i));
        return true;
    }
    bool lastColumnIsNull(size_t ordinal) const override {
        return position_ && result_.nulls.at(position_-1).at(ordinal);
    }
    void close() override {
        if(closed_)return;
        closed_=true;opened_=false;std::exception_ptr failure;
        try{if(extraChildren_)retainedChildren_=extraChildren_();}catch(...){failure=std::current_exception();}
        extraChildren_={};reader_={};finishStatement_={};
        try{if(execution_)execution_->closePlanChildren();}catch(...){if(!failure)failure=std::current_exception();}
        for(auto& source:sources_)try{source->close();}catch(...){if(!failure)failure=std::current_exception();}
        for(auto& child:retainedChildren_)try{child->close();}catch(...){if(!failure)failure=std::current_exception();}
        if(execution_)execution_->releasePlanCallbacks();
        if(failure)std::rethrow_exception(failure);
    }
    std::string preparedPlanNodeName() const override {return "ModifyTable";}
    std::map<std::string,std::string> preparedPlanAttributes() const override {return execution_->planAttributes();}
    std::vector<Operator*> preparedPlanChildren() const override {
        auto plans=execution_->planChildren();
        for(const auto& source:sources_)plans.push_back(source->plan.get());
        const auto children=extraChildren_?extraChildren_():retainedChildren_;
        for(const auto& child:children)plans.push_back(child.get());
        std::set<Operator*> seen;
        plans.erase(std::remove_if(plans.begin(),plans.end(),[&](Operator* plan){return !seen.insert(plan).second;}),plans.end());
        return plans;
    }
};
} // namespace

bool view_write::targetsView(Session& session, const Stmt* statement) {
    if (session.currentDB.empty() || !statement) return false;
    const std::string* target = nullptr;
    if (const auto* insert = dynamic_cast<const InsertStmt*>(statement)) target = &insert->tableName;
    else if (const auto* update = dynamic_cast<const UpdateStmt*>(statement)) target = &update->tableName;
    else if (const auto* remove = dynamic_cast<const DeleteStmt*>(statement)) target = &remove->tableName;
    if (target) {
        CatalogManager::QualifiedName name;
        if (!CatalogManager::parseQualifiedName(*target, name, true)) return false;
        if (name.schema == "pg_temp") name.schema = activeTemporarySchema(&session);
        const auto& catalog = g_engine.catalogService().get(session.currentDB);
        auto searchPath = name.schema.empty() ? effectiveRelationSearchPath(&session) :
            std::vector<std::string>{name.schema};
        if (const auto relation = catalog.resolveRelationSnapshot(
                SQLParser::quoteIdentifier(name.name), searchPath)) {
            if (relation->relkind != 'v') return false;
            const auto space = catalog.getNamespace(relation->relnamespace);
            return space && space->nspname != "pg_catalog" && space->nspname != "information_schema";
        }
        // Older stored definitions may predate their relation catalog entry.
        bool view = false;
        bool materialized = false;
        (void)resolveTable(session, *target, true, &view, &materialized);
        return view && !materialized;
    }
    const auto writesView = [&](const auto& ctes) {
        return std::any_of(ctes.begin(), ctes.end(), [&](const auto& cte) {
            return targetsView(session, cte.query.get());
        });
    };
    if (const auto* select = dynamic_cast<const SelectStmt*>(statement))
        return writesView(select->ctes);
    if (const auto* with = dynamic_cast<const WithStmt*>(statement))
        return targetsView(session, with->statement.get()) || writesView(with->ctes);
    return false;
}

void view_write::validate(Session& session, const PreparedQuery& query) {
    for (const auto& target : query.sourceRanges) {
        if (!target.owner || target.source || target.mergedUsing || !target.viewQuery) continue;
        const auto event = viewWriteEvent(*target.owner);
        if (event.empty()) continue;
        const auto* source = &target;
        auto assigned = assignedViewColumns(target, *target.owner, query);
        while (source->viewQuery) {
            if (hasInsteadOfViewTrigger(session, viewStorageName(*source), event)) break;
            const auto& input = requireViewWriteSource(session, *source, event);
            mapViewAssignments(assigned, *source, input, event);
            source = &input;
        }
    }
}

std::unique_ptr<Operator> buildBoundDmlPlan(Stmt* statement,Session& session,
    const std::shared_ptr<PreparedQuery>& query,PreparedChildExecutor reader,
    PreparedDmlSourceFactory sourceFactory,PreparedChildCursorFactory cursorFactory,
    bool rootPlanning,bool ownsAtomicUnit,PreparedDmlPlanHooks hooks) {
    PreparedDmlSessionScope sessionScope(session);
    return std::make_unique<PreparedDmlMutationOp>(statement,session,query,std::move(reader),
        std::move(sourceFactory),std::move(cursorFactory),rootPlanning,ownsAtomicUnit,std::move(hooks));
}

void prepareBoundDml(Stmt* statement,Session& session,const std::shared_ptr<PreparedQuery>& query,
    PreparedDmlSourceFactory sourceFactory,PreparedChildCursorFactory childCursorFactory,bool planRootConstants) {
    (void)BoundDmlExecution(statement,session,query,std::move(sourceFactory),std::move(childCursorFactory),planRootConstants);
}
DmlResult executeBoundDml(Stmt* statement,Session& session,const std::shared_ptr<PreparedQuery>& query,
    PreparedChildExecutor reader,PreparedDmlSourceFactory sourceFactory,
    PreparedChildCursorFactory childCursorFactory,bool planRootConstants,size_t returningLimit) {
    return BoundDmlExecution(statement,session,query,std::move(sourceFactory),std::move(childCursorFactory),planRootConstants)
        .run(std::move(reader), returningLimit);
}
DmlResult executeAtomicDmlUnit(Session& session,const std::function<DmlResult()>& command) {
    bool ownsCommand=false;
    uint64_t transactionId=0;
    const auto finishCommand=[&] {
        if(!ownsCommand)return true;
        ownsCommand=false;
        if(!g_engine.inTransaction() || g_engine.currentTxnId()!=transactionId)return false;
        return g_engine.finishSqlCommand();
    };
    // Construct before the DML boundary: error unwind first restores/undoes
    // the statement savepoint, then closes only this native command. Never
    // touch a caller's active view or a replaced/ended transaction.
    struct CommandScope {
        const decltype(finishCommand)& finish;
        ~CommandScope(){try{(void)finish();}catch(...) {}}
    } commandScope{finishCommand};
    DmlStatementScope boundary(g_engine,session.currentDB);
    if(!boundary.ready())throw DbError("58030","WITH could not establish an atomic statement boundary");
    const auto* view=g_engine.getCurrentReadView();
    if(!view || !view->commandIdVisibility) {
        // Native APIs do not necessarily have main's beginSqlCommand owner.
        // Consume one boundary for earlier native writes before taking the
        // fixed view. There are no counter changes between CTE siblings or
        // the primary statement; ordinary server callers already own it.
        if(!g_engine.advanceSqlCommandCounter())throw DbError("54000","WITH command ID limit exceeded");
        if(!g_engine.beginSqlCommand())throw DbError("58030","WITH could not establish a command view");
        transactionId=g_engine.currentTxnId();ownsCommand=true;
    }
    auto result=command();
    if(!finishCommand())throw DbError("54000","WITH command view could not finish");
    if(!boundary.finish())throw DbError("58030","WITH transaction finish failed");
    return result;
}

static bool executeProjectedViewDml(const Stmt& statement, Session& session,
    const std::string& storageName, const std::string& sql) {
    const auto* insert = dynamic_cast<const InsertStmt*>(&statement);
    const auto* update = dynamic_cast<const UpdateStmt*>(&statement);
    const auto* remove = dynamic_cast<const DeleteStmt*>(&statement);
    const auto event = viewWriteEvent(statement);
    const bool trigger = hasInsteadOfViewTrigger(session, storageName, event);

    // Validate the caller's names against the view even when an INSTEAD OF
    // trigger owns the write. A former view column is no longer assignable.
    auto query = std::make_shared<PreparedQuery>(g_engine.prepareBoundQuery(session.currentDB, sql));
    if (trigger) return false;
    const auto target = std::find_if(query->sourceRanges.begin(), query->sourceRanges.end(),
        [&](const auto& range) { return range.owner == query->ast.get() && !range.source && range.viewQuery; });
    if (target == query->sourceRanges.end())
        throw DbError("0A000", "could not bind the view write target");

    auto projection = writableViewTarget(session, *target, storageName, *query->ast, *query);
    const auto& source = *projection.source;

    if ((insert && (!insert->conflictAction.empty() || !insert->override_.empty())) ||
        (update && (update->only || !update->whereCurrentOf.empty() ||
            std::any_of(update->setClauses.begin(), update->setClauses.end(),
                [](const auto& assignment) { return isDefaultValue(assignment.second); }))) ||
        (remove && (remove->only || !remove->whereCurrentOf.empty()))) {
        // The old relation-name substitution cannot be used once a view
        // changes projection names, ordering or row visibility.
        if (projection.filters.empty() && projection.columns.size() == source.columns.size() &&
            std::equal(projection.columns.begin(), projection.columns.end(), target->columns.begin(), target->columns.end(),
                [&](size_t ordinal, const auto& field) { return ordinal < source.columns.size() &&
                    source.columns[ordinal].name == field.name; })) return false;
        throw DbError("0A000", "this write form requires additional view rewriting");
    }

    NativeBoundDmlSources sources(session, query);
    const auto cursors = sources.cursorFactory();
    const auto read = [&](const Stmt* child, const RowContext& row, size_t limit) {
        auto cursor = cursors(child, row);
        PreparedQueryRows rows;
        try {
            std::vector<ExprValue> cells;
            while ((!limit || rows.size() < limit) && cursor->next(cells)) rows.push_back(cells);
            cursor->close();
        } catch (...) {
            try { cursor->close(); } catch (...) {}
            throw;
        }
        return rows;
    };
    auto output = executeAtomicDmlUnit(session, [&] {
        return BoundDmlExecution(query->ast.get(), session, query, sources.factory(), cursors, true,
                                 false, {}, &projection).run(read);
    });
    publishLastDmlResult(std::move(output));
    std::cout << g_lastDmlResult.commandTag << std::endl;
    printReturningRows(g_lastDmlResult);
    return true;
}

void notePreparedTemporaryObjectAccess(const std::string& sql, Session& session) {
    if (!g_engine.inTransaction()) return;
    SQLParser parser;
    const auto parsed = parser.parse(sql);
    if (!parsed.isValid()) return;
    using Names = std::set<std::string>;
    std::function<void(const Stmt*, Names)> visitStatement;
    std::function<void(const FromItem*, const Names&)> visitFrom;
    std::function<void(const Expr*, const Names&)> visitExpression;
    std::function<void(const WindowDef&, const Names&)> visitWindow;
    std::vector<std::string> searchPath;
    std::string canonical;
    if (!parseSessionSearchPath(session.searchPath, searchPath, canonical))
        searchPath = {"public"};
    const std::string temporarySchema = sessionTempSchemaName(session);
    for (auto& entry : searchPath) {
        entry = expandSessionSearchPathEntry(entry, session.username);
        if (entry == "pg_temp") entry = temporarySchema;
    }
    if (session.tempNamespaceCreated &&
        std::find(searchPath.begin(), searchPath.end(), temporarySchema) == searchPath.end()) {
        searchPath.insert(searchPath.begin(), temporarySchema);
    }
    const auto visitRelation = [&](const std::string& name, const Names& ctes) {
        CatalogManager::QualifiedName qualified;
        if (name.empty() || !CatalogManager::parseQualifiedName(name, qualified, true)) return;
        if (qualified.schema.empty() && ctes.count(qualified.name)) return;
        auto& catalog = g_engine.catalogService().get(session.currentDB);
        std::optional<PgClassRow> relation;
        if (qualified.schema == "pg_temp") {
            const auto nameSpace = catalog.getTempNamespace(session.pid);
            if (nameSpace) relation = catalog.getClassByName(qualified.name, nameSpace->oid);
        } else {
            relation = catalog.resolveRelationSnapshot(name, searchPath);
        }
        // Looking at catalog identity must not open data or reject a permanent
        // unpopulated materialized view during side-effect-free preparation.
        if (relation && relation->relpersistence == 't')
            g_engine.noteTemporaryObjectAccess(session.currentDB);
    };
    visitWindow = [&](const WindowDef& window, const Names& ctes) {
        for (const auto& expression : window.partitionBy)
            visitExpression(expression.get(), ctes);
        for (const auto& order : window.orderBy)
            visitExpression(order.first.get(), ctes);
        visitExpression(window.frameStart.get(), ctes);
        visitExpression(window.frameEnd.get(), ctes);
    };
    visitExpression = [&](const Expr* expression, const Names& ctes) {
        if (!expression) return;
        if (expression->preparedSubquery) {
            visitStatement(expression->preparedSubquery.get(), ctes);
            return;
        }
        if (const auto* literal = dynamic_cast<const LiteralExpr*>(expression)) {
            // The parser joins legacy subquery tokens into an unquoted literal.
            // Skip ordinary data before copying or tokenizing its text.
            std::string_view nested(literal->value);
            if (nested.size() >= 2 && nested.front() == '(' && nested.back() == ')') {
                nested.remove_prefix(1);
                nested.remove_suffix(1);
            }
            if (nested.empty()) return;
            const auto first = std::tolower(static_cast<unsigned char>(nested.front()));
            if (first != 's' && first != 'w' && first != 'v') return;
            const std::string sql(nested);
            const auto tokens = SQLParser::tokenize(sql);
            if (tokens.empty()) return;
            const std::string keyword = SQLParser::toLower(tokens.front());
            if (keyword != "select" && keyword != "with" && keyword != "values") return;
            const auto query = parser.parse(sql);
            if (query.isValid()) visitStatement(query.stmt.get(), ctes);
        } else if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(expression)) {
            visitExpression(unary->operand.get(), ctes);
        } else if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(expression)) {
            visitExpression(binary->left.get(), ctes);
            visitExpression(binary->right.get(), ctes);
        } else if (const auto* quantified = dynamic_cast<const QuantifiedComparisonExpr*>(expression)) {
            visitExpression(quantified->left.get(), ctes);
            visitExpression(quantified->right.get(), ctes);
        } else if (const auto* function = dynamic_cast<const FunctionCallExpr*>(expression)) {
            for (const auto& argument : function->args) visitExpression(argument.get(), ctes);
            for (const auto& argument : function->namedArgs) visitExpression(argument.value.get(), ctes);
            for (const auto& key : function->aggregateOrderKeys) visitExpression(key.expr.get(), ctes);
            visitExpression(function->filter.get(), ctes);
            if (function->hasOver) visitWindow(function->over, ctes);
        } else if (const auto* cast = dynamic_cast<const CastExpr*>(expression)) {
            visitExpression(cast->operand.get(), ctes);
        } else if (const auto* conditional = dynamic_cast<const CaseExpr*>(expression)) {
            visitExpression(conditional->switchExpr.get(), ctes);
            for (const auto& branch : conditional->whenClauses) {
                visitExpression(branch.first.get(), ctes);
                visitExpression(branch.second.get(), ctes);
            }
            visitExpression(conditional->elseExpr.get(), ctes);
        } else if (const auto* array = dynamic_cast<const ArrayExpr*>(expression)) {
            for (const auto& element : array->elements) visitExpression(element.get(), ctes);
        } else if (const auto* row = dynamic_cast<const RowExpr*>(expression)) {
            for (const auto& element : row->elements) visitExpression(element.get(), ctes);
        }
    };
    visitFrom = [&](const FromItem* from, const Names& ctes) {
        if (!from) return;
        switch (from->type) {
            case FromItem::Type::Table:
                visitRelation(from->tableName, ctes);
                break;
            case FromItem::Type::Subquery:
                visitStatement(from->subquery.get(), ctes);
                break;
            case FromItem::Type::Join:
                visitFrom(from->left.get(), ctes);
                visitFrom(from->right.get(), ctes);
                visitExpression(from->joinCondition.get(), ctes);
                break;
            case FromItem::Type::Function: {
                if (from->subquery) {
                    visitStatement(from->subquery.get(), ctes);
                    break;
                }
                const auto query = parser.parse("SELECT " + from->tableName);
                const auto* select = query.isValid()
                    ? dynamic_cast<const SelectStmt*>(query.stmt.get()) : nullptr;
                if (select) for (const auto& item : select->selectList)
                    visitExpression(item.expr.get(), ctes);
                break;  // Visit arguments, never evaluate a volatile SRF.
            }
        }
    };
    const auto visitDefinitions = [&](const std::vector<SelectStmt::CTE>& definitions, Names& ctes) {
        const auto addName = [&](const SelectStmt::CTE& cte) {
            CatalogManager::QualifiedName name;
            if (CatalogManager::parseQualifiedName(cte.name, name, true)) ctes.insert(name.name);
        };
        // Non-recursive CTEs see earlier CTEs. Their own name still refers
        // to any real relation while analyzing their definition.
        if (!definitions.empty() && definitions.front().recursive)
            for (const auto& cte : definitions) addName(cte);
        for (const auto& cte : definitions) {
            visitStatement(cte.query.get(), ctes);
            addName(cte);
        }
    };
    visitStatement = [&](const Stmt* statement, Names ctes) {
        if (!statement) return;
        if (const auto* select = dynamic_cast<const SelectStmt*>(statement)) {
            visitDefinitions(select->ctes, ctes);
            visitFrom(select->fromClause.get(), ctes);
            visitStatement(select->setOpLhs.get(), ctes);
            visitStatement(select->setOpRhs.get(), ctes);
            for (const auto& item : select->selectList) visitExpression(item.expr.get(), ctes);
            visitExpression(select->whereClause.get(), ctes);
            visitExpression(select->having.get(), ctes);
            visitExpression(select->limitExpr.get(), ctes);
            visitExpression(select->offsetExpr.get(), ctes);
            for (const auto& expression : select->groupBy) visitExpression(expression.get(), ctes);
            for (const auto& group : select->groupByElems)
                for (const auto& expression : group.exprs) visitExpression(expression.get(), ctes);
            for (const auto& order : select->orderBy) visitExpression(order.expr.get(), ctes);
            for (const auto& expression : select->distinctOn) visitExpression(expression.get(), ctes);
            for (const auto& row : select->valuesRows)
                for (const auto& expression : row) visitExpression(expression.get(), ctes);
            for (const auto& window : select->windowDefs) visitWindow(window, ctes);
        } else if (const auto* with = dynamic_cast<const WithStmt*>(statement)) {
            visitDefinitions(with->ctes, ctes);
            visitStatement(with->statement.get(), ctes);
        } else if (const auto* explain = dynamic_cast<const ExplainStmt*>(statement)) {
            visitStatement(explain->query.get(), ctes);
        } else if (const auto* insert = dynamic_cast<const InsertStmt*>(statement)) {
            visitRelation(insert->tableName, {});
            visitStatement(insert->selectSource.get(), ctes);
            for (const auto& row : insert->values)
                for (const auto& expression : row) visitExpression(expression.get(), ctes);
            for (const auto& update : insert->conflictUpdateSet) visitExpression(update.second.get(), ctes);
            visitExpression(insert->conflictWhere.get(), ctes);
            for (const auto& item : insert->returning) visitExpression(item.expr.get(), ctes);
        } else if (const auto* update = dynamic_cast<const UpdateStmt*>(statement)) {
            visitRelation(update->tableName, {});
            visitFrom(update->fromClause.get(), ctes);
            for (const auto& assignment : update->setClauses) visitExpression(assignment.second.get(), ctes);
            visitExpression(update->whereClause.get(), ctes);
            for (const auto& item : update->returning) visitExpression(item.expr.get(), ctes);
        } else if (const auto* deletion = dynamic_cast<const DeleteStmt*>(statement)) {
            visitRelation(deletion->tableName, {});
            visitFrom(deletion->usingClause.get(), ctes);
            visitExpression(deletion->whereClause.get(), ctes);
            for (const auto& item : deletion->returning) visitExpression(item.expr.get(), ctes);
        } else if (const auto* merge = dynamic_cast<const MergeStmt*>(statement)) {
            visitRelation(merge->targetTable, {});
            visitFrom(merge->source.get(), ctes);
            visitExpression(merge->joinCondition.get(), ctes);
            for (const auto& branch : merge->whenClauses) {
                visitExpression(branch.condition.get(), ctes);
                for (const auto& assignment : branch.updateSet) visitExpression(assignment.second.get(), ctes);
                for (const auto& value : branch.insertValues) visitExpression(value.get(), ctes);
            }
            for (const auto& item : merge->returning) visitExpression(item.expr.get(), ctes);
        }
    };
    visitStatement(parsed.stmt.get(), {});
}

bool tryDmlBridge(const std::string& sql, dbms::SqlCommand parsedCmd,
                  Session& s, bool& handled, const std::string& rawSql, size_t returningLimit) {
    handled = false;
    if (parsedCmd != SqlCommand::Insert && parsedCmd != SqlCommand::Update &&
        parsedCmd != SqlCommand::Delete && parsedCmd != SqlCommand::Merge) return false;
    // Native callers pass their session explicitly and need not already own
    // the server thread's ambient context. Pure preparation and routines must
    // resolve the same namespace as this DML's target/source consumers. Keep
    // nested callers' context intact on success, fallback and error unwind.
    struct SessionScope {
        Session* previous = currentSession();
        explicit SessionScope(Session& session) { setCurrentSession(&session); }
        ~SessionScope() { setCurrentSession(previous); }
    } sessionScope(s);
    clearLastDmlResult();

    SQLParser parser;
    // sql is normalized by the legacy entry point and may have changed the
    // case of string literals.  Parse the original text whenever available so
    // AST execution preserves user data exactly.  Typed literals
    // (DATE 'x', TIMESTAMP 'x', TIME 'x') are normalized away first: the
    // prefix is storage-redundant and the VALUES tokenizer counts the
    // inner space as a value separator.
    std::string parseInput = rawSql.empty() ? sql : rawSql;
    if (parsedCmd != SqlCommand::Merge) {
        static const char* tlKw[] = { "timestamp", "date", "time" };
        for (const char* kw : tlKw) {
            const size_t kl = std::strlen(kw);
            std::string low;
            for (char c : parseInput)
                low += static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
            size_t pos = 0;
            while (true) {
                size_t hit = std::string::npos;
                for (size_t i = pos; i + kl + 1 < parseInput.size(); ++i) {
                    if (low.compare(i, kl, kw) != 0) continue;
                    if (i > 0 && (std::isalnum(static_cast<unsigned char>(parseInput[i - 1])) ||
                                  parseInput[i - 1] == '_')) continue;
                    const size_t ae = i + kl;
                    if (ae < parseInput.size() &&
                        (std::isalnum(static_cast<unsigned char>(parseInput[ae])) ||
                         parseInput[ae] == '_')) continue;
                    size_t q = ae;
                    while (q < parseInput.size() &&
                           std::isspace(static_cast<unsigned char>(parseInput[q]))) ++q;
                    if (q < parseInput.size() && parseInput[q] == 39) { hit = i; break; }
                }
                if (hit == std::string::npos) break;
                size_t q2 = hit + kl;
                while (q2 < parseInput.size() &&
                       std::isspace(static_cast<unsigned char>(parseInput[q2]))) ++q2;
                parseInput = parseInput.substr(0, hit) + parseInput.substr(q2);
                pos = hit + 1;
                low.clear();
                for (char c : parseInput)
                    low += static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
            }
        }
    }
    const ParseResult parsed = parser.parse(parseInput);
    if (!parsed.success || !parsed.stmt) {
        handled = true;
        if (parsedCmd == SqlCommand::Merge && parsed.sqlState == "0A000")
            throw DbError(parsed.sqlState, parsed.error);
        const char* statementName = parsedCmd == SqlCommand::Update ? "UPDATE" :
                                    parsedCmd == SqlCommand::Delete ? "DELETE" :
                                    parsedCmd == SqlCommand::Merge ? "MERGE" : "INSERT";
        std::cout << "SQL syntax error: "
                  << (parsed.error.empty() ? std::string("invalid ") + statementName + " statement"
                                            : parsed.error)
                  << " (SQLSTATE 42601)" << std::endl;
        return true;
    }

    // Read-only transactions may mutate session-local temporary relations,
    // but reject durable writes before triggers, sequences, or heap changes.
    // Keeping this at the typed dispatch edge covers every supported DML
    // shape and provides PostgreSQL's dedicated SQLSTATE.
    if (g_engine.isReadOnly()) {
        std::string target;
        if (const auto* stmt = dynamic_cast<const InsertStmt*>(parsed.stmt.get())) {
            target = stmt->tableName;
        } else if (const auto* stmt = dynamic_cast<const UpdateStmt*>(parsed.stmt.get())) {
            target = stmt->tableName;
        } else if (const auto* stmt = dynamic_cast<const DeleteStmt*>(parsed.stmt.get())) {
            target = stmt->tableName;
        } else if (const auto* stmt = dynamic_cast<const MergeStmt*>(parsed.stmt.get())) {
            target = stmt->targetTable;
        }
        if (!target.empty() && !readOnlyTargetIsTemporary(s, target)) {
            handled = true;
            std::cout << "ERROR: cannot execute " << parsed.stmt->toString()
                      << " in a read-only transaction (SQLSTATE 25006)"
                      << std::endl;
            return true;
        }
    }

    // Keep UPDATE's duplicate-target analysis before any constant planning,
    // including materialized targets; 1/0 is not an analysis-time input cast.
    if(parsedCmd==SqlCommand::Update) {
        const auto* update=dynamic_cast<const UpdateStmt*>(parsed.stmt.get());
        if(update && rejectDuplicateUpdateAssignments(*update,s,
                rawSql.empty()?sql:rawSql,handled))return true;
    }
    // Resolve the write target once for this dispatch. The direct writers
    // consume that same physical name and view classification. Keep all
    // existence, privilege and column checks at their original boundaries.
    const std::string* targetSpelling=nullptr;
    if(const auto* insert=dynamic_cast<const InsertStmt*>(parsed.stmt.get()))targetSpelling=&insert->tableName;
    else if(const auto* update=dynamic_cast<const UpdateStmt*>(parsed.stmt.get()))targetSpelling=&update->tableName;
    else if(const auto* remove=dynamic_cast<const DeleteStmt*>(parsed.stmt.get()))targetSpelling=&remove->tableName;
    std::string targetName;
    bool viewTarget = false;
    if(targetSpelling) {
        bool materializedTarget=false;
        targetName=resolveTable(s,*targetSpelling,true,&viewTarget,&materializedTarget,true);
        if(materializedTarget) {
            if(!checkDatabase(s)){handled=true;return true;}
            auto prepared=std::make_shared<PreparedQuery>(
                g_engine.prepareBoundQuery(s.currentDB,rawSql.empty()?sql:rawSql));
            rejectPreparedMaterializedTarget(prepared->ast.get(),s,prepared);
            throw DbError("XX000","materialized target lost its prepared identity");
        }
        if (viewTarget) {
            const auto* update = dynamic_cast<const UpdateStmt*>(parsed.stmt.get());
            if (update && std::any_of(update->setClauses.begin(), update->setClauses.end(),
                    [](const auto& assignment) { return dynamic_cast<const ArrayUpdate*>(assignment.second.get()) ||
                        !update_target_detail::path(assignment.first).empty(); }))
                throw DbError("0A000", "field assignment through a view is not implemented");
        }
        if (viewTarget && executeProjectedViewDml(*parsed.stmt, s, targetName, rawSql.empty() ? sql : rawSql)) {
            handled = true;
            return false;
        }
    }

    bool fallback = false;
    bool error = false;
    if (parsedCmd == SqlCommand::Insert) {
        const auto* stmt = dynamic_cast<const InsertStmt*>(parsed.stmt.get());
        if (!stmt) return false;
        error = executeInsert(*stmt, s, fallback, targetName, viewTarget,
            rawSql.empty() ? sql : rawSql, returningLimit);
        if (fallback && stmt->conflictTargetPredicate)
            throw DbError("0A000", "unsupported INSERT with an ON CONFLICT target predicate");
    } else if (parsedCmd == SqlCommand::Update) {
        const auto* stmt = dynamic_cast<const UpdateStmt*>(parsed.stmt.get());
        if (!stmt) return false;
        const bool hasDefault = std::any_of(stmt->setClauses.begin(), stmt->setClauses.end(),
            [](const auto& assignment) { return isDefaultValue(assignment.second); });
        const bool direct = !stmt->fromClause && stmt->whereCurrentOf.empty();
        const bool inherited = direct && !stmt->only && !viewTarget && !s.currentDB.empty() &&
            !targetName.empty() && !inheritedTableDescendants(g_engine, s.currentDB, targetName).empty();
        if ((inherited || !direct) && std::any_of(stmt->setClauses.begin(), stmt->setClauses.end(),
                [](const auto& assignment) { return dynamic_cast<const ArrayUpdate*>(assignment.second.get()) ||
                        !update_target_detail::path(assignment.first).empty(); }))
            throw DbError("0A000", "field assignment requires an ordinary target-only UPDATE");
        if (!viewTarget && (inherited ||
            (stmt->fromClause && !stmt->only && stmt->whereCurrentOf.empty() && !hasDefault))) {
            if(!checkDatabase(s)){handled=true;return true;}
            if (inherited && !sessionIsAdmin(s) && !isTempTable(s, targetName)) {
                std::vector<std::string> columns;
                for (const auto& assignment : stmt->setClauses) columns.push_back(identifier(assignment.first));
                if (!g_engine.hasColumnPermission(s.currentDB, targetName, effectiveSessionRole(s),
                        StorageEngine::TablePrivilege::Update, columns))
                    throw DbError("42501", "permission denied for UPDATE on restricted columns of table " + targetName);
            }
            auto query=std::make_shared<PreparedQuery>(g_engine.prepareBoundQuery(
                s.currentDB,rawSql.empty()?sql:rawSql));
            auto* update=dynamic_cast<UpdateStmt*>(query->ast.get());
            if(!update)throw DbError("XX000","native source UPDATE lost its prepared identity");
            NativeBoundDmlSources sources(s,query);
            // The very graph checked by pure whole-query binding is consumed
            // by the actual writer. Build its execution carrier once inside
            // the owner, before any source is opened or SET is evaluated.
            DmlResult result;
            try {
                result=executeAtomicDmlUnit(s,[&] {
                    return executeBoundDml(update,s,query,{},sources.factory(),sources.cursorFactory(),true);
                });
            } catch(const NativeMutationStatusError& failure) {
                // The public legacy bridge reports storage status failures
                // through its bool contract. Expression/routine DbErrors keep
                // their original exception identity and SQLSTATE instead.
                std::cout<<"ERROR: "<<failure.what()<<std::endl;
                handled=true;return true;
            }
            for(size_t row=0;row<result.rows.size();++row)
                for(size_t column=0;column<result.rows[row].size();++column)
                    if(result.nulls.at(row).at(column))result.rows[row][column]="NULL";
            publishLastDmlResult(std::move(result));
            std::cout<<"Update done"<<std::endl;printReturningRows(g_lastDmlResult);
        }
        // OLD/NEW output namespaces do not change SET's physical OLD-row
        // bindings. Keep target-only mutations on the typed consumer: the
        // legacy value-name context folds distinct quoted columns together
        // and may run a volatile SET before a false WHERE excludes the row.
        else if (!stmt->fromClause && stmt->whereCurrentOf.empty())
            error = executePreparedUpdate(*stmt, s, fallback, targetName, viewTarget,
                rawSql.empty() ? sql : rawSql, returningLimit);
        else error = executeUpdate(*stmt, s, fallback);
    } else if (parsedCmd == SqlCommand::Delete) {
        const auto* stmt = dynamic_cast<const DeleteStmt*>(parsed.stmt.get());
        // BoundDmlExecution mutates the named physical target, so ONLY has
        // the same typed predicate/RETURNING owner as a direct table DELETE.
        if (!stmt) return false;
        if (stmt->whereCurrentOf.empty() && !checkDatabase(s)) {
            handled = true;
            return true;
        }
        if (stmt->whereCurrentOf.empty() && !viewTarget) {
            // Direct native bridge callers consume the retained whole carrier:
            // qualify exact typed OLD/source rows and evaluate RETURNING inside
            // the atomic mutation boundary. Keep
            // metadata even for zero matches; never retry a partially owned
            // expression through the legacy string adapter.
            auto query = std::make_shared<PreparedQuery>(g_engine.prepareBoundQuery(
                s.currentDB, rawSql.empty() ? sql : rawSql));
            auto* deletion = dynamic_cast<DeleteStmt*>(query->ast.get());
            if (!deletion) throw DbError("XX000", "DELETE lost its prepared statement identity");
            NativeBoundDmlSources sources(s,query);
            const auto sourceFactory=deletion->usingClause?sources.factory():PreparedDmlSourceFactory{};
            const auto cursorFactory=deletion->usingClause?sources.cursorFactory():PreparedChildCursorFactory{};
            DmlResult result;
            try {
                result=executeAtomicDmlUnit(s,[&] {
                    return executeBoundDml(deletion,s,query,{},sourceFactory,cursorFactory,true);
                });
            } catch(const NativeMutationStatusError& failure) {
                std::cout<<"ERROR: "<<failure.what()<<std::endl;
                handled=true;return true;
            }
            // This public legacy bridge historically spells NULL payloads
            // as "NULL" alongside their authoritative bitmap. Preserve that
            // representation only at publication; the bound runtime still
            // consumes typed cells and never mistakes text "NULL" for NULL.
            for (size_t row = 0; row < result.rows.size(); ++row)
                for (size_t column = 0; column < result.rows[row].size(); ++column)
                    if (result.nulls.at(row).at(column))
                        result.rows[row][column] = "NULL";
            publishLastDmlResult(std::move(result));
            std::cout << "Delete done" << std::endl;
            printReturningRows(g_lastDmlResult);
        } else error = executeDelete(*stmt, s, fallback);
    } else {
        const auto* stmt = dynamic_cast<const MergeStmt*>(parsed.stmt.get());
        if (!stmt) {
            std::cout << "SQL syntax error: invalid MERGE statement" << std::endl;
            handled = true;
            return true;
        }
        // A binding or execution error belongs to this MERGE even when
        // it unwinds before the common return path. An actual fallback
        // below clears handled again.
        handled = true;
        if (mergeReturningHasQuery(*stmt)) {
            auto query = std::make_shared<PreparedQuery>(
                g_engine.prepareBoundQuery(s.currentDB, rawSql.empty() ? sql : rawSql));
            const auto* bound = dynamic_cast<const MergeStmt*>(query->ast.get());
            if (!bound) throw DbError("XX000", "prepared MERGE lost its RETURNING owner");
            NativeBoundDmlSources sources(s, query);
            MergeQueryInputs inputs;
            inputs.returning = MergeReturningQuery{query, bound, {}, sources.cursorFactory()};
            error = executeMerge(*stmt, s, fallback, &inputs, nullptr, returningLimit);
        } else {
            error = executeMerge(*stmt, s, fallback, nullptr, nullptr, returningLimit);
        }
    }
    if (fallback) {
        bool versionedReturning = false;
        bool aliasedTargetReturning = false;
        if (const auto* insert = dynamic_cast<const InsertStmt*>(
                parsed.stmt.get())) {
            versionedReturning = usesVersionedReturning(
                insert->returning, insert->returningOptions);
        } else if (const auto* update = dynamic_cast<const UpdateStmt*>(
                       parsed.stmt.get())) {
            versionedReturning = usesVersionedReturning(
                update->returning, update->returningOptions);
            aliasedTargetReturning = !update->alias.empty() &&
                !update->returning.empty();
        } else if (const auto* deleteStmt = dynamic_cast<const DeleteStmt*>(
                       parsed.stmt.get())) {
            versionedReturning = usesVersionedReturning(
                deleteStmt->returning, deleteStmt->returningOptions);
            aliasedTargetReturning = !deleteStmt->alias.empty() &&
                !deleteStmt->returning.empty();
        } else if (const auto* merge = dynamic_cast<const MergeStmt*>(
                       parsed.stmt.get())) {
            versionedReturning = usesVersionedReturning(
                merge->returning, merge->returningOptions);
        }
        if (versionedReturning || aliasedTargetReturning) {
            handled = true;
            std::cout << "ERROR: unsupported versioned or aliased RETURNING expression "
                         "(SQLSTATE 0A000)" << std::endl;
            return true;
        }
        if (parsedCmd == SqlCommand::Update) {
            const auto* update = dynamic_cast<const UpdateStmt*>(parsed.stmt.get());
            if (update && update->fromClause) {
                handled = true;
                std::cout << "ERROR: unsupported UPDATE ... FROM shape "
                             "(SQLSTATE 0A000)" << std::endl;
                return true;
            }
        }
        if (parsedCmd == SqlCommand::Delete) {
            const auto* deleteStmt = dynamic_cast<const DeleteStmt*>(parsed.stmt.get());
            if (deleteStmt && deleteStmt->usingClause) {
                handled = true;
                std::cout << "ERROR: unsupported DELETE ... USING shape "
                             "(SQLSTATE 0A000)" << std::endl;
                return true;
            }
        }
        if (parsedCmd == SqlCommand::Insert) {
            const auto* insert = dynamic_cast<const InsertStmt*>(parsed.stmt.get());
            if (insert && !insert->override_.empty()) {
                handled = true;
                std::cout << "ERROR: this INSERT shape is not supported with "
                             "OVERRIDING (SQLSTATE 0A000)" << std::endl;
                return true;
            }
        }
        handled = false;
        return false;
    }
    handled = true;
    return error;
}

} // namespace dbms
