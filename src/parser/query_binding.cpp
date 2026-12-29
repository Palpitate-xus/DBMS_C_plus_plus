#include "expression/CatalogVector.h"
#include "expression/BitwiseOperator.h"
#include "expression/ArrayConstructorTarget.h"
#include "expression/NumericScaleFunctions.h"
#include "executor/TemporalWindowRange.h"
#include "catalog/SystemCatalogRows.h"
#include "catalog/PgIndexCatalog.h"
#include "catalog/RelationSearchPath.h"
#include "query_binding.h"
#include "expression/IdentityValue.h"
#include "common/GeometryValue.h"
#include "expression/unary_type.h"
#include "parser/parser.h"
#include "catalog/catalog.h"
#include "catalog/FormatType.h"
#include "catalog/declared_type.h"
#include "common/DbError.h"
#include "common/OidInput.h"
#include "common/PgLsnCodec.h"
#include "common/SqlTrivia.h"
#include "expression/common_type.h"
#include "expression/equality_type.h"
#include "expression/expr_helper.h"
#include "expression/LocalExpressionSyntax.h"
#include "expression/array_type.h"
#include "expression/arithmetic_type.h"
#include "expression/aggregate_type.h"
#include "expression/geometric_input.h"
#include "expression/macaddr_input.h"
#include "expression/network_input.h"
#include "expression/between_input.h"
#include "parser/BetweenSyntax.h"
#include "parser/MergeActionSyntax.h"
#include "parser/CompositeExpansionSyntax.h"
#include "parser/UpdateAssignmentTarget.h"
#include "expression/RecordFieldUpdate.h"
#include "expression/ArrayUpdate.h"
#include "expression/NamedRecordInput.h"
#include "expression/regtype_cast.h"
#include "expression/pg_lsn_cast.h"
#include "expression/record_cast.h"
#include "expression/sql_value.h"
#include "utils/interval_type.h"
#include <algorithm>
#include <charconv>
#include <limits>
#include <map>
#include <set>

namespace dbms {
namespace {
std::string identifier(const std::string& input) {
    CatalogManager::QualifiedName name;
    // A single quoted identifier containing '.' is one component.
    if (!CatalogManager::parseQualifiedName(input, name, true) || !name.schema.empty())
        throw DbError("42601", "invalid identifier: " + input);
    return name.name;
}
struct Range {
    std::string schema, name;
    QueryRowDescriptor columns;
    std::set<std::string> hiddenUnqualified;
    size_t occurrence = 0;
    bool mergedUsing = false;
    std::string relationSchema, relationName;
    const Stmt* cteStatement = nullptr;
    std::shared_ptr<PreparedQuery> viewQuery;
    GeneratedRelationPtr generatedRelation;
    bool scalarFunctionRange = false;
    TriggerTransitionRelationPtr triggerTransition;
    uint32_t sequenceOid = 0;
};
using Namespace = std::vector<Range>;
bool incompleteNamespaceCatalog(const Range& range) {
    return range.relationSchema=="pg_catalog" && range.relationName=="pg_namespace" && range.columns.size()==3;
}
bool incompleteOwnedCatalog(const Range& range) {
    return range.relationSchema=="pg_catalog" &&
        ((range.relationName=="pg_class" && range.columns.size()==30) ||
         (range.relationName=="pg_attribute" && range.columns.size()==19) ||
         (range.relationName=="pg_type" && range.columns.size()==28) ||
         (range.relationName==index_catalog::name && range.columns.size()<index_catalog::fields.size()) ||
         (range.relationName=="pg_am" && range.columns.size()==3) ||
         (range.relationName=="pg_settings" && range.columns.size()==3));
}
void requireCompleteStar(const Range& range) {
    if(incompleteNamespaceCatalog(range) || incompleteOwnedCatalog(range))
        throw DbError("0A000","SELECT * requires the complete "+range.relationName+" schema");
}
void requireOwnedAliasPrefix(const Range& range,size_t count) {
    if(!incompleteOwnedCatalog(range))return;
    if(count>range.columns.size())throw DbError("0A000","catalog aliases require unowned fields");
    for(size_t i=0;i<count;++i)if(range.columns[i].physicalAttributeNumber!=int16_t(i+1))
        throw DbError("0A000","catalog aliases require unowned fields");
}
void checkRangeConflicts(const Namespace& left, const Namespace& right) {
    for (const auto& a : left) for (const auto& b : right) {
        if (a.name.empty() || a.name != b.name) continue;
        // PostgreSQL permits distinct unaliased physical relations with the
        // same basename, because their real schema qualifiers disambiguate
        // them. An alias (schema hidden), CTE or repeated physical occurrence
        // does not gain that exception.
        if (!a.schema.empty() && !b.schema.empty() &&
            !a.relationName.empty() && !b.relationName.empty() &&
            (a.relationSchema != b.relationSchema || a.relationName != b.relationName)) continue;
        throw DbError("42712", "table name \"" + a.name + "\" specified more than once");
    }
}
struct CteDescription { QueryRowDescriptor columns; const Stmt* statement = nullptr; };
using Ctes = std::map<std::string, CteDescription>;
bool decimalIntegerConstant(const std::string& value) {
    size_t begin = !value.empty() && (value.front() == '+' || value.front() == '-') ? 1 : 0;
    return begin < value.size() && std::all_of(value.begin() + begin, value.end(),
        [](unsigned char character) { return character >= '0' && character <= '9'; });
}
void validateInternalCharInputCast(const std::string& input,const std::string& target) {
    if (common_type_detail::canonical(target)!="\"char\"") return;
    // Eligibility is a type-graph property, including NULL and empty sources;
    // no operand/callback is evaluated to discover it. Only int4 has the
    // numeric byte cast; string inputs use explicit text I/O conversion.
    const auto source=common_type_detail::canonical(input);
    static const std::set<std::string> inputs={"unknown","integer","text","varchar","bpchar","name","\"char\""};
    if (!inputs.count(source))
        throw DbError("42846","cannot cast type "+input+" to \"char\"");
}
void validateIntervalInputCast(const std::string& input,const std::string& target) {
    const auto destination=common_type_detail::canonical(target);
    if(destination!="interval" && destination!="interval[]")return;
    // Wire OID 19 is deliberately schema-qualified to prevent shadowing.
    const auto source = input == "pg_catalog.name" ? "name" :
        input == "pg_catalog.name[]" ? "name[]" : common_type_detail::canonical(input);
    static const std::set<std::string> inputs={"unknown","text","varchar","bpchar","name","time","interval"};
    if(destination=="interval[]") {
        const bool array=common_type_detail::array(source);
        const auto element=array?source.substr(0,source.size()-2):source;
        static const std::set<std::string> strings={"unknown","text","varchar","bpchar","name"};
        if(!(array?inputs.count(element):strings.count(source)))
            throw DbError("42846","cannot cast type "+input+" to interval[]");
    } else if(!inputs.count(source))
        throw DbError("42846","cannot cast type "+input+" to interval");
}
void validateRegtypeInputCast(const std::string& input,const std::string& target) {
    regtype_cast_detail::validate(input,target);
}

void validateRecordInputCast(const std::string& input, const std::string& target, const Expr* operand) {
    record_cast_detail::validate(input, target);
    if (common_type_detail::canonical(input) != "unknown" ||
        common_type_detail::canonical(target) != "record") return;
    const auto* literal = dynamic_cast<const LiteralExpr*>(operand);
    if (!literal || literal->preparedSubquery) return;
    const auto tokens = SQLParser::tokenize(literal->value);
    if (tokens.size() == 1 && !tokens.front().empty() && tokens.front().front() == '\'')
        throw DbError("0A000", "input of anonymous composite types is not implemented");
}

void validateArrayConstant(const Expr* source, const std::string& type) {
    const auto* literal = dynamic_cast<const LiteralExpr*>(source);
    if (!literal || literal->preparedSubquery || !literal->typeName.empty()) return;
    const auto tokens = SQLParser::tokenize(literal->value);
    if (tokens.size()!=1 || tokens.front().empty() ||
        (tokens.front().front()!='\'' && SQLParser::toLower(tokens.front())!="null")) return;
    CastExpr cast; cast.typeName=type; cast.operand=std::make_unique<LiteralExpr>(*literal);
    ExprEvaluator pure; (void)pure.eval(&cast,RowContext{});
}

void validateBitCastTypes(const std::string& source, const std::string& target) {
    const auto from = ExprHelper::canonicalResultTypeName(source);
    const auto to = ExprHelper::canonicalResultTypeName(target);
    if (from != "bit" && from != "bit varying" && to != "bit" && to != "bit varying") return;
    // Use the real cast's type checks with a typed NULL datum. Preparation
    // must reject an absent cast even in an empty input or a dead CASE arm;
    // it must not evaluate the operand, parameters, arithmetic or routines.
    ExprEvaluator evaluator;
    RowContext context;
    context.setParameters({ExprValue(from,"",true)});
    CastExpr typeCheck;
    typeCheck.typeName = target;
    auto datum = std::make_unique<ParameterExpr>();
    datum->slot = 0;
    datum->declaredType = from;
    typeCheck.operand = std::move(datum);
    (void)evaluator.eval(&typeCheck,context);
}

// Same-type pg_catalog operator signatures and B-tree strategies in PostgreSQL 18.
// Polymorphic operands use their bound declaration. A domain inherits its base.
// A default B-tree family supplies <, <=, =, <>, >= and >. Only < and >
// select an ordering strategy. Additional same-type operators can exist
// without being valid sort operators (for example integer addition).
struct SortOperatorSignature { bool defaultBtreeOrder; std::string_view nonOrdering; };

static const SortOperatorSignature* builtinSortOperators(std::string_view family) {
    static const std::map<std::string_view, SortOperatorSignature> signatures = {
        {"\"char\"", {true, ""}},
        {"aclitem", {false, " = "}},
        {"anyarray", {true, " && <@ @> || "}},
        {"anyenum", {true, ""}},
        {"anyrange", {true, " && &< &> * + - -|- << <@ >> @> "}},
        {"bigint", {true, " # % & * + - / | "}},
        {"bit", {true, " # & | "}},
        {"boolean", {true, ""}},
        {"box", {false, " # && &< &<| &> < <-> << <<| <= <@ <^ = > >= >> >^ ?# @> |&> |>> ~= "}},
        {"bytea", {true, " !~~ || ~~ "}},
        {"character", {true, " ~<=~ ~>=~ "}},
        {"cid", {false, " = "}},
        {"circle", {false, " && &< &<| &> < <-> << <<| <= <> <@ = > >= >> @> |&> |>> ~= "}},
        {"date", {true, " - "}},
        {"double precision", {true, " * + - / ^ "}},
        {"inet", {true, " & && - << <<= >> >>= | "}},
        {"integer", {true, " # % & * + - / << >> | "}},
        {"interval", {true, " + - "}},
        {"jsonb", {true, " <@ @> || "}},
        {"line", {false, " # <-> = ?# ?-| ?|| "}},
        {"lseg", {false, " # ## < <-> <= <> = > >= ?# ?-| ?|| "}},
        {"macaddr", {true, " & | "}},
        {"macaddr8", {true, " & | "}},
        {"money", {true, " + - / "}},
        {"name", {true, ""}},
        {"numeric", {true, " % * + - / ^ "}},
        {"oid", {true, ""}},
        {"oidvector", {true, ""}},
        {"path", {false, " + < <-> <= = > >= ?# "}},
        {"pg_lsn", {true, " - "}},
        {"point", {false, " * + - / <-> << <<| <> <^ >> >^ ?- ?| |>> ~= "}},
        {"polygon", {false, " && &< &<| &> <-> << <<| <@ >> @> |&> |>> ~= "}},
        {"real", {true, " * + - / "}},
        {"record", {true, " *<= *<> *= *>= "}},
        {"smallint", {true, " # % & * + - / | "}},
        {"text", {true, " !~ !~* !~~ !~~* @@ ^@ || ~ ~* ~<=~ ~>=~ ~~ ~~* "}},
        {"tid", {true, ""}},
        {"time", {true, " - "}},
        {"timestamp", {true, " - "}},
        {"timestamptz", {true, " - "}},
        {"timetz", {true, ""}},
        {"tsquery", {true, " && <-> <@ @> || "}},
        {"tsvector", {true, " || "}},
        {"uuid", {true, ""}},
        {"bit varying", {true, " || "}},
        {"xid", {false, " <> = "}},
        {"xid8", {true, ""}},
    };
    const auto rule = signatures.find(family);
    return rule == signatures.end() ? nullptr : &rule->second;
}

class Binder {
public:
    PreparedQuery result;
    const std::vector<QueryBindingDatum>& datums;
    const QueryBindingMetadata& metadata;
    std::map<std::string, size_t> slots;
    size_t depth = 0;
    size_t nextSourceOccurrence = 0;
    size_t assignmentOuterCount = 0;
    std::set<size_t> assignmentOuterReferences;
    std::vector<const Stmt*> statementOwners;
    // Bound metadata uses AST addresses. Keep replaced projection wrappers
    // alive during binding even when their child expressions move out.
    std::vector<ExprPtr> retiredCompositeProjections;
    std::map<const Stmt*, std::vector<const FunctionCallExpr*>> groupingCalls;
    std::set<const Stmt*> implicitTransitionLocks;
    std::vector<const Ctes*> cteScopes;
    std::map<const Stmt*, std::vector<const Expr*>> projectionLeaves;
    std::map<const Expr*,uint32_t> valueTypeOids;
    std::map<const Expr*,DatumTypePtr> valueTypeMetadata;
    std::map<const Expr*,int32_t> valueTypeModifiers;
    std::map<Oid, std::shared_ptr<const NamedRecordInputPlan>> recordInputs;
    std::map<const Expr*,Oid> literalRelationOids;
    const QueryRowDescriptor* setOrderScope = nullptr;
    size_t setCollationDepth = 0;
    std::map<size_t, std::map<std::string, ExpressionCollation>> sourceCollations;
    // Aggregate placement uses the nearest query level of the bound Vars.
    // Row counts also use the collected occurrences to reject local Vars.
    std::vector<std::vector<size_t>*> columnReferences;
    bool bindingAssignmentQuery = false;
    struct ExpressionContext { const Stmt* owner; const char* clause; };
    std::vector<ExpressionContext> expressionContexts;
    struct ExpressionScope {
        std::vector<ExpressionContext>& contexts;
        ExpressionScope(std::vector<ExpressionContext>& stack, const Stmt* owner, const char* clause)
            : contexts(stack) { contexts.push_back({owner,clause}); }
        ~ExpressionScope() { contexts.pop_back(); }
    };
    std::map<size_t,std::vector<ParameterExpr*>> metadataParameterNodes;
    std::set<const WindowDef*> boundWindows, bindingWindows;
    std::map<const WindowDef*,const WindowDef*> windowOrderSources;
    std::map<const WindowDef*,std::vector<std::string>> windowOrderTypes;
    const Stmt* windowWhereOwner = nullptr;
    Binder(const std::string& sql, const std::vector<QueryBindingDatum>& values,
           const QueryBindingMetadata& descriptions) : datums(values), metadata(descriptions) {
        result.source = sql;
    }

    const char* restrictedClause(const Stmt* owner) const {
        for (auto context = expressionContexts.rbegin(); context != expressionContexts.rend(); ++context)
            if (context->owner == owner) return context->clause;
        return nullptr;
    }

    const Stmt* aggregateOwner(const std::vector<Namespace>& scopes,
                               const std::vector<size_t>& references) const {
        for (const auto& scope : scopes) for (const auto& range : scope) {
            if (std::find(references.begin(), references.end(), range.occurrence) == references.end()) continue;
            // Ranges and binding occurrences are registered together.
            return result.sourceRanges.at(range.occurrence).owner;
        }
        return statementOwners.empty() ? nullptr : statementOwners.back();
    }

    Range registerSource(Range range, const FromItem* source = nullptr) {
        range.occurrence = nextSourceOccurrence++;
        range.scalarFunctionRange = source && source->type == FromItem::Type::Function &&
            range.columns.size() == 1;
        result.sourceRanges.push_back({range.occurrence,
            statementOwners.empty() ? nullptr : statementOwners.back(), source,
            range.schema, range.name, range.columns, range.mergedUsing,
            range.relationSchema, range.relationName, range.cteStatement,
            range.hiddenUnqualified, range.viewQuery,range.generatedRelation});
        result.sourceRanges.back().triggerTransition = range.triggerTransition;
        result.sourceRanges.back().sequenceOid = range.sequenceOid;
        return range;
    }

    void noteCatalogValueRead(size_t source, Oid type, size_t ordinal) {
        auto& range = result.sourceRanges.at(source);
        if (range.relationSchema != "pg_catalog" || range.cteStatement || range.viewQuery || range.mergedUsing) return;
        if (range.relationName == index_catalog::name && ordinal < index_catalog::fields.size())
            range.indexCatalogFields |= index_catalog::fieldBit(ordinal + 1);
        if (type == 194 && (range.relationName == "pg_attrdef" || range.relationName == "pg_index"))
            range.readsCatalogExpression = true;
        if (type == 1184 && range.relationName == "pg_roles") range.readsRoleExpiry = true;
    }

    bool rangeMatches(const ColumnRefExpr& reference, const Range& range) const {
        if (!reference.table.empty() && reference.table != range.name) return false;
        if (reference.schema.empty() || reference.schema == range.schema) return true;
        // The copied catalog descriptor owns the canonical physical identity.
        // A requested namespace alias (e.g. pg_temp) may denote that same
        // relation, but an SQL range alias deliberately hides its schema.
        if (range.schema.empty() || range.relationName.empty() ||
            range.name != range.relationName || reference.table.empty() || !metadata.relation)
            return false;
        const auto quoted = [](const std::string& name) {
            std::string result = "\"";
            for (const char character : name) {
                result += character;
                if (character == '"') result += character;
            }
            return result + '"';
        };
        const auto relation = metadata.relation(quoted(reference.schema) + "." + quoted(reference.table));
        return relation.schema == range.relationSchema && relation.name == range.relationName;
    }

    std::string parameter(ExprPtr& node, const QueryBindingDatum& datum) {
        if (node->sourceBegin == std::string::npos || node->sourceEnd > result.source.size())
            throw DbError("XX000", "parameter reference has no source provenance");
        auto [position, inserted] = slots.emplace(datum.identity, result.parameters.size());
        if (inserted) {
            result.parameterInputs.push_back(static_cast<size_t>(&datum - datums.data()));
            if (datum.owningRuntimeValue && datum.origin == ParameterOrigin::RuntimeCell)
                result.parameters.push_back(*datum.owningRuntimeValue);
            else result.parameters.emplace_back(datum.type,
                datum.value.value_or(""), !datum.value.has_value());
        }
        auto bound = std::make_unique<ParameterExpr>();
        bound->slot = position->second;
        bound->declaredType = datum.origin==ParameterOrigin::MetadataPlaceholder
            ? result.parameters.at(position->second).typeName : datum.type;
        bound->origin = datum.origin;
        bound->sourceBegin = node->sourceBegin; bound->sourceEnd = node->sourceEnd;
        result.uses.push_back({bound->sourceBegin, bound->sourceEnd, bound->slot});
        const auto type=bound->declaredType;
        if(bound->origin==ParameterOrigin::MetadataPlaceholder)
            metadataParameterNodes[bound->slot].push_back(bound.get());
        node = std::move(bound); return type;
    }

    bool inferMetadataInput(Expr* expression,const std::string& targetType) {
        auto* parameter=dynamic_cast<ParameterExpr*>(expression);
        if(!parameter || parameter->origin!=ParameterOrigin::MetadataPlaceholder ||
           common_type_detail::canonical(parameter->declaredType)!="unknown")return false;
        const auto target=common_type_detail::canonical(targetType);
        if(target.empty() || target=="unknown")return false;
        if(parameter->slot>=result.parameters.size())throw DbError("XX000","metadata parameter lost its original slot");
        auto& cell=result.parameters[parameter->slot];
        if(common_type_detail::canonical(cell.typeName)!="unknown" &&
           common_type_detail::canonical(cell.typeName)!=target)
            throw DbError("42P08","inconsistent types deduced for parameter");
        cell.typeName=targetType;
        for(auto* use:metadataParameterNodes[parameter->slot]) {
            use->declaredType=targetType;
            (void)declaredType(targetType,use);
        }
        return true;
    }

    void coerceCaseInput(ExprPtr& input, const std::string& sourceType,
                         const std::string& targetType,
                         const std::vector<std::string>& typeMods = {}, bool forceBase = false) {
        if (!input) {
            auto null = std::make_unique<LiteralExpr>();
            null->value = "null";
            input = std::move(null);
        }
        if(common_type_detail::canonical(sourceType)=="unknown" && inferMetadataInput(input.get(),targetType))return;
        if (!forceBase && common_type_detail::canonical(sourceType) == targetType) return;
        auto cast = std::make_unique<CastExpr>();
        // Reference comparisons resolve to the built-in OID operator. A
        // user type named oid cannot change that already selected signature.
        cast->typeName = targetType == "oid" ? "pg_catalog.oid" : targetType;
        cast->typeMods = typeMods;
        cast->implicit = true;
        cast->sourceBegin = input->sourceBegin; cast->sourceEnd = input->sourceEnd;
        cast->operand = std::move(input);
        // Only conversion of an actual UNKNOWN string/NULL literal belongs
        // to transformation. No function, parameter, row, arithmetic or
        // already-typed CAST is executed to prepare a CASE expression.
        const auto* literal = dynamic_cast<const LiteralExpr*>(cast->operand.get());
        if (common_type_detail::canonical(sourceType) == "unknown" && literal &&
            !literal->preparedSubquery && literal->typeName.empty()) {
            const auto tokens = SQLParser::tokenize(literal->value);
            if (tokens.size() == 1 && (SQLParser::toLower(tokens.front()) == "null" ||
                (!tokens.front().empty() && tokens.front().front() == '\''))) {
                ExprEvaluator evaluator;
                // JSONB's codec owns Unicode/numeric diagnostics before a
                // generic assignment validator can erase their SQLSTATE.
                if (targetType=="jsonb") (void)evaluator.eval(cast.get(),RowContext{});
                if (metadata.assignmentInput)
                    metadata.assignmentInput({"",targetType},literal,"unknown");
                if (targetType!="jsonb") (void)evaluator.eval(cast.get(),RowContext{});
            }
        }
        input = std::move(cast);
    }

    void bindBooleanOperand(ExprPtr& input, const std::string& declared, std::string_view context) {
        const auto base = metadata.baseType ? metadata.baseType(declared, expressionTypeOid(input.get())) : declared;
        const auto type = common_type_detail::canonical(base);
        if (type != "unknown" && type != "boolean")
            throw DbError("42804", "argument of " + std::string(context) + " must be type boolean");
        coerceCaseInput(input, declared, "boolean");
    }

    bool needsTypedAssignmentCast(const std::string& sourceType,const std::string& targetType) {
        const auto source=common_type_detail::canonical(sourceType);
        const auto target=common_type_detail::canonical(targetType);
        const bool mac=(source=="macaddr" || source=="macaddr8") &&
                       (target=="macaddr" || target=="macaddr8");
        const bool network=(source=="inet" || source=="cidr") &&
                           (target=="inet" || target=="cidr" || target=="text" ||
                            target=="varchar" || target=="bpchar");
        const bool oid = target == "oid" && source != "unknown" &&
                         common_type_detail::implicit(source, target);
        return source!=target && (mac || network || oid);
    }

    void coerceTypedAssignment(ExprPtr& input,const std::string& sourceType,
                                 const std::string& targetType) {
        if (needsTypedAssignmentCast(sourceType,targetType))
            coerceCaseInput(input,common_type_detail::canonical(sourceType),
                            common_type_detail::canonical(targetType));
    }

    std::vector<QueryComparisonBinding> rowPairBindings(RowExpr& left, RowExpr& right,
        const std::string& operation) {
        if (left.elements.size() != right.elements.size())
            throw DbError("42601", "unequal number of entries in row expressions");
        if (left.elements.empty()) throw DbError("0A000", "cannot compare rows of zero length");
        if (left.fieldTypes.size() != left.elements.size() ||
            right.fieldTypes.size() != right.elements.size())
            throw DbError("XX000", "row constructor has no prepared field types");
        std::vector<QueryComparisonBinding> signatures;
        for (size_t i = 0; i < left.elements.size(); ++i) {
            auto binding = enumComparison(operation, left.elements[i], right.elements[i],
                left.fieldTypes[i], right.fieldTypes[i]);
            if (!binding)
                binding = ExprEvaluator::resolveComparison(operation,left.fieldTypes[i],right.fieldTypes[i]);
            // UNKNOWN literal conversion belongs to transformation. Field
            // signatures remain pair-owned, particularly across row IN peers.
            const auto unknownInput = [&](const ExprPtr& input, const std::string& type,
                                          const std::string& target) {
                const auto* literal = dynamic_cast<const LiteralExpr*>(input.get());
                if (common_type_detail::canonical(type) != "unknown" || !literal ||
                    literal->preparedSubquery || !literal->typeName.empty()) return;
                if (metadata.assignmentInput) metadata.assignmentInput({"",target},literal,"unknown");
                CastExpr cast; cast.typeName = target; cast.implicit = true;
                cast.operand = std::make_unique<LiteralExpr>(*literal);
                ExprEvaluator pure;
                (void)pure.eval(&cast,RowContext{});
            };
            unknownInput(left.elements[i],left.fieldTypes[i],binding->leftType);
            unknownInput(right.elements[i],right.fieldTypes[i],binding->rightType);
            signatures.push_back(std::move(*binding));
        }
        return signatures;
    }

    static std::string arrayElement(const std::string& type) {
        auto canonical = ExprHelper::canonicalResultTypeName(type);
        if (canonical.size() < 2 || canonical.compare(canonical.size()-2,2,"[]") != 0) return {};
        canonical.resize(canonical.size()-2); return canonical;
    }
    static std::string builtinArrayBase(const DatumTypePtr& domain) {
        if (!domain || domain->kind != DatumKind::Array ||
            domain->actualOid == domain->codecOid || !domain->arrayElement) return {};
        const auto& builtins = CatalogManager::builtinTypeRows();
        const auto element = std::find_if(builtins.begin(), builtins.end(), [&](const auto& type) {
            return type.oid == domain->arrayElement->actualOid && type.typarray == domain->codecOid;
        });
        if (element == builtins.end()) return {};
        return ExprHelper::canonicalResultTypeName(element->oid == 18 ? "\"char\"" : element->typname) + "[]";
    }
    static bool patternOperator(const std::string& op) {
        return op=="LIKE" || op=="NOT LIKE" || op=="ILIKE" || op=="NOT ILIKE" ||
               op=="SIMILAR TO" || op=="NOT SIMILAR TO";
    }
    uint32_t expressionTypeOid(const Expr* node) const {
        const auto resolved=valueTypeOids.find(node);
        if(resolved!=valueTypeOids.end())return resolved->second;
        const auto* column=dynamic_cast<const ColumnRefExpr*>(node);
        if(column && column->binding)return column->binding->typeOid;
        const auto* unary=dynamic_cast<const UnaryOpExpr*>(node);
        return unary && unary->op.rfind("COLLATE ",0)==0
            ? expressionTypeOid(unary->operand.get()) : 0;
    }

    void replaceWithOidConstant(ExprPtr& input, Oid oid) {
        auto value = std::make_unique<LiteralExpr>();
        value->typeName = "oid";
        value->value = std::to_string(oid);
        value->analyzedPrimitiveConstant = true;
        value->sourceBegin = input->sourceBegin;
        value->sourceEnd = input->sourceEnd;
        valueTypeOids.erase(input.get());
        valueTypeMetadata.erase(input.get());
        valueTypeModifiers.erase(input.get());
        literalRelationOids.erase(input.get());
        valueTypeOids[value.get()] = 26;
        input = std::move(value);
    }

    bool useLiteralRelationOid(ExprPtr& input, const Expr* reference) {
        const auto bound = literalRelationOids.find(reference);
        if (bound == literalRelationOids.end()) return false;
        const Oid oid = bound->second;
        literalRelationOids.erase(bound);
        replaceWithOidConstant(input, oid);
        return true;
    }

    // Both CAST and :: have their own AST shapes. Replace only a proven
    // built-in OID constant, leaving invalid and runtime inputs for the
    // original expression to evaluate at the point of demand.
    void bindOidComparisonConstant(ExprPtr& input) {
        if (!input || input->preparedSubquery || expressionTypeOid(input.get()) != 26) return;
        const Expr* operand = input.get();
        if (const auto* cast = dynamic_cast<const CastExpr*>(operand)) {
            if (!cast->typeMods.empty()) return;
            operand = cast->operand.get();
        } else if (const auto* cast = dynamic_cast<const BinaryOpExpr*>(operand)) {
            const auto* target = dynamic_cast<const LiteralExpr*>(cast->right.get());
            if (cast->op != "::" || !target || !SQLParser::parseTypeSpecification(target->value).typeMods.empty())
                return;
            operand = cast->left.get();
        }
        if (useLiteralRelationOid(input, operand)) return;
        const auto* literal = dynamic_cast<const LiteralExpr*>(operand);
        if (!literal || literal->preparedSubquery || literal->arraySubquery ||
            literal->analyzedPrimitiveConstant || (operand != input.get() && !literal->typeName.empty())) return;
        if (operand == input.get() && !SQLParser::parseTypeSpecification(literal->typeName).typeMods.empty()) return;

        const auto& text = literal->value;
        Oid oid;
        if (text.size() >= 2 && text.front() == '\'' && text.back() == '\'') {
            try { oid = parseOidInput(text.substr(1, text.size() - 2)); }
            catch (const DbError&) { return; }
        } else {
            if (operand == input.get()) return;
            int64_t number;
            const char* end = text.data() + text.size();
            const auto parsed = std::from_chars(text.data(), end, number);
            if (parsed.ec != std::errc{} || parsed.ptr != end ||
                number < std::numeric_limits<int32_t>::min() || number > std::numeric_limits<Oid>::max()) return;
            oid = static_cast<Oid>(number);
        }

        replaceWithOidConstant(input, oid);
    }

    int32_t expressionTypeModifier(const Expr* node) const {
        const auto resolved=valueTypeModifiers.find(node);
        if(resolved!=valueTypeModifiers.end())return resolved->second;
        const auto* unary=dynamic_cast<const UnaryOpExpr*>(node);
        return unary && unary->op.rfind("COLLATE ",0)==0
            ? expressionTypeModifier(unary->operand.get()) : -1;
    }
    DatumTypePtr datumMetadata(const std::string& spelling,const Expr* node) {
        DatumTypePtr declaration;
        if(const auto* column=dynamic_cast<const ColumnRefExpr*>(node)) {
            // A real source declaration (including a genuine unknown/null
            // metadata pointer) is authoritative; never rescue it by spelling.
            return column->binding?column->binding->typeMetadata:DatumTypePtr{};
        }
        if(const auto found=valueTypeMetadata.find(node);found!=valueTypeMetadata.end())
            declaration=found->second;
        else if(metadata.datumType) {
            if(const auto* parameter=dynamic_cast<const ParameterExpr*>(node);
               parameter && !expressionTypeOid(node) && common_type_detail::canonical(parameter->declaredType)=="unknown")
                return {}; // unresolved declaration is not a literal UNKNOWN705
            auto oid=expressionTypeOid(node);
            if(!oid) {
                if(const auto* literal=dynamic_cast<const LiteralExpr*>(node);
                   literal && !literal->preparedSubquery && literal->typeName.empty())
                    oid=ExprHelper::inferValuesResultType(literal->value)=="unknown"?705:
                        mapBuiltinTypeNameToOid(ExprHelper::inferValuesResultType(literal->value));
            }
            declaration=metadata.datumType(spelling,oid);
        }
        const auto modifier=expressionTypeModifier(node);
        if(declaration && modifier>=0 && declaration->effectiveTypeMod!=modifier) {
            auto adjusted=std::make_shared<DatumType>(*declaration);
            adjusted->effectiveTypeMod=modifier;declaration=std::move(adjusted);
        }
        if(node)valueTypeMetadata[node]=declaration;
        return declaration;
    }
    int32_t commonModifier(const std::vector<std::pair<std::string,const Expr*>>& inputs,
                           const std::string& common) const {
        if(inputs.empty())return -1;
        const auto modifier=expressionTypeModifier(inputs.front().second);
        for(const auto& input:inputs)
            if(common_type_detail::canonical(input.first)!=common_type_detail::canonical(common) ||
               expressionTypeModifier(input.second)!=modifier)return -1;
        return modifier;
    }
    struct ArrayDomainInputs {
        std::vector<std::string> baseTypes;
        std::vector<bool> isDomain;
        DatumTypePtr commonDomain;
    };
    std::optional<ArrayDomainInputs> arrayDomainInputs(
        const std::vector<std::pair<std::string, const Expr*>>& inputs) {
        if (!metadata.datumType) return std::nullopt;
        std::optional<ArrayDomainInputs> result;
        size_t count = 0;
        bool sameDomain = true;
        for (size_t i = 0; i < inputs.size(); ++i) {
            const auto& [spelling, expression] = inputs[i];
            const auto actualOid = expressionTypeOid(expression);
            if (!actualOid || actualOid == mapBuiltinTypeNameToOid(common_type_detail::canonical(spelling))) continue;
            auto declaration = datumMetadata(spelling, expression);
            auto base = builtinArrayBase(declaration);
            if (base.empty()) continue;
            if (!result) {
                result.emplace();
                result->baseTypes.reserve(inputs.size());
                for (const auto& input : inputs) result->baseTypes.push_back(input.first);
                result->isDomain.resize(inputs.size(), false);
            }
            result->baseTypes[i] = std::move(base);
            result->isDomain[i] = true;
            ++count;
            if (!result->commonDomain) result->commonDomain = std::move(declaration);
            else if (result->commonDomain->actualOid != declaration->actualOid) sameDomain = false;
        }
        if (result && (!sameDomain || count != inputs.size())) result->commonDomain.reset();
        return result;
    }
    // Exact scalar domains survive only if every input has that declaration.
    // For mixed inputs, use the catalog base types for common-type selection.
    std::string catalogScalarCommonType(
            const std::vector<std::pair<std::string,const Expr*>>& inputs,
            const std::string& context) {
        if (!metadata.datumType || !metadata.baseType || inputs.empty()) return {};
        DatumTypePtr first;
        bool uniform = true;
        for (const auto& [type, node] : inputs) {
            auto oid = expressionTypeOid(node);
            if (!oid && dynamic_cast<const ParameterExpr*>(node) && type != "unknown") {
                // A typed parameter may have a declaration before this expression
                // has its own catalog identity.
                if (const auto declaration = datumMetadata(type, node)) {
                    oid = declaration->actualOid;
                    valueTypeOids[node] = oid;
                }
            }
            const auto actual = oid && oid != mapBuiltinTypeNameToOid(type) ? datumMetadata(type, node) : nullptr;
            if (!actual || actual->kind != DatumKind::Scalar || !actual->codecOid ||
                (!actual->enumType && actual->actualOid == actual->codecOid)) {
                uniform = false;
                continue;
            }
            if (!first) first = actual;
            else if (first->actualOid != actual->actualOid) uniform = false;
        }
        if (!first) return {};
        if (uniform && !first->qualifiedScalarName.empty()) return first->qualifiedScalarName;
        std::vector<std::string> baseTypes;
        baseTypes.reserve(inputs.size());
        for (const auto& [type, node] : inputs)
            baseTypes.push_back(metadata.baseType(type, expressionTypeOid(node)));
        return selectCommonType(baseTypes, context);
    }

    void bindCommonScalarInput(ExprPtr& input, const std::string& spelling,
            const std::string& type, const DatumTypePtr& result) {
        if (!result) throw DbError("XX000", "conditional result type has no catalog declaration");
        const auto oid = expressionTypeOid(input.get());
        if (oid && oid == result->actualOid) return;
        if (result->enumType) {
            // Known enum inputs have already been matched by their base OID.
            // UNKNOWN strings must be checked even in an arm that is never read.
            if (spelling == "unknown") {
                if (metadata.enumType && dynamic_cast<const LiteralExpr*>(input.get())) {
                    const auto enumeration = metadata.enumType(type, result->codecOid);
                    if (enumeration) validateEnumLiteral(input.get(), *enumeration);
                }
                inferMetadataInput(input.get(), type);
            }
            return;
        }
        coerceCaseInput(input, spelling, type);
    }

    // Common type selection has already resolved catalog inputs. Looking
    // up a canonical builtin result (e.g. text) through search_path again
    // can silently substitute an unrelated user type with that name.
    std::string commonResultType(const std::string& type, const Expr* node) {
        if (const auto oid = mapBuiltinTypeNameToOid(type)) {
            valueTypeOids[node] = oid;
            return ExprHelper::canonicalResultTypeName(type);
        }
        return declaredType(type, node);
    }

    std::string declaredType(const std::string& spelling,const Expr* node) {
        const auto type=[&] {
            if(metadata.declaredType)return metadata.declaredType(spelling);
            // A metadata-free caller can resolve actual builtin identities,
            // not names in an ambient session/catalog. Caller-owned metadata
            // remains authoritative for user types and search-path lookup.
            const auto builtin=resolveDeclaredTypeName(spelling,nullptr,nullptr);
            return QueryOutputColumn{"",builtin.typeName,false,0,builtin.typeOid};
        }();
        valueTypeOids[node]=type.typeOid;
        valueTypeModifiers[node]=type.typeMod;
        // Keep static input modifiers separately from scalar type identity.
        // No user expression is evaluated to discover a recursive row type.
        const auto declaration=SQLParser::parseTypeSpecification(spelling);
        auto scalar=common_type_detail::canonical(type.type);
        if(common_type_detail::array(scalar))scalar.resize(scalar.size()-2);
        auto modifiers=declaration.typeMods;
        const auto syntax=SQLParser::toLower(declaration.typeName);
        const auto* binary=dynamic_cast<const BinaryOpExpr*>(node);
        const bool inputDeclaration=dynamic_cast<const CastExpr*>(node) || dynamic_cast<const LiteralExpr*>(node) ||
            (binary && binary->op=="::");
        if(modifiers.empty() && (syntax=="char" || syntax=="character" || syntax=="bit")) {
            const auto* literal=dynamic_cast<const LiteralExpr*>(node);
            const auto* cast=dynamic_cast<const CastExpr*>(node);
            const bool unconstrainedInput=(literal && !literal->preparedSubquery &&
                !literal->analyzedPrimitiveConstant && !literal->typeName.empty()) ||
                (cast && cast->implicit);
            // Bare typed input and implicit coercion have no length-one
            // default. Only a genuine explicit keyword CAST owns that rule.
            if(unconstrainedInput)valueTypeModifiers[node]=-1;
            else if(inputDeclaration)modifiers.push_back("1");
        }
        if(!modifiers.empty()) {
            if((scalar=="bpchar" || scalar=="varchar") && modifiers.size()==1) {
                // Static declarations are not the storage codec's allocation
                // limit. Keep a legal large modifier without allocating rows.
                int32_t length=0;
                const auto& text=modifiers.front();
                const auto converted=std::from_chars(text.data(),text.data()+text.size(),length);
                if(converted.ec==std::errc{} && converted.ptr==text.data()+text.size() &&
                   length>0 && length<=std::numeric_limits<int32_t>::max()-4)
                    valueTypeModifiers[node]=length+4;
            } else if((scalar=="time" || scalar=="timetz" || scalar=="timestamp" || scalar=="timestamptz") && modifiers.size()==1) {
                int32_t precision=0;
                const auto& text=modifiers.front();
                const auto converted=std::from_chars(text.data(),text.data()+text.size(),precision);
                if(converted.ec==std::errc{} && converted.ptr==text.data()+text.size() && precision>=0)
                    valueTypeModifiers[node]=std::min(precision,6);
            } else {
                const auto resolved=TypeRegistry::instance().applyTypeMods(scalar,modifiers);
                if(resolved.ok())valueTypeModifiers[node]=resolved.typmod;
            }
        }
        if(metadata.datumType) {
            valueTypeMetadata[node]=type.typeMetadata?type.typeMetadata:
                metadata.datumType(type.type,type.typeOid);
            valueTypeMetadata[node]=datumMetadata(type.type,node);
        }
        return type.type;
    }
    void validateDeclaredInput(const Expr* source, const std::string& spelling,
                               const std::string& resolved) {
        if (!metadata.assignmentInput) return;
        QueryOutputColumn target{"", spelling};
        if (!resolved.empty() && resolved.front() == '"') {
            const auto type = valueTypeMetadata.find(source);
            if (type != valueTypeMetadata.end() && type->second &&
                type->second->kind == DatumKind::Array &&
                type->second->actualOid != type->second->codecOid) {
                target.type = resolved;
                target.typeOid = type->second->actualOid;
                target.typeMetadata = type->second;
            }
        }
        const auto relation = metadata.assignmentInput(target, source, spelling);
        if (relation && expressionTypeOid(source) == 2205)
            literalRelationOids.emplace(source, *relation);
    }

    static std::string recordFieldInput(const DatumType& field) {
        if (!field.qualifiedScalarName.empty()) return field.qualifiedScalarName;
        if (field.kind == DatumKind::Array && field.arrayElement) {
            if (field.arrayElement->enumType)
                throw DbError("0A000", "enum array composite input is not supported");
            auto element = *field.arrayElement;
            if (field.effectiveTypeMod >= 0) element.effectiveTypeMod = field.effectiveTypeMod;
            return recordFieldInput(element) + "[]";
        }
        const auto* builtin = type_display::builtinRow(field.actualOid);
        if (!builtin) throw DbError("0A000", "composite field has no supported input declaration");
        // These grammar keywords select fixed physical builtins and use the
        // evaluator's catalog-free integer conversion path on every row.
        if (field.actualOid == 21) return "smallint";
        if (field.actualOid == 23) return "integer";
        if (field.actualOid == 20) return "bigint";
        if (field.effectiveTypeMod >= 0)
            if (const auto name = type_display::sqlBuiltinName(field.actualOid, field.effectiveTypeMod))
                return *name;
        return "pg_catalog." + quotedTypeIdentifier(builtin->typname);
    }

    static std::string recordFieldOutput(const DatumType& field) {
        if (!field.qualifiedScalarName.empty()) return field.qualifiedScalarName;
        if (field.kind == DatumKind::Array && field.arrayElement)
            return recordFieldOutput(*field.arrayElement) + "[]";
        if (field.actualOid == 18) return "\"char\"";
        if (const auto* builtin = type_display::builtinRow(field.actualOid))
            return ExprHelper::canonicalResultTypeName(builtin->typname);
        throw DbError("0A000", "composite field has no supported output declaration");
    }

    static bool namedRecordInputType(const DatumTypePtr& type) {
        return type && type->kind == DatumKind::Record && type->actualOid == type->codecOid &&
            type->actualOid != 2249 && !type->qualifiedScalarName.empty();
    }

    std::shared_ptr<const NamedRecordInputPlan> namedRecordInputPlan(DatumTypePtr declaration,
                                                                    unsigned depth = 0) {
        if (depth >= 128) throw DbError("54001", "composite text input nesting limit exceeded");
        if (const auto prior = recordInputs.find(declaration->actualOid); prior != recordInputs.end())
            return prior->second;
        auto plan = std::make_shared<NamedRecordInputPlan>();
        auto record = std::make_shared<CompoundDatum>();
        record->type = declaration;
        plan->recordMetadata = std::move(record);
        plan->fields.reserve(declaration->recordFields.size());
        for (const auto& member : declaration->recordFields) {
            auto& field = plan->fields.emplace_back();
            field.resultType = recordFieldOutput(member);
            const DatumTypePtr type(declaration, &member);
            if (member.actualOid != member.codecOid) {
                plan->literalInputAvailable = false;
                continue;
            }
            const auto element = namedRecordArrayElement(type);
            if (namedRecordInputType(type) || element) {
                if (element) field.recordArray = type;
                field.record = namedRecordInputPlan(element ? element : type, depth + 1);
                if (!field.record->literalInputAvailable) plan->literalInputAvailable = false;
            } else if (member.enumType) {
                const auto labels = metadata.enumType
                    ? metadata.enumType(member.qualifiedScalarName, member.actualOid) : std::nullopt;
                if (!labels) throw DbError("XX000", "composite enum field lost its declared labels");
                field.enumLabels = labels->labels;
            } else {
                const auto* scalar = member.kind == DatumKind::Array ? member.arrayElement.get() : &member;
                if (!scalar || scalar->kind != DatumKind::Scalar || scalar->enumType ||
                    scalar->actualOid != scalar->codecOid || !type_display::builtinRow(scalar->codecOid) ||
                    scalar->codecOid == 19 || scalar->codecOid == 2205 || scalar->codecOid == 2206) {
                    plan->literalInputAvailable = false;
                    continue;
                }
                field.inputType = recordFieldInput(member);
                if ((member.codecOid == 1042 || member.codecOid == 1043) && member.effectiveTypeMod > 4)
                    field.characterLimit = static_cast<size_t>(member.effectiveTypeMod - 4);
            }
        }
        recordInputs.emplace(declaration->actualOid, plan);
        return plan;
    }

    void bindNamedRecordText(ExprPtr& node, ExprPtr* operand, DatumTypePtr target,
                             const std::string& source, const std::string& spelling, bool assignment = false,
                             bool comparisonLiteral = false) {
        const auto element = namedRecordArrayElement(target);
        if (!namedRecordInputType(target) && !element) return;
        const auto* originalValue = operand ? operand->get() : node.get();
        const auto outputName = element ? element->qualifiedScalarName + "[]" : target->qualifiedScalarName;
        if (expressionTypeOid(originalValue) == target->actualOid || source == outputName)
            return;
        const auto base = common_type_detail::canonical(metadata.baseType
            ? metadata.baseType(source, expressionTypeOid(originalValue)) : source);
        if (base != "unknown" && (assignment || (base != "text" && base != "varchar" && base != "bpchar" && base != "name")))
            throw DbError(assignment ? "42804" : "42846", "cannot convert type " + source + " to " + target->qualifiedScalarName);
        auto input = std::make_unique<NamedRecordInputCast>();
        input->sourceBegin = node->sourceBegin;
        input->sourceEnd = node->sourceEnd;
        input->typeName = spelling;
        if (element) input->arrayDeclaration = target;
        input->inputPlan = namedRecordInputPlan(element ? element : target);
        input->operand = operand ? std::move(*operand) : std::move(node);
        if (base == "unknown" && input->inputPlan->literalInputAvailable && (!element || comparisonLiteral)) {
            const auto* literal = dynamic_cast<const LiteralExpr*>(input->operand.get());
            if (literal && !literal->preparedSubquery && literal->typeName.empty() &&
                !literal->value.empty() && (literal->value.front() == '\'' || SQLParser::toLower(literal->value) == "null")) {
                ExprEvaluator evaluator;
                input->convertedLiteral = evaluator.eval(input.get(), RowContext{});
            }
        }
        valueTypeOids[input.get()] = target->actualOid;
        valueTypeModifiers[input.get()] = -1;
        valueTypeMetadata[input.get()] = target;
        if (node) retiredCompositeProjections.push_back(std::move(node));
        node = std::move(input);
    }

    bool bindNamedRecordAssignment(ExprPtr& node, DatumTypePtr target, const std::string& inputType,
                                   const std::vector<Namespace>& scopes) {
        if (!namedRecordInputType(target)) return false;
        auto* row = dynamic_cast<RowExpr*>(node.get());
        if (row && row->constructor) {
            auto cast = std::make_unique<CastExpr>();
            cast->typeName = target->qualifiedScalarName;
            cast->sourceBegin = node->sourceBegin; cast->sourceEnd = node->sourceEnd;
            cast->operand = std::move(node);
            bindCastExpression(*cast, scopes, &inputType);
            node = std::move(cast);
        } else {
            const auto spelling = target->qualifiedScalarName;
            bindNamedRecordText(node, nullptr, std::move(target), inputType, spelling, true);
        }
        return true;
    }

    std::vector<size_t> bindRecordWritePath(const QueryOutputColumn& column,
                                            const std::vector<std::string>& names) {
        const auto* current = column.typeMetadata.get();
        std::vector<size_t> ordinals;
        if (names.size() > 128) throw DbError("54001", "composite field assignment nesting limit exceeded");
        ordinals.reserve(names.size() - 1);
        for (size_t i = 1; i < names.size(); ++i) {
            if (!current || current->kind != DatumKind::Record || current->actualOid == 2249)
                throw DbError("42804", "cannot assign to field " + names[i] + " of a non-composite value");
            if (current->actualOid != current->codecOid)
                throw DbError("0A000", "assignment through a domain over a composite type is not implemented");
            const auto name = identifier(names[i]);
            const auto& attrs = current->recordAttributes;
            const auto attr = std::find_if(attrs.begin(), attrs.end(),
                [&](const auto& a) { return a.name == name; });
            if (attr == attrs.end()) throw DbError("42703", "composite field does not exist: " + name);
            const auto ordinal = static_cast<size_t>(attr - attrs.begin());
            ordinals.push_back(ordinal);
            current = &current->recordFields.at(ordinal);
        }
        return ordinals;
    }

    void coerceRecordWrite(ExprPtr& input, const std::string& sourceType,
                           DatumTypePtr field, const std::vector<Namespace>& scopes) {
        if (bindNamedRecordAssignment(input, field, sourceType, scopes)) return;
        const auto sourceOid = expressionTypeOid(input.get());
        if (sourceOid == field->actualOid && expressionTypeModifier(input.get()) == field->effectiveTypeMod)
            return;
        const auto type = recordFieldOutput(*field);
        const auto source = common_type_detail::canonical(metadata.baseType
            ? metadata.baseType(sourceType, sourceOid) : sourceType);
        const auto* codec = type_display::builtinRow(field->codecOid);
        const auto target = common_type_detail::canonical(codec ? codec->typname : type);
        if (source != "unknown" && sourceOid != field->actualOid &&
            !common_type_detail::implicit(source, target) &&
            !(common_type_detail::category(source)=='N' && common_type_detail::category(target)=='N') &&
            !(field->kind==DatumKind::Scalar && common_type_detail::category(target)=='S') &&
            !(field->kind==DatumKind::Record && source=="record" && directCompositeConstructor(input.get())))
            throw DbError("42804", "subfield is of type " + type + " but expression is of type " + sourceType);

        auto cast = std::make_unique<RecordFieldAssignmentCast>();
        cast->typeName = recordFieldInput(*field);
        cast->implicit = true;
        cast->sourceBegin = input->sourceBegin;
        cast->sourceEnd = input->sourceEnd;
        cast->operand = std::move(input);
        if ((field->codecOid == 1042 || field->codecOid == 1043) && field->effectiveTypeMod > 4)
            cast->characterLimit = static_cast<size_t>(field->effectiveTypeMod - 4);
        bindCastExpression(*cast, scopes, &sourceType);
        // Type input for a genuine unknown literal is required even with no
        // matching rows. Do not evaluate a variable, function, or typed cast.
        if (source == "unknown" && field->kind == DatumKind::Scalar && codec &&
            field->actualOid == field->codecOid && !field->enumType) {
            const auto* literal = dynamic_cast<const LiteralExpr*>(cast->operand.get());
            if (literal && literal->typeName.empty() && !literal->preparedSubquery &&
                !literal->value.empty() && literal->value.front() == '\'') {
                ExprEvaluator evaluator;
                (void)evaluator.eval(cast.get(), RowContext{});
            }
        }
        input = std::move(cast);
    }

    void bindSubscripts(std::vector<ExprPtr>& bounds, size_t count,
                        const std::vector<Namespace>& scopes) {
        auto integer = std::make_shared<DatumType>();
        integer->actualOid = integer->codecOid = 23;
        integer->codecSize = 4;
        for (size_t i = 0; i < count; ++i) {
            auto& bound = bounds[i];
            const auto source = expression(bound, scopes);
            coerceRecordWrite(bound, source, integer, scopes);
        }
    }

    void bindArrayWrite(ArrayUpdate& write, const QueryOutputColumn& column,
                        const std::vector<Namespace>& scopes) {
        const auto& type = column.typeMetadata;
        if (!type || type->kind != DatumKind::Array || !type->arrayElement)
            throw DbError("42804", "cannot subscript type " + column.type);
        if (type->arrayElement->enumType)
            throw DbError("0A000", "enum array assignment is not implemented");
        const auto& axes = write.writes.front();
        if (axes.size() > 6) throw DbError("54000", "array has too many dimensions");
        auto& rhs = write.elements.back();
        const auto* literal = dynamic_cast<const LiteralExpr*>(rhs.get());
        if (literal && !literal->preparedSubquery && literal->typeName.empty() &&
            SQLParser::toLower(literal->value) == "default")
            throw DbError("0A000", "cannot set an array element to DEFAULT");

        bindSubscripts(write.elements, write.elements.size() - 1, scopes);

        const bool slice = ArrayUpdate::isSlice(axes);
        auto element = type->arrayElement;
        if (type->effectiveTypeMod >= 0 && type->effectiveTypeMod != element->effectiveTypeMod) {
            auto adjusted = std::make_shared<DatumType>(*element);
            adjusted->effectiveTypeMod = type->effectiveTypeMod;
            element = std::move(adjusted);
        }
        const auto source = expression(rhs, scopes);
        if (!slice) {
            coerceRecordWrite(rhs, source, element, scopes);
        } else {
            // A slice accepts the underlying array, even for a domain over
            // an array. The final column value is checked by storage.
            auto array = std::make_shared<DatumType>(*type);
            array->actualOid = array->codecOid;
            array->qualifiedScalarName.clear();
            array->arrayElement = element;
            const auto input = common_type_detail::canonical(source);
            const auto target = recordFieldInput(*array);
            if (input != "unknown" && expressionTypeOid(rhs.get()) != type->actualOid) {
                if (!common_type_detail::array(input))
                    throw DbError("42804", "array slice assignment requires an array");
                const auto base = type_display::builtinRow(element->codecOid);
                const auto to = common_type_detail::canonical(base ? base->typname : recordFieldOutput(*element));
                const auto from = input.substr(0, input.size() - 2);
                if (!common_type_detail::implicit(from, to) &&
                    !(common_type_detail::category(from) == 'N' && common_type_detail::category(to) == 'N') &&
                    common_type_detail::category(to) != 'S')
                    throw DbError("42804", "incompatible array slice element type");
            }
            auto cast = std::make_unique<ArraySliceInput>();
            cast->typeName = target;
            cast->operand = std::move(rhs);
            bindCastExpression(*cast, scopes, &source);
            rhs = std::move(cast);
        }
        write.typeMetadata = type;
    }

    static RowExpr* directCompositeConstructor(Expr* expression) {
        if (auto* cast = dynamic_cast<CastExpr*>(expression)) expression = cast->operand.get();
        else if (auto* cast = dynamic_cast<BinaryOpExpr*>(expression); cast && cast->op == "::")
            expression = cast->left.get();
        auto* row = dynamic_cast<RowExpr*>(expression);
        return row && row->constructor ? row : nullptr;
    }

    std::string bindCompositeField(BinaryOpExpr& access, const std::string& receiverType) {
        const auto* token = dynamic_cast<const LiteralExpr*>(access.right.get());
        CatalogManager::QualifiedName name;
        if (!token || !CatalogManager::parseQualifiedName(token->value, name, true) || !name.schema.empty())
            throw DbError("42601", "field selection requires a field name");
        const auto declaration = datumMetadata(receiverType, access.left.get());
        // For a literal anonymous ROW the prepared children own its shape.
        // A bare RECORD OID, in contrast, is not a usable tuple descriptor.
        const auto* row = dynamic_cast<const RowExpr*>(access.left.get());
        if (row && row->constructor && (!declaration || declaration->actualOid == 2249)) {
            for (size_t ordinal = 0; ordinal < row->elements.size(); ++ordinal) {
                if (name.name != "f" + std::to_string(ordinal + 1)) continue;
                const auto& fieldType = row->fieldTypes.at(ordinal);
                const auto* field = row->elements[ordinal].get();
                auto type = datumMetadata(fieldType, field);
                valueTypeOids[&access] = type ? type->actualOid : expressionTypeOid(field);
                valueTypeModifiers[&access] = expressionTypeModifier(field);
                valueTypeMetadata[&access] = std::move(type);
                access.compositeField = CompositeFieldBinding{ordinal, 2249, fieldType};
                return fieldType;
            }
            throw DbError("42703", "could not identify column \"" + name.name + "\" in record data type");
        }
        if (!declaration || declaration->kind != DatumKind::Record)
            throw DbError("42809", "column notation ." + name.name + " applied to type " + receiverType +
                          ", which is not a composite type");
        for (size_t ordinal = 0; ordinal < declaration->recordAttributes.size(); ++ordinal) {
            const auto& attribute = declaration->recordAttributes[ordinal];
            if (attribute.name != name.name) continue;
            const auto& field = declaration->recordFields.at(ordinal);
            const auto type = recordFieldOutput(field);
            valueTypeOids[&access] = field.actualOid;
            valueTypeModifiers[&access] = attribute.typeMod;
            valueTypeMetadata[&access] = DatumTypePtr(declaration, &field);
            access.compositeField = CompositeFieldBinding{ordinal, declaration->actualOid, type};
            return type;
        }
        throw DbError("42703", "column \"" + name.name + "\" not found in data type " + receiverType);
    }

    // A ROW constructor supplies live fields in declaration order. The
    // catalog descriptor has already excluded dropped attribute slots.
    bool bindNamedRecord(ExprPtr& operand, const Expr* cast,
                         const std::vector<Namespace>& scopes, bool operandBound = false) {
        auto* row = dynamic_cast<RowExpr*>(operand.get());
        if (!row || !row->constructor) return false;
        const auto found = valueTypeMetadata.find(cast);
        if (found == valueTypeMetadata.end()) return false;
        const auto& target = found->second;
        if (!target || target->kind != DatumKind::Record || target->qualifiedScalarName.empty() ||
            target->codecOid != target->actualOid || target->codecOid == 2249) return false;
        auto expanded = operandBound ? std::vector<std::optional<std::string>>{}
                                     : expandCompositeArguments(row->elements, scopes, true);
        auto priorTypes = operandBound ? std::move(row->fieldTypes) : std::vector<std::string>{};
        if (row->elements.size() != target->recordFields.size())
            throw DbError("42846", "wrong number of fields for composite type " + target->qualifiedScalarName);

        const auto declaration = target; // binding child expressions may update the metadata map
        row->fieldTypes.clear();
        for (size_t i = 0; i < row->elements.size(); ++i) {
            auto& field = row->elements[i];
            const auto& destination = declaration->recordFields[i];
            const auto* input = operandBound ? &priorTypes.at(i) :
                (!expanded.empty() && expanded[i] ? &*expanded[i] : nullptr);
            if (!expanded.empty() && input && common_type_detail::canonical(*input) == "unknown") {
                // An expanded UNKNOWN is a field expression, not a direct
                // literal of the outer ROW. PostgreSQL's explicit string
                // conversion still works; other targets lack a cast path.
                const auto* base = type_display::builtinRow(destination.codecOid);
                if (destination.actualOid != 705 && (!base || base->typcategory != 'S'))
                    throw DbError("XX000", "failed to find conversion function from unknown to " +
                                          recordFieldOutput(destination));
            }
            // A bound, unchanged scalar declaration has already applied its
            // input conversion. Keep that value rather than re-casting it
            // through the outer ROW. Domains and modifier changes must still
            // go through the ordinary conversion.
            if (input && destination.kind == DatumKind::Scalar && destination.actualOid == destination.codecOid &&
                type_display::builtinRow(destination.actualOid) &&
                expressionTypeOid(field.get()) == destination.actualOid &&
                expressionTypeModifier(field.get()) == destination.effectiveTypeMod) {
                row->fieldTypes.push_back(*input);
                continue;
            }
            auto conversion = std::make_unique<CastExpr>();
            conversion->typeName = recordFieldInput(destination);
            conversion->sourceBegin = field->sourceBegin;
            conversion->sourceEnd = field->sourceEnd;
            conversion->operand = std::move(field);
            row->fieldTypes.push_back(bindCastExpression(*conversion, scopes, input));
            field = std::move(conversion);
        }
        row->typeMetadata = declaration;
        auto owned = std::make_shared<CompoundDatum>();
        owned->type = declaration;
        row->resultMetadata = std::move(owned);
        valueTypeOids[row] = declaration->actualOid;
        valueTypeMetadata[row] = declaration;
        return true;
    }
    std::string bindCastExpression(CastExpr& expressionNode, const std::vector<Namespace>& scopes,
                                   const std::string* analyzedInput = nullptr, std::string* inputType = nullptr) {
        auto* cast = &expressionNode;
        std::string declaration=cast->typeName;
        const bool array=declaration.size()>=2 && declaration.compare(declaration.size()-2,2,"[]")==0;
        if(!cast->typeMods.empty()) {
            if(array)declaration.resize(declaration.size()-2);
            if (SQLParser::toLower(declaration) == "interval")
                declaration = interval_type_detail::render(declaration, cast->typeMods);
            else {
                declaration+='(';
                for(size_t i=0;i<cast->typeMods.size();++i)declaration+=(i?",":"")+cast->typeMods[i];
                declaration+=')';
            }
            if(array)declaration+="[]";
        }
        const auto type=declaredType(declaration,cast);
        if (bindNamedRecord(cast->operand, cast, scopes, analyzedInput != nullptr)) {
            if (inputType) *inputType = type;
            return type;
        }
        const auto& arrayInput = pg_lsn_cast_detail::positionArray(type) ? type : cast->typeName;
        const auto input = analyzedInput ? *analyzedInput :
            expression(cast->operand, scopes, type=="bit[]"?declaration:arrayInput);
        if (inputType) *inputType = input;
        if(common_type_detail::canonical(input)=="unknown")inferMetadataInput(cast->operand.get(),type);
        validateWalPositionCast(input, type, cast);
        validateBitCastTypes(input,type);
        validateInternalCharInputCast(input,type);
        validateIntervalInputCast(input,type);
        validateRegtypeInputCast(input,type);
        validateRecordInputCast(input,type,cast->operand.get());
        geometric_input_detail::validateUnknownInput(cast->operand.get(),cast->typeName);
        if (const auto mac=macaddr_input_detail::builtinType(cast->typeName);!mac.empty()) {
            macaddr_input_detail::validateCast(input,mac);
            macaddr_input_detail::validateUnknownInput(cast->operand.get(),cast->typeName);
        }
        if (const auto network=network_input_detail::builtinType(cast->typeName);!network.empty()) {
            network_input_detail::validateCast(input,network);
            network_input_detail::validateUnknownInput(cast->operand.get(),cast->typeName);
        }
        validateDeclaredInput(cast, cast->typeName, type);
        cast->networkCharacterCast = networkCharacterCast(cast, cast->operand.get(), declaration);
        bindEnumCast(cast,cast->operand.get(),input,cast->typeName);
        if(const auto geometry=geometric_input_detail::builtinType(cast->typeName);!geometry.empty())
            return geometry;
        return type;
    }

    std::optional<QueryEnumType> enumType(const std::string& spelling,const Expr* node) const {
        return metadata.enumType?metadata.enumType(spelling,expressionTypeOid(node)):std::nullopt;
    }
    static void validateEnumLiteral(const Expr* input,const QueryEnumType& type) {
        const auto* literal=dynamic_cast<const LiteralExpr*>(input);
        if(!literal || literal->preparedSubquery || !literal->typeName.empty())return;
        // Only the parser's genuine UNKNOWN literal is transformed. Never
        // evaluate a function, parameter, subquery or row to discover a type.
        if(ExprHelper::inferValuesResultType(literal->value)!="unknown")return;
        ExprEvaluator pure;
        const auto value=pure.eval(literal,RowContext{});
        if(!value.isNull && std::find(type.labels.begin(),type.labels.end(),value.value)==type.labels.end())
            throw DbError("22P02","invalid input value for enum "+type.typeName+": "+value.value);
    }
    NetworkCharacterCast networkCharacterCast(const Expr* cast, const Expr* input,
                                               const std::string& spelling) const {
        const auto target = expressionTypeOid(cast);
        if (target != 25 && target != 1042 && target != 1043) return {};
        auto source = expressionTypeOid(input);
        if (const auto* column = dynamic_cast<const ColumnRefExpr*>(input)) {
            if (column->binding && column->binding->typeMetadata)
                source = column->binding->typeMetadata->codecOid;
        } else if (const auto declaration = valueTypeMetadata.find(input);
                   declaration != valueTypeMetadata.end() && declaration->second) {
            source = declaration->second->codecOid;
        }
        if (source != 869 && source != 650) return {};
        const auto typmod = valueTypeModifiers.at(cast);
        const auto modifiers = SQLParser::parseTypeSpecification(spelling).typeMods;
        if (!modifiers.empty()) {
            if (target == 25) throw DbError("42601", "type modifier is not allowed for type text");
            if (modifiers.size() != 1) throw DbError("22023", "invalid character type modifier");
            if (typmod <= 4 || typmod > 10485760 + 4)
                throw DbError("22023", "character length must be between 1 and 10485760");
        }
        return {static_cast<uint16_t>(source), static_cast<uint16_t>(target), typmod};
    }
    void bindEnumCast(const Expr* expression,const Expr* input,const std::string& inputType,const std::string& spelling) {
        if(const auto type=enumType(spelling,expression)) {
            if (inputType != "unknown") {
                const auto source = enumType(inputType, input);
                if (source ? source->typeOid != type->typeOid
                           : common_type_detail::category(patternBaseType(inputType, input)) != 'S')
                    throw DbError("42846", "cannot cast type " + inputType + " to " + spelling);
            }
            validateEnumLiteral(input,*type);
            // A cast to a domain still has that domain's OID. Only the
            // conversion of its label uses the underlying enum's identity.
            if (!expressionTypeOid(expression)) valueTypeOids[expression] = type->typeOid;
            if(metadata.datumType) {
                // Enum validation uses its base codec, while a previously
                // resolved domain declaration remains the actual record field.
                const auto declared=valueTypeMetadata.find(expression);
                if(declared==valueTypeMetadata.end() || !declared->second ||
                   !declared->second->enumType || declared->second->codecOid!=type->typeOid)
                    valueTypeMetadata[expression]=metadata.datumType(type->typeName,type->typeOid);
            }
        }
    }
    static std::optional<QueryComparisonBinding> enumComparisonBinding(const std::string& rawOp,
        const std::string& leftType, const std::string& rightType,
        const std::optional<QueryEnumType>& lhs, const std::optional<QueryEnumType>& rhs) {
        if(!lhs && !rhs)return std::nullopt;
        const auto& type=lhs?*lhs:*rhs;
        if((lhs && rhs && lhs->typeOid!=rhs->typeOid) ||
           (!lhs && common_type_detail::canonical(leftType)!="unknown") ||
           (!rhs && common_type_detail::canonical(rightType)!="unknown"))
            throw DbError("42883","operator does not exist: "+leftType+" "+rawOp+" "+rightType);
        QueryComparisonBinding binding;
        binding.op=(rawOp=="IS DISTINCT FROM" || rawOp=="IS NOT DISTINCT FROM")?"=":rawOp=="!="?"<>":rawOp;
        binding.leftType=type.typeName;binding.rightType=type.typeName;
        binding.strict=true;binding.enumTypeOid=type.typeOid;binding.enumLabels=type.labels;
        binding.identity=type.identity+":"+binding.op;
        return binding;
    }
    std::optional<QueryComparisonBinding> enumComparison(const std::string& rawOp,
        ExprPtr& left,ExprPtr& right,const std::string& leftType,const std::string& rightType) {
        const auto lhs=enumType(leftType,left.get()),rhs=enumType(rightType,right.get());
        const auto domain = [&](const Expr* expr, const std::optional<QueryEnumType>& base) {
            const auto oid = expressionTypeOid(expr);
            return base && oid && oid != base->typeOid;
        };
        if (domain(left.get(), lhs) || domain(right.get(), rhs)) {
            // IS [NOT] DISTINCT FROM a bare NULL is a null test, so it
            // doesn't require a matching equality operator.
            const auto bareNull = [](const Expr* expr) {
                const auto* literal = dynamic_cast<const LiteralExpr*>(expr);
                return literal && !literal->preparedSubquery && literal->typeName.empty() &&
                    SQLParser::toLower(literal->value) == "null";
            };
            if (!((rawOp == "IS DISTINCT FROM" || rawOp == "IS NOT DISTINCT FROM") &&
                  (bareNull(left.get()) || bareNull(right.get()))))
                throw DbError("42883", "operator does not exist: " + leftType + " " + rawOp + " " + rightType);
        }
        auto binding=enumComparisonBinding(rawOp,leftType,rightType,lhs,rhs);
        if (binding && !lhs) {
            validateEnumLiteral(left.get(),*rhs);
            coerceCaseInput(left,leftType,binding->leftType);
        }
        if (binding && !rhs) {
            validateEnumLiteral(right.get(),*lhs);
            coerceCaseInput(right,rightType,binding->rightType);
        }
        return binding;
    }
    void bindSortOperator(SelectStmt::OrderByElem& key, const std::string& type, uint32_t oid,
                          DatumTypePtr declared) const {
        key.enumComparison = enumSortComparison(type, oid);
        if (key.usingOp.empty()) return;
        const auto& op = key.usingOp;
        const auto dot = op.rfind('.');
        if (dot != std::string::npos) {
            const auto schema = op.substr(0, dot);
            if (metadata.schemaExists && !metadata.schemaExists(schema))
                throw DbError("3F000", "schema does not exist: " + schema);
            throw DbError("42883", "operator does not exist: " + type + " " + op + " " + type);
        }
        const auto base = metadata.baseType ? metadata.baseType(type, oid) : type;
        auto family = ExprHelper::canonicalResultTypeName(base);
        if (!declared && metadata.datumType) declared = metadata.datumType(type, oid);
        if (key.enumComparison) {
            // anyenum requires an enum declaration for USING. A domain over it
            // has default sort support, but cannot supply two anyenum operands.
            const auto actual = declared ? declared->actualOid : oid;
            if (actual && actual != key.enumComparison->enumTypeOid)
                throw DbError("42883", "operator does not exist: " + type + " " + op + " " + type);
            family = "anyenum";
        } else if ((declared && declared->kind == DatumKind::Array) || common_type_detail::array(family)) {
            family = "anyarray";
        } else if (declared && declared->kind == DatumKind::Record) {
            family = "record";
        } else if (family == "unknown" || family == "character varying") {
            family = "text";
        } else if (family == "cidr") {
            family = "inet";
        } else if (const auto* entry = TypeRegistry::instance().findType(family)) {
            if (entry->category == TypeCategory::Range) family = "anyrange";
            if (entry->category == TypeCategory::ObjectReference) family = "oid";
        }
        if (const auto* rule = builtinSortOperators(family)) {
            if (rule->defaultBtreeOrder && (op == "<" || op == ">")) return;
            if ((family == "text" || family == "character") && (op == "~<~" || op == "~>~")) {
                key.patternOrder = family == "character" ? SelectStmt::PatternOrder::BlankPadded : SelectStmt::PatternOrder::Text;
                return;
            }
            if (family == "record" && (op == "*<" || op == "*>"))
                throw DbError("0A000", "record image ordering is not supported");
            const auto normalized = op == "!=" ? "<>" : op;
            if ((rule->defaultBtreeOrder && (normalized == "=" || normalized == "<>" || normalized == "<=" || normalized == ">=")) ||
                rule->nonOrdering.find(" " + normalized + " ") != std::string_view::npos)
                throw DbError("42809", "operator is not a valid ordering operator: " + op);
        }
        throw DbError("42883", "operator does not exist: " + type + " " + op + " " + type);
    }
    std::optional<QueryComparisonBinding> enumSortComparison(const std::string& spelling,uint32_t typeOid) const {
        const auto type=metadata.enumType?metadata.enumType(spelling,typeOid):std::nullopt;
        if(!type)return std::nullopt;
        QueryComparisonBinding binding;
        binding.op="<";binding.leftType=type->typeName;binding.rightType=type->typeName;
        binding.strict=true;binding.enumTypeOid=type->typeOid;binding.enumLabels=type->labels;
        binding.identity=type->identity+":<";
        return binding;
    }
    std::string patternBaseType(const std::string& declared,const Expr* node) const {
        return ExprHelper::canonicalResultTypeName(metadata.baseType
            ? metadata.baseType(declared,expressionTypeOid(node)) : declared);
    }
    void validateWalPositionCast(const std::string& source, const std::string& target,
                                 const Expr* declaration) const {
        if (pg_lsn_cast_detail::position(source) && metadata.baseType &&
            !mapBuiltinTypeNameToOid(target)) {
            pg_lsn_cast_detail::validate(source, patternBaseType(target, declaration));
            return;
        }
        pg_lsn_cast_detail::validate(source, target);
    }
    void resolvePattern(const std::string& op,ExprPtr& left,ExprPtr& right,
                        const std::string& leftType,const std::string& rightType) {
        const auto lhs=patternBaseType(leftType,left.get());
        const auto rhs=patternBaseType(rightType,right.get());
        const bool binary=(op=="LIKE" || op=="NOT LIKE") && (lhs=="bytea" || rhs=="bytea");
        const bool regex = op == "~" || op == "~*" || op == "!~" || op == "!~*";
        const auto textual=[regex](const std::string& type) {
            return type=="unknown" || type=="text" || type=="character varying" ||
                   type=="character" || type=="name" || (regex && type=="\"char\"");
        };
        if(binary ? ((lhs!="bytea" && lhs!="unknown") || (rhs!="bytea" && rhs!="unknown"))
                  : (!textual(lhs) || !textual(rhs)))
            throw DbError("42883","operator does not exist: "+leftType+" "+op+" "+rightType);
        const std::string target=binary?"bytea":"text";
        if (regex) {
            // COLLATE preserves the input's role as a parameter, so an
            // otherwise unknown pattern can still be declared as text.
            auto inferCollatedInput = [&](Expr* input) {
                while (auto* unary = dynamic_cast<UnaryOpExpr*>(input)) {
                    if (unary->op.rfind("COLLATE ", 0) != 0) break;
                    input = unary->operand.get();
                }
                inferMetadataInput(input, "text");
            };
            if (lhs == "unknown") inferCollatedInput(left.get());
            if (rhs == "unknown") inferCollatedInput(right.get());
        }
        if(lhs=="unknown" || binary || (regex && (lhs=="character" || lhs=="\"char\"")))
            coerceCaseInput(left,leftType,target);
        coerceCaseInput(right,rightType,target);
    }
    ExprPtr targetDefault(const Range& range, const QueryOutputColumn& column) {
        // A view column has no default in the heap catalog. Automatic
        // INSERT rewriting leaves an omitted input for the real heap column;
        // an INSTEAD OF trigger instead receives the view's own row image.
        if (range.viewQuery) return {};
        if (metadata.identityDefault) {
            const auto sequence = metadata.identityDefault(range.relationSchema,range.relationName,column.name);
            if (sequence) {
                auto value = identity_value_detail::make(*sequence);
                const std::vector<QueryBindingDatum> noDatums;
                Binder defaultBinder("",noDatums,metadata);
                const auto type = defaultBinder.expression(value,{});
                defaultBinder.coerceCaseInput(value,type,ExprHelper::canonicalResultTypeName(column.type));
                return value;
            }
        }
        if (!metadata.updateDefault) return {};
        const auto definition=metadata.updateDefault(range.relationSchema,range.relationName,column.name);
        if (!definition) return {};
        // Parse the genuine stored definition once, in an independent empty
        // value namespace. SELECT is only the parser's expression envelope;
        // no caller CTE/target/PL variable or query provider is inherited.
        SQLParser parser;
        auto parsed=parser.parseForBinding("SELECT "+*definition);
        auto* select=parsed.success?dynamic_cast<SelectStmt*>(parsed.stmt.get()):nullptr;
        if (!select || select->selectList.size()!=1 || !select->selectList.front().expr ||
            !select->selectList.front().alias.empty() || select->fromClause || select->whereClause ||
            select->having || !select->groupBy.empty() || !select->orderBy.empty() ||
            !select->ctes.empty() || select->setOpRhs || select->limit || select->offset || select->signedFetchCount)
            throw DbError("XX001","invalid stored target default expression");
        auto value=std::move(select->selectList.front().expr);
        const std::vector<QueryBindingDatum> noDatums;
        Binder defaultBinder("",noDatums,metadata);
        const auto type=defaultBinder.expression(value,{});
        if (!defaultBinder.result.sourceRanges.empty() || !defaultBinder.result.parameters.empty())
            throw DbError("0A000","stored target default cannot contain a query or parameter");
        const auto targetType=ExprHelper::canonicalResultTypeName(column.type);
        defaultBinder.coerceCaseInput(value,type,targetType);
        return value;
    }

    std::string expression(ExprPtr& node, const std::vector<Namespace>& scopes,
                           const std::string& arrayContext = {},bool allowSetReturning=false) {
        if (!node) return "unknown";
        switch (node->type) {
        case ExprType::Parameter: {
            const auto* value = static_cast<ParameterExpr*>(node.get());
            if (value->declaredType.empty()) {
                for (const auto& datum : datums) if (datum.position == value->slot + 1)
                    return parameter(node, datum);
                throw DbError("42P02", "unbound parameter " + value->toString());
            }
            if (value->slot >= result.parameters.size()) throw DbError("42P02", "invalid prepared parameter");
            return value->declaredType;
        }
        case ExprType::ColumnRef: {
            auto* column = static_cast<ColumnRefExpr*>(node.get());
            if (column->isWildcard) return "record";
            if (setOrderScope) {
                if (!column->table.empty() || !column->schema.empty())
                    throw DbError("42P01", "set ORDER BY has no branch FROM namespace");
                const QueryOutputColumn* found = nullptr;
                for (const auto& output : *setOrderScope) if (output.name == column->column) {
                    if (found) throw DbError("42702", "ORDER BY name is ambiguous");
                    found = &output;
                }
                if (!found) throw DbError("42703", "ORDER BY column does not exist: " + column->column);
                return found->type;
            }
            const QueryBindingDatum* datum = nullptr;
            for (const auto& candidate : datums) {
                if (candidate.name != column->column) continue;
                const bool qualified = !column->table.empty() || !column->schema.empty();
                if ((!qualified && candidate.visible) ||
                    (column->schema.empty() && !column->table.empty() &&
                     std::find(candidate.qualifiers.begin(), candidate.qualifiers.end(),
                               column->table) != candidate.qualifiers.end())) {
                    datum = &candidate;
                    break; // frames arrive innermost first
                }
            }
            size_t matches = 0;
            bool rangeFound = false;
            bool unsupportedNamespaceAcl = false;bool unsupportedOwnedCatalog=false;
            std::string sourceType;
            QueryColumnBinding resolved;
            for (size_t scopeDepth = 0; scopeDepth < scopes.size(); ++scopeDepth) {
                const auto& scope = scopes[scopeDepth];
                for (const auto& range : scope) {
                    if (!rangeMatches(*column, range)) continue;
                    if (!column->table.empty()) rangeFound = true;
                    if(column->column=="nspacl" && incompleteNamespaceCatalog(range)) {
                        // The real column exists in PostgreSQL, but has no
                        // owned storage here. Preserve SQL ambiguity/scope
                        // precedence before reporting that capability gap.
                        ++matches;unsupportedNamespaceAcl=true;
                    }
                    if(incompleteOwnedCatalog(range) && system_catalog::unownedColumn(
                        range.relationName,range.columns,column->column)) {++matches;unsupportedOwnedCatalog=true;}
                    for (size_t ordinal = 0; ordinal < range.columns.size(); ++ordinal) {
                        const auto& field = range.columns[ordinal];
                        if (field.name != column->column) continue;
                        if (column->table.empty() && range.hiddenUnqualified.count(field.name)) continue;
                        ++matches; sourceType = field.type;
                        valueTypeModifiers[column]=field.typeMod;
                        resolved = {scopeDepth, range.occurrence, ordinal, field.type, range.mergedUsing, field.typeOid,
                            field.typeMetadata};
                    }
                }
                if (matches || rangeFound) break; // nearest SQL level wins
            }
            // A single-column function also exposes its scalar value by its
            // range name. Ordinary column lookup has precedence over that name.
            if (!matches && column->table.empty() && column->schema.empty()) {
                for (size_t depth = 0; depth < scopes.size() && !matches; ++depth) {
                    for (const auto& range : scopes[depth]) {
                        if (range.name != column->column || !range.scalarFunctionRange) continue;
                        const auto& field = range.columns.front();
                        ++matches;
                        sourceType = field.type;
                        valueTypeModifiers[column] = field.typeMod;
                        resolved = {depth, range.occurrence, 0, field.type, false, field.typeOid,
                            field.typeMetadata};
                    }
                }
            }
            if (matches > 1 || (matches && datum && !datum->columnPrecedence))
                throw DbError("42702", "column reference \"" + column->toString() + "\" is ambiguous");
            if (matches) {
                if(unsupportedNamespaceAcl)
                    throw DbError("0A000","pg_namespace column nspacl is not implemented");
                if(unsupportedOwnedCatalog)throw DbError("0A000","catalog field has no owned value producer");
                column->binding = std::move(resolved);
                if (column->binding->sourceOrdinal < assignmentOuterCount)
                    assignmentOuterReferences.insert(column->binding->sourceOrdinal);
                noteCatalogValueRead(column->binding->sourceOrdinal, column->binding->typeOid,
                                     column->binding->columnOrdinal);
                for(auto* references:columnReferences)references->push_back(column->binding->sourceOrdinal);
                return sourceType;
            }
            if (datum) {
                return parameter(node, *datum);
            }
            if (!column->table.empty() && !rangeFound)
                throw DbError("42P01", "missing FROM-clause entry for table \"" + column->table + "\"");
            throw DbError("42703", "column \"" + column->toString() + "\" does not exist");
        }
        case ExprType::Literal: {
            auto* literal = static_cast<LiteralExpr*>(node.get());
            if (literal->arraySubquery || literal->parenthesizedQuery()) return subquery(*literal, scopes);
            if (!literal->typeName.empty()) {
                const auto type=declaredType(literal->typeName,literal);
                if (isGeometryTypeName(literal->typeName)) {
                    GeometryValue value;
                    if (!parseGeometryValue(literal->value, literal->typeName, value))
                        throw DbError("22P02", "invalid input syntax for type " + literal->typeName);
                }
                validateDeclaredInput(literal, literal->typeName, type);
                if (!type.empty() && type.front() == '"') {
                    if (const auto declaredEnum = enumType(type, literal)) {
                        auto input = *literal;
                        input.typeName.clear();
                        validateEnumLiteral(&input, *declaredEnum);
                    }
                }
                return type;
            }
            if (literal->value == "*") return "record";
            if (decimalIntegerConstant(literal->value))
                return ExprHelper::inferValuesResultType(literal->value);
            const auto tokens = SQLParser::tokenize(literal->value);
            if (tokens.empty()) return "unknown";
            if (tokens.size() != 1)
                throw DbError("0A000", "opaque expression requires structured preparation");
            const auto low = SQLParser::toLower(tokens.front());
            if (low == "default")
                throw DbError("42601", "DEFAULT is not allowed in this context");
            if (low == "true" || low == "false") return "boolean";
            if (low == "null" || tokens.front().front() == '\'') return "unknown";
            return ExprHelper::inferValuesResultType(literal->value);
        }
        case ExprType::CastExpr: {
            auto& cast = *static_cast<CastExpr*>(node.get());
            std::string input;
            const auto type = bindCastExpression(cast, scopes, nullptr, &input);
            if (const auto declaration = valueTypeMetadata.find(node.get()); declaration != valueTypeMetadata.end())
                bindNamedRecordText(node, &cast.operand, declaration->second, input, cast.typeName);
            return type;
        }
        case ExprType::UnaryOp: {
            auto* unary = static_cast<UnaryOpExpr*>(node.get());
            const auto type = expression(unary->operand, scopes);
            const auto op = SQLParser::toLower(unary->op);
            const auto* literal = dynamic_cast<const LiteralExpr*>(unary->operand.get());
            if ((op == "-" || op == "+") && literal && literal->typeName.empty() &&
                !literal->preparedSubquery && decimalIntegerConstant(literal->value)) {
                // PostgreSQL absorbs an integer constant's lexical sign
                // before choosing INT/BIGINT/NUMERIC. This is not arithmetic
                // folding: casts, parameters and routines retain runtime
                // overflow and demand semantics.
                auto signedLiteral = std::make_unique<LiteralExpr>();
                signedLiteral->value = literal->value;
                if (op == "-") {
                    if (signedLiteral->value.front() == '-') signedLiteral->value.erase(0,1);
                    else {
                        if (signedLiteral->value.front() == '+') signedLiteral->value.erase(0,1);
                        signedLiteral->value.insert(signedLiteral->value.begin(),'-');
                    }
                }
                if (signedLiteral->value == "-0") signedLiteral->value = "0";
                signedLiteral->sourceBegin = node->sourceBegin; signedLiteral->sourceEnd = node->sourceEnd;
                const auto signedType = ExprHelper::inferValuesResultType(signedLiteral->value);
                node = std::move(signedLiteral); return signedType;
            }
            if(op=="+" || op=="-") {
                const auto target=resolveBuiltinUnary(op,type);
                coerceCaseInput(unary->operand,type,target);
                return target;
            }
            if (op == "not") {
                bindBooleanOperand(unary->operand, type, "NOT");
                return declaredType("boolean", unary);
            }
            const auto unaryType=common_type_detail::canonical(type);
            if (op == "is true" || op == "is not true" || op == "is false" ||
                op == "is not false" || op == "is unknown" || op == "is not unknown") {
                if (unaryType != "boolean" && unaryType != "unknown" &&
                    patternBaseType(type, unary->operand.get()) != "boolean")
                    throw DbError("42804", "argument of " + unary->op + " must be type boolean");
                coerceCaseInput(unary->operand, type, "boolean");
                return "boolean";
            }
            if (op.rfind("collate ", 0) == 0 && metadata.expressionCollation)
                ExprEvaluator::bindExplicitCollation(*unary, ExprEvaluator::isCollatableType(type)
                    ? type : patternBaseType(type, unary->operand.get()),
                    metadata.expressionCollation);
            if (op == "~") {
                const auto base = unaryType == "unknown" || bitwise::width(unaryType) ||
                    bitwise::bitString(unaryType) ? unaryType : patternBaseType(type, unary->operand.get());
                if (base == "unknown") throw DbError("42725", "operator is not unique: ~ unknown");
                if (base != unaryType) coerceCaseInput(unary->operand, type, base);
                if (bitwise::width(base) || bitwise::bitString(base))
                    return declaredType(bitwise::bitString(base) ? "bit" : base, unary);
            }
            return op.rfind("is ", 0) == 0 ? "boolean" : type;
        }
        case ExprType::BinaryOp: {
            auto* binary = static_cast<BinaryOpExpr*>(node.get());
            const auto* castTarget = binary->op=="::" ? dynamic_cast<const LiteralExpr*>(binary->right.get()) : nullptr;
            const auto castType=castTarget?declaredType(castTarget->value,binary):std::string();
            if (castTarget && bindNamedRecord(binary->left, binary, scopes)) return castType;
            const auto& castContext = castTarget && !pg_lsn_cast_detail::positionArray(castType)
                ? castTarget->value : castType;
            const auto left = expression(binary->left, scopes, castContext);
            if (binary->op == ".") {
                if (compositeStar(binary)) throw DbError("0A000", "row expansion via * is not supported here");
                return bindCompositeField(*binary, left);
            }
            if (binary->op == "::") {
                const auto* type = dynamic_cast<const LiteralExpr*>(binary->right.get());
                if (!type) throw DbError("42601", "cast requires a type name");
                if(common_type_detail::canonical(left)=="unknown")inferMetadataInput(binary->left.get(),castType);
                validateWalPositionCast(left, castType, binary);
                validateBitCastTypes(left,castType);
                validateInternalCharInputCast(left,castType);
                validateIntervalInputCast(left,castType);
                validateRegtypeInputCast(left,castType);
                validateRecordInputCast(left,castType,binary->left.get());
                if (const auto declaration = valueTypeMetadata.find(node.get()); declaration != valueTypeMetadata.end() &&
                    (namedRecordInputType(declaration->second) || namedRecordArrayElement(declaration->second))) {
                    bindNamedRecordText(node, &binary->left, declaration->second, left, type->value);
                    return castType;
                }
                geometric_input_detail::validateUnknownInput(binary->left.get(),type->value);
                if (const auto mac=macaddr_input_detail::builtinType(type->value);!mac.empty()) {
                    macaddr_input_detail::validateCast(left,mac);
                    macaddr_input_detail::validateUnknownInput(binary->left.get(),type->value);
                }
                if (const auto network=network_input_detail::builtinType(type->value);!network.empty()) {
                    network_input_detail::validateCast(left,network);
                    network_input_detail::validateUnknownInput(binary->left.get(),type->value);
                }
                validateDeclaredInput(binary, type->value, castType);
                binary->networkCharacterCast = networkCharacterCast(binary, binary->left.get(), type->value);
                bindEnumCast(binary,binary->left.get(),left,type->value);
                if(const auto geometry=geometric_input_detail::builtinType(type->value);!geometry.empty())
                    return geometry;
                return castType; // grammar type, not a SQL value namespace
            }
            // Slice bounds are this parser's retained grammar envelope, not
            // an opaque SQL value/name expression (analogous to ::'s label).
            const auto right = binary->op=="[:]"?std::string("unknown"):expression(binary->right, scopes);
            if (binary->op == "AND" || binary->op == "OR") {
                bindBooleanOperand(binary->left, left, binary->op);
                bindBooleanOperand(binary->right, right, binary->op);
                return declaredType("boolean", binary);
            }
            static const std::set<std::string> rowOperators = {"=","<>","!=","<",">","<=",">="};
            const auto* leftConstructor = dynamic_cast<RowExpr*>(binary->left.get());
            auto* rightRow = dynamic_cast<RowExpr*>(binary->right.get());
            if (leftConstructor && leftConstructor->constructor && rightRow) {
                auto* lhs = static_cast<RowExpr*>(binary->left.get());
                if (rightRow->constructor && rowOperators.count(binary->op)) {
                    binary->rowComparison = true;
                    binary->rowComparisons = {rowPairBindings(*lhs,*rightRow,binary->op)};
                    return "boolean";
                }
                const auto operation = SQLParser::toLower(binary->op);
                if (!rightRow->constructor && (operation == "in" || operation == "not in") &&
                    std::all_of(rightRow->elements.begin(),rightRow->elements.end(),[](const auto& member) {
                        const auto* row = dynamic_cast<const RowExpr*>(member.get());
                        return row && row->constructor;
                    })) {
                    binary->rowComparison = true;
                    for (auto& member : rightRow->elements)
                        binary->rowComparisons.push_back(rowPairBindings(*lhs,
                            *static_cast<RowExpr*>(member.get()),"="));
                    return "boolean";
                }
            }
            if(binary->op=="[]" || binary->op=="[:]") {
                const Expr* receiver=binary->left.get();
                if(binary->op=="[]")while(const auto* item=dynamic_cast<const BinaryOpExpr*>(receiver)) {
                    if(item->op!="[]")break;
                    receiver=item->left.get();
                }
                auto type=ExprHelper::inferParsedResultType(receiver,{});
                const auto* vectorArray = catalog_vector::arrayType(type);
                if (vectorArray) type = vectorArray;
                const auto declaration = vectorArray ? DatumTypePtr{} : datumMetadata(type,receiver);
                const bool domainArray = declaration && declaration->kind == DatumKind::Array &&
                    declaration->actualOid != declaration->codecOid && declaration->arrayElement;
                if (domainArray && arrayElement(type).empty()) {
                    const auto base = builtinArrayBase(declaration);
                    if (!base.empty()) type = base;
                }
                const auto element=arrayElement(type);
                if(element.empty())throw DbError("42804","cannot subscript a non-array value");
                if(binary->op=="[]") {
                    coerceCaseInput(binary->right,right,"integer");
                    if(declaration && declaration->kind==DatumKind::Array &&
                       declaration->arrayElement && declaration->arrayElement->actualOid) {
                        auto elementDeclaration=declaration->arrayElement;
                        // A genuine non-domain array typmod also describes
                        // its non-domain scalar element (e.g. CHAR(2)).
                        // Domain element declarations keep their own metadata.
                        if(declaration->actualOid==declaration->codecOid &&
                           elementDeclaration->actualOid==elementDeclaration->codecOid &&
                           elementDeclaration->kind==DatumKind::Scalar &&
                           declaration->effectiveTypeMod>=0 &&
                           elementDeclaration->effectiveTypeMod!=declaration->effectiveTypeMod) {
                            auto adjusted=std::make_shared<DatumType>(*elementDeclaration);
                            adjusted->effectiveTypeMod=declaration->effectiveTypeMod;
                            elementDeclaration=std::move(adjusted);
                        }
                        valueTypeOids[binary]=elementDeclaration->actualOid;
                        valueTypeModifiers[binary]=elementDeclaration->effectiveTypeMod;
                        valueTypeMetadata[binary]=std::move(elementDeclaration);
                    }
                } else {
                    auto* slice = dynamic_cast<ArraySliceBounds*>(binary->right.get());
                    if (!slice) throw DbError("XX000", "missing array slice bounds");
                    if (slice->axes.size() > 6) throw DbError("54000", "array has too many dimensions");
                    bindSubscripts(slice->elements, slice->elements.size(), scopes);
                    // Subscripting a domain uses its base array. The slice
                    // owns new contents and has the base array's identity.
                    valueTypeModifiers[binary]=expressionTypeModifier(receiver);
                    if (domainArray && metadata.datumType) {
                        const auto base = metadata.datumType(type, declaration->codecOid);
                        if (base && base->kind == DatumKind::Array && base->actualOid == declaration->codecOid) {
                            auto adjusted = std::make_shared<DatumType>(*base);
                            adjusted->effectiveTypeMod = declaration->effectiveTypeMod;
                            valueTypeModifiers[binary] = adjusted->effectiveTypeMod;
                            valueTypeOids[binary] = adjusted->actualOid;
                            valueTypeMetadata[binary] = std::move(adjusted);
                        }
                    }
                    if(declaration && declaration->kind==DatumKind::Array &&
                       declaration->actualOid==declaration->codecOid) {
                        valueTypeOids[binary]=declaration->actualOid;
                        valueTypeMetadata[binary]=declaration;
                    }
                }
                return binary->op=="[]"?element:type;
            }
            if (patternOperator(binary->op) || binary->op == "~" || binary->op == "~*" ||
                binary->op == "!~" || binary->op == "!~*") {
                resolvePattern(binary->op,binary->left,binary->right,left,right);
                return "boolean";
            }
            if (binary->op=="||") {
                binary->arrayConcat = ExprHelper::resolveArrayConcatTypes(left,right,true);
                if (binary->arrayConcat) {
                    if(common_type_detail::canonical(left)=="unknown")inferMetadataInput(binary->left.get(),binary->arrayConcat->leftType);
                    if(common_type_detail::canonical(right)=="unknown")inferMetadataInput(binary->right.get(),binary->arrayConcat->rightType);
                    validateArrayConstant(binary->left.get(),binary->arrayConcat->leftType);
                    validateArrayConstant(binary->right.get(),binary->arrayConcat->rightType);
                    if (metadata.assignmentInput) {
                        metadata.assignmentInput({"",binary->arrayConcat->leftType},binary->left.get(),left);
                        metadata.assignmentInput({"",binary->arrayConcat->rightType},binary->right.get(),right);
                    }
                    return declaredType(binary->arrayConcat->elementType + "[]",binary);
                }
                auto concatLeft=common_type_detail::canonical(left);
                auto concatRight=common_type_detail::canonical(right);
                const auto bit=[](const std::string& type) {
                    return type=="bit" || type=="bit varying";
                };
                const auto unknownLeaf=[](const Expr* expression) {
                    const auto* literal=dynamic_cast<const LiteralExpr*>(expression);
                    return dynamic_cast<const ParameterExpr*>(expression) ||
                        (literal && literal->typeName.empty() && !literal->preparedSubquery);
                };
                // A genuine UNKNOWN literal/parameter takes the other known
                // byte/bit input codec. Never evaluate a routine or query to
                // discover a type, nor treat an opaque callback as a literal.
                if (concatLeft=="unknown" && unknownLeaf(binary->left.get()) &&
                    (concatRight=="bytea" || concatRight=="jsonb" || concatRight=="tsvector" || bit(concatRight))) {
                    concatLeft=bit(concatRight)?"bit varying":concatRight;
                    coerceCaseInput(binary->left,left,concatLeft);
                }
                if (concatRight=="unknown" && unknownLeaf(binary->right.get()) &&
                    (concatLeft=="bytea" || concatLeft=="jsonb" || concatLeft=="tsvector" || bit(concatLeft))) {
                    concatRight=bit(concatLeft)?"bit varying":concatLeft;
                    coerceCaseInput(binary->right,right,concatRight);
                }
                if (bit(concatLeft) && bit(concatRight))
                    return declaredType("bit varying",binary);
                if (concatLeft=="bytea" && concatRight=="bytea")
                    return declaredType("bytea",binary);
                if (concatLeft=="jsonb" && concatRight=="jsonb")
                    return declaredType("jsonb",binary);
                if ((concatLeft=="jsonb" && common_type_detail::category(concatRight)!='S') ||
                    (concatRight=="jsonb" && common_type_detail::category(concatLeft)!='S'))
                    throw DbError("42883","operator does not exist for jsonb and non-jsonb operands");
                if (concatLeft=="tsvector" && concatRight=="tsvector")
                    return declaredType("tsvector",binary);
                if ((concatLeft=="tsvector" && common_type_detail::category(concatRight)!='S') ||
                    (concatRight=="tsvector" && common_type_detail::category(concatLeft)!='S'))
                    throw DbError("42883","operator does not exist for tsvector and non-tsvector operands");
                if(concatLeft=="unknown")inferMetadataInput(binary->left.get(),"text");
                if(concatRight=="unknown")inferMetadataInput(binary->right.get(),"text");
                return declaredType("text",binary);
            }
            static const std::set<std::string> predicates = {"=", "<>", "!=", "<", ">", "<=", ">=",
                "AND", "OR", "LIKE", "NOT LIKE", "ILIKE", "NOT ILIKE",
                "SIMILAR TO", "NOT SIMILAR TO", "IN", "NOT IN", "IS DISTINCT FROM", "IS NOT DISTINCT FROM", "@@",
                "&&", "<<=", ">>=", "@>", "<@"};
            static const std::set<std::string> comparisons={"=","<>","!=","<",">","<=",">=","IS DISTINCT FROM","IS NOT DISTINCT FROM"};
            const auto leftBase=ExprHelper::canonicalResultTypeName(left);
            const auto rightBase=ExprHelper::canonicalResultTypeName(right);
            if(comparisons.count(binary->op)) {
                const auto leftDeclaration = common_type_detail::array(leftBase) ? datumMetadata(left, binary->left.get()) : DatumTypePtr{};
                const auto rightDeclaration = common_type_detail::array(rightBase) ? datumMetadata(right, binary->right.get()) : DatumTypePtr{};
                const auto leftRecordArray = namedRecordArrayElement(leftDeclaration);
                const auto rightRecordArray = namedRecordArrayElement(rightDeclaration);
                const auto parameterNeedsType = [](const Expr* expression, const std::string& type) {
                    return type == "unknown" && dynamic_cast<const ParameterExpr*>(expression);
                };
                if ((leftRecordArray || rightRecordArray) && !parameterNeedsType(binary->left.get(), left) &&
                    !parameterNeedsType(binary->right.get(), right)) {
                    const auto source = leftRecordArray ? leftDeclaration : rightDeclaration;
                    const auto targetName = (leftRecordArray ? leftRecordArray : rightRecordArray)->qualifiedScalarName + "[]";
                    const auto literal = [](const Expr* expression, const std::string& type) {
                        const auto* value = dynamic_cast<const LiteralExpr*>(expression);
                        return type == "unknown" && value && value->typeName.empty() && !value->preparedSubquery;
                    };
                    if (!leftRecordArray && literal(binary->left.get(), left))
                        bindNamedRecordText(binary->left, nullptr, source, left, targetName, false, true);
                    else if (!rightRecordArray && literal(binary->right.get(), right))
                        bindNamedRecordText(binary->right, nullptr, source, right, targetName, false, true);
                    else if (!leftRecordArray || !rightRecordArray || leftDeclaration->actualOid != rightDeclaration->actualOid)
                        throw DbError("42883", "operator does not exist: " + left + " " + binary->op + " " + right);
                    QueryComparisonBinding binding;
                    binding.identity = std::string(namedRecordArrayComparison) + std::to_string(source->actualOid);
                    binding.op = binary->op == "IS DISTINCT FROM" || binary->op == "IS NOT DISTINCT FROM" ? "=" : binary->op;
                    binding.leftType = binding.rightType = targetName;
                    binding.strict = true;
                    binary->comparison = std::move(binding);
                    return "boolean";
                }
                binary->comparison=enumComparison(binary->op,binary->left,binary->right,left,right);
                const auto metadataInput=[](const Expr* value) {
                    const auto* input=dynamic_cast<const ParameterExpr*>(value);
                    return input && input->origin==ParameterOrigin::MetadataPlaceholder &&
                        common_type_detail::canonical(input->declaredType)=="unknown";
                };
                const bool zonedClock = leftBase=="timetz" || rightBase=="timetz";
                const bool objectNumber = leftBase == "oid" || rightBase == "oid";
                const bool walPositions = pg_lsn_cast_detail::positionArray(leftBase) ||
                    pg_lsn_cast_detail::positionArray(rightBase);
                if(!binary->comparison && (zonedClock || objectNumber || walPositions || metadataInput(binary->left.get()) ||
                                           metadataInput(binary->right.get()))) {
                    const auto operation = (zonedClock || objectNumber || walPositions) &&
                        (binary->op=="IS DISTINCT FROM" || binary->op=="IS NOT DISTINCT FROM") ? "=" : binary->op;
                    const auto selected=ExprEvaluator::resolveComparison(operation,left,right);
                    inferMetadataInput(binary->left.get(),selected.leftType);
                    inferMetadataInput(binary->right.get(),selected.rightType);
                    if(zonedClock || walPositions) binary->comparison=selected;
                }
                // Integer input functions transform genuine UNKNOWN SQL
                // literals during binding, even if no source row is demanded.
                // Parameters, routines, typed casts and query children are
                // not constants and must remain runtime expression sites.
                const auto integer=[](const std::string& type) {
                    const auto canonical=common_type_detail::canonical(type);
                    return canonical=="smallint" || canonical=="integer" || canonical=="bigint" || canonical=="oid";
                };
                const auto unknownLiteral=[](const Expr* input) {
                    const auto* literal=dynamic_cast<const LiteralExpr*>(input);
                    return literal && !literal->preparedSubquery && literal->typeName.empty() &&
                        ExprHelper::inferValuesResultType(literal->value)=="unknown";
                };
                const auto integerInput=[&](ExprPtr& input,const std::string& target) {
                    auto* literal=static_cast<LiteralExpr*>(input.get());
                    if(metadata.assignmentInput)metadata.assignmentInput({"",target},literal,"unknown");
                    ExprEvaluator pure;auto inputValue=pure.eval(literal,RowContext{});
                    inputValue.typeName="unknown"; // actual untyped SQL literal, not a runtime string column
                    const auto value=ExprEvaluator::transformUnknownIntegerInput(inputValue,target);
                    // PostgreSQL transforms UNKNOWN into a typed Const, not
                    // a runtime CAST. Retain this literal's original source
                    // coordinates and keep the established physical/index
                    // receiver instead of requesting a different query graph.
                    literal->typeName=target;
                    literal->analyzedPrimitiveConstant=true;
                    if(!value.isNull)literal->value=value.value;
                };
                if(!binary->comparison && integer(left) && right=="unknown" && unknownLiteral(binary->right.get()))
                    integerInput(binary->right,common_type_detail::canonical(left));
                else if(!binary->comparison && integer(right) && left=="unknown" && unknownLiteral(binary->left.get()))
                    integerInput(binary->left,common_type_detail::canonical(right));
                if (!binary->comparison && leftBase == "oid" && rightBase == "oid") {
                    bindOidComparisonConstant(binary->left);
                    bindOidComparisonConstant(binary->right);
                }
            }
            const bool bitOperand=leftBase=="bit" || leftBase=="bit varying" ||
                                  rightBase=="bit" || rightBase=="bit varying";
            static const std::set<std::string> bitComparisons={"=","<>","!=","<",">","<=",">="};
            const bool typeReference=regtype_cast_detail::reference(leftBase) || regtype_cast_detail::reference(rightBase);
            if((bitOperand || typeReference) && bitComparisons.count(binary->op)) {
                const auto comparison=ExprEvaluator::resolveComparison(binary->op,left,right);
                if (binary->op == "=" && !binary->comparison &&
                    comparison.leftType == "oid" && comparison.rightType == "oid" &&
                    ((expressionTypeOid(binary->left.get()) == 26 &&
                      useLiteralRelationOid(binary->right, binary->right.get())) ||
                     (expressionTypeOid(binary->right.get()) == 26 &&
                      useLiteralRelationOid(binary->left, binary->left.get()))))
                    return declaredType("boolean", binary);
                if(typeReference)binary->comparison=comparison;
                coerceCaseInput(binary->left,left,comparison.leftType);
                coerceCaseInput(binary->right,right,comparison.rightType);
            }
            const auto operation=SQLParser::toLower(binary->op);
            if((operation=="in" || operation=="not in") && dynamic_cast<RowExpr*>(binary->right.get())) {
                auto* list=static_cast<RowExpr*>(binary->right.get());
                if (!list->constructor) {
                    const auto arrayType = [&](const Expr* value, const std::string& type) -> DatumTypePtr {
                        if (!common_type_detail::array(ExprHelper::canonicalResultTypeName(type))) return {};
                        auto declaration = datumMetadata(type, value);
                        return namedRecordArrayElement(declaration) ? declaration : DatumTypePtr{};
                    };
                    const auto leftArray = arrayType(binary->left.get(), left);
                    auto target = leftArray;
                    std::vector<DatumTypePtr> members;
                    members.reserve(list->elements.size());
                    for (size_t i = 0; i < list->elements.size(); ++i) {
                        auto array = arrayType(list->elements[i].get(), list->fieldTypes[i]);
                        if (!target && array) target = array;
                        members.push_back(std::move(array));
                    }
                    // Keep the existing statement parameter admission path.
                    // This list binding is for expressions with known types
                    // and the ordinary SQL UNKNOWN literal conversion.
                    const auto unresolvedParameter = [](const Expr* expr, const std::string& type) {
                        return type == "unknown" && dynamic_cast<const ParameterExpr*>(expr);
                    };
                    bool hasUnresolved = unresolvedParameter(binary->left.get(), left);
                    for (size_t i = 0; target && !hasUnresolved && i < members.size(); ++i)
                        hasUnresolved = unresolvedParameter(list->elements[i].get(), list->fieldTypes[i]);
                    if (target && !hasUnresolved) {
                        const auto type = target->arrayElement->qualifiedScalarName + "[]";
                        const auto coerce = [&](ExprPtr& value, const std::string& source, const DatumTypePtr& array) {
                            if (array && array->actualOid == target->actualOid) return;
                            const auto* literal = dynamic_cast<const LiteralExpr*>(value.get());
                            if (source != "unknown" || !literal || !literal->typeName.empty() || literal->preparedSubquery)
                                throw DbError("42883", "operator does not exist for record arrays with different operand types");
                            bindNamedRecordText(value, nullptr, target, source, type, false, true);
                        };
                        coerce(binary->left, left, leftArray);
                        for (size_t i = 0; i < members.size(); ++i)
                            coerce(list->elements[i], list->fieldTypes[i], members[i]);
                        QueryComparisonBinding comparison;
                        comparison.identity = std::string(namedRecordArrayComparison) + std::to_string(target->actualOid);
                        comparison.op = "=";
                        comparison.leftType = comparison.rightType = type;
                        comparison.strict = true;
                        binary->comparison = std::move(comparison);
                        return declaredType("boolean", binary);
                    }
                }
                std::string listLeftType=leftBase;
                std::string bitMemberType;
                bool mixedKnownTypes=false;
                for(const auto& member:list->elements) {
                    const auto memberType=ExprHelper::canonicalResultTypeName(ExprHelper::inferParsedInputType(member.get(),{}));
                    if(memberType=="bit" || memberType=="bit varying")bitMemberType=memberType;
                    else if(memberType!="unknown")mixedKnownTypes=true;
                }
                if(listLeftType=="unknown" && !bitMemberType.empty() && mixedKnownTypes &&
                   dynamic_cast<ParameterExpr*>(binary->left.get())) {
                    for(const auto& member:list->elements) {
                        const auto memberType=ExprHelper::canonicalResultTypeName(ExprHelper::inferParsedInputType(member.get(),{}));
                        if(memberType=="unknown")continue;
                        const auto target=ExprEvaluator::resolveComparison("=","unknown",memberType).leftType;
                        if(target!="bit" && target!="bit varying")
                            throw DbError("42P08","inconsistent types deduced for parameter");
                    }
                }
                if(listLeftType=="unknown" && !bitMemberType.empty() && !mixedKnownTypes) {
                    const auto comparison=ExprEvaluator::resolveComparison("=",listLeftType,bitMemberType);
                    coerceCaseInput(binary->left,listLeftType,comparison.leftType);
                    listLeftType=comparison.leftType;
                }
                for(auto& member:list->elements) {
                    const auto memberType=ExprHelper::canonicalResultTypeName(ExprHelper::inferParsedInputType(member.get(),{}));
                    if (listLeftType=="boolean" || memberType=="boolean")
                        (void)ExprEvaluator::resolveComparison("=",listLeftType,memberType);
                    if(!(listLeftType=="unknown" && !bitMemberType.empty()) &&
                       listLeftType!="bit" && listLeftType!="bit varying" &&
                       memberType!="bit" && memberType!="bit varying")continue;
                    const auto comparison=ExprEvaluator::resolveComparison("=",listLeftType,memberType);
                    if(listLeftType=="unknown") {
                        if(const auto* literal=dynamic_cast<const LiteralExpr*>(binary->left.get());
                           literal && literal->typeName.empty() && !literal->preparedSubquery) {
                            CastExpr conversion;conversion.typeName=comparison.leftType;conversion.implicit=true;
                            conversion.operand=std::make_unique<LiteralExpr>(*literal);
                            ExprEvaluator pure;(void)pure.eval(&conversion,RowContext{});
                        }
                    }
                    coerceCaseInput(member,memberType,comparison.rightType);
                }
            }
            if (bitwise::binary(operation)) {
                const auto baseType = [&](const std::string& type, const Expr* operand) {
                    return type == "unknown" || bitwise::width(type) || bitwise::bitString(type)
                        ? type : patternBaseType(type, operand);
                };
                const auto lhs = baseType(leftBase, binary->left.get());
                const auto rhs = baseType(rightBase, binary->right.get());
                if (bitwise::shift(operation) && (lhs == "inet" || lhs == "cidr") &&
                    (rhs == "inet" || rhs == "cidr")) return declaredType("boolean", binary);
                if (const auto signature = bitwise::resolve(operation, lhs, rhs)) {
                    if (lhs == "unknown" || lhs != leftBase)
                        coerceCaseInput(binary->left, left, signature->left);
                    if (rhs == "unknown" || rhs != rightBase)
                        coerceCaseInput(binary->right, right, signature->right);
                    return declaredType(signature->left, binary);
                }
            }
            if (leftBase=="jsonb" && (operation=="->>" || operation=="#>>"))
                return declaredType("text",binary);
            // A predicate's result identity is the catalog-owned boolean,
            // not either input OID (and not an untyped label with OID zero).
            const auto unknownMetadata=[](const Expr* expression) {
                const auto* parameter=dynamic_cast<const ParameterExpr*>(expression);
                return parameter && parameter->origin==ParameterOrigin::MetadataPlaceholder &&
                    common_type_detail::canonical(parameter->declaredType)=="unknown";
            };
            if(common_type_detail::canonical(left)=="unknown" && common_type_detail::canonical(right)=="unknown" &&
               (unknownMetadata(binary->left.get()) || unknownMetadata(binary->right.get())) &&
               (binary->op=="+" || binary->op=="-" || binary->op=="*" || binary->op=="/" || binary->op=="%" || binary->op=="^"))
                throw DbError("42725","operator is not unique: unknown "+binary->op+" unknown");
            const bool walOperand = left == "pg_lsn" || right == "pg_lsn" ||
                left == "pg_catalog.pg_lsn" || right == "pg_catalog.pg_lsn";
            if (const auto wal = walOperand ? arithmetic_detail::walPositionOperands(binary->op,
                    arithmetic_detail::numericTypeName(left), arithmetic_detail::numericTypeName(right)) : std::nullopt) {
                const auto coerce = [&](ExprPtr& operand, const std::string& from, const char* to) {
                    if (common_type_detail::canonical(from) != "unknown") return;
                    const auto* parameter = dynamic_cast<const ParameterExpr*>(operand.get());
                    if (parameter && inferMetadataInput(operand.get(), to)) {
                        result.walArithmeticParameters.insert(parameter->slot);
                    } else {
                        coerceCaseInput(operand, from, to);
                    }
                };
                coerce(binary->left,left,wal->left);
                coerce(binary->right,right,wal->right);
                return declaredType(std::string_view(wal->result) == "pg_lsn"
                    ? "pg_catalog.pg_lsn" : wal->result,binary);
            }
            if(const auto type=arithmetic_detail::resultType(binary->op,left,right)) {
                if(common_type_detail::canonical(left)=="unknown")inferMetadataInput(binary->left.get(),right);
                if(common_type_detail::canonical(right)=="unknown")inferMetadataInput(binary->right.get(),left);
                return declaredType(*type,binary);
            }
            return predicates.count(binary->op) ? declaredType("boolean",binary) : left;
        }
        case ExprType::QuantifiedComparison: {
            auto* quantified = static_cast<QuantifiedComparisonExpr*>(node.get());
            const auto left = expression(quantified->left, scopes);
            auto* record = dynamic_cast<RowExpr*>(quantified->left.get());
            auto* child = dynamic_cast<LiteralExpr*>(quantified->right.get());
            if (record && record->constructor && child && child->parenthesizedQuery()) {
                subquery(*child, scopes, SubqueryUse::Rows);
                const auto& columns = result.statementOutputs.at(child->preparedSubquery.get());
                if (columns.size() != record->elements.size())
                    throw DbError("42601", columns.size() > record->elements.size() ?
                        "subquery has too many columns" : "subquery has too few columns");
                if (columns.empty()) throw DbError("0A000", "cannot compare rows of zero length");
                const auto* select = dynamic_cast<const SelectStmt*>(child->preparedSubquery.get());
                const auto projections = result.projectionBindings.find(select);
                quantified->rowComparisons.reserve(columns.size());
                for (size_t i = 0; i < columns.size(); ++i) {
                    auto& operand = record->elements[i];
                    const auto& leftType = record->fieldTypes[i];
                    const auto& field = columns[i];
                    const auto lhs = enumType(leftType, operand.get());
                    const auto rhs = metadata.enumType ? metadata.enumType(field.type, field.typeOid) : std::nullopt;
                    auto binding = enumComparisonBinding(quantified->op, leftType, field.type, lhs, rhs);
                    if (!binding)
                        binding = ExprEvaluator::resolveComparison(quantified->op, leftType, field.type);
                    if (leftType == "unknown") {
                        if (rhs) validateEnumLiteral(operand.get(), *rhs);
                        coerceCaseInput(operand, leftType, binding->leftType);
                    }
                    const auto lcollation = ExprEvaluator::analyzeExplicitResultCollation(operand.get());
                    auto rcollation = std::string{};
                    if (projections != result.projectionBindings.end() && i < projections->second.size())
                        rcollation = ExprEvaluator::analyzeExplicitResultCollation(projections->second[i].expression);
                    if (!lcollation.empty() && !rcollation.empty() && lcollation != rcollation)
                        throw DbError("42P21", "collation mismatch between explicit collations");
                    binding->collation = lcollation.empty() ? rcollation : lcollation;
                    quantified->rowComparisons.push_back(std::move(*binding));
                }
                return "boolean";
            }
            auto right = expression(quantified->right, scopes);
            const bool query = quantified->comparesQueryRows();
            if(query && right=="unknown") {
                // A SELECT output finalizes UNKNOWN as TEXT before resolving
                // the outer operator (unlike an ARRAY's context argument).
                right="text";
                auto* child=dynamic_cast<SelectStmt*>(quantified->right->preparedSubquery.get());
                if(!child)throw DbError("42601","quantified child requires SELECT/VALUES");
                if(child->command==SqlCommand::Values) {
                    for(auto& row:child->valuesRows) {
                        if(row.size()!=1)throw DbError("42601","subquery must return only one column");
                        coerceCaseInput(row.front(),"unknown",right);
                    }
                } else {
                    if(child->selectList.size()!=1)throw DbError("42601","subquery must return only one column");
                    coerceCaseInput(child->selectList.front().expr,"unknown",right);
                }
                result.statementOutputs.at(child).front().type=right;
                static_cast<LiteralExpr*>(quantified->right.get())->typeName=right;
            }
            const auto element = query ? right : arrayElement(right);
            if (element.empty()) throw DbError("42809", "op ANY/ALL (array) requires array on right side");
            quantified->comparison = ExprEvaluator::resolveComparison(quantified->op,left,element);
            // Operator input conversion of a genuine UNKNOWN literal belongs
            // to analysis, before publishing any result descriptor. This does
            // not evaluate a parameter, function, row or child query.
            if (left == "unknown")
                coerceCaseInput(quantified->left, left, quantified->comparison->leftType);
            const auto lcollation = ExprEvaluator::analyzeExplicitResultCollation(quantified->left.get());
            const auto rcollation = ExprEvaluator::analyzeExplicitResultCollation(quantified->right.get());
            if (!lcollation.empty() && !rcollation.empty() && lcollation != rcollation)
                throw DbError("42P21", "collation mismatch between explicit collations");
            quantified->comparison->collation = lcollation.empty() ? rcollation : lcollation;
            if (metadata.assignmentInput) {
                metadata.assignmentInput({"",quantified->comparison->leftType},quantified->left.get(),left);
                // A child SQL output is already prepared at its own boundary.
                if (!query) metadata.assignmentInput({"",right},quantified->right.get(),right);
            }
            return "boolean";
        }
        case ExprType::FunctionCall: {
            auto* call = static_cast<FunctionCallExpr*>(node.get());
            if (isMergeAction(*call)) {
                const auto& name = mergeActionRangeName();
                const bool visible = std::any_of(scopes.begin(), scopes.end(), [&](const auto& scope) {
                    return std::any_of(scope.begin(), scope.end(), [&](const auto& range) {
                        return range.name == name;
                    });
                });
                if (!visible)
                    throw DbError("42601", "MERGE_ACTION() can only be used in the RETURNING list of a MERGE command");
                auto action = std::make_unique<ColumnRefExpr>();
                action->table = name;
                action->column = "merge_action";
                action->sourceBegin = call->sourceBegin;
                action->sourceEnd = call->sourceEnd;
                node = std::move(action);
                return expression(node, scopes);
            }
            if (identity_value_detail::bound(call)) {
                identity_value_detail::validate(*call);
                call->resolvedResultType = "bigint";
                valueTypeOids[call] = mapBuiltinTypeNameToOid("bigint");
                return call->resolvedResultType;
            }
            if(call->sqlValue!=FunctionCallExpr::SqlValue::None) {
                sql_value_detail::validate(*call);
                call->resolvedResultType=sql_value_detail::type(call->sqlValue);
                valueTypeOids[call]=mapBuiltinTypeNameToOid(call->resolvedResultType);
                return call->resolvedResultType;
            }
            std::vector<size_t> functionReferences;
            const auto grammarOperation = SQLParser::toLower(call->funcName);
            const bool groupingOperation = call->schema.empty() && grammarOperation == "grouping";
            const bool collectReferences = groupingOperation || !expressionContexts.empty();
            if(collectReferences)columnReferences.push_back(&functionReferences);
            struct RestoreFunctionReferences {
                std::vector<std::vector<size_t>*>& stack;bool active;
                ~RestoreFunctionReferences(){if(active)stack.pop_back();}
            } restoreFunctionReferences{columnReferences,collectReferences};
            // The legacy parser encodes an in-call ORDER BY as a synthetic
            // unquoted literal argument. It is a call role, not a SQL value.
            // Normalize only these declared numeric-function carriers; other aggregate owners keep
            // their existing representation and no parser grammar is changed.
            CatalogManager::QualifiedName scaleName;
            if(CatalogManager::parseQualifiedName(call->funcName,scaleName,true) &&
               (isNumericScaleScalarName(SQLParser::toLower(scaleName.name)) || SQLParser::toLower(scaleName.name)=="gcd" || SQLParser::toLower(scaleName.name)=="lcm" || SQLParser::toLower(scaleName.name)=="factorial") && !call->args.empty()) {
                const auto* order=dynamic_cast<const LiteralExpr*>(call->args.back().get());
                if(order && order->sourceBegin==std::string::npos &&
                   order->typeName.empty() && order->value.rfind("ORDER BY ",0)==0) {
                    call->orderBy=order->value;
                    call->args.pop_back();
                }
            }
            if (betweenSyntax(*call) && call->args.size() == 3) {
                for (const auto& argument : call->args)
                    between_input_detail::validateLiteralCasts(argument.get());
                const auto typeAt = [&](size_t index) {
                    return ExprHelper::canonicalResultTypeName(expression(call->args[index], scopes));
                };
                auto valueType = typeAt(0);
                const auto lowerType = typeAt(1);
                const auto checkedType = [](const std::string& type) {
                    return type == "bit" || type == "bit varying" ||
                        type == "smallint" || type == "integer" || type == "bigint" || type == "oid";
                };
                const auto bindComparison = [&](size_t i, std::string boundType) {
                    const auto comparison = ExprEvaluator::resolveComparison(
                        i == 1 ? ">=" : "<=", valueType, boundType);
                    if (valueType == "unknown") {
                        if (dynamic_cast<ParameterExpr*>(call->args[0].get())) {
                            // A shared parameter is inferred by the first comparison,
                            // then the second comparison sees that resolved input.
                            coerceCaseInput(call->args[0], valueType, comparison.leftType);
                            valueType = comparison.leftType;
                        } else if (const auto* literal = dynamic_cast<const LiteralExpr*>(call->args[0].get());
                                   literal && literal->typeName.empty() && !literal->preparedSubquery) {
                            // BETWEEN repeats a literal in two independently typed
                            // comparisons. Validate each input without assigning one
                            // comparison's type to the other occurrence.
                            ExprPtr input = std::make_unique<LiteralExpr>(*literal);
                            coerceCaseInput(input, "unknown", comparison.leftType);
                        }
                    }
                    if (const auto* input = dynamic_cast<const ParameterExpr*>(call->args[i].get()))
                        boundType = ExprHelper::canonicalResultTypeName(input->declaredType);
                    coerceCaseInput(call->args[i], boundType, comparison.rightType);
                };
                const auto needsInputType = [](const Expr* input, const std::string& type) {
                    const auto* parameter = dynamic_cast<const ParameterExpr*>(input);
                    return type == "unknown" && parameter && parameter->origin == ParameterOrigin::MetadataPlaceholder;
                };
                // The upper expression may contain a cast of the very same
                // parameter. Publish the lower comparison's input type first.
                const bool lowerOwnsInput = (checkedType(valueType) || checkedType(lowerType) ||
                    (valueType == "unknown" && lowerType == "unknown")) &&
                    (needsInputType(call->args[0].get(), valueType) || needsInputType(call->args[1].get(), lowerType));
                if (lowerOwnsInput) bindComparison(1, lowerType);
                const auto upperType = typeAt(2);
                if (checkedType(valueType) || checkedType(lowerType) || checkedType(upperType)) {
                    if (!lowerOwnsInput) bindComparison(1, lowerType);
                    bindComparison(2, upperType);
                }
                call->resolvedResultType = "boolean";
                valueTypeOids[call] = mapBuiltinTypeNameToOid("boolean");
                return call->resolvedResultType;
            }
            const std::string escapeSuffix=" ESCAPE";
            if(call->schema.empty() && call->funcName.size()>escapeSuffix.size() &&
               call->funcName.compare(call->funcName.size()-escapeSuffix.size(),escapeSuffix.size(),escapeSuffix)==0 &&
               patternOperator(call->funcName.substr(0,call->funcName.size()-escapeSuffix.size()))) {
                if(call->args.size()!=3 || !call->namedArgs.empty() || call->hasOver || call->filter || call->distinct)
                    throw DbError("42601","invalid pattern ESCAPE expression");
                const auto lhs=expression(call->args[0],scopes);
                const auto rhs=expression(call->args[1],scopes);
                const auto escape=expression(call->args[2],scopes);
                const auto op=call->funcName.substr(0,call->funcName.size()-escapeSuffix.size());
                resolvePattern(op,call->args[0],call->args[1],lhs,rhs);
                const std::string target=patternBaseType(rhs,call->args[1].get())=="bytea" ||
                    patternBaseType(lhs,call->args[0].get())=="bytea" ? "bytea" : "text";
                const auto escapeBase=patternBaseType(escape,call->args[2].get());
                const bool textEscape=escapeBase=="text" || escapeBase=="character varying" ||
                    escapeBase=="character" || escapeBase=="name";
                if(escapeBase!="unknown" && (target=="bytea" ? escapeBase!="bytea" : !textEscape))
                    throw DbError("42883","pattern ESCAPE input has no matching operator: "+escape);
                coerceCaseInput(call->args[2],escape,target);
                call->resolvedResultType="boolean";
                return "boolean";
            }
            std::string first = "unknown";
            std::vector<std::pair<std::string,const Expr*>> argumentTypes;
            for (size_t i = 0; i < call->args.size(); ++i) {
                if (i == 0 && call->schema.empty() && SQLParser::toLower(call->funcName) == "extract") {
                    if (const auto* field = dynamic_cast<ColumnRefExpr*>(call->args[i].get())) {
                        if (!field->table.empty() || !field->schema.empty())
                            throw DbError("42601", "EXTRACT requires an unqualified field name");
                        continue; // grammar field, not a value name
                    }
                }
                if (call->schema.empty() && SQLParser::toLower(call->funcName) == "exists") {
                    if (auto* child = dynamic_cast<LiteralExpr*>(call->args[i].get())) {
                        subquery(*child, scopes, SubqueryUse::Existence); continue;
                    }
                }
                const auto type = expression(call->args[i], scopes); if (i == 0) first = type;
                argumentTypes.emplace_back(type,call->args[i].get());
            }
            for (auto& arg : call->namedArgs) expression(arg.value, scopes);
            if (call->filter) {
                const auto filterType = expression(call->filter, scopes);
                const auto canonical = ExprHelper::canonicalResultTypeName(filterType);
                if (canonical != "boolean" && canonical != "unknown")
                    throw DbError("42804", "argument of FILTER must be type boolean");
                coerceCaseInput(call->filter, filterType, "boolean");
            }
            for (auto& key : call->aggregateOrderKeys) {
                auto type = expression(key.expr, scopes);
                // Operator resolution is analysis, not raw parsing. Shape
                // probes retain a real AST; the protected query binder owns
                // publication of this semantic error and its SQLSTATE.
                if (!key.usingOperator.empty() && key.usingOperator != "<" && key.usingOperator != ">") {
                    if (key.usingOperator == "=" || key.usingOperator == "<=" || key.usingOperator == ">=" ||
                        key.usingOperator == "<>" || key.usingOperator == "!=")
                        throw DbError("42809", "operator is not a valid ordering operator");
                    throw DbError("0A000", "aggregate ORDER USING requires additional operator binding");
                }
                if (ExprHelper::canonicalResultTypeName(type) == "unknown") {
                    coerceCaseInput(key.expr, type, "text");
                    type = "text";
                }
                key.enumComparison = enumSortComparison(type, expressionTypeOid(key.expr.get()));
            }
            const auto* statementOwner = statementOwners.empty() ? nullptr : statementOwners.back();
            const bool transitionLock = !implicitTransitionLocks.empty() &&
                implicitTransitionLocks.count(statementOwner);
            const auto* clause = restrictedClause(statementOwner);
            // For VALUES, resolve the routine's signature before rejecting
            // OVER. Unused window definitions belong to a later stage.
            if (!clause || std::string_view(clause) != "VALUES") window(call->over, scopes);
            const auto* owner = dynamic_cast<const SelectStmt*>(statementOwner);
            if (groupingOperation) {
                if (call->args.size() > 31) throw DbError("54023", "GROUPING must have fewer than 32 arguments");
                const auto* level = aggregateOwner(scopes, functionReferences);
                if (level && windowWhereOwner == level)
                    throw DbError("42803", "grouping operations are not allowed in WHERE");
                if (const auto* clauseName = restrictedClause(level))
                    throw DbError("42803", std::string("grouping operations are not allowed in ") + clauseName);
                if (!level) throw DbError("42803", "GROUPING requires a grouped query");
                groupingCalls[level].push_back(call);
                call->resolvedResultType = declaredType("integer", call);
                return call->resolvedResultType;
            }
            if (owner && owner->functionSourceProducer && metadata.aggregateFunction &&
                metadata.aggregateFunction(call)) {
                const auto input = call->args.empty() ? first
                    : patternBaseType(first, call->args.front().get());
                if (const auto basic = aggregate_type_detail::builtinName(call); !basic.empty())
                    (void)aggregate_type_detail::resultType(call, basic, input);
                else if (metadata.boundFunctionType)
                    (void)metadata.boundFunctionType(call, first,
                        call->args.empty() ? 0 : expressionTypeOid(call->args.front().get()));
                throw DbError("42803", "aggregate functions are not allowed in functions in FROM");
            }
            if (call->schema.empty() && SQLParser::toLower(call->funcName) == "exists" &&
                call->args.size() == 1 && call->args.front()->preparedSubquery) {
                // EXISTS is a SQL consumer, not a callable whose name or
                // return type can be selected by search_path overloads.
                call->resolvedResultType = declaredType("boolean", call);
                return call->resolvedResultType;
            }
            call->setReturning=metadata.setReturning?metadata.setReturning(call):std::nullopt;
            if(call->setReturning) {
                if (transitionLock)
                    throw DbError("0A000", "row locking is not allowed with set-returning functions");
                if(!allowSetReturning)throw DbError("0A000","set-returning functions are not allowed in this expression context");
                if (!call->namedArgs.empty()) {
                    call->args.push_back(std::move(call->namedArgs.front().value));
                    call->namedArgs.clear();
                }
                call->setReturning->elementType=ExprHelper::canonicalResultTypeName(call->setReturning->elementType);
                call->resolvedResultType=declaredType(call->setReturning->elementType,call);
                return call->resolvedResultType;
            }
            if (first == "unknown" && call->args.size() == 1 && call->namedArgs.empty() &&
                aggregate_type_detail::statistical(aggregate_type_detail::builtinName(call)) &&
                metadata.aggregateFunction && metadata.aggregateFunction(call)) {
                // FLOAT8 is the preferred overload for a statistical
                // aggregate with an untyped string or NULL argument.
                coerceCaseInput(call->args[0], first, "double precision");
                first = "double precision";
                argumentTypes[0] = {first, call->args[0].get()};
            }
            // NULLIF returns the first argument after equality resolution.
            // The cross-type operator has a TEXT input for VARCHAR.
            if (call->schema.empty() && grammarOperation == "nullif" && call->args.size() == 2 &&
                argumentTypes.size() == 2 && argumentTypes[1].first == "name") {
                const auto* literal = dynamic_cast<const LiteralExpr*>(call->args[0].get());
                const bool unknown = first == "unknown" && literal && !literal->preparedSubquery &&
                    !literal->arraySubquery && literal->typeName.empty();
                if (unknown || common_type_detail::canonical(first) == "varchar") {
                    const std::string target = unknown ? "name" : "text";
                    coerceCaseInput(call->args[0], first, target);
                    first = target;
                    argumentTypes[0] = {first, call->args[0].get()};
                }
            }
            const bool coalesce = call->schema.empty() && grammarOperation == "coalesce";
            const auto scalar = coalesce ? catalogScalarCommonType(argumentTypes, "COALESCE") : std::string{};
            const auto domains = coalesce && scalar.empty() ? arrayDomainInputs(argumentTypes) : std::nullopt;
            const auto type = !scalar.empty() ? scalar
                : domains ? selectCommonType(domains->baseTypes, "COALESCE")
                : metadata.boundFunctionType ? metadata.boundFunctionType(call, first,
                    call->args.empty() ? 0 : expressionTypeOid(call->args.front().get()))
                : metadata.functionType ? metadata.functionType(call) : std::string();
            // A callee's static result declaration owns a real catalog type,
            // just like CAST and CASE. Returning only its spelling loses the
            // OID at query-output/child boundaries; never run it to infer one.
            call->resolvedResultType = coalesce && scalar.empty() && !type.empty()
                ? commonResultType(type, call) : declaredType(type.empty() ? first : type, call);
            if (transitionLock) {
                if (call->hasOver) throw DbError("0A000", "row locking is not allowed with window functions");
                if (metadata.aggregateFunction && metadata.aggregateFunction(call))
                    throw DbError("0A000", "row locking is not allowed with aggregate functions");
            }
            if (!scalar.empty()) {
                call->commonResultMetadata = datumMetadata(type, call);
                for (size_t i = 0; i < call->args.size(); ++i)
                    bindCommonScalarInput(call->args[i], argumentTypes[i].first, type, call->commonResultMetadata);
            } else if (domains && domains->commonDomain) {
                call->commonResultMetadata = domains->commonDomain;
                valueTypeOids[call] = domains->commonDomain->actualOid;
                valueTypeMetadata[call] = domains->commonDomain;
            } else if (domains) {
                for (size_t i = 0; i < call->args.size(); ++i)
                    coerceCaseInput(call->args[i], argumentTypes[i].first, type, {}, domains->isDomain[i]);
            }
            // Resolve the actual routine role before applying WHERE's
            // window restriction. A scalar with OVER owns 42809, while a
            // genuine window is rejected before its enclosing operator.
            // A query child has its own owner and may use windows normally.
            if(call->hasOver && !statementOwners.empty() &&
               windowWhereOwner==statementOwners.back())
                throw DbError("42P20","window functions are not allowed in WHERE");
            if (call->hasOver && clause)
                throw DbError("42P20", std::string("window functions are not allowed in ") + clause);
            if (collectReferences && metadata.aggregateFunction && metadata.aggregateFunction(call)) {
                if (const auto* aggregateClause = restrictedClause(aggregateOwner(scopes, functionReferences)))
                    throw DbError("42803", std::string("aggregate functions are not allowed in ") + aggregateClause);
            }
            if(call->schema.empty() && (grammarOperation=="coalesce" || grammarOperation=="greatest" || grammarOperation=="least"))
                for(size_t i=0;i<argumentTypes.size();++i)if(common_type_detail::canonical(argumentTypes[i].first)=="unknown")
                    inferMetadataInput(call->args[i].get(),call->resolvedResultType);
            if (call->distinct && !call->aggregateOrderKeys.empty()) {
                const auto* owner = statementOwners.empty() ? nullptr
                    : dynamic_cast<const SelectStmt*>(statementOwners.back());
                const auto identity = [&](const Expr* value) {
                    if (metadata.outputExpressionIdentity)
                        return metadata.outputExpressionIdentity(value, result, owner);
                    return ExprHelper::preparedSortExpressionIdentity(value, result,
                        [](const ColumnRefExpr& column) {
                            if (!column.binding) throw DbError("XX000", "aggregate order lost source binding");
                            const auto& binding = *column.binding;
                            return std::to_string(binding.scopeDepth) + ":" +
                                std::to_string(binding.sourceOrdinal) + ":" +
                                std::to_string(binding.columnOrdinal) + ":" + binding.declaredType;
                        }, "", nullptr, false, owner);
                };
                for (const auto& key : call->aggregateOrderKeys) {
                    const auto orderIdentity = identity(key.expr.get());
                    if (std::none_of(call->args.begin(), call->args.end(), [&](const auto& argument) {
                            return identity(argument.get()) == orderIdentity;
                        }))
                        throw DbError("42P10", "in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list");
                }
            }
            const auto common=common_type_detail::canonical(call->resolvedResultType);
            if (call->schema.empty() && grammarOperation=="coalesce" &&
                (common=="inet" || common=="cidr"))
                for (size_t i=0;i<call->args.size();++i)
                    coerceCaseInput(call->args[i],argumentTypes[i].first,common);
            CatalogManager::QualifiedName windowRoutine;
            const auto windowSpelling=call->schema.empty()?call->funcName:call->schema+"."+call->funcName;
            if(call->hasOver && CatalogManager::parseQualifiedName(windowSpelling,windowRoutine,true) &&
               (windowRoutine.schema.empty() || windowRoutine.schema=="pg_catalog") &&
               windowRoutine.name=="string_agg" && call->args.size()==2 &&
               (common=="text" || common=="bytea")) {
                coerceCaseInput(call->args[0],argumentTypes[0].first,call->resolvedResultType);
                coerceCaseInput(call->args[1],argumentTypes[1].first,call->resolvedResultType);
            }
            if(call->hasOver && CatalogManager::parseQualifiedName(windowSpelling,windowRoutine,true) &&
               (windowRoutine.schema.empty() || windowRoutine.schema=="pg_catalog") &&
               (windowRoutine.name=="bit_and" || windowRoutine.name=="bit_or" ||
                windowRoutine.name=="bit_xor") &&
               call->args.size()==1 && common=="bit")
                coerceCaseInput(call->args[0],argumentTypes[0].first,"bit");
            if(call->hasOver && CatalogManager::parseQualifiedName(windowSpelling,windowRoutine,true) &&
               (windowRoutine.schema.empty() || windowRoutine.schema=="pg_catalog") &&
               (windowRoutine.name=="lag" || windowRoutine.name=="lead")) {
                if(call->args.empty() || call->args.size()>3 || !call->namedArgs.empty())
                    throw DbError("42883","function does not exist: "+windowSpelling);
                // anycompatible value/default operands share their real
                // result declaration; the offset has INTEGER input context.
                // UNKNOWN literals are checked during pure transformation,
                // never by executing a branch or a user routine.
                coerceCaseInput(call->args.front(),argumentTypes.front().first,call->resolvedResultType);
                if(call->args.size()>=2)coerceCaseInput(call->args[1],argumentTypes[1].first,"integer");
                if(call->args.size()==3)coerceCaseInput(call->args[2],argumentTypes[2].first,call->resolvedResultType);
            }
            if(call->hasOver && CatalogManager::parseQualifiedName(windowSpelling,windowRoutine,true) &&
               (windowRoutine.schema.empty() || windowRoutine.schema=="pg_catalog") && windowRoutine.name=="nth_value") {
                if(call->args.size()!=2 || !call->namedArgs.empty())
                    throw DbError("42883","function does not exist: "+windowSpelling);
                coerceCaseInput(call->args[1],argumentTypes[1].first,"integer");
            }
            if(call->hasOver && CatalogManager::parseQualifiedName(windowSpelling,windowRoutine,true) &&
               (windowRoutine.schema.empty() || windowRoutine.schema=="pg_catalog") &&
               windowRoutine.name=="ntile" && call->args.size()==1)
                coerceCaseInput(call->args[0],argumentTypes[0].first,"integer");
            if(call->schema.empty() && (grammarOperation=="coalesce" || grammarOperation=="greatest" || grammarOperation=="least"))
                valueTypeModifiers[call]=commonModifier(argumentTypes,call->resolvedResultType);
            return call->resolvedResultType;
        }
        case ExprType::CaseExpr: {
            auto* conditional = static_cast<CaseExpr*>(node.get());
            const auto switchType = expression(conditional->switchExpr, scopes);
            if (conditional->switchExpr && switchType == "unknown")
                coerceCaseInput(conditional->switchExpr,switchType,"text");
            conditional->simpleComparisonTypes.clear();
            conditional->simpleEnumComparisons.clear();
            std::vector<std::string> thenTypes;
            for (auto& clause : conditional->whenClauses) {
                const auto conditionType = expression(clause.first, scopes);
                if (!conditional->switchExpr) {
                    if (common_type_detail::canonical(conditionType) != "unknown" &&
                        common_type_detail::canonical(conditionType) != "boolean")
                        throw DbError("42804","argument of CASE/WHEN must be type boolean");
                    coerceCaseInput(clause.first,conditionType,"boolean");
                } else {
                    const auto bound=enumComparison("=",conditional->switchExpr,clause.first,
                        switchType=="unknown"?"text":switchType,conditionType);
                    const auto equality=bound?std::make_pair(bound->leftType,bound->rightType):resolveBuiltinEquality(
                        switchType=="unknown"?"text":switchType,conditionType);
                    conditional->simpleComparisonTypes.push_back(equality);
                    if(bound)conditional->simpleEnumComparisons.push_back(bound);
                    else coerceCaseInput(clause.first,conditionType,equality.second);
                }
                thenTypes.push_back(expression(clause.second,scopes));
            }
            // Transform source WHEN/THEN clauses before ELSE; choose the
            // common result type and perform input conversions ELSE first.
            const auto elseType = expression(conditional->elseExpr,scopes);
            std::vector<std::string> resultTypes{elseType};
            resultTypes.insert(resultTypes.end(),thenTypes.begin(),thenTypes.end());
            std::vector<std::pair<std::string,const Expr*>> modifierInputs{{elseType,conditional->elseExpr.get()}};
            for (size_t i = 0; i < thenTypes.size(); ++i)
                modifierInputs.emplace_back(thenTypes[i], conditional->whenClauses[i].second.get());
            const auto scalar = catalogScalarCommonType(modifierInputs, "CASE");
            const auto domains = scalar.empty() ? arrayDomainInputs(modifierInputs) : std::nullopt;
            const auto type = scalar.empty() ? selectCommonType(domains ? domains->baseTypes : resultTypes, "CASE") : scalar;
            const auto modifier = commonModifier(modifierInputs, type);
            if (!scalar.empty()) {
                conditional->resolvedResultType = declaredType(type, conditional);
                conditional->commonResultMetadata = datumMetadata(type, conditional);
                bindCommonScalarInput(conditional->elseExpr, elseType, type, conditional->commonResultMetadata);
                for (size_t i = 0; i < thenTypes.size(); ++i)
                    bindCommonScalarInput(conditional->whenClauses[i].second, thenTypes[i], type, conditional->commonResultMetadata);
                valueTypeModifiers[conditional] = modifier;
                return conditional->resolvedResultType;
            }
            if (domains && domains->commonDomain) {
                conditional->commonResultMetadata = domains->commonDomain;
                valueTypeOids[conditional] = domains->commonDomain->actualOid;
                valueTypeMetadata[conditional] = domains->commonDomain;
                valueTypeModifiers[conditional] = modifier;
                return type;
            }
            coerceCaseInput(conditional->elseExpr,elseType,type,{},domains && domains->isDomain[0]);
            for (size_t i=0;i<thenTypes.size();++i)
                coerceCaseInput(conditional->whenClauses[i].second,thenTypes[i],type,{},domains && domains->isDomain[i+1]);
            const auto resultType = commonResultType(type, conditional);
            valueTypeModifiers[conditional]=modifier;
            return resultType;
        }
        case ExprType::ArrayExpr: {
            auto* array = static_cast<ArrayExpr*>(node.get());
            array_detail::ConstructorDomain domain;
            QueryOutputColumn targetArray;
            if (array_detail::isArray(arrayContext)) {
                array->elementType = array_detail::elementType(arrayContext);
                if (metadata.declaredType &&
                    !declaredTypeKeyword(arrayContext.substr(0, arrayContext.size() - 2))) {
                    targetArray = metadata.declaredType(arrayContext);
                    domain = array_detail::bindConstructorElement(*array, targetArray.typeMetadata);
                }
            }
            std::vector<std::string> types;
            for (auto& element : array->elements) {
                auto type = expression(element,scopes,arrayContext);
                if(const auto* literal=dynamic_cast<const LiteralExpr*>(element.get());
                    literal && literal->typeName.empty() && !literal->preparedSubquery)
                    type=ExprHelper::inferValuesResultType(literal->value);
                types.push_back(type);
            }
            array_detail::useConstructorBase(types, array->elementType, domain.base);
            array->nestedElements=std::any_of(types.begin(),types.end(),array_detail::isArray);
            if(!types.empty()) (void)array_detail::commonElement(types);
            if (array->elementType.empty()) {
                array->elementType=array_detail::commonElement(types);
            }
            if(!arrayContext.empty())for(const auto& type:types)
                array_detail::checkExplicitElementCast(type, domain.base.empty() ? array->elementType : domain.base);
            if(!arrayContext.empty() && std::any_of(types.begin(),types.end(),[](const auto& input) {
                    const auto type=ExprHelper::canonicalResultTypeName(input);
                    return type=="integer" || type=="bigint";
                })) {
                const auto target = targetArray.typeOid ? targetArray.typeOid :
                    (metadata.declaredType ? metadata.declaredType(arrayContext).typeOid :
                        resolveDeclaredTypeName(arrayContext, nullptr, nullptr).typeOid);
                if(target==1561) {
                    const auto declaration=SQLParser::parseTypeSpecification(arrayContext);
                    for(size_t i=0;i<types.size();++i) {
                        const auto source=ExprHelper::canonicalResultTypeName(types[i]);
                        if(source!="integer" && source!="bigint")continue;
                        // Bind the existing explicit cast node's declaration
                        // only. Never rebind/evaluate its already-bound input.
                        auto conversion=std::make_unique<CastExpr>();conversion->typeName="bit";
                        conversion->typeMods=declaration.typeMods;
                        conversion->sourceBegin=array->elements[i]->sourceBegin;
                        conversion->sourceEnd=array->elements[i]->sourceEnd;
                        std::string scalar="bit";
                        if(!declaration.typeMods.empty()) {
                            scalar+='(';for(const auto& modifier:declaration.typeMods)scalar+=modifier;scalar+=')';
                        }
                        (void)declaredType(scalar,conversion.get());
                        conversion->operand=std::move(array->elements[i]);
                        array->elements[i]=std::move(conversion);
                    }
                }
            }
            for (size_t i=0;i<array->elements.size();++i) {
                // A domain CHECK may call volatile functions. Only its base
                // codec may validate a literal before execution.
                validateArrayConstant(array->elements[i].get(), domain.input.empty() ? array->elementType : domain.input);
                // Each nested constructor contributes an array-valued child.
                const auto target = array->elementType +
                    std::string(array->nestedElements ? "[]" : "");
                if (pg_lsn_cast_detail::positionArray(arrayContext)) {
                    pg_lsn_cast_detail::validate(types[i], target);
                } else if (metadata.assignmentInput && domain.base.empty()) {
                    metadata.assignmentInput({"array element",target},array->elements[i].get(),types[i]);
                }
            }
            // ARRAY inherits a typmod only from uniformly declared children.
            // Multidimensional children own array types; scalar children own
            // the element type. Inspect metadata only, never their values.
            std::vector<std::pair<std::string,const Expr*>> modifierInputs;
            for (size_t i=0;i<array->elements.size();++i)
                modifierInputs.emplace_back(types[i],array->elements[i].get());
            const auto common = array->elementType +
                std::string(array->nestedElements ? "[]" : "");
            const auto modifier=commonModifier(modifierInputs,common);
            const auto resultType=declaredType(array->elementType + "[]",array);
            valueTypeModifiers[array]=modifier;
            array->typeMetadata=datumMetadata(resultType,array);
            return resultType;
        }
        case ExprType::RowExpr: {
            auto* row = static_cast<RowExpr*>(node.get());
            auto expanded = row->constructor ? expandCompositeArguments(row->elements, scopes, true, true)
                                             : std::vector<std::optional<std::string>>{};
            row->fieldTypes.clear();
            std::vector<DatumTypePtr> fields;
            for (size_t i = 0; i < row->elements.size(); ++i) {
                auto& element = row->elements[i];
                const auto type = !expanded.empty() && expanded[i] ? *expanded[i] : expression(element, scopes);
                row->fieldTypes.push_back(type);
                fields.push_back(datumMetadata(type,element.get()));
            }
            if (row->constructor) valueTypeOids[row] = mapBuiltinTypeNameToOid("record");
            if(metadata.datumType && std::all_of(fields.begin(),fields.end(),[](const auto& field){return bool(field);})) {
                const auto record=metadata.datumType("record",2249);
                if(record) {
                    auto declaration=std::make_shared<DatumType>(*record);
                    declaration->recordFields.clear();
                    declaration->recordAttributes.clear();
                    for(size_t i=0;i<fields.size();++i) {
                        declaration->recordFields.push_back(*fields[i]);
                        if(row->constructor) declaration->recordAttributes.push_back({"f"+std::to_string(i+1),
                            expressionTypeModifier(row->elements[i].get())});
                    }
                    row->typeMetadata=declaration;
                    auto wrapper=std::make_shared<CompoundDatum>();wrapper->type=std::move(declaration);
                    row->resultMetadata=std::move(wrapper);
                    valueTypeMetadata[row]=row->typeMetadata;
                }
            }
            return "record";
        }
        default: throw DbError("0A000", "expression requires structured preparation");
        }
    }

    enum class SubqueryUse { Scalar, Existence, Rows };

    // Expression query nodes carry SQL text. Parse their raw source,
    // not toString(), into a real child before binding, and retain byte offsets.
    std::string subquery(LiteralExpr& literal, const std::vector<Namespace>& scopes,
                         SubqueryUse use = SubqueryUse::Scalar) {
        const bool scalar = use == SubqueryUse::Scalar;
        if (literal.sourceBegin == std::string::npos || literal.sourceEnd > result.source.size())
            throw DbError("0A000", "subquery has no source provenance");
        const size_t open = literal.arraySubquery ? skipLeadingSqlTrivia(result.source, literal.sourceBegin + 5)
            : result.source.find('(', literal.sourceBegin);
        if (open >= literal.sourceEnd || result.source[open] != '(')
            throw DbError("42601", "invalid subquery");
        const size_t begin = open + 1;
        const size_t end = result.source.rfind(')', literal.sourceEnd - 1);
        if (end == std::string::npos || end < begin) throw DbError("42601", "invalid subquery");
        SQLParser parser;
        auto parsed = parser.parseForBinding(result.source.substr(begin, end - begin));
        if (!parsed.isValid()) throw DbError("42601", parsed.error);
        if (parsed.stmt->command != SqlCommand::Select && parsed.stmt->command != SqlCommand::Values)
            throw DbError("42601", "subquery requires a SELECT or VALUES primary statement");
        // Child coordinate rebasing is structural, not identifier matching.
        rebase(*parsed.stmt, begin);
        auto columns = statement(*parsed.stmt, scopes, cteScopes.empty() ? Ctes{} : *cteScopes.back());
        if (scalar && columns.size() != 1) throw DbError("42601", "subquery must return only one column");
        // A scalar SELECT is a query-output boundary, not an assignment's
        // bare UNKNOWN input. Finalize its actual child value as TEXT before
        // a parent expression rebinds the retained subquery node. Quantified
        // subqueries keep their separate operator-driven coercion path.
        if (scalar && columns.front().type == "unknown") {
            coerceSetUnknown(parsed.stmt.get(), 0, "text");
            columns.front().type = declaredType("text", &literal);
            columns.front().typeOid = expressionTypeOid(&literal);
            columns.front().typeMetadata=datumMetadata(columns.front().type,&literal);
            result.statementOutputs[parsed.stmt.get()] = columns;
        }
        if (!scalar) {
            for (size_t i = 0; i < columns.size(); ++i) {
                if (columns[i].type != "unknown") continue;
                coerceSetUnknown(parsed.stmt.get(), i, "text");
                const auto* select = dynamic_cast<const SelectStmt*>(parsed.stmt.get());
                const auto* value = result.projectionBindings.at(select).at(i).expression;
                columns[i].type = declaredType("text", value);
                columns[i].typeOid = expressionTypeOid(value);
                columns[i].typeMetadata=datumMetadata(columns[i].type,value);
            }
            result.statementOutputs[parsed.stmt.get()] = columns;
        }
        if (use == SubqueryUse::Existence) {
            if (auto* select = dynamic_cast<SelectStmt*>(parsed.stmt.get())) {
                bool targetSrfOrWindow = false;
                std::function<void(const Expr*)> inspect = [&](const Expr* value) {
                    if (!value || value->preparedSubquery) return;
                    if (const auto* call = dynamic_cast<const FunctionCallExpr*>(value)) {
                        targetSrfOrWindow = targetSrfOrWindow || call->setReturning.has_value() || call->hasOver;
                        for (const auto& arg : call->args) inspect(arg.get());
                        for (const auto& arg : call->namedArgs) inspect(arg.value.get());
                    } else if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(value)) {
                        inspect(binary->left.get()); if (binary->op != "::") inspect(binary->right.get());
                    } else if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(value)) inspect(unary->operand.get());
                    else if (const auto* cast = dynamic_cast<const CastExpr*>(value)) inspect(cast->operand.get());
                    else if (const auto* conditional = dynamic_cast<const CaseExpr*>(value)) {
                        inspect(conditional->switchExpr.get()); inspect(conditional->elseExpr.get());
                        for (const auto& arm : conditional->whenClauses) { inspect(arm.first.get()); inspect(arm.second.get()); }
                    } else if (const auto* array = dynamic_cast<const ArrayExpr*>(value))
                        for (const auto& item : array->elements) inspect(item.get());
                    else if (const auto* row = dynamic_cast<const RowExpr*>(value))
                        for (const auto& item : row->elements) inspect(item.get());
                };
                for (const auto& item : select->selectList) inspect(item.expr.get());
                const bool writes = std::any_of(select->ctes.begin(), select->ctes.end(), [](const auto& cte) {
                    return cte.query->command != SqlCommand::Select && cte.query->command != SqlCommand::Values;
                });
                select->existsTargetPrunable = !targetSrfOrWindow && !writes &&
                    select->setOp == SetOp::None && select->groupBy.empty() && select->groupByElems.empty() &&
                    !select->having && !select->offset && select->locking.empty() && select->windowDefs.empty() &&
                    !select->limitExpr && !select->offsetExpr &&
                    (!select->limit || *select->limit > 0) &&
                    (!select->signedFetchCount || *select->signedFetchCount >= 0);
            }
        }
        literal.preparedSubquery = std::move(parsed.stmt);
        if (literal.arraySubquery) {
            auto& field = columns.front();
            if (!field.typeOid) {
                field.typeOid = field.typeMetadata ? field.typeMetadata->actualOid : mapBuiltinTypeNameToOid(field.type);
                if (!field.typeMetadata && metadata.datumType && field.typeOid)
                    field.typeMetadata = metadata.datumType(field.type, field.typeOid);
                result.statementOutputs[literal.preparedSubquery.get()] = columns;
            }
            const bool stacked = field.typeMetadata && field.typeMetadata->kind == DatumKind::Array &&
                field.typeMetadata->actualOid == field.typeMetadata->codecOid;
            literal.typeName = declaredType(stacked ? field.type : field.type + "[]", &literal);
            literal.arraySubqueryType = datumMetadata(literal.typeName, &literal);
            const auto& array = literal.arraySubqueryType;
            if (!array || array->kind != DatumKind::Array || !array->arrayElement ||
                (stacked ? array->actualOid != field.typeOid : array->arrayElement->actualOid != field.typeOid))
                throw DbError("0A000", "ARRAY subquery lacks a supported array type for " + field.type);
            return literal.typeName;
        }
        literal.typeName = scalar ? columns.front().type : use == SubqueryUse::Rows ? "record" : "boolean";
        if(scalar) {
            const auto& output = columns.front();
            if (output.typeMetadata && output.typeMetadata->kind == DatumKind::Scalar &&
                output.typeMetadata->enumType && metadata.baseType)
                literal.typeName = metadata.baseType(output.type, output.typeOid);
            valueTypeOids[&literal]=columns.front().typeOid;
            valueTypeModifiers[&literal]=columns.front().typeMod;
            valueTypeMetadata[&literal]=columns.front().typeMetadata;
        }
        return literal.typeName;
    }
    void validateWindowPlacements(const SelectStmt& select, const std::vector<Namespace>& scopes) {
        std::function<void(const Expr*,const char*,bool)> inspect;
        inspect=[&](const Expr* value,const char* forbidden,bool aggregateInput) {
            if(!value || value->preparedSubquery)return;
            if(const auto* call=dynamic_cast<const FunctionCallExpr*>(value)) {
                if(call->hasOver) {
                    if(aggregateInput)
                        throw DbError("42803","aggregate function calls cannot contain window function calls");
                    if(forbidden)
                        throw DbError("42P20",std::string("window functions are not allowed in ")+forbidden);
                }
                const bool aggregate=!call->hasOver && !call->resolvedResultType.empty() &&
                    metadata.aggregateFunction && metadata.aggregateFunction(call);
                if (forbidden && std::string_view(forbidden) == "GROUP BY") {
                    if (call->schema.empty() && SQLParser::toLower(call->funcName) == "grouping")
                        throw DbError("42803", "grouping operations are not allowed in GROUP BY");
                    if (aggregate) throw DbError("42803", "aggregate functions are not allowed in GROUP BY");
                }
                for(const auto& argument:call->args)
                    inspect(argument.get(),call->hasOver?"window function arguments":forbidden,aggregateInput || aggregate);
                for(const auto& argument:call->namedArgs)
                    inspect(argument.value.get(),call->hasOver?"window function arguments":forbidden,aggregateInput || aggregate);
                inspect(call->filter.get(),"FILTER",aggregateInput || aggregate);
                for(const auto& key:call->aggregateOrderKeys)
                    inspect(key.expr.get(),forbidden,aggregateInput || aggregate);
                for(const auto& key:call->over.partitionBy)inspect(key.get(),"window definitions",false);
                for(const auto& key:call->over.orderBy)inspect(key.first.get(),"window definitions",false);
                inspect(call->over.frameStart.get(),"window definitions",false);
                inspect(call->over.frameEnd.get(),"window definitions",false);
            } else if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(value))inspect(unary->operand.get(),forbidden,aggregateInput);
            else if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(value)) {
                inspect(binary->left.get(),forbidden,aggregateInput);
                if(binary->op!="::" && binary->op!="COLLATE")inspect(binary->right.get(),forbidden,aggregateInput);
            } else if(const auto* quantified=dynamic_cast<const QuantifiedComparisonExpr*>(value)) {
                inspect(quantified->left.get(),forbidden,aggregateInput);inspect(quantified->right.get(),forbidden,aggregateInput);
            } else if(const auto* cast=dynamic_cast<const CastExpr*>(value))inspect(cast->operand.get(),forbidden,aggregateInput);
            else if(const auto* conditional=dynamic_cast<const CaseExpr*>(value)) {
                inspect(conditional->switchExpr.get(),forbidden,aggregateInput);
                for(const auto& arm:conditional->whenClauses) {
                    inspect(arm.first.get(),forbidden,aggregateInput);inspect(arm.second.get(),forbidden,aggregateInput);
                }
                inspect(conditional->elseExpr.get(),forbidden,aggregateInput);
            } else if(const auto* array=dynamic_cast<const ArrayExpr*>(value))
                for(const auto& item:array->elements)inspect(item.get(),forbidden,aggregateInput);
            else if(const auto* row=dynamic_cast<const RowExpr*>(value))
                for(const auto& item:row->elements)inspect(item.get(),forbidden,aggregateInput);
        };
        for(const auto& target:select.selectList)inspect(target.expr.get(),nullptr,false);
        for(const auto& key:select.orderBy)inspect(key.expr.get(),nullptr,false);
        inspect(select.having.get(),"HAVING",false);
        const auto group=[&](const Expr* value) {
            const Expr* producer=value;
            if(const auto* name=dynamic_cast<const ColumnRefExpr*>(value);
               name && name->schema.empty() && name->table.empty()) {
                const bool local=!scopes.empty() && std::any_of(scopes.front().begin(),scopes.front().end(),
                    [&](const auto& range){return !range.hiddenUnqualified.count(name->column) &&
                        std::any_of(range.columns.begin(),range.columns.end(),
                            [&](const auto& column){return column.name==name->column;});});
                if(!local)for(const auto& target:select.selectList)
                    if((target.alias.empty()?projectionLabel(target.expr.get()).first:identifier(target.alias))==name->column) {
                        producer=target.expr.get();break;
                    }
            } else if(const auto* ordinal=dynamic_cast<const LiteralExpr*>(value);
                ordinal && !ordinal->preparedSubquery && ordinal->typeName.empty() &&
                !ordinal->value.empty() && std::all_of(ordinal->value.begin(),ordinal->value.end(),
                    [](unsigned char ch){return ch>='0' && ch<='9';})) {
                const auto& outputs = result.projectionBindings.at(&select);
                int32_t index = 0;
                const auto& digits = ordinal->value;
                if (std::from_chars(digits.data(), digits.data() + digits.size(), index).ec != std::errc{})
                    throw DbError("42601", "non-integer constant in GROUP BY");
                if (!index || static_cast<size_t>(index) > outputs.size())
                    throw DbError("42P10", "GROUP BY position is not in select list");
                producer = outputs[static_cast<size_t>(index) - 1].expression;
            }
            inspect(producer,"GROUP BY",false);
        };
        for(const auto& value:select.groupBy)group(value.get());
        for(const auto& set:select.groupByElems)for(const auto& value:set.exprs)group(value.get());
        std::function<void(const FromItem*)> source=[&](const FromItem* item) {
            if(!item)return;
            inspect(item->joinCondition.get(),"JOIN conditions",false);
            source(item->left.get());source(item->right.get());
        };
        source(select.fromClause.get());
        for(const auto& definition:select.windowDefs) {
            for(const auto& key:definition.partitionBy)inspect(key.get(),"window definitions",false);
            for(const auto& key:definition.orderBy)inspect(key.first.get(),"window definitions",false);
            inspect(definition.frameStart.get(),"window definitions",false);
            inspect(definition.frameEnd.get(),"window definitions",false);
        }
    }
    void window(WindowDef& value, const std::vector<Namespace>& scopes) {
        // Every ordinary scalar call also has a default-constructed OVER
        // member. It has no window metadata to bind or retain.
        if(value.name.empty() && value.referenceName.empty() && value.partitionBy.empty() &&
           value.orderBy.empty() && value.frameMode.empty() && !value.frameStart && !value.frameEnd)
            return;
        if(boundWindows.count(&value))return;
        if(!bindingWindows.insert(&value).second)
            throw DbError("42P20","circular window inheritance");
        auto* owner=statementOwners.empty()?nullptr:
            dynamic_cast<SelectStmt*>(const_cast<Stmt*>(statementOwners.back()));
        const auto declaration=owner?std::find_if(owner->windowDefs.begin(),owner->windowDefs.end(),
            [&](const auto& candidate){return &candidate==&value;}):std::vector<WindowDef>::iterator{};
        const bool declared=owner && declaration!=owner->windowDefs.end();
        const auto reference=!value.referenceName.empty()?value.referenceName:
            declared?std::string():value.name;
        WindowDef* parent=nullptr;
        if(!reference.empty()) {
            const auto name=identifier(reference);
            if(owner) {
                const auto found=std::find_if(owner->windowDefs.begin(),owner->windowDefs.end(),
                    [&](const auto& candidate){return identifier(candidate.name)==name;});
                if(found!=owner->windowDefs.end() && (!declared || found<declaration))parent=&*found;
            }
            if(!parent)throw DbError("42704","window \""+name+"\" does not exist");
            window(*parent,scopes);
            if(!value.referenceName.empty()) {
                if(!value.partitionBy.empty())
                    throw DbError("42P20","cannot override PARTITION BY clause of window \""+name+"\"");
                if(!value.orderBy.empty() && !windowOrderSources.at(parent)->orderBy.empty())
                    throw DbError("42P20","cannot override ORDER BY clause of window \""+name+"\"");
                if(!parent->frameMode.empty())
                    throw DbError("42P20","cannot copy window \""+name+"\" because it has a frame clause");
            }
        }
        value.partitionComparisons.clear();
        for (auto& field : value.partitionBy) {
            const auto type=expression(field, scopes);
            value.partitionComparisons.push_back(enumSortComparison(type,expressionTypeOid(field.get())));
        }
        std::vector<std::string> orderTypes;
        value.orderComparisons.clear();
        for (auto& field : value.orderBy) {
            const auto type=expression(field.first,scopes);
            orderTypes.push_back(patternBaseType(type,field.first.get()));
            value.orderComparisons.push_back(enumSortComparison(type,expressionTypeOid(field.first.get())));
        }
        const WindowDef* orderSource=!value.orderBy.empty() || !parent?&value:windowOrderSources.at(parent);
        windowOrderSources[&value]=orderSource;
        if(orderSource!=&value)orderTypes=windowOrderTypes.at(orderSource);
        windowOrderTypes[&value]=orderTypes;
        std::set<std::string> effectiveOrder;
        for(const auto& key:orderSource->orderBy) {
            if(metadata.outputExpressionIdentity)
                effectiveOrder.insert(metadata.outputExpressionIdentity(key.first.get(),result,owner));
            else effectiveOrder.insert(ExprHelper::preparedSortExpressionIdentity(key.first.get(),result,
                [](const ColumnRefExpr& column) {
                    if(!column.binding)throw DbError("XX000","window order lost its actual source binding");
                    const auto& binding=*column.binding;
                    return std::to_string(binding.scopeDepth)+":"+std::to_string(binding.sourceOrdinal)+":"+
                        std::to_string(binding.columnOrdinal)+":"+binding.declaredType;
                },"",nullptr,false,owner));
        }
        using Bound=WindowDef::BoundKind;
        const auto offsetBound=[](Bound kind){return kind==Bound::Preceding || kind==Bound::Following;};
        const bool offsets=offsetBound(value.frameStartKind) || offsetBound(value.frameEndKind);
        if(value.frameMode=="groups" && effectiveOrder.empty())
            throw DbError("42P20","GROUPS mode requires an ORDER BY clause");
        if(value.frameMode=="range" && offsets && effectiveOrder.size()!=1)
            throw DbError("42P20","RANGE with offset requires exactly one ORDER BY column");
        std::set<size_t> currentSources;
        if(!scopes.empty())for(const auto& range:scopes.front())currentSources.insert(range.occurrence);
        std::function<void(const Expr*)> rejectVariables;
        std::function<void(const Stmt*)> inspectChild;
        std::function<void(const FromItem*)> inspectSource;
        size_t childDepth=0;
        rejectVariables=[&](const Expr* node) {
            if(!node)return;
            if(const auto* column=dynamic_cast<const ColumnRefExpr*>(node)) {
                if(column->binding && currentSources.count(column->binding->sourceOrdinal))
                    throw DbError("42P10","argument of window frame must not contain variables");
            }
            if(node->preparedSubquery){inspectChild(node->preparedSubquery.get());return;}
            if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(node))rejectVariables(unary->operand.get());
            else if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(node)) {
                rejectVariables(binary->left.get());rejectVariables(binary->right.get());
            } else if(const auto* cast=dynamic_cast<const CastExpr*>(node))rejectVariables(cast->operand.get());
            else if(const auto* call=dynamic_cast<const FunctionCallExpr*>(node)) {
                if(call->hasOver && !childDepth)throw DbError("42P20","window functions are not allowed in window frame offsets");
                for(const auto& arg:call->args)rejectVariables(arg.get());
                for(const auto& arg:call->namedArgs)rejectVariables(arg.value.get());
                rejectVariables(call->filter.get());
                for(const auto& key:call->aggregateOrderKeys)rejectVariables(key.expr.get());
                for(const auto& field:call->over.partitionBy)rejectVariables(field.get());
                for(const auto& order:call->over.orderBy)rejectVariables(order.first.get());
                rejectVariables(call->over.frameStart.get());rejectVariables(call->over.frameEnd.get());
            } else if(const auto* conditional=dynamic_cast<const CaseExpr*>(node)) {
                rejectVariables(conditional->switchExpr.get());rejectVariables(conditional->elseExpr.get());
                for(const auto& arm:conditional->whenClauses){rejectVariables(arm.first.get());rejectVariables(arm.second.get());}
            } else if(const auto* array=dynamic_cast<const ArrayExpr*>(node)) {
                for(const auto& element:array->elements)rejectVariables(element.get());
            } else if(const auto* row=dynamic_cast<const RowExpr*>(node)) {
                for(const auto& element:row->elements)rejectVariables(element.get());
            } else if(const auto* quantified=dynamic_cast<const QuantifiedComparisonExpr*>(node)) {
                rejectVariables(quantified->left.get());rejectVariables(quantified->right.get());
            }
        };
        inspectSource=[&](const FromItem* source) {
            if(!source)return;
            inspectChild(source->subquery.get());rejectVariables(source->joinCondition.get());
            if (source->tableSample) {
                for (const auto& argument : source->tableSample->arguments) rejectVariables(argument.get());
                rejectVariables(source->tableSample->repeatable.get());
            }
            inspectSource(source->left.get());inspectSource(source->right.get());
        };
        inspectChild=[&](const Stmt* node) {
            if(!node)return;
            struct Depth {
                size_t& value;
                explicit Depth(size_t& depth):value(depth){++value;}
                ~Depth(){--value;}
            } depth(childDepth);
            if(const auto* envelope=dynamic_cast<const WithStmt*>(node)) {
                for(const auto& cte:envelope->ctes)inspectChild(cte.query.get());
                inspectChild(envelope->statement.get());return;
            }
            const auto* select=dynamic_cast<const SelectStmt*>(node);
            if(!select)return;
            for(const auto& cte:select->ctes)inspectChild(cte.query.get());
            for(const auto& target:select->selectList)rejectVariables(target.expr.get());
            rejectVariables(select->whereClause.get());rejectVariables(select->having.get());
            for(const auto& order:select->orderBy)rejectVariables(order.expr.get());
            for(const auto& group:select->groupBy)rejectVariables(group.get());
            for(const auto& group:select->groupByElems)for(const auto& field:group.exprs)rejectVariables(field.get());
            for(const auto& row:select->valuesRows)for(const auto& field:row)rejectVariables(field.get());
            for(const auto& field:select->distinctOn)rejectVariables(field.get());
            for(const auto& window:select->windowDefs) {
                for(const auto& field:window.partitionBy)rejectVariables(field.get());
                for(const auto& order:window.orderBy)rejectVariables(order.first.get());
                rejectVariables(window.frameStart.get());rejectVariables(window.frameEnd.get());
            }
            inspectSource(select->fromClause.get());
            inspectChild(select->setOpLhs.get());inspectChild(select->setOpRhs.get());
        };
        const auto prepareOffset=[&](ExprPtr& offset,Bound kind) {
            if(!offsetBound(kind))return;
            const auto source=expression(offset,scopes);
            const auto base=patternBaseType(source,offset.get());
            const bool integer=base=="smallint" || base=="integer" || base=="bigint";
            const bool number=integer || base=="numeric" || base=="real" || base=="double precision";
            std::string target="bigint";
            if(value.frameMode=="range") {
                const auto& ordering=orderTypes.front();
                const bool integralOrder=ordering=="smallint" || ordering=="integer" || ordering=="bigint";
                if(integralOrder && (integer || base=="unknown"))target=base=="unknown"?ordering:base;
                else if(ordering=="numeric" && (number || base=="unknown"))target="numeric";
                else if((ordering=="real" || ordering=="double precision") && (number || base=="unknown"))target="double precision";
                else if(window_temporal_detail::acceptsInterval(ordering) && (base=="interval" || base=="unknown"))target="interval";
                else throw DbError("0A000","RANGE offset is not supported for column type "+ordering+" and offset type "+source);
            } else if(!number && base!="unknown")
                throw DbError("42804","argument of window frame must be type bigint, not "+source);
            coerceCaseInput(offset,source,target);
            rejectVariables(offset.get());
        };
        prepareOffset(value.frameStart,value.frameStartKind);
        prepareOffset(value.frameEnd,value.frameEndKind);
        bindingWindows.erase(&value);
        boundWindows.insert(&value);
    }
    std::pair<std::string,int> projectionLabel(const Expr* expression) {
        return ExprHelper::projectionLabel(expression,[&](const std::string& spelling) {
            return metadata.declaredType?metadata.declaredType(spelling).type:
                ExprHelper::declaredTypeInput(spelling);
        });
    }
    static void setResultCollation(QueryOutputColumn& column, CollationDerivation rule) {
        if (rule.strength == CollationDerivation::Strength::Default) column.collation.reset();
        else column.collation = std::make_shared<const CollationDerivation>(std::move(rule));
    }

    CollationDerivation sourceCollation(size_t source, size_t ordinal) {
        const auto& range = result.sourceRanges.at(source);
        const auto& field = range.columns.at(ordinal);
        if (field.collation) return field.collation->asInput();
        if (!setCollationDepth || !metadata.relationCollations || range.relationName.empty() ||
            range.cteStatement || range.viewQuery || !ExprEvaluator::isCollatableType(field.type)) return {};
        auto found = sourceCollations.find(source);
        if (found == sourceCollations.end())
            found = sourceCollations.emplace(source,
                metadata.relationCollations(range.relationSchema, range.relationName)).first;
        const auto rule = found->second.find(field.name);
        if (rule == found->second.end()) return {};
        return {CollationDerivation::Strength::Implicit, rule->second};
    }

    CollationDerivation resultCollation(Expr* value) {
        return ExprEvaluator::deriveResultCollation(value, [&](const Expr* leaf) -> CollationDerivation {
            if (leaf->preparedSubquery) {
                const auto& fields = result.statementOutputs.at(leaf->preparedSubquery.get());
                if (fields.size() == 1 && fields.front().collation) return fields.front().collation->asInput();
            } else if (const auto* field = dynamic_cast<const ColumnRefExpr*>(leaf); field && field->binding) {
                return sourceCollation(field->binding->sourceOrdinal, field->binding->columnOrdinal);
            }
            return {};
        });
    }

    using ExpandedCompositeTarget = std::pair<SelectItem, QueryOutputColumn>;

    std::vector<ExpandedCompositeTarget> expandCompositeTarget(BinaryOpExpr& star,
            const std::vector<Namespace>& scopes, bool allowUnknown = false) {
        const auto clone = [](const Expr* source) {
            try { return local_expression_syntax_detail::cloneSyntaxExpression(source); }
            catch (const local_expression_syntax_detail::SyntaxCloneUnsupported&) {
                throw DbError("0A000", "row expansion cannot copy this expression");
            }
        };
        // Keep pristine syntax for independent evaluations of a computed
        // record. A direct constructor instead donates its bound children.
        auto receiver = std::move(star.left);
        auto syntax = dynamic_cast<RowExpr*>(receiver.get()) ? ExprPtr{} : clone(receiver.get());
        const auto inputType = expression(receiver, scopes);
        const auto declaration = datumMetadata(inputType, receiver.get());
        auto* row = directCompositeConstructor(receiver.get());
        const bool anonymous = inputType == "record" && row;
        if (!anonymous && (!declaration || declaration->kind != DatumKind::Record))
            throw DbError("42809", "type " + inputType + " is not composite");
        if (!anonymous && declaration->actualOid == 2249 && declaration->recordAttributes.empty())
            throw DbError("42809", "record type has not been registered");
        const bool direct = anonymous || (row && row->typeMetadata && row->resultMetadata &&
            row->typeMetadata->actualOid == declaration->actualOid &&
            row->resultMetadata->type == row->typeMetadata);
        const size_t width = anonymous ? row->elements.size() : declaration->recordAttributes.size();
        std::vector<ExpandedCompositeTarget> entries;
        entries.reserve(width);

        // Cloning a receiver deliberately makes independent evaluation sites,
        // not additional byte ranges in the original unexpanded SQL string.
        for (size_t i = 0; i < width; ++i) {
            QueryOutputColumn column;
            if (anonymous) {
                const auto* child = row->elements[i].get();
                column.name = "f" + std::to_string(i + 1);
                column.type = row->fieldTypes.at(i);
                if (!allowUnknown && common_type_detail::canonical(column.type) == "unknown")
                    throw DbError("XX000", "failed to find conversion function from unknown to text");
                column.typeMetadata = datumMetadata(column.type, child);
                column.typeOid = column.typeMetadata ? column.typeMetadata->actualOid : expressionTypeOid(child);
                column.typeMod = expressionTypeModifier(child);
            } else {
                const auto& field = declaration->recordFields.at(i);
                const auto& attribute = declaration->recordAttributes[i];
                column.name = attribute.name;
                column.type = recordFieldOutput(field);
                column.typeOid = field.actualOid;
                column.typeMod = attribute.typeMod;
                column.typeMetadata = DatumTypePtr(declaration, &field);
            }
            SelectItem item;
            item.alias = quotedTypeIdentifier(column.name); // SELECT (row).* AS name does not rename fields
            if (direct) {
                item.expr = std::move(row->elements.at(i));
                if (anonymous && ExprEvaluator::isCollatableType(column.type))
                    setResultCollation(column, resultCollation(item.expr.get()));
            } else {
                auto access = std::make_unique<BinaryOpExpr>();
                access->op = ".";
                if (i == 0) access->left = std::move(receiver);
                else {
                    access->left = clone(syntax.get());
                    const auto uses = result.uses.size(), aliases = result.projectionAliases.size();
                    (void)expression(access->left, scopes);
                    result.uses.resize(uses);
                    result.projectionAliases.resize(aliases);
                }
                auto name = std::make_unique<LiteralExpr>();
                name->value = item.alias;
                access->right = std::move(name);
                access->compositeField = CompositeFieldBinding{i, declaration->actualOid, column.type};
                access->sourceBegin = star.sourceBegin;
                access->sourceEnd = star.sourceEnd;
                item.expr = std::move(access);
            }
            valueTypeOids[item.expr.get()] = column.typeOid;
            valueTypeModifiers[item.expr.get()] = column.typeMod;
            valueTypeMetadata[item.expr.get()] = column.typeMetadata;
            entries.emplace_back(std::move(item), std::move(column));
        }
        if (receiver) retiredCompositeProjections.push_back(std::move(receiver));
        return entries;
    }

    // Flatten the expression list before widths or target casts are checked.
    // A returned type marks a bound child; ordinary arguments still go through
    // their original context, and bound subqueries/parameters are not rebound.
    std::vector<std::optional<std::string>> expandCompositeArguments(std::vector<ExprPtr>& items,
            const std::vector<Namespace>& scopes, bool allowUnknown, bool bindOthers = false) {
        if (!hasCompositeStar(items)) return {};
        std::vector<ExprPtr> expanded;
        std::vector<std::optional<std::string>> types;
        for (auto& item : items) {
            if (auto* star = compositeStar(item.get())) {
                for (auto& [target, column] : expandCompositeTarget(*star, scopes, allowUnknown)) {
                    expanded.push_back(std::move(target.expr));
                    types.emplace_back(std::move(column.type));
                }
            } else {
                types.emplace_back(bindOthers ? std::optional<std::string>(expression(item, scopes)) : std::nullopt);
                expanded.push_back(std::move(item));
            }
        }
        items = std::move(expanded);
        return types;
    }

    QueryRowDescriptor project(std::vector<SelectItem>& items, const std::vector<Namespace>& scopes,
                              std::vector<const Expr*>* leaves = nullptr,
                              std::vector<PreparedQuery::ProjectionBinding>* bindings = nullptr) {
        QueryRowDescriptor columns;
        const bool expands = leaves && bindings && std::any_of(items.begin(), items.end(),
            [](const auto& item) { return compositeStar(item.expr.get()) != nullptr; });
        std::vector<SelectItem> transformed;
        if (expands) transformed.reserve(items.size());
        for (auto& raw : items) {
            if (expands) {
                if (auto* star = compositeStar(raw.expr.get())) {
                    for (auto& [target, column] : expandCompositeTarget(*star, scopes)) {
                        leaves->push_back(target.expr.get());
                        bindings->push_back({target.expr.get(), std::nullopt});
                        columns.push_back(std::move(column));
                        transformed.push_back(std::move(target));
                    }
                    continue;
                }
                transformed.push_back(std::move(raw));
            }
            auto& item = expands ? transformed.back() : raw;
            if (!item.expr) throw DbError("42601", "query projection has no expression");
            if (item.expr && item.expr->type == ExprType::Literal &&
                static_cast<LiteralExpr*>(item.expr.get())->value == "*") {
                if (scopes.empty()) throw DbError("42601", "SELECT * has no source");
                for (const auto& range : scopes.front())requireCompleteStar(range);
                for (const auto& range : scopes.front())
                    for (size_t i = 0; i < range.columns.size(); ++i) {
                        const auto& column = range.columns[i];
                        if (!range.hiddenUnqualified.count(column.name)) {
                            columns.push_back(column);
                            if (column.collation || setCollationDepth)
                                setResultCollation(columns.back(), sourceCollation(range.occurrence, i));
                            noteCatalogValueRead(range.occurrence, column.typeOid, i);
                            if (leaves) leaves->push_back(nullptr);
                            if (bindings) bindings->push_back({item.expr.get(),
                                QueryColumnBinding{0,range.occurrence,i,column.type,range.mergedUsing,column.typeOid,column.typeMetadata}});
                        }
                    }
                continue;
            }
            if (const auto* star = dynamic_cast<ColumnRefExpr*>(item.expr.get()); star && star->isWildcard) {
                // As with a scalar column, the nearest matching qualifier
                // wins. A LATERAL target can expand a left input's star.
                const auto level = std::find_if(scopes.begin(), scopes.end(), [&](const auto& scope) {
                    return std::any_of(scope.begin(), scope.end(),
                        [&](const auto& range) { return rangeMatches(*star, range); });
                });
                if (level == scopes.end())
                    throw DbError("42P01", "missing FROM-clause entry for qualified star");
                const size_t depth = static_cast<size_t>(level - scopes.begin());
                for (const auto& range : *level) {
                    if (!rangeMatches(*star, range)) continue;
                    requireCompleteStar(range);
                    columns.insert(columns.end(), range.columns.begin(), range.columns.end());
                    for (size_t i=0; i<range.columns.size(); ++i)
                        if (range.columns[i].collation || setCollationDepth)
                            setResultCollation(columns[columns.size()-range.columns.size()+i],
                                sourceCollation(range.occurrence, i));
                    for (size_t i = 0; i < range.columns.size(); ++i)
                        noteCatalogValueRead(range.occurrence, range.columns[i].typeOid, i);
                    if (leaves) leaves->insert(leaves->end(), range.columns.size(), nullptr);
                    if (bindings)
                        for (size_t i=0;i<range.columns.size();++i)
                            bindings->push_back({item.expr.get(),
                                QueryColumnBinding{depth,range.occurrence,i,range.columns[i].type,range.mergedUsing,range.columns[i].typeOid,range.columns[i].typeMetadata}});
                }
                continue;
            }
            std::string name = "?column?";
            const bool columnLabel = dynamic_cast<ColumnRefExpr*>(item.expr.get());
            if (!item.alias.empty()) name = identifier(item.alias);
            else if(const auto label=projectionLabel(item.expr.get());label.second)name=label.first;
            const bool queryTarget=!statementOwners.empty() && statementOwners.back()->command==SqlCommand::Select;
            const auto type = expression(item.expr, scopes,{},queryTarget);
            const auto* select = queryTarget ? static_cast<const SelectStmt*>(statementOwners.back()) : nullptr;
            if (select && select->functionSourceProducer) {
                const auto* call = dynamic_cast<const FunctionCallExpr*>(item.expr.get());
                if (call && call->setReturning && !call->setReturning->sourceColumnName.empty())
                    name = call->setReturning->sourceColumnName;
            }
            const auto* literal = dynamic_cast<const LiteralExpr*>(item.expr.get());
            if(item.alias.empty() && item.expr->preparedSubquery && (!literal || !literal->arraySubquery)) {
                const auto child=result.statementOutputs.find(item.expr->preparedSubquery.get());
                if(child!=result.statementOutputs.end() && child->second.size()==1)
                    name=child->second.front().name;
            }
            if (columnLabel && item.alias.empty() && item.expr->type == ExprType::Parameter) {
                if (item.sourceExpressionEnd == std::string::npos)
                    throw DbError("XX000", "projection has no source provenance");
                std::string quoted = "\"";
                for (char c : name) { quoted += c; if (c == '"') quoted += c; }
                quoted += '"';
                item.alias = quoted;
                result.projectionAliases.emplace_back(item.sourceExpressionEnd, quoted);
            }
            QueryOutputColumn column{name, type, false, 0, expressionTypeOid(item.expr.get()),
                expressionTypeModifier(item.expr.get()),datumMetadata(type,item.expr.get())};
            if (ExprEvaluator::isCollatableType(type))
                setResultCollation(column, resultCollation(item.expr.get()));
            // Execution carries the base array tag. The actual declared
            // domain and its modifiers still belong to the output slot.
            if (column.typeMetadata && column.typeMetadata->actualOid == column.typeOid &&
                column.typeMetadata->kind == DatumKind::Array &&
                column.typeMetadata->actualOid != column.typeMetadata->codecOid &&
                mapBuiltinTypeNameToOid(column.type) != column.typeMetadata->codecOid) {
                if (auto base = builtinArrayBase(column.typeMetadata); !base.empty())
                    column.type = std::move(base);
            }
            columns.push_back(std::move(column));
            if (leaves) leaves->push_back(item.expr.get());
            if (bindings) {
                const auto* column = dynamic_cast<const ColumnRefExpr*>(item.expr.get());
                bindings->push_back({item.expr.get(),column ? column->binding : std::nullopt});
            }
        }
        if (expands) items = std::move(transformed);
        return columns;
    }
    void addReturningTransitions(const ReturningOptions& options, const Range& target,
                                 std::vector<Namespace>& scopes) {
        const auto add = [&](const std::string& name,bool explicitAlias) {
            const bool exists = std::any_of(scopes.begin(),scopes.end(),[&](const auto& scope){
                return std::any_of(scope.begin(),scope.end(),[&](const auto& range){return range.name==name;});
            });
            if (exists) {
                if (explicitAlias) throw DbError("42712","table name \""+name+"\" specified more than once");
                return;
            }
            // RETURNING OLD/NEW names are table-only transition namespaces.
            // Unqualified columns and a bare star retain the target shape.
            Range transition{"",name,target.columns};
            transition.generatedRelation=target.generatedRelation;
            for(const auto& column:transition.columns) transition.hiddenUnqualified.insert(column.name);
            scopes.front().push_back(registerSource(std::move(transition)));
        };
        if(options.oldAliased) add(identifier(options.oldAlias),true);
        if(options.newAliased) add(identifier(options.newAlias),true);
        if(!options.oldAliased) add("old",false);
        if(!options.newAliased) add("new",false);
    }
    QueryRowDescriptor projectReturning(std::vector<SelectItem>& items, std::vector<Namespace>& scopes) {
        if (!items.empty() && !statementOwners.empty() && statementOwners.back()->command == SqlCommand::Merge) {
            Range action{"", mergeActionRangeName(), {{"merge_action", "text", false, 0, 25}}};
            action.hiddenUnqualified.insert("merge_action");
            scopes.front().push_back(registerSource(std::move(action)));
        }
        auto columns = project(items, scopes);
        if (!items.empty() && columns.empty())
            throw DbError("42601", "RETURNING must have at least one column");
        return columns;
    }
    QueryRowDescriptor returning(std::vector<SelectItem>& items,
        const ReturningOptions& options,const Range& target,std::vector<Namespace> scopes) {
        if (items.empty()) return {};
        addReturningTransitions(options, target, scopes);
        return projectReturning(items, scopes);
    }
    Range relation(const std::string& source, const std::string& alias, const Ctes& ctes,
                   bool writeTarget = false) {
        CatalogManager::QualifiedName name;
        if (!CatalogManager::parseQualifiedName(source, name, true))
            throw DbError("42601", "invalid relation name");
        if (name.schema.empty()) {
            const auto cte = ctes.find(name.name);
            if (cte != ctes.end()) {
                if (cte->second.columns.empty() &&
                    !dynamic_cast<const SelectStmt*>(cte->second.statement))
                    throw DbError("0A000", "WITH query \"" + name.name + "\" does not have a RETURNING clause");
                Range range{"", alias.empty() ? name.name : identifier(alias), cte->second.columns};
                range.cteStatement = cte->second.statement;
                return range;
            }
        }
        const auto owned = metadata.queryRelation ? metadata.queryRelation(source)
            : std::optional<QueryRelationMetadata>{};
        if (!owned && !metadata.relation) throw DbError("42P01", "relation does not exist: " + source);
        const auto description = owned ? *owned : metadata.relation(source);
        if (writeTarget && description.triggerTransition)
            throw DbError("0A000", "cannot modify a trigger transition relation");
        if (writeTarget && description.sequenceOid)
            throw DbError("42809", "cannot modify a sequence as a table");
        if (writeTarget) requireWritableBuiltinRelation(description.schema, description.name);
        Range range{alias.empty() ? description.schema : "", alias.empty() ? description.name : identifier(alias), description.columns};
        range.relationSchema = description.schema;
        range.relationName = description.name;
        range.generatedRelation=description.generatedRelation;
        range.triggerTransition = description.triggerTransition;
        range.sequenceOid = description.sequenceOid;
        if (range.triggerTransition) {
            range.relationSchema.clear();
            range.relationName.clear();
        }
        if (!description.viewSql.empty()) {
            // Preparing a view does not inherit the caller's PL datums or
            // SQL ranges. The retained child owns all of its AST identities.
            static thread_local size_t viewDepth = 0;
            if (++viewDepth > 64) {
                --viewDepth;
                throw DbError("54001", "view binding nesting limit exceeded");
            }
            struct ViewDepth { size_t& depth; ~ViewDepth() { --depth; } } guard{viewDepth};
            auto viewMetadata = metadata;
            viewMetadata.queryRelation = {};
            range.viewQuery = std::make_shared<PreparedQuery>(prepareQuery(description.viewSql, {}, viewMetadata));
            // UNKNOWN strings/NULL finalize to text at the view relation
            // boundary, just as for a derived/CTE source. This is static
            // metadata; never execute a first row to discover the type.
            auto* viewSelect = dynamic_cast<SelectStmt*>(range.viewQuery->ast.get());
            for (size_t i = 0; i < range.viewQuery->output.size(); ++i) {
                auto& column = range.viewQuery->output[i];
                if (column.type != "unknown") continue;
                const auto castOutput = [](ExprPtr& expression) {
                    auto cast = std::make_unique<CastExpr>();
                    cast->typeName = "text"; cast->implicit = true;
                    cast->sourceBegin = expression->sourceBegin; cast->sourceEnd = expression->sourceEnd;
                    cast->operand = std::move(expression); expression = std::move(cast);
                };
                if (viewSelect && viewSelect->command == SqlCommand::Values) {
                    for (auto& row : viewSelect->valuesRows) castOutput(row.at(i));
                } else if (viewSelect && viewSelect->selectList.size() == range.viewQuery->output.size()) {
                    castOutput(viewSelect->selectList[i].expr);
                    // The retained projection must refer to its actual new
                    // root, not the still-live operand of this implicit cast.
                    auto& projected = range.viewQuery->projectionBindings.at(viewSelect).at(i);
                    projected.expression = viewSelect->selectList[i].expr.get();
                    projected.column.reset();
                }
                else throw DbError("0A000", "view UNKNOWN output requires additional projection lowering");
                column.type = "text";
            }
            range.viewQuery->statementOutputs[range.viewQuery->ast.get()] = range.viewQuery->output;
            if (range.columns.empty()) range.columns = range.viewQuery->output;
            if (range.columns.size() != range.viewQuery->output.size())
                throw DbError("XX000", "view output width differs from its catalog descriptor");
            for (size_t i=0; i<range.columns.size(); ++i)
                range.columns[i].collation = range.viewQuery->output[i].collation;
        }
        return range;
    }
    struct UsingField {
        Range* range = nullptr;
        size_t column = 0;
        size_t count = 0;
        QueryOutputColumn& descriptor() const { return range->columns[column]; }
    };
    struct UsingOutput {
        Range range;
        std::vector<std::pair<size_t, PreparedQuery::ArrayUsingKey>> arrayKeys;
    };

    static bool builtinUsingArray(const QueryOutputColumn& field) {
        const auto& type = field.typeMetadata;
        if (!type || type->kind != DatumKind::Array || !type->actualOid || !type->arrayElement ||
            type->arrayElement->kind != DatumKind::Scalar || type->arrayElement->enumType ||
            type->arrayElement->actualOid != type->arrayElement->codecOid ||
            !type->arrayElement->actualOid || mapBuiltinTypeNameToOid(field.type) != type->codecOid)
            return false;
        // Older ordinary arrays can store a scalar attribute OID with an
        // attndims declaration. datumType has already verified its backlink.
        return field.typeOid == type->actualOid || (type->actualOid == type->codecOid &&
            field.typeOid == type->arrayElement->actualOid);
    }

    void normalizeUsingArray(const UsingField& field) {
        auto& column = field.descriptor();
        if (column.typeOid == column.typeMetadata->actualOid) return;
        column.typeOid = column.typeMetadata->actualOid;
        result.sourceRanges.at(field.range->occurrence).columns.at(field.column).typeOid = column.typeOid;
    }

    void appendUsingColumn(UsingOutput& merged, const std::string& key,
                           const UsingField& left, const UsingField& right, const std::string& join) {
        auto& a = left.descriptor();
        auto& b = right.descriptor();
        noteCatalogValueRead(left.range->occurrence, a.typeOid, left.column);
        noteCatalogValueRead(right.range->occurrence, b.typeOid, right.column);
        const bool arrays = builtinUsingArray(a) && builtinUsingArray(b);
        // USING resolves equality on the original inputs before it chooses a
        // common output. An output cast cannot make different codecs comparable.
        if (arrays && a.typeMetadata->codecOid != b.typeMetadata->codecOid)
            throw DbError("42883", "operator does not exist: " + a.type + " = " + b.type);
        const auto type = selectCommonType({a.type,b.type}, "JOIN/USING");
        if (!arrays) {
            merged.range.columns.push_back({key,type,false,0,0,-1,
                metadata.datumType ? metadata.datumType(type,0) : DatumTypePtr{}});
            return;
        }
        normalizeUsingArray(left);
        normalizeUsingArray(right);
        const bool sameType = a.typeOid == b.typeOid;
        const auto modifier = sameType && a.typeMod == b.typeMod ? a.typeMod : -1;
        auto declaration = sameType ? a.typeMetadata
            : metadata.datumType ? metadata.datumType(type, mapBuiltinTypeNameToOid(type)) : DatumTypePtr{};
        if (!declaration || declaration->kind != DatumKind::Array)
            throw DbError("XX000", "JOIN USING lost its common array type");
        if (declaration->actualOid == declaration->codecOid && declaration->effectiveTypeMod != modifier) {
            auto adjusted = std::make_shared<DatumType>(*declaration);
            adjusted->effectiveTypeMod = modifier;
            declaration = std::move(adjusted);
        }
        const auto oid = declaration->actualOid;
        const bool leftVar = a.typeOid == oid && a.typeMod == modifier;
        const bool rightVar = b.typeOid == oid && b.typeMod == modifier;
        using Output = PreparedQuery::ArrayUsingKey::Output;
        auto output = Output::Left;
        if (join.find("full") != std::string::npos) output = Output::Coalesce;
        else if (join.find("right") != std::string::npos ||
            (join.find("left") == std::string::npos && !leftVar && rightVar)) output = Output::Right;
        std::optional<QueryColumnBinding> origin;
        if ((output == Output::Left && leftVar) || (output == Output::Right && rightVar)) {
            const auto& input = output == Output::Left ? left : right;
            const auto& field = input.descriptor();
            origin.emplace(QueryColumnBinding{0,input.range->occurrence,input.column,field.type,
                input.range->mergedUsing,field.typeOid,field.typeMetadata});
        }
        merged.arrayKeys.push_back({merged.range.columns.size(), {output, std::move(origin)}});
        merged.range.columns.push_back({key,type,false,0,oid,modifier,std::move(declaration)});
    }

    UsingOutput mergeUsing(FromItem* item, Namespace& left, Namespace& right) {
        const auto join = SQLParser::toLower(item->joinType);
        std::vector<std::string> keys;
        std::set<std::string> seen;
        for (const auto& spelling : item->usingCols) {
            const auto key = identifier(spelling);
            if (!seen.insert(key).second)
                throw DbError("42701", "column \"" + key + "\" appears more than once in USING clause");
            keys.push_back(key);
        }
        if (join.rfind("natural", 0) == 0) {
            for (const auto& range : left) requireCompleteStar(range);
            for (const auto& range : right) requireCompleteStar(range);
            for (const auto& a : left) for (const auto& x : a.columns)
                for (const auto& b : right) for (const auto& y : b.columns)
                    if (x.name == y.name && !a.hiddenUnqualified.count(x.name) &&
                        !b.hiddenUnqualified.count(y.name) && seen.insert(x.name).second) keys.push_back(x.name);
        }
        UsingOutput merged;
        for (const auto& key : keys) {
            const auto find = [&](Namespace& side) {
                UsingField found;
                for (auto& range : side) {
                    if (key == "nspacl" && incompleteNamespaceCatalog(range))
                        throw DbError("0A000", "pg_namespace ACL JOIN key is not implemented");
                    if ((range.relationName == "pg_settings" || range.relationName == "pg_am") &&
                        incompleteOwnedCatalog(range) &&
                        system_catalog::unownedColumn(range.relationName, range.columns, key))
                        throw DbError("0A000", range.relationName + " JOIN key is not implemented");
                    if (range.hiddenUnqualified.count(key)) continue;
                    for (size_t i = 0; i < range.columns.size(); ++i)
                        if (range.columns[i].name == key) found = {&range, i, found.count + 1};
                }
                return found;
            };
            const auto a = find(left), b = find(right);
            if (!a.count || !b.count)
                throw DbError("42703", "column \"" + key + "\" specified in USING does not exist");
            if (a.count > 1 || b.count > 1) throw DbError("42702", "USING column is ambiguous");
            appendUsingColumn(merged, key, a, b, join);
            const auto hide = [&](Range& range) {
                range.hiddenUnqualified.insert(key);
                result.sourceRanges.at(range.occurrence).hiddenUnqualified.insert(key);
            };
            for (auto& range : left) hide(range);
            for (auto& range : right) hide(range);
        }
        return merged;
    }

    void registerUsingOutput(Namespace& scope, UsingOutput merged, FromItem* item) {
        if (merged.range.columns.empty()) return;
        merged.range.mergedUsing = true;
        auto range = registerSource(std::move(merged.range), item);
        for (auto& [column, key] : merged.arrayKeys)
            result.arrayUsingKeys.emplace(std::make_pair(range.occurrence, column), std::move(key));
        scope.insert(scope.begin(), std::move(range));
    }

    void finishFunctionSourceColumns(const FromItem& source, QueryRowDescriptor& columns) const {
        if (source.type != FromItem::Type::Function) return;
        for (const auto& column : columns) {
            if (column.type == "record")
                throw DbError("42601", "a column definition list is required for functions returning record");
            if (column.typeMetadata && column.typeMetadata->kind == DatumKind::Record)
                throw DbError("0A000", "functions returning records in FROM require a column descriptor");
        }
        if (!source.withOrdinality) return;
        QueryOutputColumn ordinal{"ordinality", "bigint", false, 0, 20};
        if (metadata.datumType) ordinal.typeMetadata = metadata.datumType("bigint", 20);
        columns.push_back(std::move(ordinal));
    }

    Namespace from(FromItem* item, const std::vector<Namespace>& outer, const Ctes& ctes,
                   const Namespace* leftInput = nullptr) {
        if (!item) return {};
        const auto aliases=[&](Range range) {
            requireOwnedAliasPrefix(range,item->columnAliases.size());
            if(incompleteNamespaceCatalog(range) && item->columnAliases.size()==4)
                throw DbError("0A000","pg_namespace ACL column aliases are not implemented");
            if(item->columnAliases.size()>range.columns.size())
                throw DbError("42P10","source alias has more column names than its relation");
            for(size_t i=0;i<item->columnAliases.size();++i)range.columns[i].name=identifier(item->columnAliases[i]);
            return registerSource(std::move(range),item);
        };
        if (item->type == FromItem::Type::Table) {
            auto range = relation(item->tableName, item->alias, ctes);
            if (item->tableSample) {
                if (range.cteStatement || range.viewQuery || range.triggerTransition)
                    throw DbError("0A000", "TABLESAMPLE clause can only be applied to tables and materialized views");
                if (range.relationSchema == "pg_catalog" || range.relationSchema == "information_schema")
                    throw DbError("0A000", "TABLESAMPLE is unavailable on virtual catalogs");
                auto& sample = *item->tableSample;
                CatalogManager::QualifiedName method;
                if (!CatalogManager::parseQualifiedName(sample.method, method, true) ||
                    (!method.schema.empty() && method.schema != "pg_catalog") ||
                    (method.name != "system" && method.name != "bernoulli"))
                    throw DbError("42704", "tablesample method " + sample.method + " does not exist");
                sample.method = method.name;
                if (sample.arguments.size() != 1)
                    throw DbError("2202H", "tablesample method " + method.name + " requires 1 argument, not " +
                        std::to_string(sample.arguments.size()));
                auto scopes = outer;
                scopes.insert(scopes.begin(), Namespace{});
                const auto* owner = statementOwners.empty() ? nullptr : statementOwners.back();
                ExpressionScope context(expressionContexts, owner, "functions in FROM");
                const auto bind = [&](ExprPtr& value, const std::string& target, const char* clause) {
                    const auto source = expression(value, scopes);
                    const auto base = patternBaseType(source, value.get());
                    const bool narrowFloat = base == "double precision" && target == "real";
                    if (!narrowFloat && !common_type_detail::implicit(base, target))
                        throw DbError("42804", std::string("argument of ") + clause +
                            " must be type " + target + ", not type " + source);
                    coerceCaseInput(value, source, target);
                };
                bind(sample.arguments.front(), "real", "TABLESAMPLE");
                if (sample.repeatable) bind(sample.repeatable, "double precision", "REPEATABLE");
            }
            return {aliases(std::move(range))};
        }
        if (item->type == FromItem::Type::Subquery || item->type == FromItem::Type::Function) {
            if (!item->subquery) throw DbError("42601", "derived query is missing");
            auto derivedOuter = outer;
            // A non-LATERAL source cannot see this SQL level's siblings,
            // but its lexical level still counts for ancestor provenance.
            if (item->lateral && !leftInput)
                throw DbError("0A000", "unsupported LATERAL source for result description");
            derivedOuter.insert(derivedOuter.begin(), item->lateral ? *leftInput : Namespace{});
            auto columns = statement(*item->subquery, derivedOuter, ctes);
            for (auto& column : columns) if (column.type == "unknown") {
                    column.type = "text";
                    if(metadata.datumType)column.typeMetadata=metadata.datumType("text",25);
                }
            finishFunctionSourceColumns(*item, columns);
            return {aliases({"", item->alias.empty() ? "" : identifier(item->alias), std::move(columns)})};
        }
        if (item->type != FromItem::Type::Join) throw DbError("0A000", "source requires structured preparation");
        auto left = from(item->left.get(), outer, ctes);
        const bool visible = item->joinType == "CROSS" || item->joinType == "INNER" ||
                             item->joinType == "LEFT";
        auto right = from(item->right.get(), outer, ctes, visible ? &left : nullptr);
        checkRangeConflicts(left, right);
        auto merged = mergeUsing(item, left, right);
        left.insert(left.end(), right.begin(), right.end());
        auto scopes = outer; scopes.insert(scopes.begin(), left);
        if (item->joinCondition) {
            ExpressionScope context(expressionContexts, statementOwners.empty() ? nullptr : statementOwners.back(),
                                    "JOIN conditions");
            const auto condition = expression(item->joinCondition, scopes);
            const auto type = common_type_detail::canonical(condition);
            if (type != "unknown" && type != "boolean")
                throw DbError("42804", "argument of JOIN/ON must be type boolean");
            coerceCaseInput(item->joinCondition, condition, "boolean");
        }
        registerUsingOutput(left, std::move(merged), item);
        return left;
    }
    QueryRowDescriptor statement(Stmt& node, const std::vector<Namespace>& outer, Ctes ctes) {
        const auto* select = dynamic_cast<const SelectStmt*>(&node);
        const bool set = select && select->setOp != SetOp::None;
        struct Restore { size_t& depth; bool set; ~Restore() { depth -= set; } } restore{setCollationDepth, set};
        setCollationDepth += set;
        auto columns = statementImpl(node, outer, std::move(ctes));
        result.statementOutputs[&node] = columns;
        return columns;
    }
    void coerceSetInput(Stmt* statement,size_t ordinal,const std::string& sourceType,
                        const std::string& targetType,int32_t targetTypeMod = -1) {
        auto* select=dynamic_cast<SelectStmt*>(statement);
        if(!select)throw DbError("XX000","set operand lost its prepared SELECT");
        auto bindings=result.projectionBindings.find(select);
        if(bindings==result.projectionBindings.end() || ordinal>=bindings->second.size())
            throw DbError("XX000","unknown set output has no projection provenance");
        const auto* original=bindings->second[ordinal].expression;
        auto item=std::find_if(select->selectList.begin(),select->selectList.end(),
            [&](const auto& value){return value.expr.get()==original;});
        if(item==select->selectList.end() || (sourceType=="unknown" && bindings->second[ordinal].column))
            throw DbError("XX000","unknown set output has no direct value site");
        // Scalar UNKNOWN INTERVAL input is parsed in the target's field
        // range: '4' can mean years or minutes, not necessarily seconds.
        // Array input deliberately keeps its generic element-input stage;
        // PostgreSQL applies element typmods only after that parsing stage.
        const bool interval = common_type_detail::canonical(targetType) == "interval";
        coerceCaseInput(item->expr,sourceType,targetType,
            interval ? interval_type_detail::unpack(targetTypeMod) : std::vector<std::string>{});
        // Replacing the genuine value root must preserve expanded-output
        // identity. Source bytes/parameter uses and output labels stay put.
        for(auto& binding:bindings->second)
            if(binding.expression==original) {
                binding.expression=item->expr.get();
                if(sourceType!="unknown")binding.column.reset();
            }
        auto& leaves=projectionLeaves[select];
        for(auto& leaf:leaves)if(leaf==original)leaf=item->expr.get();
        if(sourceType!="unknown")(void)declaredType(targetType,item->expr.get());
        if(auto output=result.statementOutputs.find(statement);output!=result.statementOutputs.end()) {
            output->second.at(ordinal).type=targetType;
            output->second.at(ordinal).typeOid=sourceType=="unknown"?0:expressionTypeOid(item->expr.get());
            output->second.at(ordinal).typeMetadata=datumMetadata(targetType,item->expr.get());
            output->second.at(ordinal).typeMod=interval ? targetTypeMod : -1;
        }
    }
    void coerceSetUnknown(Stmt* statement,size_t ordinal,const std::string& targetType,
                          int32_t targetTypeMod = -1) {
        coerceSetInput(statement,ordinal,"unknown",targetType,targetTypeMod);
    }
    void bindRowCount(ExprPtr& count,const char* clause,
                      const std::vector<Namespace>& scopes,const Stmt* owner) {
        if(!count)return;
        std::vector<size_t> references;
        const auto previousOrder=setOrderScope;setOrderScope=nullptr;
        ExpressionScope context(expressionContexts, owner, clause);
        columnReferences.push_back(&references);
        struct Restore {
            std::vector<std::vector<size_t>*>& references;
            const QueryRowDescriptor*& order;const QueryRowDescriptor* previous;
            ~Restore(){references.pop_back();order=previous;}
        } restore{columnReferences,setOrderScope,previousOrder};
        const auto source=expression(count,scopes);
        const auto base=patternBaseType(source,count.get());
        if(base!="unknown" && base!="smallint" && base!="integer" && base!="bigint" && base!="oid" &&
           base!="numeric" && base!="real" && base!="double precision")
            throw DbError("42804",std::string("argument of ")+clause+" must be type bigint, not "+source);
        coerceCaseInput(count,source,"bigint");
        if(!scopes.empty())for(const auto& range:scopes.front())
            if(std::find(references.begin(),references.end(),range.occurrence)!=references.end())
                throw DbError("42P10",std::string("argument of ")+clause+" must not contain variables");
    }
    std::vector<std::string> bindValuesRow(std::vector<ExprPtr>& row,
            const std::vector<Namespace>& scopes, const Stmt* owner, bool allowDefault) {
        ExpressionScope context(expressionContexts, owner, "VALUES");
        auto expanded = !allowDefault ? expandCompositeArguments(row, scopes, false, true)
                                      : std::vector<std::optional<std::string>>{};
        std::vector<std::string> types;
        types.reserve(row.size());
        for (size_t i = 0; i < row.size(); ++i) {
            auto& value = row[i];
            if (!expanded.empty() && expanded[i]) {
                types.push_back(std::move(*expanded[i]));
                continue;
            }
            const auto* literal = allowDefault ? dynamic_cast<const LiteralExpr*>(value.get()) : nullptr;
            const bool defaultValue = literal && !literal->preparedSubquery && literal->typeName.empty() &&
                SQLParser::toLower(literal->value) == "default";
            types.push_back(defaultValue ? "default" : expression(value, scopes));
        }
        return types;
    }
    bool bindTextLiteral(ExprPtr& field, const std::string& type) {
        if (type != "unknown" && (type != "text" || expressionTypeOid(field.get()) != 25)) return false;
        if (auto* collate = dynamic_cast<UnaryOpExpr*>(field.get());
            collate && collate->op.rfind("COLLATE ", 0) == 0)
            return bindTextLiteral(collate->operand, type);

        auto* input = &field;
        if (auto* cast = dynamic_cast<CastExpr*>(field.get())) input = &cast->operand;
        else if (auto* cast = dynamic_cast<BinaryOpExpr*>(field.get()); cast && cast->op == "::")
            input = &cast->left;
        auto* literal = dynamic_cast<LiteralExpr*>(input->get());
        if (!literal || literal->preparedSubquery || literal->arraySubquery ||
            (input != &field && !literal->typeName.empty())) return false;

        const auto tokens = SQLParser::tokenize(literal->value);
        if (tokens.size() != 1 || tokens.front().empty() ||
            (tokens.front().front() != '\'' && SQLParser::toLower(tokens.front()) != "null")) return false;

        // The lexer has decoded the SQL literal and binding resolved the
        // builtin text codec. Keep the literal at its original query site
        // without repeating type lookup or applying a cast to a row value.
        if (input != &field) {
            auto original = std::move(field);
            field = std::move(*input);
            field->sourceBegin = original->sourceBegin;
            field->sourceEnd = original->sourceEnd;
            valueTypeOids.erase(original.get());
            valueTypeMetadata.erase(original.get());
            valueTypeModifiers.erase(original.get());
        }
        literal->typeName = "text";
        literal->analyzedPrimitiveConstant = true;
        valueTypeOids[literal] = 25;
        return true;
    }
    void checkSetLocking(const SelectStmt& select) {
        if (!select.locking.empty())
            throw DbError("0A000", "FOR " + select.locking.front().strength +
                " is not allowed with UNION/INTERSECT/EXCEPT");
    }
    QueryRowDescriptor bindSetOperand(Stmt& operand, const std::vector<Namespace>& outer,
                                     const Ctes& ctes) {
        if (const auto* select = dynamic_cast<const SelectStmt*>(&operand)) checkSetLocking(*select);
        return statement(operand, outer, ctes);
    }
    QueryRowDescriptor setColumns(SelectStmt& select,QueryRowDescriptor left,QueryRowDescriptor right,
                                  const std::vector<Namespace>& outer) {
        if(left.size()!=right.size())throw DbError("42601","set query column count mismatch");
        auto output=left;
        for(size_t i=0;i<left.size();++i) {
            auto leftType=left[i].type,rightType=right[i].type;
            // Identical domains retain their declared identity. Otherwise
            // UNION selects on the actual domain bases, not assignment casts.
            if(metadata.baseType && common_type_detail::canonical(leftType)!=common_type_detail::canonical(rightType)) {
                leftType=metadata.baseType(leftType,left[i].typeOid);
                rightType=metadata.baseType(rightType,right[i].typeOid);
            }
            const auto common=selectCommonType({leftType,rightType},"set query");
            // A set's typmod survives only identical input declarations of
            // the common type. A cast/promotion cannot inherit the seed's cap.
            if(left[i].typeMod!=right[i].typeMod ||
               common_type_detail::canonical(left[i].type)!=common_type_detail::canonical(common) ||
               common_type_detail::canonical(right[i].type)!=common_type_detail::canonical(common))
                output[i].typeMod=-1;
            // A common result is not the left branch's physical type identity
            // when coercion or a different catalog type produced its value.
            if(!left[i].typeOid || left[i].typeOid!=right[i].typeOid ||
               common_type_detail::canonical(left[i].type)!=common_type_detail::canonical(common) ||
               common_type_detail::canonical(right[i].type)!=common_type_detail::canonical(common))
                output[i].typeOid=metadata.declaredType?metadata.declaredType(common).typeOid:0;
            if(common_type_detail::canonical(left[i].type)=="unknown") {
                coerceSetUnknown(select.setOpLhs?select.setOpLhs.get():&select,i,common);
                left[i].type=common;
            }
            if(common_type_detail::canonical(right[i].type)=="unknown") {
                coerceSetUnknown(select.setOpRhs.get(),i,common);
                right[i].type=common;
            }
            output[i].type=common;
            if (ExprEvaluator::isCollatableType(common)) {
                auto rule = CollationDerivation::merge(left[i].collation ? *left[i].collation : CollationDerivation{},
                    right[i].collation ? *right[i].collation : CollationDerivation{});
                if (rule.strength == CollationDerivation::Strength::Conflict &&
                    (select.setOp != SetOp::Union || !select.setOpAll))
                    throw DbError("42P21", "collation mismatch between implicit collations");
                setResultCollation(output[i], rule.asInput());
            } else output[i].collation.reset();
            if(metadata.datumType) {
                const bool same=left[i].typeMetadata && right[i].typeMetadata &&
                    left[i].typeMetadata->actualOid==right[i].typeMetadata->actualOid &&
                    common_type_detail::canonical(left[i].type)==common_type_detail::canonical(common) &&
                    common_type_detail::canonical(right[i].type)==common_type_detail::canonical(common);
                output[i].typeMetadata=same?left[i].typeMetadata:metadata.datumType(common,output[i].typeOid);
                if(output[i].typeMetadata && output[i].typeMod>=0 &&
                   output[i].typeMetadata->effectiveTypeMod!=output[i].typeMod) {
                    auto modified=std::make_shared<DatumType>(*output[i].typeMetadata);
                    modified->effectiveTypeMod=output[i].typeMod;output[i].typeMetadata=std::move(modified);
                }
            }
        }
        result.setOperationInputs[&select]={std::move(left),std::move(right)};
        if(select.withTies && select.orderBy.empty())throw DbError("42601","WITH TIES cannot be specified without ORDER BY");
        auto& keys = result.setOrderColumns[&select];
        for (auto& order : select.orderBy) {
            // Transform names, routine signatures and analysis-time inputs
            // before rejecting an additional expression as a set sort key.
            // This scope is the genuine set output descriptor; no physical
            // source occurrence or executable datum is fabricated.
            const auto previous=setOrderScope;setOrderScope=&output;
            struct RestoreOrderScope { const QueryRowDescriptor*& slot;const QueryRowDescriptor* previous;~RestoreOrderScope(){slot=previous;} } guard{setOrderScope,previous};
            expression(order.expr,{});
            const auto* column = dynamic_cast<const ColumnRefExpr*>(order.expr.get());
            const auto* literal = dynamic_cast<const LiteralExpr*>(order.expr.get());
            size_t ordinal = output.size();
            if (column) {
                if (!column->schema.empty() || !column->table.empty())
                    throw DbError("42P01", "set ORDER BY has no branch FROM namespace");
                for (size_t i=0;i<output.size();++i) if (output[i].name == column->column) {
                    if (ordinal != output.size()) throw DbError("42702", "ORDER BY name is ambiguous");
                    ordinal = i;
                }
                if (ordinal == output.size()) throw DbError("42703", "ORDER BY column does not exist: " + column->column);
            } else if (literal && literal->typeName.empty() && !literal->preparedSubquery &&
                       !literal->value.empty() && std::all_of(literal->value.begin(),literal->value.end(),
                           [](unsigned char value){return value>='0' && value<='9';})) {
                size_t position = 0;
                for (const auto value : literal->value) {
                    if (position > output.size()) break;
                    position = position * 10 + size_t(value-'0');
                }
                if (!position || position > output.size()) throw DbError("42P10", "ORDER BY position is not in select list");
                ordinal = position-1;
            } else if (literal && !literal->preparedSubquery && literal->typeName.empty()) {
                if(decimalIntegerConstant(literal->value))throw DbError("42P10","ORDER BY position is not in select list");
                throw DbError("42601","non-integer constant in ORDER BY");
            } else throw DbError("0A000", "invalid UNION/INTERSECT/EXCEPT ORDER BY clause");
            if (output[ordinal].collation && output[ordinal].collation->strength == CollationDerivation::Strength::Conflict)
                throw DbError("42P22", "could not determine which collation to use for string comparison");
            keys.push_back(ordinal);
            // The common output owns enum identity, including a genuine
            // catalog OID. No branch datum or namespace guess prepares it.
            bindSortOperator(order, output[ordinal].type, output[ordinal].typeOid, output[ordinal].typeMetadata);
        }
        // Global set counts have their own empty current-query namespace.
        // The temporary ORDER output namespace and either branch FROM are
        // not visible; genuine ancestor scopes retain their exact depth.
        auto countScopes=outer;countScopes.insert(countScopes.begin(),Namespace{});
        bindRowCount(select.offsetExpr,"OFFSET",countScopes,&select);
        bindRowCount(select.limitExpr,"LIMIT",countScopes,&select);
        if(select.fetchFirst && select.withTies && !select.limit && !select.signedFetchCount && !select.limitExpr)
            throw DbError("2201W","row count cannot be null in FETCH FIRST ... WITH TIES clause");
        return output;
    }
    QueryRowDescriptor statementImpl(Stmt& node, const std::vector<Namespace>& outer, Ctes ctes) {
        if (bindingAssignmentQuery) {
            const auto* select = dynamic_cast<const SelectStmt*>(&node);
            if (!select || !select->locking.empty() || std::any_of(select->ctes.begin(), select->ctes.end(),
                    [](const auto& cte) { return cte.recursive; }))
                throw DbError("0A000", "assignment subquery requires an ordinary read-only query");
        }
        if (++depth > 128) throw DbError("54001", "query binding nesting limit exceeded");
        struct Depth { size_t& value; ~Depth() { --value; } } guard{depth};
        statementOwners.push_back(&node);
        struct OwnerScope { std::vector<const Stmt*>& owners; ~OwnerScope() { owners.pop_back(); } } ownerScope{statementOwners};
        cteScopes.push_back(&ctes);
        struct CteScope { std::vector<const Ctes*>& stack; ~CteScope() { stack.pop_back(); } } cteScope{cteScopes};
        const auto bindDefinitions = [&](std::vector<SelectStmt::CTE>& definitions) {
            // WITH definitions cannot see sibling FROM ranges of this SQL
            // level. Retain its empty lexical frame for ancestor provenance.
            auto cteOuter = outer;
            cteOuter.insert(cteOuter.begin(), Namespace{});
            for (auto& cte : definitions) {
                if (!cte.query) throw DbError("42601", "WITH query is missing");
                const std::string name = identifier(cte.name);
                QueryRowDescriptor columns;
                auto* recursive = dynamic_cast<SelectStmt*>(cte.query.get());
                if (cte.recursive && recursive && recursive->setOp != SetOp::None) {
                    // Seed only from the non-recursive term; never execute it.
                    if(recursive->setOpLhs)columns=bindSetOperand(*recursive->setOpLhs,cteOuter,ctes);
                    else {
                        StmtPtr tail = std::move(recursive->setOpRhs);
                        struct RestoreTail { StmtPtr& slot; StmtPtr& tail; ~RestoreTail(){slot=std::move(tail);} }
                            restore{recursive->setOpRhs,tail};
                        columns = statement(*recursive, cteOuter, ctes);
                    }
                    applyNames(columns, cte.columnNames);
                    auto seed=columns;
                    for(auto& column:seed)if(column.type=="unknown") {
                        column.type="text";
                        if(metadata.datumType)column.typeMetadata=metadata.datumType("text",25);
                    }
                    auto inner = ctes; inner[name] = {seed, cte.query.get()};
                    if (recursive->setOpRhs) {
                        const auto firstRange=result.sourceRanges.size();
                        auto rhs = statement(*recursive->setOpRhs, cteOuter, inner);
                        if (rhs.size() != columns.size()) throw DbError("42601", "recursive query column count mismatch");
                        const bool selfReference=std::any_of(result.sourceRanges.begin()+firstRange,
                            result.sourceRanges.end(),[&](const auto& range){return range.cteStatement==cte.query.get();});
                        if(selfReference) {
                            for(size_t i=0;i<columns.size();++i)if(columns[i].type=="unknown")
                                coerceSetUnknown(recursive->setOpLhs?recursive->setOpLhs.get():recursive,i,"text");
                            const auto common=setColumns(*recursive,seed,std::move(rhs),cteOuter);
                            for(size_t i=0;i<seed.size();++i)
                                if(common_type_detail::canonical(common[i].type)!=common_type_detail::canonical(seed[i].type) ||
                                   common[i].typeMod!=seed[i].typeMod ||
                                   (common[i].typeOid && seed[i].typeOid && common[i].typeOid!=seed[i].typeOid))
                                    throw DbError("42804","recursive query column "+std::to_string(i+1)+
                                        " has a different type or type modifier in its non-recursive term");
                            columns=std::move(seed);
                        } else columns=setColumns(*recursive,std::move(columns),std::move(rhs),cteOuter);
                    }
                } else columns = statement(*cte.query, cteOuter, ctes);
                applyNames(columns, cte.columnNames);
                // A relation's unknown output is finalized as text. Only a
                // direct INSERT SELECT literal retains assignment context;
                // equal bytes from a derived/CTE TEXT cell cannot gain it.
                for (auto& column : columns) if (column.type == "unknown") {
                    column.type = "text";
                    if(metadata.datumType)column.typeMetadata=metadata.datumType("text",25);
                }
                result.statementOutputs[cte.query.get()] = columns;
                ctes[name] = {std::move(columns), cte.query.get()};
            }
        };
        if (auto* envelope = dynamic_cast<WithStmt*>(&node)) {
            if (!envelope->statement) throw DbError("42601", "WITH primary statement is missing");
            bindDefinitions(envelope->ctes);
            return statement(*envelope->statement, outer, ctes);
        }
        if (auto* select = dynamic_cast<SelectStmt*>(&node)) {
            bindDefinitions(select->ctes);
            if (select->setOp != SetOp::None) checkSetLocking(*select);
            if (select->setOpLhs) {
                auto columns = bindSetOperand(*select->setOpLhs, outer, ctes);
                if(!select->setOpRhs)throw DbError("42601","set query right operand is missing");
                return setColumns(*select,std::move(columns),bindSetOperand(*select->setOpRhs,outer,ctes),outer);
            }
            auto scopes = outer;
            scopes.insert(scopes.begin(), from(select->fromClause.get(), outer, ctes));
            for (const auto& lock : select->locking) {
                for (const auto& range : scopes.front()) {
                    if (!range.sequenceOid) continue;
                    const bool targeted = lock.tables.empty() ||
                        std::any_of(lock.tables.begin(), lock.tables.end(), [&](const auto& spelling) {
                            CatalogManager::QualifiedName name;
                            return CatalogManager::parseQualifiedName(spelling, name, true) &&
                                   name.schema.empty() && name.name == range.name;
                        });
                    if (targeted) throw DbError("42809", "cannot lock rows in a sequence");
                }
            }
            if (!select->locking.empty() && std::any_of(scopes.front().begin(), scopes.front().end(),
                    [](const auto& range) { return bool(range.triggerTransition); })) {
                bool implicitOnly = true;
                for (const auto& lock : select->locking) for (const auto& spelling : lock.tables) {
                    implicitOnly = false;
                    CatalogManager::QualifiedName name;
                    if (!CatalogManager::parseQualifiedName(spelling, name, true) || !name.schema.empty())
                        throw DbError("42601", "row locking requires unqualified relation names");
                    if (std::any_of(scopes.front().begin(), scopes.front().end(), [&](const auto& range) {
                            return range.triggerTransition && range.name == name.name;
                        }))
                        throw DbError("0A000", "cannot lock a trigger transition relation");
                }
                // An implicit lock clause does not mark named row stores.
                // Discard it only if it cannot mark any physical source.
                if (implicitOnly && std::all_of(scopes.front().begin(), scopes.front().end(),
                        [](const auto& range) { return range.triggerTransition || range.mergedUsing; })) {
                    if (select->distinct || !select->distinctOn.empty() || !select->groupBy.empty() ||
                        !select->groupByElems.empty() || select->having)
                        throw DbError("0A000", "row locking is not allowed with DISTINCT, GROUP BY or HAVING");
                    implicitTransitionLocks.insert(select);
                }
            }
            auto& projected = result.projectionBindings[select]; projected.clear();
            auto columns = project(select->selectList, scopes, &projectionLeaves[select], &projected);
            if (select->command == SqlCommand::Values && !select->valuesRows.empty()) {
                columns.clear();
                size_t width=0;
                std::vector<std::vector<std::string>> inputs;
                // VALUES transforms every row before choosing a column's
                // common type. A late routine/name error cannot be hidden by
                // premature conversion of an earlier UNKNOWN string.
                for(auto& row:select->valuesRows) {
                    auto types = bindValuesRow(row, scopes, select, false);
                    if(inputs.empty())width=types.size();
                    if(row.size()!=width)throw DbError("42601","VALUES lists must all be the same length");
                    inputs.push_back(std::move(types));
                }
                for(size_t column=0;column<width;++column) {
                    std::vector<std::string> types;
                    std::vector<std::pair<std::string,const Expr*>> modifierInputs;
                    for(size_t row=0;row<inputs.size();++row) {
                        types.push_back(inputs[row][column]);
                        modifierInputs.emplace_back(inputs[row][column],select->valuesRows[row][column].get());
                    }
                    const auto domains = arrayDomainInputs(modifierInputs);
                    const auto common = selectCommonType(domains ? domains->baseTypes : types, "VALUES");
                    const bool builtinWalPosition = common == "pg_lsn" &&
                        std::any_of(modifierInputs.begin(), modifierInputs.end(), [&](const auto& input) {
                            return expressionTypeOid(input.second) == pg_lsn::oid;
                        });
                    const bool builtinText = common == "text";
                    const std::string declaration = builtinWalPosition ? "pg_catalog.pg_lsn" :
                        builtinText ? "pg_catalog.text" : common;
                    auto descriptor = metadata.declaredType ? metadata.declaredType(declaration)
                                                           : QueryOutputColumn{"",common};
                    descriptor.name="column"+std::to_string(column+1);
                    descriptor.typeMod=commonModifier(modifierInputs,common);
                    if (ExprEvaluator::isCollatableType(common)) {
                        CollationDerivation rule;
                        for (auto& row : select->valuesRows)
                            rule = CollationDerivation::merge(std::move(rule), resultCollation(row[column].get()));
                        setResultCollation(descriptor, rule.asInput());
                    }
                    if (domains && domains->commonDomain) {
                        descriptor.typeOid = domains->commonDomain->actualOid;
                        descriptor.typeMetadata = domains->commonDomain;
                    } else {
                        const auto declaredEnum = !common.empty() && common.front() == '"' && metadata.enumType
                            ? metadata.enumType(declaration, descriptor.typeOid) : std::nullopt;
                        for (size_t row=0; row<inputs.size(); ++row) {
                            auto& field = select->valuesRows[row][column];
                            const auto& input = inputs[row][column];
                            if (builtinText && descriptor.typeOid == 25 && bindTextLiteral(field, input)) continue;
                            if (declaredEnum && input == "unknown") validateEnumLiteral(field.get(), *declaredEnum);
                            const auto& target = (builtinWalPosition && common_type_detail::canonical(input) == "unknown") ||
                                (builtinText && input != common) ? declaration : common;
                            coerceCaseInput(field, input, target, {}, domains && domains->isDomain[row]);
                        }
                    }
                    columns.push_back(std::move(descriptor));
                }
            }
            const auto expressionKey = [&](const Expr* value) {
                if(metadata.outputExpressionIdentity)return metadata.outputExpressionIdentity(value,result,select);
                return ExprHelper::preparedSortExpressionIdentity(value,result,[](const ColumnRefExpr& column) {
                    if(!column.binding)throw DbError("XX000","output equality lost its source binding");
                    const auto& binding=*column.binding;
                    return std::to_string(binding.scopeDepth)+":"+std::to_string(binding.sourceOrdinal)+":"+
                        std::to_string(binding.columnOrdinal)+":"+binding.declaredType;
                },"",nullptr,false,select);
            };
            const auto identity=[&](size_t ordinal) {
                const auto& projection=projected.at(ordinal);
                ColumnRefExpr source;
                source.binding=projection.column;
                const Expr* value=projection.column?static_cast<const Expr*>(&source):projection.expression;
                return expressionKey(value);
            };
            // SQL92 GROUP BY resolves a bare name against this query's inputs first,
            // then its output list. Reuse the ordinal path for a resolved output.
            const auto groupAlias = [&](ExprPtr& key) {
                const auto* name = dynamic_cast<const ColumnRefExpr*>(key.get());
                if (!name || !name->schema.empty() || !name->table.empty() || name->isWildcard) return;
                for (const auto& range : scopes.front()) {
                    if (!range.hiddenUnqualified.count(name->column) &&
                        std::any_of(range.columns.begin(), range.columns.end(),
                            [&](const auto& field) { return field.name == name->column; })) return;
                }
                const auto match = std::find_if(columns.begin(), columns.end(),
                    [&](const auto& field) { return field.name == name->column; });
                if (match == columns.end()) return;
                const auto first = static_cast<size_t>(match - columns.begin());
                std::optional<std::string> firstIdentity;
                for (size_t i = first + 1; i < columns.size(); ++i) {
                    if (columns[i].name != name->column) continue;
                    if (!firstIdentity) firstIdentity = identity(first);
                    if (identity(i) != *firstIdentity)
                        throw DbError("42702", "GROUP BY \""+name->column+"\" is ambiguous");
                }
                auto ordinal = std::make_unique<LiteralExpr>();
                ordinal->value = std::to_string(first + 1);
                ordinal->sourceBegin = key->sourceBegin;
                ordinal->sourceEnd = key->sourceEnd;
                key = std::move(ordinal);
            };
            for (auto& key : select->groupBy) groupAlias(key);
            for (auto& group : select->groupByElems)
                for (auto& key : group.exprs) groupAlias(key);
            validateWindowPlacements(*select,scopes);
            const auto condition = [&] {
                const auto* previous = windowWhereOwner;
                windowWhereOwner = select;
                struct RestoreWhereOwner {
                    const Stmt*& slot; const Stmt* previous;
                    ~RestoreWhereOwner() { slot = previous; }
                } restore{windowWhereOwner,previous};
                return expression(select->whereClause, scopes);
            }();
            if (select->whereClause) {
                const auto type = common_type_detail::canonical(condition);
                if (type != "unknown" && type != "boolean")
                    throw DbError("42804","argument of WHERE must be type boolean");
                // Preserve the source's actual expression and static type.
                // Unknown input acquires boolean context during analysis;
                // row execution must not rediscover this from datum bytes or
                // fall back merely because 'true' was still unknown/TEXT.
                coerceCaseInput(select->whereClause,condition,"boolean");
            }
            const auto projectionOrdinal = [&](const Expr* value, const char* clause) -> std::optional<size_t> {
                const auto* literal = dynamic_cast<const LiteralExpr*>(value);
                bool negative = false;
                if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(value); unary && unary->op == "-") {
                    literal = dynamic_cast<const LiteralExpr*>(unary->operand.get());
                    negative = true;
                }
                if (!literal || literal->preparedSubquery || literal->parenthesizedQuery() ||
                    !literal->typeName.empty()) return {};
                if (!decimalIntegerConstant(literal->value)) {
                    if (negative && (literal->value.empty() || literal->value.front() < '0' ||
                        literal->value.front() > '9')) return {};
                    throw DbError("42601", std::string("non-integer constant in ") + clause);
                }
                int64_t number = 0;
                auto field = std::string_view(literal->value);
                if (field.front() == '+') return {};
                const auto parsed = std::from_chars(field.data(), field.data() + field.size(), number);
                if (parsed.ec != std::errc{} || number < INT32_MIN ||
                    number > INT32_MAX)
                    throw DbError("42601", std::string("non-integer constant in ") + clause);
                if (negative || number <= 0 || static_cast<size_t>(number) > columns.size())
                    throw DbError("42P10", std::string(clause) + " position is not in select list");
                return static_cast<size_t>(number - 1);
            };
            std::vector<std::string> distinctProjectionIds;
            if (!select->distinctOn.empty()) {
                if (!select->locking.empty())
                    throw DbError("0A000", "FOR " + select->locking.front().strength +
                        " is not allowed with DISTINCT clause");
                for (size_t i = 0; i < columns.size(); ++i) distinctProjectionIds.push_back(identity(i));
            }
            const auto compoundSortIdentity = [&](const Expr* value, std::optional<size_t>& output) {
                if (!output) {
                    const auto exprId = expressionKey(value);
                    const auto found = std::find(distinctProjectionIds.begin(), distinctProjectionIds.end(), exprId);
                    if (found == distinctProjectionIds.end()) return "expression:" + exprId;
                    output = static_cast<size_t>(found - distinctProjectionIds.begin());
                }
                return "projection:" + std::to_string(*output);
            };
            std::vector<std::pair<std::string, PreparedQuery::DistinctOnKey>> distinctKeys;
            std::set<std::string> remainingDistinct;
            for (auto& value : select->distinctOn) {
                auto output = projectionOrdinal(value.get(), "DISTINCT ON");
                if (const auto* ref = dynamic_cast<const ColumnRefExpr*>(value.get());
                    ref && ref->schema.empty() && ref->table.empty() && !ref->isWildcard) {
                    for (size_t i = 0; i < columns.size(); ++i) {
                        if (columns[i].name != ref->column) continue;
                        if (output && distinctProjectionIds[*output] != distinctProjectionIds[i])
                            throw DbError("42702", "DISTINCT ON name is ambiguous");
                        if (!output) output = i;
                    }
                }
                std::string type;
                uint32_t oid = 0;
                if (!output) {
                    type = expression(value, scopes);
                    oid = expressionTypeOid(value.get());
                }
                auto key = compoundSortIdentity(value.get(), output);
                if (output) {
                    type = columns[*output].type;
                    oid = columns[*output].typeOid;
                }
                if (remainingDistinct.insert(key).second)
                    distinctKeys.emplace_back(std::move(key), PreparedQuery::DistinctOnKey{
                        value.get(), output, enumSortComparison(type, oid)});
            }
            for (auto& value : select->groupBy) expression(value, scopes);
            for (auto& group : select->groupByElems) for (auto& value : group.exprs) expression(value, scopes);
            const auto havingType = expression(select->having, scopes);
            if (select->having) bindBooleanOperand(select->having, havingType, "HAVING");
            std::set<std::string> windowNames;
            for (auto& value : select->windowDefs) {
                if(!windowNames.insert(identifier(value.name)).second)
                    throw DbError("42P20","window \""+identifier(value.name)+"\" is already defined");
                window(value, scopes);
            }
            // VALUES inputs were analyzed without this range. Its genuine
            // common output is visible only to this query's ORDER namespace,
            // including correctly correlated children of ORDER expressions.
            auto orderScopes=scopes;
            const bool setBody=select->setOp!=SetOp::None;
            const bool valuesOrder=!setBody && select->command==SqlCommand::Values && !select->orderBy.empty();
            const bool valuesCounts=!setBody && select->command==SqlCommand::Values && (select->limitExpr || select->offsetExpr);
            if(valuesOrder || valuesCounts) {
                Range outputRange;outputRange.columns=columns;
                orderScopes.front().push_back(registerSource(std::move(outputRange)));
            }
            bool skippedDistinctOrder = false;
            size_t distinctPrefix = 0;
            std::set<std::string> seenDistinctOrder;
            std::vector<std::optional<size_t>> distinctOrderOutputs;
            if(!setBody)for (auto& order : select->orderBy) {
                const auto* ref = dynamic_cast<ColumnRefExpr*>(order.expr.get());
                const bool outputAlias = !valuesOrder && ref && ref->table.empty() && ref->schema.empty() &&
                    std::any_of(columns.begin(), columns.end(), [&](const auto& col) { return col.name == ref->column; });
                std::string orderType;
                uint32_t orderOid=0;
                const QueryOutputColumn* orderOutput = nullptr;
                // Even on a single implicit row the sort ordinal must be a
                // valid int4 output position before any target is evaluated.
                const bool resolveOrdinal = !distinctKeys.empty() ||
                    (!select->fromClause && select->command == SqlCommand::Select);
                const auto sortOutput = resolveOrdinal
                    ? projectionOrdinal(order.expr.get(), "ORDER BY") : std::nullopt;
                if(outputAlias) {
                    const auto output=std::find_if(columns.begin(),columns.end(),[&](const auto& col){return col.name==ref->column;});
                    const size_t first=static_cast<size_t>(output-columns.begin());
                    std::optional<std::string> firstIdentity;
                    for(size_t i=first+1;i<columns.size();++i)if(columns[i].name==ref->column) {
                        if(!firstIdentity)firstIdentity=identity(first);
                        if(identity(i)!=*firstIdentity)
                            throw DbError("42702","ORDER BY \""+ref->column+"\" is ambiguous");
                        auto& owners=result.sortOutputOwners[select];
                        if(owners.empty())for(size_t j=0;j<columns.size();++j)owners.push_back(j);
                        owners[i]=first;
                    }
                    orderType=output->type;orderOid=output->typeOid;
                    orderOutput = &*output;
                } else if (sortOutput) {
                    orderOutput = &columns[*sortOutput];
                    orderType = orderOutput->type;
                    orderOid = orderOutput->typeOid;
                } else {
                    const auto* unary = dynamic_cast<const UnaryOpExpr*>(order.expr.get());
                    const bool positiveExpression = resolveOrdinal && unary && unary->op == "+";
                    orderType=expression(order.expr,orderScopes);
                    // Binding can absorb a unary sign into an integer literal.
                    // Keep +n an expression so execution cannot mistake it for
                    // the nth output column, including inside parentheses.
                    if (positiveExpression && dynamic_cast<LiteralExpr*>(order.expr.get())) {
                        auto positive = std::make_unique<UnaryOpExpr>();
                        positive->op = "+";
                        positive->sourceBegin = order.expr->sourceBegin;
                        positive->sourceEnd = order.expr->sourceEnd;
                        positive->operand = std::move(order.expr);
                        order.expr = std::move(positive);
                    }
                    orderOid=expressionTypeOid(order.expr.get());
                    const auto* literal=dynamic_cast<const LiteralExpr*>(order.expr.get());
                    if(literal && !literal->value.empty() && std::all_of(literal->value.begin(),literal->value.end(),
                        [](unsigned char c){return c>='0' && c<='9';})) {
                        size_t ordinal=0;
                        for(char c:literal->value){if(ordinal>columns.size())break;ordinal=ordinal*10+size_t(c-'0');}
                        if((valuesOrder || !order.usingOp.empty()) && (!ordinal || ordinal>columns.size()))
                            throw DbError("42P10","ORDER BY position is not in select list");
                        if(ordinal && ordinal<=columns.size()) {
                            orderType=columns[ordinal-1].type;orderOid=columns[ordinal-1].typeOid;
                            orderOutput = &columns[ordinal-1];
                        }
                    } else if((valuesOrder || !order.usingOp.empty()) && literal && literal->typeName.empty() && !literal->preparedSubquery) {
                        if(decimalIntegerConstant(literal->value))throw DbError("42P10","ORDER BY position is not in select list");
                        throw DbError("42601","non-integer constant in ORDER BY");
                    }
                }
                if (!order.usingOp.empty()) {
                    const auto* sign = dynamic_cast<const UnaryOpExpr*>(order.expr.get());
                    const auto* magnitude = sign && sign->op == "-" ? dynamic_cast<const LiteralExpr*>(sign->operand.get()) : nullptr;
                    if (magnitude && magnitude->typeName.empty() && decimalIntegerConstant(magnitude->value))
                        throw DbError("42P10", "ORDER BY position is not in select list");
                }
                if (ExprEvaluator::isCollatableType(orderType)) {
                    const auto rule = orderOutput
                        ? (orderOutput->collation ? *orderOutput->collation : CollationDerivation{})
                        : resultCollation(order.expr.get());
                    if (rule.strength == CollationDerivation::Strength::Conflict)
                        throw DbError("42P22", "could not determine which collation to use for string comparison");
                }
                const auto declaration = order.usingOp.empty() ? nullptr :
                    orderOutput ? orderOutput->typeMetadata : datumMetadata(orderType, order.expr.get());
                bindSortOperator(order, orderType, orderOid, declaration);
                if (!distinctKeys.empty()) {
                    std::optional<size_t> output;
                    if (orderOutput) output = static_cast<size_t>(orderOutput - columns.data());
                    const auto key = compoundSortIdentity(order.expr.get(), output);
                    distinctOrderOutputs.push_back(output);
                    if (remainingDistinct.count(key) || seenDistinctOrder.count(key)) {
                        if (remainingDistinct.erase(key)) {
                            if (skippedDistinctOrder)
                                throw DbError("42P10", "SELECT DISTINCT ON expressions must match initial ORDER BY expressions");
                            seenDistinctOrder.insert(key);
                        }
                        if (!skippedDistinctOrder) ++distinctPrefix;
                    } else skippedDistinctOrder = true;
                }
            }
            if (!distinctKeys.empty()) {
                if (skippedDistinctOrder && !remainingDistinct.empty())
                    throw DbError("42P10", "SELECT DISTINCT ON expressions must match initial ORDER BY expressions");
                auto& sorted = result.distinctOnSort[select];
                sorted.prefix = distinctPrefix;
                sorted.outputs = std::move(distinctOrderOutputs);
                for (auto& [key, value] : distinctKeys)
                    if (remainingDistinct.count(key)) sorted.extra.push_back(std::move(value));
            }
            if(!setBody) {
                bindRowCount(select->offsetExpr,"OFFSET",orderScopes,select);
                bindRowCount(select->limitExpr,"LIMIT",orderScopes,select);
            }
            if (select->command == SqlCommand::Values && !select->locking.empty())
                throw DbError("0A000", "FOR " + select->locking.front().strength + " cannot be applied to VALUES");
            if(!setBody && select->fetchFirst && select->withTies && !select->limit && !select->signedFetchCount && !select->limitExpr)
                throw DbError("2201W","row count cannot be null in FETCH FIRST ... WITH TIES clause");
            if(select->command!=SqlCommand::Values)
                for (auto& row : select->valuesRows) for (auto& value : row) expression(value, scopes);
            if (select->setOpRhs)
                return setColumns(*select,std::move(columns),bindSetOperand(*select->setOpRhs,outer,ctes),outer);
            if (const auto found = groupingCalls.find(select); found != groupingCalls.end()) {
                std::set<std::string> keys;
                const auto addKey = [&](const Expr* value) {
                    const auto* ordinal = dynamic_cast<const LiteralExpr*>(value);
                    if (ordinal && ordinal->typeName.empty() && decimalIntegerConstant(ordinal->value)) {
                        size_t number = 0;
                        const auto& text = ordinal->value;
                        if (std::from_chars(text.data(), text.data()+text.size(), number).ec == std::errc{} &&
                            number && number <= projected.size()) {
                            keys.insert(identity(number - 1));
                            return;
                        }
                    }
                    keys.insert(expressionKey(value));
                };
                for (const auto& key : select->groupBy) addKey(key.get());
                for (const auto& set : select->groupByElems) for (const auto& key : set.exprs) addKey(key.get());
                for (const auto* call : found->second) for (const auto& arg : call->args)
                    if (!keys.count(expressionKey(arg.get())))
                        throw DbError("42803", "arguments to GROUPING must be grouping expressions of the associated query level");
                groupingCalls.erase(found);
            }
            if (implicitTransitionLocks.erase(select)) select->locking.clear();
            return columns;
        }
        if (auto* insert = dynamic_cast<InsertStmt*>(&node)) {
            auto target = registerSource(relation(insert->tableName, "", {}, true));
            QueryRowDescriptor assignments;
            std::set<std::string> assignedNames;
            if (insert->columns.empty()) assignments = target.columns;
            else for (const auto& spelling : insert->columns) {
                const std::string name = identifier(spelling);
                if (!assignedNames.insert(name).second)
                    throw DbError("42701", "INSERT column specified more than once: " + name);
                const auto found = std::find_if(target.columns.begin(), target.columns.end(),
                    [&](const auto& column) { return column.name == name; });
                if (found == target.columns.end()) throw DbError("42703", "INSERT target column does not exist: " + name);
                assignments.push_back(*found);
            }
            const auto validateWidth = [&](size_t width) {
                if (width > assignments.size() || (!insert->columns.empty() && width != assignments.size()))
                    throw DbError("42601", "INSERT target column count does not match expressions");
            };
            for (auto& row : insert->values) {
                const auto types = bindValuesRow(row, outer, insert, true);
                // Expression transformation (unknown names and typed input
                // literals) precedes target-width validation. Contextual
                // conversion of a bare unknown string follows that check.
                validateWidth(row.size());
                if (row.size() != insert->values.front().size())
                    throw DbError("42601", "VALUES rows have different widths");
                // Bind all siblings before contextual input conversion,
                // then process the next row. A later row cannot supersede
                // this row's malformed constant input or cause side effects.
                for (size_t i = 0; i < row.size(); ++i)
                    if (types[i] != "default") {
                            if (assignments[i].generated || (assignments[i].identity == 'a' && insert->override_.empty()))
                                throw DbError("428C9", "cannot insert a non-DEFAULT value into column " + assignments[i].name);
                            if (metadata.assignmentInput) metadata.assignmentInput(assignments[i],row[i].get(),types[i]);
                            if (!bindNamedRecordAssignment(row[i], assignments[i].typeMetadata, types[i], outer))
                                coerceTypedAssignment(row[i],types[i],assignments[i].type);
                    }
            }
            if (insert->selectSource) {
                const auto inputs = statement(*insert->selectSource, outer, ctes);
                validateWidth(inputs.size());
                const auto* direct = dynamic_cast<const SelectStmt*>(insert->selectSource.get());
                const auto leaves = projectionLeaves.find(direct);
                const bool directValues = direct && direct->setOp == SetOp::None && !direct->setOpLhs &&
                    leaves != projectionLeaves.end() && leaves->second.size() == inputs.size();
                for (size_t i = 0; i < inputs.size(); ++i)
                    if (assignments[i].generated || (assignments[i].identity == 'a' && insert->override_.empty()))
                        throw DbError("428C9", "cannot insert a non-DEFAULT value into column " + assignments[i].name);
                if (metadata.assignmentInput)
                    for (size_t i = 0; i < inputs.size(); ++i) {
                        const Expr* leaf = directValues ? leaves->second[i] : nullptr;
                        metadata.assignmentInput(assignments[i],leaf,inputs[i].type);
                    }
                // The source cursor needs an actual declared output type.
                // Only direct UNKNOWN projection roots receive the INSERT
                // target context: typed TEXT from a source/CTE must retain its
                // real type, and NULL must not be rediscovered from its bytes.
                // Complete the existing pure assignment preflight first, then
                // replace the roots and their projection provenance together.
                if (directValues)
                    for (size_t i = 0; i < inputs.size(); ++i)
                        if (inputs[i].type == "unknown")
                            coerceSetUnknown(insert->selectSource.get(), i, assignments[i].type,
                                             assignments[i].typeMod);
                        else if (assignments[i].type != "oid" && needsTypedAssignmentCast(inputs[i].type,assignments[i].type))
                            coerceSetInput(insert->selectSource.get(),i,inputs[i].type,
                                           assignments[i].type,assignments[i].typeMod);
            }
            auto scopes = outer; scopes.insert(scopes.begin(), {target});
            if (insert->conflictTargetPredicate) {
                const std::vector<Namespace> targetScope{{target}};
                expression(insert->conflictTargetPredicate, targetScope);
            }
            auto conflictScopes = scopes;
            if (SQLParser::toLower(insert->conflictAction) == "do update") {
                // EXCLUDED is a logical transition row with the complete
                // target descriptor, not another physical table. Its columns
                // participate in value namespaces (including unqualified
                // ambiguity), but the row is not visible in RETURNING.
                conflictScopes.front().push_back(registerSource({"","excluded",target.columns}));
            }
            std::vector<std::string> explicitConflictIdentityAssignments;
            std::set<std::string> conflictAssignments;
            for (auto& value : insert->conflictUpdateSet) {
                const auto name=identifier(value.first);
                const auto column=std::find_if(target.columns.begin(),target.columns.end(),
                    [&](const auto& candidate){return candidate.name==name;});
                if(column==target.columns.end())
                    throw DbError("42703","ON CONFLICT target column does not exist: "+name);
                if(!conflictAssignments.insert(name).second)
                    throw DbError("42601","multiple assignments to column "+name);
                const auto* literal=dynamic_cast<const LiteralExpr*>(value.second.get());
                const bool isDefault=literal && !literal->preparedSubquery && literal->typeName.empty() &&
                    SQLParser::toLower(literal->value)=="default";
                if(column->identity=='a' && !isDefault)
                    explicitConflictIdentityAssignments.push_back(name);
                if(isDefault) {
                    value.second=targetDefault(target,*column);
                    if(!value.second) {
                        auto null=std::make_unique<LiteralExpr>();null->value="NULL";
                        value.second=std::move(null);
                        coerceCaseInput(value.second,"unknown",ExprHelper::canonicalResultTypeName(column->type));
                    }
                    continue;
                }
                const auto source=expression(value.second,conflictScopes);
                const auto targetType=common_type_detail::canonical(column->type);
                if ((targetType=="inet" || targetType=="cidr" || targetType=="oid" ||
                     targetType=="pg_lsn") && metadata.assignmentInput)
                    metadata.assignmentInput(*column,value.second.get(),source);
                coerceTypedAssignment(value.second,source,column->type);
            }
            const auto conflictCondition = expression(insert->conflictWhere, conflictScopes);
            if (insert->conflictWhere) {
                const auto base = metadata.baseType
                    ? metadata.baseType(conflictCondition, expressionTypeOid(insert->conflictWhere.get()))
                    : conflictCondition;
                const auto type = common_type_detail::canonical(base);
                if (type != "unknown" && type != "boolean")
                    throw DbError("42804", "argument of WHERE must be type boolean");
                coerceCaseInput(insert->conflictWhere, conflictCondition, "boolean");
            }
            auto output=returning(insert->returning,insert->returningOptions,target,std::move(scopes));
            if(!explicitConflictIdentityAssignments.empty())
                throw DbError("428C9","column can only be updated to DEFAULT: "+explicitConflictIdentityAssignments.front());
            // Analysis of every explicit input and RETURNING site precedes
            // stored-default planning. Retain only actually omitted/DEFAULT
            // physical columns; a fully supplied bad default is not reached.
            insert->preparedDefaults.clear();
            std::vector<bool> needsDefault(target.columns.size(),insert->defaultValues);
            const auto inputOrdinal=[&](size_t physical)->std::optional<size_t> {
                for(size_t i=0;i<assignments.size();++i)
                    if(assignments[i].name==target.columns[physical].name)return i;
                return std::nullopt;
            };
            for(size_t physical=0;physical<target.columns.size();++physical) {
                const auto input=inputOrdinal(physical);
                if(!input)needsDefault[physical]=true;
                else {
                    for(const auto& row:insert->values) {
                        if(*input>=row.size()){needsDefault[physical]=true;continue;}
                        const auto* literal=dynamic_cast<const LiteralExpr*>(row[*input].get());
                        if(literal && !literal->preparedSubquery && literal->typeName.empty() &&
                            SQLParser::toLower(literal->value)=="default")needsDefault[physical]=true;
                    }
                    if(insert->selectSource && *input>=result.statementOutputs.at(insert->selectSource.get()).size())
                        needsDefault[physical]=true;
                }
                const auto& column=target.columns[physical];
                // Sequences owned by IDENTITY and stored/generated values
                // retain their existing storage demand/override contract.
                if(needsDefault[physical] && !column.generated && !column.identity) {
                    auto value=targetDefault(target,column);
                    if(value)insert->preparedDefaults.emplace_back(physical,std::move(value));
                }
            }
            return output;
        }
        if (auto* update = dynamic_cast<UpdateStmt*>(&node)) {
            auto ranges = from(update->fromClause.get(), outer, ctes);
            const auto target = registerSource(relation(update->tableName, update->alias, {}, true));
            checkRangeConflicts({target}, ranges);
            ranges.insert(ranges.begin(), target);
            auto scopes = outer; scopes.insert(scopes.begin(), std::move(ranges));
            std::vector<std::string> assignmentTypes;
            std::vector<std::string> explicitIdentityAssignments;
            std::map<size_t, std::vector<size_t>> fieldPaths;
            std::map<std::string, size_t> columnsByName;
            bool arrayWrites = false;
            for (auto& value : update->setClauses) {
                const auto names = update_target_detail::path(value.first);
                const auto name = identifier(names.empty() ? value.first : names.front());
                const auto assignmentColumn = std::find_if(target.columns.begin(),target.columns.end(),
                    [&](const auto& item){return item.name==name;});
                if (assignmentColumn == target.columns.end())
                    throw DbError("42703", "UPDATE target column does not exist: " + name);
                if (auto* write = dynamic_cast<ArrayUpdate*>(value.second.get())) {
                    if (!names.empty() || target.viewQuery || target.cteStatement || target.relationName.empty() ||
                        !update->whereCurrentOf.empty() || assignmentColumn->generated)
                        throw DbError("0A000", "array assignment requires a stored array column");
                    bindArrayWrite(*write, *assignmentColumn, scopes);
                    columnsByName.emplace(name, static_cast<size_t>(assignmentColumn - target.columns.begin()));
                    assignmentTypes.push_back(assignmentColumn->type);
                    arrayWrites = true;
                    continue;
                }
                const auto* literal=dynamic_cast<const LiteralExpr*>(value.second.get());
                const bool isDefault = literal && !literal->preparedSubquery &&
                    literal->typeName.empty() && SQLParser::toLower(literal->value)=="default";
                if (!names.empty()) {
                    if (isDefault) throw DbError("0A000", "cannot set a subfield to DEFAULT");
                    if (target.viewQuery || target.cteStatement || target.relationName.empty() ||
                        update->fromClause || !update->whereCurrentOf.empty() || assignmentColumn->generated)
                        throw DbError("0A000", "field assignment requires an ordinary stored composite column");
                    const auto index = assignmentTypes.size();
                    columnsByName.emplace(name, static_cast<size_t>(assignmentColumn - target.columns.begin()));
                    fieldPaths.emplace(index, bindRecordWritePath(*assignmentColumn, names));
                }
                if (assignmentColumn->identity == 'a' && !isDefault)
                    explicitIdentityAssignments.push_back(name);
                if ((metadata.updateDefault || metadata.identityDefault) && isDefault) {
                    const auto& range=scopes.front().front();
                    const auto targetType=ExprHelper::canonicalResultTypeName(assignmentColumn->type);
                    value.second=targetDefault(range,*assignmentColumn);
                    if(!value.second) {
                        auto null=std::make_unique<LiteralExpr>();null->value="NULL";
                        value.second=std::move(null);
                        coerceCaseInput(value.second,"unknown",targetType);
                    }
                    assignmentTypes.push_back(targetType);
                    continue;
                }
                assignmentTypes.push_back(expression(value.second, scopes));
            }
            const auto condition = expression(update->whereClause, scopes);
            if (update->whereClause) {
                const auto type = common_type_detail::canonical(condition);
                if (type != "unknown" && type != "boolean")
                    throw DbError("42804","argument of WHERE must be type boolean");
                // WHERE transformation precedes RETURNING and contextual SET
                // assignment coercion. This creates a genuine boolean AST
                // cast and uses the existing pure unknown-input hook.
                coerceCaseInput(update->whereClause,condition,"boolean");
            }
            auto output = returning(update->returning,update->returningOptions,scopes.front().front(),scopes);
            for (size_t i=0;i<update->setClauses.size();++i) {
                    if (dynamic_cast<ArrayUpdate*>(update->setClauses[i].second.get())) continue;
                    if (const auto write = fieldPaths.find(i); write != fieldPaths.end()) {
                        const auto names = update_target_detail::path(update->setClauses[i].first);
                        const auto& column = target.columns[columnsByName.at(identifier(names.front()))];
                        const auto* field = column.typeMetadata.get();
                        for (size_t index : write->second) field = &field->recordFields.at(index);
                        coerceRecordWrite(update->setClauses[i].second,assignmentTypes[i],
                            DatumTypePtr(column.typeMetadata,field),scopes);
                        continue;
                    }
                    const auto name = identifier(update->setClauses[i].first);
                    const auto column = std::find_if(target.columns.begin(),target.columns.end(),
                        [&](const auto& candidate) { return candidate.name == name; });
                    if (metadata.assignmentInput)
                        metadata.assignmentInput(*column,update->setClauses[i].second.get(),assignmentTypes[i]);
                    if (!bindNamedRecordAssignment(update->setClauses[i].second, column->typeMetadata, assignmentTypes[i], scopes))
                        coerceTypedAssignment(update->setClauses[i].second,assignmentTypes[i],column->type);
                }
            if (arrayWrites || !fieldPaths.empty()) {
                std::vector<std::pair<std::string, ExprPtr>> assignments;
                std::map<std::string, RecordFieldUpdate*> records;
                std::map<std::string, ArrayUpdate*> arrays;
                std::set<std::string> whole;
                for (size_t i = 0; i < update->setClauses.size(); ++i) {
                    auto& assignment = update->setClauses[i];
                    const auto path = fieldPaths.find(i);
                    if (path == fieldPaths.end()) {
                        const auto name = identifier(assignment.first);
                        if (auto* write = dynamic_cast<ArrayUpdate*>(assignment.second.get())) {
                            if (whole.count(name) || records.count(name))
                                throw DbError("42601", "multiple assignments to column " + name);
                            auto& combined = arrays[name];
                            if (!combined) {
                                const auto ordinal = columnsByName.at(name);
                                const auto& column = target.columns[ordinal];
                                auto base = std::make_unique<ColumnRefExpr>();
                                base->column = name;
                                base->binding = QueryColumnBinding{0, target.occurrence, ordinal, column.type,
                                    false, column.typeOid, column.typeMetadata};
                                write->elements.insert(write->elements.begin(), std::move(base));
                                combined = write;
                                assignments.push_back(std::move(assignment));
                            } else {
                                combined->writes.push_back(std::move(write->writes.front()));
                                for (auto& child : write->elements)
                                    combined->elements.push_back(std::move(child));
                            }
                            continue;
                        }
                        if (arrays.count(name) || records.count(name)) throw DbError("42601", "multiple assignments to column " + name);
                        whole.insert(name);
                        assignments.push_back(std::move(assignment));
                        continue;
                    }
                    const auto names = update_target_detail::path(assignment.first);
                    const auto name = identifier(names.front());
                    if (whole.count(name) || arrays.count(name)) throw DbError("42601", "multiple assignments to column " + name);
                    auto& record = records[name];
                    if (!record) {
                        auto expressionTree = std::make_unique<RecordFieldUpdate>();
                        const auto ordinal = columnsByName.at(name);
                        const auto& column = target.columns[ordinal];
                        auto base = std::make_unique<ColumnRefExpr>();
                        base->column = name;
                        base->binding = QueryColumnBinding{0, target.occurrence, ordinal, column.type,
                            false, column.typeOid, column.typeMetadata};
                        expressionTree->elements.emplace_back(std::move(base));
                        expressionTree->typeMetadata = column.typeMetadata;
                        auto retainedType = std::make_shared<CompoundDatum>();
                        retainedType->type = column.typeMetadata;
                        expressionTree->resultMetadata = std::move(retainedType);
                        record = expressionTree.get();
                        assignments.emplace_back(names.front(), std::move(expressionTree));
                    }
                    record->paths.push_back(path->second);
                    record->elements.push_back(std::move(assignment.second));
                }
                update->setClauses = std::move(assignments);
            }
            if (!explicitIdentityAssignments.empty())
                throw DbError("428C9", "column can only be updated to DEFAULT: " + explicitIdentityAssignments.front());
            return output;
        }
        if (auto* remove = dynamic_cast<DeleteStmt*>(&node)) {
            auto ranges = from(remove->usingClause.get(), outer, ctes);
            const auto target = registerSource(relation(remove->tableName, remove->alias, {}, true));
            checkRangeConflicts({target}, ranges);
            ranges.insert(ranges.begin(), target);
            auto scopes = outer; scopes.insert(scopes.begin(), std::move(ranges));
            const auto condition=expression(remove->whereClause,scopes);
            if(remove->whereClause) {
                const auto type=common_type_detail::canonical(condition);
                if(type!="unknown" && type!="boolean")
                    throw DbError("42804","argument of WHERE must be type boolean");
                // DELETE has the same analysis-time predicate context as
                // SELECT/UPDATE, before RETURNING names or target execution.
                coerceCaseInput(remove->whereClause,condition,"boolean");
            }
            return returning(remove->returning,remove->returningOptions,scopes.front().front(),scopes);
        }
        if (auto* merge = dynamic_cast<MergeStmt*>(&node)) {
            auto source = from(merge->source.get(), outer, ctes);
            const auto target = registerSource(relation(merge->targetTable, merge->targetAlias, {}, true));
            checkRangeConflicts({target}, source);
            auto joined = source;
            joined.push_back(target);
            auto scopes = outer;
            scopes.insert(scopes.begin(), joined);
            const auto predicate = [&](ExprPtr& value, const char* clause) {
                if (!value) return;
                const auto type = expression(value, scopes);
                const auto base = metadata.baseType ? metadata.baseType(type, expressionTypeOid(value.get())) : type;
                const auto canonical = common_type_detail::canonical(base);
                if (canonical != "unknown" && canonical != "boolean")
                    throw DbError("42804", std::string("argument of ") + clause + " must be type boolean");
                coerceCaseInput(value, type, "boolean");
            };
            const auto bindAssignment = [&](ExprPtr& value) {
                const auto* literal = dynamic_cast<const LiteralExpr*>(value.get());
                if (literal && literal->typeName.empty() && SQLParser::toLower(literal->value) == "default") return;
                expression(value, scopes);
            };
            predicate(merge->joinCondition, "MERGE/ON");
            for (auto& clause : merge->whenClauses) {
                // For an unmatched row only the relation supplying that row
                // is visible. Assignment column names always name the target.
                scopes.front() = clause.matched ? joined
                    : clause.bySource == "source" ? Namespace{target} : source;
                predicate(clause.condition, "MERGE/WHEN");
                std::set<std::string> assigned;
                const auto targetColumn = [&](const std::string& spelling, const char* duplicateState)
                        -> const QueryOutputColumn& {
                    const auto name = identifier(spelling);
                    if (!assigned.insert(name).second)
                        throw DbError(duplicateState, "multiple assignments to column " + name);
                    const auto found = std::find_if(target.columns.begin(),target.columns.end(),[&](const auto& item) {
                            return item.name == name;
                        });
                    if (found == target.columns.end()) throw DbError("42703", "MERGE target column does not exist: " + name);
                    return *found;
                };
                for (auto& assignment : clause.updateSet) {
                    targetColumn(assignment.first,"42601");
                    bindAssignment(assignment.second);
                }
                for (auto& group : clause.updateSubqueries) {
                    auto* select = dynamic_cast<SelectStmt*>(group.query.get());
                    if (!select) throw DbError("42601", "assignment subquery requires SELECT or VALUES");
                    QueryRowDescriptor targets;
                    for (const auto& column : group.columns) targets.push_back(targetColumn(column,"42601"));
                    std::vector<size_t> references;
                    columnReferences.push_back(&references);
                    struct ReferencesScope {
                        std::vector<std::vector<size_t>*>& stack;
                        ~ReferencesScope() { stack.pop_back(); }
                    } referencesScope{columnReferences};
                    const auto firstSource = result.sourceRanges.size();
                    bindAssignmentOutput(*select, scopes, ctes, targets);
                    group.readsOuterCte = std::any_of(result.sourceRanges.begin() + firstSource,
                        result.sourceRanges.end(), [&](const auto& range) {
                            return range.cteStatement && std::any_of(ctes.begin(), ctes.end(), [&](const auto& entry) {
                                return entry.second.statement == range.cteStatement;
                            });
                        });
                    for (const auto& range : scopes.front())
                        if (std::find(references.begin(),references.end(),range.occurrence) != references.end())
                            group.outerSources.push_back(range.occurrence);
                }
                for (const auto& column : clause.insertColumns) targetColumn(column,"42701");
                for (auto& value : clause.insertValues) bindAssignment(value);
            }
            scopes.front() = std::move(joined);
            return returning(merge->returning, merge->returningOptions, target, std::move(scopes));
        }
        if (auto* explain = dynamic_cast<ExplainStmt*>(&node)) {
            if (!explain->query) throw DbError("42601", "EXPLAIN query is missing");
            statement(*explain->query, outer, ctes);
            return {{"QUERY PLAN",explain->json?"json":explain->xml?"xml":"text",
                false,0,explain->json?114u:explain->xml?142u:25u}};
        }
        if (auto* create = dynamic_cast<CreateTableStmt*>(&node)) {
            if (create->preparedAsQuery) return statement(*create->preparedAsQuery, outer, ctes);
            for (auto& column : create->columns) expression(column.defaultValue, outer);
            return {};
        }
        throw DbError("0A000", "statement requires structured query preparation");
    }
    QueryRowDescriptor bindAssignmentOutput(SelectStmt& select, const std::vector<Namespace>& outer,
                                            const Ctes& ctes, const QueryRowDescriptor& targets) {
        struct Restore {
            bool& active;
            bool previous;
            ~Restore() { active = previous; }
        } restore{bindingAssignmentQuery, bindingAssignmentQuery};
        bindingAssignmentQuery = true;
        const auto output = statement(select, outer, ctes);
        if (output.size() != targets.size())
            throw DbError("42601", "number of columns does not match number of values");

        for (size_t i = 0; i < output.size(); ++i)
            if (output[i].type == "unknown") coerceSetUnknown(&select, i, "text");

        const auto assignmentType = [&](const QueryOutputColumn& column) {
            return common_type_detail::canonical(metadata.baseType
                ? metadata.baseType(column.type, column.typeOid) : column.type);
        };
        const auto canAssign = [&](const auto& self, const std::string& source, const std::string& target) -> bool {
            using namespace common_type_detail;
            if (implicit(source, target) || (numericRank(source) && numericRank(target)))
                return true;
            if (array(source) && array(target))
                return self(self, source.substr(0, source.size() - 2), target.substr(0, target.size() - 2));
            return target == "text" || target == "varchar" || target == "bpchar" ||
                (source == "inet" && target == "cidr") ||
                ((source == "timestamp" || source == "timestamptz") && (target == "date" || target == "time")) ||
                (source == "timestamptz" && (target == "timestamp" || target == "timetz")) ||
                (source == "timetz" && target == "time") ||
                (source == "json" && target == "jsonb") || (source == "jsonb" && target == "json");
        };
        const auto leaves = projectionLeaves.find(&select);
        const auto& bound = result.statementOutputs.at(&select);
        for (size_t i = 0; i < targets.size(); ++i) {
            const auto& target = targets[i];
            const auto* leaf = leaves != projectionLeaves.end() && leaves->second.size() == output.size()
                ? leaves->second[i] : nullptr;
            if (!canAssign(canAssign, assignmentType(bound[i]), assignmentType(target)))
                throw DbError("42804", "column \"" + target.name + "\" is of type " +
                              target.type + " but expression is of type " + bound[i].type);
            if (metadata.assignmentInput)
                metadata.assignmentInput(target, leaf, bound[i].type);
        }
        return bound;
    }

    static void applyNames(QueryRowDescriptor& columns, const std::vector<std::string>& names) {
        if (names.size() > columns.size()) throw DbError("42P10", "query has fewer columns than column names");
        for (size_t i = 0; i < names.size(); ++i) columns[i].name = identifier(names[i]);
    }
    // Visit a separately parsed scalar child before attaching it to its
    // parent's original source coordinates. Used solely for source rebasing.
    static void rebase(Stmt& node, size_t offset);
};
class ReturningDeclarationBinder final : public Binder {
public:
    using Binder::Binder;
    // A declaration-only sibling of the ordinary statement binder. No partial
    // query is executable or published; only copied output/type/source data
    // leaves prepareReturningDeclaration. Existing binding bodies stay intact.
    std::map<const Stmt*,std::vector<PreparedQuery::ProjectionBinding>> declarationBindings;
    std::map<size_t,size_t> declarationTransitions;

    void declarationExpression(const Expr* node,bool conditional=false) const {
        if(!node)return;
        if(node->preparedSubquery || node->type==ExprType::Subquery)
            throw DbError("0A000","RETURNING declaration does not yet support expression query children");
        const auto* literal=dynamic_cast<const LiteralExpr*>(node);
        const auto* binary=dynamic_cast<const BinaryOpExpr*>(node);
        if(conditional && (dynamic_cast<const CastExpr*>(node) ||
                (binary && binary->op=="::") || (literal && !literal->typeName.empty())))
            throw DbError("0A000","conditional explicit input keeps its original analysis owner");
        if(literal) {
            // The ordinary binder derives an unconditional scalar query's type
            // from its SELECT output using the current outer and CTE scopes.
            if (conditional && literal->parenthesizedQuery())
                throw DbError("0A000","conditional subquery keeps its original analysis owner");
        } else if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(node))
            declarationExpression(unary->operand.get(),conditional);
        else if(const auto* cast=dynamic_cast<const CastExpr*>(node))
            declarationExpression(cast->operand.get(),conditional);
        else if(binary) {
            const auto op=SQLParser::toLower(binary->op);
            const bool branch=conditional || op=="and" || op=="or";
            declarationExpression(binary->left.get(),branch);
            if(op!="::" && op!="collate")declarationExpression(binary->right.get(),branch);
        } else if(const auto* compare=dynamic_cast<const QuantifiedComparisonExpr*>(node)) {
            declarationExpression(compare->left.get(),conditional);
            declarationExpression(compare->right.get(),conditional);
        } else if(const auto* call=dynamic_cast<const FunctionCallExpr*>(node)) {
            if(call->hasOver)
                throw DbError("0A000","RETURNING declaration does not yet lower window output dependencies");
            const auto name=SQLParser::toLower(call->funcName);
            const bool conditionalCall=name=="coalesce" || name=="iif" || name=="if" ||
                name=="ifnull" || name=="nvl" || name=="nullif" || name=="decode";
            for(size_t i=0;i<call->args.size();++i)
                declarationExpression(call->args[i].get(),conditional || (conditionalCall && i>0));
            for(const auto& named:call->namedArgs)declarationExpression(named.value.get(),conditional || conditionalCall);
            for(const auto& order:call->aggregateOrderKeys)declarationExpression(order.expr.get(),conditional);
            declarationExpression(call->filter.get(),true);
        } else if(const auto* value=dynamic_cast<const CaseExpr*>(node)) {
            declarationExpression(value->switchExpr.get(),conditional);
            for(const auto& arm:value->whenClauses) {
                declarationExpression(arm.first.get(),true);
                declarationExpression(arm.second.get(),true);
            }
            declarationExpression(value->elseExpr.get(),true);
        } else if(const auto* array=dynamic_cast<const ArrayExpr*>(node))
            for(const auto& value:array->elements)declarationExpression(value.get(),conditional);
        else if(const auto* row=dynamic_cast<const RowExpr*>(node))
            for(const auto& value:row->elements)declarationExpression(value.get(),conditional);
    }
    void declarationItems(const std::vector<SelectItem>& items) const {
        for(const auto& item:items)declarationExpression(item.expr.get());
    }
    void declarationFinalize(QueryRowDescriptor& columns) {
        for(auto& column:columns)if(column.type=="unknown") {
            const auto name=column.name;
            column=metadata.declaredType?metadata.declaredType("text"):QueryOutputColumn{"","text",false,0,25};
            column.name=name;
            if(metadata.datumType && !column.typeMetadata)column.typeMetadata=metadata.datumType("text",25);
        }
    }
    Range declarationRelation(const std::string& source,const std::string& alias,const Ctes& ctes) {
        CatalogManager::QualifiedName name;
        if(!CatalogManager::parseQualifiedName(source,name,true))throw DbError("42601","invalid relation name");
        if(name.schema.empty())if(const auto found=ctes.find(name.name);found!=ctes.end()) {
            if(found->second.columns.empty() && !dynamic_cast<const SelectStmt*>(found->second.statement))
                throw DbError("0A000","WITH query \""+name.name+"\" does not have a RETURNING clause");
            Range range{"",alias.empty()?name.name:identifier(alias),found->second.columns};
            range.cteStatement=found->second.statement;return range;
        }
        const auto owned=metadata.queryRelation?metadata.queryRelation(source):std::optional<QueryRelationMetadata>{};
        if(!owned && !metadata.relation)throw DbError("42P01","relation does not exist: "+source);
        const auto description=owned?*owned:metadata.relation(source);
        if(description.columns.empty() && !description.viewSql.empty())
            throw DbError("0A000","view declaration is missing its actual catalog columns");
        Range range{alias.empty()?description.schema:"",alias.empty()?description.name:identifier(alias),description.columns};
        range.relationSchema=description.schema;range.relationName=description.name;
        range.triggerTransition=description.triggerTransition;
        if(range.triggerTransition) {
            range.relationSchema.clear();
            range.relationName.clear();
        }
        // The stored view's own catalog declaration is authoritative. Do not
        // reprepare its non-output predicates or drill through its origin.
        return range;
    }
    Namespace declarationFrom(FromItem* item, const std::vector<Namespace>& outer, const Ctes& ctes) {
        if (!item) return {};
        const auto aliases=[&](Range range) {
            requireOwnedAliasPrefix(range,item->columnAliases.size());
            if(incompleteNamespaceCatalog(range) && item->columnAliases.size()==4)
                throw DbError("0A000","pg_namespace ACL column aliases are not implemented");
            if(item->columnAliases.size()>range.columns.size())
                throw DbError("42P10","source alias has more column names than its relation");
            for(size_t i=0;i<item->columnAliases.size();++i)range.columns[i].name=identifier(item->columnAliases[i]);
            return registerSource(std::move(range),item);
        };
        if (item->type == FromItem::Type::Table)
            return {aliases(declarationRelation(item->tableName, item->alias, ctes))};
        if (item->type == FromItem::Type::Subquery || item->type == FromItem::Type::Function) {
            if (!item->subquery) throw DbError("42601", "derived query is missing");
            auto derivedOuter = outer;
            // A non-LATERAL source cannot see this SQL level's siblings,
            // but its lexical level still counts for ancestor provenance.
            derivedOuter.insert(derivedOuter.begin(), Namespace{});
            auto columns = declarationStatement(*item->subquery, derivedOuter, ctes);
            for (auto& column : columns) if (column.type == "unknown") {
                    column.type = "text";
                    if(metadata.datumType)column.typeMetadata=metadata.datumType("text",25);
                }
            finishFunctionSourceColumns(*item, columns);
            return {aliases({"", item->alias.empty() ? "" : identifier(item->alias), std::move(columns)})};
        }
        if (item->type != FromItem::Type::Join) throw DbError("0A000", "source requires structured preparation");
        auto left = declarationFrom(item->left.get(), outer, ctes);
        auto right = declarationFrom(item->right.get(), outer, ctes);
        checkRangeConflicts(left, right);
        auto merged = mergeUsing(item, left, right);
        left.insert(left.end(), right.begin(), right.end());
        // Only actual namespace/USING output declarations are needed here.
        // The original ON expression belongs to the whole DML analysis.
        registerUsingOutput(left, std::move(merged), item);
        return left;
    }
    std::optional<QueryColumnBinding> declarationColumn(const Expr* value) const {
        if(const auto* column=dynamic_cast<const ColumnRefExpr*>(value))return column->binding;
        const Expr* input=nullptr;
        if(const auto* cast=dynamic_cast<const CastExpr*>(value))input=cast->operand.get();
        else if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(value);binary && binary->op=="::")input=binary->left.get();
        if(!input)return {};
        const auto inner=declarationColumn(input);
        if(!inner || !inner->typeMetadata || inner->typeMetadata->enumType ||
           inner->typeMetadata->actualOid!=inner->typeMetadata->codecOid)return {};
        const auto resultType=valueTypeMetadata.find(value);
        const auto actual=resultType!=valueTypeMetadata.end() && resultType->second
            ?resultType->second->actualOid:expressionTypeOid(value);
        // Only an already bound identity cast can be transparent; domain
        // constraints, changed typmods and value conversions retain origin0.
        if(actual!=inner->typeMetadata->actualOid || !actual ||
           expressionTypeModifier(value)!=expressionTypeModifier(input))return {};
        return inner;
    }
    std::vector<PreparedQuery::ProjectionBinding> declarationProjectionBindings(
        const std::vector<SelectItem>& items,const Namespace& scope) {
        std::vector<PreparedQuery::ProjectionBinding> bindings;
        for(const auto& item:items) {
            const auto* literal=dynamic_cast<const LiteralExpr*>(item.expr.get());
            const auto* star=dynamic_cast<const ColumnRefExpr*>(item.expr.get());
            const bool bare=literal && literal->value=="*";
            if(bare || (star && star->isWildcard)) {
                for(const auto& range:scope) {
                    if(!bare && !rangeMatches(*star,range))continue;
                    for(size_t i=0;i<range.columns.size();++i) {
                        const auto& column=range.columns[i];
                        if(bare && range.hiddenUnqualified.count(column.name))continue;
                        bindings.push_back({item.expr.get(),QueryColumnBinding{0,range.occurrence,i,
                            column.type,range.mergedUsing,column.typeOid,column.typeMetadata}});
                    }
                }
            } else bindings.push_back({item.expr.get(),declarationColumn(item.expr.get())});
        }
        return bindings;
    }
    QueryRowDescriptor declarationReturning(Stmt& node,std::vector<SelectItem>& items,
        const ReturningOptions& options,const Range& target,std::vector<Namespace> scopes) {
        declarationItems(items);
        auto& scope = scopes.front();
        const size_t firstTransition = scope.size();
        if (!items.empty()) addReturningTransitions(options, target, scopes);
        for (size_t i = firstTransition; i < scope.size(); ++i)
            declarationTransitions[scope[i].occurrence] = target.occurrence;
        auto columns = projectReturning(items, scopes);
        auto bindings = declarationProjectionBindings(items, scope);
        if(bindings.size()!=columns.size())throw DbError("XX000","RETURNING declaration width differs from original projection");
        declarationBindings[&node]=std::move(bindings);
        declarationFinalize(columns);
        return columns;
    }
    QueryRowDescriptor declarationCommon(QueryRowDescriptor left,const QueryRowDescriptor& right) {
        if(left.size()!=right.size())throw DbError("42601","query declaration column count mismatch");
        for(size_t i=0;i<left.size();++i) {
            const auto common=selectCommonType({left[i].type,right[i].type},"declaration");
            const bool same=left[i].typeMetadata && right[i].typeMetadata &&
                left[i].typeMetadata->actualOid==right[i].typeMetadata->actualOid &&
                common_type_detail::canonical(left[i].type)==common_type_detail::canonical(common) &&
                common_type_detail::canonical(right[i].type)==common_type_detail::canonical(common);
            const auto modifier=left[i].typeMod==right[i].typeMod?left[i].typeMod:-1;
            if(!same) {
                const auto name=left[i].name;
                left[i]=metadata.declaredType?metadata.declaredType(common):QueryOutputColumn{"",common};
                left[i].name=name;
                if(metadata.datumType && !left[i].typeMetadata)left[i].typeMetadata=metadata.datumType(common,left[i].typeOid);
            }
            left[i].type=common;left[i].typeMod=modifier;
        }
        return left;
    }
    QueryRowDescriptor declarationStatement(Stmt& node,const std::vector<Namespace>& outer,Ctes ctes) {
        if(++depth>128)throw DbError("54001","query declaration nesting limit exceeded");
        struct Depth {size_t& value;~Depth(){--value;}} depthScope{depth};
        statementOwners.push_back(&node);
        struct Owner {std::vector<const Stmt*>& stack;~Owner(){stack.pop_back();}} owner{statementOwners};
        cteScopes.push_back(&ctes);
        struct CteScope {std::vector<const Ctes*>& stack;~CteScope(){stack.pop_back();}} cteScope{cteScopes};
        const auto definitions=[&](std::vector<SelectStmt::CTE>& values) {
            auto cteOuter=outer;cteOuter.insert(cteOuter.begin(),Namespace{});
            std::set<std::string> localNames;
            for(auto& value:values) {
                if(!value.query)throw DbError("42601","WITH query is missing");
                if(value.recursive)throw DbError("0A000","recursive RETURNING declaration dependencies are not implemented");
                const auto name=identifier(value.name);
                if(!localNames.insert(name).second)throw DbError("42712","WITH query name specified more than once");
                auto columns=declarationStatement(*value.query,cteOuter,ctes);
                applyNames(columns,value.columnNames);declarationFinalize(columns);
                result.statementOutputs[value.query.get()]=columns;
                ctes[name]={std::move(columns),value.query.get()};
            }
        };
        QueryRowDescriptor output;
        if(auto* envelope=dynamic_cast<WithStmt*>(&node)) {
            if(!envelope->statement)throw DbError("42601","WITH primary statement is missing");
            definitions(envelope->ctes);
            output=declarationStatement(*envelope->statement,outer,ctes);
            declarationBindings[&node]=declarationBindings[envelope->statement.get()];
        } else if(auto* select=dynamic_cast<SelectStmt*>(&node)) {
            definitions(select->ctes);
            if(select->setOpLhs)output=declarationStatement(*select->setOpLhs,outer,ctes);
            else {
                auto scopes=outer;scopes.insert(scopes.begin(),declarationFrom(select->fromClause.get(),outer,ctes));
                if(select->command==SqlCommand::Values) {
                    if(select->valuesRows.empty())throw DbError("42601","VALUES has no output rows");
                    bool first=true;
                    for(auto& row:select->valuesRows) {
                        QueryRowDescriptor columns;
                        for(size_t i=0;i<row.size();++i) {
                            declarationExpression(row[i].get());
                            const auto type=expression(row[i],scopes);
                            columns.push_back({"column"+std::to_string(i+1),type,false,0,
                                expressionTypeOid(row[i].get()),expressionTypeModifier(row[i].get()),datumMetadata(type,row[i].get())});
                        }
                        if(first){output=std::move(columns);first=false;}
                        else output=declarationCommon(std::move(output),columns);
                    }
                    declarationBindings[&node].resize(output.size());
                } else {
                    declarationItems(select->selectList);
                    output=project(select->selectList,scopes);
                    declarationBindings[&node]=declarationProjectionBindings(select->selectList,scopes.front());
                }
            }
            if(select->setOp!=SetOp::None) {
                if(!select->setOpRhs)throw DbError("42601","set query right operand is missing");
                output=declarationCommon(std::move(output),declarationStatement(*select->setOpRhs,outer,ctes));
                declarationBindings[&node].assign(output.size(),{});
            }
            // WHERE/JOIN ON, HAVING/GROUP, window clauses, final ORDER/counts
            // are not output declarations and are never visited here.
            declarationFinalize(output);
        } else {
            std::vector<SelectItem>* items=nullptr;
            const ReturningOptions* images=nullptr;
            std::string targetName,targetAlias;
            FromItem* source=nullptr;
            if(auto* insert=dynamic_cast<InsertStmt*>(&node)) {
                targetName=insert->tableName;items=&insert->returning;images=&insert->returningOptions;
                // INSERT SELECT/VALUES/DEFAULT/conflict inputs are deliberately
                // not traversed, even when they contain invalid input CASTs.
            } else if(auto* update=dynamic_cast<UpdateStmt*>(&node)) {
                targetName=update->tableName;targetAlias=update->alias;
                items=&update->returning;images=&update->returningOptions;source=update->fromClause.get();
            } else if(auto* remove=dynamic_cast<DeleteStmt*>(&node)) {
                targetName=remove->tableName;targetAlias=remove->alias;
                items=&remove->returning;images=&remove->returningOptions;source=remove->usingClause.get();
            } else if(auto* merge=dynamic_cast<MergeStmt*>(&node)) {
                targetName=merge->targetTable;targetAlias=merge->targetAlias;
                items=&merge->returning;images=&merge->returningOptions;source=merge->source.get();
            } else throw DbError("0A000","statement has no supported RETURNING declaration");
            // The target is always its real catalog relation, never a CTE
            // reinterpreted as a physical row owner.
            auto targetRange=declarationRelation(targetName,targetAlias,{});
            requireWritableBuiltinRelation(targetRange.relationSchema,targetRange.relationName);
            const auto target=registerSource(std::move(targetRange));
            auto ranges=declarationFrom(source,outer,ctes);checkRangeConflicts({target},ranges);
            if (dynamic_cast<MergeStmt*>(&node)) ranges.push_back(target);
            else ranges.insert(ranges.begin(),target);
            auto scopes=outer;scopes.insert(scopes.begin(),std::move(ranges));
            output=declarationReturning(node,*items,*images,target,std::move(scopes));
        }
        result.statementOutputs[&node]=output;
        return output;
    }
    QueryReturningSource declarationOrigin(std::optional<QueryColumnBinding> binding) const {
        std::set<std::pair<size_t,size_t>> visited;
        while(binding && visited.emplace(binding->sourceOrdinal,binding->columnOrdinal).second) {
            const auto source=std::find_if(result.sourceRanges.begin(),result.sourceRanges.end(),
                [&](const auto& range){return range.ordinal==binding->sourceOrdinal;});
            if(source==result.sourceRanges.end() || binding->columnOrdinal>=source->columns.size())return {};
            if (source->mergedUsing) {
                const auto merge = result.arrayUsingKeys.find({source->ordinal,binding->columnOrdinal});
                if (merge == result.arrayUsingKeys.end()) return {};
                binding = merge->second.origin;
                continue;
            }
            if(const auto image=declarationTransitions.find(source->ordinal);image!=declarationTransitions.end()) {
                binding->sourceOrdinal=image->second;continue;
            }
            if(!source->relationName.empty())return {source->relationSchema,source->relationName,binding->columnOrdinal,true};
            const Stmt* child=source->cteStatement;
            if(!child && source->source && source->source->type==FromItem::Type::Subquery)
                child=source->source->subquery.get();
            const auto columns=declarationBindings.find(child);
            if(!child || columns==declarationBindings.end() || binding->columnOrdinal>=columns->second.size())return {};
            binding=columns->second[binding->columnOrdinal].column;
        }
        return {};
    }
};
// Names-only analysis for the ordinary pre-Parse metadata boundary. These are
// annotations of actual SQL sources, not row descriptors, execution frames or
// values. No existing Binder expression/type/input validator is called.
class ReturningNamespaceBinder {
    const QueryBindingMetadata& metadata;
    struct Names {
        std::string schema,name,relationSchema,relationName;
        std::vector<std::string> columns;
        std::set<std::string> hidden;
    };
    using Scope=std::vector<Names>;
    using Ctes=std::map<std::string,std::vector<std::string>>;
    size_t depth=0;
    static std::string quoted(const std::string& name) {
        std::string result="\"";for(char c:name){result+=c;if(c=='\"')result+=c;}return result+'\"';
    }
    bool matches(const ColumnRefExpr& value,const Names& range) const {
        if(!value.table.empty() && value.table!=range.name)return false;
        if(value.schema.empty() || value.schema==range.schema)return true;
        if(range.schema.empty() || range.relationName.empty() || range.name!=range.relationName ||
           value.table.empty() || !metadata.relation)return false;
        const auto actual=metadata.relation(quoted(value.schema)+"."+quoted(value.table));
        return actual.schema==range.relationSchema && actual.name==range.relationName;
    }
    static void conflicts(const Scope& left,const Scope& right) {
        for(const auto& a:left)for(const auto& b:right)if(!a.name.empty() && a.name==b.name) {
            const bool physical=!a.relationName.empty() && !b.relationName.empty() &&
                a.name==a.relationName && b.name==b.relationName && !a.schema.empty() && !b.schema.empty();
            if(physical && a.schema!=b.schema)continue;
            throw DbError("42712","table name \""+a.name+"\" specified more than once");
        }
    }
    Names relation(const std::string& spelling,const std::string& alias,const Ctes& ctes) const {
        CatalogManager::QualifiedName requested;
        if(!CatalogManager::parseQualifiedName(spelling,requested,true))throw DbError("42601","invalid relation name");
        if(requested.schema.empty())if(const auto found=ctes.find(requested.name);found!=ctes.end()) {
            if(found->second.empty())throw DbError("0A000","WITH source has no RETURNING declaration");
            return {"",alias.empty()?requested.name:identifier(alias),"","",found->second,{}};
        }
        if(!metadata.relation)throw DbError("0A000","RETURNING namespace has no actual relation declarations");
        const auto actual=metadata.relation(spelling);
        if(actual.schema=="pg_catalog" && actual.name=="pg_namespace" && actual.columns.size()==3)
            throw DbError("0A000","RETURNING namespace requires the complete catalog declaration");
        if(actual.columns.empty())throw DbError("0A000","RETURNING namespace relation declaration is incomplete");
        Names result{alias.empty()?actual.schema:"",alias.empty()?actual.name:identifier(alias),actual.schema,actual.name,{},{}};
        for(const auto& column:actual.columns)result.columns.push_back(column.name);
        return result;
    }
    void reference(const ColumnRefExpr& value,const Scope& scope) const {
        size_t count=0;bool table=false;
        for(const auto& range:scope) {
            if(!matches(value,range))continue;
            table=true;
            if(value.isWildcard){++count;continue;}
            for(const auto& column:range.columns)
                if(column==value.column && (!value.table.empty() || !value.schema.empty() || !range.hidden.count(column)))++count;
        }
        if(count==1)return;
        if(count>1 && !value.isWildcard)throw DbError("42702","RETURNING column reference is ambiguous");
        if(count && value.isWildcard)return;
        if(!table && (!value.table.empty() || !value.schema.empty()))
            throw DbError("42P01","missing FROM-clause entry for table \""+value.table+"\"");
        throw DbError("42703","column \""+value.column+"\" does not exist");
    }
    void expression(const Expr* value,const Scope& scope) const {
        if(!value)return;
        if(value->preparedSubquery || value->type==ExprType::Subquery)
            throw DbError("0A000","namespace-only RETURNING query children are not implemented");
        if(const auto* column=dynamic_cast<const ColumnRefExpr*>(value))reference(*column,scope);
        else if(const auto* literal=dynamic_cast<const LiteralExpr*>(value)) {
            if(literal->parenthesizedQuery())
                throw DbError("0A000","namespace-only RETURNING query children are not implemented");
            // All other literal bytes, type names and input syntax are data
            // for existing analysis owners, never parsed/coerced here.
        } else if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(value))expression(unary->operand.get(),scope);
        else if(const auto* cast=dynamic_cast<const CastExpr*>(value))expression(cast->operand.get(),scope);
        else if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(value)) {
            expression(binary->left.get(),scope);
            if(binary->op!="::" && binary->op!="COLLATE")expression(binary->right.get(),scope);
        } else if(const auto* compare=dynamic_cast<const QuantifiedComparisonExpr*>(value)) {
            expression(compare->left.get(),scope);expression(compare->right.get(),scope);
        } else if(const auto* call=dynamic_cast<const FunctionCallExpr*>(value)) {
            for(size_t i=0;i<call->args.size();++i) {
                // Match the original Binder/ExprHelper EXTRACT grammar role.
                // Quoted function names keep their quote bytes; qualified
                // routines and date_part have ordinary value arguments.
                if(i==0 && call->schema.empty() && SQLParser::toLower(call->funcName)=="extract") {
                    const auto* field=dynamic_cast<const ColumnRefExpr*>(call->args[i].get());
                    if(field && field->schema.empty() && field->table.empty())continue;
                }
                expression(call->args[i].get(),scope);
            }
            for(const auto& arg:call->namedArgs)expression(arg.value.get(),scope);
            expression(call->filter.get(),scope);
            for(const auto& key:call->aggregateOrderKeys)expression(key.expr.get(),scope);
        } else if(const auto* conditional=dynamic_cast<const CaseExpr*>(value)) {
            expression(conditional->switchExpr.get(),scope);expression(conditional->elseExpr.get(),scope);
            for(const auto& arm:conditional->whenClauses){expression(arm.first.get(),scope);expression(arm.second.get(),scope);}
        } else if(const auto* array=dynamic_cast<const ArrayExpr*>(value))for(const auto& arg:array->elements)expression(arg.get(),scope);
        else if(const auto* row=dynamic_cast<const RowExpr*>(value))for(const auto& arg:row->elements)expression(arg.get(),scope);
    }
    std::vector<std::string> projection(const std::vector<SelectItem>& items,const Scope& scope,bool requireOutputNames=true) const {
        std::vector<std::string> result;
        for(const auto& item:items) {
            if(!item.expr)throw DbError("42601","RETURNING expression is missing");
            expression(item.expr.get(),scope);
            if(!requireOutputNames)continue; // top RETURNING only needs names checked, not labels
            const auto* literal=dynamic_cast<const LiteralExpr*>(item.expr.get());
            const auto* column=dynamic_cast<const ColumnRefExpr*>(item.expr.get());
            const bool bare=literal && literal->value=="*";
            if(bare || (column && column->isWildcard)) {
                for(const auto& range:scope) {
                    if(!bare && !matches(*column,range))continue;
                    for(const auto& name:range.columns)if(!bare || !range.hidden.count(name))result.push_back(name);
                }
            } else if(!item.alias.empty())result.push_back(identifier(item.alias));
            else if(column)result.push_back(column->column);
            else if(const auto* call=dynamic_cast<const FunctionCallExpr*>(item.expr.get())) {
                if(call->funcName.empty())throw DbError("0A000","namespace-only SQL value output needs an explicit name");
                result.push_back(identifier(call->funcName));
            }
            else if(dynamic_cast<const RowExpr*>(item.expr.get()))result.push_back("row");
            else if(dynamic_cast<const ArrayExpr*>(item.expr.get()))result.push_back("array");
            else if(dynamic_cast<const CaseExpr*>(item.expr.get()))result.push_back("case");
            else if(dynamic_cast<const CastExpr*>(item.expr.get()) ||
                    (dynamic_cast<const BinaryOpExpr*>(item.expr.get()) && static_cast<const BinaryOpExpr*>(item.expr.get())->op=="::"))
                {if(requireOutputNames)throw DbError("0A000","namespace-only CAST output dependencies need an explicit output name");
                 result.push_back("?column?");}
            else result.push_back("?column?");
        }
        return result;
    }
    Scope from(const FromItem* item,const Ctes& ctes) {
        if(!item)return {};
        const auto alias=[&](Names value) {
            if(item->columnAliases.size()>value.columns.size())throw DbError("42P10","source alias has too many columns");
            for(size_t i=0;i<item->columnAliases.size();++i)value.columns[i]=identifier(item->columnAliases[i]);
            return value;
        };
        if(item->type==FromItem::Type::Table)return {alias(relation(item->tableName,item->alias,ctes))};
        if(item->type==FromItem::Type::Subquery) {
            if(!item->subquery)throw DbError("42601","derived query is missing");
            return {alias({"",item->alias.empty()?"":identifier(item->alias),"","",statement(*item->subquery,ctes),{}})};
        }
        if(item->type!=FromItem::Type::Join)throw DbError("0A000","namespace-only function sources are not implemented");
        auto left=from(item->left.get(),ctes),right=from(item->right.get(),ctes);conflicts(left,right);
        std::vector<std::string> keys;std::set<std::string> seen;
        for(const auto& raw:item->usingCols) {
            const auto key=identifier(raw);
            if(!seen.insert(key).second)throw DbError("42701","USING column appears more than once");
            keys.push_back(key);
        }
        if(SQLParser::toLower(item->joinType).rfind("natural",0)==0)
            for(const auto& a:left)for(const auto& x:a.columns)for(const auto& b:right)for(const auto& y:b.columns)
                if(x==y && !a.hidden.count(x) && !b.hidden.count(y) && seen.insert(x).second)keys.push_back(x);
        Names merged;
        for(const auto& key:keys) {
            size_t l=0,r=0;
            for(const auto& range:left)for(const auto& name:range.columns)if(name==key && !range.hidden.count(key))++l;
            for(const auto& range:right)for(const auto& name:range.columns)if(name==key && !range.hidden.count(key))++r;
            if(!l || !r)throw DbError("42703","USING column does not exist");
            if(l>1 || r>1)throw DbError("42702","USING column is ambiguous");
            for(auto& range:left)range.hidden.insert(key);
            for(auto& range:right)range.hidden.insert(key);
            merged.columns.push_back(key);
        }
        left.insert(left.end(),right.begin(),right.end());if(!merged.columns.empty())left.insert(left.begin(),std::move(merged));
        // JOIN ON is deliberately not visited.
        return left;
    }
public:
    explicit ReturningNamespaceBinder(const QueryBindingMetadata& owner):metadata(owner) {}
    std::vector<std::string> statement(const Stmt& node,Ctes ctes={},bool requireOutputNames=true) {
        if(++depth>128)throw DbError("54001","RETURNING namespace nesting limit exceeded");
        struct Depth {size_t& value;~Depth(){--value;}} guard{depth};
        const auto definitions=[&](const std::vector<SelectStmt::CTE>& values) {
            std::set<std::string> local;
            for(const auto& value:values) {
                if(!value.query)throw DbError("42601","WITH query is missing");
                if(value.recursive)throw DbError("0A000","recursive namespace dependencies are not implemented");
                const auto name=identifier(value.name);if(!local.insert(name).second)throw DbError("42712","WITH name specified more than once");
                auto output=statement(*value.query,ctes);
                if(value.columnNames.size()>output.size())throw DbError("42P10","WITH alias has too many columns");
                for(size_t i=0;i<value.columnNames.size();++i)output[i]=identifier(value.columnNames[i]);
                ctes[name]=std::move(output);
            }
        };
        if(const auto* with=dynamic_cast<const WithStmt*>(&node)) {
            if(!with->statement)throw DbError("42601","WITH primary statement is missing");
            definitions(with->ctes);return statement(*with->statement,std::move(ctes),requireOutputNames);
        }
        if(const auto* select=dynamic_cast<const SelectStmt*>(&node)) {
            definitions(select->ctes);
            std::vector<std::string> output;
            if(select->setOpLhs)output=statement(*select->setOpLhs,ctes);
            else if(select->command==SqlCommand::Values) {
                if(select->valuesRows.empty())throw DbError("42601","VALUES declaration is missing");
                for(size_t i=0;i<select->valuesRows.front().size();++i)output.push_back("column"+std::to_string(i+1));
            } else output=projection(select->selectList,from(select->fromClause.get(),ctes));
            if(select->setOp!=SetOp::None) {
                if(!select->setOpRhs)throw DbError("42601","set right operand is missing");
                if(statement(*select->setOpRhs,ctes).size()!=output.size())throw DbError("42601","set output width differs");
            }
            return output;
        }
        const std::vector<SelectItem>* items=nullptr;const ReturningOptions* options=nullptr;
        std::string targetName,targetAlias;const FromItem* source=nullptr;
        if(const auto* insert=dynamic_cast<const InsertStmt*>(&node)) {
            targetName=insert->tableName;items=&insert->returning;options=&insert->returningOptions;
        } else if(const auto* update=dynamic_cast<const UpdateStmt*>(&node)) {
            targetName=update->tableName;targetAlias=update->alias;source=update->fromClause.get();items=&update->returning;options=&update->returningOptions;
        } else if(const auto* remove=dynamic_cast<const DeleteStmt*>(&node)) {
            targetName=remove->tableName;targetAlias=remove->alias;source=remove->usingClause.get();items=&remove->returning;options=&remove->returningOptions;
        } else if(const auto* merge=dynamic_cast<const MergeStmt*>(&node)) {
            targetName=merge->targetTable;targetAlias=merge->targetAlias;source=merge->source.get();items=&merge->returning;options=&merge->returningOptions;
        } else throw DbError("0A000","statement has no RETURNING namespace");
        const auto target=relation(targetName,targetAlias,{});auto scope=from(source,ctes);conflicts({target},scope);
        if (dynamic_cast<const MergeStmt*>(&node)) scope.push_back(target);
        else scope.insert(scope.begin(),target);
        const auto image=[&](const std::string& name,bool explicitAlias) {
            if(std::any_of(scope.begin(),scope.end(),[&](const auto& range){return range.name==name;})) {
                if(explicitAlias)throw DbError("42712","table name \""+name+"\" specified more than once");return;
            }
            Names range{"",name,"","",target.columns,{}};
            range.hidden.insert(range.columns.begin(),range.columns.end());scope.push_back(std::move(range));
        };
        if(options->oldAliased)image(identifier(options->oldAlias),true);
        if(options->newAliased)image(identifier(options->newAlias),true);
        if(!options->oldAliased)image("old",false);
        if(!options->newAliased)image("new",false);
        return projection(*items,scope,requireOutputNames);
    }
};
} // namespace

void Binder::rebase(Stmt& root, size_t offset) {
    std::function<void(ExprPtr&)> expr;
    std::function<void(Stmt&)> stmt;
    std::function<void(FromItem*)> from;
    const auto window = [&](WindowDef& def) {
        for (auto& value : def.partitionBy) expr(value);
        for (auto& value : def.orderBy) expr(value.first);
        expr(def.frameStart); expr(def.frameEnd);
    };
    const auto items = [&](std::vector<SelectItem>& list) { for (auto& item : list) {
        expr(item.expr); if (item.sourceExpressionEnd != std::string::npos) item.sourceExpressionEnd += offset;
    } };
    expr = [&](ExprPtr& value) {
        if (!value) return;
        if (value->sourceBegin != std::string::npos) value->sourceBegin += offset;
        if (value->sourceEnd != std::string::npos) value->sourceEnd += offset;
        if (auto* e = dynamic_cast<UnaryOpExpr*>(value.get())) expr(e->operand);
        else if (auto* e = dynamic_cast<BinaryOpExpr*>(value.get())) { expr(e->left); expr(e->right); }
        else if (auto* e = dynamic_cast<QuantifiedComparisonExpr*>(value.get())) { expr(e->left); expr(e->right); }
        else if (auto* e = dynamic_cast<CastExpr*>(value.get())) expr(e->operand);
        else if (auto* e = dynamic_cast<FunctionCallExpr*>(value.get())) {
            for (auto& arg : e->args) expr(arg);
            for (auto& arg : e->namedArgs) expr(arg.value);
            expr(e->filter);
            for (auto& key : e->aggregateOrderKeys) expr(key.expr);
            window(e->over);
        } else if (auto* e = dynamic_cast<CaseExpr*>(value.get())) {
            expr(e->switchExpr); expr(e->elseExpr);
            for (auto& arm : e->whenClauses) { expr(arm.first); expr(arm.second); }
        } else if (auto* e = dynamic_cast<ArrayExpr*>(value.get())) for (auto& element : e->elements) expr(element);
        else if (auto* e = dynamic_cast<RowExpr*>(value.get())) for (auto& element : e->elements) expr(element);
    };
    from = [&](FromItem* source) {
        if (!source) return;
        if (source->tableNameBegin != std::string::npos) source->tableNameBegin += offset;
        if (source->tableNameEnd != std::string::npos) source->tableNameEnd += offset;
        from(source->left.get()); from(source->right.get()); expr(source->joinCondition);
        if (source->tableSample) {
            for (auto& argument : source->tableSample->arguments) expr(argument);
            expr(source->tableSample->repeatable);
        }
        if (source->subquery) stmt(*source->subquery);
    };
    stmt = [&](Stmt& statement) {
        const auto definitions = [&](std::vector<SelectStmt::CTE>& list) {
            for (auto& cte : list) {
                if (cte.queryBegin != std::string::npos) cte.queryBegin += offset;
                if (cte.queryEnd != std::string::npos) cte.queryEnd += offset;
                if (cte.query) stmt(*cte.query);
            }
        };
        if (auto* envelope = dynamic_cast<WithStmt*>(&statement)) {
            definitions(envelope->ctes);
            if (envelope->statementBegin != std::string::npos) envelope->statementBegin += offset;
            if (envelope->statementEnd != std::string::npos) envelope->statementEnd += offset;
            if (envelope->statement) stmt(*envelope->statement);
        } else if (auto* select = dynamic_cast<SelectStmt*>(&statement)) {
            definitions(select->ctes);
            if (select->setOpLhs) stmt(*select->setOpLhs);
            if (select->setOpRhs) stmt(*select->setOpRhs);
            items(select->selectList); from(select->fromClause.get()); expr(select->whereClause);
            for (auto& value : select->groupBy) expr(value);
            for (auto& group : select->groupByElems) for (auto& value : group.exprs) expr(value);
            for (auto& value : select->distinctOn) expr(value);
            expr(select->having); for (auto& order : select->orderBy) expr(order.expr);
            for (auto& row : select->valuesRows) for (auto& value : row) expr(value);
            expr(select->limitExpr); expr(select->offsetExpr);
            for (auto& def : select->windowDefs) window(def);
        } else if (auto* insert = dynamic_cast<InsertStmt*>(&statement)) {
            for (auto& row : insert->values) for (auto& value : row) expr(value);
            if (insert->selectSource) stmt(*insert->selectSource);
            expr(insert->conflictTargetPredicate);
            for (auto& value : insert->conflictUpdateSet) expr(value.second);
            expr(insert->conflictWhere); items(insert->returning);
        } else if (auto* update = dynamic_cast<UpdateStmt*>(&statement)) {
            for (auto& value : update->setClauses) expr(value.second);
            from(update->fromClause.get()); expr(update->whereClause); items(update->returning);
        } else if (auto* remove = dynamic_cast<DeleteStmt*>(&statement)) {
            from(remove->usingClause.get()); expr(remove->whereClause); items(remove->returning);
        } else if (auto* merge = dynamic_cast<MergeStmt*>(&statement)) {
            from(merge->source.get()); expr(merge->joinCondition); items(merge->returning);
            for (auto& clause : merge->whenClauses) {
                expr(clause.condition);
                for (auto& assignment : clause.updateSet) expr(assignment.second);
                for (auto& group : clause.updateSubqueries) if (group.query) stmt(*group.query);
                for (auto& value : clause.insertValues) expr(value);
            }
        } else if (auto* explain = dynamic_cast<ExplainStmt*>(&statement)) {
            if (explain->query) stmt(*explain->query);
        } else if (auto* create = dynamic_cast<CreateTableStmt*>(&statement)) {
            if (create->preparedAsQuery) stmt(*create->preparedAsQuery);
            for (auto& column : create->columns) expr(column.defaultValue);
        }
    };
    stmt(root);
}

bool validateReturningNamespace(const std::string& sql,const QueryBindingMetadata& metadata) {
    SQLParser parser;auto parsed=parser.parseForReturningDeclaration(sql);
    if(!parsed.isValid())return false; // original syntax owner remains primary
    const Stmt* root=parsed.stmt.get();
    while(const auto* with=dynamic_cast<const WithStmt*>(root))root=with->statement.get();
    const std::vector<SelectItem>* items=nullptr;
    if(const auto* insert=dynamic_cast<const InsertStmt*>(root))items=&insert->returning;
    else if(const auto* update=dynamic_cast<const UpdateStmt*>(root))items=&update->returning;
    else if(const auto* remove=dynamic_cast<const DeleteStmt*>(root))items=&remove->returning;
    else if(const auto* merge=dynamic_cast<const MergeStmt*>(root))items=&merge->returning;
    if(!items || items->empty())return false;
    try {ReturningNamespaceBinder binder(metadata);(void)binder.statement(*parsed.stmt,{},false);return true;}
    catch(const DbError& error) {if(error.sqlState()=="0A000")return false;throw;}
}

QueryReturningDeclaration prepareReturningDeclaration(const std::string& sql,
    const std::vector<QueryBindingDatum>& datums,const QueryBindingMetadata& metadata) {
    ReturningDeclarationBinder binder(sql,datums,metadata);
    SQLParser parser;auto parsed=parser.parseForReturningDeclaration(sql);
    if(!parsed.isValid())throw DbError("42601",parsed.error);
    const Stmt* root=parsed.stmt.get();
    while(const auto* envelope=dynamic_cast<const WithStmt*>(root))root=envelope->statement.get();
    if(!root || (!dynamic_cast<const InsertStmt*>(root) && !dynamic_cast<const UpdateStmt*>(root) &&
                 !dynamic_cast<const DeleteStmt*>(root) && !dynamic_cast<const MergeStmt*>(root)))
        throw DbError("0A000","pure RETURNING declaration requires a mutation statement");
    QueryReturningDeclaration result;
    result.output=binder.declarationStatement(*parsed.stmt,{},{});
    // Only the new owned output copy is normalized to its already frozen
    // declaration. Existing SourceRange/whole-query raw OIDs never change.
    for(auto& column:result.output)if(column.typeMetadata) {
        column.typeOid=column.typeMetadata->actualOid;
        if(column.typeMod<0)column.typeMod=column.typeMetadata->effectiveTypeMod;
    }
    const auto bindings=binder.declarationBindings.find(parsed.stmt.get());
    if(bindings==binder.declarationBindings.end() || bindings->second.size()!=result.output.size())
        throw DbError("XX000","pure RETURNING output lost original projection bindings");
    result.sources.reserve(result.output.size());
    for(const auto& binding:bindings->second)result.sources.push_back(binder.declarationOrigin(binding.column));
    return result;
}

PreparedQuery prepareQuery(const std::string& sql, const std::vector<QueryBindingDatum>& datums,
                          const QueryBindingMetadata& metadata) {
    SQLParser parser;
    return bindParsedQuery(parser.parseForBinding(sql), sql, datums, metadata);
}

PreparedQuery bindParsedQuery(ParseResult parsed, const std::string& sql,
                              const std::vector<QueryBindingDatum>& datums,
                              const QueryBindingMetadata& metadata) {
    Binder binder(sql, datums, metadata);
    if (!parsed.isValid()) throw DbError("42601", parsed.error);
    binder.result.output = binder.statement(*parsed.stmt, {}, {});
    if (metadata.finalizeUnknownOutput && parsed.stmt->command == SqlCommand::Select) {
        auto* select = dynamic_cast<SelectStmt*>(parsed.stmt.get());
        for (size_t i = 0; i < binder.result.output.size(); ++i) {
            auto& output = binder.result.output[i];
            if (output.type != "unknown") continue;
            const auto& projection = binder.result.projectionBindings.at(select).at(i);
            const auto item = std::find_if(select->selectList.begin(), select->selectList.end(),
                [&](const auto& entry) { return entry.expr.get() == projection.expression; });
            // Preserve the original projection site for a plain text or
            // NULL constant and avoid a cast every time that row is read.
            if (item == select->selectList.end() || projection.column ||
                !dynamic_cast<const LiteralExpr*>(item->expr.get()) ||
                !binder.bindTextLiteral(item->expr, "unknown"))
                binder.coerceSetUnknown(select, i, "text");
            const auto* value = projection.expression;
            output.type = binder.declaredType("text", value);
            output.typeOid = binder.expressionTypeOid(value);
            output.typeMetadata=binder.datumMetadata(output.type,value);
        }
        binder.result.statementOutputs[parsed.stmt.get()] = binder.result.output;
    }
    binder.result.ast = std::move(parsed.stmt);
    return std::move(binder.result);
}

PreparedAssignmentQuery prepareAssignmentQuery(const std::string& sql,
        const std::vector<QueryRelationMetadata>& outer, const QueryRowDescriptor& targets,
        const QueryBindingMetadata& metadata) {
    const std::vector<QueryBindingDatum> datums;
    Binder binder(sql, datums, metadata);
    SQLParser parser;
    auto parsed = parser.parseForBinding(sql);
    if (!parsed.isValid()) throw DbError("42601", parsed.error);
    auto* select = dynamic_cast<SelectStmt*>(parsed.stmt.get());
    if (!select) throw DbError("42601", "assignment subquery requires SELECT or VALUES");
    // The empty envelope owns the caller's ranges. The executable SELECT
    // remains its child, so its correlated Vars have a genuine ancestor.
    auto envelope = std::make_unique<WithStmt>(select->command);
    envelope->statement = std::move(parsed.stmt);
    Namespace scope;
    scope.reserve(outer.size());
    binder.statementOwners.push_back(envelope.get());
    for (const auto& source : outer) {
        Range range{source.schema, source.name, source.columns};
        range.generatedRelation = source.generatedRelation;
        scope.push_back(binder.registerSource(std::move(range)));
    }
    binder.statementOwners.pop_back();
    binder.assignmentOuterCount = scope.size();
    binder.result.output = binder.bindAssignmentOutput(*select, {std::move(scope)}, {}, targets);
    binder.result.ast = std::move(envelope);
    return {std::move(binder.result), std::move(binder.assignmentOuterReferences)};
}

std::string PreparedQuery::legacySql() const {
    return legacySql(0, source.size());
}

std::string PreparedQuery::legacySql(size_t begin, size_t end) const {
    if (begin > end || end > source.size()) throw DbError("XX000", "invalid prepared SQL span");
    std::vector<Use> positions;
    positions.reserve(uses.size() + projectionAliases.size());
    for (const auto& use : uses)
        if (use.begin >= begin && use.end <= end) positions.push_back(use);
    for (size_t i = 0; i < projectionAliases.size(); ++i)
        if (const auto offset = projectionAliases[i].first; offset >= begin && offset <= end)
            positions.push_back({offset, offset, parameters.size() + i});
    std::sort(positions.begin(), positions.end(), [](const Use& a, const Use& b) { return a.begin > b.begin; });
    std::string sql = source.substr(begin, end - begin);
    size_t previous = end;
    for (const auto& use : positions) {
        if (use.begin == use.end && use.slot >= parameters.size()) {
            if (use.begin > previous) throw DbError("XX000", "invalid projection provenance");
            sql.insert(use.begin - begin, " AS " + projectionAliases[use.slot - parameters.size()].second);
            previous = use.begin; continue;
        }
        if (use.end > previous || use.begin >= use.end || use.slot >= parameters.size())
            throw DbError("XX000", "invalid prepared parameter provenance");
        const auto& cell = parameters[use.slot];
        std::string value = "NULL";
        if (!cell.isNull) {
            value = "'";
            for (char c : cell.value) { value += c; if (c == '\'') value += c; }
            value += "'";
        }
        if (cell.typeName.empty()) throw DbError("42P18", "prepared parameter has no declared type");
        sql.replace(use.begin - begin, use.end - use.begin, "CAST(" + value + " AS " + cell.typeName + ")");
        previous = use.begin;
    }
    return sql;
}
} // namespace dbms
