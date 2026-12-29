#include "process/AdvisoryFunctions.h"
#include "expression/CatalogVector.h"
#include "expression/TimestampTruncation.h"
#include "expression/TimestampSessionCast.h"
#include "expression/BitwiseOperator.h"
#include "expression/DegreeTrigonometry.h"
#include "expression/NumericScaleFunctions.h"
#include "expression/TrimFunctions.h"
#include "ExprEvaluator.h"
#include "expression/PreparedCast.h"
#include "executor/TemporalWindowRange.h"
#include "commands/DdlTransaction.h"
#include "expression/IdentityValue.h"
#include "ArrayDatumInput.h"
#include "expression/CompoundValueOps.h"
#include "expression/RecordOrder.h"
#include "expression/StoredRecordValue.h"
#include "expression/RecordFieldUpdate.h"
#include "expression/ArrayUpdateValue.h"
#include "expression/PlannedArrayConstant.h"
#include "expression/ArraySliceValue.h"
#include "expression/NamedRecordInput.h"
#include "expression/StoredRecordArrayKeys.h"
#include "common/SqlRecordText.h"
#include "commands/AnalyzedRangeInput.h"
#include "expression/LocalExpressionSyntax.h"
#include "catalog/DatumMetadataFactory.h"
#include "commands/StoredRoutineValues.h"
#include "catalog/FormatType.h"
#include "catalog/PgDefaultExpression.h"
#include "catalog/PgForeignKeyCatalog.h"
#include "catalog/RelationSearchPath.h"
#include "expression/StoredRegtypeValue.h"
#include "utils/numeric_type.h"
#include "expression/ArrayCastPolicy.h"
#include "catalog/PgCastCatalog.h"
#include "expression/ArrayPushType.h"
#include "arithmetic_type.h"
#include "IntegerArithmetic.h"
#include "equality_type.h"
#include "expr_helper.h"
#include "array_type.h"
#include "SqlPattern.h"
#include "function_namespace.h"
#include "commands/RoutineStore.h"
#include "common/QueryHostProvider.h"
#include "expression/QueryFunctionType.h"
#include "common/Config.h"
#include "expression/SessionSettingProjection.h"
#include "common/SqlSyntax.h"
#include "utils/interval.h"
#include "utils/interval_type.h"
#include "commands/TableManage.h"
#include "common/PgLsnCodec.h"
#include "expression/NameComparison.h"
#include "expression/pg_lsn_cast.h"
#include "storage/WAL.h"
#include "catalog/collation.h"
#include "catalog/catalog.h"
#include "common/DateType.h"
#include "common/TemporalStorageCodec.h"
#include "common/ZonedClockInput.h"
#include "common/BooleanCodec.h"
#include "common/CharacterColumn.h"
#include "common/NetworkValue.h"
#include "common/GeometryValue.h"
#include "expression/geometric_input.h"
#include "expression/macaddr_input.h"
#include "expression/network_input.h"
#include "expression/between_input.h"
#include "parser/BetweenSyntax.h"
#include "expression/regtype_input.h"
#include "expression/record_cast.h"
#include "expression/sql_value.h"
#include "common/DbError.h"
#include "common/IntegerTextCodec.h"
#include "common/InternalCharCodec.h"
#include "common/OidInput.h"
#include "expression/float8_output.inc"
#include "common/version.h"
#include "common/SqlArrayText.h"
#include "common/NotificationManager.h"
#include "common/sha256.h"
#include "common/sha2_extended.h"
#include "types/numeric.h"
#include "types/money.h"
#include "types/uuid.h"
#include "types/bytea.h"
#include "types/bit_string.h"
#include "types/encoding_conversion.h"
#include "types/xml.h"
#include "types/jsonb.h"
#include "types/tsvector.h"
#include "utils/Session.h"
#include "common/TimeZoneRules.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cctype>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <functional>
#include <iomanip>
#include <iostream>
#include <iterator>
#include <limits>
#include <locale>
#include <numeric>
#include <regex>
#include <set>
#include <sstream>
#include <tuple>
#include <string_view>
#include <unordered_map>

// Global engine reference used by sequence builtins.
extern dbms::StorageEngine g_engine;
extern dbms::Config g_config;

namespace dbms {
static bool settingProjectionArgumentsComplete(std::string_view source, size_t count) {
    const auto tokens = SQLParser::tokenize(std::string(source));
    auto token = std::find(tokens.begin(), tokens.end(), "(");
    if (token == tokens.end()) return false;
    unsigned depth = 1;
    size_t arguments = 1;
    bool hasInput = false;
    for (++token; token != tokens.end(); ++token) {
        if (depth == 1) {
            if (*token == ")") return hasInput && arguments == count && token + 1 == tokens.end();
            if (*token == ",") {
                if (!hasInput) return false;
                ++arguments;
                hasInput = false;
                continue;
            }
            hasInput = true;
        }
        if (*token == "(") ++depth;
        else if (*token == ")") --depth;
    }
    return false;
}

static bool settingProjectionAliasToken(std::string_view token) {
    if (token.size() >= 2 && token.front() == '"' && token.back() == '"') return true;
    if (token.empty()) return false;
    const auto first = static_cast<unsigned char>(token.front());
    return (std::isalpha(first) || first == '_' || first >= 0x80) &&
           std::all_of(token.begin() + 1, token.end(), sqlIdentifierContinuation);
}

std::optional<SessionSettingProjection> findSessionSettingProjection(
        const Stmt* statement, std::string_view sql) {
    const auto* select = dynamic_cast<const SelectStmt*>(statement);
    if (!select || select->command != SqlCommand::Select || select->selectList.size() != 1 ||
        select->fromClause || select->whereClause || select->having || !select->ctes.empty() ||
        select->setOp != SetOp::None || select->setOpLhs || select->setOpRhs ||
        !select->valuesRows.empty() || !select->groupBy.empty() || !select->groupByElems.empty() ||
        select->distinct || !select->distinctOn.empty() || !select->orderBy.empty() ||
        !select->locking.empty() || !select->windowDefs.empty() || select->hasRowCountClause ||
        select->limit || select->offset || select->limitExpr || select->offsetExpr ||
        select->signedLimitCount || select->signedOffsetCount || select->signedFetchCount ||
        select->fetchFirst || select->withTies) return std::nullopt;

    const auto& item = select->selectList.front();
    const auto* call = dynamic_cast<const FunctionCallExpr*>(item.expr.get());
    CatalogManager::QualifiedName name;
    if (!call || call->preparedSubquery || call->schema.empty() ||
        !CatalogManager::parseQualifiedName(call->schema + "." + call->funcName, name, true) ||
        name.schema != "pg_catalog" || !isSessionSettingFunction(name.name) ||
        call->sqlValue != FunctionCallExpr::SqlValue::None || call->setReturning || call->hasOver ||
        call->distinct || call->filter || !call->orderBy.empty() || !call->aggregateOrderKeys.empty() ||
        !call->namedArgs.empty()) return std::nullopt;
    const bool write = name.name == "set_config";
    // The legacy expression parser can leave a bare comma as an argument
    // node. It represents an empty input position, never an expression.
    const bool emptyArgument = std::any_of(call->args.begin(), call->args.end(), [&](const auto& input) {
        const auto* column = dynamic_cast<const ColumnRefExpr*>(input.get());
        // A quoted column named "," is a real expression; only the single
        // unquoted separator byte denotes an empty argument.
        return column && column->column == "," && column->sourceBegin < sql.size() &&
               column->sourceEnd == column->sourceBegin + 1 && sql[column->sourceBegin] == ',';
    });
    if (!emptyArgument) {
        if (!sessionSettingArity(write, call->args.size())) return std::nullopt;
        for (size_t i = 0; i < call->args.size(); ++i) {
            const auto* input = call->args[i].get();
            if (!dynamic_cast<const ParameterExpr*>(input) &&
                !settingProjectionLiteral(input, sessionSettingBooleanInput(write, i))) return std::nullopt;
        }
    }

    // Preserve the whole SELECT envelope. A parser that recognized the
    // call but left a tail may not turn an invalid query into an assignment.
    if (call->sourceBegin > sql.size() || item.sourceExpressionEnd > sql.size() ||
        item.sourceExpressionEnd <= call->sourceBegin) return std::nullopt;
    const auto prefix = SQLParser::tokenize(std::string(sql.substr(0, call->sourceBegin)));
    if (prefix.size() != 1 || SQLParser::toLower(prefix.front()) != "select") return std::nullopt;
    auto tail = SQLParser::tokenize(std::string(sql.substr(item.sourceExpressionEnd)));
    if (!tail.empty() && tail.back() == ";") tail.pop_back();
    const auto arguments = sql.substr(call->sourceBegin, item.sourceExpressionEnd - call->sourceBegin);
    bool syntaxError = emptyArgument || !settingProjectionArgumentsComplete(arguments, call->args.size());
    std::string column = name.name;
    if (tail.size() == 1 && SQLParser::toLower(tail.front()) == "as") {
        // The parser can record a trailing semicolon as the alias after AS.
        syntaxError = true;
    } else if (!item.alias.empty()) {
        if (tail.size() == 2 && SQLParser::toLower(tail.front()) == "as") tail.erase(tail.begin());
        if (tail.size() != 1) return std::nullopt;
        CatalogManager::QualifiedName alias;
        if (!settingProjectionAliasToken(tail.front()) ||
            !CatalogManager::parseQualifiedName(tail.front(), alias, true) || !alias.schema.empty())
            syntaxError = true;
        else
            column = std::move(alias.name);
    } else if (!tail.empty()) {
        return std::nullopt;
    }
    return SessionSettingProjection{call, std::move(column), write, syntaxError};
}

static bool parseArrayElements(const std::string&, std::vector<std::string>&);
static std::string arrayElemUnquote(const std::string&);
static float parseRealCastValue(const ExprValue& value);
static double parseDoubleCastValue(const ExprValue& value);
template <typename Floating>
static std::string formatFloatingCastValue(Floating value);

// ============================================================================
// ExprValue helpers
// ============================================================================

static std::string toLower(std::string s) {
    for (char& c : s) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    return s;
}

static bool isFixedFloat8ScalarName(const std::string& name) {
    static const std::set<std::string> names={
        "sin","cos","tan","asin","acos","atan","sinh","cosh","tanh",
        "asinh","acosh","atanh","degrees","radians","cot","cbrt","atan2","pi"};
    return isDegreeTrigScalarName(name) || names.count(name)!=0;
}

static bool isDeclaredStringTransform(const std::string& name) {
    return name == "upper" || name == "lower" || name == "initcap" || name == "length" || name == "replace" ||
           name == "left" || name == "right" || name == "repeat" || name == "reverse" ||
           name == "split_part" || name == "translate";
}

static bool isCoreOverloadedScalarName(const std::string& name) {
    return name=="text" || name=="exp" || name=="ln" || name=="log" || name=="log10" || name=="sqrt" || name=="abs" || isDeclaredStringTransform(name) || isNumericScaleScalarName(name) || name=="gcd" || name=="lcm" || name=="factorial" || name=="date_bin" || name=="date_trunc" ||
           name=="extract" || name=="date_part";
}

static bool isIntegralRoundingScalarName(const std::string& name) {
    return name=="ceil" || name=="ceiling" || name=="floor";
}

static bool isStringLengthScalarName(const std::string& name) {
    return name=="char_length" || name=="character_length" ||
           name=="octet_length" || name=="bit_length";
}

static bool isCharacterCodeScalarName(const std::string& name) {
    return name == "ascii" || name == "chr";
}

static int compareTextWithCollation(const std::string& left,
                                    const std::string& right,
                                    const std::string& requested,
                                    bool usesSystemLocale,
                                    bool equalityOnly) {
    // Deterministic comparison breaks collation ties with the original bytes.
    // A caller asking only about equality can skip the locale sort comparison.
    // Explicit system locales still validate availability when reached.
    if (equalityOnly && !usesSystemLocale && requested != "nocase")
        return left == right ? 0 : 1;
    const std::string effective = requested.empty()
        ? "en_US.utf8" : requested;
    const int compared = usesSystemLocale ? collation::compareLocale(left, right, effective)
                                          : collation::compare(left, right, effective);
    if (effective == "nocase") return compared;
    // PostgreSQL's deterministic libc collation distinguishes byte-distinct
    // strings even when the locale reports equal collation weights.
    return compared == 0 ? left.compare(right) : compared;
}

static bool isCollatableExprType(const std::string& typeName) {
    const std::string type = toLower(typeName);
    if (type.size() >= 2 && type.compare(type.size()-2,2,"[]") == 0)
        return isCollatableExprType(type.substr(0,type.size()-2));
    return type == "text" || type == "pg_catalog.text" || type == "unknown" || type == "varchar" ||
           type == "character varying" || type == "char" ||
           type == "character" || type == "bpchar" || type == "name";
}

static bool isCollatableCastTarget(std::string typeName) {
    typeName = toLower(std::move(typeName));
    const size_t modifier = typeName.find('(');
    if (modifier != std::string::npos) typeName.resize(modifier);
    while (!typeName.empty() &&
           std::isspace(static_cast<unsigned char>(typeName.back())))
        typeName.pop_back();
    return isCollatableExprType(typeName);
}

static bool isTextResultBuiltin(const std::string& name) {
    static const std::set<std::string> textBuiltins = {
        "lower", "upper", "substring", "substr", "ltrim", "rtrim",
        "btrim", "replace", "left", "right", "repeat", "reverse",
        "concat", "concat_ws", "initcap", "translate", "overlay",
        "lpad", "rpad", "split_part", "trim"
    };
    return textBuiltins.count(name) != 0;
}

static std::string mergeExplicitCollations(const std::string& left,
                                           const std::string& right) {
    const std::string a = collation::normalizeName(left);
    const std::string b = collation::normalizeName(right);
    if (!a.empty() && !b.empty() && a != b)
        throw DbError("42P21", "collation mismatch between explicit collations");
    return a.empty() ? b : a;
}

static ExpressionCollation mergeResolvedCollations(const ExpressionCollation& left,
                                                   const ExpressionCollation& right) {
    if (!left.identity.empty() && !right.identity.empty() && left.identity != right.identity)
        throw DbError("42P21", "collation mismatch between explicit collations");
    return left.identity.empty() ? right : left;
}

static void applyResultCollation(ExprValue& result, const ExpressionCollation& collation) {
    if (collation.comparisonName.empty()) return;
    result.collation = collation.comparisonName;
    result.collationUsesSystemLocale = collation.usesSystemLocale;
}

// CASE and COALESCE choose a value lazily, but PostgreSQL resolves their
// result collation from every result arm before executing any arm.  Inspect
// only the result-bearing AST nodes here; evaluating an unused arm would
// violate their short-circuit and side-effect behavior.
static ExpressionCollation resolvedExplicitResultCollation(const Expr* expression,
                                           bool validateName = true) {
    if (!expression) return {};
    switch (expression->type) {
        case ExprType::UnaryOp: {
            const auto* unary = static_cast<const UnaryOpExpr*>(expression);
            if (toLower(unary->op).rfind("collate ", 0) == 0) {
                if (unary->collationBinding) return *unary->collationBinding;
                const auto spelling = unary->op.substr(8);
                CatalogManager::QualifiedName reference;
                if (!CatalogManager::parseQualifiedName(spelling, reference, true))
                    return {};
                const bool builtinNamespace = reference.schema.empty() || reference.schema == "pg_catalog";
                const auto name = builtinNamespace && collation::isValid(reference.name)
                    ? collation::normalizeName(reference.name) : spelling;
                if (validateName && !collation::isValid(name))
                    throw DbError("42704", "collation does not exist: " + name);
                return {name, name, false};
            }
            return {};
        }
        case ExprType::CastExpr: {
            const auto* cast = static_cast<const CastExpr*>(expression);
            std::string target=cast->typeName;
            if(target.size()>=2 && target.compare(target.size()-2,2,"[]")==0)target.resize(target.size()-2);
            return isCollatableCastTarget(target)
                ? resolvedExplicitResultCollation(cast->operand.get(), validateName)
                : ExpressionCollation{};
        }
        case ExprType::ArrayExpr: {
            ExpressionCollation result;
            for(const auto& item:static_cast<const ArrayExpr*>(expression)->elements)
                result=mergeResolvedCollations(result,resolvedExplicitResultCollation(item.get(),validateName));
            return result;
        }
        case ExprType::Literal: {
            // A SQL sublink carries its actual prepared child, not a scalar
            // datum or a token whose spelling can supply a collation.
            const auto* select=dynamic_cast<const SelectStmt*>(expression->preparedSubquery.get());
            if(!select || select->selectList.size()!=1)return {};
            return resolvedExplicitResultCollation(select->selectList.front().expr.get(),validateName);
        }
        case ExprType::BinaryOp: {
            const auto* binary = static_cast<const BinaryOpExpr*>(expression);
            if (binary->op == "||")
                return mergeResolvedCollations(
                    resolvedExplicitResultCollation(binary->left.get(), validateName),
                    resolvedExplicitResultCollation(binary->right.get(), validateName));
            if (binary->op == "::") {
                const auto* target = binary->right &&
                    binary->right->type == ExprType::Literal
                    ? static_cast<const LiteralExpr*>(binary->right.get())
                    : nullptr;
                return target && isCollatableCastTarget(target->value)
                    ? resolvedExplicitResultCollation(binary->left.get(), validateName)
                    : ExpressionCollation{};
            }
            return {};
        }
        case ExprType::CaseExpr: {
            const auto* conditional = static_cast<const CaseExpr*>(expression);
            ExpressionCollation result;
            for (const auto& arm : conditional->whenClauses)
                result = mergeResolvedCollations(
                    result, resolvedExplicitResultCollation(arm.second.get(),
                                                    validateName));
            return mergeResolvedCollations(
                result, resolvedExplicitResultCollation(
                    conditional->elseExpr.get(), validateName));
        }
        case ExprType::FunctionCall: {
            const auto* function = static_cast<const FunctionCallExpr*>(expression);
            const std::string name = toLower(function->funcName);
            if (name != "coalesce" && name != "nullif" && name != "greatest" &&
                name != "least" &&
                !((function->schema.empty() ||
                   toLower(function->schema) == "pg_catalog") &&
                  isTextResultBuiltin(name))) return {};
            ExpressionCollation result;
            for (const auto& argument : function->args)
                result = mergeResolvedCollations(
                    result, resolvedExplicitResultCollation(argument.get(),
                                                    validateName));
            return result;
        }
        default:
            return {};
    }
}

static std::string explicitResultCollation(const Expr* expression) {
    return resolvedExplicitResultCollation(expression).comparisonName;
}

std::string ExprEvaluator::analyzeExplicitResultCollation(const Expr* expr) {
    // The storage layer resolves built-in and user-defined collation names
    // against the current database after this syntax-only conflict analysis.
    return explicitCollationOf(expr).comparisonName;
}

ExpressionCollation ExprEvaluator::explicitCollationOf(const Expr* expr) {
    return resolvedExplicitResultCollation(expr, false);
}

void ExprEvaluator::bindExplicitCollation(UnaryOpExpr& expr, const std::string& type,
        const ExpressionCollationLookup& lookup) {
    if (!isCollatableExprType(type))
        throw DbError("42804", "collations are not supported by type " + type);
    if (!expr.collationBinding) expr.collationBinding = lookup(expr.op.substr(8));
}

void ExprEvaluator::bindComparisonCollation(BinaryOpExpr& expr, const std::string& leftType,
                                            const std::string& rightType) {
    const auto selected = mergeResolvedCollations(
        resolvedExplicitResultCollation(expr.left.get(), false),
        resolvedExplicitResultCollation(expr.right.get(), false));
    if (selected.identity.empty() || common_type_detail::array(leftType) ||
        common_type_detail::array(rightType)) return;

    const std::string op = toLower(expr.op);
    if (!expr.comparison)
        expr.comparison = resolveComparison(
            op == "is distinct from" || op == "is not distinct from" ? "=" : op,
            leftType, rightType);
    expr.comparison->collation = selected.comparisonName;
    expr.comparison->collationUsesSystemLocale = selected.usesSystemLocale;
}

CollationDerivation CollationDerivation::asInput() const {
    if (strength != Strength::Explicit) return *this;
    if (collation.identity == "pg_catalog.default") return {};
    return {Strength::Implicit, collation};
}

CollationDerivation CollationDerivation::merge(CollationDerivation left, CollationDerivation right) {
    if (left.strength == Strength::Explicit || right.strength == Strength::Explicit) {
        if (left.strength == Strength::Explicit && right.strength == Strength::Explicit &&
            left.collation.identity != right.collation.identity)
            throw DbError("42P21", "collation mismatch between explicit collations");
        return left.strength == Strength::Explicit ? std::move(left) : std::move(right);
    }
    if (left.strength == Strength::Conflict || right.strength == Strength::Conflict)
        return {Strength::Conflict, {}};
    if (left.strength == Strength::Default) return right;
    if (right.strength == Strength::Default) return left;
    if (left.collation.identity != right.collation.identity)
        return {Strength::Conflict, {}};
    return left;
}

static CollationDerivation deriveExpressionCollation(Expr* expression,
        const std::function<CollationDerivation(const Expr*)>& source, bool annotatePredicates) {
    using Derived = CollationDerivation;
    using Strength = Derived::Strength;
    const auto merge = Derived::merge;
    const auto binding = [](const Derived& value) {
        return PredicateCollationBinding{value.collation, value.strength == Strength::Conflict};
    };
    const auto annotate = [&](auto& node, const Derived& value) {
        if (annotatePredicates && value.strength != Strength::Default)
            node.predicateCollation = std::make_unique<PredicateCollationBinding>(binding(value));
    };
    std::function<Derived(Expr*)> visit;
    visit = [&](Expr* node) -> Derived {
        if (!node) return {};
        if (node->preparedSubquery || node->type == ExprType::ColumnRef) return source(node);
        if (auto* unary = dynamic_cast<UnaryOpExpr*>(node)) {
            auto child = visit(unary->operand.get());
            if (toLower(unary->op).rfind("collate ", 0) == 0 && unary->collationBinding)
                return {Strength::Explicit, *unary->collationBinding};
            return {};
        }
        if (auto* cast = dynamic_cast<CastExpr*>(node)) {
            auto child = visit(cast->operand.get());
            return isCollatableCastTarget(cast->typeName) ? child : Derived{};
        }
        if (auto* binary = dynamic_cast<BinaryOpExpr*>(node)) {
            const auto left = visit(binary->left.get());
            const auto op = toLower(binary->op);
            if ((op == "in" || op == "not in") && binary->right &&
                dynamic_cast<RowExpr*>(binary->right.get())) {
                auto* list = static_cast<RowExpr*>(binary->right.get());
                if (annotatePredicates) {
                    binary->predicateListCollations.clear();
                    for (auto& member : list->elements)
                        binary->predicateListCollations.push_back(binding(merge(left, visit(member.get()))));
                }
                return {};
            }
            const auto right = visit(binary->right.get());
            if (op == "::") {
                const auto* target = dynamic_cast<const LiteralExpr*>(binary->right.get());
                return target && isCollatableCastTarget(target->value) ? left : Derived{};
            }
            if (op == "||") {
                const auto merged = merge(left, right);
                annotate(*binary, merged);
                return merged;
            }
            static const std::set<std::string> comparisons = {
                "=", "<>", "!=", "<", ">", "<=", ">=", "is distinct from",
                "is not distinct from", "like", "not like", "ilike", "not ilike",
                "similar to", "not similar to", "~", "~*", "!~", "!~*"};
            if (annotatePredicates && comparisons.count(op)) annotate(*binary, merge(left, right));
            return {};
        }
        if (auto* conditional = dynamic_cast<CaseExpr*>(node)) {
            auto switchCollation = visit(conditional->switchExpr.get());
            // The switch value is materialized once. Each WHEN sees that
            // value's rule as a declaration; an explicit WHEN can override it.
            if (switchCollation.strength == Strength::Explicit)
                switchCollation = switchCollation.collation.identity == "pg_catalog.default"
                    ? Derived{} : Derived{Strength::Implicit, std::move(switchCollation.collation)};
            if (annotatePredicates) conditional->simplePredicateCollations.clear();
            Derived result;
            for (auto& arm : conditional->whenClauses) {
                const auto condition = visit(arm.first.get());
                if (annotatePredicates && conditional->switchExpr)
                    conditional->simplePredicateCollations.push_back(
                        binding(merge(switchCollation, condition)));
                result = merge(result, visit(arm.second.get()));
            }
            return merge(result, visit(conditional->elseExpr.get()));
        }
        if (auto* call = dynamic_cast<FunctionCallExpr*>(node)) {
            std::vector<Derived> args;
            for (auto& arg : call->args) args.push_back(visit(arg.get()));
            for (auto& arg : call->namedArgs) visit(arg.value.get());
            visit(call->filter.get());
            const auto name = toLower(call->funcName);
            const bool between = betweenSyntax(*call).has_value();
            const bool pair = name == "nullif" || name == "like escape" ||
                name == "not like escape" || name == "ilike escape" ||
                name == "not ilike escape" || name == "similar to escape" ||
                name == "not similar to escape";
            if (annotatePredicates && (between || pair) && args.size() >= 2) {
                call->predicateArgumentCollations.resize(args.size());
                for (size_t i = 1; i < args.size(); ++i) {
                    const size_t lhs = between && i == 2 && args.size() == 4 ? 3 : 0;
                    call->predicateArgumentCollations[i] = binding(merge(args[lhs], args[i]));
                }
            }
            if (name == "coalesce" || name == "nullif" || name == "greatest" ||
                name == "least" || ((call->schema.empty() || toLower(call->schema) == "pg_catalog") &&
                    isTextResultBuiltin(name))) {
                Derived result;
                for (auto& arg : args) result = merge(result, arg);
                annotate(*call, result);
                return result;
            }
            return {};
        }
        if (auto* array = dynamic_cast<ArrayExpr*>(node); array && !annotatePredicates) {
            Derived result;
            for (auto& item : array->elements) result = merge(result, visit(item.get()));
            return result;
        }
        if (auto* row = dynamic_cast<RowExpr*>(node))
            for (auto& item : row->elements) visit(item.get());
        return {};
    };
    return visit(expression);
}

CollationDerivation ExprEvaluator::deriveResultCollation(Expr* expression,
        const std::function<CollationDerivation(const Expr*)>& source) {
    return deriveExpressionCollation(expression, source, false);
}

// Logical expressions need the same derivation, plus the rule on each
// consuming operation for later evaluation.
void ExprEvaluator::bindPredicateCollations(Expr* expression,
        const std::function<ExpressionCollation(const ColumnRefExpr&)>& declaration) {
    deriveExpressionCollation(expression, [&](const Expr* node) -> CollationDerivation {
        const auto* column = dynamic_cast<const ColumnRefExpr*>(node);
        if (!column || column->preparedSubquery) return {};
        auto collation = declaration(*column);
        if (collation.identity.empty()) return {};
        return {CollationDerivation::Strength::Implicit, std::move(collation)};
    }, true);
}

bool ExprEvaluator::isCollatableType(const std::string& type) {
    return isCollatableExprType(type);
}

static void applyPredicateCollation(const PredicateCollationBinding& binding,
                                    ExprValue& left, ExprValue& right) {
    if (left.isNull || right.isNull) return;
    if (binding.indeterminate)
        throw DbError("42P22", "could not determine which collation to use for string comparison");
    applyResultCollation(left, binding.selected);
    applyResultCollation(right, binding.selected);
}

// The native API has no command boundary. There it retains the evaluator's
// constructor-time UTC snapshot and second precision. A live SQL command
// instead owns the two stable instants, independent of evaluator lifetimes.
static ExprValue sqlClockValue(FunctionCallExpr::SqlValue kind, std::time_t fallback,
                               std::string_view name, int precision) {
    using Kind = FunctionCallExpr::SqlValue;
    const auto* session = currentSession();
    const auto* clock = session && session->sqlClock.statement ? &session->sqlClock : nullptr;
    int64_t micros;
    if (!clock) {
        micros = int64_t(name == "clock_timestamp" ? std::time(nullptr) : fallback) * 1000000;
    } else if (name == "clock_timestamp") {
        micros = SqlClock::now();
    } else {
        micros = name == "statement_timestamp" ? clock->statement : clock->transaction;
    }
    using namespace temporal_storage_detail;
    static const int64_t epoch = Date(1970,1,1).convert() * 86400LL;
    // Resolve the zone at the original instant. Local clocks round *after*
    // conversion, even when the rounded value crosses a DST transition.
    int offset = 0;
    if (clock && kind != Kind::CurrentTimestamp) {
        const auto named = ianaTimezoneOffsetMinutes(session->timeZone, epoch + micros / MicrosPerSecond);
        offset = named.value_or(session->timezoneOffsetMinutes);
    }
    const auto local = micros + int64_t(offset) * 60 * MicrosPerSecond;
    precision = std::clamp(precision, 0, 6);
    if (kind == Kind::CurrentTime || kind == Kind::LocalTime) {
        // Rounding a time just before midnight may produce 24:00:00.
        auto withinDay = local % MicrosPerDay;
        if (withinDay < 0) withinDay += MicrosPerDay;
        const auto time = roundTimeMicros(withinDay, precision);
        if (!time) throw DbError("22008", "time out of range");
        if (kind == Kind::CurrentTime) return ExprValue("timetz", formatZonedClock({*time, -offset * 60}));
        return ExprValue("time", formatTimeMicros(*time));
    }
    const auto timestamp = roundTimestampMicros(
        local - (postgresEpochSeconds() - epoch) * MicrosPerSecond, precision);
    if (!timestamp) throw DbError("22008", "timestamp out of range");
    if (kind == Kind::CurrentDate) return ExprValue("date", formatTimestampMicros(*timestamp).substr(0,10));
    if (kind == Kind::LocalTimestamp) return ExprValue("timestamp", formatTimestampMicros(*timestamp));
    if (kind == Kind::CurrentTimestamp) return ExprValue("timestamptz", formatTimestampMicros(*timestamp,true));
    throw DbError("XX000", "unknown SQL clock");
}

// Exact decimal types (PG rounds these half-up); float types take the
// double path (PG rounds them half-to-even).
static bool isNumericTypeName(const std::string& s) {
    std::string t = toLower(s);
    return t == "numeric" || t == "decimal" || t == "integer" ||
           t == "int" || t == "bigint" || t == "smallint";
}

static bool isIntegerTypeName(const std::string& s) {
    const std::string type = toLower(s);
    return type == "integer" || type == "int" || type == "int2" ||
           type == "int4" || type == "int8" || type == "bigint" ||
           type == "smallint";
}

static std::optional<Numeric> tryParseNumeric(const std::string& s) {
    try {
        return Numeric(s);
    } catch (...) {
        return std::nullopt;
    }
}

static Numeric numericTruncatedQuotient(const Numeric& dividend,
                                        const Numeric& divisor) {
    return dividend.truncDivide(divisor);
}

static std::optional<Money> tryParseMoney(const std::string& value,
                                          bool decimalInput = false) {
    Money money;
    const std::string locale = StorageEngine::getMoneyLocale();
    const bool parsed = decimalInput
        ? Money::parseDecimal(value, money, locale)
        : Money::parse(value, money, locale);
    if (!parsed) return std::nullopt;
    return money;
}

static std::optional<UuidValue> tryParseUuid(const std::string& value) {
    UuidValue uuid;
    if (!UuidValue::parse(value, uuid)) return std::nullopt;
    return uuid;
}

static bool isCanonicalByteaType(const std::string& typeName) {
    const std::string type = toLower(typeName);
    return type == "bytea" || type == "blob";
}

static ByteaValue parseByteaOrThrow(const ExprValue& value) {
    ByteaValue bytes;
    if (!ByteaValue::parse(value.value, bytes)) {
        throw std::runtime_error(
            "invalid input syntax for type bytea (SQLSTATE 22P02)");
    }
    return bytes;
}

static BuiltinEncoding parseEncodingOrThrow(const ExprValue& value) {
    BuiltinEncoding encoding = BuiltinEncoding::Utf8;
    if (!parseBuiltinEncoding(value.value, encoding)) {
        throw std::runtime_error(
            "invalid encoding name: \"" + value.value +
            "\" (SQLSTATE 22023)");
    }
    return encoding;
}

static std::string convertEncodingOrThrow(const std::string& input,
                                          BuiltinEncoding source,
                                          BuiltinEncoding destination,
                                          size_t* characterCount = nullptr) {
    std::string output;
    if (!convertBuiltinEncoding(
            input, source, destination, output, characterCount)) {
        throw std::runtime_error(
            "character not in repertoire or invalid byte sequence "
            "(SQLSTATE 22021)");
    }
    return output;
}

template <size_t Size>
static ExprValue byteaDigestValue(const std::array<uint8_t, Size>& digest) {
    return ExprValue(
        "bytea",
        ByteaValue::fromBytes(std::string(
            reinterpret_cast<const char*>(digest.data()),
            digest.size())).toString(),
        false);
}

static std::string normalizeDecimalMagnitude(std::string value) {
    const size_t first = value.find_first_not_of('0');
    if (first == std::string::npos) return "0";
    value.erase(0, first);
    return value;
}

static int compareDecimalMagnitudes(const std::string& left,
                                    const std::string& right) {
    if (left.size() != right.size())
        return left.size() < right.size() ? -1 : 1;
    if (left == right) return 0;
    return left < right ? -1 : 1;
}

static std::string addDecimalMagnitudes(const std::string& left,
                                        const std::string& right) {
    std::string result(std::max(left.size(), right.size()) + 1, '0');
    size_t a = left.size(), b = right.size(), out = result.size();
    int carry = 0;
    while (out > 0) {
        const int sum = carry + (a ? left[--a] - '0' : 0) +
                                (b ? right[--b] - '0' : 0);
        result[--out] = static_cast<char>('0' + sum % 10);
        carry = sum / 10;
    }
    return normalizeDecimalMagnitude(std::move(result));
}

// Subtract two normalized unsigned decimal integers, with left >= right.
static std::string subtractDecimalMagnitudes(const std::string& left,
                                             const std::string& right) {
    std::string result(left.size(), '0');
    int borrow = 0;
    size_t rightIndex = right.size();
    for (size_t i = left.size(); i > 0; --i) {
        int digit = left[i - 1] - '0' - borrow;
        const int subtrahend = rightIndex > 0
            ? right[--rightIndex] - '0' : 0;
        if (digit < subtrahend) {
            digit += 10;
            borrow = 1;
        } else {
            borrow = 0;
        }
        result[i - 1] = static_cast<char>('0' + digit - subtrahend);
    }
    return normalizeDecimalMagnitude(std::move(result));
}

static std::pair<std::string, std::string> divideDecimalMagnitudes(
    const std::string& dividend, const std::string& divisor) {
    std::string quotient;
    quotient.reserve(dividend.size());
    std::string remainder = "0";
    for (char digit : dividend) {
        if (remainder == "0") remainder.assign(1, digit);
        else remainder.push_back(digit);
        remainder = normalizeDecimalMagnitude(std::move(remainder));

        int quotientDigit = 0;
        while (compareDecimalMagnitudes(remainder, divisor) >= 0) {
            remainder = subtractDecimalMagnitudes(remainder, divisor);
            ++quotientDigit;
        }
        quotient.push_back(static_cast<char>('0' + quotientDigit));
    }
    return {normalizeDecimalMagnitude(std::move(quotient)), remainder};
}

static std::string gcdDecimalMagnitudes(std::string left,
                                        std::string right) {
    while (right != "0") {
        std::string remainder =
            divideDecimalMagnitudes(left, right).second;
        left = std::move(right);
        right = std::move(remainder);
    }
    return left;
}

static std::string multiplyDecimalMagnitudes(const std::string& left,
                                             const std::string& right) {
    if (left == "0" || right == "0") return "0";
    std::vector<int> digits(left.size() + right.size(), 0);
    for (size_t i = left.size(); i > 0; --i) {
        for (size_t j = right.size(); j > 0; --j) {
            digits[i + j - 1] +=
                (left[i - 1] - '0') * (right[j - 1] - '0');
        }
    }
    for (size_t i = digits.size(); i > 1; --i) {
        digits[i - 2] += digits[i - 1] / 10;
        digits[i - 1] %= 10;
    }
    std::string result;
    result.reserve(digits.size());
    for (int digit : digits)
        result.push_back(static_cast<char>('0' + digit));
    return normalizeDecimalMagnitude(std::move(result));
}

static int numericTextScale(const std::string& input,
                            const Numeric& parsed) {
    if (parsed.sign() != 0) return parsed.scale();

    size_t begin = 0;
    while (begin < input.size() &&
           std::isspace(static_cast<unsigned char>(input[begin]))) {
        ++begin;
    }
    size_t end = input.size();
    while (end > begin &&
           std::isspace(static_cast<unsigned char>(input[end - 1]))) {
        --end;
    }
    const size_t exponentPosition = input.find_first_of("eE", begin);
    const size_t mantissaEnd = exponentPosition == std::string::npos ||
            exponentPosition >= end
        ? end : exponentPosition;
    const size_t decimalPoint = input.find('.', begin);
    int64_t fractionalDigits = 0;
    if (decimalPoint != std::string::npos && decimalPoint < mantissaEnd) {
        fractionalDigits = static_cast<int64_t>(
            mantissaEnd - decimalPoint - 1);
    }
    int64_t exponent = 0;
    if (exponentPosition != std::string::npos &&
        exponentPosition + 1 < end) {
        try {
            exponent = std::stoll(input.substr(
                exponentPosition + 1, end - exponentPosition - 1));
        } catch (...) {
            return parsed.scale();
        }
    }
    const int64_t scale = std::max<int64_t>(0, fractionalDigits - exponent);
    return static_cast<int>(std::min<int64_t>(scale, Numeric::kMaxPrecision));
}

static std::string numericMagnitudeAtScale(const Numeric& value,
                                           int targetScale) {
    std::string text = value.toString();
    if (!text.empty() && (text.front() == '-' || text.front() == '+'))
        text.erase(text.begin());
    text.erase(std::remove(text.begin(), text.end(), '.'), text.end());
    text = normalizeDecimalMagnitude(std::move(text));
    if (text != "0" && targetScale > value.scale())
        text.append(static_cast<size_t>(targetScale - value.scale()), '0');
    return text;
}

static std::string formatScaledDecimalMagnitude(std::string digits,
                                                int scale) {
    digits = normalizeDecimalMagnitude(std::move(digits));
    if (scale <= 0) return digits;
    const size_t fractionalDigits = static_cast<size_t>(scale);
    if (digits.size() <= fractionalDigits) {
        return "0." + std::string(fractionalDigits - digits.size(), '0') +
               digits;
    }
    digits.insert(digits.size() - fractionalDigits, 1, '.');
    return digits;
}

bool ExprValue::asBool() const {
    if (isNull) return false;
    const auto parsed = parsePostgresBoolean(value);
    return parsed.value_or(false);
}

int64_t ExprValue::asInt() const {
    if (isNull || value.empty()) return 0;
    try {
        size_t pos = 0;
        return std::stoll(value, &pos);
    } catch (...) {
        return 0;
    }
}

double ExprValue::asDouble() const {
    if (isNull || value.empty()) return 0.0;
    try {
        return std::stod(value);
    } catch (const std::out_of_range&) {
        // stod also reports ERANGE for representable subnormal values.
        // Preserve the existing prefix parser and zero fallback, but retain
        // finite nonzero results instead of silently discarding their value.
        char* end = nullptr;
        const double parsed = std::strtod(value.c_str(), &end);
        return end != value.c_str() && std::isfinite(parsed) && parsed != 0.0
            ? parsed : 0.0;
    } catch (...) {
        return 0.0;
    }
}

// Computational consumers must read a REAL's physical float4 value before
// promotion. Keep the public, permissive asDouble() API unchanged for callers.
static double scalarDoubleArgument(const ExprValue& value) {
    if (!value.isNull && ExprHelper::canonicalResultTypeName(value.typeName) == "real")
        return static_cast<double>(parseRealCastValue(value));
    return value.asDouble();
}

// ============================================================================
// RowContext
// ============================================================================

std::string RowContext::normalize(const std::string& s) {
    return toLower(s);
}

std::optional<ExprValue> RowContext::get(const std::string& name) const {
    auto it = values_.find(normalize(name));
    if (it != values_.end()) return it->second;
    return std::nullopt;
}

const ExprValue& RowContext::parameter(size_t slot) const {
    if (slot >= parameters_.size())
        throw DbError("42P02", "there is no parameter $" + std::to_string(slot + 1));
    return parameters_[slot];
}

const ExprValue& RowContext::boundColumn(size_t sourceOrdinal, size_t columnOrdinal) const {
    const auto* found = findBoundColumn(sourceOrdinal, columnOrdinal);
    if (!found) throw DbError("XX000", "prepared source column has no runtime cell");
    return *found;
}

const ExprValue* RowContext::findBoundColumn(size_t sourceOrdinal, size_t columnOrdinal) const {
    const auto found = boundColumns_.find({sourceOrdinal, columnOrdinal});
    return found == boundColumns_.end() ? nullptr : &found->second;
}


struct ExprEvaluator::GeneratedEvaluationState {
    // No RowContext, value, parameter, query, provider or frame is retained.
    std::map<GeneratedReadPtr,std::shared_ptr<Expr>> expressions;
};

void RowContext::setGeneratedBound(size_t source,size_t column,GeneratedReadPtr read,bool present) {
    if(!read || !read->program || read->named || read->sourceOrdinal!=source ||
       column>=read->program->inputs.size() ||
       read->program->inputs[column].dataName!=read->program->target.dataName)
        throw DbError("XX000","generated source attachment changed its actual occurrence/attribute");
    auto state=attachedInputs_?std::make_shared<RowInputState>(*attachedInputs_):std::make_shared<RowInputState>();
    state->projected.erase(source);
    state->bound[{source,column}]={std::move(read),present};
    // Omitted virtual input is not a fabricated SQL NULL/empty scalar cell.
    boundColumns_.erase({source,column});attachedInputs_=std::move(state);
}
void RowContext::setGeneratedNamed(const std::string& key,GeneratedReadPtr read,bool present) {
    auto state=attachedInputs_?std::make_shared<RowInputState>(*attachedInputs_):std::make_shared<RowInputState>();
    state->named[normalize(key)]={std::move(read),present};attachedInputs_=std::move(state);
}
const RowInputState::Input* RowContext::generatedBound(size_t source,size_t column) const {
    if(!attachedInputs_)return nullptr;
    const auto found=attachedInputs_->bound.find({source,column});
    return found==attachedInputs_->bound.end()?nullptr:&found->second;
}
const RowInputState::Input* RowContext::generatedNamed(const std::string& key) const {
    if(!attachedInputs_)return nullptr;
    const auto found=attachedInputs_->named.find(normalize(key));
    return found==attachedInputs_->named.end()?nullptr:&found->second;
}
const RowInputState::Projection* RowContext::projectedSource(size_t source) const {
    if (!attachedInputs_) return nullptr;
    const auto found = attachedInputs_->projected.find(source);
    return found == attachedInputs_->projected.end() ? nullptr : &found->second;
}
void RowContext::setProjectedSource(size_t source, RowInputState::Projection projection) {
    if (!projection.source || !projection.source->read || !projection.cells ||
        projection.cells->size() != projection.source->inputWidth)
        throw DbError("XX000", "projected source row differs from its input declaration");
    clearAttachedSource(source);
    for (auto i = boundColumns_.lower_bound({source,0});
         i != boundColumns_.end() && i->first.first == source;)
        i = boundColumns_.erase(i);
    auto state = attachedInputs_ ? std::make_shared<RowInputState>(*attachedInputs_) :
        std::make_shared<RowInputState>();
    state->projected.emplace(source, std::move(projection));
    attachedInputs_ = std::move(state);
}
void RowContext::clearAttachedSource(size_t ordinal) {
    if (!attachedInputs_) return;
    const auto first = attachedInputs_->bound.lower_bound({ordinal,0});
    if ((first == attachedInputs_->bound.end() || first->first.first != ordinal) &&
        !attachedInputs_->projected.count(ordinal)) return;
    auto state = std::make_shared<RowInputState>(*attachedInputs_);
    for (auto i = state->bound.lower_bound({ordinal,0});
         i != state->bound.end() && i->first.first == ordinal;)
        i = state->bound.erase(i);
    state->projected.erase(ordinal);
    attachedInputs_ = (state->bound.empty() && state->named.empty() && state->projected.empty()) ?
        nullptr : std::move(state);
}
void RowContext::copyGeneratedSource(const RowContext& source,size_t ordinal) {
    clearAttachedSource(ordinal);
    if(!source.attachedInputs_)return;
    for(const auto& item:source.attachedInputs_->bound)
        if(item.first.first==ordinal)setGeneratedBound(ordinal,item.first.second,item.second.read,item.second.present);
}

ExprPtr GeneratedColumnProgram::parseDefinition(const std::string& source) {
    return SQLParser::parseGeneratedDefinition(source);
}
static std::string sqlQuoteLiteral(const std::string& value);
static std::string generatedAssignmentDeclaration(const Column& column) {
    std::string target=column.domainName.empty()?column.dataType:column.domainName;
    if(column.domainName.empty()) {
        if(column.typeMod>=0 && (column.dataType=="numeric" || column.dataType=="interval")) {
            const auto modifiers=column.dataType=="numeric"?numeric_type_detail::unpack(column.typeMod):interval_type_detail::unpack(column.typeMod);
            if(!modifiers.empty()){target+='(';for(size_t i=0;i<modifiers.size();++i){if(i)target+=',';target+=modifiers[i];}target+=')';}
        } else if(character_column::varying(column))
            target = character_column::inputDeclaration(column);
        else if(column.dataType=="char" || column.dataType=="character" || column.dataType=="bpchar" ||
                  column.dataType=="bit" || column.dataType=="bit varying")
            target+='('+std::to_string(column.dsize)+')';
    }
    // A domain names its complete type, including an array base. Only a
    // plain array column needs a suffix added to the physical element name.
    if(column.isArray && column.domainName.empty())target+="[]";
    return target;
}

GeneratedRelationPtr makeGeneratedRelation(const TableSchema& table,const std::string& db,
    StorageEngine* engine,const std::vector<DatumTypePtr>& types,
    std::shared_ptr<const DatumMetadataContext> metadata,const std::string& schema,const std::string& sourceName) {
    bool any=false;for(size_t i=0;i<table.len();++i)any=any||table.cols[i].generatedKind=='v';
    if(!any)return {};
    std::vector<DatumTypePtr> declarations=types;
    if(declarations.empty()) {
        // A native caller may own a real physical schema before a catalog
        // output descriptor exists. Only intrinsic builtin declarations can
        // obtain builtin identity here; a domain/user declaration remains 0.
        struct Owner {CatalogManager::MetadataSnapshot snapshot;std::unique_ptr<DatumMetadataFactory> factory;};
        auto owner=std::make_shared<Owner>();owner->snapshot.types=CatalogManager::builtinTypeRows();
        owner->factory=std::make_unique<DatumMetadataFactory>(owner->snapshot);
        auto context=std::make_shared<DatumMetadataContext>();
        context->declaration=[owner](const std::string& name,uint32_t oid) {
            return owner->factory->declaration(name,oid?oid:mapBuiltinTypeNameToOid(name));
        };
        context->modifier=[owner](DatumTypePtr type,int32_t mod){return owner->factory->modifier(std::move(type),mod);};
        context->record=[owner](const std::vector<DatumTypePtr>& fields){return owner->factory->record(fields);};
        context->sourceColumns=true;
        for(size_t i=0;i<table.len();++i) {
            const auto& column=table.cols[i];DatumTypePtr type;
            if(column.domainName.empty()) {
                uint32_t oid=mapBuiltinTypeNameToOid(column.dataType);
                if(column.isArray && oid) {
                    uint32_t array=0;
                    for(const auto& candidate:owner->snapshot.types)if(candidate.oid==oid)array=candidate.typarray;
                    bool pair=false;for(const auto& candidate:owner->snapshot.types)if(candidate.oid==array && candidate.typelem==oid)pair=true;
                    oid=pair?array:0;
                }
                if(oid)type=owner->factory->modifier(owner->factory->type(oid),column.typeMod);
            }
            declarations.push_back(type);context->columns.emplace(column.dataName,type);
            if(column.generatedKind!='v')context->storedColumns.insert(column.dataName);
        }
        metadata=std::move(context);
    }
    auto relation=std::make_shared<GeneratedRelationDeclaration>();relation->relation=table.tablename;
    relation->columns.resize(table.len());
    for(size_t i=0;i<table.len();++i) {
        if(table.cols[i].generatedKind!='v')continue;
        auto program=std::make_shared<GeneratedColumnProgram>();program->target=table.cols[i];
        program->inputs.assign(table.cols.begin(),table.cols.end());program->inputTypes=declarations;
        if(i<declarations.size())program->resultType=declarations[i];
        program->database=db;program->engine=engine;program->metadata=metadata;
        program->sourceSchema=schema;program->sourceName=sourceName.empty()?table.tablename:sourceName;
        program->assignmentType=generatedAssignmentDeclaration(program->target);
        if(program->metadata && program->metadata->inputDeclaration) {
            try {
                const auto resolved=program->metadata->inputDeclaration(program->assignmentType);
                if(program->resultType && program->metadata->declaration) {
                    const auto identity=program->metadata->declaration(resolved,0);
                    if(!identity || identity->actualOid!=program->resultType->actualOid)
                        throw DbError("0A000","generated assignment declaration has no authoritative matching type identity");
                }
                program->assignmentType=resolved;
            } catch(const DbError& failure) {program->assignmentState=failure.sqlState();program->assignmentError=failure.message();}
        }
        try {program->expression=std::shared_ptr<const Expr>(GeneratedColumnProgram::parseDefinition(program->target.generatedExpr));}
        catch(const DbError& failure){program->syntaxState=failure.sqlState();program->syntaxError=failure.message();}
        relation->columns[i]=std::move(program);
    }
    return relation;
}
GeneratedReadPtr bindGeneratedColumn(std::shared_ptr<const GeneratedColumnProgram> program,
    size_t source,const std::map<std::string,std::string>& names,bool rawStoredInputs) {
    auto read=std::make_shared<GeneratedColumnRead>();read->program=std::move(program);
    read->sourceOrdinal=source;read->names=names;read->named=!names.empty();read->rawStoredInputs=rawStoredInputs;return read;
}
ExprValue ExprEvaluator::readBoundColumn(size_t source,size_t column,const RowContext& row,
                                         const Expr* reference) const {
    if (row.hasAttachedInputs()) {
        if (const auto* input = row.generatedBound(source,column)) return evaluateGenerated(*input,row);
        if (const auto* input = row.projectedSource(source)) {
            if (column >= input->source->outputWidth)
                throw DbError("XX000", "projected column is outside its declaration");
            if (reference && projectedReference_) reference = projectedReference_(reference);
            return input->source->read(input->cells, {source,column,reference});
        }
    }
    auto value = row.boundColumn(source,column);
    if (!value.isNull && value.value.empty() && value.typeName == "pg_node_tree")
        throw DbError("0A000", "catalog expression has no supported node encoding");
    return value;
}
ExprValue ExprEvaluator::readNamedColumn(const std::string& key,const RowContext& row) const {
    if(const auto* input=row.generatedNamed(key))return evaluateGenerated(*input,row);
    if(namedColumnReader_) {
        if(auto value=namedColumnReader_(key))return std::move(*value);
    }
    const auto value=row.get(key);return value?*value:ExprValue("unknown","",true);
}
ExprValue ExprEvaluator::evaluateGenerated(const RowInputState::Input& input,const RowContext& row) const {
    if(!input.read || !input.read->program)throw DbError("XX000","generated input lost its frozen declaration");
    try {
    const auto& read=*input.read;const auto& program=*read.program;
    const auto declared=ExprHelper::canonicalResultTypeName(program.target.dataType+(program.target.isArray?"[]":""));
    if(!input.present)return ExprValue(declared,"",true);
    if(!program.expression)throw DbError(program.syntaxState.empty()?"XX001":program.syntaxState,
        program.syntaxError.empty()?"generated column has no stored expression":program.syntaxError);
    if(currentDB_!=program.database)throw DbError("XX000","generated reader changed its actual database owner");
    // This guard is a recursion stack, not a result/parameter cache.
    static thread_local std::vector<const GeneratedColumnProgram*> active;
    if(std::find(active.begin(),active.end(),&program)!=active.end())
        throw DbError("42P17","generation expression contains a generated-column cycle");
    active.push_back(&program);struct Pop {std::vector<const GeneratedColumnProgram*>& s;~Pop(){s.pop_back();}} pop{active};
    if(!generatedCompiled_)generatedCompiled_=std::make_shared<GeneratedEvaluationState>();
    const auto prepared=generatedCompiled_->expressions.find(input.read);
    if(prepared!=generatedCompiled_->expressions.end()) {
        const auto value=eval(prepared->second.get(),row);
        return assignGenerated(prepared->second.get(),row,value,program);
    }
    // Preserve the existing public evaluator-copy contract. Existing compiled
    // metadata/callback sites may be shared, but a newly registered site is
    // private to this actual evaluator and its corresponding function map.
    if(!generatedCompiled_.unique())generatedCompiled_=std::make_shared<GeneratedEvaluationState>(*generatedCompiled_);
    ExprPtr expression;
    try {expression=local_expression_syntax_detail::cloneSyntaxExpression(program.expression.get());}
    catch(const local_expression_syntax_detail::SyntaxCloneUnsupported&) {
        throw DbError("0A000","generation expression requires unsupported query execution");
    }
    std::function<void(Expr*)> bind=[&](Expr* node) {
        if(!node)return;
        if(node->preparedSubquery)throw DbError("0A000","subquery in generation expression");
        if(dynamic_cast<ParameterExpr*>(node))throw DbError("42P02","parameter is not a generated-column source input");
        if(auto* column=dynamic_cast<ColumnRefExpr*>(node)) {
            if((!column->table.empty() && column->table!=program.sourceName) ||
               (!column->schema.empty() && column->schema!=program.sourceSchema))
                throw DbError("42P01","generation expression refers to another relation");
            size_t ordinal=program.inputs.size();
            for(size_t i=0;i<program.inputs.size();++i)if(program.inputs[i].dataName==column->column) {
                if(ordinal!=program.inputs.size())throw DbError("42702","ambiguous generated input");ordinal=i;
            }
            if(ordinal==program.inputs.size())throw DbError("42703","generation input column does not exist: "+column->column);
            const auto& original=program.inputs[ordinal];
            if(read.named) {
                const auto key=read.names.find(original.dataName);
                if(key==read.names.end())throw DbError("XX000","generated read lost its actual helper input binding");
                column->schema.clear();column->table.clear();column->column=key->second;column->binding.reset();
            } else {
                DatumTypePtr type=ordinal<program.inputTypes.size()?program.inputTypes[ordinal]:DatumTypePtr{};
                column->binding=QueryColumnBinding{0,read.sourceOrdinal,ordinal,
                    ExprHelper::canonicalResultTypeName(original.dataType+(original.isArray?"[]":"")),false,
                    type?type->actualOid:0,type};
            }
            if(original.generatedKind!='v' && ordinal<program.inputTypes.size())
                {column->generatedBaseDeclaration=program.inputTypes[ordinal];column->generatedRead=input.read;}
            return;
        }
        if(auto* call=dynamic_cast<FunctionCallExpr*>(node)) {
            for(size_t i=0;i<call->args.size();++i) {
                // EXTRACT's field belongs to the syntax, independently of
                // the input row and any similarly named column.
                if (i == 0 && call->schema.empty() && toLower(call->funcName) == "extract") {
                    const auto* field = dynamic_cast<const ColumnRefExpr*>(call->args[i].get());
                    if (field && field->schema.empty() && field->table.empty()) {
                        auto literal = std::make_unique<LiteralExpr>();
                        literal->typeName = "text";
                        literal->value = sqlQuoteLiteral(field->column);
                        call->args[i] = std::move(literal);
                        continue;
                    }
                }
                bind(call->args[i].get());
            }
            for(auto& arg:call->namedArgs)bind(arg.value.get());bind(call->filter.get());return;
        }
        if(auto* op=dynamic_cast<BinaryOpExpr*>(node)){bind(op->left.get());if(op->op!="::"&&op->op!="COLLATE")bind(op->right.get());}
        else if(auto* op=dynamic_cast<UnaryOpExpr*>(node))bind(op->operand.get());
        else if(auto* cast=dynamic_cast<CastExpr*>(node))bind(cast->operand.get());
        else if(auto* value=dynamic_cast<CaseExpr*>(node)){bind(value->switchExpr.get());for(auto& arm:value->whenClauses){bind(arm.first.get());bind(arm.second.get());}bind(value->elseExpr.get());}
        else if(auto* values=dynamic_cast<ArrayExpr*>(node))for(auto& v:values->elements)bind(v.get());
        else if(auto* values=dynamic_cast<RowExpr*>(node))for(auto& v:values->elements)bind(v.get());
        else if(auto* value=dynamic_cast<QuantifiedComparisonExpr*>(node)){bind(value->left.get());bind(value->right.get());}
    };
    bind(expression.get());
    // Compile into this actual evaluator, preserving native argument callbacks
    // which register/replace its functions. Only immutable AST metadata is
    // retained, never a generated result or a caller/parameter context.
    std::map<std::string,std::string> hints;
    DatumMetadataContext metadata=program.metadata?*program.metadata:DatumMetadataContext{};
    metadata.generatedSource.reset();metadata.columns.clear();
    for(size_t i=0;i<program.inputs.size();++i) {
        const auto& source=program.inputs[i];const auto key=read.named?read.names.at(source.dataName):source.dataName;
        hints[key]=ExprHelper::canonicalResultTypeName(source.dataType+(source.isArray?"[]":""));
        if(i<program.inputTypes.size())metadata.columns[key]=program.inputTypes[i];
    }
    ExprHelper::prepareArrayTypes(expression.get(),hints,program.database,program.engine,&metadata);
    std::set<std::string> previousMarkers;
    for(const auto& function:functions_)if(function.first.rfind("__dbms_bound_routine_",0)==0)previousMarkers.insert(function.first);
    try {const_cast<ExprEvaluator*>(this)->bindScalarFunctions(expression.get(),program.engine);}
    catch(...) {
        for(auto i=functions_.begin();i!=functions_.end();) {
            if(i->first.rfind("__dbms_bound_routine_",0)==0 && !previousMarkers.count(i->first)) {
                volatility_.erase(i->first);i=functions_.erase(i);
            } else ++i;
        }
        throw;
    }
    auto inserted=generatedCompiled_->expressions.emplace(input.read,std::shared_ptr<Expr>(std::move(expression)));
    const auto value=eval(inserted.first->second.get(),row);
    return assignGenerated(inserted.first->second.get(),row,value,program);
    } catch(const GeneratedColumnReadError&) {throw;}
      catch(const DbError& failure) {throw GeneratedColumnReadError(failure);}
}

// ============================================================================
// ExprEvaluator
// ============================================================================

struct ExprEvaluator::BuiltinRegistry {
    std::map<std::string, ScalarFunction, std::less<>> functions;
    std::map<std::string, char, std::less<>> volatility;
};

ExprEvaluator::ExprEvaluator() : stableClock_(std::time(nullptr)) {
    (void)builtinRegistry();
}

ExprEvaluator::ExprEvaluator(BuiltinRegistrySeed) {
    registerStatelessBuiltins();
}

expr_registry_detail::BuiltinRegistryView<ScalarFunction>
ExprEvaluator::functionRegistry() const {
    return {functions_, builtinRegistry().functions};
}

ExprValue ExprEvaluator::eval(const Expr* expr, const RowContext& ctx) const {
    if (!expr) return ExprValue{};
    if (expr->preparedSubquery) {
        if (!scalarSubqueryExecutor_)
            throw DbError("0A000", "prepared subqueries require a query execution context");
        return scalarSubqueryExecutor_(expr, ctx);
    }
    switch (expr->type) {
        case ExprType::Literal:      return evalLiteral(static_cast<const LiteralExpr*>(expr));
        case ExprType::ColumnRef:    return evalColumnRef(static_cast<const ColumnRefExpr*>(expr), ctx);
        case ExprType::UnaryOp:      return evalUnaryOp(static_cast<const UnaryOpExpr*>(expr), ctx);
        case ExprType::BinaryOp:     return evalBinaryOp(static_cast<const BinaryOpExpr*>(expr), ctx);
        case ExprType::FunctionCall: return evalFunctionCall(static_cast<const FunctionCallExpr*>(expr), ctx);
        case ExprType::CaseExpr:     return evalCase(static_cast<const CaseExpr*>(expr), ctx);
        case ExprType::CastExpr:     return evalCast(static_cast<const CastExpr*>(expr), ctx);
        case ExprType::ArrayExpr:    return evalArrayExpr(static_cast<const ArrayExpr*>(expr), ctx);
        case ExprType::RowExpr:      return evalRowExpr(static_cast<const RowExpr*>(expr), ctx);
        case ExprType::Subquery:     return ExprValue{}; // not supported in Wave 0
        case ExprType::Parameter:    return ctx.parameter(static_cast<const ParameterExpr*>(expr)->slot);
        case ExprType::QuantifiedComparison: return evalQuantified(static_cast<const QuantifiedComparisonExpr*>(expr),ctx);
        case ExprType::A_Star:       return ExprValue{};
    }
    return ExprValue{};
}

// ----------------------------------------------------------------------------
// Literals
// ----------------------------------------------------------------------------

static bool isQuotedString(const std::string& s) {
    return s.size() >= 2 && ((s.front() == '\'' && s.back() == '\'') ||
                             (s.front() == '"' && s.back() == '"'));
}

static bool isBitStringTypeName(const std::string& typeName) {
    const std::string lowered = toLower(typeName);
    return lowered == "bit" || lowered == "bit varying" ||
           lowered == "varbit";
}

static ExprValue castBoundNetworkCharacter(const ExprValue&, const NetworkCharacterCast&);

static bool isInetTypeName(const std::string& typeName) {
    const std::string type = toLower(typeName);
    return type == "inet" || type == "cidr";
}

static bool decodeBitStringLiteral(const std::string& input,
                                   std::string& bits) {
    if (input.size() < 3 || input[1] != '\'' || input.back() != '\'' ||
        (input[0] != 'B' && input[0] != 'b' &&
         input[0] != 'X' && input[0] != 'x')) return false;
    return decodeBitStringInput(input.substr(0,1) + input.substr(2,input.size()-3),bits);
}

static std::string unquote(const std::string& s) {
    // SQL string literal: strip the outer quotes and collapse doubled quotes.
    if (isQuotedString(s)) {
        std::string inner = s.substr(1, s.size() - 2);
        std::string out;
        for (size_t i = 0; i < inner.size(); ++i) {
            out += inner[i];
            if (inner[i] == '\'' && i + 1 < inner.size() && inner[i + 1] == '\'') ++i;
        }
        return out;
    }
    return s;
}


static std::string trimStr(const std::string& s);
static size_t utf8ByteAt(const std::string& s, size_t charIdx);
static bool isBlankPaddedCharacterType(const std::string& typeName);
static size_t logicalCharacterByteLength(const ExprValue& value);

// ----------------------------------------------------------------------------
// Interval support
//
// Canonical text form (PostgreSQL "postgres" style, produced by the
// type layer):  [N years] [N mons] [N days] [HH:MM:SS[.ffffff]]
// Internally an interval is (months, days, microseconds) — months and days
// are applied calendar-wise, microseconds absolutely, exactly like PG.
// ----------------------------------------------------------------------------

using IntervalParts = IntervalInputParts;

static bool combineIntervalField(long long left, long long right,
                                 bool subtract, long long& result,
                                 bool calendarField = false) {
    const __int128 total = static_cast<__int128>(left) +
        (subtract ? -static_cast<__int128>(right)
                  : static_cast<__int128>(right));
    const __int128 lower = calendarField ? std::numeric_limits<int32_t>::lowest()
        : std::numeric_limits<int64_t>::lowest();
    const __int128 upper = calendarField ? std::numeric_limits<int32_t>::max()
        : std::numeric_limits<int64_t>::max();
    if (total < lower || total > upper) {
        return false;
    }
    result = static_cast<long long>(total);
    return true;
}

static bool addScaledIntervalField(long long& target, long long value,
                                   long long scale) {
    const __int128 total = static_cast<__int128>(target) +
        static_cast<__int128>(value) * scale;
    if (total <= std::numeric_limits<long long>::lowest() ||
        total > std::numeric_limits<long long>::max()) {
        return false;
    }
    target = static_cast<long long>(total);
    return true;
}

static bool addIntervalSeconds(long long& target,
                               const std::string& secondsText) {
    long double seconds = 0;
    try {
        size_t consumed = 0;
        seconds = std::stold(secondsText, &consumed);
        if (consumed != secondsText.size() || !std::isfinite(seconds))
            return false;
    } catch (...) {
        return false;
    }

    const long double roundedMicros =
        std::nearbyint(seconds * 1000000.0L);
    if (!std::isfinite(roundedMicros) ||
        roundedMicros <= static_cast<long double>(
                             std::numeric_limits<long long>::lowest()) ||
        roundedMicros > static_cast<long double>(
                            std::numeric_limits<long long>::max())) {
        return false;
    }
    return addScaledIntervalField(
        target, static_cast<long long>(roundedMicros), 1);
}

static std::string formatTimeFields(long long hours, long long minutes,
                                    const std::string& secondsText,
                                    int* dayCarry = nullptr) {
    if (dayCarry) *dayCarry = 0;
    if (hours < 0 || hours > 24 || minutes < 0 || minutes > 59)
        return "";

    long double seconds = 0;
    try {
        size_t consumed = 0;
        seconds = std::stold(secondsText, &consumed);
        if (consumed != secondsText.size() || !std::isfinite(seconds) ||
            seconds < 0 || seconds > 60) {
            return "";
        }
    } catch (...) {
        return "";
    }

    const long long secondMicros =
        static_cast<long long>(
            std::nearbyint(seconds * 1000000.0L));
    if (secondMicros < 0 || secondMicros > 60000000LL) return "";

    constexpr long long microsPerSecond = 1000000LL;
    constexpr long long microsPerMinute = 60 * microsPerSecond;
    constexpr long long microsPerHour = 60 * microsPerMinute;
    constexpr long long microsPerDay = 24 * microsPerHour;
    long long totalMicros = hours * microsPerHour +
                            minutes * microsPerMinute + secondMicros;
    if (totalMicros > microsPerDay) return "";
    if (dayCarry && totalMicros == microsPerDay) {
        *dayCarry = 1;
        totalMicros = 0;
    }

    const long long outputHours = totalMicros / microsPerHour;
    const long long outputMinutes =
        (totalMicros % microsPerHour) / microsPerMinute;
    const long long wholeSeconds =
        (totalMicros % microsPerMinute) / microsPerSecond;
    const long long fraction = totalMicros % microsPerSecond;
    char buffer[32];
    std::snprintf(buffer, sizeof(buffer), "%02lld:%02lld:%02lld",
                  outputHours, outputMinutes, wholeSeconds);
    std::string result = buffer;
    if (fraction != 0) {
        std::string digits = std::to_string(fraction);
        digits.insert(digits.begin(), 6 - digits.size(), '0');
        while (!digits.empty() && digits.back() == '0') digits.pop_back();
        result += "." + digits;
    }
    return result;
}

struct ExtractTimeParts {
    int hour = 0;
    int minute = 0;
    int64_t secondMicros = 0;
    int offsetMinutes = 0;
};

static std::optional<ExtractTimeParts> parseTimeForExtract(
    const std::string& input) {
    std::string text = trimStr(input);
    if (text.empty()) return std::nullopt;

    size_t zonePosition = std::string::npos;
    for (size_t i = 1; i < text.size(); ++i) {
        if (text[i] == '+' || text[i] == '-') {
            zonePosition = i;
            break;
        }
    }
    const bool hasZulu = !text.empty() &&
        (text.back() == 'Z' || text.back() == 'z');
    if (hasZulu && zonePosition != std::string::npos)
        return std::nullopt;

    std::string zone;
    if (hasZulu) {
        zone = text.substr(text.size() - 1);
        text.pop_back();
    } else if (zonePosition != std::string::npos) {
        zone = text.substr(zonePosition);
        text.resize(zonePosition);
    }

    int offsetMinutes = 0;
    if (!zone.empty() && zone != "Z" && zone != "z") {
        const int sign = zone.front() == '-' ? -1 : 1;
        const std::string displacement = zone.substr(1);
        const size_t colon = displacement.find(':');
        std::string hourText;
        std::string minuteText;
        if (colon != std::string::npos) {
            if (colon < 1 || colon > 2 ||
                displacement.find(':', colon + 1) != std::string::npos ||
                displacement.size() - colon - 1 != 2) {
                return std::nullopt;
            }
            hourText = displacement.substr(0, colon);
            minuteText = displacement.substr(colon + 1);
        } else if (displacement.size() == 4) {
            hourText = displacement.substr(0, 2);
            minuteText = displacement.substr(2);
        } else if (displacement.size() >= 1 &&
                   displacement.size() <= 2) {
            hourText = displacement;
            minuteText = "0";
        } else {
            return std::nullopt;
        }
        auto parseUnsigned = [](const std::string& value, int& result) {
            if (value.empty()) return false;
            result = 0;
            for (const unsigned char c : value) {
                if (!std::isdigit(c)) return false;
                result = result * 10 + (c - '0');
            }
            return true;
        };
        int offsetHour = 0;
        int offsetMinute = 0;
        if (!parseUnsigned(hourText, offsetHour) ||
            !parseUnsigned(minuteText, offsetMinute) ||
            offsetHour > 15 || offsetMinute > 59) {
            return std::nullopt;
        }
        offsetMinutes = sign * (offsetHour * 60 + offsetMinute);
    }

    const size_t firstColon = text.find(':');
    const size_t secondColon = firstColon == std::string::npos
        ? std::string::npos : text.find(':', firstColon + 1);
    if (firstColon == std::string::npos ||
        secondColon == std::string::npos ||
        text.find(':', secondColon + 1) != std::string::npos) {
        return std::nullopt;
    }
    auto parseUnsigned = [](const std::string& value, long long& result) {
        if (value.empty()) return false;
        result = 0;
        for (const unsigned char c : value) {
            if (!std::isdigit(c)) return false;
            result = result * 10 + (c - '0');
        }
        return true;
    };
    long long hour = 0;
    long long minute = 0;
    if (!parseUnsigned(text.substr(0, firstColon), hour) ||
        !parseUnsigned(text.substr(firstColon + 1,
                                   secondColon - firstColon - 1), minute)) {
        return std::nullopt;
    }
    const std::string normalized = formatTimeFields(
        hour, minute, text.substr(secondColon + 1));
    if (normalized.empty()) return std::nullopt;

    ExtractTimeParts result;
    result.hour = std::stoi(normalized.substr(0, 2));
    result.minute = std::stoi(normalized.substr(3, 2));
    result.secondMicros = std::stoll(normalized.substr(6, 2)) * 1000000LL;
    const size_t dot = normalized.find('.');
    if (dot != std::string::npos) {
        std::string fraction = normalized.substr(dot + 1);
        fraction.append(6 - fraction.size(), '0');
        result.secondMicros += std::stoll(fraction);
    }
    result.offsetMinutes = offsetMinutes;
    return result;
}

static bool scaleIntervalField(long long value, long double scale,
                               long long& result, bool calendarField = false) {
    const long double scaled = static_cast<long double>(value) * scale;
    const long double lower = calendarField ? std::numeric_limits<int32_t>::lowest()
        : static_cast<long double>(std::numeric_limits<int64_t>::lowest());
    const long double upperExclusive = calendarField
        ? static_cast<long double>(std::numeric_limits<int32_t>::max()) + 1.0L
        : -static_cast<long double>(std::numeric_limits<int64_t>::lowest());
    if (!std::isfinite(scaled) ||
        scaled < lower || scaled >= upperExclusive) {
        return false;
    }
    result = static_cast<long long>(scaled);
    return true;
}

static bool divideIntervalFields(const IntervalParts& input, double divisor,
                                 long long& months, long long& days,
                                 long long& micros) {
    // Match PostgreSQL interval_div: keep calendar fields separate, but carry
    // their fractional quotients down using 30 days/month and 24 hours/day.
    const auto calendarQuotient = [](double value, long long& result) {
        if (!std::isfinite(value) ||
            value < static_cast<double>(std::numeric_limits<int32_t>::lowest()) ||
            value >= static_cast<double>(std::numeric_limits<int32_t>::max()) + 1.0)
            return false;
        result = static_cast<long long>(value);
        return true;
    };
    if (!calendarQuotient(static_cast<double>(input.months) / divisor, months) ||
        !calendarQuotient(static_cast<double>(input.days) / divisor, days))
        return false;

    const auto roundFraction = [](double value) {
        return std::rint(value * 1000000.0) / 1000000.0;
    };
    const double monthDays = roundFraction(
        (static_cast<double>(input.months) / divisor - months) * 30.0);
    double seconds = roundFraction(
        (static_cast<double>(input.days) / divisor - days + monthDays -
         static_cast<int>(monthDays)) * 86400.0);
    if (std::fabs(seconds) >= 86400.0) {
        const int wholeDays = static_cast<int>(seconds / 86400.0);
        if (!combineIntervalField(days, wholeDays, false, days, true)) return false;
        seconds -= wholeDays * 86400.0;
    }
    if (!combineIntervalField(days, static_cast<int32_t>(monthDays), false,
                              days, true)) return false;

    const double time = std::rint(static_cast<double>(input.micros) / divisor +
                                  seconds * 1000000.0);
    if (!std::isfinite(time) ||
        time < static_cast<double>(std::numeric_limits<int64_t>::lowest()) ||
        time >= -static_cast<double>(std::numeric_limits<int64_t>::lowest()))
        return false;
    micros = static_cast<long long>(time);
    // These complete triples are reserved for nonfinite interval datums in PG.
    return !((months == std::numeric_limits<int32_t>::lowest() &&
              days == std::numeric_limits<int32_t>::lowest() &&
              micros == std::numeric_limits<int64_t>::lowest()) ||
             (months == std::numeric_limits<int32_t>::max() &&
              days == std::numeric_limits<int32_t>::max() &&
              micros == std::numeric_limits<int64_t>::max()));
}

static std::string formatMicrosNumeric(__int128 value) {
    const bool negative = value < 0;
    const unsigned __int128 magnitude = negative
        ? static_cast<unsigned __int128>(-(value + 1)) + 1
        : static_cast<unsigned __int128>(value);
    unsigned __int128 whole = magnitude / 1000000;
    const unsigned int fraction =
        static_cast<unsigned int>(magnitude % 1000000);

    std::string integer;
    do {
        integer.push_back(static_cast<char>('0' + whole % 10));
        whole /= 10;
    } while (whole != 0);
    if (negative) integer.push_back('-');
    std::reverse(integer.begin(), integer.end());

    std::string fractional = std::to_string(fraction);
    fractional.insert(fractional.begin(), 6 - fractional.size(), '0');
    return integer + "." + fractional;
}

static IntervalParts parseIntervalText(const std::string& value) {
    return parseIntervalInput(value);
}

static void validateTypedIntervalRange(const std::string& value) {
    const auto parsed = parseIntervalText(value);
    if (parsed.numericFieldTooLong)
        throw DbError("22007", "invalid input syntax for type interval");
    if (parsed.outOfRange)
        throw DbError("22015", "interval field value out of range");
    if (parsed.combinedOutOfRange)
        throw DbError("22008", "interval out of range");
}

// Render (months, days, micros) back to canonical PG text.
static std::string intervalToText(long long months, long long days, long long micros) {
    return formatIntervalInput(months, days, micros);
}

// Civil-date helpers (Howard Hinnant's algorithms, public domain).
static long long civilToDays(long long y, unsigned m, unsigned d) {
    y -= m <= 2;
    const long long era = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = static_cast<unsigned>(y - era * 400);
    const unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + static_cast<long long>(doe) - 719468;
}
static std::tuple<long long, unsigned, unsigned> daysToCivil(long long z) {
    z += 719468;
    const long long era = (z >= 0 ? z : z - 146096) / 146097;
    const unsigned doe = static_cast<unsigned>(z - era * 146097);
    const unsigned yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    const long long y = static_cast<long long>(yoe) + era * 400;
    const unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    const unsigned mp = (5 * doy + 2) / 153;
    const unsigned d = doy - (153 * mp + 2) / 5 + 1;
    const unsigned m = mp + (mp < 10 ? 3 : -9);
    return {y + (m <= 2), m, d};
}

static bool parseInt64Exact(const std::string& text, long long& value) {
    try {
        size_t consumed = 0;
        value = std::stoll(text, &consumed);
        return consumed == text.size();
    } catch (...) {
        return false;
    }
}

static int32_t parseInt32Argument(const ExprValue& argument) {
    long long parsed = 0;
    if (!parseInt64Exact(argument.value, parsed)) {
        throw std::runtime_error(
            "invalid input syntax for type integer (SQLSTATE 22P02)");
    }
    if (parsed < std::numeric_limits<int32_t>::lowest() ||
        parsed > std::numeric_limits<int32_t>::max()) {
        throw std::runtime_error(
            "integer out of range (SQLSTATE 22003)");
    }
    return static_cast<int32_t>(parsed);
}

constexpr size_t kMaxTextPayload = (size_t{1} << 30) - 4;

static std::string shiftDateByDays(const std::string& text, long long days,
                                   bool add) {
    Date input(text.c_str());
    if (input.year < 1 || input.year > 9999) return "";

    const long long minimumDay = civilToDays(1, 1, 1);
    const long long maximumDay = civilToDays(9999, 12, 31);
    const __int128 shifted =
        static_cast<__int128>(civilToDays(input.year, input.month, input.day)) +
        (add ? static_cast<__int128>(days)
             : -static_cast<__int128>(days));
    if (shifted < minimumDay || shifted > maximumDay) return "";

    auto [year, month, day] = daysToCivil(static_cast<long long>(shifted));
    char buffer[16];
    std::snprintf(buffer, sizeof(buffer), "%04lld-%02u-%02u", year, month,
                  day);
    return buffer;
}

// Apply an interval to 'YYYY-MM-DD[ HH:MM:SS]' and return a timestamp.
// DATE +/- INTERVAL promotes to timestamp, so a date-only input must retain
// any time introduced by the interval. Months roll the calendar date (day
// clamped to month length); days and microseconds shift with day carry.
static std::string timestampShift(const std::string& ts, const IntervalParts& iv, bool add) {
    const std::string input = trimStr(ts);
    const size_t separator = input.find_first_of(" Tt");
    const bool hasTime = separator != std::string::npos;
    const std::string dateText = hasTime
        ? input.substr(0, separator) : input;
    Date inputDate(dateText.c_str());
    if (inputDate.year == 0 || inputDate.year < 1 || inputDate.year > 9999)
        return "";

    long long h = 0, mi = 0, s = 0;
    long long inputFraction = 0;
    int inputDayCarry = 0;
    if (hasTime) {
        std::string timeText = trimStr(input.substr(separator + 1));
        size_t zonePosition = std::string::npos;
        for (size_t i = 1; i < timeText.size(); ++i) {
            if (timeText[i] == '+' || timeText[i] == '-') {
                zonePosition = i;
                break;
            }
        }
        if (zonePosition != std::string::npos) timeText.resize(zonePosition);
        else if (!timeText.empty() &&
                 (timeText.back() == 'Z' || timeText.back() == 'z')) {
            timeText.pop_back();
        }

        const size_t firstColon = timeText.find(':');
        const size_t secondColon = firstColon == std::string::npos
            ? std::string::npos : timeText.find(':', firstColon + 1);
        if (firstColon == std::string::npos ||
            secondColon == std::string::npos ||
            timeText.find(':', secondColon + 1) != std::string::npos) {
            return "";
        }
        const auto parseUnsigned = [](const std::string& field,
                                      long long& value) {
            if (field.empty()) return false;
            value = 0;
            for (const unsigned char c : field) {
                if (!std::isdigit(c)) return false;
                value = value * 10 + (c - '0');
            }
            return true;
        };
        if (!parseUnsigned(timeText.substr(0, firstColon), h) ||
            !parseUnsigned(timeText.substr(
                firstColon + 1, secondColon - firstColon - 1), mi)) {
            return "";
        }
        const std::string normalizedTime = formatTimeFields(
            h, mi, timeText.substr(secondColon + 1), &inputDayCarry);
        if (normalizedTime.empty() ||
            std::sscanf(normalizedTime.c_str(), "%lld:%lld:%lld",
                        &h, &mi, &s) != 3) {
            return "";
        }
        const size_t dot = normalizedTime.find('.');
        if (dot != std::string::npos) {
            const std::string digits = normalizedTime.substr(dot + 1);
            if (!parseInt64Exact(digits, inputFraction)) return "";
            for (size_t i = digits.size(); i < 6; ++i)
                inputFraction *= 10;
        }
    }

    const __int128 direction = add ? 1 : -1;
    const long long minimumDay = civilToDays(1, 1, 1);
    const long long maximumDay = civilToDays(9999, 12, 31);
    auto dayInDomain = [&](const __int128 value) {
        return value >= minimumDay && value <= maximumDay;
    };

    __int128 totalDays = static_cast<__int128>(civilToDays(
        inputDate.year, inputDate.month, inputDate.day)) + inputDayCarry;
    if (!dayInDomain(totalDays)) return "";
    if (iv.months != 0) {
        auto [y2, m2, d2] =
            daysToCivil(static_cast<long long>(totalDays));
        const __int128 monthIndex = static_cast<__int128>(y2) * 12 +
            (m2 - 1) + direction * iv.months;
        const __int128 minimumMonth = 12;  // 0001-01
        const __int128 maximumMonth =
            static_cast<__int128>(9999) * 12 + 11;
        if (monthIndex < minimumMonth || monthIndex > maximumMonth)
            return "";
        const long long ny = static_cast<long long>(monthIndex / 12);
        const long long nm = static_cast<long long>(monthIndex % 12);
        static const int mdays[] = {31,28,31,30,31,30,31,31,30,31,30,31};
        int ml = mdays[nm];
        if (nm == 1 && ((ny % 4 == 0 && ny % 100 != 0) || ny % 400 == 0)) ml = 29;
        if (d2 > static_cast<unsigned>(ml)) d2 = static_cast<unsigned>(ml);
        totalDays = civilToDays(ny, static_cast<unsigned>(nm + 1), d2);
    }
    // PostgreSQL applies calendar months (with month-end clamping) before
    // calendar days. Reversing these steps changes mixed-field intervals.
    totalDays += direction * iv.days;
    if (!dayInDomain(totalDays)) return "";

    constexpr long long MICROS_PER_DAY = 86400000000LL;
    __int128 totalMicros =
        (static_cast<__int128>(h) * 3600 + mi * 60 + s) * 1000000 +
        inputFraction +
        direction * iv.micros;
    __int128 carryDays = totalMicros / MICROS_PER_DAY;
    totalMicros %= MICROS_PER_DAY;
    if (totalMicros < 0) {
        totalMicros += MICROS_PER_DAY;
        --carryDays;
    }
    totalDays += carryDays;
    if (!dayInDomain(totalDays)) return "";
    auto [Y2, M2, D2] =
        daysToCivil(static_cast<long long>(totalDays));
    const long long dayMicros = static_cast<long long>(totalMicros);
    long long hh = dayMicros / 3600000000LL;
    long long mm = (dayMicros / 60000000LL) % 60;
    long long ss = (dayMicros / 1000000LL) % 60;
    long long fs = dayMicros % 1000000LL;
    char buf[80];
    if (fs) std::snprintf(buf, sizeof(buf), "%04lld-%02u-%02u %02lld:%02lld:%02lld.%06lld",
                          Y2, M2, D2, hh, mm, ss, fs);
    else std::snprintf(buf, sizeof(buf), "%04lld-%02u-%02u %02lld:%02lld:%02lld",
                       Y2, M2, D2, hh, mm, ss);
    return buf;
}

static bool parseIsoTimestampMicros(const std::string& timestamp,
                                     int64_t& result) {
    if (timestamp.size() < 19) return false;
    Date date(timestamp.substr(0, 10).c_str());
    if (date.year == 0) return false;
    long long hour = 0;
    long long minute = 0;
    long long second = 0;
    if (std::sscanf(timestamp.c_str() + 11, "%lld:%lld:%lld",
                    &hour, &minute, &second) != 3 ||
        hour > 23 || minute > 59 || second > 59) {
        return false;
    }
    long long fraction = 0;
    const size_t dot = timestamp.find('.', 19);
    if (dot != std::string::npos) {
        size_t digits = 0;
        for (size_t i = dot + 1; i < timestamp.size(); ++i) {
            const unsigned char character = timestamp[i];
            if (!std::isdigit(character) || digits == 6) return false;
            fraction = fraction * 10 + (character - '0');
            ++digits;
        }
        while (digits++ < 6) fraction *= 10;
    }
    const __int128 micros =
        (static_cast<__int128>(civilToDays(
             date.year, static_cast<unsigned>(date.month),
             static_cast<unsigned>(date.day))) * 86400 +
         hour * 3600 + minute * 60 + second) * 1000000 + fraction;
    if (micros < std::numeric_limits<int64_t>::min() ||
        micros > std::numeric_limits<int64_t>::max()) {
        return false;
    }
    result = static_cast<int64_t>(micros);
    return true;
}

static bool shiftUuidTimestamp(int64_t baseMicros,
                               const IntervalParts& interval,
                               int64_t& result) {
    long long seconds = baseMicros / 1000000;
    long long fraction = baseMicros % 1000000;
    if (fraction < 0) {
        fraction += 1000000;
        --seconds;
    }
    long long days = seconds / 86400;
    long long secondsOfDay = seconds % 86400;
    if (secondsOfDay < 0) {
        secondsOfDay += 86400;
        --days;
    }
    const auto [year, month, day] = daysToCivil(days);
    if (year < 1 || year > 9999) return false;
    char buffer[80];
    std::snprintf(
        buffer, sizeof(buffer), "%04lld-%02u-%02u %02lld:%02lld:%02lld.%06lld",
        year, month, day, secondsOfDay / 3600,
        (secondsOfDay % 3600) / 60, secondsOfDay % 60, fraction);
    const std::string shifted = timestampShift(buffer, interval, true);
    return !shifted.empty() && parseIsoTimestampMicros(shifted, result);
}

static std::string formatUuidTimestamp(int64_t unixMicros) {
    long long days = unixMicros / 86400000000LL;
    long long dayMicros = unixMicros % 86400000000LL;
    if (dayMicros < 0) {
        dayMicros += 86400000000LL;
        --days;
    }
    const auto [year, month, day] = daysToCivil(days);
    if (year < 1 || year > 9999) return {};
    const long long hour = dayMicros / 3600000000LL;
    const long long minute = (dayMicros / 60000000LL) % 60;
    const long long second = (dayMicros / 1000000LL) % 60;
    const long long fraction = dayMicros % 1000000LL;
    char buffer[80];
    std::snprintf(buffer, sizeof(buffer),
                  "%04lld-%02u-%02u %02lld:%02lld:%02lld",
                  year, month, day, hour, minute, second);
    std::string result = buffer;
    if (fraction != 0) {
        std::string digits = std::to_string(fraction);
        digits.insert(digits.begin(), 6 - digits.size(), '0');
        while (!digits.empty() && digits.back() == '0') digits.pop_back();
        result += "." + digits;
    }
    return result + "+00";
}

// Resolve fixed-offset timezone spellings. Named zones use IANA rules at the
// input instant in timezoneOffsetAt() instead of a timeless lookup table.
static bool parseTimeZoneOffset(const std::string& name, long long& offsetMinutes) {
    std::string s = trimStr(name);
    if (s.size() >= 2 && s.front() == '\'' && s.back() == '\'') s = trimStr(s.substr(1, s.size() - 2));
    if (s.empty()) return false;
    std::string low;
    for (char c : s) low += static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    if (low == "utc" || low == "gmt" || low == "z") { offsetMinutes = 0; return true; }
    if (low.rfind("utc", 0) == 0 || low.rfind("gmt", 0) == 0) s = s.substr(3);
    // [+-]HH[:MM] or [+-]HHMM
    if (s.size() < 2 || (s[0] != '+' && s[0] != '-')) return false;
    const int sign = s[0] == '-' ? -1 : 1;
    const std::string rest = s.substr(1);
    const auto parseDigits = [](const std::string& text,
                                long long& value) {
        if (text.empty()) return false;
        value = 0;
        for (const unsigned char ch : text) {
            if (!std::isdigit(ch)) return false;
            value = value * 10 + static_cast<long long>(ch - '0');
        }
        return true;
    };
    long long hh = 0, mm = 0;
    const size_t colon = rest.find(':');
    if (colon != std::string::npos) {
        if (colon < 1 || colon > 2 ||
            rest.find(':', colon + 1) != std::string::npos ||
            rest.size() - colon - 1 != 2 ||
            !parseDigits(rest.substr(0, colon), hh) ||
            !parseDigits(rest.substr(colon + 1), mm)) {
            return false;
        }
    } else {
        if (rest.size() == 4) {
            if (!parseDigits(rest.substr(0, 2), hh) ||
                !parseDigits(rest.substr(2), mm)) {
                return false;
            }
        } else if (rest.size() <= 2 && parseDigits(rest, hh)) {
            mm = 0;
        } else {
            return false;
        }
    }
    if (hh > 15 || mm > 59) return false;
    // POSIX-style numeric zones invert the sign (UTC+8 means UTC-8),
    // while IANA named zones use their date-specific natural displacement.
    offsetMinutes = -sign * (hh * 60 + mm);
    return true;
}

int64_t timestamp_truncation::zoneOffsetSeconds(const std::string* zone, int64_t micros, bool local) {
    if (!zone || *zone == "UTC") return 0;
    const auto seconds = postgresEpochSeconds() + floorTo(micros, MicrosPerSecond) / MicrosPerSecond;
    if (const auto named = dbms::ianaCalendarOffsetSeconds(*zone, seconds, local)) return *named;
    long long minutes;
    if (parseTimeZoneOffset(*zone, minutes)) return minutes * 60;
    throw DbError("22023", "time zone \"" + *zone + "\" not recognized");
}

int64_t timestamp_truncation::truncateMicros(int64_t micros, Unit unit,
    const std::string* zone, int64_t offset) {
    if (isInfiniteTimestamp(micros)) return micros;
    const auto truncated = boundary(micros + offset * MicrosPerSecond, unit);
    if (!truncated) throw DbError("22008", "timestamp out of range");
    // A calendar boundary can be on the other side of a DST transition.
    // During an ambiguous hour, keep the input occurrence.
    if (unit >= Unit::Day) offset = zoneOffsetSeconds(zone, *truncated, true);
    return *truncated - offset * MicrosPerSecond;
}

static long long timezoneOffsetAt(const std::string& name,
                                  const std::string& input,
                                  bool localTime) {
    std::string zone = trimStr(name);
    if (zone.size() >= 2 && zone.front() == '\'' && zone.back() == '\'')
        zone = zone.substr(1, zone.size() - 2);
    const int64_t seconds = parseTimestampToSeconds(input);
    if (const auto namedOffset = dbms::ianaTimezoneOffsetMinutes(
            zone, seconds, localTime))
        return *namedOffset;
    long long fixedOffset = 0;
    if (parseTimeZoneOffset(zone, fixedOffset)) return fixedOffset;
    throw DbError("22023", "time zone \"" + zone + "\" not recognized");
}

// JSON helpers defined later in this file; forward-declared for the JSON
// operator evaluation (-> / ->> / #> / #>> / @> / <@) higher up.
static std::string trimStr(const std::string& s);
static std::string jsonTypeOf(const std::string& s);
static bool jsonStep(const std::string& cur, const std::string& key, std::string& out);
static bool jsonTopLevelSplit(const std::string& s, char open, char close,
                              std::vector<std::string>& out);
static bool jsonUnquoteString(const std::string& token, std::string& out);
static bool typeIsRange(const std::string& typeName);

// Split a SQL array literal '{e1,e2,...}' (or a bare non-array scalar,
// which yields one element) into its element texts. Handles nested arrays
// and quoted elements with escaped quotes. Returns false on malformed input.
static bool splitSqlArrayElems(const std::string& in, std::vector<std::string>& out) {
    std::string s = trimStr(in);
    if (s.empty()) return false;
    if (s.front() != '{') {
        // Not an array literal: treat as a single scalar element only when
        // callers passed something scalar; array ops then fail cleanly.
        out.push_back(s);
        return true;
    }
    if (s.back() != '}') return false;
    std::string body = s.substr(1, s.size() - 2);
    std::string cur;
    bool inQuote = false;
    int depth = 0;
    for (size_t i = 0; i < body.size(); ++i) {
        char c = body[i];
        if (inQuote) {
            cur += c;
            if (c == '\\' && i + 1 < body.size()) cur += body[++i];
            else if (c == '"') inQuote = false;
            continue;
        }
        if (c == '"') { inQuote = true; cur += c; continue; }
        if (c == '{') { ++depth; cur += c; continue; }
        if (c == '}') { --depth; cur += c; continue; }
        if (c == ',' && depth == 0) { out.push_back(cur); cur.clear(); continue; }
        cur += c;
    }
    if (inQuote || depth != 0) return false;
    if (!cur.empty() || !out.empty()) out.push_back(cur);
    return true;
}

static bool isNumericLiteral(const std::string& s) {
    if (s.empty()) return false;
    size_t i = 0;
    if (s[0] == '+' || s[0] == '-') i = 1;
    bool hasDigit = false, hasDot = false;
    for (; i < s.size(); ++i) {
        if (s[i] >= '0' && s[i] <= '9') { hasDigit = true; continue; }
        if (s[i] == '.') {
            if (hasDot) return false;
            hasDot = true;
            continue;
        }
        if ((s[i] == 'e' || s[i] == 'E') && hasDigit) {
            ++i;
            if (i < s.size() && (s[i] == '+' || s[i] == '-')) ++i;
            if (i == s.size()) return false;
            for (; i < s.size(); ++i) {
                if (s[i] < '0' || s[i] > '9') return false;
            }
            return true;
        }
        return false;
    }
    return hasDigit;
}

ExprValue ExprEvaluator::evalLiteral(const LiteralExpr* e) const {
    if (!e) return ExprValue{};
    if (e->preparedSubquery || e->arraySubquery)
        throw DbError("0A000", "prepared subqueries require a query execution context");
    if (e->value.empty()) {
        if (const auto* planned = dynamic_cast<const PlannedArrayConstant*>(e))
            return planned->datum;
    }
    const std::string& raw = e->value;
    std::string low = toLower(raw);

    if(e->analyzedPrimitiveConstant)
        return ExprValue(e->typeName,low=="null"?std::string{}:unquote(raw),low=="null");
    if (low == "null") return ExprValue("unknown", "", true);
    if (low == "true") return ExprValue("boolean", "t", false);
    if (low == "false") return ExprValue("boolean", "f", false);

    if (raw.size() >= 3 && raw[1] == '\'' && raw.back() == '\'' &&
        (raw[0] == 'B' || raw[0] == 'b' ||
         raw[0] == 'X' || raw[0] == 'x')) {
        std::string bits;
        if (!decodeBitStringLiteral(raw, bits)) {
            throw DbError("22P02", "invalid bit string literal");
        }
        return ExprValue("bit", std::move(bits), false);
    }

    if (!e->typeName.empty()) {
        const auto target=ExprHelper::declaredTypeInput(e->typeName,currentDB_);
        if (isGeometryTypeName(e->typeName)) {
            std::string value;
            if (!normalizeGeometryText(unquote(raw), e->typeName, value))
                throw DbError("22P02", "invalid input syntax for type " + e->typeName);
            return ExprValue(e->typeName, std::move(value), false);
        }
        if (toLower(e->typeName) == "interval") validateTypedIntervalRange(unquote(raw));
        if (toLower(e->typeName) == "xml") {
            const std::string value = unquote(raw);
            const auto validation = validateXml(value, XmlParseMode::Content);
            if (!validation.ok) {
                throw DbError("2200N", "invalid XML content: " +
                                         validation.message);
            }
            return ExprValue("xml", value, false);
        }
        if(target=="bit" || target=="character") {
            // A bare declared constant has no explicit CAST's default
            // length-one coercion. Its actual input length is retained.
            if(target=="bit") {
                auto result=evalCast(nullptr,RowContext{},ExprValue("unknown",unquote(raw),false),"bit varying");
                result.typeName="bit";return result;
            }
            return ExprValue(target,unquote(raw),false);
        }
        // Keep the original declaration role for the input conversion. A
        // generic qualified/quoted name has different modifier grammar from
        // its SQL keyword codec alias (e.g. varchar versus pg_catalog.varchar).
        return evalCast(nullptr,RowContext{},ExprValue("unknown",unquote(raw),false),e->typeName);
    }

    if (isQuotedString(raw)) {
        return ExprValue("character varying", unquote(raw), false);
    }

    if (isNumericLiteral(raw)) {
        const bool scientific = raw.find_first_of("eE") != std::string::npos;
        if (scientific || raw.front() == '.' || raw.back() == '.') {
            try {
                return ExprValue("numeric", Numeric(raw).toString(), false);
            } catch (const NumericRangeError&) {
                throw DbError("22003", "numeric value out of range");
            }
        }
        if (raw.find('.') != std::string::npos) return ExprValue("numeric", raw, false);
        return ExprValue(ExprHelper::inferValuesResultType(raw), raw, false);
    }

    return ExprValue("character varying", raw, false);
}

// ----------------------------------------------------------------------------
// Column references
// ----------------------------------------------------------------------------

ExprValue ExprEvaluator::evalColumnRef(const ColumnRefExpr* e, const RowContext& ctx) const {
    if (!e) return ExprValue{};
    const auto storedDependency=[&](ExprValue value) {
        if(e->generatedBaseDeclaration) {
            if(e->generatedRead && e->generatedRead->program && e->generatedRead->rawStoredInputs &&
               stored_regtype_detail::columnType(value.typeName) &&
               !(value.compound && value.compound->arrayElements)) {
                const auto& program=*e->generatedRead->program;
                const auto catalog=regtype_detail::metadata(*program.engine,program.database);
                value=stored_regtype_detail::load(value.value,e->generatedBaseDeclaration->kind==DatumKind::Array,
                    value.isNull,catalog,currentSession(),e->generatedBaseDeclaration,
                    value.typeName.substr(0,value.typeName.find("[]")));
            }
            (void)compound_value_detail::decodeArrayStorageInput(value,e->generatedBaseDeclaration);
        }
        return value;
    };
    if (e->binding)
        return storedDependency(readBoundColumn(e->binding->sourceOrdinal, e->binding->columnOrdinal,ctx,e));
    // A qualified reference must win over an unqualified value with the same
    // column name. This is essential for joins and UPDATE ... FROM, where
    // the target and source relations commonly share column names.
    if (!e->table.empty()) {
        auto v = ctx.get(e->table + "." + e->column);
        if (v || ctx.generatedNamed(e->table + "." + e->column)) return storedDependency(readNamedColumn(e->table + "." + e->column,ctx));
    }
    auto v = ctx.get(e->column);
    if (v || ctx.generatedNamed(e->column)) return storedDependency(readNamedColumn(e->column,ctx));
    return ExprValue("unknown", "", true);
}

// ----------------------------------------------------------------------------
// Unary operators
// ----------------------------------------------------------------------------

// Standalone expression evaluation may see an unbound quoted literal as
// TEXT. A typed text column, parameter or cast retains its declared identity.
static std::string_view bitwiseInputType(const Expr* expression, const ExprValue& value) {
    if (value.isNull || value.typeName == "text") {
        const auto* literal = dynamic_cast<const LiteralExpr*>(expression);
        if (literal && literal->typeName.empty() && !literal->preparedSubquery &&
            (value.isNull || isQuotedString(literal->value))) return "unknown";
    }
    return value.typeName;
}

static int64_t bitwiseInteger(const ExprValue& value, unsigned bits) {
    // Typed values are stored in decimal. UNKNOWN inputs can also contain
    // signs, separators, whitespace and PostgreSQL base prefixes.
    int64_t number;
    const char* end = value.value.data() + value.value.size();
    const auto parsed = std::from_chars(value.value.data(), end, number);
    if (parsed.ec == std::errc{} && parsed.ptr == end &&
        (bits == 64 || bitwise::signedResult(static_cast<uint64_t>(number), bits) == number)) return number;
    const auto input = parsePostgresIntegerText(value.value, bits);
    if (input.error == IntegerTextError::InvalidSyntax) throw DbError("22P02", "invalid input syntax for integer");
    if (input.error == IntegerTextError::OutOfRange) throw DbError("22003", "integer input out of range");
    return input.value;
}

ExprValue ExprEvaluator::evalUnaryOp(const UnaryOpExpr* e, const RowContext& ctx) const {
    if (!e || !e->operand) return ExprValue{};
    ExprValue v = eval(e->operand.get(), ctx);
    std::string op = toLower(e->op);

    if (op.rfind("collate ", 0) == 0) {
        if (!isCollatableExprType(v.typeName))
            throw DbError("42804", "collations are not supported by type " +
                                    v.typeName);
        applyResultCollation(v, resolvedExplicitResultCollation(e));
        return v;
    }

    if (op == "+") return v;
    if (op == "-") {
        if (v.isNull) return v;
        if (toLower(v.typeName) == "interval") {
            const auto interval = parseIntervalInput(v.value);
            const auto state = intervalInputSqlState(interval);
            if (!state.empty())
                throw DbError(state, state == "22007"
                    ? "invalid input syntax for type interval"
                    : "interval out of range");
            // Calendar months/days are signed int32; time is signed int64
            // microseconds. Check each minimum before integer negation.
            if (interval.months == std::numeric_limits<int32_t>::lowest() ||
                interval.days == std::numeric_limits<int32_t>::lowest() ||
                interval.micros == std::numeric_limits<int64_t>::lowest())
                throw DbError("22008", "interval out of range");
            const auto months = -interval.months;
            const auto days = -interval.days;
            const auto micros = -interval.micros;
            // PostgreSQL reserves this triple for positive infinity. A
            // finite negation must not manufacture that representation.
            if (months == std::numeric_limits<int32_t>::max() &&
                days == std::numeric_limits<int32_t>::max() &&
                micros == std::numeric_limits<int64_t>::max())
                throw DbError("22008", "interval out of range");
            return ExprValue("interval", formatIntervalInput(months, days, micros, true), false);
        }
        if (v.value.empty()) return ExprValue(v.typeName, "0", false);
        // The positive spelling of INT_MIN needs a wider type, but the
        // negative literal itself fits int4/int8. Resolve the signed token
        // before applying ordinary integer negation and range checks.
        if (const auto* literal =
                dynamic_cast<const LiteralExpr*>(e->operand.get());
            literal && literal->typeName.empty() &&
            isNumericLiteral(literal->value) &&
            literal->value.find_first_of(".eE") == std::string::npos) {
            const std::string signedValue = "-" + literal->value;
            const std::string type =
                ExprHelper::inferValuesResultType(signedValue);
            const bool zero =
                literal->value.find_first_not_of('0') == std::string::npos;
            return ExprValue(type, zero ? "0" : signedValue, false);
        }
        if (toLower(v.typeName) == "money") {
            const auto money = tryParseMoney(v.value);
            if (!money || money->minorUnits() ==
                              std::numeric_limits<int64_t>::min()) {
                throw DbError("22003", "money out of range");
            }
            return ExprValue(
                "money", Money(-money->minorUnits()).format(
                             StorageEngine::getMoneyLocale()), false);
        }
        if (isIntegerTypeName(v.typeName)) {
            long long integer = 0;
            if (!parseInt64Exact(v.value, integer) ||
                integer == std::numeric_limits<int64_t>::lowest()) {
                throw DbError("22003", "integer out of range");
            }
            const std::string type = toLower(v.typeName);
            const bool narrowOverflow = (type == "smallint" || type == "int2")
                ? -integer < std::numeric_limits<int16_t>::lowest() ||
                    -integer > std::numeric_limits<int16_t>::max()
                : (type == "integer" || type == "int" || type == "int4") &&
                    (-integer < std::numeric_limits<int32_t>::lowest() ||
                     -integer > std::numeric_limits<int32_t>::max());
            if (narrowOverflow)
                throw DbError("22003", "integer out of range");
            return ExprValue(v.typeName, std::to_string(-integer), false);
        }
        if (isNumericTypeName(v.typeName)) {
            auto n = tryParseNumeric(v.value);
            // Keep the operand's type: like PG, -int4 stays int4 and only
            // numeric/decimal inputs stay exact-decimal (a numeric result
            // here would flip integer division into decimal division).
            if (n) {
                std::string outType = v.typeName;
                std::string tl = toLower(outType);
                if (tl == "numeric" || tl == "decimal") outType = "numeric";
                return ExprValue(outType, (-(*n)).toString(), false);
            }
        }
        if (v.value[0] == '-') return ExprValue(v.typeName, v.value.substr(1), false);
        return ExprValue(v.typeName, "-" + v.value, false);
    }
    if (op == "not") {
        // SQL three-valued logic: NOT NULL is NULL.
        if (v.isNull) return ExprValue("boolean", "", true);
        return ExprValue("boolean", v.asBool() ? "f" : "t", false);
    }
    if (op == "~") {
        const auto input = bitwiseInputType(e->operand.get(), v);
        if (input == "unknown") throw DbError("42725", "operator is not unique: ~ unknown");
        if (const auto bits = bitwise::width(input)) {
            if (v.isNull) return ExprValue(bitwise::integerName(bits), "", true);
            return ExprValue(bitwise::integerName(bits), std::to_string(-1 - bitwiseInteger(v, bits)), false);
        }
        if (!isBitStringTypeName(v.typeName)) {
            throw DbError("42883", "operator does not exist: ~ " + v.typeName);
        }
        if (v.isNull) return ExprValue(v.typeName, "", true);
        std::string result = v.value;
        for (char& bit : result) bit = bit == '0' ? '1' : '0';
        return ExprValue(v.typeName, std::move(result), false);
    }
    if (op.rfind("at time zone", 0) == 0) {
        // AT TIME ZONE <zone>: timestamp input is a wall clock in the named
        // zone and becomes a UTC timestamptz; timestamptz input is a UTC
        // instant rendered as a local timestamp.
        std::string zone = trimStr(e->op.substr(std::string("at time zone").size()));
        if (v.isNull)
            return ExprValue("timestamp", "", true);
        const std::string inputType = toLower(v.typeName);
        const bool tzIn = inputType == "timestamptz" ||
                          inputType == "timestamp with time zone";
        const long long offMin = timezoneOffsetAt(zone, v.value, !tzIn);
        IntervalParts shift;
        shift.micros = (tzIn ? offMin : -offMin) * 60000000LL;
        std::string out = timestampShift(v.value, shift, true);
        if (!tzIn && !out.empty()) out += "+00";
        if (out.empty()) return ExprValue("timestamp", "", true);
        return ExprValue(tzIn ? "timestamp" : "timestamptz", out, false);
    }
    if (toLower(op) == "is null") {
        if (v.recordFields)
            return ExprValue("boolean", std::all_of(v.recordFields->begin(),v.recordFields->end(),
                [](const auto& field) { return field.isNull; }) ? "t" : "f");
        return ExprValue("boolean", v.isNull ? "t" : "f", false);
    }
    if (toLower(op) == "is not null") {
        if (v.recordFields)
            return ExprValue("boolean", std::all_of(v.recordFields->begin(),v.recordFields->end(),
                [](const auto& field) { return !field.isNull; }) ? "t" : "f");
        return ExprValue("boolean", v.isNull ? "f" : "t", false);
    }
    if (op == "is true" || op == "is not true") {
        bool r = !v.isNull && v.asBool();
        if (op == "is not true") r = !r;
        return ExprValue("boolean", r ? "t" : "f", false);
    }
    if (op == "is false" || op == "is not false") {
        bool r = !v.isNull && !v.asBool();
        if (op == "is not false") r = !r;
        return ExprValue("boolean", r ? "t" : "f", false);
    }
    if (op == "is unknown" || op == "is not unknown") {
        bool r = v.isNull;
        if (op == "is not unknown") r = !r;
        return ExprValue("boolean", r ? "t" : "f", false);
    }

    return ExprValue{};
}

// ----------------------------------------------------------------------------
// Value comparison
// ----------------------------------------------------------------------------

static bool looksLikeNumber(const std::string& s) {
    if (s.empty()) return false;
    size_t i = 0;
    if (s[0] == '+' || s[0] == '-') i = 1;
    bool hasDot = false, hasDigit = false;
    for (; i < s.size(); ++i) {
        if (s[i] >= '0' && s[i] <= '9') { hasDigit = true; continue; }
        if (s[i] == '.' && !hasDot) { hasDot = true; continue; }
        return false;
    }
    return hasDigit;
}

struct ComparableTimestamp {
    int infinity = 0;  // -1 = -infinity, 0 = finite, 1 = infinity
    int64_t micros = 0;
};

// Storage and most scalar producers emit this ISO spelling. Read its fields
// directly and reserve the general timestamp decoder for other spellings.
static std::optional<int64_t> canonicalComparisonTimestamp(std::string_view text) {
    using namespace temporal_storage_detail;
    if (text.size() >= 22 && text.substr(text.size() - 3) == "+00") text.remove_suffix(3);
    if (text.size() != 10 && (text.size() < 19 || text.size() > 26)) return std::nullopt;
    const auto digits = [&](size_t start, size_t count, int& result) {
        const auto value = text.substr(start, count);
        if (value.size() != count || value.find_first_not_of("0123456789") != std::string_view::npos) return false;
        result = 0;
        for (const auto ch : value) result = result * 10 + ch - '0';
        return true;
    };
    int year, month, day;
    if (text[4] != '-' || text[7] != '-' || !digits(0, 4, year) || !digits(5, 2, month) ||
        !digits(8, 2, day) || !year) return std::nullopt;
    const Date date(year, month, day);
    if (date.year != year) return std::nullopt;
    const auto midnight = date.convert() * MicrosPerDay;
    if (text.size() == 10) return midnight;
    int hour, minute, second;
    if (text[10] != ' ' || text[13] != ':' || text[16] != ':' || !digits(11, 2, hour) ||
        !digits(14, 2, minute) || !digits(17, 2, second) || hour > 23 || minute > 59 || second > 59)
        return std::nullopt;
    int fraction = 0;
    if (text.size() > 19) {
        if (text[19] != '.' || text.size() < 21 || !digits(20, text.size() - 20, fraction)) return std::nullopt;
        for (size_t place = text.size() - 20; place < 6; ++place) fraction *= 10;
    }
    return midnight + (hour * 3600LL + minute * 60LL + second) * MicrosPerSecond + fraction;
}

static int64_t localComparisonTimestampToUtc(int64_t micros) {
    const auto* session = currentSession();
    if (!session) return micros;
    const auto& zone = session->timeZone;
    if (zone == "UTC" || zone == "GMT" || zone.empty()) return micros;
    using temporal_storage_detail::MicrosPerSecond;
    const auto seconds = micros / MicrosPerSecond - (micros % MicrosPerSecond < 0);
    const int offset = localCalendarOffsetSeconds(zone, session->timezoneOffsetMinutes * 60, seconds);
    return micros - offset * MicrosPerSecond;
}

static std::optional<ComparableTimestamp> parseComparableTimestamp(
    const std::string& input, bool withTimeZone) {
    std::string text = trimStr(input);
    const std::string lowered = toLower(text);
    if (lowered == "infinity") return ComparableTimestamp{1, 0};
    if (lowered == "-infinity") return ComparableTimestamp{-1, 0};

    size_t separator = text.find_first_of(" Tt");
    if (separator != std::string::npos && text[separator] != ' ')
        text[separator] = ' ';
    const size_t timeStart = separator == std::string::npos
        ? text.size() : separator + 1;
    size_t zonePosition = std::string::npos;
    for (size_t i = timeStart; i < text.size(); ++i) {
        if (text[i] == '+' || text[i] == '-') {
            zonePosition = i;
            break;
        }
    }
    const bool hasZulu = !text.empty() &&
        (text.back() == 'Z' || text.back() == 'z');
    const size_t fractionEnd = zonePosition != std::string::npos
        ? zonePosition : (hasZulu ? text.size() - 1 : text.size());
    const size_t dot = text.find('.', timeStart);

    int64_t micros = 0;
    if (dot != std::string::npos) {
        if (dot >= fractionEnd || dot + 1 == fractionEnd)
            return std::nullopt;
        size_t digits = 0;
        for (size_t i = dot + 1; i < fractionEnd; ++i) {
            if (text[i] < '0' || text[i] > '9') return std::nullopt;
            if (digits < 6) micros = micros * 10 + (text[i] - '0');
            ++digits;
        }
        while (digits < 6) {
            micros *= 10;
            ++digits;
        }
        if (digits > 6) {
            bool trailingNonzero = false;
            for (size_t i = dot + 8; i < fractionEnd; ++i) {
                if (text[i] != '0') {
                    trailingNonzero = true;
                    break;
                }
            }
            const bool roundUp = text[dot + 7] > '5' ||
                (text[dot + 7] == '5' &&
                 (trailingNonzero || micros % 2 != 0));
            if (roundUp) ++micros;
        }
        text.erase(dot, fractionEnd - dot);
    }

    if (!withTimeZone) {
        zonePosition = std::string::npos;
        for (size_t i = timeStart; i < text.size(); ++i) {
            if (text[i] == '+' || text[i] == '-') {
                zonePosition = i;
                break;
            }
        }
        if (zonePosition != std::string::npos) text.erase(zonePosition);
        else if (!text.empty() &&
                 (text.back() == 'Z' || text.back() == 'z')) text.pop_back();
    }

    int64_t seconds = parseTimestampToSeconds(text);
    if (seconds == 0 || isInfiniteTimestamp(seconds)) return std::nullopt;
    if (micros == 1000000) {
        ++seconds;
        micros = 0;
    }
    return ComparableTimestamp{0, seconds * 1000000LL + micros};
}

window_temporal_detail::Key window_temporal_detail::decode(const ExprValue& value) {
    using namespace temporal_storage_detail;
    if (value.typeName == "time" || value.typeName == "time without time zone") {
        if (const auto micros = parseTimeMicros(value.value)) return {*micros, 0};
    } else if (value.typeName == "timetz" || value.typeName == "time with time zone") {
        if (const auto clock = parseZonedClock(value.value))
            return {clock->localMicros + clock->secondsWest * MicrosPerSecond, 0, clock->secondsWest};
    } else {
        if (value.value == "infinity") return {0, 1};
        if (value.value == "-infinity") return {0, -1};
        if (value.typeName == "date") {
            const Date date(value.value.c_str());
            if (date.year) return {(date.convert() - Date(2000, 1, 1).convert()) * MicrosPerDay, 0};
        } else if (const auto micros = parseTimestampMicros(value.value)) return {*micros, 0};
    }
    throw DbError("22007", "invalid temporal value in window order");
}

window_temporal_detail::Key window_temporal_detail::boundary(const ExprValue& base,
    const ExprValue& distance, bool subtract) {
    using namespace temporal_storage_detail;
    const auto offset = parseIntervalInput(distance.value);
    if (const auto state = intervalInputSqlState(offset); !state.empty())
        throw DbError(state, "invalid interval in window frame");
    const auto key = decode(base);
    const int direction = subtract ? -1 : 1;
    const bool zonedClock = base.typeName == "timetz" || base.typeName == "time with time zone";
    const bool clock = zonedClock || base.typeName == "time" || base.typeName == "time without time zone";
    const __int128 signMicros = clock ? offset.micros :
        (static_cast<__int128>(offset.months) * 30 + offset.days) * MicrosPerDay + offset.micros;
    if (signMicros < 0) throw DbError("22013", "invalid preceding or following size in window function");
    if (clock) {
        // Time frames do not wrap through midnight. Their in_range owner
        // ignores the day and month fields, as ordinary TIME arithmetic does.
        const __int128 shifted = key.micros + static_cast<__int128>(direction) * offset.micros;
        if (shifted > (zonedClock ? INT64_MAX : MicrosPerDay)) return {0, 1};
        if (shifted < (zonedClock ? INT64_MIN : 0)) return {0, -1};
        return {static_cast<int64_t>(shifted), 0, key.secondsWest};
    }
    if (key.infinity) return key;
    if (subtract && (offset.months == INT32_MIN || offset.days == INT32_MIN || offset.micros == INT64_MIN))
        throw DbError("22015", "interval out of range");
    // RANGE uses a timestamp threshold even when the sorted value is DATE.
    // Check its PostgreSQL range independently of the text/storage range.
    const auto checked = [](__int128 micros) {
        constexpr int64_t minTimestamp = -211813488000000000LL; // Julian day zero
        constexpr int64_t endTimestamp = 9223371331200000000LL; // 294277-01-01
        if (micros < minTimestamp || micros >= endTimestamp)
            throw DbError("22008", "timestamp out of range");
        return static_cast<int64_t>(micros);
    };
    const bool zonedDate = base.typeName == "timestamptz" || base.typeName == "timestamp with time zone";
    const Session* session = zonedDate ? currentSession() : nullptr;
    const auto displacement = [session](int64_t pgMicros,bool localClock) -> int64_t {
        if (!session) return 0;
        const auto& zone = session->timeZone;
        if (zone == "UTC" || zone == "GMT" || zone.empty() || zone.front() == '<' ||
            zone.front() == '+' || zone.front() == '-')
            return session->timezoneOffsetMinutes * 60LL * MicrosPerSecond;
        const auto seconds = pgMicros / MicrosPerSecond - (pgMicros % MicrosPerSecond < 0);
        if (const auto offset=ianaCalendarOffsetSeconds(zone,postgresEpochSeconds()+seconds,localClock))
            return *offset * MicrosPerSecond;
        throw DbError("22023", "time zone \"" + zone + "\" not recognized for window range");
    };
    const auto calendarStep = [&](int64_t utc, const auto& shift) {
        // Calendar fields are applied in the session zone, one at a time.
        // A gap may normalize the month result before the day step begins.
        const __int128 local = static_cast<__int128>(utc) + displacement(utc,false);
        if (local < INT64_MIN || local > INT64_MAX) throw DbError("22008", "timestamp out of range");
        const __int128 dest = shift(static_cast<int64_t>(local));
        if (dest < INT64_MIN || dest > INT64_MAX) throw DbError("22008", "timestamp out of range");
        return checked(dest - displacement(static_cast<int64_t>(dest),true));
    };
    int64_t shifted = key.micros;
    if (offset.months) shifted=calendarStep(shifted,[&](int64_t input) -> __int128 {
        const int64_t pgEpoch = civilToDays(2000, 1, 1);
        int64_t dayIndex = input / MicrosPerDay;
        int64_t timeOfDay = input % MicrosPerDay;
        if (timeOfDay < 0) { --dayIndex; timeOfDay += MicrosPerDay; }
        const auto [year, month, day] = daysToCivil(pgEpoch + dayIndex);
        const int64_t dest = year * 12 + month - 1 + direction * offset.months;
        const int64_t destYear = dest / 12 - (dest % 12 < 0);
        const unsigned destMonth = static_cast<unsigned>(dest - destYear * 12 + 1);
        const int64_t monthStart = civilToDays(destYear, destMonth, 1);
        const int64_t nextMonth = destMonth == 12 ? civilToDays(destYear + 1, 1, 1)
                                                 : civilToDays(destYear, destMonth + 1, 1);
        const int64_t destDay = monthStart + std::min<int64_t>(day, nextMonth - monthStart) - 1;
        return static_cast<__int128>(destDay - pgEpoch) * MicrosPerDay + timeOfDay;
    });
    if (offset.days) shifted=calendarStep(shifted,[&](int64_t input) -> __int128 {
        return input + static_cast<__int128>(direction) * offset.days * MicrosPerDay;
    });
    return {checked(shifted + static_cast<__int128>(direction) * offset.micros), 0};
}

static __int128 preparedIntervalValue(const ExprValue& value) {
    const auto parsed=parseIntervalInput(value.value);
    const auto state=intervalInputSqlState(parsed);
    if(!state.empty())throw DbError(state,"invalid input for interval comparison");
    // PostgreSQL's interval ordering treats a month as thirty days. The
    // valid int32 month/day fields can overflow int64 once expressed in us.
    return (static_cast<__int128>(parsed.months)*30+parsed.days)*86400000000LL+parsed.micros;
}

static int compareOrderedFloats(double left, double right) {
    if (std::isnan(left)) return std::isnan(right) ? 0 : 1;
    if (std::isnan(right)) return -1;
    return (left > right) - (left < right);
}

static int compareValuesImpl(const ExprValue&, const ExprValue&, bool equalityOnly);
static int compareRecordValues(const ExprValue&, const ExprValue&, bool equalityOnly, unsigned depth = 0);

static bool anonymousRecordArrayType(Oid actual, Oid codec, const DatumType* element) {
    return actual == 2287 && codec == 2287 && element && element->kind == DatumKind::Record &&
        element->actualOid == 2249 && element->codecOid == 2249;
}

bool record_order::isAnonymousArray(const ExprValue& value) {
    if (!compound_value_detail::owningElements(value) || !value.compound->type) return false;
    const auto& type = *value.compound->type;
    return type.kind == DatumKind::Array &&
        anonymousRecordArrayType(type.actualOid, type.codecOid, type.arrayElement.get());
}

static int compareArrayValuesImpl(const ExprValue& left, const ExprValue& right, bool equalityOnly,
                                  unsigned recordDepth = 0) {
    if (left.isNull || right.isNull) return 0; // callers own whole-array NULL ordering
    const auto contents = [](const ExprValue& value, CompoundDatum& decoded) -> const CompoundDatum& {
        if (const auto* items = compound_value_detail::owningElements(value)) {
            if (compound_value_detail::elementCount(value.compound->dimensions) != items->size())
                throw DbError("XX000", "array owning values lost their dimensions");
            return *value.compound;
        }
        if (compound_value_detail::decodeStoredRecordArrayKey(value, decoded)) return decoded;
        const auto literal = sql_array_text::parse(value.value);
        decoded.dimensions = compound_value_detail::dimensions(literal);
        decoded.arrayElements = compound_value_detail::textElements(value, literal, decoded.dimensions);
        return decoded;
    };
    CompoundDatum decodedLeft, decodedRight;
    const auto& a = contents(left, decodedLeft);
    const auto& b = contents(right, decodedRight);
    const auto& x = *a.arrayElements;
    const auto& y = *b.arrayElements;
    const bool anonymousRecords = record_order::isAnonymousArray(left) &&
        record_order::isAnonymousArray(right);
    const auto sameFloatingType = [](const ExprValue& lhs, const ExprValue& rhs) {
        return lhs.typeName == rhs.typeName && (lhs.typeName == "real" || lhs.typeName == "double precision");
    };
    const auto compareElement = [&](const ExprValue& lhs, const ExprValue& rhs) {
        return anonymousRecords || (lhs.recordFields && rhs.recordFields)
            ? compareRecordValues(lhs, rhs, equalityOnly, recordDepth)
            : compareValuesImpl(lhs, rhs, equalityOnly);
    };
    // Compare in row-major order. Shape breaks ties even when the elements agree.
    for (size_t i = 0; i < std::min(x.size(), y.size()); ++i) {
        if ((i & 127U) == 0) checkForQueryInterrupt();
        const auto& lhs = x[i];
        const auto& rhs = y[i];
        if (lhs.isNull != rhs.isNull) return lhs.isNull ? 1 : -1;
        if (lhs.isNull) continue;
        int comparison;
        if (sameFloatingType(lhs, rhs)) {
            comparison = lhs.typeName == "real"
                ? compareOrderedFloats(parseRealCastValue(lhs), parseRealCastValue(rhs))
                : compareOrderedFloats(parseDoubleCastValue(lhs), parseDoubleCastValue(rhs));
        } else if ((!left.collation.empty() && left.collation != lhs.collation) ||
                   (!right.collation.empty() && right.collation != rhs.collation)) {
            auto aCell = lhs, bCell = rhs;
            if (!left.collation.empty()) aCell.collation = left.collation;
            if (!right.collation.empty()) bCell.collation = right.collation;
            comparison = compareElement(aCell, bCell);
        } else {
            comparison = compareElement(lhs, rhs);
        }
        if (comparison) return comparison;
    }
    if (x.size() != y.size()) return x.size() < y.size() ? -1 : 1;
    if (a.dimensions.size() != b.dimensions.size())
        return a.dimensions.size() < b.dimensions.size() ? -1 : 1;
    for (size_t i = 0; i < a.dimensions.size(); ++i)
        if (a.dimensions[i].length != b.dimensions[i].length)
            return a.dimensions[i].length < b.dimensions[i].length ? -1 : 1;
    for (size_t i = 0; i < a.dimensions.size(); ++i)
        if (a.dimensions[i].lower != b.dimensions[i].lower)
            return a.dimensions[i].lower < b.dimensions[i].lower ? -1 : 1;
    return 0;
}

int ExprEvaluator::compareArrayValues(const ExprValue& left, const ExprValue& right) {
    return compareArrayValuesImpl(left, right, false);
}

static const DatumType* recordDeclaration(const ExprValue& value) {
    const auto* type = value.compound ? value.compound->type.get() : nullptr;
    return type && type->kind == DatumKind::Record ? type : nullptr;
}

static std::string storedFieldTypeName(const DatumType& type) {
    if (!type.qualifiedScalarName.empty()) return type.qualifiedScalarName;
    if (type.kind == DatumKind::Record) return "record";
    if (type.kind == DatumKind::Array && type.arrayElement)
        return storedFieldTypeName(*type.arrayElement) + "[]";
    if (type.codecOid == 18) return "\"char\"";
    if (const auto* builtin = type_display::builtinRow(type.codecOid))
        return ExprHelper::canonicalResultTypeName(builtin->typname);
    throw DbError("0A000", "stored record field has no supported type declaration");
}

static void loadStoredRecord(ExprValue& value, const DatumTypePtr& declaration, unsigned depth) {
    if (!declaration || declaration->kind != DatumKind::Record || value.isNull || value.recordFields)
        return;
    if (depth >= 128) throw DbError("54001", "stored record nesting limit exceeded");
    if (!value.value.empty() && value.value.back() == sql_record_text::escapedStorageTag)
        value.value.pop_back(); // an INSERT/UPDATE row image can own the physical bytes
    auto text = sql_record_text::parse(value.value, declaration->recordFields.size());
    if (!text) throw DbError("XX001", "stored composite does not match its declared fields");
    std::vector<ExprValue> fields;
    fields.reserve(text->size());
    for (size_t i = 0; i < text->size(); ++i) {
        const auto& field = declaration->recordFields[i];
        const auto& spelling = storedFieldTypeName(field);
        auto& token = (*text)[i];
        fields.emplace_back(spelling, token ? std::move(*token) : std::string{}, !token);
        if (fields.back().isNull) continue;
        if (field.kind == DatumKind::Record) {
            // Alias the immutable layout. Every row owns its values, not
            // another copy of the catalog definition for its nested fields.
            loadStoredRecord(fields.back(), DatumTypePtr(declaration, &field), depth + 1);
        } else if (field.kind == DatumKind::Array) {
            if (!field.arrayElement || field.arrayElement->kind == DatumKind::Array ||
                field.arrayElement->codecOid == 2205 || field.arrayElement->codecOid == 2206 ||
                !compound_value_detail::decodeArrayStorageInput(fields.back(), DatumTypePtr(declaration, &field)))
                throw DbError("0A000", "stored composite array field has no supported element codec");
        } else if (field.codecOid == 2205 || field.codecOid == 2206) {
            // The legacy record text stores names, not immutable object IDs.
            // Resolving a name now could bind a different renamed object.
            throw DbError("0A000", "stored composite reference field has no persisted object identity");
        }
    }
    auto data = std::make_shared<CompoundDatum>();
    data->type = declaration;
    value.compound = std::move(data);
    value.recordFields.emplace(std::move(fields));
}

void stored_record_detail::load(ExprValue& value, const DatumTypePtr& declaration) {
    loadStoredRecord(value, declaration, 0);
}

// Only select codecs with typed comparison implementations. Having a text
// output function is not evidence that a type has an equality or ordering op.
static const char* recordScalarComparatorType(Oid oid) {
    switch (oid) {
        case 16: return "boolean";
        case 17: return "bytea";
        case 18: return "\"char\"";
        case 19: return "name";
        case 20: return "bigint";
        case 21: return "smallint";
        case 23: return "integer";
        case 25: return "text";
        case 26: return "oid";
        case 650: return "cidr";
        case 700: return "real";
        case 701: return "double precision";
        case 774: return "macaddr8";
        case 790: return "money";
        case 829: return "macaddr";
        case 869: return "inet";
        case 1042: return "bpchar";
        case 1043: return "varchar";
        case 1082: return "date";
        case 1083: return "time";
        case 1114: return "timestamp";
        case 1184: return "timestamptz";
        case 1186: return "interval";
        case 1266: return "timetz";
        case 1560: return "bit";
        case 1562: return "bit varying";
        case 1700: return "numeric";
        case 2205: return "regclass";
        case 2206: return "regtype";
        case 2950: return "uuid";
        case 3220: return "pg_lsn";
        case 3802: return "jsonb";
        default: return nullptr;
    }
}

struct RecordFieldComparatorType {
    Oid actualOid, codecOid;
    DatumKind kind;
    bool enumType;
    const DatumType* arrayElement;
};

static RecordFieldComparatorType recordFieldDeclaration(const DatumType* record, size_t index,
                                                       const ExprValue& value) {
    const auto* field = record ? &record->recordFields[index] :
        value.compound ? value.compound->type.get() : nullptr;
    if (field) return {field->actualOid, field->codecOid, field->kind, field->enumType, field->arrayElement.get()};
    // Some native callers build anonymous ROW values without a catalog. The
    // SQL path supplies the actual field OID even when the value is NULL.
    const auto oid = mapBuiltinTypeNameToOid(common_type_detail::canonical(value.typeName));
    return {oid, oid, oid == 2249 ? DatumKind::Record : DatumKind::Scalar, false, nullptr};
}

static int compareRecordValues(const ExprValue& a, const ExprValue& b, bool equalityOnly, unsigned depth) {
    if (depth >= 128) throw DbError("54001", "composite comparison nesting limit exceeded");
    const auto* aType = recordDeclaration(a);
    const auto* bType = recordDeclaration(b);
    if (!a.recordFields || !b.recordFields)
        throw DbError("0A000", "record datum has no typed field descriptor");
    const auto& first = *a.recordFields;
    const auto& second = *b.recordFields;
    if ((aType && aType->recordFields.size() != first.size()) ||
        (bType && bType->recordFields.size() != second.size()))
        throw DbError("42804", "composite value does not match the declared field layout");

    for (size_t i = 0; i < std::min(first.size(), second.size()); ++i) {
        if ((i & 127U) == 0) checkForQueryInterrupt();
        const auto& x = first[i];
        const auto& y = second[i];
        const auto lhs = recordFieldDeclaration(aType, i, x);
        const auto rhs = recordFieldDeclaration(bType, i, y);
        if (lhs.actualOid != rhs.actualOid)
            throw DbError("42804", "cannot compare dissimilar column types " + x.typeName +
                          " and " + y.typeName + " at record column " + std::to_string(i + 1));
        const auto* scalar = recordScalarComparatorType(lhs.codecOid);
        const bool namedArray = lhs.kind == DatumKind::Array && lhs.actualOid == lhs.codecOid && lhs.arrayElement &&
            lhs.arrayElement->kind == DatumKind::Record && lhs.arrayElement->actualOid != 2249 &&
            lhs.arrayElement->actualOid == lhs.arrayElement->codecOid && !lhs.arrayElement->qualifiedScalarName.empty();
        const bool anonymousArray = lhs.kind == DatumKind::Array &&
            anonymousRecordArrayType(lhs.actualOid, lhs.codecOid, lhs.arrayElement);
        const bool scalarArray = lhs.kind == DatumKind::Array && lhs.arrayElement &&
            lhs.arrayElement->kind == DatumKind::Scalar && !lhs.arrayElement->enumType &&
            lhs.arrayElement->actualOid == lhs.arrayElement->codecOid &&
            recordScalarComparatorType(lhs.arrayElement->codecOid);
        if (!lhs.actualOid || (!scalar && !scalarArray && !namedArray && !anonymousArray &&
                              lhs.kind != DatumKind::Record && !lhs.enumType))
            throw DbError("42883", std::string("could not identify ") +
                          (equalityOnly ? "an equality operator" : "a comparison function") +
                          " for type " + x.typeName);
        // Defined separately from bare ROW-pair semantics. Check the reached
        // field's type and operator even if both NULL; unreachable fields
        // and unequal widths are not errors after a decisive earlier field.
        if (x.isNull != y.isNull) return x.isNull ? 1 : -1;
        if (x.isNull) continue;

        int order;
        if (lhs.kind == DatumKind::Record) {
            order = compareRecordValues(x, y, equalityOnly, depth + 1);
        } else if (namedArray || anonymousArray) {
            if (anonymousArray && !(record_order::isAnonymousArray(x) && record_order::isAnonymousArray(y)))
                throw DbError("XX000", "anonymous record array lost its typed elements");
            order = compareArrayValuesImpl(x, y, equalityOnly, depth + 1);
        } else if (scalarArray) {
            order = ExprEvaluator::compareArrayValues(x, y);
        } else if (lhs.enumType) {
            const auto* session = currentSession();
            const auto catalog = g_engine.catalogService().metadataSnapshot(
                session ? session->currentDB : std::string{}, false);
            std::optional<float> xRank, yRank;
            for (const auto& label : catalog.enumLabels) if (label.enumtypid == lhs.codecOid) {
                if (label.enumlabel == x.value) xRank = label.enumsortorder;
                if (label.enumlabel == y.value) yRank = label.enumsortorder;
                if (xRank && yRank) break;
            }
            if (!xRank || !yRank) throw DbError("22P02", "invalid enum datum in composite comparison");
            order = (*xRank > *yRank) - (*xRank < *yRank);
        } else if (lhs.codecOid == 20 || lhs.codecOid == 21 || lhs.codecOid == 23) {
            const auto integer = [](const ExprValue& value) {
                int64_t result;
                const auto end = value.value.data() + value.value.size();
                const auto parsed = std::from_chars(value.value.data(), end, result);
                if (parsed.ec != std::errc{} || parsed.ptr != end)
                    throw DbError("22P02", "invalid integer datum in composite comparison");
                return result;
            };
            const auto left = integer(x), right = integer(y);
            order = (left > right) - (left < right);
        } else if (lhs.codecOid == 700) {
            order = compareOrderedFloats(parseRealCastValue(x), parseRealCastValue(y));
        } else if (lhs.codecOid == 701) {
            order = compareOrderedFloats(parseDoubleCastValue(x), parseDoubleCastValue(y));
        } else if ((lhs.codecOid == 25 || lhs.codecOid == 1043 || lhs.codecOid == 1042 || lhs.codecOid == 19) &&
                   x.collation.empty() && y.collation.empty() && !x.collationUsesSystemLocale &&
                   !y.collationUsesSystemLocale && x.value == y.value) {
            // Equal bytes in default text order are already a tie. Avoid a
            // locale comparison for every such field in a sorting run.
            order = 0;
        } else {
            // Casts already checked the datum. Domains retain their OID in
            // the layout, and use their base comparator without recasting.
            const bool same = x.typeName == scalar && y.typeName == scalar;
            if (same) order = compareValuesImpl(x, y, equalityOnly);
            else {
                auto baseLeft = x, baseRight = y;
                baseLeft.typeName = baseRight.typeName = scalar;
                order = compareValuesImpl(baseLeft, baseRight, equalityOnly);
            }
        }
        if (order) return order;
    }
    if (first.size() != second.size())
        throw DbError("42804", "cannot compare record types with different numbers of columns");
    return 0;
}

int record_order::compare(const ExprValue& a, const ExprValue& b) {
    return compareRecordValues(a, b, false);
}

static int compareValuesImpl(const ExprValue& a, const ExprValue& b, bool equalityOnly) {
    if (a.isNull || b.isNull) return 0; // caller handles NULL

    const bool firstRecord = a.recordFields.has_value() || recordDeclaration(a) || a.typeName == "record";
    const bool secondRecord = b.recordFields.has_value() || recordDeclaration(b) || b.typeName == "record";
    if (firstRecord || secondRecord) {
        if (!firstRecord || !secondRecord) throw DbError("42883", "record comparison requires two record datums");
        return compareRecordValues(a, b, equalityOnly);
    }
    std::string ta = toLower(a.typeName);
    std::string tb = toLower(b.typeName);
    if((ta=="oid" || regtype_cast_detail::reference(ta)) &&
       (tb=="oid" || regtype_cast_detail::reference(tb))) {
        const auto identity=[](const ExprValue& value) {
            if(value.objectOid)return *value.objectOid;
            if(value.typeName=="oid")return regtype_detail::numericOid(value.value);
            if(value.typeName=="regclass")throw DbError("XX000","regclass datum lost its actual object identity");
            const auto* session=currentSession();
            const auto catalog=regtype_detail::metadata(g_engine,session?session->currentDB:std::string{});
            return regtype_detail::inputOid(value.value,catalog,session);
        };
        const auto left=identity(a),right=identity(b);return (left>right)-(left<right);
    }
    if (ta=="\"char\"" && tb=="\"char\"") {
        const auto left=parseInternalCharByte(a.value),right=parseInternalCharByte(b.value);
        return (left>right)-(left<right);
    }
    if(common_type_detail::array(ta) && common_type_detail::array(tb))
        return compareArrayValuesImpl(a,b,equalityOnly && a.compound && b.compound &&
            namedRecordArrayElement(a.compound->type) && namedRecordArrayElement(b.compound->type));
    if(ta=="interval" && tb=="interval") {
        const auto left=preparedIntervalValue(a),right=preparedIntervalValue(b);
        return (left>right)-(left<right);
    }
    const auto isTime = [](const std::string& type) { return type == "time" || type == "time without time zone"; };
    if (isTime(ta) && isTime(tb)) {
        const auto left = temporal_storage_detail::parseClockMicros(a.value);
        const auto right = temporal_storage_detail::parseClockMicros(b.value);
        if (!left || !right) throw DbError("22007", "invalid time datum in comparison");
        return (*left > *right) - (*left < *right);
    }
    const auto isZonedTime = [](const std::string& type) { return type == "timetz" || type == "time with time zone"; };
    if (isZonedTime(ta) && isZonedTime(tb)) {
        const auto comparison = temporal_storage_detail::compareZonedClocks(a.value, b.value);
        if (!comparison) throw DbError("22007", "invalid time with time zone datum in comparison");
        return *comparison;
    }
    if (ta == "jsonb" || tb == "jsonb") {
        // Never feed a JSON number and its literal to the generic integer
        // or floating point comparison. JSONB keeps the full decimal value.
        if ((ta != "jsonb" && ta != "unknown") || (tb != "jsonb" && tb != "unknown"))
            throw DbError("42883", "operator does not exist for jsonb and non-jsonb operands");
        return JsonbValue::parse(a.value).compare(JsonbValue::parse(b.value));
    }
    if (isBitStringTypeName(ta) && isBitStringTypeName(tb)) {
        // Ordered bits compare lexicographically, then by length. Leading
        // zeroes and empty values are significant, not decimal decoration.
        return a.value < b.value ? -1 : (a.value > b.value ? 1 : 0);
    }

    // Boolean columns are commonly supplied by storage as "true"/"false",
    // while SQL boolean literals are represented internally as "t"/"f".
    // Compare their logical values instead of their different spellings.
    if (ta == "boolean" && tb == "boolean") {
        const bool ba = a.asBool();
        const bool bb = b.asBool();
        return (ba > bb) - (ba < bb);
    }

    if (ta == "uuid" || tb == "uuid") {
        const auto left = tryParseUuid(a.value);
        const auto right = tryParseUuid(b.value);
        if (!left || !right) {
            throw std::runtime_error(
                "invalid input syntax for type uuid (SQLSTATE 22P02)");
        }
        if (*left == *right) return 0;
        return *left < *right ? -1 : 1;
    }

    if (ta == "pg_lsn" && tb == "pg_lsn")
        return pg_lsn::compare(a.value, b.value);

    if (isCanonicalByteaType(ta) || isCanonicalByteaType(tb)) {
        const ByteaValue left = parseByteaOrThrow(a);
        const ByteaValue right = parseByteaOrThrow(b);
        if (left == right) return 0;
        return left < right ? -1 : 1;
    }

    if (isInetTypeName(ta) && isInetTypeName(tb)) {
        NetworkAddressValue left;
        NetworkAddressValue right;
        if (!parseNetworkAddress(a.value, left, ta == "cidr") ||
            !parseNetworkAddress(b.value, right, tb == "cidr")) {
            throw DbError("22P02", "invalid input syntax for network address");
        }
        return compareNetworkAddresses(left, right);
    }
    const bool macA = ta == "macaddr" || ta == "macaddr8";
    const bool macB = tb == "macaddr" || tb == "macaddr8";
    if (macA && macB) {
        if (ta != tb) throw DbError("42725","operator is not unique: " + ta + " = " + tb);
        const size_t leftLength = ta == "macaddr" ? 6 : 8;
        const size_t rightLength = tb == "macaddr" ? 6 : 8;
        std::array<uint8_t, 8> left{};
        std::array<uint8_t, 8> right{};
        if (!parseMacAddress(a.value, leftLength, left) ||
            !parseMacAddress(b.value, rightLength, right)) {
            throw DbError("22P02", "invalid input syntax for MAC address");
        }
        const int compared = std::lexicographical_compare(
            left.begin(), left.begin() + leftLength,
            right.begin(), right.begin() + rightLength) ? -1 :
            std::lexicographical_compare(
                right.begin(), right.begin() + rightLength,
                left.begin(), left.begin() + leftLength) ? 1 : 0;
        return compared;
    }

    const bool blankPaddedA = isBlankPaddedCharacterType(ta);
    const bool blankPaddedB = isBlankPaddedCharacterType(tb);
    auto isVaryingCharacter = [](const std::string& type) {
        return type == "varchar" || type == "character varying" ||
               type == "unknown" || type.rfind("varchar(", 0) == 0 ||
               type.rfind("character varying(", 0) == 0;
    };
    const bool varyingA = isVaryingCharacter(ta);
    const bool varyingB = isVaryingCharacter(tb);
    const bool textualA = blankPaddedA || varyingA || ta == "text" || ta == "name";
    const bool textualB = blankPaddedB || varyingB || tb == "text" || tb == "name";
    std::string textCollation;
    bool usesSystemLocale = false;
    if (textualA && textualB) {
        const std::string leftCollation =
            collation::normalizeName(a.collation);
        const std::string rightCollation =
            collation::normalizeName(b.collation);
        if (!leftCollation.empty() && !rightCollation.empty() &&
            leftCollation != rightCollation) {
            throw DbError("42P21", "collation mismatch between explicit collations");
        }
        const auto& source = leftCollation.empty() ? b : a;
        usesSystemLocale = source.collationUsesSystemLocale;
        textCollation = usesSystemLocale ? source.collation
            : (leftCollation.empty() ? rightCollation : leftCollation);
        // NAME's implicit type collation is C, not the database's default
        // text locale. A supplied expression/source collation still wins.
        if(textCollation.empty() && (ta=="name" || tb=="name"))textCollation="C";
    }
    if ((blankPaddedA || blankPaddedB) && textualA && textualB) {
        std::string left = a.value;
        std::string right = b.value;
        auto trimPadding = [](std::string& value) {
            while (!value.empty() && value.back() == ' ') value.pop_back();
        };
        if (blankPaddedA || (blankPaddedB && varyingA)) trimPadding(left);
        if (blankPaddedB || (blankPaddedA && varyingB)) trimPadding(right);
        return compareTextWithCollation(left, right, textCollation, usesSystemLocale, equalityOnly);
    }

    // A pair of text values stays textual even when both strings contain
    // digits. Numeric coercion here changes ORDER BY, comparisons and
    // GREATEST/LEAST (for example, text '10' must precede text '2').
    if (textualA && textualB) {
        return compareTextWithCollation(a.value, b.value, textCollation, usesSystemLocale, equalityOnly);
    }

    if (ta == "money" || tb == "money") {
        const auto left = tryParseMoney(a.value, ta != "money");
        const auto right = tryParseMoney(b.value, tb != "money");
        if (left && right) {
            return (left->minorUnits() > right->minorUnits()) -
                   (left->minorUnits() < right->minorUnits());
        }
    }

    // Exact numeric comparison for explicit numeric/decimal types.
    if (isNumericTypeName(a.typeName) || isNumericTypeName(b.typeName)) {
        auto na = tryParseNumeric(a.value);
        auto nb = tryParseNumeric(b.value);
        if (na && nb) {
            return (*na > *nb) - (*na < *nb);
        }
    }

    // Numeric comparison
    bool numA = looksLikeNumber(a.value);
    bool numB = looksLikeNumber(b.value);
    if (numA && numB) {
        bool floatA = a.value.find('.') != std::string::npos ||
                      ta == "double precision" || ta == "real" || ta == "numeric";
        bool floatB = b.value.find('.') != std::string::npos ||
                      tb == "double precision" || tb == "real" || tb == "numeric";
        if (floatA || floatB) {
            double da = scalarDoubleArgument(a), db = scalarDoubleArgument(b);
            return (da > db) - (da < db);
        }
        int64_t ia = a.asInt(), ib = b.asInt();
        return (ia > ib) - (ia < ib);
    }

    // Date/timestamp comparison
    const bool zonedA = isZonedTimestampType(ta), zonedB = isZonedTimestampType(tb);
    const bool dateA = zonedA || isLocalTimestampType(ta);
    const bool dateB = zonedB || isLocalTimestampType(tb);
    if (dateA || dateB) {
        if (ta == "date" && tb == "date") {
            const auto infinity = [](const std::string& value) {
                if (value == "-infinity") return -1;
                return value == "infinity" ? 1 : 0;
            };
            const int left = infinity(a.value), right = infinity(b.value);
            if (left || right) return (left > right) - (left < right);
            Date da(a.value.c_str()), db(b.value.c_str());
            return (da > db) - (da < db);
        }
        const auto decode = [](const std::string& value, bool zoned) -> std::optional<ComparableTimestamp> {
            if (const auto micros = canonicalComparisonTimestamp(value))
                return ComparableTimestamp{0, *micros};
            return parseComparableTimestamp(value, zoned);
        };
        const auto parsedA = decode(a.value, zonedA);
        const auto parsedB = decode(b.value, zonedB);
        if (parsedA && parsedB) {
            if (parsedA->infinity != parsedB->infinity)
                return parsedA->infinity < parsedB->infinity ? -1 : 1;
            if (parsedA->infinity != 0) return 0;
            const auto left = zonedB && isLocalTimestampType(ta)
                ? localComparisonTimestampToUtc(parsedA->micros) : parsedA->micros;
            const auto right = zonedA && isLocalTimestampType(tb)
                ? localComparisonTimestampToUtc(parsedB->micros) : parsedB->micros;
            return (left > right) - (left < right);
        }
        // Invalid values normally cannot reach comparison after cast/storage
        // validation; keep deterministic behavior for manually supplied data.
        return a.value < b.value ? -1 : (a.value > b.value ? 1 : 0);
    }

    // Default string comparison
    return a.value < b.value ? -1 : (a.value > b.value ? 1 : 0);
}

int ExprEvaluator::compareValues(const ExprValue& a, const ExprValue& b) {
    return compareValuesImpl(a, b, false);
}

static double geometricFloatOperation(double left, double right, bool divide = false) {
    if (divide && right == 0.0) throw DbError("22012", "division by zero");
    const double result = divide ? left / right : left * right;
    if (std::isinf(result) && std::isfinite(left) && std::isfinite(right))
        throw DbError("22003", "value out of range: overflow");
    if (result == 0.0 && left != 0.0 && (divide ? !std::isinf(right) : right != 0.0))
        throw DbError("22003", "value out of range: underflow");
    return result;
}

// PostgreSQL's geometric '=' operators are not display-string equality or
// a generic ordering equivalence. In particular LSEG ordering is by length
// but equality is by the two ordered endpoints, and PATH '=' counts points.
static std::optional<bool> compareGeometricEquality(const std::string& op,
                                                    const ExprValue& left,
                                                    const ExprValue& right) {
    const auto type = toLower(left.typeName);
    if (type != toLower(right.typeName) ||
        (type != "path" && type != "circle" && type != "line" && type != "lseg"))
        return std::nullopt;
    if (op != "=" && !(op == "<>" && (type == "circle" || type == "lseg")))
        return std::nullopt;
    GeometryValue a, b;
    if (!parseGeometryValue(left.value, type, a) || !parseGeometryValue(right.value, type, b))
        throw DbError("22P02", "invalid input syntax for type " + type);
    const auto fuzzyEqual = [](double x, double y) {
        return x == y || std::fabs(x-y) <= 1.0e-6;
    };
    const auto exactEqual = [](double x, double y) {
        return x == y || (std::isnan(x) && std::isnan(y));
    };
    if (type == "path") return a.coordinates.size() == b.coordinates.size();
    if (type == "circle") {
        const auto area = [](double radius) {
            return geometricFloatOperation(geometricFloatOperation(radius, radius), std::acos(-1.0));
        };
        const double x=area(a.coordinates[2]), y=area(b.coordinates[2]);
        // FPne is deliberately not !FPeq for NaN, matching circle_ne.
        return op == "=" ? fuzzyEqual(x,y) : x != y && std::fabs(x-y) > 1.0e-6;
    }
    bool equal = true;
    if (type == "line") {
        const bool nan = std::any_of(a.coordinates.begin(),a.coordinates.end(),[](double v){return std::isnan(v);}) ||
                         std::any_of(b.coordinates.begin(),b.coordinates.end(),[](double v){return std::isnan(v);});
        if (nan) {
            for (size_t i=0;i<3;++i) equal = equal && exactEqual(a.coordinates[i],b.coordinates[i]);
        } else {
            double ratio=1.0;
            for (size_t i=0;i<3;++i) {
                if (std::fabs(b.coordinates[i]) > 1.0e-6) {
                    ratio=geometricFloatOperation(a.coordinates[i],b.coordinates[i],true);break;
                }
            }
            for (size_t i=0;i<3;++i)
                equal = equal && fuzzyEqual(a.coordinates[i],geometricFloatOperation(ratio,b.coordinates[i]));
        }
    } else {
        for (size_t offset : {size_t(0),size_t(2)}) {
            const bool nan=std::isnan(a.coordinates[offset]) || std::isnan(a.coordinates[offset+1]) ||
                           std::isnan(b.coordinates[offset]) || std::isnan(b.coordinates[offset+1]);
            for (size_t i=offset;i<offset+2;++i)
                equal = equal && (nan ? exactEqual(a.coordinates[i],b.coordinates[i]) :
                                         fuzzyEqual(a.coordinates[i],b.coordinates[i]));
        }
    }
    return op == "=" ? equal : !equal;
}

static ExprValue comparisonResult(const std::string& op, int comparison) {
    bool result = false;
    if (op == "=") result = comparison == 0;
    else if (op == "<>" || op == "!=") result = comparison != 0;
    else if (op == "<") result = comparison < 0;
    else if (op == ">") result = comparison > 0;
    else if (op == "<=") result = comparison <= 0;
    else if (op == ">=") result = comparison >= 0;
    return ExprValue("boolean", result ? "t" : "f", false);
}

static bool isEqualityComparison(const std::string& op) {
    return op == "=" || op == "<>" || op == "!=";
}

ExprValue ExprEvaluator::applyComparison(const std::string& op,
                                         const ExprValue& l,
                                         const ExprValue& r) {
    if(regtype_cast_detail::reference(common_type_detail::canonical(l.typeName)) ||
       regtype_cast_detail::reference(common_type_detail::canonical(r.typeName))) {
        ExprEvaluator evaluator;
        return evaluator.comparePrepared(resolveComparison(op,l.typeName,r.typeName),l,r);
    }
    if(isBitStringTypeName(l.typeName) || isBitStringTypeName(r.typeName))
        (void)resolveComparison(op,l.typeName,r.typeName);
    if (l.isNull || r.isNull) return ExprValue("boolean", "", true);

    std::string cmp = op;
    if (cmp == "!=") cmp = "<>";
    if (const auto equal = compareGeometricEquality(cmp,l,r))
        return ExprValue("boolean", *equal ? "t" : "f", false);

    return comparisonResult(cmp, compareValuesImpl(l, r, isEqualityComparison(cmp)));
}

QueryComparisonBinding ExprEvaluator::resolveComparison(const std::string& rawOp,
    const std::string& rawLeft, const std::string& rawRight) {
    QueryComparisonBinding binding;
    binding.op = rawOp == "!=" ? "<>" : rawOp;
    const auto macLeft = common_type_detail::canonical(rawLeft);
    const auto macRight = common_type_detail::canonical(rawRight);
    if ((macLeft=="macaddr" || macLeft=="macaddr8") &&
        (macRight=="macaddr" || macRight=="macaddr8") && macLeft!=macRight)
        throw DbError("42725","operator is not unique: " + macLeft + " " + binding.op + " " + macRight);
    const auto types=resolveBuiltinEquality(rawLeft,rawRight);
    binding.leftType=types.first;binding.rightType=types.second;
    static const std::set<std::string> operations={"=","<>","<",">","<=",">="};
    static const std::set<std::string> numeric={"smallint","integer","bigint","real","double precision","numeric"};
    static const std::set<std::string> textual={"text","bpchar","name"};
    static const std::set<std::string> temporal={"date","timestamp","timestamptz"};
    const bool numbers=numeric.count(binding.leftType) && numeric.count(binding.rightType);
    const bool strings=textual.count(binding.leftType) && textual.count(binding.rightType);
    const bool timestamps=temporal.count(binding.leftType) && temporal.count(binding.rightType);
    const bool same=binding.leftType==binding.rightType &&
        (binding.leftType=="oid" || binding.leftType=="boolean" || binding.leftType=="\"char\"" || binding.leftType=="uuid" || binding.leftType=="bytea" ||
         binding.leftType=="jsonb" || binding.leftType=="inet" ||
         binding.leftType=="time" || binding.leftType=="timetz" || binding.leftType=="interval" || binding.leftType=="record" ||
         binding.leftType=="macaddr" || binding.leftType=="macaddr8" || binding.leftType=="pg_lsn" ||
         isBitStringTypeName(binding.leftType) || common_type_detail::array(binding.leftType));
    if (!operations.count(binding.op) || (!numbers && !strings && !timestamps && !same))
        throw DbError("42883","operator does not exist: " + binding.leftType + " " + rawOp + " " + binding.rightType);
    binding.identity="builtin-comparison:"+binding.op+"("+binding.leftType+","+binding.rightType+")";
    binding.strict=true;
    // Capability is attached to the resolved typed implementation. Unknown
    // operators/custom datatypes never reach an equality/hash fallback.
    binding.hashable=binding.op=="=" && (numbers || strings || binding.leftType=="oid" || binding.leftType=="boolean" || binding.leftType=="\"char\"" ||
        binding.leftType=="interval" || isBitStringTypeName(binding.leftType));
    return binding;
}

static ExprValue castBuiltinOid(const ExprValue& value, const std::string& sourceType);

ExprValue ExprEvaluator::coerceComparison(const QueryComparisonBinding& binding,
    const ExprValue& value, bool left) const {
    if (binding.identity.empty() || !binding.strict) throw DbError("XX000","comparison has no prepared implementation");
    const auto& target=left?binding.leftType:binding.rightType;
    ExprValue result=value;
    const auto source=common_type_detail::canonical(value.typeName);
    if(source!=target) {
        if(value.isNull)result=ExprValue(target,"",true);
        else if (target == "oid" && binding.identity.rfind("builtin-comparison:", 0) == 0 &&
                 (isIntegerTypeName(source) || source == "unknown"))
            // The operator already chose the built-in OID type.
            result = castBuiltinOid(value, source);
        else if(source=="real" && target=="double precision")
            result=ExprValue(target,formatFloatingCastValue(static_cast<double>(parseRealCastValue(value))));
        else if(target=="bpchar")result.typeName=target; // implicit, unconstrained CHAR
        else if(target=="bit") {
            // Operator input conversion is unconstrained, not explicit
            // ::BIT's default BIT(1). Validate through the real VARBIT
            // codec and retain every bit, including empty/leading zeroes.
            result=evalCast(nullptr,RowContext{},value,"bit varying");
        }
        else result=evalCast(nullptr,RowContext{},value,
            target == "pg_lsn[]" ? "pg_catalog.pg_lsn[]" : target);
    }
    result.typeName=target;
    if (!binding.collation.empty()) {
        result.collation = binding.collation;
        result.collationUsesSystemLocale = binding.collationUsesSystemLocale;
    }
    return result;
}
ExprValue ExprEvaluator::comparePrepared(const QueryComparisonBinding& binding,
    const ExprValue& left, const ExprValue& right) const {
    if (isNamedRecordArrayComparison(binding)) {
        if (left.isNull || right.isNull) return ExprValue("boolean", "", true);
        const auto a = left.compound ? left.compound->type : DatumTypePtr{};
        const auto b = right.compound ? right.compound->type : DatumTypePtr{};
        if (!namedRecordArrayElement(a) || !namedRecordArrayElement(b) || a->actualOid != b->actualOid ||
            std::string_view(binding.identity).substr(namedRecordArrayComparison.size()) != std::to_string(a->actualOid))
            throw DbError("42804", "record array comparison lost its declared element type");
        return comparisonResult(binding.op, compareArrayValuesImpl(left, right, isEqualityComparison(binding.op)));
    }
    // Native OID and internal "char" inputs need no coercion or locale
    // lookup. Use the same datum decoders as the generic comparison path.
    if ((left.typeName == "oid" || left.typeName == "\"char\"") &&
        left.typeName == right.typeName && left.typeName == binding.leftType &&
        right.typeName == binding.rightType && binding.strict && !binding.enumTypeOid &&
        binding.identity.rfind("builtin-comparison:", 0) == 0 &&
        !left.recordFields && !right.recordFields && !left.compound && !right.compound) {
        if (left.isNull || right.isNull) return ExprValue("boolean", "", true);
        const auto number = [](const ExprValue& value) -> Oid {
            if (value.typeName == "\"char\"") return parseInternalCharByte(value.value);
            return value.objectOid ? *value.objectOid : regtype_detail::numericOid(value.value);
        };
        const auto a = number(left), b = number(right);
        return comparisonResult(binding.op, (a > b) - (a < b));
    }
    const auto signedInteger = [](std::string_view type) {
        return type == "smallint" || type == "integer" || type == "bigint";
    };
    if (left.typeName == binding.leftType && right.typeName == binding.rightType &&
        signedInteger(left.typeName) && signedInteger(right.typeName) &&
        binding.strict && binding.identity.rfind("builtin-comparison:", 0) == 0) {
        if (left.isNull || right.isNull) return ExprValue("boolean", "", true);
        // These inputs already have the resolved integer types. Compare
        // their complete decimal spellings without constructing Numeric
        // values. Nonstandard spellings keep the existing coercion path.
        int64_t a = 0, b = 0;
        const auto* leftEnd = left.value.data() + left.value.size();
        const auto* rightEnd = right.value.data() + right.value.size();
        const auto parsedLeft = std::from_chars(left.value.data(), leftEnd, a);
        const auto parsedRight = std::from_chars(right.value.data(), rightEnd, b);
        if (parsedLeft.ec == std::errc{} && parsedLeft.ptr == leftEnd &&
            parsedRight.ec == std::errc{} && parsedRight.ptr == rightEnd)
            return comparisonResult(binding.op, (a > b) - (a < b));
    }
    const auto hasTextRepresentation = [](const ExprValue& value) {
        return value.isNull || value.typeName == "text" || value.typeName == "varchar" ||
            value.typeName == "character varying";
    };
    if (!binding.collation.empty() && binding.strict && binding.identity.rfind("builtin-comparison:", 0) == 0 &&
        !binding.enumTypeOid && binding.leftType == "text" && binding.rightType == "text" &&
        hasTextRepresentation(left) && hasTextRepresentation(right)) {
        // TEXT and VARCHAR have the same text representation. A bound
        // comparator already supplies the effective collation for both.
        if (left.isNull || right.isNull) return ExprValue("boolean", "", true);
        const auto collation = binding.collationUsesSystemLocale
            ? binding.collation : collation::normalizeName(binding.collation);
        return comparisonResult(binding.op, compareTextWithCollation(left.value, right.value,
            collation, binding.collationUsesSystemLocale, isEqualityComparison(binding.op)));
    }
    const auto a=coerceComparison(binding,left,true),b=coerceComparison(binding,right,false);
    if(a.isNull || b.isNull)return ExprValue("boolean","",true);
    if(binding.enumTypeOid) {
        const auto rank=[&](const ExprValue& value) {
            const auto found=std::find(binding.enumLabels.begin(),binding.enumLabels.end(),value.value);
            if(found==binding.enumLabels.end())
                throw DbError("22P02","invalid input value for enum "+binding.leftType+": "+value.value);
            return found-binding.enumLabels.begin();
        };
        const auto x=rank(a),y=rank(b);
        const bool truth=binding.op=="="?x==y:binding.op=="<>"?x!=y:
            binding.op=="<"?x<y:binding.op==">"?x>y:binding.op=="<="?x<=y:x>=y;
        return ExprValue("boolean",truth?"t":"f");
    }
    const auto floating=[](const std::string& type){return type=="real" || type=="double precision";};
    if(floating(binding.leftType) && floating(binding.rightType)) {
        const double x=binding.leftType=="real"?static_cast<double>(parseRealCastValue(a)):parseDoubleCastValue(a);
        const double y=binding.rightType=="real"?static_cast<double>(parseRealCastValue(b)):parseDoubleCastValue(b);
        // PostgreSQL orders NaN above non-NaN and treats two NaNs as equal.
        const int comparison=compareOrderedFloats(x,y);
        const bool truth=binding.op=="="?comparison==0:binding.op=="<>"?comparison!=0:
            binding.op=="<"?comparison<0:binding.op==">"?comparison>0:
            binding.op=="<="?comparison<=0:comparison>=0;
        return ExprValue("boolean",truth?"t":"f");
    }
    return applyComparison(binding.op,a,b);
}
std::string ExprEvaluator::comparisonHashKey(const QueryComparisonBinding& binding,
    const ExprValue& value, bool left) {
    if (!binding.hashable || !binding.strict || binding.identity.empty() || value.isNull)
        throw DbError("XX000","comparison has no non-NULL hash implementation");
    const auto type=common_type_detail::canonical(value.typeName);
    if (type!=(left?binding.leftType:binding.rightType)) throw DbError("XX000","comparison hash received an uncoerced cell");
    if (type=="\"char\"") return "internal-char:"+std::to_string(parseInternalCharByte(value.value));
    if(type=="oid")return "oid:"+std::to_string(value.objectOid?*value.objectOid:regtype_detail::numericOid(value.value));
    static const std::set<std::string> numeric={"smallint","integer","bigint","real","double precision","numeric"};
    if(type=="real" || type=="double precision") {
        double number=type=="real"?static_cast<double>(parseRealCastValue(value)):parseDoubleCastValue(value);
        if(number==0)number=0; // signed zeros are operator-equal
        return "float:"+formatFloatingCastValue(number);
    }
    if(type=="interval") {
        __int128 number=preparedIntervalValue(value);
        const bool negative=number<0;if(negative)number=-number;
        std::string key;
        do{key.push_back('0'+number%10);number/=10;}while(number);
        if(negative)key.push_back('-');std::reverse(key.begin(),key.end());return "interval:"+key;
    }
    Column column;
    const auto hashType=numeric.count(type)?"numeric":type=="boolean"?"boolean":"text";
    const auto error=TypeRegistry::instance().resolveColumnType(column,hashType,{},false);
    if (!error.empty()) throw DbError("XX000",error);
    column.collation=binding.collation.empty()?value.collation:binding.collation;
    std::string text=value.value;
    if(type=="bpchar")while(!text.empty() && text.back()==' ')text.pop_back();
    return StorageEngine::groupingValueKey(column,text,false);
}

// ----------------------------------------------------------------------------
// Arithmetic
// ----------------------------------------------------------------------------

static bool isIntegralPowerText(const std::string& text) {
    if (text.empty()) return false;
    size_t index = (text.front() == '+' || text.front() == '-') ? 1 : 0;
    if (index == text.size()) return false;
    for (; index < text.size(); ++index) {
        if (text[index] < '0' || text[index] > '9') return false;
    }
    return true;
}

static int numericPowerDisplayScale(long double value) {
    if (value == 0) return 16;
    if (!std::isfinite(value)) return 0;
    const int integerDigits = static_cast<int>(
        std::floor(std::log10(std::fabs(value)))) + 1;
    return std::max(0, 17 - integerDigits);
}

static ExprValue evaluateNumericPowerOperator(const ExprValue& left,
                                              const ExprValue& right) {
    const auto base = tryParseNumeric(left.value);
    const auto exponent = tryParseNumeric(right.value);
    if (!base || !exponent) return ExprValue("numeric", "", true);

    try {
        long long integerExponent = 0;
        if (parseInt64Exact(right.value, integerExponent) &&
            integerExponent >= -1000 && integerExponent <= 1000) {
            if (base->sign() == 0 && integerExponent < 0) {
                throw DbError("2201F", "zero raised to a negative power is undefined");
            }

            uint64_t magnitude = integerExponent < 0
                ? static_cast<uint64_t>(-(integerExponent + 1)) + 1
                : static_cast<uint64_t>(integerExponent);
            Numeric result(1);
            Numeric factor = *base;
            while (magnitude != 0) {
                if ((magnitude & 1U) != 0) result = result * factor;
                magnitude >>= 1U;
                if (magnitude != 0) factor = factor * factor;
            }
            if (integerExponent < 0) result = Numeric(1) / result;
            if (!result.isFinite())
                return ExprValue("numeric", result.toString(), false);
            const std::string resultText = result.toString();
            if (isIntegralPowerText(left.value) &&
                isIntegralPowerText(right.value) &&
                resultText.find('.') == std::string::npos) {
                return ExprValue("numeric", resultText, false);
            }
            const long double approximate =
                std::strtold(resultText.c_str(), nullptr);
            return ExprValue(
                "numeric",
                result.withScale(
                    numericPowerDisplayScale(approximate)).toString(),
                false);
        }

        const long double baseValue =
            std::strtold(left.value.c_str(), nullptr);
        const long double exponentValue =
            std::strtold(right.value.c_str(), nullptr);
        if (baseValue == 0 && exponentValue < 0) {
            throw DbError("2201F", "zero raised to a negative power is undefined");
        }
        if (baseValue < 0 && std::isfinite(exponentValue) &&
            std::trunc(exponentValue) != exponentValue) {
            throw DbError("2201F", "a negative number raised to a non-integer power yields a complex result");
        }

        const long double result = std::pow(baseValue, exponentValue);
        if (std::isnan(result)) return ExprValue("numeric", "NaN", false);
        if (std::isinf(result)) {
            if (std::isfinite(baseValue) && std::isfinite(exponentValue)) {
                throw DbError("22003", "numeric value out of range");
            }
            return ExprValue(
                "numeric", std::signbit(result) ? "-Infinity" : "Infinity",
                false);
        }

        std::ostringstream output;
        output << std::fixed
               << std::setprecision(numericPowerDisplayScale(result))
               << result;
        return ExprValue("numeric", output.str(), false);
    } catch (const NumericRangeError&) {
        throw DbError("22003", "numeric value out of range");
    } catch (const std::invalid_argument&) {
        throw DbError("22003", "numeric value out of range");
    }
}

static float parseRealCastValue(const ExprValue& value);
static double parseDoubleCastValue(const ExprValue& value);
template <typename Floating>
static std::string formatFloatingCastValue(Floating value);

// Shift by decimal bytes without rounding the offset before adding it.
// Return no value for spellings that require the NUMERIC input parser.
static std::optional<uint64_t> shiftWalDecimal(uint64_t position, std::string_view bytes,
                                               bool subtract) {
    if (bytes.empty()) return std::nullopt;
    const bool negative = bytes.front() == '-';
    if (negative || bytes.front() == '+') bytes.remove_prefix(1);
    if (bytes.empty()) return std::nullopt;
    const auto point = bytes.find('.');
    const auto whole = bytes.substr(0, point);
    uint64_t magnitude = 0;
    const auto parsed = std::from_chars(whole.data(), whole.data() + whole.size(), magnitude);
    if (parsed.ptr != whole.end() || parsed.ec == std::errc::invalid_argument) return std::nullopt;
    const auto fraction = point == std::string_view::npos ? std::string_view{} : bytes.substr(point + 1);
    if (!std::all_of(fraction.begin(), fraction.end(), [](char ch) { return ch >= '0' && ch <= '9'; }))
        return std::nullopt;
    const bool atLeastHalf = !fraction.empty() && fraction.front() >= '5';
    const bool down = negative != subtract;
    const auto room = down ? position : std::numeric_limits<uint64_t>::max() - position;
    if (parsed.ec == std::errc::result_out_of_range || magnitude > room ||
        (atLeastHalf && magnitude == room)) throw DbError("22023", "pg_lsn out of range");
    if (!down) return position + magnitude + atLeastHalf;
    const bool moreThanHalf = atLeastHalf && (fraction.front() > '5' ||
        fraction.find_first_not_of('0', 1) != std::string_view::npos);
    return position - magnitude - moreThanHalf;
}

static uint64_t shiftWalPosition(uint64_t position, const std::string& bytes, bool subtract) {
    if (const auto result = shiftWalDecimal(position, bytes, subtract)) return *result;
    try {
        const Numeric offset(bytes);
        if (offset.isNaN()) throw DbError("0A000", subtract ? "cannot subtract NaN from pg_lsn"
                                                            : "cannot add NaN to pg_lsn");
        if (offset.isInfinite()) throw DbError("0A000", "cannot convert infinity to pg_lsn");
        return shiftWalDecimal(position, offset.toString(), subtract).value();
    } catch (const NumericRangeError&) {
        throw DbError("22003", "numeric value out of range");
    } catch (const std::invalid_argument&) {
        throw DbError("22P02", "invalid input syntax for type numeric: \"" + bytes + "\"");
    }
}

ExprValue ExprEvaluator::applyArithmetic(const std::string& op,
                                         const ExprValue& l,
                                         const ExprValue& r) {
    if (l.typeName == "pg_lsn" || r.typeName == "pg_lsn") {
        const auto wal = arithmetic_detail::walPositionOperands(op,
            arithmetic_detail::numericTypeName(l.typeName), arithmetic_detail::numericTypeName(r.typeName));
        if (l.isNull || r.isNull) return ExprValue(wal->result, "", true);
        if (op == "-" && std::string_view(wal->right) == "pg_catalog.pg_lsn")
            return ExprValue("numeric", pg_lsn::difference(pg_lsn::require(l.value), pg_lsn::require(r.value)));
        const bool positionOnLeft = l.typeName == "pg_lsn";
        const auto position = pg_lsn::require(positionOnLeft ? l.value : r.value);
        const auto result = shiftWalPosition(position, positionOnLeft ? r.value : l.value, op == "-");
        return ExprValue("pg_lsn", pg_lsn::format(result));
    }
    const auto integerWidth = arithmetic_detail::integerWidth;
    const int leftIntegerWidth = integerWidth(l.typeName);
    const int rightIntegerWidth = integerWidth(r.typeName);
    const int resultIntegerWidth = std::max(leftIntegerWidth, rightIntegerWidth);
    const auto integerType = arithmetic_detail::integerTypeName;
    const auto floatingWidth = arithmetic_detail::floatingWidth;
    const auto unknownFloatingOperand = [](const std::string& type) {
        const std::string name = toLower(type);
        return name.empty() || name == "unknown" || name == "character varying";
    };
    const auto numericFloatingOperand = [&](const std::string& type) {
        const std::string name = toLower(type);
        return floatingWidth(type) || integerWidth(type) ||
            name == "numeric" || name == "decimal" || unknownFloatingOperand(type);
    };
    const int leftFloatingWidth = floatingWidth(l.typeName);
    const int rightFloatingWidth = floatingWidth(r.typeName);
    const bool floatingOperands = (leftFloatingWidth || rightFloatingWidth) &&
        numericFloatingOperand(l.typeName) && numericFloatingOperand(r.typeName);
    const auto arithmeticResultType = arithmetic_detail::resultType(op, l.typeName, r.typeName, true);
    const bool singlePrecision = arithmeticResultType && *arithmeticResultType == "real";
    if ((leftFloatingWidth || rightFloatingWidth) && op == "%")
        throw DbError("42883", "operator does not exist for floating operands");
    if (l.isNull || r.isNull) {
        if (arithmeticResultType) return ExprValue(*arithmeticResultType, "", true);
        return ExprValue(l.typeName, "", true);
    }

    // Interval arithmetic (PostgreSQL semantics):
    //   timestamp/date ± interval -> timestamp/date (months/days calendar-wise)
    //   interval ± interval       -> interval
    //   interval * n, n * interval, interval / n -> interval
    auto isTsLike = [](const ExprValue& v) {
        std::string t = toLower(v.typeName);
        if (t == "timestamp" || t == "timestamptz" || t == "date" ||
            t == "datetime")
            return true;
        if (!t.empty()) return false;
        // Untyped: does it parse as 'YYYY-M-D[ H:M:S]'?
        int Y = 0, Mo = 0, D = 0;
        return std::sscanf(v.value.c_str(), "%d-%d-%d", &Y, &Mo, &D) == 3 &&
               Y >= 1 && Mo >= 1 && Mo <= 12 && D >= 1 && D <= 31;
    };
    std::string lt = toLower(l.typeName), rt = toLower(r.typeName);
    // date +/- integer days (PG: date '2024-03-15' + 7 -> 2024-03-22) and
    // date - date -> integer day count (PG: 14).
    {
        auto isPureInt = [](const ExprValue& v) {
            return !v.value.empty() &&
                   v.value.find_first_not_of("0123456789-+") == std::string::npos &&
                   v.value != "-" && v.value != "+";
        };
        const bool lDate = (lt == "date");
        const bool rDate = (rt == "date");
        const bool lInt = isPureInt(l) && !lDate;
        const bool rInt = isPureInt(r) && !rDate;
        if (op == "+" && ((lDate && rInt) || (lInt && rDate))) {
            const ExprValue& dv = lDate ? l : r;
            long long days = 0;
            const bool parsed =
                parseInt64Exact((lDate ? r : l).value, days);
            const std::string shifted =
                parsed ? shiftDateByDays(dv.value, days, true) : "";
            return ExprValue("date", shifted, shifted.empty());
        }
        if (op == "-" && lDate && rDate) {
            int Y1 = 0, M1 = 0, D1 = 0, Y2 = 0, M2 = 0, D2 = 0;
            if (std::sscanf(l.value.substr(0, 10).c_str(), "%d-%d-%d", &Y1, &M1, &D1) == 3 &&
                std::sscanf(r.value.substr(0, 10).c_str(), "%d-%d-%d", &Y2, &M2, &D2) == 3) {
                long long diff = civilToDays(Y1, M1, D1) -
                                 civilToDays(Y2, M2, D2);
                return ExprValue("int4", std::to_string(diff), false);
            }
        }
        // timestamp - timestamp -> interval (PG: "1 day 00:30:00").
        // Only when both sides are timestamp-typed (cast or column), so
        // unknown/unknown text keeps the 42725 ambiguity error.
        if (op == "-" && (lt == "timestamp" || lt == "timestamptz" || lt == "datetime") &&
            (rt == "timestamp" || rt == "timestamptz" || rt == "datetime")) {
            const auto leftTimestamp = parseComparableTimestamp(
                l.value, lt == "timestamptz");
            const auto rightTimestamp = parseComparableTimestamp(
                r.value, rt == "timestamptz");
            if (!leftTimestamp || !rightTimestamp ||
                leftTimestamp->infinity != 0 ||
                rightTimestamp->infinity != 0) {
                return ExprValue("interval", "", true);
            }
            constexpr long long microsPerDay = 86400000000LL;
            const long long difference = leftTimestamp->micros -
                                         rightTimestamp->micros;
            const long long days = difference / microsPerDay;
            const long long micros = difference % microsPerDay;
            return ExprValue(
                "interval", intervalToText(0, days, micros), false);
        }
        if (op == "-" && lDate && rInt) {
            long long days = 0;
            const bool parsed = parseInt64Exact(r.value, days);
            const std::string shifted =
                parsed ? shiftDateByDays(l.value, days, false) : "";
            return ExprValue("date", shifted, shifted.empty());
        }
    }
    bool lIv = (lt == "interval"), rIv = (rt == "interval");    if (!lIv && !rIv && (op == "+" || op == "-") && isTsLike(l)) {
        // 'timestamp' + '1 day' style: the untyped operand is an interval
        // literal quoted as a string.
        IntervalParts iv = parseIntervalText(r.value);
        rIv = iv.ok;
    } else if (!lIv && !rIv && op == "+" && isTsLike(r)) {
        IntervalParts iv = parseIntervalText(l.value);
        lIv = iv.ok;
    }
    if (lIv || rIv) {
        const auto shiftedTimestampValue = [](const ExprValue& source,
                                              std::string shifted) {
            const std::string sourceType = toLower(source.typeName);
            const bool withTimeZone = sourceType == "timestamptz" ||
                sourceType == "timestamp with time zone";
            const std::string resultType = withTimeZone
                ? "timestamptz" : "timestamp";
            if (shifted.empty()) return ExprValue(resultType, "", true);
            if (withTimeZone) shifted += "+00";
            return ExprValue(resultType, std::move(shifted), false);
        };
        if (op == "*" || op == "/") {
            IntervalParts iv;
            double k = 0;
            if (lIv && !rIv) {
                iv = parseIntervalText(l.value);
                k = scalarDoubleArgument(r);
            } else if (rIv && !lIv && op == "*") {
                iv = parseIntervalText(r.value);
                k = scalarDoubleArgument(l);
            } else {
                return ExprValue("interval", "", true);
            }
            if (!iv.ok) return ExprValue("interval", "", true);
            if (op == "/" && k == 0)
                throw DbError("22012",
                    "division by zero");
            if (op == "/") {
                long long months = 0, days = 0, micros = 0;
                if (!divideIntervalFields(iv, k, months, days, micros))
                    throw DbError("22008", "interval out of range");
                return ExprValue("interval", formatIntervalInput(months, days, micros, true), false);
            }
            const long double scale = op == "*"
                ? static_cast<long double>(k)
                : 1.0L / static_cast<long double>(k);
            long long months = 0;
            long long days = 0;
            long long micros = 0;
            if (!scaleIntervalField(iv.months, scale, months, true) ||
                !scaleIntervalField(iv.days, scale, days, true) ||
                !scaleIntervalField(iv.micros, scale, micros)) {
                throw DbError("22008", "interval out of range");
            }
            return ExprValue("interval",
                             intervalToText(months, days, micros), false);
        }
        if (lIv && rIv) {
            IntervalParts a = parseIntervalText(l.value);
            IntervalParts b = parseIntervalText(r.value);
            if (!a.ok || !b.ok) return ExprValue("interval", "", true);
            const bool subtract = op == "-";
            long long mm = 0;
            long long dd = 0;
            long long us = 0;
            if (!combineIntervalField(a.months, b.months, subtract, mm, true) ||
                !combineIntervalField(a.days, b.days, subtract, dd, true) ||
                !combineIntervalField(a.micros, b.micros, subtract, us)) {
                throw DbError("22008", "interval out of range");
            }
            return ExprValue("interval", intervalToText(mm, dd, us), false);
        }
        if (lIv && op == "+") {
            IntervalParts iv = parseIntervalText(l.value);
            if (!iv.ok || !isTsLike(r)) return ExprValue("timestamp", "", true);
            std::string shifted = timestampShift(r.value, iv, true);
            return shiftedTimestampValue(r, std::move(shifted));
        }
        if (rIv) {
            IntervalParts iv = parseIntervalText(r.value);
            if (!iv.ok || !isTsLike(l)) return ExprValue("timestamp", "", true);
            std::string shifted = timestampShift(l.value, iv, op == "+");
            return shiftedTimestampValue(l, std::move(shifted));
        }
        return ExprValue("timestamp", "", true);
    }

    // PG operator resolution for string/number mixes (SQLSTATE-correct):
    //   unknown + unknown        -> 42725 operator is not unique
    //   int + unknown            -> strict int parse of the unknown (22P02)
    //   numeric + unknown        -> numeric parse of the unknown (22P02)
    auto isTextyType = [](const std::string& t) {
        std::string tl = toLower(t);
        return tl.empty() || tl == "unknown" || tl == "character varying" ||
               tl == "varchar" || tl.rfind("character", 0) == 0 || tl == "text";
    };
    if (isTextyType(l.typeName) && isTextyType(r.typeName)) {
        throw DbError("42725", "operator is not unique: unknown " + op +
                                 " unknown");
    }
    auto strictIntErr = [](const std::string& v) {
        throw DbError("22P02", std::string("invalid input syntax for type integer: ") +
                                 std::string(1, 34) + v + std::string(1, 34));
    };
    auto isIntTyped = [](const std::string& t) {
        std::string tl = toLower(t);
        return tl == "integer" || tl == "int" || tl == "int2" || tl == "int4" ||
               tl == "int8" || tl == "bigint" || tl == "smallint";
    };
    if (isTextyType(l.typeName) != isTextyType(r.typeName)) {
        const ExprValue& tv = isTextyType(l.typeName) ? l : r;
        const ExprValue& ov = isTextyType(l.typeName) ? r : l;
        if (isIntTyped(ov.typeName)) {
            auto c2 = [](const std::string& s) {
                if (s.empty()) return false;
                size_t i2 = (s[0] == 45 || s[0] == 43) ? 1 : 0;
                if (i2 == s.size()) return false;
                for (size_t k2 = i2; k2 < s.size(); ++k2)
                    if (s[k2] < 48 || s[k2] > 57) return false;
                return true;
            };
            if (!c2(tv.value)) strictIntErr(tv.value);
        }
    }
    // Exact arithmetic when either side carries a decimal-capable type
    // (numeric/decimal/float).  Integer op integer stays integer-typed, as
    // in PostgreSQL ("id + 10" on int4 returns int4, not numeric).
    auto isDecimalTyped = [](const std::string& t) {
        std::string tl = toLower(t);
        return tl == "numeric" || tl == "decimal" ||
               tl == "double precision" || tl == "float" || tl == "float8" ||
               tl == "real" || tl == "float4";
    };
    auto isFloatingTyped = [](const std::string& type) {
        const std::string lowered = toLower(type);
        return lowered == "double precision" || lowered == "float" ||
               lowered == "double" || lowered == "float8" || lowered == "real" ||
               lowered == "float4";
    };
    const bool floatingPower =
        op == "^" &&
        (isFloatingTyped(l.typeName) || isFloatingTyped(r.typeName));
    const bool leftMoney = toLower(l.typeName) == "money";
    const bool rightMoney = toLower(r.typeName) == "money";
    if (leftMoney || rightMoney) {
        const auto leftCash = leftMoney ? tryParseMoney(l.value)
                                        : std::optional<Money>{};
        const auto rightCash = rightMoney ? tryParseMoney(r.value)
                                          : std::optional<Money>{};
        if ((leftMoney && !leftCash) || (rightMoney && !rightCash)) {
            throw DbError("22P02",
                "invalid input syntax for type money");
        }
        const std::string locale = StorageEngine::getMoneyLocale();
        if ((op == "+" || op == "-") && leftMoney && rightMoney) {
            const __int128 result = op == "+"
                ? static_cast<__int128>(leftCash->minorUnits()) +
                      rightCash->minorUnits()
                : static_cast<__int128>(leftCash->minorUnits()) -
                      rightCash->minorUnits();
            if (result < std::numeric_limits<int64_t>::min() ||
                result > std::numeric_limits<int64_t>::max()) {
                throw DbError("22003",
                    "money out of range");
            }
            return ExprValue(
                "money", Money(static_cast<int64_t>(result)).format(locale),
                false);
        }
        if (op == "/" && leftMoney && rightMoney) {
            if (rightCash->minorUnits() == 0) {
                throw DbError("22012",
                    "division by zero");
            }
            const double quotient =
                static_cast<double>(leftCash->minorUnits()) /
                static_cast<double>(rightCash->minorUnits());
            char text[64];
            const auto converted = std::to_chars(
                text, text + sizeof(text), quotient,
                std::chars_format::general);
            if (converted.ec != std::errc()) {
                throw DbError("XX000",
                    "money division failed");
            }
            return ExprValue(
                "double precision", std::string(text, converted.ptr), false);
        }
        if ((op == "*" || op == "/") && leftMoney != rightMoney &&
            (leftMoney || op == "*")) {
            const ExprValue& numericOperand = leftMoney ? r : l;
            auto numeric = tryParseNumeric(numericOperand.value);
            if (!numeric) {
                throw DbError("22P02",
                    "invalid input syntax for type numeric");
            }
            if (op == "/" && numeric->isFinite() && numeric->sign() == 0) {
                throw DbError("22012",
                    "division by zero");
            }
            Numeric cashValue(
                (leftMoney ? *leftCash : *rightCash).decimalString(locale));
            Numeric result = op == "*" ? cashValue * *numeric
                                        : cashValue / *numeric;
            Money rounded;
            if (!result.isFinite() ||
                !Money::parseDecimal(result.toString(), rounded, locale)) {
                throw DbError("22003",
                    "money out of range");
            }
            return ExprValue("money", rounded.format(locale), false);
        }
        throw DbError("42883",
            "operator does not exist for money operands");
    }
    if ((leftFloatingWidth || rightFloatingWidth) &&
        (op == "+" || op == "-" || op == "*" || op == "/")) {
        if (!floatingOperands)
            throw DbError("42883", "operator does not exist for floating operands");
        // REAL+REAL uses float4. Mixed REAL with integer/numeric selects
        // float8, but first restore each REAL's binary float4 datum before
        // widening; its shortest decimal text is not the same double value.
        const auto applyFloating = [&](auto a, auto b) -> ExprValue {
            using Floating = decltype(a);
            Floating result = 0;
            if (op == "+") result = a + b;
            else if (op == "-") result = a - b;
            else if (op == "*") result = a * b;
            else {
                // PostgreSQL propagates a NaN dividend even for signed zero.
                if (b == 0 && !std::isnan(a))
                    throw DbError("22012", "division by zero");
                result = a / b;
            }
            if ((std::isinf(result) && std::isfinite(a) && std::isfinite(b)) ||
                ((op == "*" || op == "/") && result == 0 && a != 0 && b != 0 &&
                 std::isfinite(a) && std::isfinite(b)))
                throw DbError("22003", "floating value out of range");
            return ExprValue(singlePrecision ? "real" : "double precision",
                             formatFloatingCastValue(result), false);
        };
        if (singlePrecision)
            return applyFloating(parseRealCastValue(l), parseRealCastValue(r));
        const auto doubleOperand = [&](const ExprValue& value) {
            return floatingWidth(value.typeName) == 1
                ? static_cast<double>(parseRealCastValue(value))
                : parseDoubleCastValue(value);
        };
        return applyFloating(doubleOperand(l), doubleOperand(r));
    }
    if ((isDecimalTyped(l.typeName) || isDecimalTyped(r.typeName)) &&
        !floatingPower) {
        auto nl = tryParseNumeric(l.value);
        auto nr = tryParseNumeric(r.value);
        if (nl && nr) {
            try {
                if (op == "^") return evaluateNumericPowerOperator(l, r);
                Numeric res;
                if (op == "+") res = *nl + *nr;
                else if (op == "-") res = *nl - *nr;
                else if (op == "*") res = *nl * *nr;
                else if (op == "/") {
                    if (!nl->isNaN() && nr->isFinite() && nr->sign() == 0)
                        throw DbError("22012", "division by zero");
                    res = *nl / *nr;
                }
                else if (op == "%") {
                    if (nl->isNaN() || nr->isNaN()) {
                        res = Numeric::nan();
                    } else if (nr->isFinite() && nr->sign() == 0) {
                        throw DbError("22012", "division by zero");
                    } else if (nl->isInfinite()) {
                        res = Numeric::nan();
                    } else if (nr->isInfinite()) {
                        res = *nl;
                    } else {
                        res = nl->exactRemainder(*nr);
                    }
                }
                else return ExprValue("numeric", "", true);
                // Exponents contribute to decimal scale, not to the count of
                // characters after '.'. Preserve zero/trailing-zero scale too.
                const int tsL = numericTextScale(l.value, *nl);
                const int tsR = numericTextScale(r.value, *nr);
                if (op == "/")
                    return ExprValue("numeric", res.toString(), false);
                int target = std::max(tsL, tsR);
                if (op == "*") target = tsL + tsR;
                // Numeric renders the requested scale itself; appending zeros
                // here would also corrupt NaN and Infinity spellings.
                return ExprValue("numeric", res.withScale(target).toString(), false);
            } catch (const NumericRangeError&) {
                // Do not lose an arithmetic range failure in the expression
                // receiver: in particular, DEFAULT must not store its SQL text.
                throw DbError("22003", "numeric value out of range");
            }
        }
    }

    bool floatResult = l.value.find('.') != std::string::npos ||
                       r.value.find('.') != std::string::npos ||
                       isFloatingTyped(l.typeName) || isFloatingTyped(r.typeName) ||
                       toLower(l.typeName) == "numeric" || op == "^";

    // A bare decimal literal ("1.5") is NUMERIC in PG even when untyped
    // here: route decimal-point values through exact Numeric arithmetic
    // (select 1.5/1 -> 1.50000000000000000000 via select_div_scale).
    if (floatResult && op != "^" &&
        !isDecimalTyped(l.typeName) && !isDecimalTyped(r.typeName)) {
        auto nl2 = tryParseNumeric(l.value);
        auto nr2 = tryParseNumeric(r.value);
        if (nl2 && nr2) {
            try {
                Numeric res;
                if (op == "+") res = *nl2 + *nr2;
                else if (op == "-") res = *nl2 - *nr2;
                else if (op == "*") res = *nl2 * *nr2;
                else if (op == "/") {
                    if (!nl2->isNaN() && nr2->isFinite() && nr2->sign() == 0)
                        throw DbError("22012", "division by zero");
                    res = *nl2 / *nr2;
                } else return ExprValue("numeric", "", true);
                return ExprValue("numeric", res.toString(), false);
            } catch (const NumericRangeError&) {
                throw DbError("22003", "numeric value out of range");
            }
        }
    }

    if (floatResult) {
        const auto powerOperand = [&](const ExprValue& value) {
            return floatingWidth(value.typeName) == 1
                ? static_cast<double>(parseRealCastValue(value))
                : parseDoubleCastValue(value);
        };
        double a = floatingOperands ? powerOperand(l) : scalarDoubleArgument(l);
        double b = floatingOperands ? powerOperand(r) : scalarDoubleArgument(r);
        double res = 0;
        if (op == "+") res = a + b;
        else if (op == "-") res = a - b;
        else if (op == "*") res = a * b;
        else if (op == "/") {
            if (b == 0 && !std::isnan(a)) throw DbError("22012", "division by zero");
            res = a / b;
        }
        else if (op == "%") {
            if (b == 0)
                throw DbError("22012",
                    "division by zero");
            res = std::fmod(a, b);
        }
        else if (op == "^") {
            if ((a == 0 && b < 0) ||
                (a < 0 && std::isfinite(b) && std::trunc(b) != b)) {
                throw DbError("2201F",
                    "invalid argument for power function");
            }
            res = std::pow(a, b);
            if (std::isnan(res) && std::isfinite(a) && std::isfinite(b)) {
                throw DbError("2201F",
                    "invalid argument for power function");
            }
            if (std::isinf(res) && std::isfinite(a) && std::isfinite(b)) {
                throw DbError("22003",
                    "numeric value out of range");
            }
        }
        // PostgreSQL float8 output: shortest decimal string that round-trips
        // to the same double (extra_float_digits >= 1 semantics).  A plain
        // ostringstream insert would truncate to 6 significant digits.
        if (std::floor(res) == res && std::isfinite(res) &&
            res >= -9.007199254740992e15 && res <= 9.007199254740992e15) {
            // Integral values print without a fractional part, like PG.
            char buf[32];
            std::snprintf(buf, sizeof(buf), "%.0f", res);
            return ExprValue("double precision", buf, false);
        }
        for (int prec = 15; prec <= 17; ++prec) {
            std::ostringstream oss;
            oss << std::setprecision(prec) << res;
            double back = 0;
            std::istringstream iss(oss.str());
            iss >> back;
            if (back == res) {
                return ExprValue("double precision", oss.str(), false);
            }
        }
        std::ostringstream oss;
        oss << std::setprecision(17) << res;
        return ExprValue("double precision", oss.str(), false);
    }

    // PG int coercion is strict: an operand that does not fully parse as an
    // integer (untyped date-like or fraction text) raises 22P02 instead of
    // being atoi-truncated to a prefix.  Decimal-looking operands were
    // already routed to the numeric branches above.
    auto cleanInt = [](const std::string& s) {
        if (s.empty()) return false;
        size_t i2 = (s[0] == 45 || s[0] == 43) ? 1 : 0;
        if (i2 == s.size()) return false;
        for (size_t k2 = i2; k2 < s.size(); ++k2)
            if (s[k2] < 48 || s[k2] > 57) return false;
        return true;
    };
    if (!cleanInt(l.value))
        throw DbError("22P02", std::string("invalid input syntax for type integer: \"") + l.value + "\"");
    if (!cleanInt(r.value))
        throw DbError("22P02", std::string("invalid input syntax for type integer: \"") + r.value + "\"");
    auto integerOutOfRange = []() {
        throw DbError("22003", "integer out of range");
    };
    long long a = 0;
    long long b = 0;
    if (!parseInt64Exact(l.value, a) || !parseInt64Exact(r.value, b))
        integerOutOfRange();

    // PostgreSQL selects an int2/int4/int8 operator from the declared operand
    // types. Mixed integer widths widen, but same-width arithmetic must not
    // silently gain int8 range just because our textual carrier uses int64_t.
    const int resolvedWidth = resultIntegerWidth ? resultIntegerWidth : 2;
    const size_t resultBytes = size_t{1} << resolvedWidth;
    const size_t leftBytes = leftIntegerWidth ? size_t{1} << leftIntegerWidth : resultBytes;
    const size_t rightBytes = rightIntegerWidth ? size_t{1} << rightIntegerWidth : resultBytes;
    if (!integer_arithmetic::fits(a, leftBytes) || !integer_arithmetic::fits(b, rightBytes))
        integerOutOfRange();

    const int64_t res = integer_arithmetic::isBinaryOperator(op)
        ? integer_arithmetic::evaluate(op.front(), a, b, resultBytes) : 0;
    return ExprValue(integerType(resolvedWidth), std::to_string(res), false);
}

// ----------------------------------------------------------------------------
// LIKE / SIMILAR TO
// ----------------------------------------------------------------------------

[[noreturn]] static void throwInvalidRegularExpression();

static bool likeMatchWithEscape(const std::string& text,
                                const std::string& pattern,
                                const std::string& escape,
                                bool foldCase = false,
                                bool byteMode = false,
                                bool asciiOnly = false) {
    return sql_pattern::like(text,pattern,escape,foldCase,byteMode,asciiOnly);
}

bool ExprEvaluator::likeMatch(const std::string& text, const std::string& pattern) {
    return likeMatchWithEscape(text, pattern, "\\");
}

bool ExprEvaluator::similarToMatch(const std::string& text, const std::string& pattern) {
    return sql_pattern::similar(text,pattern);
}

static bool similarToMatchEscape(const std::string& text, const std::string& pattern,
                                const std::string& escape, bool asciiOnly = false) {
    return sql_pattern::similar(text,pattern,escape,asciiOnly);
}

static void coercePatternTextArgument(ExprValue& value) {
    // SQL pattern/escape arguments accept TEXT, so a CHAR datum loses its
    // trailing padding there. The left bpchar datum keeps its own padding.
    if (ExprHelper::canonicalResultTypeName(value.typeName)=="character") {
        while (!value.value.empty() && value.value.back()==' ') value.value.pop_back();
        value.typeName="text";
    }
}

void ExprEvaluator::validatePatternEscapeInput(const ExprValue& escape) {
    if (escape.isNull) return;
    const bool bytes = ExprHelper::canonicalResultTypeName(escape.typeName) == "bytea";
    const size_t length = bytes ? parseByteaOrThrow(escape).bytes().size()
                                : utf8CharCount(escape.value);
    if (length > 1)
        throw DbError("22025", "invalid escape string: escape string must be empty or one character");
}

// ----------------------------------------------------------------------------
// Binary operators
// ----------------------------------------------------------------------------

static ExprValue tsMatch(const std::string& vecText, const std::string& query);
static bool parseArrayElements(const std::string&, std::vector<std::string>&);
static std::string arrayElemUnquote(const std::string&);
static std::string arrayElemQuote(const std::string&);
static std::optional<std::vector<size_t>> arrayShapeOf(const std::string&);

static std::string arrayExpressionType(const Expr* expression, const RowContext& row,
                                       const std::string& database, const ExprEvaluator* evaluator = nullptr,
                                       bool preserveUnknown = false, StorageEngine* owner = nullptr) {
    if (const auto* literal = dynamic_cast<const LiteralExpr*>(expression);
        literal && !literal->preparedSubquery && !literal->arraySubquery) {
        if (literal->analyzedPrimitiveConstant && literal->typeName == "text") return "text";
        if (literal->typeName.empty() &&
            (isQuotedString(literal->value) || toLower(literal->value) == "null")) return "unknown";
    }
    if(const auto* function=dynamic_cast<const FunctionCallExpr*>(expression);function && evaluator){
        const auto type=evaluator->scalarFunctionResultType(function,owner);
        if(!type.empty())return ExprHelper::canonicalResultTypeName(type);
        // An undeclared native replacement has no builtin result metadata.
        // Do not rediscover this call through a new default evaluator below.
        CatalogManager::QualifiedName name;
        if(function->resolvedResultType.empty() &&
           CatalogManager::parseQualifiedName(function->funcName,name,true) &&
           name.schema.empty() && isFixedFloat8ScalarName(name.name) &&
           evaluator->hasFunction(name.name))return "unknown";
    }
    std::map<std::string,std::string> hints;
    std::function<void(const Expr*)> collect = [&](const Expr* node) {
        if (!node || node->preparedSubquery) return;
        if (const auto* column = dynamic_cast<const ColumnRefExpr*>(node)) {
            if (!column->binding) {
                auto cell = row.get(column->toString());
                if (!cell) cell = row.get(column->column);
                if (cell) hints[column->toString()] = cell->typeName;
            }
        } else if (const auto* array = dynamic_cast<const ArrayExpr*>(node)) for (const auto& value : array->elements) collect(value.get());
        else if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(node)) { collect(binary->left.get()); if(binary->op!="::")collect(binary->right.get()); }
        else if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(node)) collect(unary->operand.get());
        else if (const auto* cast = dynamic_cast<const CastExpr*>(node)) collect(cast->operand.get());
        else if (const auto* call = dynamic_cast<const FunctionCallExpr*>(node)) for(const auto& value:call->args)collect(value.get());
        else if (const auto* conditional = dynamic_cast<const CaseExpr*>(node)) {
            for(const auto& arm:conditional->whenClauses){collect(arm.first.get());collect(arm.second.get());} collect(conditional->elseExpr.get());
        }
    };
    collect(expression);
    return preserveUnknown ? ExprHelper::inferParsedInputType(expression,hints,database,owner,evaluator)
                           : ExprHelper::inferParsedResultType(expression,hints,database,owner,evaluator);
}

// A coercion of an already evaluated runtime cell must retain implicit
// context. SQL keyword CHAR/BIT length-one defaults belong to explicit CAST.
static ExprValue implicitRuntimeValue(const ExprEvaluator& evaluator,ExprValue value,
                                      const std::string& target) {
    CastExpr cast;cast.typeName=target;cast.implicit=true;
    auto input=std::make_unique<ParameterExpr>();input->slot=0;
    input->declaredType=value.typeName;input->origin=ParameterOrigin::RuntimeCell;
    cast.operand=std::move(input);
    RowContext row;row.setParameters({std::move(value)});
    return evaluator.eval(&cast,row);
}

using compound_value_detail::asBaseArray;

static bool alreadyCoercedNamedRow(const Expr* expression, const ExprValue& value) {
    const auto* row = dynamic_cast<const RowExpr*>(expression);
    return row && row->typeMetadata && value.compound && value.compound->type == row->typeMetadata &&
        row->typeMetadata->actualOid != 2249 && !row->typeMetadata->qualifiedScalarName.empty();
}

static const RowExpr* coercedNamedRowOperand(const Expr* expression) {
    const Expr* operand = nullptr;
    if (expression->type == ExprType::CastExpr) operand = static_cast<const CastExpr*>(expression)->operand.get();
    else if (expression->type == ExprType::BinaryOp) {
        const auto* cast = static_cast<const BinaryOpExpr*>(expression);
        if (cast->op == "::") operand = cast->left.get();
    }
    const auto* row = operand && operand->type == ExprType::RowExpr ? static_cast<const RowExpr*>(operand) : nullptr;
    return row && row->constructor && row->typeMetadata && row->resultMetadata &&
           row->resultMetadata->type == row->typeMetadata && row->typeMetadata->actualOid != 2249 &&
           !row->typeMetadata->qualifiedScalarName.empty() ? row : nullptr;
}

static ExprValue evaluateRowConstructor(const ExprEvaluator&, const RowExpr&, const RowContext&, bool render);

// Convert only on a subscript read. An ordinary pg_index projection
// keeps the original vector type and its compact text representation.
static ExprValue subscriptSource(ExprValue input) {
    const auto* array = catalog_vector::arrayType(input.typeName);
    if (!array) return input;
    ExprValue result(array, "", input.isNull);
    if (input.isNull) return result;
    const bool small = input.typeName == "int2vector";
    std::string_view text(input.value);
    std::vector<ExprValue> values;
    while (!text.empty()) {
        const auto end = text.find(' ');
        const auto token = text.substr(0, end);
        int64_t number = 0;
        const auto parsed = std::from_chars(token.data(), token.data() + token.size(), number);
        if (parsed.ec != std::errc{} || parsed.ptr != token.data() + token.size() ||
            (small ? number < INT16_MIN || number > INT16_MAX : number < 0 || number > UINT32_MAX))
            throw DbError("22P02", "invalid catalog vector element");
        values.emplace_back(small ? "smallint" : "oid", std::to_string(number));
        if (end == text.npos) break;
        text.remove_prefix(end + 1);
    }
    std::vector<DatumArrayDimension> shape;
    if (!values.empty()) shape.push_back({static_cast<int32_t>(values.size()), 0});
    compound_value_detail::attach(result, std::move(values), std::move(shape));
    return result;
}

// Coerce direct UNKNOWN literals on already evaluated values, preserving
// explicit TEXT operands, collation and the evaluation order of each predicate.
static void coerceComparisonLiterals(const Expr* lhs, ExprValue& left, const Expr* rhs, ExprValue& right) {
    const auto input = [](const std::string& type, const Expr* expression, ExprValue& value) {
        if (type != "jsonb" && type != "inet" && type != "cidr" && type != "macaddr" &&
            type != "macaddr8" && type != "interval" && !common_type_detail::array(type)) return;
        if (value.typeName == "unknown" || pg_name::unknownString(expression))
            value.typeName = type == "cidr" ? "inet" : type;
    };
    input(left.typeName, rhs, right);
    input(right.typeName, lhs, left);
    const auto asName = [](ExprValue& value) {
        value.value.resize(pg_name::clip(value.value).size());
        value.typeName = "name";
    };
    if (left.typeName == "name" && (right.typeName == "unknown" || pg_name::unknownString(rhs))) asName(right);
    else if (right.typeName == "name" && (left.typeName == "unknown" || pg_name::unknownString(lhs))) asName(left);
}

// A list of several literal inputs can select a common array element
// type. A single item or a column remains an independent comparison.
// Use only declarations, never evaluate a later item to infer its type.
enum class NameListInput { Separate, Name, Text };
static NameListInput nameListInput(const RowExpr& list, const ExprValue& left, bool unknownLeft) {
    if (list.elements.size() < 2) return NameListInput::Separate;
    auto common = unknownLeft ? pg_name::ListType::Unknown : pg_name::listType(left.typeName);
    if (common == pg_name::ListType::Unsupported || common == pg_name::ListType::Text)
        return NameListInput::Separate;
    size_t constants = 0;
    for (size_t i = 0; i < list.elements.size(); ++i) {
        const Expr* item = list.elements[i].get();
        if (dynamic_cast<const ColumnRefExpr*>(item)) continue;
        while (item && !item->preparedSubquery) {
            if (const auto* cast = dynamic_cast<const CastExpr*>(item)) item = cast->operand.get();
            else if (const auto* cast = dynamic_cast<const BinaryOpExpr*>(item); cast && cast->op == "::")
                item = cast->left.get();
            else break;
        }
        const auto* literal = dynamic_cast<const LiteralExpr*>(item);
        if (!literal || literal->preparedSubquery || literal->arraySubquery || literal->parenthesizedQuery())
            return NameListInput::Separate;
        ++constants;
        const auto type = common_type_detail::canonical(i < list.fieldTypes.size()
            ? list.fieldTypes[i] : ExprHelper::inferParsedInputType(list.elements[i].get()));
        common = pg_name::mergeListType(common, pg_name::listType(type));
        if (common == pg_name::ListType::Unsupported) return NameListInput::Separate;
    }
    if (constants < 2 || common == pg_name::ListType::Unknown) return NameListInput::Separate;
    return common == pg_name::ListType::Name ? NameListInput::Name : NameListInput::Text;
}

ExprValue ExprEvaluator::evalBinaryOp(const BinaryOpExpr* e, const RowContext& ctx) const {
    if (!e || !e->left || !e->right) return ExprValue{};
    std::string op = toLower(e->op);
    if (op == ".") {
        if (!e->compositeField) throw DbError("0A000", "composite field selection requires a bound row type");
        const auto& field = *e->compositeField;
        const auto* constructor = dynamic_cast<const RowExpr*>(e->left.get());
        if (!constructor) {
            const Expr* operand = nullptr;
            if (const auto* cast = dynamic_cast<const CastExpr*>(e->left.get())) operand = cast->operand.get();
            else if (const auto* cast = dynamic_cast<const BinaryOpExpr*>(e->left.get()); cast && cast->op == "::")
                operand = cast->left.get();
            const auto* typed = dynamic_cast<const RowExpr*>(operand);
            if (typed && typed->typeMetadata && typed->typeMetadata->actualOid == field.recordOid &&
                typed->resultMetadata && typed->resultMetadata->type == typed->typeMetadata &&
                !typed->typeMetadata->qualifiedScalarName.empty()) constructor = typed;
        }
        if (constructor && constructor->constructor && field.ordinal < constructor->elements.size()) {
            // The prepared conversions are in the ROW's children. Keep their
            // errors and evaluation order, but a direct selection uses no
            // record text, field vector, or whole-row result allocation.
            ExprValue result;
            for (size_t i = 0; i < constructor->elements.size(); ++i) {
                auto value = eval(constructor->elements[i].get(), ctx);
                if (i == field.ordinal) result = std::move(value);
            }
            result.typeName = field.type;
            return result;
        }
        auto row = eval(e->left.get(), ctx);
        if (row.isNull) return ExprValue(field.type, "", true);
        if (!row.recordFields || field.ordinal >= row.recordFields->size() ||
            (row.compound && row.compound->type && row.compound->type->actualOid != field.recordOid))
            throw DbError("42804", "composite value does not match the declared field layout");
        // The row owns the original binary payload and null state. Do not
        // extract fields from the display string or rerun the receiver.
        auto value = std::move((*row.recordFields)[field.ordinal]);
        value.typeName = field.type;
        return value;
    }
    const auto* rowLeft = dynamic_cast<const RowExpr*>(e->left.get());
    const auto* rowRight = dynamic_cast<const RowExpr*>(e->right.get());
    static const std::set<std::string> rowOperations = {"=","<>","!=","<",">","<=",">="};
    const bool constructorPair = rowLeft && rowLeft->constructor && rowRight &&
        rowRight->constructor && rowOperations.count(op);
    const bool constructorList = rowLeft && rowLeft->constructor && rowRight &&
        !rowRight->constructor && (op == "in" || op == "not in") &&
        std::all_of(rowRight->elements.begin(),rowRight->elements.end(),[](const auto& member) {
            const auto* row = dynamic_cast<const RowExpr*>(member.get());
            return row && row->constructor;
        });
    if (e->rowComparison || constructorPair || constructorList) {
        const auto* left = rowLeft;
        const auto* right = rowRight;
        if (!left || !right || !left->constructor)
            throw DbError("XX000", "row comparison lost its constructor role");
        auto signatures = e->rowComparisons;
        if (!e->rowComparison) {
            const auto pair = [&](const RowExpr& peer,const std::string& operation) {
                if (left->elements.size() != peer.elements.size())
                    throw DbError("42601","unequal number of entries in row expressions");
                if (left->elements.empty())
                    throw DbError("0A000","cannot compare rows of zero length");
                std::vector<QueryComparisonBinding> bindings;
                for (size_t i = 0; i < left->elements.size(); ++i) {
                    const auto first = i < left->fieldTypes.size() ? left->fieldTypes[i] :
                        arrayExpressionType(left->elements[i].get(),ctx,currentDB_,this);
                    const auto second = i < peer.fieldTypes.size() ? peer.fieldTypes[i] :
                        arrayExpressionType(peer.elements[i].get(),ctx,currentDB_,this);
                    const auto binding = resolveComparison(operation,first,second);
                    const auto unknownInput = [&](const Expr* source,const std::string& type,
                                                  const std::string& target) {
                        const auto* literal = dynamic_cast<const LiteralExpr*>(source);
                        if (type != "unknown" || !literal || literal->preparedSubquery ||
                            !literal->typeName.empty()) return;
                        CastExpr cast; cast.typeName = target;
                        cast.operand = std::make_unique<LiteralExpr>(*literal);
                        (void)eval(&cast,RowContext{});
                    };
                    unknownInput(left->elements[i].get(),first,binding.leftType);
                    unknownInput(peer.elements[i].get(),second,binding.rightType);
                    bindings.push_back(binding);
                }
                return bindings;
            };
            if (constructorPair) signatures = {pair(*right,op)};
            else for (const auto& member : right->elements)
                signatures.push_back(pair(*static_cast<const RowExpr*>(member.get()),"="));
        }
        if (op == "in" || op == "not in") {
            if (right->constructor || right->elements.size() != signatures.size())
                throw DbError("XX000", "row IN lost its member signatures");
            bool unknown = false;
            for (size_t i = 0; i < right->elements.size(); ++i) {
                const auto* member = dynamic_cast<const RowExpr*>(right->elements[i].get());
                if (!member || !member->constructor)
                    throw DbError("XX000", "row IN member is not a constructor");
                const auto equal = evalRowComparison(left, member, "=", signatures[i], ctx);
                if (!equal.isNull && equal.asBool())
                    return ExprValue("boolean", op == "in" ? "t" : "f");
                unknown = unknown || equal.isNull;
            }
            return unknown ? ExprValue("boolean", "", true) :
                ExprValue("boolean", op == "in" ? "f" : "t");
        }
        if (!right->constructor || signatures.size() != 1)
            throw DbError("XX000", "row comparison lost its field signatures");
        return evalRowComparison(left, right, op, signatures.front(), ctx);
    }
    if (op == "[:]") {
        const auto* bounds = dynamic_cast<const ArraySliceBounds*>(e->right.get());
        if (!bounds) throw DbError("XX000", "missing array slice bounds");
        const auto source = subscriptSource(eval(e->left.get(), ctx));
        return array_slice_detail::fetch(source, *bounds, [&](const Expr* input) -> std::optional<int32_t> {
            const auto value = eval(input, ctx);
            if (value.isNull) return std::nullopt;
            return parseInt32Argument(value);
        });
    }
    if(op=="[]") {
        // A multidimensional subscript is one receiver with N indexes, not
        // N independent one-dimensional array fetches. Preserve the original
        // datum/NULL and every dimension's actual lower bound.
        std::vector<const Expr*> indexes;
        const Expr* receiver=e;
        while(const auto* item=dynamic_cast<const BinaryOpExpr*>(receiver)) {
            if(item->op!="[]")break;
            indexes.push_back(item->right.get());receiver=item->left.get();
        }
        std::reverse(indexes.begin(),indexes.end());
        if (namedRecordArrayReader_ || ctx.hasAttachedInputs()) {
            const auto* column = dynamic_cast<const ColumnRefExpr*>(receiver);
            if (column && !column->isWildcard && !column->generatedRead && !column->generatedBaseDeclaration) {
                std::optional<StoredRecordArrayRead> source;
                if (column->binding && !column->binding->mergedUsing) {
                    const auto& binding = *column->binding;
                    if (const auto* bound = ctx.projectedSource(binding.sourceOrdinal);
                            bound && bound->source->recordArray && binding.columnOrdinal < bound->source->outputWidth)
                        source = bound->source->recordArray(bound->cells, binding.columnOrdinal);
                } else if (!column->binding && namedRecordArrayReader_ && column->schema.empty() && column->table.empty()) {
                    source = namedRecordArrayReader_(column->column);
                }
                if (source) {
                    std::vector<int32_t> subscripts;
                    subscripts.reserve(indexes.size());
                    bool null = false;
                    for (const auto* index : indexes) {
                        const auto value = eval(index, ctx);
                        if (value.isNull) null = true;
                        else subscripts.push_back(parseInt32Argument(value));
                    }
                    auto value = null ? std::optional<std::string>{} : source->elementAt(subscripts);
                    ExprValue result(source->element->qualifiedScalarName,
                        value ? std::move(*value) : std::string{}, !value);
                    stored_record_detail::load(result, source->element);
                    return result;
                }
            }
        }
        const auto array=subscriptSource(eval(receiver,ctx));
        const auto type=ExprHelper::canonicalResultTypeName(array.typeName);
        const auto declaration = compound_value_detail::storedRecordArrayElement(array);
        const auto element = declaration ? declaration->qualifiedScalarName :
            common_type_detail::array(type) ? type.substr(0,type.size()-2) : "unknown";
        std::vector<int32_t> subscripts;bool null=array.isNull;
        for(const auto* index:indexes) {
            const auto value=eval(index,ctx);
            if(value.isNull)null=true;
            else subscripts.push_back(parseInt32Argument(value));
        }
        if(null)return ExprValue(element,"",true);
        if(const auto* values=compound_value_detail::owningElements(array)) {
            const auto& dimensions=array.compound->dimensions;
            if(subscripts.size()!=dimensions.size())return ExprValue(element,"",true);
            if(compound_value_detail::elementCount(dimensions)!=values->size())
                throw DbError("XX000","array subscript lost its owning dimensions");
            size_t selected=0;
            for(size_t i=0;i<dimensions.size();++i) {
                const int64_t offset=int64_t(subscripts[i])-dimensions[i].lower;
                if(offset<0 || offset>=dimensions[i].length)return ExprValue(element,"",true);
                selected=selected*static_cast<size_t>(dimensions[i].length)+static_cast<size_t>(offset);
            }
            auto result=values->at(selected);
            result.collation=array.collation;return result;
        }
        auto selected=sql_array_text::subscript(array.value,subscripts);
        if(!selected)return ExprValue(element,"",true);
        const bool isNull=!selected->value;
        ExprValue result(element,isNull?std::string{}:std::move(*selected->value),isNull);
        if(selected->offset<array.elementOids.size())result.objectOid=array.elementOids[selected->offset];
        if (declaration) stored_record_detail::load(result, declaration);
        return result;
    }
    auto arrayConcat = e->arrayConcat;
    if (op=="||" && !arrayConcat)
        arrayConcat = ExprHelper::resolveArrayConcatTypes(
            arrayExpressionType(e->left.get(),ctx,currentDB_,this),
            arrayExpressionType(e->right.get(),ctx,currentDB_,this),true);

    // Logical short-circuit with SQL three-valued logic:
    //   NULL AND false = false,  NULL AND true  = NULL
    //   NULL OR true   = true,   NULL OR false  = NULL
    if (op == "and") {
        ExprValue l = eval(e->left.get(), ctx);
        if (!l.isNull && !l.asBool()) return ExprValue("boolean", "f", false);
        ExprValue r = eval(e->right.get(), ctx);
        if (!r.isNull && !r.asBool()) return ExprValue("boolean", "f", false);
        if (l.isNull || r.isNull) return ExprValue("boolean", "", true);
        return ExprValue("boolean", r.asBool() ? "t" : "f", false);
    }
    if (op == "or") {
        ExprValue l = eval(e->left.get(), ctx);
        if (!l.isNull && l.asBool()) return ExprValue("boolean", "t", false);
        ExprValue r = eval(e->right.get(), ctx);
        if (!r.isNull && r.asBool()) return ExprValue("boolean", "t", false);
        if (l.isNull || r.isNull) return ExprValue("boolean", "", true);
        return ExprValue("boolean", r.asBool() ? "t" : "f", false);
    }

    // Comparison only consumes the typed fields. A pair of bound named ROW
    // constructors can skip building their printable text, but still must
    // evaluate every field of both operands before comparing any pair.
    if (e->left->type == ExprType::CastExpr || e->left->type == ExprType::BinaryOp) {
        if (const auto* left = coercedNamedRowOperand(e->left.get()); left && rowOperations.count(op)) {
            if (const auto* right = coercedNamedRowOperand(e->right.get())) {
                const auto a = evaluateRowConstructor(*this, *left, ctx, false);
                const auto b = evaluateRowConstructor(*this, *right, ctx, false);
                return applyComparison(op, a, b);
            }
        }
    }

    ExprValue l = eval(e->left.get(), ctx);

    if (op == "::") {
        if (alreadyCoercedNamedRow(e->left.get(), l))
            return l; // the binder already attached and converted the named row's fields
        if (e->networkCharacterCast.sourceOid)
            return castBoundNetworkCharacter(l, e->networkCharacterCast);
        // The parser's right literal carries declaration syntax, not a SQL
        // string value. Evaluating it would strip identifier quotes and turn
        // a named type ("bit", "char") into a different keyword declaration.
        const auto* declaration = dynamic_cast<const LiteralExpr*>(e->right.get());
        if (!declaration) throw DbError("42601", "cast type declaration is required");
        auto spelling = trimStr(declaration->value);
        // Older native AST producers stored postfix numeric modifiers as
        // "numeric 2 , - 3)". Restore that API envelope before resolving the
        // declaration. SQL parsing remains strict, and quoted names are never
        // rewritten as keyword types.
        if (!spelling.empty() && spelling.back() == ')' &&
            spelling.find_first_of("(\"'") == std::string::npos) {
            const auto separator = spelling.find_first_of(" \t\r\n");
            if (separator != std::string::npos) {
                const auto base = toLower(spelling.substr(0, separator));
                if (base == "numeric" || base == "decimal") {
                    const auto modifiers = trimStr(spelling.substr(
                        separator, spelling.size() - separator - 1));
                    spelling = base + "(" + modifiers + ")";
                }
            }
        }
        if (const auto* bound = dynamic_cast<const PreparedCast<BinaryOpExpr>*>(e);
            bound && !bound->inputType.empty() && spelling == bound->spelling) {
            if (auto converted = castToUserType(e->left.get(), ctx, l, bound->inputType))
                return std::move(*converted);
            return evalResolvedCast(e->left.get(), l, spelling, bound->inputType, false);
        }
        return evalCast(e->left.get(), ctx, l, spelling);
    }

    // A scalar IN list is represented as a RowExpr so each member retains its
    // own type, NULL bit, and expression tree. IN is an OR of equality
    // comparisons; NOT IN negates that three-valued result.
    if ((op == "in" || op == "not in") &&
        dynamic_cast<const RowExpr*>(e->right.get())) {
        const auto* list = static_cast<const RowExpr*>(e->right.get());
        const auto* literal=dynamic_cast<const LiteralExpr*>(e->left.get());
        const bool unknownLiteral=literal && literal->typeName.empty() && !literal->preparedSubquery &&
            (toLower(literal->value)=="null" || (!literal->value.empty() && literal->value.front()=='\''));
        const auto listInput = nameListInput(*list, l, unknownLiteral);
        bool sawUnknown = l.isNull;
        size_t candidateIndex = 0;
        for (const auto& element : list->elements) {
            ExprValue candidate = eval(element.get(), ctx);
            ExprValue left=l;
            if (candidateIndex < e->predicateListCollations.size())
                applyPredicateCollation(e->predicateListCollations[candidateIndex], left, candidate);
            ++candidateIndex;
            if(unknownLiteral && isBitStringTypeName(candidate.typeName))left.typeName="unknown";
            if (listInput == NameListInput::Separate || dynamic_cast<const ColumnRefExpr*>(element.get()))
                coerceComparisonLiterals(e->left.get(), left, element.get(), candidate);
            else if (listInput == NameListInput::Name) {
                // The common type applies to the array only. A known
                // VARCHAR on the left keeps its full cross-type operand.
                if (unknownLiteral || left.typeName == "unknown") {
                    left.value.resize(pg_name::clip(left.value).size());
                    left.typeName = "name";
                }
                candidate.value.resize(pg_name::clip(candidate.value).size());
                candidate.typeName = "name";
            }
            const ExprValue equal = e->comparison && isNamedRecordArrayComparison(*e->comparison)
                ? comparePrepared(*e->comparison, left, candidate)
                : (isBitStringTypeName(left.typeName) || isBitStringTypeName(candidate.typeName)
                    ? comparePrepared(resolveComparison("=",left.typeName,candidate.typeName),left,candidate)
                    : applyComparison("=",left,candidate));
            if (!equal.isNull && equal.asBool()) {
                return ExprValue("boolean", op == "in" ? "t" : "f", false);
            }
            if (equal.isNull) sawUnknown = true;
        }
        if (sawUnknown) return ExprValue("boolean", "", true);
        return ExprValue("boolean", op == "in" ? "f" : "t", false);
    }

    ExprValue r = eval(e->right.get(), ctx);

    if (arrayConcat) {
        const auto& binding = *arrayConcat;
        l = implicitRuntimeValue(*this,std::move(l),binding.leftType);
        r = implicitRuntimeValue(*this,std::move(r),binding.rightType);
        if (binding.leftArray && binding.rightArray) {
            if (l.isNull && r.isNull) return ExprValue(binding.elementType+"[]","",true);
            if (l.isNull) return asBaseArray(std::move(r));
            if (r.isNull) return asBaseArray(std::move(l));
            return asBaseArray(compound_value_detail::concatenated(l,r,binding.elementType+"[]"));
        }
        return compound_value_detail::pushed(binding.leftArray?l:r,
            binding.leftArray?r:l,!binding.leftArray,binding.elementType+"[]");
    }

    if (op == "<<" || op == "<<=" || op == ">>" || op == ">>=" ||
        op == "&&") {
        const bool leftNetwork = isInetTypeName(l.typeName);
        const bool rightNetwork = isInetTypeName(r.typeName);
        if (leftNetwork || rightNetwork) {
            if (!leftNetwork || !rightNetwork) {
                throw DbError("42883", "operator does not exist for network and non-network operands");
            }
            if (l.isNull || r.isNull)
                return ExprValue("boolean", "", true);
            NetworkAddressValue left;
            NetworkAddressValue right;
            if (!parseNetworkAddress(l.value, left,
                                     toLower(l.typeName) == "cidr") ||
                !parseNetworkAddress(r.value, right,
                                     toLower(r.typeName) == "cidr")) {
                throw DbError("22P02", "invalid input syntax for network address");
            }
            bool result = false;
            if (op == "&&") {
                result = networkOverlaps(left, right);
            } else if (op == "<<" || op == "<<=") {
                result = networkContains(right, left, op == "<<=");
            } else {
                result = networkContains(left, right, op == ">>=");
            }
            return ExprValue("boolean", result ? "t" : "f", false);
        }
    }

    if (bitwise::binary(op)) {
        const auto lhs = bitwiseInputType(e->left.get(), l);
        const auto rhs = bitwiseInputType(e->right.get(), r);
        if (const auto signature = bitwise::resolve(op, lhs, rhs)) {
            if (signature->integerBits) {
                const unsigned rightBits = bitwise::shift(op) ? 32 : signature->integerBits;
                // Validate UNKNOWN input even opposite a typed NULL.
                const int64_t a = l.isNull ? 0 : bitwiseInteger(l, signature->integerBits);
                const int64_t b = r.isNull ? 0 : bitwiseInteger(r, rightBits);
                if (l.isNull || r.isNull) return ExprValue(signature->left, "", true);
                return ExprValue(signature->left, std::to_string(bitwise::apply(op, a, b, signature->integerBits)), false);
            }
            if (lhs == "unknown") l = implicitRuntimeValue(*this, std::move(l), signature->left);
            if (rhs == "unknown") r = implicitRuntimeValue(*this, std::move(r), signature->right);
        }
    }
    if (op == "&" || op == "|" || op == "#") {
        if (!isBitStringTypeName(l.typeName) ||
            !isBitStringTypeName(r.typeName)) {
            throw DbError("42883", "operator does not exist for non-bit operands");
        }
        if (l.isNull || r.isNull) return ExprValue("bit", "", true);
        if (l.value.size() != r.value.size()) {
            throw DbError("22026", "cannot bitwise operate bit strings of different sizes");
        }
        std::string result(l.value.size(), '0');
        for (size_t i = 0; i < result.size(); ++i) {
            const bool left = l.value[i] == '1';
            const bool right = r.value[i] == '1';
            const bool value = op == "&" ? left && right
                : op == "|" ? left || right : left != right;
            result[i] = value ? '1' : '0';
        }
        return ExprValue("bit", std::move(result), false);
    }
    if (op == "<<" || op == ">>") {
        if (!isBitStringTypeName(l.typeName) || !isIntegerTypeName(r.typeName)) {
            throw DbError("42883", "operator does not exist for bit shift operands");
        }
        if (l.isNull || r.isNull) return ExprValue(l.typeName, "", true);
        long long count = 0;
        if (!parseInt64Exact(r.value, count)) {
            throw DbError("22P02", "invalid input syntax for type integer");
        }
        bool shiftLeft = op == "<<";
        uint64_t amount = 0;
        if (count < 0) {
            shiftLeft = !shiftLeft;
            amount = count == std::numeric_limits<long long>::min()
                ? uint64_t{1} << 63
                : static_cast<uint64_t>(-count);
        } else {
            amount = static_cast<uint64_t>(count);
        }
        std::string result(l.value.size(), '0');
        if (amount < l.value.size()) {
            const size_t n = static_cast<size_t>(amount);
            if (shiftLeft) {
                std::copy(l.value.begin() + n, l.value.end(), result.begin());
            } else {
                std::copy(l.value.begin(), l.value.end() - n,
                          result.begin() + n);
            }
        }
        return ExprValue(l.typeName, std::move(result), false);
    }

    // Only a live comparison demands a collation. In particular, a NULL
    // operand and logical short circuit must not turn conflict into an error.
    if (e->predicateCollation && op != "||")
        applyPredicateCollation(*e->predicateCollation, l, r);

    const bool lsnComparison = pg_lsn_cast_detail::position(l.typeName) ||
        pg_lsn_cast_detail::position(r.typeName) ||
        pg_lsn_cast_detail::positionArray(l.typeName) ||
        pg_lsn_cast_detail::positionArray(r.typeName);
    const auto compare = [&](const std::string& operation) {
        if (e->comparison) return comparePrepared(*e->comparison, l, r);
        const auto zoned = [](const ExprValue& value) {
            return value.typeName == "timetz" || value.typeName == "time with time zone";
        };
        const auto calendar = [](const ExprValue& value) {
            return isLocalTimestampType(value.typeName) || isZonedTimestampType(value.typeName);
        };
        if (zoned(l) || zoned(r) || l.typeName == "oid" || r.typeName == "oid" ||
            lsnComparison || calendar(l) != calendar(r)) {
            const auto inputType = [](const Expr* expression, const ExprValue& value) {
                const auto* literal = dynamic_cast<const LiteralExpr*>(expression);
                return literal && !literal->preparedSubquery && literal->typeName.empty() &&
                    (value.isNull || isQuotedString(literal->value))
                    ? std::string("unknown") : value.typeName;
            };
            const auto binding = resolveComparison(operation,
                inputType(e->left.get(), l), inputType(e->right.get(), r));
            return comparePrepared(binding, l, r);
        }
        coerceComparisonLiterals(e->left.get(), l, e->right.get(), r);
        return applyComparison(operation, l, r);
    };

    // Comparison
    // IS [NOT] DISTINCT FROM: equality that treats NULLs as comparable
    // (never returns NULL).
    if (op == "is distinct from" || op == "is not distinct from") {
        bool distinct;
        if (lsnComparison) {
            const auto equal = compare("=");
            distinct = equal.isNull ? l.isNull != r.isNull : !equal.asBool();
        } else if (l.isNull || r.isNull) {
            distinct = (l.isNull != r.isNull);
        } else {
            // DISTINCT selects '=' and negates its Boolean result. '<>' is
            // neither guaranteed to exist nor its inverse for geometric NaN.
            distinct = !compare("=").asBool();
        }
        if (op == "is not distinct from") distinct = !distinct;
        return ExprValue("boolean", distinct ? "t" : "f", false);
    }
    // POSIX-ish regex match operators: ~, ~* (case-insensitive), !~, !~*.
    if (op == "~" || op == "~*" || op == "!~" || op == "!~*") {
        const auto textInput = [](const std::string& type) {
            return type == "unknown" || type == "text" || type == "name" ||
                type == "character varying" || type == "varchar" ||
                type == "character" || type == "char" || type == "bpchar" || type == "\"char\"";
        };
        if (!textInput(l.typeName) || !textInput(r.typeName))
            throw DbError("42883", "operator does not exist: " + l.typeName + " " + op + " " + r.typeName);
        if (l.isNull || r.isNull) return ExprValue("boolean", "", true);
        auto flags = std::regex::ECMAScript;
        if (op == "~*" || op == "!~*") flags |= std::regex::icase;
        struct CompiledPattern {
            std::string text;
            std::regex::flag_type flags;
            std::regex expression;

            CompiledPattern(const std::string& text, std::regex::flag_type flags)
                : text(text), flags(flags), expression(text, flags) {}
        };
        // A catalog filter can match many names against the same pattern.
        // Keep a small set per executing thread, with recent hits first.
        thread_local std::array<std::optional<CompiledPattern>, 4> patterns;
        bool m;
        try {
            auto found = std::find_if(patterns.begin(), patterns.end(), [&](const auto& entry) {
                return entry && entry->text == r.value && entry->flags == flags;
            });
            if (found == patterns.end()) {
                patterns.back() = CompiledPattern(r.value, flags);
                found = std::prev(patterns.end());
            }
            if (found != patterns.begin())
                std::rotate(patterns.begin(), found, std::next(found));
            m = std::regex_search(l.value, patterns.front()->expression);
        } catch (const std::regex_error&) {
            throwInvalidRegularExpression();
        }
        if (op == "!~" || op == "!~*") m = !m;
        return ExprValue("boolean", m ? "t" : "f", false);
    }
    static const std::set<std::string> cmpOps = {"=", "<>", "!=", "<", ">", "<=", ">="};
    if (cmpOps.count(op)) return compare(op);

    // Arithmetic
    static const std::set<std::string> arithOps = {"+", "-", "*", "/", "%", "^"};
    if (arithOps.count(op)) {
        if (lsnComparison) {
            const auto unknownLiteral = [](const Expr* expression, const ExprValue& value) {
                const auto* literal = dynamic_cast<const LiteralExpr*>(expression);
                return literal && !literal->preparedSubquery && literal->typeName.empty() &&
                    !literal->analyzedPrimitiveConstant && (value.isNull || isQuotedString(literal->value));
            };
            const bool unknownLeft = unknownLiteral(e->left.get(), l);
            const bool unknownRight = unknownLiteral(e->right.get(), r);
            if (unknownLeft || unknownRight) {
                const auto wal = arithmetic_detail::walPositionOperands(op,
                    unknownLeft ? "unknown" : arithmetic_detail::numericTypeName(l.typeName),
                    unknownRight ? "unknown" : arithmetic_detail::numericTypeName(r.typeName));
                if (unknownLeft) l = evalCast(nullptr, ctx, l, wal->left);
                if (unknownRight) r = evalCast(nullptr, ctx, r, wal->right);
            }
        }
        return applyArithmetic(op, l, r);
    }

    // String concatenation; SQL arrays concatenate as arrays (PG ||).
    if (op == "||") {
        // Raw primitive Bind evaluation also owns genuine UNKNOWN SQL
        // literals. Convert already-evaluated datums, never invoke an
        // operand twice or reinterpret typed/native cells as literals.
        const auto unknownLiteral=[](const Expr* expression) {
            const auto* literal=dynamic_cast<const LiteralExpr*>(expression);
            return literal && literal->typeName.empty() && !literal->preparedSubquery &&
                !literal->analyzedPrimitiveConstant && ExprHelper::inferParsedInputType(literal)=="unknown";
        };
        const auto codec=[](const ExprValue& other) {
            const auto type=ExprHelper::canonicalResultTypeName(other.typeName);
            return type=="bytea" || type=="jsonb" || type=="tsvector"?type:
                (type=="bit" || type=="bit varying")?std::string("bit varying"):std::string();
        };
        if (unknownLiteral(e->left.get())) {
            const auto target=codec(r);if(!target.empty())l=evalCast(nullptr,ctx,l,target);
        }
        if (unknownLiteral(e->right.get())) {
            const auto target=codec(l);if(!target.empty())r=evalCast(nullptr,ctx,r,target);
        }
        const auto leftJsonType=ExprHelper::canonicalResultTypeName(l.typeName);
        const auto rightJsonType=ExprHelper::canonicalResultTypeName(r.typeName);
        if (leftJsonType=="jsonb" && rightJsonType=="jsonb") {
            if (l.isNull || r.isNull) return ExprValue("jsonb","",true);
            return ExprValue("jsonb",JsonbValue::concatenate(
                JsonbValue::parse(l.value),JsonbValue::parse(r.value)).toString(),false);
        }
        if ((leftJsonType=="jsonb" && common_type_detail::category(rightJsonType)!='S') ||
            (rightJsonType=="jsonb" && common_type_detail::category(leftJsonType)!='S'))
            throw DbError("42883","operator does not exist for jsonb and non-jsonb operands");
        if (leftJsonType=="tsvector" && rightJsonType=="tsvector") {
            if (l.isNull || r.isNull) return ExprValue("tsvector","",true);
            return ExprValue("tsvector",TsVectorValue::concatenate(
                TsVectorValue::parse(l.value),TsVectorValue::parse(r.value)).toString(),false);
        }
        if ((leftJsonType=="tsvector" && common_type_detail::category(rightJsonType)!='S') ||
            (rightJsonType=="tsvector" && common_type_detail::category(leftJsonType)!='S'))
            throw DbError("42883","operator does not exist for tsvector and non-tsvector operands");
        const bool leftBit = isBitStringTypeName(l.typeName);
        const bool rightBit = isBitStringTypeName(r.typeName);
        if (leftBit != rightBit) {
            const auto other=ExprHelper::canonicalResultTypeName(leftBit?r.typeName:l.typeName);
            if (other!="text" && other!="character varying" && other!="character" &&
                other!="name" && other!="\"char\"")
                throw DbError("42883", "operator does not exist for bit and non-bit operands");
        }
        if (leftBit && rightBit) {
            if (l.isNull || r.isNull) return ExprValue("bit varying", "", true);
            if (l.value.size() > kMaxSupportedBitStringLength ||
                r.value.size() >
                    kMaxSupportedBitStringLength - l.value.size()) {
                throw DbError("54000", "bit string is too long");
            }
            return ExprValue("bit varying", l.value + r.value, false);
        }
        const bool byteaResult = isCanonicalByteaType(l.typeName) &&
                                 isCanonicalByteaType(r.typeName);
        ExpressionCollation resultCollation;
        if (!byteaResult) {
            resultCollation = resolvedExplicitResultCollation(e);
            if (e->predicateCollation) {
                resultCollation = e->predicateCollation->selected;
            } else if (resultCollation.identity.empty()) {
                resultCollation.comparisonName = mergeExplicitCollations(l.collation, r.collation);
                resultCollation.usesSystemLocale = l.collation.empty()
                    ? r.collationUsesSystemLocale : l.collationUsesSystemLocale;
            }
        }
        if (l.isNull || r.isNull) {
            ExprValue result(byteaResult ? "bytea" : "text", "", true);
            applyResultCollation(result, resultCollation);
            return result;
        }
        if (byteaResult) {
            std::string joined = parseByteaOrThrow(l).bytes();
            joined += parseByteaOrThrow(r).bytes();
            return ExprValue(
                "bytea", ByteaValue::fromBytes(std::move(joined)).toString(),
                false);
        }
        // The text concatenation operator casts bpchar operands to text.
        // That cast discards the blank padding, unlike concat(), which
        // preserves the original character datum's visible spaces.
        const auto textOutput=[](const ExprValue& value) {
            // Boolean's text cast emits true/false, whereas its direct wire
            // value is t/f. Do not concatenate the latter representation.
            if (ExprHelper::canonicalResultTypeName(value.typeName)=="boolean")
                return std::string(value.asBool()?"true":"false");
            if (ExprHelper::canonicalResultTypeName(value.typeName)=="jsonb")
                return JsonbValue::parse(value.value).toString();
            return value.value.substr(0,logicalCharacterByteLength(value));
        };
        ExprValue result(
            "text", textOutput(l) + textOutput(r),
            false);
        applyResultCollation(result, resultCollation);
        return result;
    }

    // JSON access operators (PostgreSQL):
    //   ->  field/array index as JSON    ->>  same but text (unquoted)
    //   #>  path 'a,b,0' as JSON        #>>  same but text
    //   @>  containment                  <@  contained-by (swapped @>)
    if (op == "->" || op == "->>" || op == "#>" || op == "#>>") {
        if (l.isNull || r.isNull) return ExprValue("text", "", true);
        std::string cur = l.value;
        if (op == "#>" || op == "#>>") {
            // Path text 'k1,k2,0' — split on commas, step through each.
            std::string path = r.value;
            if (path.size() >= 2 && path.front() == '\'' && path.back() == '\'')
                path = path.substr(1, path.size() - 2);
            // PG accepts the array-literal path form {a,b} as well as
            // bare a,b; strip the braces.
            if (path.size() >= 2 && path.front() == '{' && path.back() == '}')
                path = path.substr(1, path.size() - 2);
            std::vector<std::string> steps;
            std::string curStep;
            for (char pc : path) {
                if (pc == ',') { steps.push_back(curStep); curStep.clear(); }
                else curStep += pc;
            }
            if (!curStep.empty() || !steps.empty()) steps.push_back(curStep);
            for (const auto& st : steps) {
                if (st.empty()) continue;
                std::string next;
                if (!jsonStep(cur, st, next)) return ExprValue("text", "", true);
                cur = next;
            }
        } else {
            std::string next;
            if (!jsonStep(cur, r.value, next)) return ExprValue("text", "", true);
            cur = next;
        }
        if (op == "->" || op == "#>") return ExprValue("json", cur, false);
        // ->> / #>>: text form — unquote strings, JSON null -> SQL NULL.
        std::string t = trimStr(cur);
        if (t == "null" || t.empty()) return ExprValue("text", "", true);
        if (t.size() >= 2 && t.front() == '"' && t.back() == '"') {
            std::string o;
            if (!jsonUnquoteString(t, o))
                return ExprValue("text", "", true);
            return ExprValue("text", o, false);
        }
        return ExprValue("text", t, false);
    }
    if (op == "@@") {
        // Full-text match: tsvector @@ tsquery. The left side may be a
        // stored tsvector literal ('l':1,3 ...) or plain text; the right
        // side is a tsquery string.
        if (l.isNull || r.isNull) return ExprValue("boolean", "", true);
        return tsMatch(l.value, r.value);
    }
    if (op == "&&") {
        if (typeIsRange(l.typeName) && typeIsRange(r.typeName)) {
            const auto overlaps = rangesOverlap(l, r);
            if (!overlaps) return ExprValue("boolean", "", true);
            return ExprValue("boolean", *overlaps ? "t" : "f", false);
        }
        // SQL array overlap: any element (as a set) shared by both sides.
        if (l.isNull || r.isNull) return ExprValue("boolean", "", true);
        auto splitElems = [](const std::string& v) {
            std::vector<std::string> out;
            std::string t = trimStr(v);
            if (t.size() >= 2 && t.front() == 0x7B && t.back() == 0x7D) t = t.substr(1, t.size() - 2);
            std::string cur;
            int d = 0;
            for (char c : t) {
                if (c == 0x7B || c == 0x5B) ++d;
                else if (c == 0x7D || c == 0x5D) --d;
                if (c == 44 && d == 0) { out.push_back(trimStr(cur)); cur.clear(); }
                else cur += c;
            }
            if (!trimStr(cur).empty()) out.push_back(trimStr(cur));
            return out;
        };
        auto A = splitElems(l.value);
        auto B = splitElems(r.value);
        for (const auto& x : A)
            for (const auto& y : B)
                if (x == y) return ExprValue("boolean", "t", false);
        return ExprValue("boolean", "f", false);
    }

    if (op == "@>" || op == "<@") {
        // Two families share these operators:
        //   SQL arrays '{e1,e2}'  — element containment, recursive
        //   JSON '{"/["...'       — PostgreSQL JSON containment
        // SQL arrays are recognized by the '{' opener with ',' or '}' next
        // (a JSON object's first payload char is always '"'); JSON objects
        // always have quoted keys.
        const ExprValue& cont = (op == "@>") ? l : r;   // container
        const ExprValue& item = (op == "@>") ? r : l;   // contained
        if (typeIsRange(cont.typeName)) {
            const auto contains = rangeContains(cont, item);
            if (!contains) return ExprValue("boolean", "", true);
            return ExprValue("boolean", *contains ? "t" : "f", false);
        }
        if (cont.isNull || item.isNull) return ExprValue("boolean", "", true);
        auto looksSqlArray = [](const std::string& v) -> bool {
            std::string t = trimStr(v);
            if (t.size() < 2 || t.front() != '{' || t.back() == 0) return false;
            if (t.back() != '}') return false;
            // A JSON object always contains a top-level `":` (quoted key
            // followed by a colon) before any other structural char; a SQL
            // array's quoted elements are never followed by colons.
            bool inQ = false;
            for (size_t i = 1; i + 1 < t.size(); ++i) {
                char c = t[i];
                if (inQ) {
                    if (c == '\\') ++i;
                    else if (c == '"') inQ = false;
                    continue;
                }
                if (c == '"') { inQ = true; continue; }
                if (c == ':') return false; // JSON object
            }
            return true; // no key-colon shape: SQL array
        };
        if (looksSqlArray(cont.value) && looksSqlArray(item.value)) {
            std::vector<std::string> ce, ie;
            if (!splitSqlArrayElems(cont.value, ce) || !splitSqlArrayElems(item.value, ie))
                return ExprValue("boolean", "", true);
            // Every RHS element must appear in LHS (element-wise text match;
            // nested arrays match recursively by canonical text).
            bool res = true;
            for (const auto& e : ie) {
                bool found = false;
                for (const auto& c2 : ce) {
                    if (trimStr(c2) == trimStr(e)) { found = true; break; }
                }
                if (!found) { res = false; break; }
            }
            return ExprValue("boolean", res ? "t" : "f", false);
        }
        // JSON containment (recursive PostgreSQL semantics):
        std::function<bool(const std::string&, const std::string&)> contains =
            [&](const std::string& c, const std::string& i) -> bool {
            std::string ct = trimStr(c), it = trimStr(i);
            if (ct.empty() || it.empty()) return false;
            if (ct.front() == '{' && it.front() == '{') {
                std::vector<std::string> cm, im;
                if (!jsonTopLevelSplit(ct, '{', '}', cm)) return false;
                if (!jsonTopLevelSplit(it, '{', '}', im)) return false;
                for (const auto& m : im) {
                    size_t colon = std::string::npos; bool inQ = false;
                    for (size_t k = 0; k < m.size(); ++k) {
                        char c2 = m[k];
                        if (inQ) { if (c2 == '\\' && k + 1 < m.size()) ++k; else if (c2 == '"') inQ = false; }
                        else if (c2 == '"') inQ = true;
                        else if (c2 == ':') { colon = k; break; }
                    }
                    if (colon == std::string::npos) return false;
                    std::string k2 = trimStr(m.substr(0, colon));
                    std::string ku = k2;
                    if (k2.size() >= 2 && k2.front() == '"' &&
                        k2.back() == '"' &&
                        !jsonUnquoteString(k2, ku)) {
                        return false;
                    }
                    std::string want = trimStr(m.substr(colon + 1));
                    std::string got;
                    if (!jsonStep(ct, ku, got)) return false;
                    if (!contains(trimStr(got), want)) return false;
                }
                return true;
            }
            if (ct.front() == '[' && it.front() != '[' &&
                it.front() != '{') {
                std::vector<std::string> elements;
                if (!jsonTopLevelSplit(ct, '[', ']', elements)) return false;
                for (const auto& element : elements) {
                    const std::string candidate = trimStr(element);
                    if (!candidate.empty() && candidate.front() != '[' &&
                        candidate.front() != '{' &&
                        contains(candidate, it)) {
                        return true;
                    }
                }
                return false;
            }
            if (ct.front() == '[' && it.front() == '[') {
                std::vector<std::string> ce, ie;
                if (!jsonTopLevelSplit(ct, '[', ']', ce)) return false;
                if (!jsonTopLevelSplit(it, '[', ']', ie)) return false;
                for (const auto& e : ie) {
                    bool found = false;
                    for (const auto& c3 : ce) {
                        if (contains(trimStr(c3), trimStr(e))) { found = true; break; }
                    }
                    if (!found) return false;
                }
                return true;
            }
            // JSONB scalar equality is semantic rather than lexical: numeric
            // scale/exponent spelling and escaped string spelling do not
            // affect the value.
            if (ct.front() == '"' && it.front() == '"') {
                std::string containerString;
                std::string itemString;
                return jsonUnquoteString(ct, containerString) &&
                       jsonUnquoteString(it, itemString) &&
                       containerString == itemString;
            }
            if (jsonTypeOf(ct) == "number" &&
                jsonTypeOf(it) == "number") {
                const auto containerNumber = tryParseNumeric(ct);
                const auto itemNumber = tryParseNumeric(it);
                return containerNumber && itemNumber &&
                       *containerNumber == *itemNumber;
            }
            // Other scalars (or mixed shapes) have canonical spellings.
            return ct == it;
        };
        const bool res = contains(cont.value, item.value);
        return ExprValue("boolean", res ? "t" : "f", false);
    }

    // LIKE / ILIKE / SIMILAR TO
    if (op == "like" || op == "not like" || op == "ilike" || op == "not ilike" ||
        op == "similar to" || op == "not similar to") coercePatternTextArgument(r);
    if ((op == "like" || op == "not like" ||
         op == "ilike" || op == "not ilike" ||
         op == "similar to" || op == "not similar to") &&
        (l.isNull || r.isNull)) {
        return ExprValue("boolean", "", true);
    }
    if (op == "like" || op == "not like") {
        const bool bytes = ExprHelper::canonicalResultTypeName(l.typeName) == "bytea";
        bool m = bytes ? likeMatchWithEscape(parseByteaOrThrow(l).bytes(),
            parseByteaOrThrow(r).bytes(), "\\", false, true)
            : likeMatch(l.value, r.value);
        if (op == "not like") m = !m;
        return ExprValue("boolean", m ? "t" : "f", false);
    }
    if (op == "ilike" || op == "not ilike") {
        const std::string locale = collation::normalizeName(l.collation.empty() ? r.collation : l.collation);
        bool m = likeMatchWithEscape(l.value,r.value,"\\",true,false,
                                     locale == "c" || locale == "posix");
        if (op == "not ilike") m = !m;
        return ExprValue("boolean", m ? "t" : "f", false);
    }
    if (op == "similar to" || op == "not similar to") {
        const std::string locale = collation::normalizeName(l.collation.empty() ? r.collation : l.collation);
        bool m = similarToMatchEscape(l.value,r.value,"\\",locale == "c" || locale == "posix");
        if (op == "not similar to") m = !m;
        return ExprValue("boolean", m ? "t" : "f", false);
    }

    // IN / NOT IN list
    if (op == "in" || op == "not in") {
        if (l.isNull) return ExprValue("boolean", "", true);
        // Parser currently stores IN list as raw literal text; split on space
        std::string listText = r.value;
        std::istringstream iss(listText);
        std::string tok;
        while (iss >> tok) {
            if (compareValues(l, ExprValue("character varying", unquote(tok), false)) == 0)
                return ExprValue("boolean", op == "in" ? "t" : "f", false);
        }
        return ExprValue("boolean", op == "in" ? "f" : "t", false);
    }

    return ExprValue{};
}

// ----------------------------------------------------------------------------
// CASE expressions
// ----------------------------------------------------------------------------

ExprValue ExprEvaluator::evalCase(const CaseExpr* e, const RowContext& ctx) const {
    if (!e) return ExprValue{};
    const auto resultCollation = resolvedExplicitResultCollation(e);
    auto withResultCollation = [&](ExprValue value) {
        if (e->commonResultMetadata && e->commonResultMetadata->kind == DatumKind::Scalar)
            value.typeName = e->resolvedResultType;
        applyResultCollation(value, resultCollation);
        return value;
    };
    const bool simpleCase = static_cast<bool>(e->switchExpr);
    if(!e->simpleEnumComparisons.empty() && e->simpleEnumComparisons.size()!=e->whenClauses.size())
        throw DbError("XX000","simple CASE has incomplete enum operator bindings");
    const ExprValue switchValue = simpleCase
        ? eval(e->switchExpr.get(), ctx) : ExprValue{};
    size_t clauseIndex = 0;
    for (const auto& wc : e->whenClauses) {
        bool match = false;
        if (simpleCase) {
            ExprValue condition = eval(wc.first.get(), ctx);
            ExprValue left = switchValue;
            if (clauseIndex < e->simplePredicateCollations.size())
                applyPredicateCollation(e->simplePredicateCollations[clauseIndex], left, condition);
            ExprValue equal;
            if (!e->simpleEnumComparisons.empty() && e->simpleEnumComparisons.at(clauseIndex)) {
                equal=comparePrepared(*e->simpleEnumComparisons[clauseIndex],left,condition);
            } else if (!e->simpleComparisonTypes.empty()) {
                if (e->simpleComparisonTypes.size() != e->whenClauses.size())
                    throw DbError("XX000", "simple CASE has incomplete operator bindings");
                const auto& types = e->simpleComparisonTypes[clauseIndex];
                const auto coerce = [&](const ExprValue& value, const std::string& target) {
                    if (ExprHelper::canonicalResultTypeName(value.typeName) == target) return value;
                    if (target == "bpchar" || target == "bit") {
                        // An implicit unconstrained binary cast must not use
                        // explicit CHAR/BIT's default typmod of one.
                        ExprValue result = value; result.typeName = target;
                        return result;
                    }
                    return evalCast(nullptr, ctx, value, target);
                };
                left = coerce(left, types.first);
                condition = coerce(condition, types.second);
                const bool floating = types.first == "real" || types.first == "double precision";
                if (floating && (types.second == "real" || types.second == "double precision") &&
                    !left.isNull && !condition.isNull) {
                    // REAL's shortest round-trip text represents a float4,
                    // not an independently parsed float8. PostgreSQL's cross
                    // float operator promotes the already-rounded float4.
                    const double a = types.first == "real"
                        ? static_cast<double>(parseRealCastValue(left)) : parseDoubleCastValue(left);
                    const double b = types.second == "real"
                        ? static_cast<double>(parseRealCastValue(condition)) : parseDoubleCastValue(condition);
                    equal = ExprValue("boolean", (a == b || (std::isnan(a) && std::isnan(b))) ? "t" : "f", false);
                } else equal = applyComparison("=", left, condition);
            } else equal = applyComparison("=", left, condition);
            match = !equal.isNull && equal.asBool();
        } else {
            match = eval(wc.first.get(), ctx).asBool();
        }
        if (match) return withResultCollation(eval(wc.second.get(), ctx));
        ++clauseIndex;
    }
    if (e->elseExpr)
        return withResultCollation(eval(e->elseExpr.get(), ctx));
    return withResultCollation(ExprValue("unknown", "", true));
}

// ----------------------------------------------------------------------------
// CAST
// ----------------------------------------------------------------------------

enum class IntegerCastTarget { SmallInt, Integer, BigInt };

static ExprValue castToIntegerRange(const ExprValue& value,
                                    const std::string& targetType);
static ExprValue castToNumericRange(const ExprValue& value);
static ExprValue castToDateRange(const ExprValue& value);
static ExprValue castToTimestampRange(const ExprValue& value,
                                      const std::string& targetType);

static const char* integerCastTypeName(IntegerCastTarget target) {
    switch (target) {
        case IntegerCastTarget::SmallInt: return "smallint";
        case IntegerCastTarget::Integer:  return "integer";
        case IntegerCastTarget::BigInt:   return "bigint";
    }
    return "integer";
}

[[noreturn]] static void throwIntegerCastRangeError(IntegerCastTarget target) {
    throw DbError("22003",
        std::string(integerCastTypeName(target)) +
        " out of range");
}

[[noreturn]] static void throwIntegerCastSyntaxError(
    IntegerCastTarget target, const std::string& value) {
    throw DbError("22P02",
        "invalid input syntax for type " +
        std::string(integerCastTypeName(target)) + ": '" + value +
        "'");
}

enum class SignedIntegerParseResult { Ok, Invalid, OutOfRange };

static SignedIntegerParseResult parseSignedInteger(
    const std::string& input, int64_t& result) {
    const std::string text = trimStr(input);
    if (text.empty()) return SignedIntegerParseResult::Invalid;
    try {
        size_t consumed = 0;
        result = std::stoll(text, &consumed, 10);
        return consumed == text.size() ? SignedIntegerParseResult::Ok
                                       : SignedIntegerParseResult::Invalid;
    } catch (const std::invalid_argument&) {
        return SignedIntegerParseResult::Invalid;
    } catch (const std::out_of_range&) {
        return SignedIntegerParseResult::OutOfRange;
    }
}

static int64_t parseIntegerCastInput(const std::string& integerText, IntegerCastTarget target,
                                     const std::string& original) {
    // Integer text input has radix prefixes and digit separators, and
    // overflow-vs-trailing-syntax precedence depends on the target width.
    const unsigned bits = target == IntegerCastTarget::SmallInt ? 16U :
                          target == IntegerCastTarget::Integer ? 32U : 64U;
    const auto parsed = parsePostgresIntegerText(integerText, bits);
    if (parsed.error == IntegerTextError::InvalidSyntax)
        throwIntegerCastSyntaxError(target, trimStr(original));
    if (parsed.error == IntegerTextError::OutOfRange)
        throwIntegerCastRangeError(target);
    return parsed.value;
}

static ExprValue castToInteger(const ExprValue& value,
                               IntegerCastTarget target) {
    const std::string sourceType = ExprHelper::canonicalResultTypeName(value.typeName);

    if (sourceType == "bit") {
        if (target == IntegerCastTarget::SmallInt)
            throw DbError("42846", "cannot cast type bit to smallint");
        const size_t width = target == IntegerCastTarget::Integer ? 32U : 64U;
        if (value.value.size() > width) throwIntegerCastRangeError(target);
        uint64_t bits = 0;
        for (const char bit : value.value) {
            if (bit != '0' && bit != '1')
                throw DbError("22P02", "invalid input syntax for type bit");
            bits = (bits << 1) | static_cast<unsigned>(bit == '1');
        }
        int64_t converted = 0;
        if (value.value.size() == width &&
            (bits & (uint64_t{1} << (width - 1))) != 0) {
            // Only a full-width bit string is signed. Avoid both signed
            // overflow and implementation-defined uint64_t-to-int64_t casts.
            if (width == 64) {
                converted = bits == (uint64_t{1} << 63)
                    ? std::numeric_limits<int64_t>::min()
                    : -static_cast<int64_t>((~bits) + 1U);
            } else {
                converted = static_cast<int64_t>(bits) - (int64_t{1} << 32);
            }
        } else {
            converted = static_cast<int64_t>(bits);
        }
        return ExprValue(integerCastTypeName(target), std::to_string(converted), false);
    }

    if (isCanonicalByteaType(sourceType)) {
        const ByteaValue parsedBytes = parseByteaOrThrow(value);
        const std::string& bytes = parsedBytes.bytes();
        const size_t width = target == IntegerCastTarget::SmallInt ? 2U :
                             target == IntegerCastTarget::Integer ? 4U : 8U;
        if (bytes.size() > width) {
            throw DbError("22003",
                "invalid byte sequence for encoding integer");
        }
        uint64_t bits = 0;
        for (const unsigned char byte : bytes)
            bits = (bits << 8) | byte;
        int64_t converted = 0;
        if (bytes.size() == width &&
            (bits & (uint64_t{1} << (width * 8 - 1))) != 0) {
            if (width == 8) {
                converted = bits == (uint64_t{1} << 63)
                    ? std::numeric_limits<int64_t>::min()
                    : -static_cast<int64_t>((~bits) + 1U);
            } else {
                const uint64_t mask =
                    ~((uint64_t{1} << (width * 8)) - 1);
                converted = static_cast<int64_t>(bits | mask);
            }
        } else {
            converted = static_cast<int64_t>(bits);
        }
        return ExprValue(integerCastTypeName(target),
                         std::to_string(converted), false);
    }

    if (sourceType == "boolean" || sourceType == "bool") {
        if (target != IntegerCastTarget::Integer) {
            throw DbError("42846",
                "cannot cast type boolean to " +
                std::string(integerCastTypeName(target)));
        }
        return ExprValue("integer", value.asBool() ? "1" : "0", false);
    }

    const bool numericSource =
        sourceType == "numeric" || sourceType == "decimal" ||
        sourceType.rfind("numeric(", 0) == 0 ||
        sourceType.rfind("decimal(", 0) == 0;
    const bool floatingSource =
        sourceType == "real" || sourceType == "float4" ||
        sourceType == "float" || sourceType == "float8" ||
        sourceType == "double" || sourceType == "double precision";

    int64_t converted = 0;
    if (floatingSource) {
        const std::string text = trimStr(value.value);
        double parsed = 0.0;
        try {
            // Recover the actual float4/float8 datum before rounding it to an
            // integer; float4's shortest text is not an independent float8.
            parsed = sourceType == "real"
                ? static_cast<double>(parseRealCastValue(value))
                : parseDoubleCastValue(value);
        } catch (const DbError& error) {
            if (error.sqlState() == "22P02")
                throwIntegerCastSyntaxError(target, text);
            if (error.sqlState() == "22003")
                throwIntegerCastRangeError(target);
            throw;
        }

        const long double rounded =
            std::nearbyint(static_cast<long double>(parsed));
        const int bitWidth = target == IntegerCastTarget::SmallInt ? 16 :
                             target == IntegerCastTarget::Integer ? 32 : 64;
        const long double upperExclusive = std::ldexp(1.0L, bitWidth - 1);
        if (!std::isfinite(rounded) || rounded < -upperExclusive ||
            rounded >= upperExclusive) {
            throwIntegerCastRangeError(target);
        }
        converted = static_cast<int64_t>(rounded);
    } else {
        std::string integerText = value.value;
        if (numericSource) {
            auto numeric = tryParseNumeric(value.value);
            if (!numeric)
                throwIntegerCastSyntaxError(target, trimStr(value.value));
            if (!numeric->isFinite()) {
                const char* special = numeric->isNaN() ? "NaN" : "infinity";
                throw DbError("0A000", std::string("cannot convert ") +
                              special + " to " + integerCastTypeName(target));
            }
            integerText = numeric->withScale(0).toString();
        }

        converted = parseIntegerCastInput(integerText, target, value.value);
    }

    return ExprValue(integerCastTypeName(target), std::to_string(converted),
                     false);
}

static ExprValue castToBytea(const ExprValue& value) {
    const std::string sourceType = toLower(value.typeName);
    size_t width = 0;
    if (sourceType == "smallint" || sourceType == "int2") width = 2;
    else if (sourceType == "integer" || sourceType == "int" ||
             sourceType == "int4") width = 4;
    else if (sourceType == "bigint" || sourceType == "int8") width = 8;

    if (width != 0) {
        int64_t signedValue = 0;
        const SignedIntegerParseResult parsed =
            parseSignedInteger(value.value, signedValue);
        if (parsed != SignedIntegerParseResult::Ok) {
            throwIntegerCastSyntaxError(
                width == 2 ? IntegerCastTarget::SmallInt :
                width == 4 ? IntegerCastTarget::Integer :
                             IntegerCastTarget::BigInt,
                trimStr(value.value));
        }
        uint64_t bits = static_cast<uint64_t>(signedValue);
        std::string bytes(width, '\0');
        for (size_t index = width; index > 0; --index) {
            bytes[index - 1] = static_cast<char>(bits & 0xffU);
            bits >>= 8;
        }
        return ExprValue(
            "bytea", ByteaValue::fromBytes(std::move(bytes)).toString(),
            false);
    }

    ByteaValue bytes;
    if (!ByteaValue::parse(value.value, bytes)) {
        // PostgreSQL's lowercase hex input decoder reports invalid parameter
        // value; malformed traditional backslash/octal input is text syntax.
        const bool hexInput = value.value.size() >= 2 &&
            value.value[0] == '\\' && value.value[1] == 'x';
        throw DbError(hexInput ? "22023" : "22P02",
            "invalid input syntax for type bytea");
    }
    return ExprValue("bytea", bytes.toString(), false);
}

[[noreturn]] static void throwFloatingCastSyntaxError(
    const std::string& targetType, const std::string& value) {
    throw DbError("22P02",
        "invalid input syntax for type " + targetType + ": '" + value +
        "'");
}

[[noreturn]] static void throwFloatingCastRangeError(
    const std::string& targetType) {
    throw DbError("22003",
        "value out of range for type " + targetType);
}

static void rejectBooleanFloatingCast(const ExprValue& value,
                                      const std::string& targetType) {
    const std::string sourceType = toLower(value.typeName);
    if (sourceType == "boolean" || sourceType == "bool") {
        throw DbError("42846",
            "cannot cast type boolean to " + targetType);
    }
}

static float parseRealCastValue(const ExprValue& value) {
    rejectBooleanFloatingCast(value, "real");
    const std::string text = trimStr(value.value);
    if (text.empty()) throwFloatingCastSyntaxError("real", text);

    errno = 0;
    char* end = nullptr;
    const float parsed = std::strtof(text.c_str(), &end);
    const int parseError = errno;
    // ERANGE is also reported for representable subnormal values. PostgreSQL
    // preserves those, but rejects finite input that overflows to infinity or
    // underflows all the way to zero.
    if (parseError == ERANGE &&
        (parsed == 0.0f || std::isinf(parsed))) {
        throwFloatingCastRangeError("real");
    }
    if (end == text.c_str() || !end || end != text.c_str() + text.size())
        throwFloatingCastSyntaxError("real", text);
    return parsed;
}

static double parseDoubleCastValue(const ExprValue& value) {
    rejectBooleanFloatingCast(value, "double precision");
    if (ExprHelper::canonicalResultTypeName(value.typeName) == "real")
        return static_cast<double>(parseRealCastValue(value));
    const std::string text = trimStr(value.value);
    if (text.empty())
        throwFloatingCastSyntaxError("double precision", text);

    errno = 0;
    char* end = nullptr;
    const double parsed = std::strtod(text.c_str(), &end);
    const int parseError = errno;
    if (parseError == ERANGE &&
        (parsed == 0.0 || std::isinf(parsed))) {
        throwFloatingCastRangeError("double precision");
    }
    if (end == text.c_str() || !end || end != text.c_str() + text.size())
        throwFloatingCastSyntaxError("double precision", text);
    return parsed;
}

template <typename Floating>
static std::string formatFloatingCastValue(Floating value) {
    if constexpr (std::is_same_v<Floating, double>)
        return float8_output_detail::format(value);
    if (std::isnan(value)) return "NaN";
    if (std::isinf(value))
        return std::signbit(value) ? "-Infinity" : "Infinity";

    char buffer[64];
    const auto converted = std::to_chars(
        buffer, buffer + sizeof(buffer), value, std::chars_format::general);
    if (converted.ec == std::errc())
        return std::string(buffer, converted.ptr);

    std::ostringstream output;
    output << std::setprecision(std::numeric_limits<Floating>::max_digits10)
           << value;
    return output.str();
}

struct NumericCastSpec {
    bool matches = false;
    bool hasTypmod = false;
    int precision = 0;
    int scale = 0;
};

[[noreturn]] static void throwNumericCastSyntaxError(
    const std::string& value) {
    throw DbError("22P02",
        "invalid input syntax for type numeric: '" + value +
        "'");
}

[[noreturn]] static void throwNumericCastOverflow() {
    throw DbError("22003",
        "numeric field overflow");
}

[[noreturn]] static void throwNumericTypmodError(
    const std::string& message) {
    throw DbError("22023",
        message);
}

static int parseNumericTypmodInteger(const std::string& text,
                                     const std::string& field) {
    int64_t parsed = 0;
    if (parseSignedInteger(text, parsed) != SignedIntegerParseResult::Ok ||
        parsed < std::numeric_limits<int>::min() ||
        parsed > std::numeric_limits<int>::max()) {
        throwNumericTypmodError("invalid NUMERIC " + field);
    }
    return static_cast<int>(parsed);
}

static NumericCastSpec parseNumericCastSpec(const std::string& target) {
    NumericCastSpec spec;
    std::string base;
    if (target == "numeric" || target == "decimal") {
        spec.matches = true;
        return spec;
    }
    if (target.rfind("numeric(", 0) == 0) {
        base = "numeric";
    } else if (target.rfind("decimal(", 0) == 0) {
        base = "decimal";
    } else {
        return spec;
    }

    spec.matches = true;
    spec.hasTypmod = true;
    const size_t open = base.size();
    const size_t close = target.rfind(')');
    if (close == std::string::npos || close != target.size() - 1 ||
        close <= open + 1) {
        throwNumericTypmodError("invalid NUMERIC type modifier");
    }

    const std::string body = target.substr(open + 1, close - open - 1);
    const size_t comma = body.find(',');
    if (comma != std::string::npos && body.find(',', comma + 1) !=
                                         std::string::npos) {
        throwNumericTypmodError("invalid NUMERIC type modifier");
    }
    const std::string precisionText =
        comma == std::string::npos ? body : body.substr(0, comma);
    const std::string scaleText =
        comma == std::string::npos ? "0" : body.substr(comma + 1);
    spec.precision = parseNumericTypmodInteger(precisionText, "precision");
    spec.scale = parseNumericTypmodInteger(scaleText, "scale");
    if (spec.precision < 1 || spec.precision > Numeric::kMaxPrecision) {
        throwNumericTypmodError(
            "NUMERIC precision " + std::to_string(spec.precision) +
            " must be between 1 and " +
            std::to_string(Numeric::kMaxPrecision));
    }
    if (spec.scale < -Numeric::kMaxPrecision ||
        spec.scale > Numeric::kMaxPrecision) {
        throwNumericTypmodError(
            "NUMERIC scale " + std::to_string(spec.scale) +
            " must be between -" + std::to_string(Numeric::kMaxPrecision) +
            " and " + std::to_string(Numeric::kMaxPrecision));
    }
    return spec;
}

static std::string formatNumericCastValue(const Numeric& numeric,
                                          int scale) {
    std::string result = numeric.toString();
    if (!numeric.isFinite() || scale <= 0) return result;

    int currentScale = 0;
    const size_t dot = result.find('.');
    if (dot != std::string::npos)
        currentScale = static_cast<int>(result.size() - dot - 1);
    if (currentScale < scale) {
        if (dot == std::string::npos) result.push_back('.');
        result.append(static_cast<size_t>(scale - currentScale), '0');
    }
    return result;
}

static ExprValue castToNumeric(const ExprValue& value,
                               const NumericCastSpec& spec) {
    const std::string sourceType = toLower(value.typeName);
    if (sourceType == "boolean" || sourceType == "bool") {
        throw DbError("42846",
            "cannot cast type boolean to numeric");
    }
    std::optional<Numeric> numeric;
    if (sourceType == "money") {
        const auto money = tryParseMoney(value.value);
        if (!money) throwNumericCastSyntaxError(trimStr(value.value));
        numeric.emplace(money->decimalString(
            StorageEngine::getMoneyLocale()));
    }
    try {
        if (!numeric) numeric.emplace(value.value);
    } catch (const std::invalid_argument& error) {
        const std::string message = error.what();
        if (message.find("exceeds maximum") != std::string::npos ||
            message.find("out of range") != std::string::npos) {
            throwNumericCastOverflow();
        }
        throwNumericCastSyntaxError(trimStr(value.value));
    }
    if (!spec.hasTypmod)
        return ExprValue("numeric", numeric->toString(), false);
    if (numeric->isNaN())
        return ExprValue("numeric", "NaN", false);
    if (numeric->isInfinite()) throwNumericCastOverflow();

    Numeric rounded;
    try {
        rounded = numeric->withScale(spec.scale);
    } catch (const std::invalid_argument&) {
        throwNumericCastOverflow();
    }
    const int allowedDigitsBeforeDecimal = spec.precision - spec.scale;
    const int actualDigitsBeforeDecimal =
        rounded.precision() - rounded.scale();
    if (rounded.sign() != 0 &&
        actualDigitsBeforeDecimal > allowedDigitsBeforeDecimal) {
        throwNumericCastOverflow();
    }
    return ExprValue("numeric",
                     formatNumericCastValue(rounded, spec.scale), false);
}

static bool isTextCastSourceType(const std::string& sourceType);

static ExprValue castToMoney(const ExprValue& value) {
    const std::string sourceType = toLower(value.typeName);
    if (sourceType == "boolean" || sourceType == "bool") {
        throw DbError("42846",
            "cannot cast type boolean to money");
    }
    const bool textual = isTextCastSourceType(sourceType);
    const bool numeric = isNumericTypeName(sourceType) ||
        sourceType == "real" || sourceType == "float" ||
        sourceType == "float4" || sourceType == "float8" ||
        sourceType == "double" || sourceType == "double precision";
    if (sourceType != "money" && !textual && !numeric) {
        throw DbError("42846",
            "cannot cast type " + sourceType +
            " to money");
    }
    std::string input = value.value;
    if (numeric) {
        try {
            const Numeric normalized(input);
            if (!normalized.isFinite()) throw std::invalid_argument("non-finite");
            input = normalized.toString();
        } catch (const std::invalid_argument&) {
            throw DbError("22P02",
                "invalid input syntax for type money: '" +
                trimStr(value.value) + "'");
        }
    }
    Money money;
    const std::string locale = StorageEngine::getMoneyLocale();
    const bool parsed = sourceType == "money" || textual
        ? Money::parse(input, money, locale)
        : Money::parseDecimal(input, money, locale);
    if (!parsed) {
        throw DbError("22P02",
            "invalid input syntax for type money: '" +
            trimStr(value.value) + "'");
    }
    return ExprValue("money", money.format(locale), false);
}

static std::optional<bool> parseBooleanCastText(const std::string& input) {
    return parsePostgresBoolean(input);
}

static ExprValue castToBoolean(const ExprValue& value) {
    const std::string sourceType = toLower(value.typeName);
    const bool booleanSource =
        sourceType == "boolean" || sourceType == "bool";
    const bool integerSource =
        sourceType == "integer" || sourceType == "int" ||
        sourceType == "int4";
    const bool textSource =
        sourceType.empty() || sourceType == "unknown" ||
        sourceType == "text" || sourceType == "varchar" ||
        sourceType == "character varying" || sourceType == "char" ||
        sourceType == "character" || sourceType == "bpchar" ||
        sourceType.rfind("varchar(", 0) == 0 ||
        sourceType.rfind("character(", 0) == 0 ||
        sourceType.rfind("character varying(", 0) == 0;

    if (integerSource) {
        int64_t integer = 0;
        const SignedIntegerParseResult parsed =
            parseSignedInteger(value.value, integer);
        if (parsed == SignedIntegerParseResult::OutOfRange)
            throwIntegerCastRangeError(IntegerCastTarget::Integer);
        if (parsed != SignedIntegerParseResult::Ok) {
            throw DbError("22P02",
                "invalid input syntax for type integer: '" +
                trimStr(value.value) + "'");
        }
        return ExprValue("boolean", integer == 0 ? "f" : "t", false);
    }

    if (!booleanSource && !textSource) {
        throw DbError("42846",
            "cannot cast type " + sourceType +
            " to boolean");
    }
    const auto parsed = parseBooleanCastText(value.value);
    if (!parsed) {
        throw DbError("22P02",
            "invalid input syntax for type boolean: '" +
            trimStr(value.value) + "'");
    }
    return ExprValue("boolean", *parsed ? "t" : "f", false);
}

static bool isTextCastSourceType(const std::string& sourceType) {
    return sourceType.empty() || sourceType == "unknown" ||
           sourceType == "text" || sourceType == "varchar" ||
           sourceType == "character varying" || sourceType == "char" ||
           sourceType == "character" || sourceType == "bpchar" ||
           sourceType.rfind("varchar(", 0) == 0 ||
           sourceType.rfind("character(", 0) == 0 ||
           sourceType.rfind("character varying(", 0) == 0;
}

static ExprValue castToUuid(const ExprValue& value) {
    const std::string sourceType = toLower(value.typeName);
    if (sourceType != "uuid" && !isTextCastSourceType(sourceType)) {
        throw DbError("42846",
            "cannot cast type " + sourceType +
            " to uuid");
    }
    UuidValue uuid;
    if (!UuidValue::parse(value.value, uuid)) {
        throw DbError("22P02",
            "invalid input syntax for type uuid: '" +
            trimStr(value.value) + "'");
    }
    return ExprValue("uuid", uuid.toString(), false);
}

static bool isTimestampCastSourceType(const std::string& sourceType) {
    return sourceType == "timestamp" || sourceType == "timestamptz" ||
           sourceType == "timestamp without time zone" ||
           sourceType == "timestamp with time zone";
}

static bool resemblesTemporalFieldText(const std::string& text) {
    bool hasDigit = false;
    for (const unsigned char ch : text) {
        if (std::isdigit(ch)) {
            hasDigit = true;
            continue;
        }
        if (std::isspace(ch) || ch == '-' || ch == '+' || ch == ':' ||
            ch == '.' || ch == 'T' || ch == 't' || ch == 'Z' || ch == 'z') {
            continue;
        }
        return false;
    }
    return hasDigit;
}

[[noreturn]] static void throwTemporalCastError(
    const std::string& targetType, const std::string& value) {
    if (resemblesTemporalFieldText(value)) {
        throw DbError("22008",
            "date/time field value out of range: '" + value +
            "'");
    }
    throw DbError("22007",
        "invalid input syntax for type " + targetType + ": '" + value +
        "'");
}

[[noreturn]] static void throwUnsupportedTemporalCast(
    const std::string& sourceType, const std::string& targetType) {
    throw DbError("42846",
        "cannot cast type " + sourceType + " to " + targetType);
}

static std::string normalizeDefaultTimeInput(const std::string& input, int precision = -1) {
    std::string clock = trimStr(input);
    const auto fail = [](const char* state) -> void {
        throw DbError(state, "invalid input syntax or range for type time");
    };
    if (clock.empty()) fail("22007");
    const size_t zonePosition = clock.find_first_of("+-", 1);
    std::string zone;
    if (zonePosition != std::string::npos) {
        zone = trimStr(clock.substr(zonePosition));
        clock = trimStr(clock.substr(0, zonePosition));
    } else if (clock.back() == 'Z' || clock.back() == 'z') {
        zone = clock.substr(clock.size() - 1);
        clock = trimStr(clock.substr(0, clock.size() - 1));
    }
    // TIME keeps the local clock but still validates an explicit offset.
    if (!zone.empty()) {
        if (zone.size() == 5 && (zone.front() == '+' || zone.front() == '-') &&
            zone.find_first_not_of("0123456789", 1) == std::string::npos)
            zone.insert(3, ":");
        if (parseTimestampToSeconds("2000-01-01 00:00:00" + zone) == 0) {
            const bool numeric = zone.find_first_not_of("+-0123456789:") == std::string::npos;
            fail(numeric ? "22009" : "22007");
        }
    }
    const auto field = [&](const std::string& text, int maximum) {
        if (text.empty() || text.find_first_not_of("0123456789") != std::string::npos)
            fail("22007");
        int number = 0;
        for (const char digit : text) {
            if (number > maximum) fail("22008");
            number = number * 10 + (digit - '0');
        }
        if (number > maximum) fail("22008");
        return number;
    };
    const size_t firstColon = clock.find(':');
    if (firstColon == std::string::npos) fail("22007");
    const size_t secondColon = clock.find(':', firstColon + 1);
    if (secondColon != std::string::npos &&
        clock.find(':', secondColon + 1) != std::string::npos) fail("22007");
    const int hours = field(clock.substr(0, firstColon), 24);
    const size_t minuteEnd = secondColon == std::string::npos ? clock.size() : secondColon;
    const int minutes = field(clock.substr(firstColon + 1, minuteEnd - firstColon - 1), 59);
    int seconds = 0;
    std::string fraction;
    if (secondColon != std::string::npos) {
        const std::string tail = clock.substr(secondColon + 1);
        const size_t dot = tail.find('.');
        seconds = field(tail.substr(0, dot), 60);
        if (dot != std::string::npos) {
            if (dot + 1 == tail.size() ||
                tail.find_first_not_of("0123456789", dot + 1) != std::string::npos) fail("22007");
            fraction = tail.substr(dot);
        }
    }
    const auto parts = parseIntervalInput(std::to_string(hours) + ":" +
        std::to_string(minutes) + ":" + std::to_string(seconds) + fraction);
    const auto state = intervalInputSqlState(parts);
    if (!state.empty()) fail(state == "22015" ? "22008" : "22007");
    if (parts.months || parts.days || parts.micros < 0 || parts.micros > 86400000000LL)
        fail("22008");
    // Integer input rounding includes half-even and carries through 24h.
    // Formatting must not retain unrounded text or pass the clock via double.
    int64_t micros = parts.micros;
    if (precision >= 0 && precision < 6) {
        int64_t scale = 1;
        for (int digit = precision; digit < 6; ++digit) scale *= 10;
        // Typmod rounding is a separate stage from input half-even. Valid
        // TIME clocks are nonnegative; a positive half rounds upward.
        micros = ((micros + scale / 2) / scale) * scale;
    }
    char buffer[32];
    std::snprintf(buffer, sizeof(buffer), "%02lld:%02lld:%02lld",
        static_cast<long long>(micros / 3600000000LL),
        static_cast<long long>((micros / 60000000LL) % 60),
        static_cast<long long>((micros / 1000000LL) % 60));
    std::string result = buffer;
    if (const int64_t remainder = micros % 1000000) {
        std::string digits = std::to_string(remainder);
        digits.insert(digits.begin(), 6 - digits.size(), '0');
        while (digits.back() == '0') digits.pop_back();
        result += "." + digits;
    }
    return result;
}

static ExprValue castToDate(const ExprValue& value) {
    const std::string sourceType = toLower(value.typeName);
    const bool dateSource = sourceType == "date";
    const bool timestampSource = isTimestampCastSourceType(sourceType);
    if (!dateSource && !timestampSource &&
        !isTextCastSourceType(sourceType)) {
        throwUnsupportedTemporalCast(sourceType, "date");
    }

    std::string text = trimStr(value.value);
    const std::string lowered = toLower(text);
    if (lowered == "infinity" || lowered == "-infinity")
        return ExprValue("date", lowered, false);
    if (timestampSource) {
        const size_t separator = text.find_first_of(" T");
        if (separator != std::string::npos) text.resize(separator);
    }

    const Date date(text.c_str());
    if (date.year == 0) throwTemporalCastError("date", trimStr(value.value));
    return ExprValue("date", str(date), false);
}

static ExprValue castToTimestamp(const ExprValue& value,
                                 const std::string& targetType) {
    const std::string sourceType = toLower(value.typeName);
    const bool dateSource = sourceType == "date";
    if (!dateSource && !isTimestampCastSourceType(sourceType) &&
        !isTextCastSourceType(sourceType)) {
        throwUnsupportedTemporalCast(sourceType, targetType);
    }

    std::string text = trimStr(value.value);
    const std::string lowered = toLower(text);
    if (lowered == "infinity" || lowered == "-infinity")
        return ExprValue(targetType, lowered, false);
    if (dateSource) {
        const Date date(text.c_str());
        if (date.year == 0) throwTemporalCastError(targetType, text);
        text = str(date) + " 00:00:00";
    }

    const size_t separator = text.find_first_of(" Tt");
    std::string dateText = separator == std::string::npos
        ? text : text.substr(0, separator);
    std::string timeAndZone = separator == std::string::npos
        ? "00:00:00" : trimStr(text.substr(separator + 1));
    const Date parsedDate(dateText.c_str());
    if (parsedDate.year == 0 || timeAndZone.empty() ||
        timeAndZone.find_first_of(" \t\r\n") != std::string::npos) {
        throwTemporalCastError(targetType, text);
    }

    size_t zonePosition = std::string::npos;
    for (size_t i = 1; i < timeAndZone.size(); ++i) {
        if (timeAndZone[i] == '+' || timeAndZone[i] == '-') {
            zonePosition = i;
            break;
        }
    }
    std::string zone;
    if (zonePosition != std::string::npos) {
        zone = timeAndZone.substr(zonePosition);
        timeAndZone.resize(zonePosition);
    } else if (!timeAndZone.empty() &&
               (timeAndZone.back() == 'Z' || timeAndZone.back() == 'z')) {
        zone = timeAndZone.substr(timeAndZone.size() - 1);
        timeAndZone.pop_back();
    }

    const size_t firstColon = timeAndZone.find(':');
    const size_t secondColon = firstColon == std::string::npos
        ? std::string::npos : timeAndZone.find(':', firstColon + 1);
    if (firstColon == std::string::npos || secondColon == std::string::npos ||
        timeAndZone.find(':', secondColon + 1) != std::string::npos) {
        throwTemporalCastError(targetType, text);
    }
    const auto parseUnsignedField = [](const std::string& field,
                                       long long& output) {
        if (field.empty()) return false;
        output = 0;
        for (const unsigned char c : field) {
            if (!std::isdigit(c)) return false;
            output = output * 10 + (c - '0');
        }
        return true;
    };
    long long hours = 0;
    long long minutes = 0;
    if (!parseUnsignedField(timeAndZone.substr(0, firstColon), hours) ||
        !parseUnsignedField(
            timeAndZone.substr(firstColon + 1,
                               secondColon - firstColon - 1), minutes)) {
        throwTemporalCastError(targetType, text);
    }

    int dayCarry = 0;
    const std::string formattedTime = formatTimeFields(
        hours, minutes, timeAndZone.substr(secondColon + 1), &dayCarry);
    if (formattedTime.empty()) throwTemporalCastError(targetType, text);
    Date normalizedDate = parsedDate;
    if (dayCarry != 0) normalizedDate = parsedDate + dayCarry;
    if (normalizedDate.year == 0) throwTemporalCastError(targetType, text);

    const size_t fractionPosition = formattedTime.find('.');
    const std::string wholeTime = fractionPosition == std::string::npos
        ? formattedTime : formattedTime.substr(0, fractionPosition);
    const std::string fraction = fractionPosition == std::string::npos
        ? "" : formattedTime.substr(fractionPosition);
    const std::string localTimestamp = str(normalizedDate) + " " + wholeTime;

    const bool sourceHasTimeZone =
        sourceType == "timestamptz" ||
        sourceType == "timestamp with time zone";
    // Validate an explicit displacement even when a timestamp-without-zone
    // target will ignore it, matching PostgreSQL's input rules.  An unzoned
    // value cast to timestamptz is local wall time in the current session.
    int64_t zonedTimestamp = parseTimestampToSeconds(localTimestamp + zone);
    if (zonedTimestamp == 0) throwTemporalCastError(targetType, text);
    if (targetType == "timestamptz" && zone.empty() && !sourceHasTimeZone) {
        const Session* session = currentSession();
        if (session) {
            int inputOffset = session->timezoneOffsetMinutes;
            if (const auto namedOffset = dbms::ianaTimezoneOffsetMinutes(
                    session->timeZone, zonedTimestamp, true))
                inputOffset = *namedOffset;
            zonedTimestamp -= static_cast<int64_t>(inputOffset) * 60;
        }
    }
    const bool convertToUtc = targetType == "timestamptz" ||
                              sourceHasTimeZone;
    std::string formatted = localTimestamp;
    if (convertToUtc) {
        formatted = formatTimestampSeconds(zonedTimestamp);
        if (formatted.empty()) throwTemporalCastError(targetType, text);
    }
    formatted += fraction;
    if (targetType == "timestamptz") formatted += "+00";
    return ExprValue(targetType, formatted, false);
}

enum class CharacterCastKind { None, Text, Varchar, Char };

struct CharacterCastSpec {
    CharacterCastKind kind = CharacterCastKind::None;
    bool hasLength = false;
    size_t length = 0;
};

[[noreturn]] static void throwCharacterTypmodError(
    const std::string& message) {
    throw DbError("22023",
        message);
}

static CharacterCastSpec parseCharacterCastSpec(const std::string& target) {
    CharacterCastSpec spec;
    if (target == "text") {
        spec.kind = CharacterCastKind::Text;
        return spec;
    }
    if (target.rfind("text(", 0) == 0) {
        throw DbError("42601",
            "type modifier is not allowed for type text");
    }

    std::string base;
    if (target == "varchar" || target == "character varying") {
        spec.kind = CharacterCastKind::Varchar;
        return spec;
    }
    if (target == "char" || target == "character" || target == "bpchar") {
        spec.kind = CharacterCastKind::Char;
        spec.hasLength = true;
        spec.length = 1;
        return spec;
    }
    if (target.rfind("varchar(", 0) == 0) {
        base = "varchar";
        spec.kind = CharacterCastKind::Varchar;
    } else if (target.rfind("character varying(", 0) == 0) {
        base = "character varying";
        spec.kind = CharacterCastKind::Varchar;
    } else if (target.rfind("char(", 0) == 0) {
        base = "char";
        spec.kind = CharacterCastKind::Char;
    } else if (target.rfind("character(", 0) == 0) {
        base = "character";
        spec.kind = CharacterCastKind::Char;
    } else if (target.rfind("bpchar(", 0) == 0) {
        base = "bpchar";
        spec.kind = CharacterCastKind::Char;
    } else {
        return spec;
    }

    const size_t close = target.rfind(')');
    if (close == std::string::npos || close != target.size() - 1 ||
        close <= base.size() + 1) {
        throwCharacterTypmodError("invalid length for type " + base);
    }
    const std::string lengthText =
        target.substr(base.size() + 1, close - base.size() - 1);
    int64_t length = 0;
    if (parseSignedInteger(lengthText, length) !=
        SignedIntegerParseResult::Ok) {
        throwCharacterTypmodError("invalid length for type " + base);
    }
    constexpr int64_t maximumLength = 10485760;
    if (length < 1) {
        throwCharacterTypmodError(
            "length for type " + base + " must be at least 1");
    }
    if (length > maximumLength) {
        throwCharacterTypmodError(
            "length for type " + base + " cannot exceed " +
            std::to_string(maximumLength));
    }
    spec.hasLength = true;
    spec.length = static_cast<size_t>(length);
    return spec;
}

static ExprValue castToCharacter(const ExprValue& value,
                                 const CharacterCastSpec& spec) {
    std::string converted = ExprHelper::canonicalResultTypeName(value.typeName) == "boolean"
        ? (value.asBool() ? "true" : "false") : value.value;
    if (spec.kind != CharacterCastKind::Char &&
        isBlankPaddedCharacterType(value.typeName)) {
        converted.resize(logicalCharacterByteLength(value));
    }
    if (spec.hasLength) {
        const size_t characters = utf8CharCount(converted);
        if (characters > spec.length) {
            converted.resize(utf8ByteAt(converted, spec.length));
        } else if (spec.kind == CharacterCastKind::Char &&
                   characters < spec.length) {
            converted.append(spec.length - characters, ' ');
        }
    }

    const char* resultType = spec.kind == CharacterCastKind::Text
        ? "text" : spec.kind == CharacterCastKind::Varchar
        ? "character varying" : "character";
    return ExprValue(resultType, std::move(converted), false);
}

// Scalar inet output may hide a full-width mask. Its SQL character cast
// always includes the mask, including before applying a varchar/char length.
static ExprValue networkCharacterInput(const ExprValue& value, bool cidr) {
    NetworkAddressValue address;
    if (!parseNetworkAddress(value.value, address, cidr))
        throw DbError("22P02", "invalid network address in character cast");
    return ExprValue("text", address.toString(true));
}

static ExprValue castBoundNetworkCharacter(const ExprValue& value, const NetworkCharacterCast& cast) {
    const auto kind = cast.targetOid == 25 ? CharacterCastKind::Text :
        cast.targetOid == 1043 ? CharacterCastKind::Varchar : CharacterCastKind::Char;
    const char* type = kind == CharacterCastKind::Text ? "text" :
        kind == CharacterCastKind::Varchar ? "character varying" : "character";
    const bool limited = cast.typeMod >= 4;
    const auto limit = limited ? static_cast<size_t>(cast.typeMod - 4) : 0;
    ExprValue result = value.isNull ? ExprValue(type, "", true) :
        castToCharacter(networkCharacterInput(value, cast.sourceOid == 650), {kind, limited, limit});
    result.collation = value.collation;
    return result;
}

static ExprValue declaredTextResult(const ExprValue& value, const std::string& input) {
    ExprValue result("text", "", value.isNull);
    if (!value.isNull) {
        if (input == "inet") result = networkCharacterInput(value, false);
        else result = castToCharacter(value, {CharacterCastKind::Text, false, 0});
    }
    result.collation = value.collation;
    return result;
}

static ExprValue castPgLsn(const ExprValue& value, const std::string& sourceType) {
    pg_lsn_cast_detail::validate(sourceType, "pg_lsn");
    if (value.isNull) return ExprValue("pg_lsn", "", true);
    return ExprValue("pg_lsn", pg_lsn::format(pg_lsn::require(value.value)));
}

static std::string pgLsnDisplayText(const std::string& value) {
    if (const auto position = pg_lsn::parse(value)) return pg_lsn::format(*position);
    // Older tables can contain invalid spellings. Preserve their text
    // display so that those rows can still be inspected and repaired.
    return value;
}

static ExprValue castToName(const ExprValue& value) {
    if (value.isNull) return ExprValue("name", "", true);
    if (value.typeName == "boolean") return ExprValue("name", value.asBool() ? "t" : "f");
    auto input = std::string_view(value.value);
    if (isBlankPaddedCharacterType(value.typeName))
        input = input.substr(0, logicalCharacterByteLength(value));
    return ExprValue("name", std::string(pg_name::clip(input)));
}

static void validateCharacterInputLength(const std::string& text, size_t limit,
                                         const std::string& declaration) {
    if (limit && utf8CharCount(text) > limit &&
        text.find_first_not_of(' ', utf8ByteAt(text, limit)) != std::string::npos)
        throw DbError("22001", "value too long for type " + declaration);
}

template<class ConvertField>
static ExprValue readNamedRecordArray(const NamedRecordInputPlan&, const DatumTypePtr&,
                                      const std::string&, const ConvertField&);

template<class ConvertField>
static ExprValue readNamedRecord(const NamedRecordInputPlan& input, std::string_view spelling,
                                 const ConvertField& convert) {
    ExprValue result(input.recordMetadata->type->qualifiedScalarName, "(");
    result.compound = input.recordMetadata;
    auto& values = result.recordFields.emplace();
    values.reserve(input.fields.size());
    if (!sql_record_text::scan(spelling, input.fields.size(), [&](size_t i, std::optional<std::string> token) {
            const auto& field = input.fields[i];
            const auto& type = input.recordMetadata->type->recordFields[i];
            if (type.actualOid != type.codecOid)
                throw DbError("0A000", "composite text input for domain fields is not implemented");
            if (i) result.value += ',';
            if (!token) {
                values.emplace_back(field.resultType, "", true);
                return;
            }
            if (field.recordArray) values.push_back(readNamedRecordArray(*field.record, field.recordArray, *token, convert));
            else if (field.record) values.push_back(readNamedRecord(*field.record, *token, convert));
            else if (field.enumLabels) {
                const auto& labels = *field.enumLabels;
                if (std::find(labels.begin(), labels.end(), *token) == labels.end())
                    throw DbError("22P02", "invalid input value for enum " + field.resultType + ": " + *token);
                values.emplace_back(field.resultType, std::move(*token));
            } else if (type.codecOid == 25) values.emplace_back("text", std::move(*token));
            else {
                if (field.inputType.empty())
                    throw DbError("0A000", "stored composite field has no supported text input codec");
                checkForQueryInterrupt();
                validateCharacterInputLength(*token, field.characterLimit, field.inputType);
                values.push_back(convert(field.inputType, ExprValue("unknown", std::move(*token)),
                    type.kind == DatumKind::Array));
            }
            sql_record_text::appendField(result.value, values.back().value);
        })) throw DbError("22P02", "malformed record literal: \"" + std::string(spelling) + "\"");
    result.value += ')';
    return result;
}

template<class ConvertField>
static ExprValue readNamedRecordArray(const NamedRecordInputPlan& input, const DatumTypePtr& array,
                                      const std::string& spelling, const ConvertField& convert) {
    const auto source = sql_array_text::parseFlat(spelling);
    const auto dimensions = compound_value_detail::flatDimensions(source);
    const auto& name = input.recordMetadata->type->qualifiedScalarName;
    std::vector<ExprValue> items;
    items.reserve(source.elements.size());
    for (const auto& element : source.elements) {
        if ((items.size() & 127U) == 0) checkForQueryInterrupt();
        if (auto bytes = element.decode()) items.push_back(readNamedRecord(input, *bytes, convert));
        else items.emplace_back(name, "", true);
    }
    ExprValue result(name + "[]", compound_value_detail::render(items, dimensions));
    compound_value_detail::attach(result, std::move(items), dimensions, array, source.hasNull);
    return result;
}

ExprValue ExprEvaluator::evalCast(const CastExpr* e, const RowContext& ctx) const {
    if (e) {
        if (const auto* slice = dynamic_cast<const ArraySliceInput*>(e)) {
            if (slice->literal) return *slice->literal;
            auto value = eval(e->operand.get(), ctx);
            return evalCast(e->operand.get(), ctx, value, e->typeName, true);
        }
        const auto* record = dynamic_cast<const NamedRecordInputCast*>(e);
        if (record && record->convertedLiteral) return *record->convertedLiteral;
        ExprValue v = eval(e->operand.get(), ctx);
        if (record) {
            const auto& plan = *record->inputPlan;
            if (v.isNull) {
                if (record->arrayDeclaration)
                    return ExprValue(plan.recordMetadata->type->qualifiedScalarName + "[]", "", true);
                ExprValue null(plan.recordMetadata->type->qualifiedScalarName, "", true);
                null.compound = plan.recordMetadata;
                return null;
            }
            const auto fieldConversion = [&](const std::string& type, const ExprValue& value, bool array) {
                return evalCast(nullptr, ctx, value, type, array);
            };
            if (record->arrayDeclaration)
                return readNamedRecordArray(plan, record->arrayDeclaration, v.value, fieldConversion);
            return readNamedRecord(plan, v.value, fieldConversion);
        }
        if (const auto* assignment = e->implicit && !v.isNull
                ? dynamic_cast<const RecordFieldAssignmentCast*>(e) : nullptr;
            assignment && assignment->characterLimit)
            validateCharacterInputLength(v.value, assignment->characterLimit, e->typeName);
        if (alreadyCoercedNamedRow(e->operand.get(), v))
            return v; // the binder already attached and converted the named row's fields
        if (e->networkCharacterCast.sourceOid)
            return castBoundNetworkCharacter(v, e->networkCharacterCast);
        if (e->implicit && e->typeMods.empty()) {
            if (e->typeName == "pg_catalog.pg_lsn")
                return castPgLsn(v, ExprHelper::canonicalResultTypeName(v.typeName));
            const auto target = ExprHelper::canonicalResultTypeName(e->typeName);
            // A typed NULL carries no node bytes. Keep explicit casts and
            // non-NULL input under the catalog type's normal input guard.
            if (target == "pg_node_tree" && v.isNull) return ExprValue(target, "", true);
            if (target == "character" || target == "bpchar" || target == "bit") {
                if (target == "bit")
                    v = evalCast(nullptr,ctx,v,"bit varying");
                else if (!v.isNull && (v.typeName == "inet" || v.typeName == "cidr"))
                    v = networkCharacterInput(v, v.typeName == "cidr");
                v.typeName = target;
                return v;
            }
            if(common_type_detail::array(target)) {
                const auto declaration=SQLParser::parseTypeSpecification(e->typeName);
                if(declaration.typeMods.empty()) {
                    const auto element=target.substr(0,target.size()-2);
                    // Bare implicit array coercion has typmod -1, including
                    // its elements. A genuine modifier still uses its codec.
                    if(element=="character" || element=="bpchar")
                        return evalCast(e->operand.get(),ctx,v,"pg_catalog.bpchar[]");
                    if(element=="bit")
                        return evalCast(e->operand.get(),ctx,v,"pg_catalog.\"bit\"[]");
                }
            }
        }
        if (const auto* bound = dynamic_cast<const PreparedCast<CastExpr>*>(e);
            bound && !bound->inputType.empty()) {
            if (auto converted = castToUserType(e->operand.get(), ctx, v, bound->inputType))
                return std::move(*converted);
            return evalResolvedCast(e->operand.get(), v, bound->spelling, bound->inputType, false);
        }
        return evalCast(e->operand.get(), ctx, v, castInputSpelling(*e));
    }
    return ExprValue{};
}

struct BitCastSpec {
    bool matches = false;
    bool varying = false;
    bool hasLength = false;
    size_t length = 0;
};

static BitCastSpec parseBitCastSpec(const std::string& target) {
    BitCastSpec spec;
    std::string base = target;
    std::string modifier;
    const size_t open = target.find('(');
    if (open != std::string::npos) base = trimStr(target.substr(0, open));
    base = toLower(trimStr(base));
    if (base == "bit") {
        spec.matches = true;
    } else if (base == "bit varying" || base == "varbit") {
        spec.matches = true;
        spec.varying = true;
    } else {
        return spec;
    }
    if (open != std::string::npos) {
        if (target.back() != ')') {
            throw DbError("42601", "invalid bit type modifier");
        }
        modifier = trimStr(target.substr(open + 1,
                                         target.size() - open - 2));
        if (modifier.empty()) {
            throw DbError("42601", "invalid bit type modifier");
        }
        uint64_t parsed = 0;
        const auto result = std::from_chars(
            modifier.data(), modifier.data() + modifier.size(), parsed);
        if (result.ec != std::errc{} ||
            result.ptr != modifier.data() + modifier.size() || parsed == 0 ||
            parsed > kMaxSupportedBitStringLength) {
            throw DbError("22023", "length for type bit must be between 1 and " +
                                     std::to_string(kMaxSupportedBitStringLength));
        }
        spec.hasLength = true;
        spec.length = static_cast<size_t>(parsed);
    }
    return spec;
}

static ExprValue castToBitString(const ExprValue& value,
                                 const BitCastSpec& spec) {
    size_t targetLength = spec.length;
    if (!spec.varying && !spec.hasLength) targetLength = 1;

    std::string bits;
    if (isIntegerTypeName(value.typeName)) {
        long long parsed = 0;
        if (!parseInt64Exact(value.value, parsed)) {
            throw DbError("22P02", "invalid input syntax for type bit");
        }
        size_t sourceWidth = 64;
        const std::string sourceType = toLower(value.typeName);
        if (sourceType == "smallint" || sourceType == "int2") sourceWidth = 16;
        else if (sourceType == "integer" || sourceType == "int" ||
                 sourceType == "int4") sourceWidth = 32;
        if (!spec.hasLength && spec.varying) targetLength = sourceWidth;
        const uint64_t raw = static_cast<uint64_t>(parsed);
        bits.reserve(targetLength);
        for (size_t position = targetLength; position > 0; --position) {
            const size_t bitIndex = position - 1;
            const bool one = bitIndex < 64
                ? ((raw >> bitIndex) & 1U) != 0
                : parsed < 0;
            bits.push_back(one ? '1' : '0');
        }
    } else {
        if (isBitStringTypeName(value.typeName)) bits = value.value;
        else if (!decodeBitStringInput(value.value,bits))
            throw DbError("22P02", "invalid input syntax for type bit");
        if (bits.size() > kMaxSupportedBitStringLength ||
            std::any_of(bits.begin(), bits.end(),
                        [](char bit) { return bit != '0' && bit != '1'; })) {
            throw DbError("22P02", "invalid input syntax for type bit");
        }
        if (spec.hasLength || !spec.varying) {
            if (bits.size() > targetLength) bits.resize(targetLength);
            if (!spec.varying && bits.size() < targetLength) {
                bits.append(targetLength - bits.size(), '0');
            }
        }
    }
    return ExprValue(spec.varying ? "bit varying" : "bit",
                     std::move(bits), false);
}

static ExprValue formatInternalCharByte(unsigned char byte) {
    return ExprValue("\"char\"", internalCharText(byte), false);
}

ExprValue ExprEvaluator::transformUnknownIntegerInput(const ExprValue& input,
    const std::string& resolvedType) {
    const auto target=ExprHelper::canonicalResultTypeName(resolvedType);
    if(ExprHelper::canonicalResultTypeName(input.typeName)!="unknown" ||
       (target!="smallint" && target!="integer" && target!="bigint" && target!="oid"))
        throw DbError("XX000","integer input transformation requires UNKNOWN and a resolved builtin declaration");
    if(input.isNull)return ExprValue(target,"",true);
    if(target=="oid")return ExprValue("oid",std::to_string(parseOidInput(input.value)));
    return castToInteger(input,target=="smallint"?IntegerCastTarget::SmallInt:
        target=="integer"?IntegerCastTarget::Integer:IntegerCastTarget::BigInt);
}

static Oid integerObjectId(const ExprValue& value, const std::string& type) {
    const auto kind = type == "smallint" ? IntegerCastTarget::SmallInt :
        type == "integer" ? IntegerCastTarget::Integer : IntegerCastTarget::BigInt;
    const auto integer = castToInteger(value, kind);
    long long number = 0;
    if (!parseInt64Exact(integer.value, number) ||
        (type == "bigint" && (number < 0 || static_cast<unsigned long long>(number) > std::numeric_limits<Oid>::max())))
        throw DbError("22003", "OID out of range");
    return static_cast<Oid>(number);
}

static ExprValue castBuiltinOid(const ExprValue& value, const std::string& sourceType) {
    const auto oid = common_type_detail::oidType(sourceType)
        ? (value.objectOid ? *value.objectOid : regtype_detail::numericOid(value.value))
        : isIntegerTypeName(sourceType) ? integerObjectId(value, sourceType) : parseOidInput(value.value);
    ExprValue result("oid", std::to_string(oid));
    result.objectOid = oid;
    return result;
}

ExprValue ExprEvaluator::castReferenceValue(const ExprValue& v,
    const std::string& sourceType, const std::string& target,
    StorageEngine& engine, const std::string& database) {
    regtype_cast_detail::validate(sourceType,target);
    if(regtype_cast_detail::reference(target)) {
        regtype_detail::validateCast(sourceType,target);
        if(v.isNull)return ExprValue(target,"",true);
        const auto* session=currentSession();
        const auto source=common_type_detail::canonical(sourceType);
        std::optional<Oid> oid;
        if(regtype_cast_detail::reference(source))oid=v.objectOid;
        else if(isIntegerTypeName(source))oid=integerObjectId(v,source);
        else if(common_type_detail::oidType(source)) {
            oid=v.objectOid?*v.objectOid:regtype_detail::numericOid(v.value);
        }
        if(target=="regclass") {
            // SQL text and varchar conversions look up names, even names
            // spelled entirely with digits. Untyped input can carry an OID.
            const bool textInput=source=="text" || source=="varchar";
            if(!oid && !textInput)oid=regclass_detail::literalOid(v.value);
            auto reference=engine.catalogService().resolveRegclass(database,oid,v.value,session,textInput);
            ExprValue result(target,std::move(reference.second),false);
            result.objectOid=reference.first;
            return result;
        }
        const auto catalog=regtype_detail::metadata(engine,database);
        if(!oid)oid=regtype_detail::inputOid(v.value,catalog,session);
        ExprValue result(target,regtype_detail::output(*oid,catalog,session),false);
        result.objectOid=oid;return result;
    }
    if(regtype_cast_detail::reference(sourceType) &&
       (target=="oid" || target=="integer" || target=="smallint" || target=="bigint")) {
        if(v.isNull)return ExprValue(target,"",true);
        const Oid oid=v.objectOid?*v.objectOid:stored_regtype_detail::inputOid(
            v.value,regtype_detail::metadata(engine,database),currentSession(),sourceType,database);
        if(target=="oid"){ExprValue result("oid",std::to_string(oid));result.objectOid=oid;return result;}
        if(target=="integer") {
            const int64_t number=oid>std::numeric_limits<int32_t>::max()?static_cast<int64_t>(oid)-(int64_t{1}<<32):oid;
            return ExprValue("integer",std::to_string(number));
        }
        if(target=="smallint")throw DbError("42846","cannot cast type "+sourceType+" to smallint");
        return ExprValue("bigint",std::to_string(oid));
    }
    throw DbError("42846", "unsupported resolved scalar reference cast");
}

std::optional<ExprValue> ExprEvaluator::castToUserType(const Expr* inputExpression,
    const RowContext& context, const ExprValue& value, const std::string& qualifiedType) const {
    // The input resolver supplies an exact, schema-qualified custom type.
    // Builtin aliases and ordinary array casts do not enter this path.
    if (qualifiedType.empty() || qualifiedType.front() != '"') return std::nullopt;
    if (value.compound && value.compound->type && value.recordFields) {
        const auto& row = *value.compound->type;
        if (row.kind == DatumKind::Record && row.actualOid && row.actualOid == row.codecOid &&
            row.qualifiedScalarName == qualifiedType && row.recordFields.size() == value.recordFields->size()) {
            auto result = value; // real named fields and identity already belong to this value
            result.typeName = qualifiedType;
            return result;
        }
    }
    CatalogManager::QualifiedName name;
    if (!CatalogManager::parseQualifiedName(qualifiedType, name, true) ||
        name.schema.empty() || name.schema == "pg_catalog") return std::nullopt;
    const auto* session = currentSession();
    const auto database = currentDB_.empty() && session ? session->currentDB : currentDB_;
    auto& engine = sqlValueEngine_ ? *sqlValueEngine_ : g_engine;
    const auto ancestry = engine.resolveDomainAncestry(database, qualifiedType);
    if (ancestry.name.empty()) {
        const auto catalog = engine.catalogService().metadataSnapshot(database, false);
        const auto type = resolveDeclaredTypeName(qualifiedType, &catalog, session);
        for (const auto& row : catalog.types) if (row.oid == type.typeOid && row.typtype == 'e') {
            if (!value.isNull && std::none_of(catalog.enumLabels.begin(), catalog.enumLabels.end(),
                    [&](const auto& label) { return label.enumtypid == row.oid && label.enumlabel == value.value; }))
                throw DbError("22P02", "invalid input value for enum " + qualifiedType + ": " + value.value);
            return ExprValue(qualifiedType, value.value, value.isNull);
        }
        return std::nullopt;
    }
    if (!SQLParser::parseTypeSpecification(ancestry.baseType).isArray) {
        // A same-domain relabel does not check an already typed value again.
        const auto* column = dynamic_cast<const ColumnRefExpr*>(inputExpression);
        if (value.typeName == qualifiedType || (column && column->binding && column->binding->typeMetadata &&
                column->binding->typeMetadata->qualifiedScalarName == qualifiedType)) {
            auto relabeled = value;
            relabeled.typeName = qualifiedType;
            return relabeled;
        }
        auto converted = evalCast(inputExpression, context, value, ancestry.baseType);
        engine.validateScalarDomainValue(database, ancestry, converted);
        converted.typeName = qualifiedType;
        return converted;
    }

    const auto catalog = regtype_detail::metadata(engine, database);
    const auto domain = resolveDeclaredTypeName(qualifiedType, &catalog, session);
    const auto base = resolveDeclaredTypeName(ancestry.baseType, &catalog, session);
    DatumMetadataFactory factory(catalog, [&](const std::string& spelling) {
        return resolveDeclaredTypeName(spelling, &catalog, session).typeOid;
    });
    const auto declaration = factory.builtinArrayDomain(domain.typeOid, base.typeOid);
    if (!declaration)
        throw DbError("XX001", "array domain has no matching catalog declaration");
    if (value.compound && value.compound->type &&
        value.compound->type->actualOid == declaration->actualOid &&
        value.compound->validatedArrayDomainOid == declaration->actualOid &&
        (value.isNull != value.compound->arrayElements.has_value())) return value;

    auto converted = evalCast(inputExpression, context, value, ancestry.baseType, true);
    if (!converted.isNull && (!converted.compound || !converted.compound->arrayElements))
        throw DbError("XX000", "domain conversion lost the converted array");
    auto payload = converted.compound ? std::make_shared<CompoundDatum>(*converted.compound)
                                      : std::make_shared<CompoundDatum>();
    payload->type = declaration;
    payload->validatedArrayDomainOid = 0;
    converted.compound = payload;

    DatumMetadataContext metadata;
    metadata.declaration = [&](const std::string& spelling, uint32_t oid) {
        return factory.declaration(spelling, oid);
    };
    metadata.inputDeclaration = [&](const std::string& spelling) {
        return resolveDeclaredTypeName(spelling, &catalog, session).inputType;
    };
    metadata.modifier = [&](DatumTypePtr type, int32_t modifier) {
        return factory.modifier(std::move(type), modifier);
    };
    metadata.record = [&](const std::vector<DatumTypePtr>& fields) { return factory.record(fields); };
    engine.validateArrayDomainValue(database, ancestry, converted, metadata);
    compound_value_detail::retainArrayDomainValidation(*payload, declaration->actualOid);
    return converted;
}

ExprValue ExprEvaluator::convertArrayDomainBase(const std::string& declaration, const ExprValue& input) const {
    return evalCast(nullptr, RowContext{}, input, declaration, true);
}

namespace {
// Index the same immutable rows exposed by pg_cast. Absence of a row
// does not preclude a generic string I/O conversion.
char builtinCastMethod(Oid source, Oid target) {
    const auto key = [](Oid from, Oid to) { return (uint64_t(from) << 32) | to; };
    static const auto methods = [key] {
        std::unordered_map<uint64_t, char> index;
        index.reserve(std::size(cast_catalog::builtins));
        for (const auto& cast : cast_catalog::builtins)
            index.emplace(key(cast.source, cast.target), cast.method);
        return index;
    }();
    const auto found = methods.find(key(source, target));
    return found == methods.end() ? '\0' : found->second;
}

// Resolve the scalar declaration once per array, but evaluate its CHECKs
// once per converted element in input order. Nothing survives this cast.
struct ScalarDomainArrayInput {
    StorageEngine& engine;
    std::string database;
    StorageEngine::DomainAncestry ancestry;
    DeclaredTypeBinding base;
};

std::optional<ScalarDomainArrayInput> scalarDomainArrayInput(
        const std::string& element, const std::string& database, StorageEngine* owner) {
    if (element.empty() || element.front() != '"' || element.find("\".\"") == std::string::npos)
        return std::nullopt;
    auto& engine = owner ? *owner : g_engine;
    const auto* session = currentSession();
    const auto db = database.empty() && session ? session->currentDB : database;
    if (db.empty()) return std::nullopt;
    auto ancestry = engine.resolveDomainAncestry(db, element);
    if (ancestry.name.empty() || SQLParser::parseTypeSpecification(ancestry.baseType).isArray)
        return std::nullopt;
    // The terminal base of a scalar domain is a builtin. A later change
    // to search_path must not redirect its input to a same-named domain.
    auto base = resolveDeclaredTypeName(ancestry.baseType, nullptr, nullptr);
    return ScalarDomainArrayInput{engine, db, std::move(ancestry), std::move(base)};
}
} // namespace

// Helper overload used by BinaryOpExpr "::"
ExprValue ExprEvaluator::evalCast(const Expr* inputExpression, const RowContext& context,
                                  const ExprValue& v, const std::string& targetTypeName,
                                  bool domainBaseArrayInput) const {
    std::string target = ExprHelper::declaredTypeInput(targetTypeName,currentDB_,sqlValueEngine_);
    if (auto converted = castToUserType(inputExpression, context, v, target))
        return std::move(*converted);
    return evalResolvedCast(inputExpression, v, targetTypeName, std::move(target), domainBaseArrayInput);
}

ExprValue ExprEvaluator::evalResolvedCast(const Expr* inputExpression, const ExprValue& v,
                                          const std::string& targetTypeName, std::string target,
                                          bool domainBaseArrayInput,
                                          const std::string* resolvedElementType) const {
    if (!target.empty() && target.front() == '"') {
        CatalogManager::QualifiedName declaration;
        if (CatalogManager::parseQualifiedName(target, declaration, true) &&
            !declaration.schema.empty() && declaration.name == "pg_lsn")
            return ExprValue(std::move(target), v.value, v.isNull);
    }
    // Catalog-resolved array elements can be case-sensitive domains.
    const bool qualifiedArray = array_detail::isArray(target) && target.front() == '"';
    if (!qualifiedArray) target=toLower(target);
    if (pg_lsn_cast_detail::position(target))
        return castPgLsn(v, ExprHelper::canonicalResultTypeName(v.typeName));
    if (pg_lsn_cast_detail::position(v.typeName) && (target == "text" || target == "name"))
        return ExprValue(std::move(target), v.isNull ? std::string{} : pgLsnDisplayText(v.value), v.isNull);
    if (target == "name") return castToName(v);
    if (!qualifiedArray) {
        // :: type modifier lists arrive space-joined without an opening
        // parenthesis ("numeric 4 , 2)"). CAST nodes already contain the
        // opening parenthesis. Canonicalize both forms while preserving a
        // separated sign token in negative scales.
        const size_t close = target.rfind(')');
        if (close != std::string::npos) {
            const size_t open = target.find('(');
            const size_t modifierStart = open != std::string::npos
                ? open + 1 : target.find_first_of("0123456789+-");
            if (modifierStart != std::string::npos && close > modifierStart) {
                std::string base = trimStr(target.substr(
                    0, open != std::string::npos ? open : modifierStart));
                std::string modifiers;
                for (size_t i = modifierStart; i < close; ++i) {
                    if (!std::isspace(
                            static_cast<unsigned char>(target[i]))) {
                        modifiers.push_back(target[i]);
                    }
                }
                target = base + "(" + modifiers + ")" + trimStr(target.substr(close+1));
            }
        }
    }
    const auto geometryTarget=geometric_input_detail::builtinType(targetTypeName);
    const auto macTarget=macaddr_input_detail::builtinType(targetTypeName);
    if (!macTarget.empty()) {
        macaddr_input_detail::validateCast(v.typeName,macTarget);
        target=macTarget;
    }
    const auto networkTarget=network_input_detail::builtinType(targetTypeName);
    if (!networkTarget.empty()) {
        network_input_detail::validateCast(v.typeName,networkTarget);
        target=networkTarget;
    }
    const auto sourceType=ExprHelper::canonicalResultTypeName(v.typeName);
    const auto targetBase=ExprHelper::canonicalResultTypeName(target);
    if (pg_lsn_cast_detail::positionArray(sourceType) || pg_lsn_cast_detail::positionArray(targetBase))
        pg_lsn_cast_detail::validate(sourceType, targetBase);
    const bool walSource = pg_lsn_cast_detail::position(sourceType);
    if (walSource) {
        // User types retain their resolved, quoted declaration and use
        // their own input path. The builtin cast rule is for scalar codecs.
        const bool userType = !target.empty() && target.front() == '"' &&
            target.find("\".\"") != std::string::npos;
        if (!userType) pg_lsn_cast_detail::validate(sourceType, targetBase);
        if (targetBase == "text" || targetBase == "name")
            return ExprValue(targetBase, v.isNull ? std::string{} : pgLsnDisplayText(v.value), v.isNull);
    }
    if (target == "oid" && !regtype_cast_detail::reference(sourceType)) {
        regtype_cast_detail::validate(sourceType, target);
        if (v.isNull) return ExprValue("oid", "", true);
        return castBuiltinOid(v, sourceType);
    }
    // These actual pg_catalog declarations describe the virtual pg_class
    // schema. They grant no value-input codec. This is a selected runtime
    // conversion only; declaration resolution and dead-arm analysis are not
    // changed. Even NULL input stays unsupported until the value/result path
    // can carry these declarations without falling back to a TEXT descriptor.
    std::string_view declarationBase=targetBase;
    while(declarationBase.size()>=2 &&
          declarationBase.compare(declarationBase.size()-2,2,"[]")==0)
        declarationBase.remove_suffix(2);
    if(declarationBase=="pg_node_tree" || declarationBase=="aclitem" ||
       declarationBase=="_aclitem" || declarationBase=="pg_class" || declarationBase=="_pg_class") {
        throw DbError("0A000","value input for catalog type "+target+" is not implemented");
    }
    // The generic literal evaluator returns VARCHAR bytes. Only the original
    // untyped SQL leaf (or an explicitly UNKNOWN native datum) owns contextual
    // interval input; typed/planned values must keep their declared role.
    const auto* inputLiteral = dynamic_cast<const LiteralExpr*>(inputExpression);
    const bool contextualStringInput = sourceType == "unknown" ||
        (inputLiteral && !inputLiteral->preparedSubquery &&
         inputLiteral->typeName.empty() && !inputLiteral->analyzedPrimitiveConstant &&
         isQuotedString(inputLiteral->value));
    if (targetBase == "trigger") {
        if (contextualStringInput || (inputLiteral && toLower(inputLiteral->value) == "null"))
            throw DbError("0A000", "cannot accept a value of type trigger");
        throw DbError("42846", "cannot cast type " + sourceType + " to trigger");
    }
    if(targetBase=="anyarray") {
        // Output-only does not define a string input function. This is a
        // selected runtime datum path; it performs no dead-arm input analysis.
        if(sourceType=="anyarray")return v;
        const bool unknownInput=sourceType=="unknown" ||
            (inputLiteral && !inputLiteral->preparedSubquery &&
             inputLiteral->typeName.empty() && isQuotedString(inputLiteral->value));
        if(!v.isNull && unknownInput)throw DbError("0A000","cannot accept a value of type anyarray");
        if(!v.isNull && common_type_detail::category(sourceType)=='S')
            throw DbError("42846","cannot cast type "+sourceType+" to anyarray");
    }
    if (targetBase=="tsvector") {
        const auto source=common_type_detail::canonical(sourceType);
        if (source!="unknown" && source!="tsvector" && common_type_detail::category(source)!='S')
            throw DbError("42846","cannot cast type "+sourceType+" to tsvector");
        if (v.isNull) return ExprValue("tsvector","",true);
        return ExprValue("tsvector",TsVectorValue::parse(v.value).toString(),false);
    }
    if (targetBase == "pg_lsn") return castPgLsn(v, sourceType);
    if (targetBase == "name") return castToName(v);
    if (targetBase=="jsonb") {
        const auto source=common_type_detail::canonical(sourceType);
        if (source!="unknown" && source!="json" && source!="jsonb" &&
            common_type_detail::category(source)!='S')
            throw DbError("42846","cannot cast type "+sourceType+" to jsonb");
        if (v.isNull) return ExprValue("jsonb","",true);
        return ExprValue("jsonb",JsonbValue::parse(v.value).toString(),false);
    }
    // These catalog cast relationships are type checks, not value checks:
    // NULL cannot make an absent BIT/VARBIT numeric cast legal. PostgreSQL
    // has BIT <-> INT4/INT8, but neither INT2 nor VARBIT numeric casts.
    if (isBitStringTypeName(sourceType)) {
        const bool integerTarget = targetBase == "integer" || targetBase == "bigint";
        const bool unsupportedTarget = targetBase == "smallint" || targetBase == "numeric" ||
            targetBase == "real" || targetBase == "double precision" ||
            targetBase == "money" || targetBase == "boolean" || targetBase == "bytea";
        if (unsupportedTarget || (integerTarget && sourceType != "bit"))
            throw DbError("42846", "cannot cast type " + sourceType + " to " + targetBase);
    }
    if (isBitStringTypeName(targetBase) && isIntegerTypeName(sourceType) &&
        (targetBase != "bit" || sourceType == "smallint"))
        throw DbError("42846", "cannot cast type " + sourceType + " to " + targetBase);
    if (isBitStringTypeName(targetBase) &&
        (sourceType == "numeric" || sourceType == "real" || sourceType == "double precision" ||
         sourceType == "money" || sourceType == "boolean" || sourceType == "bytea"))
        throw DbError("42846", "cannot cast type " + sourceType + " to " + targetBase);
    record_cast_detail::validate(sourceType,target);
    if (target == "record") {
        if (sourceType == "record") return v;
        if (v.isNull) return ExprValue("record","",true);
        throw DbError("0A000", "input of anonymous composite types is not implemented");
    }
    if(regtype_cast_detail::reference(target) || (regtype_cast_detail::reference(sourceType) &&
       (target=="oid" || target=="integer" || target=="smallint" || target=="bigint"))) {
        const auto* session=currentSession();
        const auto database=currentDB_.empty() && session?session->currentDB:currentDB_;
        return castReferenceValue(v,target=="regclass" && contextualStringInput ? "unknown" : sourceType,
            target,sqlValueEngine_?*sqlValueEngine_:g_engine,database);
    }
    regtype_cast_detail::validate(sourceType,target);
    if (target=="\"char\"") {
        const auto source=common_type_detail::canonical(sourceType);
        static const std::set<std::string> inputs={"unknown","integer","text","varchar","bpchar","name","\"char\""};
        if (!inputs.count(source))
            throw DbError("42846","cannot cast type "+sourceType+" to \"char\"");
        if (v.isNull) return ExprValue(target,"",true);
        if (source=="integer") {
            const auto integer=castToInteger(v,IntegerCastTarget::Integer);
            long long number=0;
            if (!parseInt64Exact(integer.value,number) || number < -128 || number > 127)
                throw DbError("22003","\"char\" out of range");
            return formatInternalCharByte(static_cast<unsigned char>(number));
        }
        return formatInternalCharByte(parseInternalCharByte(v.value));
    }
    if(!geometryTarget.empty() &&
        (v.isNull || sourceType==geometryTarget || sourceType=="unknown" || sourceType=="text" ||
         sourceType=="character varying" || sourceType=="varchar" || sourceType=="character" ||
         sourceType=="bpchar" || sourceType=="name")) {
        if(v.isNull)return ExprValue(geometryTarget,"",true);
        std::string normalized;
        if(!normalizeGeometryText(v.value,geometryTarget,normalized))
            throw DbError("22P02","invalid input syntax for type "+geometryTarget);
        return ExprValue(geometryTarget,std::move(normalized),false);
    }
    const bool intervalArray = target.size() >= 2 && target.compare(target.size() - 2, 2, "[]") == 0;
    const auto intervalBase = intervalArray ? target.substr(0, target.size()-2) : target;
    const bool intervalTarget = intervalBase == "interval" || intervalBase.rfind("interval ", 0) == 0 ||
        intervalBase.rfind("interval(", 0) == 0;
    if (intervalArray && intervalTarget) {
        const auto source = common_type_detail::canonical(sourceType);
        static const std::set<std::string> strings = {"unknown","text","varchar","bpchar","name"};
        static const std::set<std::string> elements = {"unknown","text","varchar","bpchar","name","time","interval"};
        const bool array = common_type_detail::array(source);
        const auto element = array ? source.substr(0, source.size()-2) : source;
        if (!(array ? elements.count(element) : strings.count(source)))
            throw DbError("42846", "cannot cast type " + sourceType + " to interval[]");
    }
    const bool intervalDeclaration = !intervalArray && intervalTarget;
    if (intervalDeclaration) {
        const auto declaration = SQLParser::parseTypeSpecification(target);
        const auto spec = interval_type_detail::modifiers(declaration.typeMods);
        // Cast eligibility is independent of value demand. In particular,
        // NULL integers/bools are not string input and cannot be cast here.
        const auto source=common_type_detail::canonical(sourceType);
        static const std::set<std::string> inputs={"unknown","text","varchar","bpchar","name","time","interval"};
        if(!inputs.count(source))throw DbError("42846","cannot cast type "+sourceType+" to interval");
        if(v.isNull)return ExprValue("interval","",true);
        const auto symbolic=toLower(trimStr(v.value));
        // Preserve PostgreSQL18's valid symbolic inputs; finite field parsing
        // cannot represent these without changing its arithmetic contract.
        if(symbolic=="infinity" || symbolic=="+infinity" || symbolic=="-infinity")
            return ExprValue("interval",symbolic=="+infinity"?"infinity":symbolic,false);
        auto input = v.value;
        // An unadorned numeric input denotes the least-significant field
        // selected by the genuine declaration, not always seconds.
        if (contextualStringInput && isNumericLiteral(trimStr(input)) &&
            spec.range != interval_type_detail::fullRange) {
            const char* unit = spec.range & interval_type_detail::second ? "seconds" :
                spec.range & interval_type_detail::minute ? "minutes" :
                spec.range & interval_type_detail::hour ? "hours" :
                spec.range & interval_type_detail::day ? "days" :
                spec.range & interval_type_detail::month ? "months" : "years";
            input += std::string(" ") + unit;
        }
        auto parsed=parseIntervalInput(input);
        const auto state=intervalInputSqlState(parsed);
        if(!state.empty())throw DbError(state,"invalid input syntax or range for type interval");
        if (spec.range == interval_type_detail::year) {
            parsed.months = (parsed.months / 12) * 12;
            parsed.days = 0;
            parsed.micros = 0;
        } else if (spec.range == interval_type_detail::month ||
                   spec.range == (interval_type_detail::year | interval_type_detail::month)) {
            parsed.days = 0;
            parsed.micros = 0;
        } else if (spec.range == interval_type_detail::day) {
            parsed.micros = 0;
        } else if (spec.range != interval_type_detail::fullRange && !(spec.range & interval_type_detail::second)) {
            const int64_t granule = spec.range & interval_type_detail::minute ? 60000000LL : 3600000000LL;
            parsed.micros = (parsed.micros / granule) * granule;
        }
        if (spec.precision != interval_type_detail::fullPrecision && spec.precision < 6) {
            int64_t scale = 1;
            for (int digit = spec.precision; digit < 6; ++digit) scale *= 10;
            const __int128 value = parsed.micros;
            const __int128 magnitude = value < 0 ? -value : value;
            const __int128 rounded = ((magnitude + scale / 2) / scale) * scale * (value < 0 ? -1 : 1);
            if (rounded < std::numeric_limits<int64_t>::min() || rounded > std::numeric_limits<int64_t>::max())
                throw DbError("22008", "interval out of range");
            parsed.micros = static_cast<int64_t>(rounded);
        }
        return ExprValue("interval",formatIntervalInput(parsed.months,parsed.days,parsed.micros,true),false);
    }
    if (v.isNull) {
        if (target == "smallint" || target == "integer" || target == "bigint")
            return ExprValue(target,"",true);
        ExprValue result;
        if (resolvedElementType) {
            result = ExprValue(*resolvedElementType, "", true);
        } else {
            const auto* session = currentSession();
            const auto database = currentDB_.empty() && session ? session->currentDB : currentDB_;
            auto* owner = sqlValueEngine_ ? sqlValueEngine_ : &g_engine;
            const auto catalog = regtype_detail::metadata(*owner, database);
            result = ExprValue(resolveDeclaredTypeName(targetTypeName, &catalog, session).typeName, "", true);
        }
        auto characterTarget=target;
        while(common_type_detail::array(characterTarget))characterTarget.resize(characterTarget.size()-2);
        if (parseCharacterCastSpec(characterTarget).kind != CharacterCastKind::None)
            result.collation = v.collation;
        return result;
    }
    if (target.size()>=2 && target.compare(target.size()-2,2,"[]")==0) {
        const auto resolvedInput = target.substr(0, target.size() - 2);
        const auto elementType = ExprHelper::canonicalResultTypeName(resolvedInput);
        auto elementTarget = resolvedInput;
        // Canonical array input loses the original catalog spelling. Keep
        // named, unconstrained BPCHAR/BIT element input distinct from the
        // SQL CHAR/CHARACTER/BIT keywords' default length of one, just as
        // scalar named input below does. Explicit element typmods still win.
        if (elementType == "character" || elementType == "bpchar" || elementType == "bit") {
            const auto declaration = SQLParser::parseTypeSpecification(targetTypeName);
            const auto spelling = toLower(declaration.typeName);
            if (declaration.typeMods.empty() && spelling != "char" &&
                spelling != "character" && spelling != "bit")
                elementTarget = elementType == "bit" ? "pg_catalog.\"bit\"" : "pg_catalog.bpchar";
        }
        const auto sourceArrayType=common_type_detail::canonical(sourceType);
        const bool intervalElements = elementType == "interval";
        const bool walPositions = elementType == "pg_lsn";
        // Element conversion owns the actual source type too. Treating a
        // BPCHAR array element as UNKNOWN would lose its implicit blank trim
        // on a real TEXT/VARCHAR target (and other typed cast semantics).
        const auto sourceElement=common_type_detail::array(sourceArrayType)
            ?sourceArrayType.substr(0,sourceArrayType.size()-2):std::string("unknown");
        if(regtype_cast_detail::reference(elementType))regtype_detail::validateCast(sourceElement,elementType);
        std::vector<ExprValue> items;
        std::vector<DatumArrayDimension> dimensions;
        const bool textInput = !v.compound && !v.recordFields && v.elementOids.empty() &&
                               !common_type_detail::array(sourceArrayType);
        if (textInput) {
            // Validate the entire shape before converting any field. Views are
            // short-lived and no part of the result borrows the source buffer.
            const auto flat = sql_array_text::parseFlat(v.value);
            for (const auto& d : flat.dimensions) dimensions.push_back({d.length, d.lower});
            items.reserve(compound_value_detail::elementCount(dimensions));
            for (const auto& field : flat.elements) {
                auto bytes = field.decode();
                items.emplace_back("unknown", bytes ? std::move(*bytes) : std::string{}, !bytes);
                items.back().collation = v.collation;
            }
        } else {
            items = compound_value_detail::elements(v);
            dimensions = compound_value_detail::arrayDimensions(v);
        }
        const auto sourceDeclaration=compound_value_detail::originalArrayDeclaration(v,inputExpression);
        uint32_t sourceOid=sourceDeclaration && sourceDeclaration->kind==DatumKind::Array &&
            sourceDeclaration->arrayElement?sourceDeclaration->arrayElement->actualOid:
            mapBuiltinTypeNameToOid(sourceElement);
        const uint32_t targetOid=mapBuiltinTypeNameToOid(elementType);
        // A private ARRAY callback has already produced real typed children.
        // Their uniform builtin tag may supply its missing result container
        // tag; no datum bytes or display text determine a type identity.
        if(!sourceOid && compound_value_detail::owningElements(v) && !items.empty()) {
            sourceOid=mapBuiltinTypeNameToOid(items.front().typeName);
            for(const auto& item:items)
                if(mapBuiltinTypeNameToOid(item.typeName)!=sourceOid){sourceOid=0;break;}
        }
        const bool known=compound_value_detail::knownBuiltinArrayCastType(sourceOid) &&
            compound_value_detail::knownBuiltinArrayCastType(targetOid);
        bool preserveBitmap=true; // retain preexisting policy for undeclared/user type routes
        if(known) {
            preserveBitmap=sourceOid==targetOid ||
                builtinCastMethod(sourceOid, targetOid) == 'b';
            const auto targetSyntax=SQLParser::parseTypeSpecification(target);
            auto modifiers=targetSyntax.typeMods;
            const auto originalSyntax=SQLParser::parseTypeSpecification(targetTypeName);
            const auto originalName=toLower(originalSyntax.typeName);
            if(modifiers.empty() && (originalName=="char" || originalName=="character" || originalName=="bit"))
                modifiers.push_back("1");
            if(!modifiers.empty()) {
                const auto modifier=TypeRegistry::instance().applyTypeMods(elementType,modifiers);
                preserveBitmap=preserveBitmap && sourceOid==targetOid && sourceDeclaration &&
                    modifier.ok() && sourceDeclaration->effectiveTypeMod==modifier.typmod;
            }
        }
        if(!compound_value_detail::owningElements(v) && !common_type_detail::array(sourceArrayType))
            preserveBitmap=false; // a true scalar textual input constructs a fresh array
        const auto domain = qualifiedArray && !items.empty()
            ? scalarDomainArrayInput(elementType, currentDB_, sqlValueEngine_) : std::nullopt;
        const auto& inputDeclaration = domain ? domain->base.inputType : elementTarget;
        const bool checkInputLength = domainBaseArrayInput || (domain && textInput);
        const auto characterLimit = checkInputLength
            ? parseCharacterCastSpec(inputDeclaration) : CharacterCastSpec{};
        const auto bitLimit = checkInputLength ? parseBitCastSpec(inputDeclaration) : BitCastSpec{};
        // The array declaration already chose its builtin element. Resolving
        // the bare name again would allow search_path to change its identity.
        const bool builtin = targetOid != 0;
        const bool plainText = textInput && resolvedInput == "text";
        const bool plainInteger = textInput &&
            (resolvedInput == "integer" || resolvedInput == "smallint" || resolvedInput == "bigint");
        const auto width = resolvedInput == "smallint" ? IntegerCastTarget::SmallInt :
                           resolvedInput == "bigint" ? IntegerCastTarget::BigInt : IntegerCastTarget::Integer;
        for(auto& input:items) {
            if (plainText) {
                input.typeName = "text";
                continue;
            }
            if (plainInteger) {
                if (!input.isNull)
                    input.value = std::to_string(parseIntegerCastInput(input.value, width, input.value));
                input.typeName = elementType;
                input.collation = {};
                continue;
            }
            // Preserve actual record fields/object identity before coercion.
            // UNKNOWN textual input remains the existing real input codec.
            if (!input.isNull && characterLimit.hasLength &&
                utf8CharCount(input.value) > characterLimit.length) {
                const auto boundary = utf8ByteAt(input.value, characterLimit.length);
                if (std::any_of(input.value.begin() + boundary, input.value.end(),
                                [](char character) { return character != ' '; }))
                    throw DbError("22001", "value too long for array domain element type " + inputDeclaration);
            }
            if (!input.isNull && bitLimit.hasLength && !isIntegerTypeName(input.typeName)) {
                const auto bits = castToBitString(input, parseBitCastSpec("bit varying"));
                if (!bitLimit.varying && bits.value.size() != bitLimit.length)
                    throw DbError("22026", "bit string length does not match array domain element type " + inputDeclaration);
                if (bitLimit.varying && bits.value.size() > bitLimit.length)
                    throw DbError("22001", "bit string too long for array domain element type " + inputDeclaration);
            }
            if (domain) {
                if (input.typeName != elementType) {
                    input = evalResolvedCast(nullptr, input, domain->ancestry.baseType,
                        domain->base.inputType, false, &domain->base.typeName);
                    domain->engine.validateScalarDomainValue(domain->database, domain->ancestry, input);
                    input.typeName = elementType;
                }
                continue;
            }
            if (walPositions) {
                input = castPgLsn(input, input.typeName);
            } else {
                if (intervalElements)
                    input = evalResolvedCast(nullptr, input, "interval", "interval", false, &elementType);
                input = builtin
                    ? evalResolvedCast(nullptr, input, elementTarget, resolvedInput, false, &elementType)
                    : evalCast(nullptr, RowContext{}, input, elementTarget);
            }
        }
        ExprValue result(elementType+"[]",compound_value_detail::render(items,dimensions),false);
        result.collation=v.collation;
        // The genuine receiving declaration supplies the converted array's
        // type. Keeping the old element descriptor here would encode a cast
        // with stale source metadata (e.g. int4[] -> int8[]).
        const auto retainedType = preserveBitmap && sourceOid == targetOid
            ? compound_value_detail::baseArrayDeclaration(sourceDeclaration) : DatumTypePtr{};
        compound_value_detail::attach(result,std::move(items),dimensions,retainedType,
            preserveBitmap?compound_value_detail::bitmap(v):std::optional<bool>{},preserveBitmap);
        return result;
    }

    if (target == "boolean" || target == "bool") return castToBoolean(v);
    if ((target == "integer" || target == "int" || target == "int4") && sourceType=="\"char\"") {
        const unsigned char byte=parseInternalCharByte(v.value);
        const int number=byte>=128?static_cast<int>(byte)-256:byte;
        return ExprValue("integer",std::to_string(number),false);
    }
    if (target == "integer" || target == "int" || target == "int4")
        return castToInteger(v, IntegerCastTarget::Integer);
    if (target == "bigint" || target == "int8") {
        return castToInteger(v, IntegerCastTarget::BigInt);
    }
    if (target == "smallint" || target == "int2") {
        return castToInteger(v, IntegerCastTarget::SmallInt);
    }
    if (target == "real" || target == "float4") {
        const float converted = parseRealCastValue(v);
        return ExprValue("real", formatFloatingCastValue(converted), false);
    }
    if (target == "double precision" || target == "float8") {
        const double converted = parseDoubleCastValue(v);
        return ExprValue("double precision",
                         formatFloatingCastValue(converted), false);
    }
    const NumericCastSpec numericSpec = parseNumericCastSpec(target);
    if (numericSpec.matches) return castToNumeric(v, numericSpec);
    if (target == "money") return castToMoney(v);
    if (target == "uuid") return castToUuid(v);
    if (target == "bytea" || target == "blob") return castToBytea(v);
    if (target == "inet" || target == "cidr") {
        NetworkAddressValue address;
        const bool cidr = target == "cidr";
        const bool inetToCidr = cidr && sourceType == "inet";
        if (!parseNetworkAddress(v.value, address, cidr && !inetToCidr)) {
            throw DbError("22P02", "invalid input syntax for type " + target);
        }
        // A typed INET datum is converted to its network. UNKNOWN, TEXT and
        // NAME still use strict CIDR input; this is not a relaxed text parser.
        if (inetToCidr)
            for (unsigned bit = address.bits; bit < address.maxBits(); ++bit)
                address.address[bit / 8] &= static_cast<uint8_t>(~(1U << (7U - bit % 8)));
        return ExprValue(target, address.toString(cidr), false);
    }
    if (target == "macaddr" || target == "macaddr8") {
        const size_t length = target == "macaddr" ? 6 : 8;
        std::array<uint8_t, 8> address{};
        MacAddressInputError failure;
        if (target=="macaddr" && sourceType=="macaddr8") {
            if (!parseMacAddress(v.value,8,address,&failure))
                throw DbError("22P02","invalid input syntax for type macaddr8");
            if (address[3]!=0xff || address[4]!=0xfe)
                throw DbError("22003","macaddr8 data out of range to convert to macaddr");
            address={address[0],address[1],address[2],address[5],address[6],address[7],0,0};
        } else if (!parseMacAddress(v.value, length, address,&failure)) {
            throw DbError(failure==MacAddressInputError::OutOfRange?"22003":"22P02",
                          "invalid input syntax for type " + target);
        }
        return ExprValue(target, formatMacAddress(address.data(), length), false);
    }
    if (target == "xml") {
        const auto validation = validateXml(v.value, XmlParseMode::Content);
        if (!validation.ok) {
            throw DbError("2200N", "invalid XML content: " +
                                     validation.message);
        }
        return ExprValue("xml", v.value, false);
    }
    // A named pg_catalog type and its SQL keyword may resolve to the same
    // input codec but have different omitted typmods. Only the unquoted,
    // unqualified CHAR/CHARACTER/BIT grammar supplies a length-one default.
    bool namedFixedWithoutLength = false;
    if (target == "character" || target == "bpchar" || target == "bit") {
        const auto declaration = SQLParser::parseTypeSpecification(targetTypeName);
        const auto spelling = toLower(declaration.typeName);
        namedFixedWithoutLength = declaration.typeMods.empty() &&
            spelling != "char" && spelling != "character" && spelling != "bit";
    }
    BitCastSpec bitSpec = parseBitCastSpec(target);
    if (bitSpec.matches) {
        if (namedFixedWithoutLength) bitSpec.varying = true;
        auto result = castToBitString(v, bitSpec);
        if (namedFixedWithoutLength) result.typeName = "bit";
        return result;
    }
    CharacterCastSpec characterSpec = parseCharacterCastSpec(target);
    if (namedFixedWithoutLength) characterSpec.hasLength = false;
    if (characterSpec.kind != CharacterCastKind::None) {
        std::string inputType = sourceType;
        if (!v.typeName.empty() && v.typeName.front() == '"') {
            const auto* column = dynamic_cast<const ColumnRefExpr*>(inputExpression);
            const auto metadata = column && column->binding ? column->binding->typeMetadata : nullptr;
            if (metadata && metadata->codecOid == 869) inputType = "inet";
            else if (metadata && metadata->codecOid == 650) inputType = "cidr";
            else if (!metadata) {
                const auto* session = currentSession();
                auto& engine = sqlValueEngine_ ? *sqlValueEngine_ : g_engine;
                const auto& database = currentDB_.empty() && session ? session->currentDB : currentDB_;
                const auto domain = engine.resolveDomainAncestry(database, v.typeName);
                if (!domain.name.empty()) inputType = ExprHelper::canonicalResultTypeName(domain.baseType);
            }
        }
        ExprValue converted;
        const ExprValue* input = &v;
        if (inputType == "inet" || inputType == "cidr") {
            converted = networkCharacterInput(v, inputType == "cidr");
            input = &converted;
        } else if (walSource) {
            converted = ExprValue(sourceType, pgLsnDisplayText(v.value));
            input = &converted;
        }
        ExprValue result = castToCharacter(*input, characterSpec);
        result.collation = v.collation;
        return result;
    }
    if ((targetBase == "time" || targetBase == "timetz") &&
        (isTextCastSourceType(sourceType) || sourceType == targetBase)) {
        const auto declaration = SQLParser::parseTypeSpecification(target);
        if (targetBase == "time" && declaration.typeMods.empty())
            return ExprValue("time", normalizeDefaultTimeInput(v.value), false);
        auto precisionMods = declaration.typeMods;
        if (precisionMods.size() == 1) {
            const auto precision = parsePostgresIntegerText(precisionMods.front(), 32);
            if (precision.error == IntegerTextError::None && precision.value > 6)
                precisionMods.front() = "6";
        }
        // SQL declaration analysis clamps excess precision; the persistent
        // registry remains strict about already-normalized schema metadata.
        const auto modifier = TypeRegistry::instance().applyTypeMods(targetBase, precisionMods);
        if (targetBase == "time") {
            if (modifier.ok())
                return ExprValue("time", normalizeDefaultTimeInput(v.value, modifier.typmod), false);
        } else {
            if (!modifier.ok()) throw DbError("22023", modifier.error);
            using namespace temporal_storage_detail;
            const char* state = nullptr;
            auto value = parseZonedClockInput(v.value, currentSession(), &state);
            if (!value) throw DbError(state, "invalid time with time zone: '" + v.value + "'");
            const auto rounded = roundTimeMicros(value->localMicros, modifier.typmod);
            if (!rounded) throw DbError("22008", "time precision adjustment is out of range");
            value->localMicros = *rounded;
            return ExprValue("timetz", formatZonedClock(*value), false);
        }
    }
    if (target == "date") return castToDate(v);
    if (targetBase == "timestamp" || targetBase == "timestamptz") {
        // Dispatch the genuine builtin identity separately from its precision.
        // A timestamp(p) spelling is not a new datum type or a text passthrough.
        const auto declaration = SQLParser::parseTypeSpecification(target);
        auto value = castToTimestamp(v, targetBase);
        if (declaration.typeMods.empty()) return value;
        auto precisionMods = declaration.typeMods;
        if (precisionMods.size() == 1) {
            const auto precision = parsePostgresIntegerText(precisionMods.front(), 32);
            if (precision.error == IntegerTextError::None && precision.value > 6)
                precisionMods.front() = "6";
        }
        const auto modifier = TypeRegistry::instance().applyTypeMods(targetBase, precisionMods);
        if (!modifier.ok()) throw DbError("22023", modifier.error);
        const auto micros = temporal_storage_detail::parseTimestampMicros(value.value);
        const auto rounded = micros ? temporal_storage_detail::roundTimestampMicros(*micros, modifier.typmod)
                                    : std::optional<int64_t>{};
        if (!rounded) throw DbError("22008", "timestamp precision adjustment is out of range");
        value.value = temporal_storage_detail::formatTimestampMicros(*rounded, targetBase == "timestamptz");
        if (value.value.empty()) throw DbError("22008", "timestamp precision adjustment is out of range");
        return value;
    }
    if (target == "int4range" || target == "int8range")
        return castToIntegerRange(v, target);
    if (target == "numrange") return castToNumericRange(v);
    if (target == "daterange") return castToDateRange(v);
    if (target == "tsrange" || target == "tstzrange")
        return castToTimestampRange(v, target);

    // Default passthrough
    return ExprValue(targetTypeName, v.value, false);
}

// ----------------------------------------------------------------------------
// Function calls
// ----------------------------------------------------------------------------

void ExprEvaluator::registerFunction(const std::string& name, ScalarFunction fn) {
    std::string n = toLower(name);
    functions_[n] = std::move(fn);
    volatility_[n] = 'v';
}

void ExprEvaluator::registerFunction(const std::string& name, ScalarFunction fn, char volatility) {
    std::string n = toLower(name);
    functions_[n] = std::move(fn);
    volatility_[n] = volatility;
}

bool ExprEvaluator::hasFunction(const std::string& name) const {
    return functionRegistry().find(toLower(name)) != functionRegistry().end();
}

char ExprEvaluator::volatility(const std::string& name) const {
    const expr_registry_detail::BuiltinRegistryView<char> registry(
        volatility_, builtinRegistry().volatility);
    const auto it = registry.find(toLower(name));
    return it != registry.end() ? it->second : 'v';
}

namespace {
// Only these actual catalog callbacks own their concrete overload table.
// A caller may replace the name without accepting its arity or coercions.
struct DeclaredCoreScalarFunction {
    ScalarFunction callback;
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        return callback(args);
    }
};

// One execution site owns its already-selected signature. Only an unknown
// string literal is early-bound. Expressions of type text still evaluate
// and resolve their names for each row.
struct BoundSequenceFunction {
    const FunctionCallExpr* site;
    std::string name;
    std::vector<std::string> inputs;
    std::optional<ExprValue> literal;

    ExprValue operator()(const std::vector<ExprValue>&) const {
        throw DbError("XX000", "bound sequence function requires its expression site");
    }
};

struct BoundTemporalScalarFunction {
    const FunctionCallExpr* site;
    std::string name;
    std::vector<std::string> inputs;
    ScalarFunction builtin;

    ExprValue operator()(const std::vector<ExprValue>& args) const {
        return builtin(args);
    }
};
// Registration may replace a builtin by name. Only the actual catalog
// implementation owns the new fixed-float8 declarations and coercion rules.
struct DeclaredFloat8ScalarFunction {
    ScalarFunction callback;
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        return callback(args);
    }
};
// These overloads belong to the actual builtin callback, not an opaque
// registerFunction replacement that happens to reuse its SQL name.
struct DeclaredStringLengthScalarFunction {
    ScalarFunction callback;
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        return callback(args);
    }
};
// The declaration belongs to this actual builtin callback, not an
// opaque native replacement which happens to reuse the SQL spelling.
struct DeclaredTsVectorScalarFunction {
    ScalarFunction callback;
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        return callback(args);
    }
};
struct DeclaredJsonArrayLengthScalarFunction {
    ScalarFunction callback;
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        return callback(args);
    }
};
// These declarations belong to the real ASCII/CHR callbacks only. An opaque
// registerFunction replacement retains its own arity, inputs and result type.
struct DeclaredCharacterCodeScalarFunction {
    ScalarFunction callback;
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        return callback(args);
    }
};
// Only the genuine STARTS_WITH implementation owns its TEXT/TEXT signature.
// An opaque replacement keeps its own arity, datums and result domain.
struct DeclaredStartsWithScalarFunction {
    ScalarFunction callback;
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        return callback(args);
    }
};
struct DeclaredStrposScalarFunction {
    ScalarFunction callback;
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        return callback(args);
    }
};
// Only the actual catalog callbacks own TRIM's concrete overloads. Native
// replacements keep their original arity, argument datums and result domain.
struct DeclaredTrimScalarFunction {
    ScalarFunction callback;
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        return callback(args);
    }
};
bool isJustifyScalarName(const std::string& name) {
    return name == "justify_hours" || name == "justify_days" || name == "justify_interval";
}
// Only the genuine normalization callback owns the fixed INTERVAL result.
// Native replacements retain their own value domain, arity and volatility.
struct DeclaredJustifyScalarFunction {
    ScalarFunction callback;
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        return callback(args);
    }
};
struct DeclaredStringToArrayScalarFunction {
    ScalarFunction callback;
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        return callback(args);
    }
};
bool isArraySearchScalarName(const std::string& name) {
    return name=="array_position" || name=="array_positions";
}
// Exact identity of the existing append/prepend builtin callbacks. Stored
// routines/native replacements never acquire this value coercion by spelling.
struct DeclaredArrayPushScalarFunction {
    bool prepend;
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        if (args.size() != 2) throw DbError("42883", "array insertion requires two arguments");
        const auto& array=args[prepend?1:0];
        return compound_value_detail::pushed(array,args[prepend?0:1],prepend,array.typeName);
    }
};
struct DeclaredArrayCatScalarFunction {
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        if (args.size() != 2) throw DbError("42883", "array_cat requires two arguments");
        if (args[0].isNull) return asBaseArray(args[1]);
        if (args[1].isNull) return asBaseArray(args[0]);
        return asBaseArray(compound_value_detail::concatenated(args[0],args[1],args[0].typeName));
    }
};
struct DeclaredArraySearchScalarFunction {
    ScalarFunction callback;
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        return callback(args);
    }
};
struct ArrayCardinalityFunction {
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        if (args.empty() || args[0].isNull) return ExprValue("integer", "", true);
        if (const auto* values = compound_value_detail::owningElements(args[0]))
            return ExprValue("integer", std::to_string(values->size()), false);
        std::vector<std::string> elements;
        if (!parseArrayElements(args[0].value, elements)) return ExprValue("integer", "", true);
        const auto count = [&](const auto& self, const std::vector<std::string>& items) -> int64_t {
            int64_t size = 0;
            for (const auto& item : items) {
                std::vector<std::string> children;
                size += parseArrayElements(item, children) ? self(self, children) : 1;
            }
            return size;
        };
        return ExprValue("integer", std::to_string(count(count, elements)), false);
    }
};

struct DeclaredArrayFillScalarFunction {
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        return invoke(args, nullptr);
    }

    static bool supportsTypedElements(const std::string& elementType) {
        static const std::set<std::string> types{
            "text", "name", "smallint", "integer", "bigint", "numeric",
            "boolean", "bytea", "box", "pg_lsn"
        };
        return types.count(elementType) != 0;
    }

    ExprValue invoke(const std::vector<ExprValue>& args, const ExprEvaluator* evaluator,
                     bool countOnly = false) const {
        if (args.size() != 2 && args.size() != 3)
            throw DbError("42883", "array_fill requires two or three arguments");
        if (args[1].isNull || (args.size() == 3 && args[2].isNull))
            throw DbError("22004", "dimension array or low bound array cannot be null");
        const auto readVector = [](const ExprValue& input) {
            auto array = sql_array_text::parse(input.value);
            if (array.dimensions.size() > 1)
                throw DbError("2202E", "dimension array must be one dimensional");
            if (std::find(array.elements.begin(), array.elements.end(), "NULL") != array.elements.end())
                throw DbError("22004", "dimension values cannot be null");
            return std::move(array.elements);
        };
        const auto lengths = readVector(args[1]);
        if (lengths.size() > 6)
            throw DbError("54000", "number of array dimensions exceeds the maximum allowed (6)");
        const auto lower = args.size() == 3 ? readVector(args[2]) : std::vector<std::string>{};
        if (args.size() == 3 && lower.size() != lengths.size())
            throw DbError("2202E", "low bound array has different size than dimensions array");

        std::vector<sql_array_text::Dimension> dimensions;
        dimensions.reserve(lengths.size());
        const auto integer = [](std::string_view value) {
            const auto parsed = parsePostgresIntegerText(value, 32);
            if (parsed.error != IntegerTextError::None)
                throw DbError(parsed.error == IntegerTextError::OutOfRange ? "22003" : "22P02",
                              "invalid integer array component");
            return static_cast<int32_t>(parsed.value);
        };
        int64_t count = lengths.empty() ? 0 : 1;
        for (size_t i = 0; i < lengths.size(); ++i) {
            const auto length = integer(lengths[i]);
            if (length < 0 || count * length > INT32_MAX)
                throw DbError("54000", "array size exceeds the maximum allowed");
            count *= length;
            const auto bound = lower.empty() ? 1 : integer(lower[i]);
            dimensions.push_back({bound, length});
        }
        constexpr size_t maxElements = character_column::maxVarlenaBytes / sizeof(uint64_t);
        if (static_cast<uint64_t>(count) > maxElements)
            throw DbError("54000", "array size exceeds the maximum allowed");
        for (const auto& dimension : dimensions)
            if (int64_t(dimension.lower) + dimension.length > INT32_MAX)
                throw DbError("54000", "array upper bound is too large");

        const auto& input = args.front();
        const auto elementType = ExprHelper::canonicalResultTypeName(input.typeName);
        const auto resultType = elementType + "[]";
        const bool reuse = evaluator && supportsTypedElements(elementType);
        // Older stored values can still have a noncanonical spelling (for
        // example a lowercase WAL position). Run the scalar codec once.
        ExprValue element = input;
        if (reuse && count) {
            element = elementType == "pg_lsn" ? castPgLsn(input, elementType)
                : implicitRuntimeValue(*evaluator, input, elementType);
        }
        const auto typedElements = [&](ExprValue& result) {
            if (!reuse) return;
            std::vector<DatumArrayDimension> bounds;
            std::vector<ExprValue> elements;
            if (count != 0) {
                bounds.reserve(dimensions.size());
                for (const auto& dimension : dimensions)
                    bounds.push_back({dimension.length, dimension.lower});
                elements.reserve(static_cast<size_t>(count));
                for (int64_t i = 0; i < count; ++i) {
                    if ((i & 1023) == 0) checkForQueryInterrupt();
                    elements.push_back(element);
                }
            }
            compound_value_detail::attach(result, std::move(elements), std::move(bounds));
        };
        if (!count) {
            if (countOnly) return ExprValue("integer", "0", false);
            ExprValue result(resultType, "{}", false);
            typedElements(result);
            return result;
        }
        const auto prefix = sql_array_text::prefix(dimensions);
        std::string body = element.isNull ? "NULL" : sql_array_text::quote(element.value);
        // Each child array is identical. Encode it once before writing the
        // repeated values, and validate the full size before any reservation.
        size_t total = body.size();
        const size_t budget = character_column::maxVarlenaBytes - prefix.size();
        for (auto dim = dimensions.rbegin(); dim != dimensions.rend(); ++dim) {
            const size_t length = static_cast<size_t>(dim->length);
            if (total >= budget || length > (budget - 1) / (total + 1))
                throw DbError("54000", "array result exceeds the maximum allowed length");
            total = length * (total + 1) + 1;
        }
        if (countOnly) {
            checkForQueryInterrupt();
            return ExprValue("integer", std::to_string(count), false);
        }
        for (auto dim = dimensions.rbegin(); dim != dimensions.rend(); ++dim) {
            const size_t payload = static_cast<size_t>(dim->length) * (body.size() + 1);
            std::string row;
            row.reserve(payload + 1);
            row += '{';
            for (int32_t index = 0; index < dim->length; ++index) {
                if ((index & 1023) == 0) checkForQueryInterrupt();
                row += body;
                row += ',';
            }
            row.back() = '}';
            body = std::move(row);
        }
        body.insert(0, prefix);
        ExprValue result(resultType, std::move(body), false);
        result.collation = input.collation;
        result.collationUsesSystemLocale = input.collationUsesSystemLocale;
        typedElements(result);
        return result;
    }
};
struct DeclaredArraySortScalarFunction {
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        if (args.empty() || args.size() > 3)
            throw DbError("42883", "array_sort requires one to three arguments");
        const auto& input = args.front();
        const auto type = common_type_detail::canonical(input.typeName);
        if (std::any_of(args.begin(), args.end(), [](const auto& value) { return value.isNull; }))
            return ExprValue(type, "", true);

        const auto* owned = compound_value_detail::owningElements(input);
        std::vector<DatumArrayDimension> bounds;
        std::vector<ExprValue> decoded;
        if (owned) {
            bounds = input.compound->dimensions;
        } else {
            const auto literal = sql_array_text::parse(input.value);
            bounds = compound_value_detail::dimensions(literal);
            decoded = compound_value_detail::textElements(input, literal, bounds);
        }
        const auto& elements = owned ? *owned : decoded;
        const size_t count = compound_value_detail::elementCount(bounds);
        if (count != elements.size())
            throw DbError("XX000", "array owning values lost their dimensions");
        if (bounds.empty() || bounds.front().length == 1) {
            if (owned) return input;
            auto result = input;
            compound_value_detail::attach(result, std::move(decoded), std::move(bounds));
            return result;
        }

        const auto elementType = array_detail::elementType(type);
        const bool descending = args.size() > 1 && args[1].asBool();
        const bool nullsFirst = args.size() > 2 ? args[2].asBool() : descending;
        // Subarrays compare in row-major order, including their internal NULLs.
        // The NULLS FIRST flag applies to the sorted items, not their members.
        const size_t length = static_cast<size_t>(bounds.front().length);
        const size_t width = count / length;
        const bool internalNullsFirst = bounds.size() == 1 ? nullsFirst : descending;
        namespace rangeInput = analyzed_statistics::range_input;
        const auto rangeType = rangeInput::builtin(mapBuiltinTypeNameToOid(elementType));
        static const std::set<std::string> additionalOrderedTypes{
            "inet", "cidr", "jsonb", "money", "regclass", "regtype"
        };
        if (!rangeType && !additionalOrderedTypes.count(elementType)) {
            try {
                (void)ExprEvaluator::resolveComparison("<", elementType, elementType);
            } catch (const DbError& error) {
                if (error.sqlState() != "42883") throw;
                throw DbError(bounds.size() == 1 ? "0A000" : "42883",
                              "could not identify a comparison function for type " + elementType);
            }
        }
        std::vector<size_t> order(length);
        std::iota(order.begin(), order.end(), size_t{0});
        size_t comparisons = 0;
        const auto sort = [&](const auto& compare) {
            const auto less = [&](size_t left, size_t right) {
                if ((comparisons++ & 127U) == 0) checkForQueryInterrupt();
                for (size_t offset = 0; offset < width; ++offset) {
                    if (offset && (offset & 127U) == 0) checkForQueryInterrupt();
                    const size_t a = left * width + offset;
                    const size_t b = right * width + offset;
                    if (elements[a].isNull != elements[b].isNull)
                        return elements[a].isNull == internalNullsFirst;
                    if (elements[a].isNull) continue;
                    const int ordering = compare(a, b);
                    if (ordering != 0) return descending ? ordering > 0 : ordering < 0;
                }
                return false;
            };
            std::stable_sort(order.begin(), order.end(), less);
        };
        const auto sortByKey = [&](const auto& key, const auto& compare) {
            using Key = decltype(key(elements.front()));
            std::vector<Key> keys;
            keys.reserve(count);
            for (size_t i = 0; i < count; ++i) {
                if ((i & 127U) == 0) checkForQueryInterrupt();
                keys.push_back(elements[i].isNull ? Key{} : key(elements[i]));
            }
            sort([&](size_t a, size_t b) { return compare(keys[a], keys[b]); });
        };
        const auto exactOrder = [](auto a, auto b) { return (a > b) - (a < b); };
        if (rangeType) {
            const analyzed_statistics::RangeValueComparison compareBound = [&](const auto& a, const auto& b) {
                return rangeInput::compare(*rangeType, a, b);
            };
            sortByKey([&](const ExprValue& value) {
                return rangeInput::decode(*rangeType, value.value, false, 0, 0, true);
            }, [&](const auto& a, const auto& b) {
                if (a.empty || b.empty) return exactOrder(b.empty, a.empty);
                const auto lower = analyzed_statistics::compareRangeBounds(a.lower, b.lower, compareBound);
                return lower ? lower : analyzed_statistics::compareRangeBounds(a.upper, b.upper, compareBound);
            });
        } else if (elementType == "smallint" || elementType == "integer" || elementType == "bigint") {
            sortByKey([](const ExprValue& value) { return value.asInt(); }, exactOrder);
        } else if (elementType == "pg_lsn") {
            sortByKey([](const ExprValue& value) { return pg_lsn::require(value.value); }, exactOrder);
        } else if (elementType == "real") {
            sortByKey([](const ExprValue& value) { return parseRealCastValue(value); },
                      [](float a, float b) { return compareOrderedFloats(a, b); });
        } else if (elementType == "double precision") {
            sortByKey([](const ExprValue& value) { return parseDoubleCastValue(value); },
                      [](double a, double b) { return compareOrderedFloats(a, b); });
        } else if (elementType == "text" || elementType == "varchar" ||
                   elementType == "bpchar" || elementType == "name") {
            const auto collation = input.collation.empty() && elementType == "name" ? "C" : input.collation;
            const auto key = [&](const ExprValue& value) {
                auto text = value.value;
                if (elementType == "bpchar") {
                    const auto end = text.find_last_not_of(' ');
                    text.resize(end == std::string::npos ? 0 : end + 1);
                }
                return text;
            };
            sortByKey(key, [&](const auto& a, const auto& b) {
                return compareTextWithCollation(a, b, collation, input.collationUsesSystemLocale, false);
            });
        } else {
            sort([&](size_t a, size_t b) { return compareValuesImpl(elements[a], elements[b], false); });
        }
        std::vector<ExprValue> sorted;
        sorted.reserve(count);
        for (const auto index : order) {
            if ((sorted.size() & 127U) == 0) checkForQueryInterrupt();
            const auto start = elements.begin() + index * width;
            sorted.insert(sorted.end(), start, start + width);
        }
        ExprValue result(type, compound_value_detail::render(sorted, bounds), false);
        result.collation = input.collation;
        result.collationUsesSystemLocale = input.collationUsesSystemLocale;
        compound_value_detail::attach(result, std::move(sorted), std::move(bounds));
        return result;
    }
};
// These callbacks have operand-dependent numeric/float8 result metadata.
// Replacing one through registerFunction must not inherit that builtin rule.
struct DeclaredWidthBucketScalarFunction {
    ScalarFunction callback;
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        return callback(args);
    }
};
struct IntegralRoundingScalarFunction {
    ScalarFunction callback;
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        return callback(args);
    }
};
struct ModResultScalarFunction {
    ScalarFunction callback;
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        return callback(args);
    }
};
struct SqlSequenceLastValueFunction {
    ExprValue operator()(const std::vector<ExprValue>&) const {
        throw DbError("XX000", "pg_sequence_last_value requires its catalog context");
    }
};

struct SqlSerialSequenceFunction {
    ExprValue operator()(const std::vector<ExprValue>&) const {
        throw DbError("XX000", "pg_get_serial_sequence requires its actual evaluation context");
    }
};
struct SqlTableVisibilityFunction {
    ExprValue operator()(const std::vector<ExprValue>&) const {
        throw DbError("XX000", "pg_table_is_visible requires its database context");
    }

    ExprValue invoke(const std::vector<ExprValue>& args, StorageEngine& engine,
                     const std::string& database) const {
        if (args.size() != 1)
            throw DbError("42883", "function pg_table_is_visible does not exist for these arguments");
        const auto& input = args.front();
        if (input.isNull) return ExprValue("boolean", "", true);
        const auto oid = input.objectOid ? *input.objectOid : parseOidInput(input.value);
        const auto visible = engine.catalogService().relationIsVisible(
            database, oid, effectiveRelationSearchPath(currentSession()));
        if (!visible) return ExprValue("boolean", "", true);
        return ExprValue("boolean", *visible ? "t" : "f");
    }
};
struct SqlTemporarySchemaFunction {
    bool otherSession;

    ExprValue operator()(const std::vector<ExprValue>&) const {
        throw DbError("XX000", "temporary schema inspection requires its database context");
    }

    static ExprValue classifyOther(std::string_view name, const std::string& database) {
        if (name.rfind("pg_temp_", 0) != 0 && name.rfind("pg_toast_temp_", 0) != 0)
            return ExprValue("boolean", "f");
        const auto* session = currentSession();
        const auto own = activeTemporarySchema(
            session && (database.empty() || session->currentDB == database) ? session : nullptr);
        return ExprValue("boolean", name != own ? "t" : "f");
    }

    ExprValue invoke(const std::vector<ExprValue>& args, StorageEngine& engine,
                     const std::string& database) const {
        const auto* session = currentSession();
        const auto& db = database.empty() && session ? session->currentDB : database;
        if (!otherSession) {
            if (!args.empty()) throw DbError("42883", "pg_my_temp_schema requires no arguments");
            const auto own = activeTemporarySchema(session && session->currentDB == db ? session : nullptr);
            const auto row = engine.catalogService().namespaceIdentity(db, own);
            const Oid oid = row ? row->oid : INVALID_OID;
            ExprValue result("oid", std::to_string(oid));
            result.objectOid = oid;
            return result;
        }
        if (args.size() != 1) throw DbError("42883", "pg_is_other_temp_schema requires one oid argument");
        const auto& input = args.front();
        if (input.isNull) return ExprValue("boolean", "", true);
        const Oid oid = input.objectOid ? *input.objectOid : parseOidInput(input.value);
        const auto row = engine.catalogService().namespaceIdentity(db, oid);
        return classifyOther(row ? std::string_view(row->nspname) : std::string_view{}, db);
    }
};
struct SqlRoleNameFunction {
    ExprValue operator()(const std::vector<ExprValue>&) const {
        throw DbError("XX000", "pg_get_userbyid requires its catalog context");
    }

    ExprValue invoke(const std::vector<ExprValue>& args, StorageEngine& engine) const {
        if (args.size() != 1)
            throw DbError("42883", "function pg_get_userbyid does not exist for these arguments");
        const auto& input = args.front();
        if (input.isNull) return ExprValue("name", "", true);
        const auto oid = input.objectOid ? *input.objectOid : parseOidInput(input.value);
        const auto role = engine.catalogService().acquire("info")->getAuthId(oid);
        if (role) return ExprValue("name", role->rolname);
        return ExprValue("name", "unknown (OID=" + std::to_string(oid) + ")");
    }
};
struct SqlDescriptionFunction {
    bool column;

    ExprValue operator()(const std::vector<ExprValue>&) const {
        throw DbError("XX000", "description function requires its catalog context");
    }

    ExprValue invoke(const std::vector<ExprValue>& args, StorageEngine& engine,
                     const std::string& database) const {
        if (args.size() != 2 && (column || args.size() != 1))
            throw DbError("42883", "description function does not exist for these arguments");
        if (std::any_of(args.begin(), args.end(), [](const auto& arg) { return arg.isNull; }))
            return ExprValue("text", "", true);
        const auto& object = args.front();
        const auto oid = object.objectOid ? *object.objectOid : parseOidInput(object.value);
        std::optional<std::string_view> catalog;
        if (column) catalog = "pg_class";
        else if (args.size() == 2) catalog = args[1].value;
        const auto subobject = column ? static_cast<int32_t>(args[1].asInt()) : 0;
        const auto* session = currentSession();
        const auto& db = database.empty() && session ? session->currentDB : database;
        auto comment = engine.catalogService().description(db, oid, subobject, catalog);
        return ExprValue("text", comment ? std::move(*comment) : std::string{}, !comment);
    }
};
struct SqlFormatTypeFunction {
    ExprValue operator()(const std::vector<ExprValue>&) const {
        throw DbError("XX000", "format_type requires its catalog context");
    }

    ExprValue invoke(const std::vector<ExprValue>& args, StorageEngine& engine,
                     const std::string& database) const {
        if (args.size() != 2) throw DbError("42883", "format_type requires two arguments");
        if (args[0].isNull) return ExprValue("text", "", true);
        const auto oid = args[0].objectOid ? *args[0].objectOid : parseOidInput(args[0].value);
        std::optional<int32_t> typmod;
        if (!args[1].isNull) typmod = static_cast<int32_t>(args[1].asInt());
        return ExprValue("text", type_display::format(engine, database, oid, typmod, currentSession()));
    }
};
struct SqlGetExpressionFunction {
    ExprValue operator()(const std::vector<ExprValue>&) const {
        throw DbError("XX000", "pg_get_expr requires its catalog context");
    }

    ExprValue invoke(const std::vector<ExprValue>& args, StorageEngine& engine,
                     const std::string& database) const {
        if (args.size() < 2 || args.size() > 3) throw DbError("42883", "pg_get_expr requires two or three arguments");
        if (std::any_of(args.begin(), args.end(), [](const auto& arg) { return arg.isNull; }))
            return ExprValue("text", "", true);
        const auto oid = args[1].objectOid ? *args[1].objectOid : parseOidInput(args[1].value);
        const auto& node = args[0].value;
        const bool pretty = args.size() == 3 && args[2].asBool();
        const auto sql = node.empty() || node.compare(0, 7, "{CONST ") == 0
            ? default_expression::deparse(node, oid, engine, database, currentSession())
            : engine.catalogService().indexPredicateExpression(database, oid, node, pretty);
        return ExprValue("text", sql.value_or(""), !sql);
    }
};
struct SqlConstraintDefinitionFunction {
    ExprValue operator()(const std::vector<ExprValue>&) const {
        throw DbError("XX000", "pg_get_constraintdef requires its catalog context");
    }

    ExprValue invoke(const std::vector<ExprValue>& args, StorageEngine& engine,
                     const std::string& database) const {
        if (args.empty() || args.size() > 2) throw DbError("42883", "pg_get_constraintdef requires one or two arguments");
        if (std::any_of(args.begin(), args.end(), [](const auto& arg) { return arg.isNull; }))
            return ExprValue("text", "", true);
        const auto oid = args[0].objectOid ? *args[0].objectOid : parseOidInput(args[0].value);
        const auto sql = foreign_key_catalog::definition(engine, database, oid, currentSession());
        return ExprValue("text", sql.value_or(""), !sql);
    }
};
struct SqlIndexDefinitionFunction {
    ExprValue operator()(const std::vector<ExprValue>&) const {
        throw DbError("XX000", "pg_get_indexdef requires its catalog context");
    }

    ExprValue invoke(const std::vector<ExprValue>& args, StorageEngine& engine,
                     const std::string& database) const {
        if (args.size() != 1 && args.size() != 3)
            throw DbError("42883", "pg_get_indexdef requires one or three arguments");
        if (std::any_of(args.begin(), args.end(), [](const auto& arg) { return arg.isNull; }))
            return ExprValue("text", "", true);
        const Oid oid = args[0].objectOid ? *args[0].objectOid : parseOidInput(args[0].value);
        const int32_t column = args.size() == 3 ? static_cast<int32_t>(args[1].asInt()) : 0;
        const bool pretty = args.size() == 3 && args[2].asBool();
        auto definition = engine.catalogService().indexDefinition(database, oid, column, pretty, currentSession());
        return ExprValue("text", definition ? std::move(*definition) : std::string{}, !definition);
    }
};
struct SqlAdvisoryFunction {
    const AdvisoryFunction* function;

    ExprValue operator()(const std::vector<ExprValue>& args) const {
        return invokeAdvisory(*function, args, g_engine);
    }
};

struct SqlSessionSettingFunction {
    bool write;

    ExprValue operator()(const std::vector<ExprValue>& args) const {
        return invoke(args, g_engine);
    }

    ExprValue invoke(const std::vector<ExprValue>& args, StorageEngine& engine) const {
        return invokeSessionSetting(currentSession(), engine, g_config, write, args);
    }
};

bool isWalPositionFunction(const std::string& name) {
    return name == "pg_current_wal_lsn" || name == "pg_current_wal_insert_lsn" ||
           name == "pg_current_wal_flush_lsn";
}

struct SqlWalPositionFunction {
    bool flushed = false;

    ExprValue operator()(const std::vector<ExprValue>&) const {
        throw DbError("XX000", "WAL position requires an active database");
    }

    ExprValue invoke(StorageEngine& engine, const std::string& database) const {
        auto* wal = engine.getWAL(database);
        if (!wal) throw DbError("58030", "could not read the database WAL position");
        return ExprValue("pg_lsn", pg_lsn::format(flushed ? wal->currentFlushLsn() : wal->currentWriteLsn()));
    }
};

struct SqlWalLsnDiffFunction {
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        if (args.size() != 2) throw DbError("42883", "pg_wal_lsn_diff requires two arguments");
        if (args[0].isNull || args[1].isNull) return ExprValue("numeric", "", true);
        return ExprValue("numeric", pg_lsn::difference(pg_lsn::require(args[0].value),
                                                        pg_lsn::require(args[1].value)));
    }
};

struct ContextBuiltin {
    ExprValue operator()(const std::vector<ExprValue>&) const {
        throw DbError("XX000", "builtin requires its evaluator");
    }
};
bool ownsScalarSignatures(const std::string& name,const ScalarFunction* callback) {
    if (advisoryFunction(name)) return callback && callback->target<SqlAdvisoryFunction>();
    if (isWalPositionFunction(name)) return callback && callback->target<SqlWalPositionFunction>();
    if (name == "pg_wal_lsn_diff") return callback && callback->target<SqlWalLsnDiffFunction>();
    if (isSessionSettingFunction(name))
        return callback && callback->target<SqlSessionSettingFunction>();
    if (name == "nextval" || name == "currval" || name == "setval" || name == "lastval")
        // Embedded name-based sequences can exist without a pg_class
        // entry. Only a SQL session binds these calls through regclass.
        return currentSession() && callback && callback->target<ContextBuiltin>();
    if (name == "pg_sequence_last_value")
        return callback && callback->target<SqlSequenceLastValueFunction>();
    if(name=="pg_get_serial_sequence")
        return callback && callback->target<SqlSerialSequenceFunction>();
    if (name == "pg_table_is_visible")
        return callback && callback->target<SqlTableVisibilityFunction>();
    if (name == "pg_my_temp_schema" || name == "pg_is_other_temp_schema")
        return callback && callback->target<SqlTemporarySchemaFunction>();
    if (name == "pg_get_userbyid")
        return callback && callback->target<SqlRoleNameFunction>();
    if (name == "obj_description" || name == "col_description")
        return callback && callback->target<SqlDescriptionFunction>();
    if (name == "format_type")
        return callback && callback->target<SqlFormatTypeFunction>();
    if (name == "pg_get_expr")
        return callback && callback->target<SqlGetExpressionFunction>();
    if (name == "pg_get_constraintdef")
        return callback && callback->target<SqlConstraintDefinitionFunction>();
    if (name == "pg_get_indexdef")
        return callback && callback->target<SqlIndexDefinitionFunction>();
    if(isCoreOverloadedScalarName(name))
        return callback && callback->target<DeclaredCoreScalarFunction>();
    if (name == "array_cat") return callback && callback->target<DeclaredArrayCatScalarFunction>();
    if (name == "array_append" || name == "array_prepend")
        return callback && callback->target<DeclaredArrayPushScalarFunction>();
    if(isArraySearchScalarName(name))
        return callback && callback->target<DeclaredArraySearchScalarFunction>();
    if(name=="array_fill")
        return callback && callback->target<DeclaredArrayFillScalarFunction>();
    if(name=="array_sort")
        return callback && callback->target<DeclaredArraySortScalarFunction>();
    if(isStringLengthScalarName(name))
        return callback && callback->target<DeclaredStringLengthScalarFunction>();
    if(isCharacterCodeScalarName(name))
        return callback && callback->target<DeclaredCharacterCodeScalarFunction>();
    if(name=="starts_with")
        return callback && callback->target<DeclaredStartsWithScalarFunction>();
    if(name=="strpos")
        return callback && callback->target<DeclaredStrposScalarFunction>();
    if(isTrimScalarName(name))
        return callback && callback->target<DeclaredTrimScalarFunction>();
    if(name=="width_bucket")
        return callback && callback->target<DeclaredWidthBucketScalarFunction>();
    // Preserve ownership of the existing R62 and fixed-float8 families.
    return !isFixedFloat8ScalarName(name) ||
        (callback && callback->target<DeclaredFloat8ScalarFunction>());
}
// The four real NAME callees exist in pg_proc. Keyword grammar has a separate
// owner and must not resolve through this SQL-visible callback registry.
struct SqlNameFunction {
    sql_value_detail::Kind kind;
    ExprValue operator()(const std::vector<ExprValue>&) const {
        throw DbError("XX000","SQL name callee requires its actual evaluation context");
    }
};
// This builtin consumes the argument's declaration, not its runtime datum.
// The marker distinguishes it from an actual same-named stored routine.
struct SqlTypeOfFunction {
    ExprValue operator()(const std::vector<ExprValue>&) const {
        throw DbError("XX000","pg_typeof requires its expression metadata context");
    }
};
// Store only the identity in the process-wide registry. A local native
// override with the same name must never inherit this dispatch or signature.
bool isClockFunction(const std::string& name) {
    return name == "now" || name == "transaction_timestamp" ||
        name == "statement_timestamp" || name == "clock_timestamp";
}
struct SqlVersionFunction {
    ExprValue operator()(const std::vector<ExprValue>& args) const {
        if(!args.empty())throw DbError("42883","version does not accept arguments");
        return ExprValue("text",std::string("DBMS-C++ ")+DBMS_VERSION_STRING+
            " (PostgreSQL protocol 3.0)");
    }
};
struct ResolvedScalarFunction {
    bool typeCoercion = false;
    std::string literalBaseInput;
    std::optional<ExprValue> sequenceLiteral;
    bool found = false;
    bool stored = false;
    bool polymorphic = false;
    std::string name;
    std::string schema;
    const QueryHostSetReturningProvider* provider=nullptr;
    StorageEngine::UDFInfo routine;
    std::vector<std::string> inputs;
    std::string output;
    char declaredVolatility = '\0';
    // A legacy row caller has no query-owned argument declarations yet.
    // Retain the whole candidate path, not an arity-selected callee, until
    // the actual typed cells arrive. Opaque callbacks keep their own rules.
    std::vector<std::string> deferredStoredPath;
    ScalarFunction deferredCatalogCallback;

    bool catalogText() const {
        return found && !stored && name == "text" && inputs.size() == 1;
    }

    // An ordinary quoted literal already carries the payload of a text
    // constant. Only a selected concrete catalog signature proves the
    // destination. A domain, stored parameter or function-style cast
    // still needs its own input conversion.
    bool takesTextLiteral(size_t index, const LiteralExpr* literal) const {
        return !stored && !polymorphic && !typeCoercion && schema == "pg_catalog" &&
            inputs[index] == "text" && literal && literal->typeName.empty() &&
            !literal->preparedSubquery && !literal->arraySubquery &&
            isQuotedString(literal->value);
    }

    bool takesBuiltinWalPosition(size_t index) const {
        return inputs[index] == "pg_lsn" && (!stored ||
            (index < routine.paramTypeOids.size() && routine.paramTypeOids[index] == pg_lsn::oid));
    }
};

// Concrete overload declarations, shared by static resolution and runtime
// coercion. UNKNOWN is an input category, not an already evaluated TEXT datum.
// Keep this table scoped to the callbacks whose declarations it actually owns.
struct ScalarSignature {
    std::vector<std::string> inputs;
    std::string output;
    char volatility = '\0';
};
// These declarations are immutable and bounded by the built-in name set.
// Keep each allocated table alive for the process lifetime, just like the
// builtin registry: global engine shutdown may still resolve a function after
// ordinary function-local static destructors have run. Argument-dependent
// array-search signatures remain local to each resolution below.
const std::vector<ScalarSignature>& scalarSignatures(const std::string& name) {
    if (name == "text") {
        static const auto* const signatures = new const std::vector<ScalarSignature>{
            {{"inet"}, "pg_catalog.text"}, {{"boolean"}, "pg_catalog.text"}, {{"bpchar"}, "pg_catalog.text"},
            {{"name"}, "pg_catalog.text"}, {{"\"char\""}, "pg_catalog.text"}, {{"xml"}, "pg_catalog.text"}};
        return *signatures;
    }
    if (const auto* function = advisoryFunction(name)) {
        static const auto* const noKey = new const std::vector<ScalarSignature>{
            {{}, "void", 'v'}};
        static const auto* const lock = new const std::vector<ScalarSignature>{
            {{"bigint"}, "void", 'v'}, {{"integer", "integer"}, "void", 'v'}};
        static const auto* const test = new const std::vector<ScalarSignature>{
            {{"bigint"}, "boolean", 'v'}, {{"integer", "integer"}, "boolean", 'v'}};
        if (!function->takesKey()) return *noKey;
        return function->returnsBoolean() ? *test : *lock;
    }
    if (isWalPositionFunction(name)) {
        static const auto* const signatures = new const std::vector<ScalarSignature>{{{}, "pg_catalog.pg_lsn"}};
        return *signatures;
    }
    if (name == "pg_wal_lsn_diff") {
        static const auto* const signatures = new const std::vector<ScalarSignature>{{{"pg_lsn", "pg_lsn"}, "numeric"}};
        return *signatures;
    }
    if(name=="exp" || name=="ln" || name=="log" || name=="log10" || name=="sqrt") {
        if(name=="log") {
            static const auto* const value = new const std::vector<ScalarSignature>{{{"double precision"},"double precision"},{{"numeric"},"numeric"},{{"numeric","numeric"},"numeric"}};
            return *value;
        }
        static const auto* const value = new const std::vector<ScalarSignature>{{{"double precision"},"double precision"},{{"numeric"},"numeric"}};
        return *value;
    }
    if (name == "setval") {
        static const auto* const signatures = new const std::vector<ScalarSignature>{
            {{"regclass", "bigint"}, "bigint"}, {{"regclass", "bigint", "boolean"}, "bigint"}};
        return *signatures;
    }
    if (name == "lastval") {
        static const auto* const signatures = new const std::vector<ScalarSignature>{{{}, "bigint"}};
        return *signatures;
    }
    if (name == "pg_sequence_last_value" || name == "nextval" || name == "currval") {
        static const auto* const signatures = new const std::vector<ScalarSignature>{{{"regclass"}, "bigint"}};
        return *signatures;
    }
    if(name=="pg_get_serial_sequence"){ static const auto* const value = new const std::vector<ScalarSignature>{{{"text","text"},"text"}}; return *value; }
    if (name == "pg_my_temp_schema") {
        static const auto* const signatures = new const std::vector<ScalarSignature>{{{}, "oid"}};
        return *signatures;
    }
    if (name == "pg_table_is_visible" || name == "pg_is_other_temp_schema") {
        static const auto* const signatures = new const std::vector<ScalarSignature>{
            {{"oid"}, "boolean"}};
        return *signatures;
    }
    if (name == "pg_get_userbyid") {
        static const auto* const signatures = new const std::vector<ScalarSignature>{
            {{"oid"}, "name"}};
        return *signatures;
    }
    if (name == "obj_description") {
        static const auto* const signatures = new const std::vector<ScalarSignature>{
            {{"oid"}, "pg_catalog.text"}, {{"oid", "name"}, "pg_catalog.text"}};
        return *signatures;
    }
    if (name == "col_description") {
        static const auto* const signatures = new const std::vector<ScalarSignature>{
            {{"oid", "integer"}, "pg_catalog.text"}};
        return *signatures;
    }
    if (name == "format_type") {
        static const auto* const signatures = new const std::vector<ScalarSignature>{
            {{"oid", "integer"}, "pg_catalog.text"}};
        return *signatures;
    }
    if (name == "pg_get_expr") {
        static const auto* const signatures = new const std::vector<ScalarSignature>{
            {{"pg_node_tree", "oid"}, "pg_catalog.text"},
            {{"pg_node_tree", "oid", "boolean"}, "pg_catalog.text"}};
        return *signatures;
    }
    if (name == "pg_get_constraintdef") {
        static const auto* const signatures = new const std::vector<ScalarSignature>{
            {{"oid"}, "pg_catalog.text"}, {{"oid", "boolean"}, "pg_catalog.text"}};
        return *signatures;
    }
    if (name == "pg_get_indexdef") {
        static const auto* const signatures = new const std::vector<ScalarSignature>{
            {{"oid"}, "pg_catalog.text"}, {{"oid", "integer", "boolean"}, "pg_catalog.text"}};
        return *signatures;
    }
    if (name == "current_setting") {
        static const auto* const signatures = new const std::vector<ScalarSignature>{
            {{"text"}, "text"}, {{"text", "boolean"}, "text"}};
        return *signatures;
    }
    if (name == "set_config") {
        static const auto* const signatures = new const std::vector<ScalarSignature>{
            {{"text", "text", "boolean"}, "text"}};
        return *signatures;
    }
    if(name=="scale" || name=="min_scale"){ static const auto* const value = new const std::vector<ScalarSignature>{{{"numeric"},"integer"}}; return *value; }
    if(name=="trim_scale"){ static const auto* const value = new const std::vector<ScalarSignature>{{{"numeric"},"numeric"}}; return *value; }
    if(name=="factorial"){ static const auto* const value = new const std::vector<ScalarSignature>{{{"bigint"},"numeric"}}; return *value; }
    if(name=="gcd" || name=="lcm"){ static const auto* const value = new const std::vector<ScalarSignature>{
        {{"integer","integer"},"integer"},
        {{"bigint","bigint"},"bigint"},
        {{"numeric","numeric"},"numeric"}}; return *value; }
    if(name=="ascii"){ static const auto* const value = new const std::vector<ScalarSignature>{{{"text"},"integer"}}; return *value; }
    if(name=="chr"){ static const auto* const value = new const std::vector<ScalarSignature>{{{"integer"},"text"}}; return *value; }
    if(name=="starts_with"){ static const auto* const value = new const std::vector<ScalarSignature>{{{"text","text"},"boolean"}}; return *value; }
    if(name=="strpos"){ static const auto* const value = new const std::vector<ScalarSignature>{{{"text","text"},"integer"}}; return *value; }
    if (name == "initcap") {
        static const auto* const value = new const std::vector<ScalarSignature>{{{"text"}, "text"}};
        return *value;
    }
    if (name == "reverse") {
        static const auto* const value = new const std::vector<ScalarSignature>{
            {{"text"}, "text"}, {{"bytea"}, "bytea"}};
        return *value;
    }
    if (name == "split_part") {
        static const auto* const value = new const std::vector<ScalarSignature>{{{"text","text","integer"},"text"}};
        return *value;
    }
    if (name == "left" || name == "right" || name == "repeat") {
        static const auto* const value = new const std::vector<ScalarSignature>{{{"text","integer"},"text"}};
        return *value;
    }
    if(name=="replace" || name=="translate"){ static const auto* const value = new const std::vector<ScalarSignature>{{{"text","text","text"},"text"}}; return *value; }
    if(isTrimScalarName(name)){ static const auto* const value = new const std::vector<ScalarSignature>{{{"text"},"text"},{{"text","text"},"text"},
        {{"bytea","bytea"},"bytea"}}; return *value; }
    if (array_push_type_detail::combinesArrays(name)) {
        static const auto* const append = new const std::vector<ScalarSignature>{{{"anycompatiblearray","anycompatible"},{}}};
        static const auto* const prepend = new const std::vector<ScalarSignature>{{{"anycompatible","anycompatiblearray"},{}}};
        static const auto* const cat = new const std::vector<ScalarSignature>{{{"anycompatiblearray","anycompatiblearray"},{}}};
        return name == "array_cat" ? *cat : name == "array_append" ? *append : *prepend;
    }
    if(name=="array_positions"){ static const auto* const value = new const std::vector<ScalarSignature>{{{"anycompatiblearray","anycompatible"},"integer[]"}}; return *value; }
    if(name=="array_position"){ static const auto* const value = new const std::vector<ScalarSignature>{
        {{"anycompatiblearray","anycompatible"},"integer"},
        {{"anycompatiblearray","anycompatible","integer"},"integer"}}; return *value; }
    if(name=="array_fill"){ static const auto* const value = new const std::vector<ScalarSignature>{
        {{"anyelement","integer[]"},{}},
        {{"anyelement","integer[]","integer[]"}, {}}}; return *value; }
    if(name=="array_sort"){ static const auto* const value = new const std::vector<ScalarSignature>{
        {{"anyarray"},{}}, {{"anyarray","boolean"},{}},
        {{"anyarray","boolean","boolean"},{}}}; return *value; }
    if(name=="abs") {
        static const auto* const value = new const std::vector<ScalarSignature>{
            {{"smallint"},"smallint"}, {{"integer"},"integer"},
            {{"bigint"},"bigint"}, {{"numeric"},"numeric"},
            {{"real"},"real"}, {{"double precision"},"double precision"}};
        return *value;
    }
    if(name=="length"){ static const auto* const value = new const std::vector<ScalarSignature>{{{"text"},"integer"},{{"bpchar"},"integer"},
        {{"bytea"},"integer"},{{"bytea","name"},"integer"},{{"bit"},"integer"},
        {{"tsvector"},"integer"},{{"lseg"},"double precision"},{{"path"},"double precision"}}; return *value; }
    if(name=="char_length" || name=="character_length")
        { static const auto* const value = new const std::vector<ScalarSignature>{{{"text"},"integer"},{{"bpchar"},"integer"}}; return *value; }
    if(name=="octet_length"){ static const auto* const value = new const std::vector<ScalarSignature>{{{"text"},"integer"},{{"bpchar"},"integer"},
        {{"bytea"},"integer"},{{"bit"},"integer"}}; return *value; }
    if(name=="bit_length"){ static const auto* const value = new const std::vector<ScalarSignature>{{{"text"},"integer"},{{"bytea"},"integer"},{{"bit"},"integer"}}; return *value; }
    if(name=="upper" || name=="lower"){ static const auto* const value = new const std::vector<ScalarSignature>{{{"text"},"text"},
        {{"int4range"},"integer"},{{"int8range"},"bigint"},{{"numrange"},"numeric"},
        {{"daterange"},"date"},{{"tsrange"},"timestamp"},{{"tstzrange"},"timestamptz"}}; return *value; }
    if(name=="width_bucket"){ static const auto* const value = new const std::vector<ScalarSignature>{
        {{"numeric","numeric","numeric","integer"},"integer"},
        {{"double precision","double precision","double precision","integer"},"integer"}}; return *value; }
    if (name == "extract" || name == "date_part") {
        // These are true overloads. Reject unsupported types even for NULL,
        // but leave opaque replacements and stored overloads to the resolver.
        const auto signatures = [](const char* result) {
            return new const std::vector<ScalarSignature>{
                {{"text","date"}, result, 'i'}, {{"text","time"}, result, 'i'},
                {{"text","timetz"}, result, 'i'}, {{"text","timestamp"}, result, 'i'},
                {{"text","timestamptz"}, result, 's'}, {{"text","interval"}, result, 'i'}};
        };
        static const auto* const extract = signatures("numeric");
        static const auto* const datePart = signatures("double precision");
        return name == "extract" ? *extract : *datePart;
    }
    if(name=="date_bin"){ static const auto* const value = new const std::vector<ScalarSignature>{
        {{"interval","timestamp","timestamp"},"timestamp"},
        {{"interval","timestamptz","timestamptz"},"timestamptz"}}; return *value; }
    if(name=="date_trunc"){ static const auto* const value = new const std::vector<ScalarSignature>{
        {{"text","timestamp"},"timestamp",'i'}, {{"text","timestamptz"},"timestamptz",'s'},
        {{"text","timestamptz","text"},"timestamptz",'i'}, {{"text","interval"},"interval",'i'}}; return *value; }
    if(name=="atan2" || name=="atan2d"){ static const auto* const value = new const std::vector<ScalarSignature>{{{"double precision","double precision"},"double precision"}}; return *value; }
    if(name=="pi"){ static const auto* const value = new const std::vector<ScalarSignature>{{{},"double precision"}}; return *value; }
    if(isFixedFloat8ScalarName(name)){ static const auto* const value = new const std::vector<ScalarSignature>{{{"double precision"},"double precision"}}; return *value; }
    { static const auto* const value = new const std::vector<ScalarSignature>{}; return *value; }
}

std::string scalarSignatureInputType(const std::string& type) {
    if (type == "pg_catalog.text") return "text";
    if (type == "pg_catalog.name") return "name";
    if (type == "pg_catalog.name[]") return "name[]";
    const auto canonical=common_type_detail::canonical(type);
    // Native factories keep their raw-byte storage codecs. They share
    // BYTEA's overload identity, not its encoded textual datum format.
    if(canonical=="binary" || canonical=="varbinary")return "bytea";
    return canonical;
}

// Older direct C++ callers supply both field and date as raw TEXT cells.
// SQL values use quoted UNKNOWNs, casts, column references or parameters.
// Do not apply this compatibility path to any of those SQL expressions.
bool legacyNativeExtractText(const FunctionCallExpr& call) {
    if (call.sourceBegin != std::string::npos || !call.schema.empty() ||
        call.args.size() != 2 || !call.namedArgs.empty() || call.hasOver ||
        call.filter || call.distinct || !call.orderBy.empty() || !call.aggregateOrderKeys.empty()) return false;
    for (const auto& argument : call.args) {
        const auto* literal = dynamic_cast<const LiteralExpr*>(argument.get());
        if (!literal || literal->sourceBegin != std::string::npos ||
            literal->typeName != "text" || isQuotedString(literal->value)) return false;
    }
    return true;
}

bool legacyNativeTextArray(const FunctionCallExpr* call) {
    if(!call || call->sourceBegin!=std::string::npos || call->args.empty())return false;
    for(const auto& argument:call->args) {
        const auto* literal=dynamic_cast<const LiteralExpr*>(argument.get());
        if(!literal || literal->sourceBegin!=std::string::npos)return false;
    }
    const auto* first=static_cast<const LiteralExpr*>(call->args.front().get());
    const auto value=trimStr(first->value);
    // Old native callers pass raw array bytes in TEXT literal cells. This
    // is not a parsed SQL TEXT argument, quoted SQL literal or runtime row.
    return scalarSignatureInputType(first->typeName)=="text" && !value.empty() &&
        (value.front()=='{' || value.front()=='[');
}

std::vector<ScalarSignature> arrayCombinationSignatures(const std::string& name,
        const std::vector<std::string>& inputs) {
    if (inputs.size() != 2) return {};
    try {
        const auto element = array_push_type_detail::commonElement(name,inputs[0],inputs[1]);
        const auto array = element+"[]";
        return {{{name=="array_prepend" ? element : array, name=="array_append" ? element : array},array}};
    } catch (const DbError& error) {
        if (error.sqlState() == "42883") return {};
        throw;
    }
}

std::vector<ScalarSignature> arraySearchSignatures(const std::string& name,
    const std::vector<std::string>& inputs,const FunctionCallExpr* call) {
    using namespace common_type_detail;
    const bool all=name=="array_positions";
    if(inputs.size()!=2 && (all || inputs.size()!=3))return {};
    const bool legacyText=inputs[0]=="text" && legacyNativeTextArray(call);
    if(inputs[0]!="unknown" && !array(inputs[0]) && !legacyText)return {};
    if(array(inputs[1]))return {};
    const auto element=legacyText?"text":inputs[0]=="unknown"?"unknown":inputs[0].substr(0,inputs[0].size()-2);
    std::string common;
    try {common=selectCommonType({element,inputs[1]},name);}
    catch(const DbError& error) {
        if(error.sqlState()=="42804" || error.sqlState()=="42846")return {};
        throw;
    }
    ScalarSignature signature{{common+"[]",common},all?"integer[]":"integer"};
    if(inputs.size()==3) {
        // Public cell-based native calls historically apply the int4 input
        // codec inside the callback. SQL-origin calls use real declarations.
        const bool nativeCells=call && call->sourceBegin==std::string::npos &&
            std::all_of(call->args.begin(),call->args.end(),[](const auto& argument){
                return dynamic_cast<const ParameterExpr*>(argument.get())!=nullptr;
            });
        signature.inputs.push_back(nativeCells && category(inputs[2])=='S'?inputs[2]:"integer");
    }
    return {std::move(signature)};
}

bool hasUnboundScalarInput(const Expr* expression) {
    if(!expression)return false;
    if(const auto* column=dynamic_cast<const ColumnRefExpr*>(expression))return !column->binding;
    // An explicit cast supplies the input declaration even to legacy callers
    // without a query-owned range descriptor.
    if(dynamic_cast<const CastExpr*>(expression))return false;
    if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(expression))
        return binary->op!="::" && (hasUnboundScalarInput(binary->left.get()) || hasUnboundScalarInput(binary->right.get()));
    if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(expression))return hasUnboundScalarInput(unary->operand.get());
    if(const auto* call=dynamic_cast<const FunctionCallExpr*>(expression)) {
        if(!call->resolvedResultType.empty())return false;
        for(const auto& argument:call->args)if(hasUnboundScalarInput(argument.get()))return true;
        for(const auto& argument:call->namedArgs)if(hasUnboundScalarInput(argument.value.get()))return true;
    }
    if(const auto* array=dynamic_cast<const ArrayExpr*>(expression))
        for(const auto& element:array->elements)if(hasUnboundScalarInput(element.get()))return true;
    if(const auto* row=dynamic_cast<const RowExpr*>(expression))
        for(const auto& field:row->elements)if(hasUnboundScalarInput(field.get()))return true;
    if(const auto* conditional=dynamic_cast<const CaseExpr*>(expression)) {
        if(hasUnboundScalarInput(conditional->elseExpr.get()))return true;
        for(const auto& arm:conditional->whenClauses)if(hasUnboundScalarInput(arm.second.get()))return true;
    }
    return false;
}

using ArraySortArgumentOrder = std::array<size_t, 3>;

// The two longer catalog signatures have names and no default arguments.
// Indices after the positional inputs refer to the named inputs in call order.
std::optional<ArraySortArgumentOrder> arraySortArgumentOrder(const FunctionCallExpr& call) {
    constexpr std::array<std::string_view, 3> names{"array", "descending", "nulls_first"};
    const size_t arity = call.args.size() + call.namedArgs.size();
    if (arity < 2 || arity > names.size()) return std::nullopt;
    ArraySortArgumentOrder order{arity, arity, arity};
    std::iota(order.begin(), order.begin() + call.args.size(), size_t{0});
    std::set<std::string_view> used;
    for (size_t i = 0; i < call.namedArgs.size(); ++i) {
        const auto& name = call.namedArgs[i].name;
        if (!used.insert(name).second)
            throw DbError("42601", "argument name \"" + name + "\" used more than once");
        const auto position = std::find(names.begin(), names.begin() + arity, name);
        if (position == names.begin() + arity || order[position - names.begin()] != arity)
            return std::nullopt;
        order[position - names.begin()] = call.args.size() + i;
    }
    return order;
}

const Expr* scalarArgument(const FunctionCallExpr& call, size_t position) {
    return position < call.args.size() ? call.args[position].get()
                                     : call.namedArgs[position - call.args.size()].value.get();
}

// A column's storage spelling may be the unqualified name of its base type.
std::string scalarArgumentType(const Expr* argument, const std::string& database,
        StorageEngine* engine, const ExprEvaluator& evaluator,
        const ExprEvaluator::ScalarInputType& inputType = {}) {
    const auto* column = dynamic_cast<const ColumnRefExpr*>(argument);
    if (column && column->binding && column->binding->typeMetadata) {
        const auto& type = column->binding->typeMetadata->qualifiedScalarName;
        if (!type.empty()) return type;
    }
    if (inputType) {
        const auto type = inputType(argument);
        if (!type.empty()) return scalarSignatureInputType(type);
    }
    return scalarSignatureInputType(ExprHelper::inferParsedInputType(argument, {}, database, engine, &evaluator));
}

// A one-argument type name is considered after exact routines and before
// implicit overloads. The lookup uses the routine path, which excludes
// implicit temporary schemas. Function-based casts still need a real routine.
std::string functionalTextTarget(const std::string& base, const Expr* argument,
                                 const std::vector<std::string>& path, StorageEngine& engine,
                                 const std::string& database, std::string& literalBaseInput) {
    if (path.empty()) return {};
    const auto sourceOid = mapBuiltinTypeNameToOid(base);
    if (path.front() == "pg_catalog" && (sourceOid || base == "unknown"))
        return sourceOid == 2249 || builtinCastMethod(sourceOid, 25) == 'f' ? std::string{} : "pg_catalog.text";

    const auto catalog = regtype_detail::metadata(engine, database);
    const DeclaredTypeNamespace namespaces{path, {}};
    DeclaredTypeBinding target;
    try {
        target = resolveDeclaredTypeName("text", &catalog, currentSession(), &namespaces);
    } catch (const DbError& error) {
        if (error.sqlState() == "42704") return {};
        throw;
    }
    const auto row = [&](Oid oid) -> const PgTypeRow* {
        for (const auto& type : catalog.types) if (type.oid == oid) return &type;
        return nullptr;
    };
    const auto* type = row(target.typeOid);
    if (!type || !type->typisdefined || type->typrelid) return {};
    const auto declaration = type->oid == 25 ? std::string("pg_catalog.text") : target.typeName;
    while (type && type->typtype == 'd') type = row(type->typbasetype);
    if (!type) return {};
    if (base == "unknown") {
        const auto* literal = dynamic_cast<const LiteralExpr*>(argument);
        if (!literal || literal->preparedSubquery)
            return type->typcategory == 'S' ? declaration : std::string{};
        // Analyze literal input with the base codec. The domain CHECK belongs
        // to execution, including when the domain itself is named text.
        for (const auto& ns : catalog.namespaces) if (ns.oid == type->typnamespace) {
            literalBaseInput = quotedTypeIdentifier(ns.nspname) + "." + quotedTypeIdentifier(type->typname);
            break;
        }
        return declaration;
    }
    const auto* source = row(sourceOid ? sourceOid : resolveDeclaredTypeName(base, &catalog, currentSession()).typeOid);
    if (!source) return {};
    const char method = builtinCastMethod(source->oid, type->oid);
    if (source->oid == type->oid || method == 'b')
        return declaration;
    if (source->oid == 2249 || source->typrelid || source->typcategory == 'C') return {};
    if ((source->typcategory == 'S' || type->typcategory == 'S') &&
        method != 'f') return declaration;
    if (method == 'i')
        return declaration;
    return {};
}

bool hasAggregateSyntax(const FunctionCallExpr& call) {
    return call.hasOver || call.distinct || call.filter ||
           !call.orderBy.empty() || !call.aggregateOrderKeys.empty();
}

// With pg_catalog first, later schemas cannot improve on exact matches
// for all known inputs and the preferred string type for every unknown
// literal. Other destinations (e.g. an untyped repeat count), casts and
// polymorphic signatures still need normal candidate ranking.
ResolvedScalarFunction leadingConcreteBuiltin(const std::string& name,
    const std::vector<std::string>& inputs, const FunctionCallExpr& call) {
    if (!call.namedArgs.empty() || hasAggregateSyntax(call) ||
        !(isDeclaredStringTransform(name) || isTrimScalarName(name) ||
          isStringLengthScalarName(name) || isCharacterCodeScalarName(name) ||
          name == "nextval" || name == "currval" || name == "setval" || name == "lastval" ||
          name == "starts_with" || name == "strpos" || name == "abs" ||
          advisoryFunction(name) || name == "sqrt" ||
          name == "exp" || name == "ln" || name == "log" || name == "log10")) return {};
    for (const auto& signature : scalarSignatures(name)) {
        if (inputs.size() != signature.inputs.size()) continue;
        size_t i = 0;
        for (; i < inputs.size(); ++i) {
            if (inputs[i] == signature.inputs[i]) continue;
            if (inputs[i] != "unknown" || signature.inputs[i] != "text") break;
            const auto* literal = dynamic_cast<const LiteralExpr*>(call.args[i].get());
            if (!literal || literal->preparedSubquery || literal->arraySubquery ||
                !literal->typeName.empty() || !isQuotedString(literal->value)) break;
        }
        if (i != inputs.size()) continue;
        ResolvedScalarFunction selected;
        selected.found = true;
        selected.schema = "pg_catalog";
        selected.name = name;
        selected.inputs = signature.inputs;
        selected.output = signature.output;
        selected.declaredVolatility = signature.volatility;
        return selected;
    }
    return {};
}

ResolvedScalarFunction resolveTypedScalar(const std::string& name,
    const std::vector<std::string>& inputs,const FunctionCallExpr* call,
    const std::vector<std::string>& path,StorageEngine* engine,const std::string& database,
    const std::optional<ArraySortArgumentOrder>& sortOrder = std::nullopt) {
    std::map<std::string, std::string> domainBases;
    const auto baseType = [&](const std::string& declaration) -> const std::string& {
        if (declaration.empty() || declaration.front() != '"' || declaration.find("\".\"") == std::string::npos ||
            common_type_detail::array(declaration)) return declaration;
        auto [entry, inserted] = domainBases.try_emplace(declaration, declaration);
        if (inserted) {
            const auto domain = engine->resolveDomainAncestry(database, declaration);
            if (!domain.name.empty())
                entry->second = scalarSignatureInputType(ExprHelper::declaredTypeInput(domain.baseType, database, engine));
        }
        return entry->second;
    };
    std::vector<ResolvedScalarFunction> candidates;
    const auto append=[&](ResolvedScalarFunction candidate) {
        if(candidate.inputs.size()!=inputs.size() ||
           (!call->namedArgs.empty() && (!sortOrder || candidate.stored)))return;
        // Identical signatures in later namespaces are hidden, not ambiguous.
        for(const auto& earlier:candidates)
            if(earlier.inputs==candidate.inputs && earlier.polymorphic==candidate.polymorphic)return;
        candidates.push_back(std::move(candidate));
    };
    for(const auto& ns:path) {
        if(ns=="pg_catalog") {
            const bool combine = array_push_type_detail::combinesArrays(name);
            const auto dynamicSignatures = combine ? arrayCombinationSignatures(name,inputs) :
                isArraySearchScalarName(name) ? arraySearchSignatures(name,inputs,call) : std::vector<ScalarSignature>{};
            const auto& signatures = (combine || isArraySearchScalarName(name)) ? dynamicSignatures : scalarSignatures(name);
            for(const auto& signature:signatures) {
                ResolvedScalarFunction candidate;candidate.found=true;candidate.name=name;candidate.schema=ns;
                candidate.polymorphic=combine || isArraySearchScalarName(name) || name=="array_fill" || name=="array_sort";
                candidate.inputs=signature.inputs;candidate.output=signature.output;
                candidate.declaredVolatility=signature.volatility;
                if (name=="array_sort" && !inputs.empty() &&
                    inputs.front()!="unknown" && !array_detail::isArray(inputs.front())) continue;
                if ((name=="array_fill" || name=="array_sort") && !inputs.empty())
                    candidate.inputs.front()=inputs.front();
                append(std::move(candidate));
            }
        } else if(!database.empty()) {
            for(auto routine:engine->getUDFOverloads(database,name,ns)) {
                if(routine.expression.empty())continue;
                ResolvedScalarFunction candidate;candidate.found=candidate.stored=true;candidate.name=name;candidate.schema=ns;
                for(const auto& input:routine.paramTypes)candidate.inputs.push_back(scalarSignatureInputType(input));
                if(candidate.inputs.size()==1 && candidate.inputs.front()=="unknown" &&
                   routine.paramNames.size()==1 && routine.paramNames.front().empty())candidate.inputs.clear();
                candidate.output=ExprHelper::canonicalResultTypeName(routine.returnType);candidate.routine=std::move(routine);
                append(std::move(candidate));
            }
        }
    }
    // PostgreSQL selects a complete concrete match before looking through
    // domains. With no exact match, only the source types lose their domain
    // identity for ranking. The selected destination still owns its CHECKs.
    const auto exact = std::find_if(candidates.begin(), candidates.end(), [&](const auto& candidate) {
        return !candidate.polymorphic && candidate.inputs == inputs &&
            std::find(inputs.begin(), inputs.end(), "unknown") == inputs.end();
    });
    if (exact != candidates.end()) {
        auto selected = std::move(*exact);
        candidates.clear();
        candidates.push_back(std::move(selected));
    } else {
        if (name == "text" && inputs.size() == 1 && call->namedArgs.empty()) {
            ResolvedScalarFunction cast;
            const auto target = functionalTextTarget(baseType(inputs.front()), call->args.front().get(),
                path, *engine, database, cast.literalBaseInput);
            if (!target.empty()) {
                cast.found = cast.typeCoercion = true;
                cast.name = name;
                cast.schema = "pg_catalog";
                cast.inputs = {target};
                cast.output = target;
                candidates = {std::move(cast)};
            }
        }
        candidates.erase(std::remove_if(candidates.begin(), candidates.end(), [&](const auto& candidate) {
            if (candidate.typeCoercion) return false;
            for (size_t i = 0; i < inputs.size(); ++i) {
                // PostgreSQL allows text and varchar to name a regclass. An
                // explicitly typed string must still be looked up as a name.
                if (!candidate.stored && (name == "pg_sequence_last_value" || name == "nextval" ||
                    name == "currval" || name == "setval") &&
                    (inputs[i] == "text" || inputs[i] == "varchar") && candidate.inputs[i] == "regclass")
                    continue;
                if (common_type_detail::implicit(inputs[i], candidate.inputs[i])) continue;
                if (i == 0 && candidate.polymorphic && inputs[i] == "text" &&
                    candidate.inputs[i] == "text[]" && legacyNativeTextArray(call)) continue;
                if (!common_type_detail::implicit(baseType(inputs[i]), baseType(candidate.inputs[i]))) return true;
            }
            return false;
        }), candidates.end());
    }
    const auto retainBest=[&](const auto& score) {
        if (candidates.size() < 2) return;
        int best=-1;for(const auto& candidate:candidates)best=std::max(best,score(candidate));
        candidates.erase(std::remove_if(candidates.begin(),candidates.end(),[&](const auto& candidate){return score(candidate)!=best;}),candidates.end());
    };
    const auto placeholder=[](const auto& candidate,size_t index) {
        return candidate.polymorphic && index < ((isArraySearchScalarName(candidate.name) ||
            array_push_type_detail::combinesArrays(candidate.name)) ? 2U : 1U);
    };
    const auto inputCategory=[&](const auto& candidate,size_t index) {
        // The inferred TEXT/element type is a coercion target, not the
        // polymorphic declaration used to choose between overloads.
        return placeholder(candidate,index)?'P':common_type_detail::category(baseType(candidate.inputs[index]));
    };
    retainBest([&](const auto& candidate){
        int count=0;
        for(size_t i=0;i<inputs.size();++i)
            if(!placeholder(candidate,i) && baseType(inputs[i])==candidate.inputs[i])++count;
        return count;
    });
    retainBest([&](const auto& candidate){int count=0;for(size_t i=0;i<inputs.size();++i)
        if(!placeholder(candidate,i) && inputs[i]!="unknown" && common_type_detail::category(baseType(inputs[i]))==inputCategory(candidate,i) && common_type_detail::preferred(candidate.inputs[i]))++count;return count;});
    // Analyze all UNKNOWN slots against the same candidate generation. A
    // sequential filter would pick (text,int) for the genuinely ambiguous
    // (int,int)/(int,text)/(text,int) call with two unknown arguments.
    if(candidates.size()>1) {
        std::vector<char> categories(inputs.size(),0);
        std::vector<bool> preferred(inputs.size(),false);
        bool consistent=true;
        for(size_t i=0;i<inputs.size();++i)if(inputs[i]=="unknown") {
            std::set<char> choices;
            for(const auto& candidate:candidates)choices.insert(inputCategory(candidate,i));
            categories[i]=choices.count('S')?'S':choices.size()==1?*choices.begin():0;
            if(!categories[i]){consistent=false;break;}
            for(const auto& candidate:candidates)
                if(inputCategory(candidate,i)==categories[i] && !placeholder(candidate,i) &&
                   common_type_detail::preferred(candidate.inputs[i]))preferred[i]=true;
        }
        if(consistent) {
            std::vector<ResolvedScalarFunction> filtered;
            for(const auto& candidate:candidates) {
                bool match=true;
                for(size_t i=0;i<inputs.size();++i)if(inputs[i]=="unknown" &&
                    (inputCategory(candidate,i)!=categories[i] ||
                     (preferred[i] && (placeholder(candidate,i) ||
                                      !common_type_detail::preferred(candidate.inputs[i])))))match=false;
                if(match)filtered.push_back(candidate);
            }
            // No compatible category combination is ambiguity, not a missing
            // function. Keep the original set for the final known-type rule.
            if(!filtered.empty())candidates=std::move(filtered);
        }
        if(candidates.size()>1) {
            std::string known;
            bool same=true,unknown=false;
            for(const auto& type:inputs) {
                if(type=="unknown"){unknown=true;continue;}
                if(known.empty())known=baseType(type);else if(baseType(type)!=known)same=false;
            }
            if(same && unknown && !known.empty()) {
                std::vector<ResolvedScalarFunction> filtered;
                for(const auto& candidate:candidates) {
                    bool match=true;
                    for(size_t i=0;i<inputs.size();++i)
                        if(inputs[i]=="unknown" && !common_type_detail::implicit(known,baseType(candidate.inputs[i])))match=false;
                    if(match)filtered.push_back(candidate);
                }
                if(filtered.size()==1)candidates=std::move(filtered);
            }
        }
    }
    if(candidates.size()>1 && std::all_of(candidates.begin(),candidates.end(),[&](const auto& candidate){
            return candidate.inputs==candidates.front().inputs;
        }) && std::any_of(candidates.begin(),candidates.end(),[](const auto& candidate){return !candidate.polymorphic;}))
        candidates.erase(std::remove_if(candidates.begin(),candidates.end(),[](const auto& candidate){return candidate.polymorphic;}),candidates.end());
    if(candidates.size()>1)throw DbError("42725","function "+name+" is not unique");
    if(candidates.empty())return {};
    // All declarations considered here are scalar. Validate that role only
    // after resolving missing and ambiguous calls, before converting literals.
    if (hasAggregateSyntax(*call))
        throw DbError("42809",name+" is not an aggregate or window function");
    // After signature selection, an invalid scalar OVER role precedes input
    // conversion. Ordinary UNKNOWN literal conversion still belongs to
    // analysis, including unused branches. Evaluate only a literal codec.
    auto& selected = candidates.front();
    if (name == "array_sort" && !selected.stored) {
        if (selected.inputs.front() == "unknown")
            throw DbError("42804", "could not determine polymorphic type because input has type unknown");
        selected.output = selected.inputs.front();
    } else if (name == "array_fill" && !selected.stored) {
        const auto& element = selected.inputs.front();
        if (element == "unknown")
            throw DbError("42804", "could not determine polymorphic type because input has type unknown");
        if (array_detail::isArray(element))
            throw DbError("42704", "could not find array type for data type " + element);
        selected.output = element + "[]";
        if (!mapBuiltinTypeNameToOid(selected.output)) {
            const auto catalog = engine->catalogService().metadataSnapshot(database);
            (void)resolveDeclaredTypeName(selected.output, &catalog, currentSession());
        }
    }
    for(size_t i=0;i<inputs.size() && !call->hasOver;++i)if(inputs[i]=="unknown") {
        const auto* literal=dynamic_cast<const LiteralExpr*>(scalarArgument(*call, sortOrder ? (*sortOrder)[i] : i));
        if(!literal || literal->preparedSubquery || !literal->typeName.empty() ||
           !isQuotedString(literal->value))continue;
        if (selected.takesTextLiteral(i, literal)) continue;
        ExprEvaluator pure;pure.setCurrentDB(database);
        if (!selected.stored && !selected.typeCoercion && i == 0 && selected.inputs[i] == "regclass") {
            // The selected builtin already proves the target type. Retain
            // the input datum, never a pointer into the catalog generation.
            selected.sequenceLiteral = ExprEvaluator::castReferenceValue(
                pure.eval(literal, RowContext{}), "unknown", "regclass", *engine, database);
            continue;
        }
        // A builtin signature already names the actual pg_catalog type. A
        // fresh search_path lookup could substitute a user type at this site.
        if (selected.takesBuiltinWalPosition(i)) {
            const auto value = pure.eval(literal, RowContext{});
            (void)castPgLsn(value, ExprHelper::canonicalResultTypeName(value.typeName));
            continue;
        }
        if (selected.typeCoercion && selected.literalBaseInput.empty()) continue;
        CastExpr conversion;
        conversion.typeName = selected.typeCoercion ? selected.literalBaseInput : baseType(selected.inputs[i]);
        conversion.implicit = !selected.typeCoercion;
        conversion.operand=std::make_unique<LiteralExpr>(*literal);
        pure.bindScalarFunctions(&conversion,engine);
        (void)pure.eval(&conversion,RowContext{});
    }
    return selected;
}

// Generic stored names have the same declaration/implicit-cast rules as
// table-listed builtin overloads. A metadata-only legacy caller, however,
// cannot infer an unbound column as TEXT or execute it to choose a routine.
ResolvedScalarFunction resolveGenericStoredScalar(const std::string& name,
    const FunctionCallExpr* call,const std::vector<std::string>& path,
    StorageEngine* engine,const std::string& database,const ExprEvaluator& evaluator,
    const ExprEvaluator::ScalarInputType& inputType,
    ScalarFunction catalogCallback={},char catalogVolatility='i') {
    const bool unbound=std::any_of(call->args.begin(),call->args.end(),
        [](const auto& argument){return hasUnboundScalarInput(argument.get());});
    if(!unbound) {
        std::vector<std::string> inputs;
        for(const auto& argument:call->args)
            inputs.push_back(scalarArgumentType(argument.get(), database, engine, evaluator, inputType));
        return resolveTypedScalar(name,inputs,call,path,engine,database);
    }
    ResolvedScalarFunction pending;
    for(const auto& schema:path) {
        if(schema=="pg_catalog")continue;
        for(auto routine:engine->getUDFOverloads(database,name,schema)) {
        size_t arity=routine.paramNames.size();
        if(arity==1 && routine.paramNames.front().empty() &&
           (routine.paramTypes.empty() || routine.paramTypes.front().empty()))arity=0;
        if(routine.expression.empty() || !call->namedArgs.empty() || call->args.size()!=arity)continue;
        if(!pending.found) {
            pending.found=pending.stored=true;pending.name=name;pending.schema=schema;
            pending.routine=std::move(routine);
        } else {
            if(ExprHelper::canonicalResultTypeName(pending.routine.returnType)!=
               ExprHelper::canonicalResultTypeName(routine.returnType))
                pending.routine.returnType="unknown";
            pending.routine.provolatile=std::max(pending.routine.provolatile,routine.provolatile);
        }
        }
    }
    if(pending.found) {
        pending.deferredStoredPath=path;
        pending.deferredCatalogCallback=std::move(catalogCallback);
        if(pending.deferredCatalogCallback) {
            pending.routine.returnType="unknown";
            pending.routine.provolatile=std::max(pending.routine.provolatile,catalogVolatility);
        }
        // inputs intentionally stays empty: bindScalarFunctions must not
        // manufacture casts from an unavailable legacy column declaration.
    }
    return pending;
}

// A named callable keeps declaration metadata available after an AST call
// has been rebound to its private key. Reading its type never invokes it.
struct BoundScalarRoutine {
    StorageEngine* engine;
    std::string database;
    ResolvedScalarFunction resolved;
    const FunctionCallExpr* site;

    ExprValue textResult(ExprValue value) const {
        if (resolved.typeCoercion) return value;
        return declaredTextResult(value, resolved.inputs.front());
    }

    ExprValue invoke(const ResolvedScalarFunction& selected, const std::vector<ExprValue>& args) const {
        std::vector<std::string> values;
        std::vector<bool> nulls;
        for(const auto& arg:args) {values.push_back(arg.value);nulls.push_back(arg.isNull);}
        std::string value;
        bool isNull = false;
        std::optional<ExprValue> owningReturn;
        const bool owningRows = selected.routine.language == "sql" &&
            std::any_of(args.begin(), args.end(), [](const auto& arg) { return arg.recordFields.has_value(); });
        const bool ok = owningRows
            ? callSqlRoutineWithOwningRows(*engine, database, selected.routine, args, values, nulls,
                                           value, isNull, owningReturn)
            : engine->callUDFDefinition(database, selected.routine, values, value, &isNull, &nulls, &owningReturn);
        if (!ok)
            throw DbError("22023", "stored-function evaluation failed: " + selected.name);
        if (owningReturn) return std::move(*owningReturn);
        return ExprValue(ExprHelper::canonicalResultTypeName(selected.routine.returnType),
                         value, isNull);
    }

    ExprValue operator()(const std::vector<ExprValue>& args) const {
        // The bound call evaluates its inserted coercions before invoking us.
        // Storage cells may carry a base codec name even for a domain column.
        if (resolved.catalogText() && args.size() == 1)
            return textResult(args.front());
        if (resolved.stored && resolved.deferredStoredPath.empty() && args.size() == resolved.inputs.size())
            return invoke(resolved, args);
        std::vector<std::string> inputs;
        for(size_t i=0;i<args.size();++i) {
            std::string type=scalarSignatureInputType(args[i].typeName);
            // Evaluation renders a bare UNKNOWN string as a string datum;
            // its original grammar still owns UNKNOWN overload selection.
            if(site && i<site->args.size()) {
                const auto* literal=dynamic_cast<const LiteralExpr*>(site->args[i].get());
                if(literal && literal->typeName.empty() && !literal->preparedSubquery &&
                   (isQuotedString(literal->value) || toLower(literal->value)=="null"))type="unknown";
            }
            inputs.push_back(std::move(type));
        }
        auto selected=resolved;
        if(!resolved.deferredStoredPath.empty()) {
            selected=resolveTypedScalar(resolved.name,inputs,site,
                resolved.deferredStoredPath,engine,database);
            if(!selected.found) {
                // An opaque callback can still accept its own input types.
                // A declared transform with no matching signature cannot.
                if (resolved.deferredCatalogCallback &&
                    !(isDeclaredStringTransform(resolved.name) &&
                      ownsScalarSignatures(resolved.name, &resolved.deferredCatalogCallback)))
                    return resolved.deferredCatalogCallback(args);
                throw DbError("42883","function does not exist: "+resolved.name);
            }
        }
        if(selected.inputs.empty() && !args.empty())
            for(const auto& declaration:selected.routine.paramTypes)
                selected.inputs.push_back(scalarSignatureInputType(declaration));
        if(selected.inputs.size()!=args.size())
            throw DbError("42883","function does not exist: "+resolved.name);
        std::vector<ExprValue> converted;
        ExprEvaluator converter;converter.setCurrentDB(database);
        for(size_t i=0;i<args.size();++i) {
            if(resolved.deferredStoredPath.empty() && !common_type_detail::implicit(inputs[i],selected.inputs[i]))
                throw DbError("42883","function does not exist: "+resolved.name);
            if(inputs[i]==selected.inputs[i]) {converted.push_back(args[i]);continue;}
            if (selected.takesBuiltinWalPosition(i)) {
                converted.push_back(castPgLsn(args[i], inputs[i]));
                continue;
            }
            // Do not reconstruct a constant from its rendered SQL text.
            // The parameter retains NULL, collation and physical metadata.
            CastExpr cast;cast.typeName=selected.inputs[i];cast.implicit=true;
            auto parameter=std::make_unique<ParameterExpr>();parameter->slot=0;
            parameter->declaredType=args[i].typeName;parameter->origin=ParameterOrigin::RuntimeCell;
            cast.operand=std::move(parameter);
            RowContext row;row.setParameters({args[i]});
            converter.bindScalarFunctions(&cast,engine);
            converted.push_back(converter.eval(&cast,row));
        }
        if(!selected.stored) {
            if(resolved.deferredCatalogCallback)return resolved.deferredCatalogCallback(converted);
            throw DbError("42883","function does not exist: "+resolved.name);
        }
        return invoke(selected, converted);
    }
};

// An int4 advisory key can prefer a stored int4 overload to the builtin
// bigint signature, even with pg_catalog first. A quoted sequence name
// can likewise prefer a stored text overload to regclass.
bool canProbeBuiltinCandidate(const std::string& name, const FunctionCallExpr& call,
    const std::vector<std::string>& inputs) {
    if (!call.namedArgs.empty() || hasAggregateSyntax(call)) return false;
    if (const auto* advisory = advisoryFunction(name))
        return advisory->takesKey() && inputs.size() == 1 && inputs.front() == "integer";
    if (name != "nextval" && name != "currval" && name != "setval" &&
        name != "pg_sequence_last_value") return false;
    if (inputs.empty() || inputs.front() != "unknown") return false;
    if (name == "setval") {
        if ((inputs.size() != 2 && inputs.size() != 3) ||
            (inputs[1] != "integer" && inputs[1] != "bigint") ||
            (inputs.size() == 3 && inputs[2] != "boolean")) return false;
    } else if (inputs.size() != 1) return false;
    const auto* literal = dynamic_cast<const LiteralExpr*>(call.args.front().get());
    return literal && !literal->preparedSubquery && !literal->arraySubquery &&
        literal->typeName.empty() && isQuotedString(literal->value);
}

// Skip namespace filtering only after ruling out stored overloads on the
// entire path. Leave coercion and regclass validation to resolveTypedScalar.
bool onlyBuiltinCandidate(StorageEngine& engine, const std::string& database,
    const std::string& name, const FunctionCallExpr& call, const std::vector<std::string>& inputs,
    const std::vector<std::string>& path) {
    if (!canProbeBuiltinCandidate(name, call, inputs) || !engine.databaseExists(database)) return false;

    // Require the transaction itself to own the lock through conversion.
    // A short-lived fence cannot protect the following catalog read.
    const auto ownership = engine.catalogReadOwnership(database);
    if (!ownership.mayReadCurrentFiles || ownership.lifetime) return false;
    const RoutineStore routines(database);
    return std::none_of(path.begin(), path.end(), [&](const auto& ns) {
        return ns != "pg_catalog" && routines.mayHaveCandidates(ns, name);
    });
}

ResolvedScalarFunction resolveScalarFunction(
    const ExprEvaluator& evaluator, const FunctionCallExpr* call,
    const std::string& database, StorageEngine* engine,
    const expr_registry_detail::BuiltinRegistryView<ScalarFunction>& registry,
    const ExprEvaluator::ScalarInputType& inputType = {}) {
    if (!call) return {};
    // A bound callback is owned by this actual AST occurrence, not by an
    // SQL-visible name. Rebinding the same site preserves its engine/routine
    // metadata; another legal SQL routine with that spelling remains distinct.
    const auto registered=registry.find(toLower(call->funcName));
    if(call->schema.empty() && registered!=registry.end()) {
        const auto* bound=registered->second.target<BoundScalarRoutine>();
        if(bound && bound->site==call) {
            ResolvedScalarFunction owned;owned.found=true;
            owned.name=registered->first;owned.schema="pg_catalog";return owned;
        }
    }
    static const std::set<std::string> syntaxFunctions = {
        "coalesce", "nullif", "greatest", "least", "make_interval",
        "between", "not between", "like escape", "not like escape",
        "ilike escape", "not ilike escape", "similar to escape",
        "not similar to escape"
    };
    ResolvedScalarFunction result;
    // SQL syntax wrappers have spaces and are not routine identifiers.
    const std::string syntax = toLower(call->funcName);
    if (betweenSyntax(*call) || (call->schema.empty() && syntaxFunctions.count(syntax))) {
        result.found = true;
        result.name = syntax;
        return result;
    }
    CatalogManager::QualifiedName name;
    if (!CatalogManager::parseQualifiedName(call->funcName, name, true) ||
        !name.schema.empty()) return result;
    std::string schema;
    if (!call->schema.empty()) {
        CatalogManager::QualifiedName decoded;
        if (!CatalogManager::parseQualifiedName(call->schema, decoded, true) ||
            !decoded.schema.empty()) return result;
        schema = decoded.name;
    }
    result.name = name.name;
    const auto signatureCallback=registry.find(result.name);
    const bool polymorphicTypeOf=signatureCallback!=registry.end() && signatureCallback->second.target<SqlTypeOfFunction>();
    const bool builtinClock = signatureCallback != registry.end() &&
        signatureCallback->second.target<ContextBuiltin>() && isClockFunction(result.name);
    const bool invalidClockArgs = builtinClock && (!call->args.empty() || !call->namedArgs.empty());
    bool typeOfCandidate=false;
    engine = engine ? engine : &g_engine;
    auto path = schema.empty() ? configuredFunctionNamespaces() : std::vector<std::string>{schema};
    const bool declared = !scalarSignatures(result.name).empty() &&
        !(syntax == "extract" && legacyNativeExtractText(*call)) &&
        ownsScalarSignatures(result.name, signatureCallback == registry.end() ? nullptr : &signatureCallback->second);
    if (declared) {
        // Legacy row-context consumers do not yet own column declarations.
        // Whole-query binding always supplies those declarations and takes
        // the strict path. Runtime coercion uses the row's actual types.
        // Check this before inferring even one argument: an unbound id-5
        // must not become TEXT-minus-integer during structural fingerprinting.
        const bool unbound=std::any_of(call->args.begin(),call->args.end(),
            [](const auto& argument){return hasUnboundScalarInput(argument.get());}) ||
            std::any_of(call->namedArgs.begin(),call->namedArgs.end(),
            [](const auto& argument){return hasUnboundScalarInput(argument.value.get());});
        if(!unbound) {
            const auto sortOrder = result.name == "array_sort" && !call->namedArgs.empty()
                ? arraySortArgumentOrder(*call) : std::nullopt;
            std::vector<std::string> inputs;
            const size_t count = call->args.size() + (sortOrder ? call->namedArgs.size() : 0);
            inputs.reserve(count);
            for (size_t i = 0; i < count; ++i) {
                const auto* argument = scalarArgument(*call, sortOrder ? (*sortOrder)[i] : i);
                inputs.push_back(scalarArgumentType(argument, database, engine, evaluator, inputType));
            }
            if (!path.empty() && path.front() == "pg_catalog") {
                auto builtin = leadingConcreteBuiltin(result.name, inputs, *call);
                if (builtin.found) return builtin;
            }
            if (schema.empty() && onlyBuiltinCandidate(*engine, database, result.name, *call, inputs, path))
                return resolveTypedScalar(result.name, inputs, call, {"pg_catalog"}, engine, database);
            if (schema.empty()) filterFunctionNamespaces(*engine, database, path);
            return resolveTypedScalar(result.name, inputs, call, path, engine, database, sortOrder);
        }
    }
    if (schema.empty()) filterFunctionNamespaces(*engine, database, path);
    // When column types are still unknown a later schema can own an
    // exact overload. Defer selection until the row has actual types.
    if (declared && schema.empty() && !database.empty() && isDeclaredStringTransform(result.name)) {
        auto pending = resolveGenericStoredScalar(result.name, call, path,
            engine, database, evaluator, inputType, signatureCallback->second,
            evaluator.volatility(result.name));
        if (pending.found) return pending;
    }
    const QueryHostSetReturningProvider* provider=nullptr;
    for(const auto& candidateSchema:path) {
        if(candidateSchema=="pg_catalog") {
            const auto callback=registry.find(toLower(result.name));
            const bool internalCallback=callback!=registry.end() && callback->second.target<BoundScalarRoutine>();
            const bool nameSignature = callback==registry.end() || !callback->second.target<SqlNameFunction>() ||
                (call->args.empty() && call->namedArgs.empty());
            const bool typeOfSignature = callback==registry.end() || !callback->second.target<SqlTypeOfFunction>() ||
                (call->args.size()==1 && call->namedArgs.empty());
            if (builtinClock) {
                if (invalidClockArgs) continue; // A later schema can have a real overload.
                if (call->hasOver || call->distinct || call->filter || !call->orderBy.empty() ||
                    !call->aggregateOrderKeys.empty())
                    throw DbError("42809", result.name + " is not an aggregate or window function");
            }
            const bool versionSignature = callback==registry.end() || !callback->second.target<SqlVersionFunction>() ||
                (call->args.empty() && call->namedArgs.empty());
            if(callback!=registry.end() && callback->second.target<SqlVersionFunction>() && versionSignature &&
               (call->hasOver || call->distinct || call->filter || !call->orderBy.empty()))
                throw DbError("42809","version is not an aggregate or window function");
            if(callback!=registry.end() && callback->second.target<SqlTypeOfFunction>() && typeOfSignature &&
               (call->hasOver || call->distinct || call->filter || !call->orderBy.empty()))
                throw DbError("42809","pg_typeof is not an aggregate or window function");
            if(result.name==toLower(result.name) && evaluator.hasFunction(result.name) && !internalCallback && nameSignature && typeOfSignature && versionSignature) {
                // pg_typeof(any) is a polymorphic candidate. A real exact
                // typed routine in a later namespace still wins resolution.
                if(polymorphicTypeOf && schema.empty()) {typeOfCandidate=true;continue;}
                result.found=true;result.schema=candidateSchema;
                if (builtinClock) result.output="timestamptz";
                // Legacy callers can defer input resolution until their typed
                // row exists, but a genuine callback with a fixed declared
                // result must not become TEXT (or inherit a numeric argument's
                // type) inside another call. Never infer/evaluate an unbound
                // argument here, or attach builtin metadata to a stored callee.
                const auto& signatures=scalarSignatures(result.name);
                if(!signatures.empty() && ownsScalarSignatures(result.name,&callback->second) &&
                   std::all_of(signatures.begin(),signatures.end(),
                    [&](const auto& signature){return signature.output==signatures.front().output;}))
                    result.output=signatures.front().output;
                return result;
            }
            provider=queryHostSetReturningProvider(result.name);
            if(provider && provider->fixedSignature && call->args.size()==provider->arity && call->namedArgs.empty()) {
                result.provider=provider;result.schema=candidateSchema;return result;
            }
            if (provider && provider->singleInputType) {
                const auto* input = provider->singleInput(*call);
                if (input && ExprHelper::canonicalResultTypeName(ExprHelper::inferParsedInputType(
                        input, {}, database, engine, &evaluator)) == provider->singleInputType) {
                    result.provider = provider;
                    result.schema = candidateSchema;
                    return result;
                }
            }
            if(provider && provider->kind==QuerySetReturningBinding::Kind::GenerateSeries &&
               provider->acceptsArity(call->args.size()) && call->namedArgs.empty()) {
                std::vector<std::string> inputs;
                for(const auto& argument:call->args)
                    inputs.push_back(ExprHelper::canonicalResultTypeName(ExprHelper::inferParsedInputType(
                        argument.get(),{},database,engine,&evaluator)));
                try {
                    const auto output=provider->resultType(inputs);
                    bool exact=true;
                    for(size_t i=0;i<inputs.size();++i) {
                        const auto expected=i==2 && (output=="timestamp" || output=="timestamptz")
                            ?std::string("interval"):i==3?std::string("text"):output;
                        if(inputs[i]!=expected)exact=false;
                    }
                    // These are concrete builtin overloads, not anyarray.
                    // An identical later namespace cannot replace the first
                    // exact signature. A different exact user overload may
                    // still beat a builtin that requires coercion.
                    if(exact){result.provider=provider;result.schema=candidateSchema;return result;}
                } catch(const DbError& error) {
                    if(error.sqlState()!="42883" && error.sqlState()!="42725")throw;
                    // Keep the candidate for its normal binding diagnostic
                    // if no real exact user signature resolves this call.
                }
            }
            continue;
        }
        if(database.empty())continue;
        for(auto routine:engine->getUDFOverloads(database,result.name,candidateSchema)) {
        if (!routine.expression.empty()) {
            size_t arity = routine.paramNames.size();
            if (arity == 1 && routine.paramNames.front().empty() &&
                (routine.paramTypes.empty() || routine.paramTypes.front().empty())) arity = 0;
            if (call->namedArgs.empty() && call->args.size() == arity) {
                // The registered array SRF has a polymorphic candidate.
                // An actual typed scalar overload is a better exact match
                // even when catalog occurs first. UNKNOWN chooses a string
                // category candidate when present; an array-only unknown
                // remains ambiguous. Never inspect an evaluated datum.
                const auto* polymorphic=queryHostSetReturningProvider(result.name);
                bool matches=true;
                if(schema.empty() && polymorphicTypeOf && call->args.size()==1 && call->namedArgs.empty()) {
                    const auto input=ExprHelper::canonicalResultTypeName(ExprHelper::inferParsedInputType(
                        call->args.front().get(),{},database,engine,&evaluator));
                    const auto declared=routine.paramTypes.empty()?std::string{}:
                        ExprHelper::canonicalResultTypeName(routine.paramTypes.front());
                    if(input=="unknown")throw DbError("42725","function pg_typeof(unknown) is not unique");
                    matches=input==declared;
                }
                if(schema.empty() && polymorphic && !polymorphic->fixedSignature) {
                    for(size_t i=0;i<call->args.size();++i) {
                        const auto type=ExprHelper::canonicalResultTypeName(ExprHelper::inferParsedInputType(
                            call->args[i].get(),{},database,engine,&evaluator));
                        const auto declared=i<routine.paramTypes.size()
                            ?ExprHelper::canonicalResultTypeName(routine.paramTypes[i]):std::string{};
                        const auto* entry=TypeRegistry::instance().findType(declared);
                        const bool unknownString=type=="unknown" && entry && entry->category==TypeCategory::String;
                        if(!unknownString && type!=declared)matches=false;
                    }
                }
                if(matches) {
                    if(!(schema.empty() && (polymorphicTypeOf || polymorphic))) {
                        std::vector<std::string> storedPath;
                        ScalarFunction catalogCallback;
                        char catalogVolatility='i';
                        for(const auto& ns:path) {
                            if(ns!="pg_catalog") {storedPath.push_back(ns);continue;}
                            const auto callback=registry.find(result.name);
                            const bool callable=result.name==toLower(result.name) && callback!=registry.end() &&
                                !callback->second.target<BoundScalarRoutine>();
                            if(!callable || invalidClockArgs)continue;
                            catalogCallback=callback->second;
                            catalogVolatility=evaluator.volatility(result.name);
                            if(!scalarSignatures(result.name).empty() &&
                               ownsScalarSignatures(result.name,&callback->second))
                                storedPath.push_back(ns);
                            else break; // An opaque callback keeps its existing namespace precedence.
                        }
                        auto selected=resolveGenericStoredScalar(result.name,call,storedPath,
                            engine,database,evaluator,inputType,std::move(catalogCallback),catalogVolatility);
                        if (selected.found && selected.stored && schema.empty() &&
                            selected.deferredStoredPath.empty()) {
                            // pg_catalog can supply an exact aggregate/window overload even
                            // though that overload has no scalar callback in the registry.
                            const auto pg = std::find(path.begin(), path.end(), "pg_catalog");
                            const auto stored = std::find(path.begin(), path.end(), selected.schema);
                            if (pg < stored && query_function::exactInput(result.name, selected.inputs))
                                return result;
                            if (pg != path.end() && call->args.size() == 1 && selected.inputs.size() == 1 &&
                                (result.name == "min" || result.name == "max")) {
                                const auto actual = scalarArgumentType(call->args.front().get(), database, engine, evaluator, inputType);
                                const auto& formal = selected.inputs.front();
                                if (actual != formal && query_function::exactInput(result.name, {actual}))
                                    return result;
                                // A concrete enum and a domain over it can both match anyenum's
                                // input. Without an exact stored signature neither candidate wins.
                                if (actual != formal && actual.find("\".\"") != std::string::npos &&
                                    formal.find("\".\"") != std::string::npos) {
                                    const auto domain = engine->resolveDomainAncestry(database, formal);
                                    if (!domain.name.empty() && scalarSignatureInputType(ExprHelper::declaredTypeInput(
                                            domain.baseType, database, engine)) == actual) {
                                        const auto catalog = engine->catalogService().metadataSnapshot(database, false);
                                        const auto oid = resolveDeclaredTypeName(actual, &catalog, currentSession()).typeOid;
                                        for (const auto& row : catalog.types)
                                            if (row.oid == oid && row.typtype == 'e')
                                                throw DbError("42725", "function " + result.name + " is not unique");
                                    }
                                }
                            }
                        }
                        if (selected.stored && selected.deferredStoredPath.empty() &&
                            (call->distinct || call->filter || call->hasOver ||
                             !call->orderBy.empty() || !call->aggregateOrderKeys.empty()))
                            throw DbError("42809", result.name + " is not an aggregate or window function");
                        if(selected.found)return selected;
                        continue; // A later real catalog callback may still own the call.
                    }
                    result.routine=std::move(routine);result.schema=candidateSchema;
                    result.found = result.stored = true;return result;
                }
            }
        }
        }
    }
    if (invalidClockArgs && (schema.empty() || schema == "pg_catalog"))
        throw DbError("42883", "function does not exist: " + result.name);
    if(typeOfCandidate){result.found=true;result.schema="pg_catalog";return result;}
    result.provider=provider;
    // SUM/AVG's existing evaluator diagnostic concerns aggregate overload
    // resolution, not a missing scalar callback. Keep it at preparation so
    // an unused COALESCE/CASE arm still fails without evaluating any routine.
    // Quoted mixed-case names and explicit non-catalog schemas are distinct.
    if ((schema.empty() || schema == "pg_catalog") &&
        (result.name == "sum" || result.name == "avg") &&
        call->namedArgs.empty() && call->args.size() == 1) {
        const auto* literal = dynamic_cast<const LiteralExpr*>(call->args.front().get());
        if (literal && literal->typeName.empty() &&
            (isQuotedString(literal->value) || toLower(literal->value) == "null"))
            throw DbError("42725", "function " + result.name + "(unknown) is not unique");
    }
    return result;
}
} // namespace

bool ExprEvaluator::hasScalarFunction(const FunctionCallExpr* call,
                                      StorageEngine* engine) const {
    if (identity_value_detail::bound(call)) { identity_value_detail::validate(*call); return true; }
    if(call && call->sqlValue!=FunctionCallExpr::SqlValue::None) {
        sql_value_detail::validate(*call);return true;
    }
    return resolveScalarFunction(*this, call, currentDB_, engine,functionRegistry()).found;
}

const QueryHostSetReturningProvider* ExprEvaluator::queryHostSetReturningRole(
    const FunctionCallExpr* call,StorageEngine* engine) const {
    if (identity_value_detail::bound(call)) { identity_value_detail::validate(*call); return nullptr; }
    if(call && call->sqlValue!=FunctionCallExpr::SqlValue::None)return nullptr;
    return resolveScalarFunction(*this,call,currentDB_,engine,functionRegistry()).provider;
}

char ExprEvaluator::scalarFunctionVolatility(const FunctionCallExpr* call,
                                             StorageEngine* engine) const {
    if (identity_value_detail::bound(call)) { identity_value_detail::validate(*call); return 'v'; }
    if(call && call->sqlValue!=FunctionCallExpr::SqlValue::None) {
        sql_value_detail::validate(*call);return 's';
    }
    const auto resolved = resolveScalarFunction(*this, call, currentDB_, engine,functionRegistry());
    if (!resolved.found)
        throw DbError("42883", "function does not exist: " +
            (call ? call->funcName : std::string{}));
    if (resolved.stored) return resolved.routine.provolatile;
    if (resolved.declaredVolatility) return resolved.declaredVolatility;
    // Syntax wrappers have no callback of their own; their volatility is
    // entirely that of their operand expressions, analyzed by the caller.
    return hasFunction(resolved.name) ? volatility(resolved.name) : 'i';
}

namespace {
using ScalarRegistry = expr_registry_detail::BuiltinRegistryView<ScalarFunction>;

std::string scalarResultType(const ResolvedScalarFunction& resolved, const ScalarRegistry& registry) {
    const auto outputDeclaration = [](const StorageEngine::UDFInfo& routine) {
        return routine.returnTypeOid == pg_lsn::oid ? std::string("pg_catalog.pg_lsn")
            : ExprHelper::canonicalResultTypeName(routine.returnType);
    };
    if (resolved.stored) return outputDeclaration(resolved.routine);
    if(!resolved.output.empty())return resolved.output;
    const auto callback = registry.find(toLower(resolved.name));
    if (callback != registry.end()) {
        if(callback->second.target<SqlNameFunction>())return "name";
        if(callback->second.target<SqlTypeOfFunction>())return "regtype";
        if(callback->second.target<SqlVersionFunction>())return "text";
        if(callback->second.target<DeclaredStringToArrayScalarFunction>())return "text[]";
        if(callback->second.target<DeclaredJustifyScalarFunction>())return "interval";
        if(callback->second.target<DeclaredJsonArrayLengthScalarFunction>())return "integer";
        if(callback->second.target<DeclaredTsVectorScalarFunction>())return "tsvector";
        if (const auto* bound = callback->second.target<BoundScalarRoutine>())
            return bound->resolved.catalogText() ? bound->resolved.output : outputDeclaration(bound->resolved.routine);
    }
    return {};
}

std::string scalarIdentity(ResolvedScalarFunction resolved, const FunctionCallExpr* call,
                           StorageEngine* engine, std::string database, const ScalarRegistry& registry) {
    engine = engine ? engine : &g_engine;
    bool opaqueResultDomain=false;
    if (!resolved.stored) {
        const auto callback = registry.find(toLower(resolved.name));
        if (callback != registry.end()) {
            if (const auto* bound = callback->second.target<BoundScalarRoutine>()) {
                resolved = bound->resolved;
                database = bound->database;
                engine = bound->engine;
            } else if((isClockFunction(resolved.name) && !callback->second.target<ContextBuiltin>()) ||
                      (isCoreOverloadedScalarName(resolved.name) &&
                       !callback->second.target<DeclaredCoreScalarFunction>()) ||
                      (isFixedFloat8ScalarName(resolved.name) &&
                       !callback->second.target<DeclaredFloat8ScalarFunction>()) ||
                      ((isIntegralRoundingScalarName(resolved.name) ||
                        (resolved.name=="round" && call->args.size()==1)) &&
                       !callback->second.target<IntegralRoundingScalarFunction>()) ||
                      (resolved.name=="mod" &&
                       !callback->second.target<ModResultScalarFunction>()) ||
                      (isStringLengthScalarName(resolved.name) &&
                       !callback->second.target<DeclaredStringLengthScalarFunction>()) ||
                      (isCharacterCodeScalarName(resolved.name) &&
                       !callback->second.target<DeclaredCharacterCodeScalarFunction>()) ||
                      (resolved.name=="starts_with" &&
                       !callback->second.target<DeclaredStartsWithScalarFunction>()) ||
                      (resolved.name=="strpos" &&
                       !callback->second.target<DeclaredStrposScalarFunction>()) ||
                      ((resolved.name=="to_tsvector" || resolved.name=="setweight") &&
                       !callback->second.target<DeclaredTsVectorScalarFunction>()) ||
                      ((resolved.name=="json_array_length" || resolved.name=="jsonb_array_length") &&
                       !callback->second.target<DeclaredJsonArrayLengthScalarFunction>()) ||
                      (isTrimScalarName(resolved.name) &&
                       !callback->second.target<DeclaredTrimScalarFunction>()) ||
                      (isJustifyScalarName(resolved.name) &&
                       !callback->second.target<DeclaredJustifyScalarFunction>()) ||
                      (resolved.name=="string_to_array" &&
                       !callback->second.target<DeclaredStringToArrayScalarFunction>()) ||
                      (resolved.name=="width_bucket" &&
                       !callback->second.target<DeclaredWidthBucketScalarFunction>()) ||
                      (array_push_type_detail::combinesArrays(resolved.name) &&
                       !ownsScalarSignatures(resolved.name, &callback->second)) ||
                      (isArraySearchScalarName(resolved.name) &&
                       !callback->second.target<DeclaredArraySearchScalarFunction>()) ||
                      (resolved.name=="array_fill" &&
                       !callback->second.target<DeclaredArrayFillScalarFunction>()) ||
                      (resolved.name=="array_sort" &&
                       !callback->second.target<DeclaredArraySortScalarFunction>()))
                opaqueResultDomain=true;
        }
    }
    const auto field = [](const std::string& value) {
        return std::to_string(value.size()) + ":" + value;
    };
    std::string key = resolved.stored ? "stored" : opaqueResultDomain ? "native" : "builtin";
    key += field(std::to_string(reinterpret_cast<uintptr_t>(engine)));
    key += field(database) + field(resolved.schema) + field(resolved.name);
    key += field(std::to_string(call->args.size())) + field(std::to_string(call->namedArgs.size()));
    if (resolved.catalogText())
        key += field(resolved.typeCoercion ? "cast" : "function") + field(resolved.inputs.front());
    if (resolved.stored) {
        for (const auto& type : resolved.routine.paramTypes)
            key += field(ExprHelper::canonicalResultTypeName(type));
        key += field(ExprHelper::canonicalResultTypeName(resolved.routine.returnType));
    }
    return key;
}

} // namespace

std::optional<ExprEvaluator::ScalarDeclaration> ExprEvaluator::scalarDeclaration(
        const FunctionCallExpr* call, StorageEngine* engine, const ScalarInputType& inputType) const {
    if (identity_value_detail::bound(call) || (call && call->sqlValue != FunctionCallExpr::SqlValue::None))
        return ScalarDeclaration{scalarFunctionResultType(call, engine), scalarFunctionIdentity(call, engine)};
    const auto registry = functionRegistry();
    auto resolved = resolveScalarFunction(*this, call, currentDB_, engine, registry, inputType);
    if (!resolved.found) return std::nullopt;
    auto type = scalarResultType(resolved, registry);
    return ScalarDeclaration{std::move(type), scalarIdentity(std::move(resolved), call, engine, currentDB_, registry)};
}

std::string ExprEvaluator::scalarFunctionResultType(const FunctionCallExpr* call,
                                                   StorageEngine* engine) const {
    if (identity_value_detail::bound(call)) { identity_value_detail::validate(*call); return "bigint"; }
    if(call && call->sqlValue!=FunctionCallExpr::SqlValue::None) {
        sql_value_detail::validate(*call);return sql_value_detail::type(call->sqlValue);
    }
    const auto resolved = resolveScalarFunction(*this, call, currentDB_, engine,functionRegistry());
    if (!resolved.found)
        throw DbError("42883", "function does not exist: " +
            (call ? call->funcName : std::string{}));
    return scalarResultType(resolved, functionRegistry());
}

std::string ExprEvaluator::scalarFunctionIdentity(const FunctionCallExpr* call,
                                                 StorageEngine* engine) const {
    if (identity_value_detail::bound(call)) {
        identity_value_detail::validate(*call);
        return "identity-value:" + currentDB_ + ":" + std::to_string(call->identitySequenceOid);
    }
    if(call && call->sqlValue!=FunctionCallExpr::SqlValue::None) {
        sql_value_detail::validate(*call);
        return "sql-value:"+call->funcName+":"+(call->sqlValuePrecision?std::to_string(*call->sqlValuePrecision):"default");
    }
    auto resolved = resolveScalarFunction(*this, call, currentDB_, engine,functionRegistry());
    if (!resolved.found)
        throw DbError("42883", "function does not exist: " +
            (call ? call->funcName : std::string{}));
    return scalarIdentity(std::move(resolved), call, engine, currentDB_, functionRegistry());
}

std::string ExprEvaluator::strictStringResultType(const FunctionCallExpr* call,
                                                  StorageEngine* engine) const {
    CatalogManager::QualifiedName name;
    if (!call || !CatalogManager::parseQualifiedName(call->funcName, name, true) ||
        !isDeclaredStringTransform(name.name) || !call->namedArgs.empty() || call->setReturning ||
        call->hasOver || call->distinct ||
        call->filter || !call->orderBy.empty() || !call->aggregateOrderKeys.empty()) return {};

    const auto registry = functionRegistry();
    const auto resolved = resolveScalarFunction(*this, call, currentDB_, engine, registry);
    if (!resolved.found) return {};
    if (resolved.stored) {
        return resolved.routine.strict &&
            ExprHelper::canonicalResultTypeName(resolved.routine.returnType) == "text"
            ? "text" : std::string{};
    }
    const auto callback = registry.find(resolved.name);
    if (resolved.schema != "pg_catalog" || callback == registry.end() ||
        !ownsScalarSignatures(resolved.name, &callback->second)) return {};
    return resolved.output;
}

void ExprEvaluator::bindScalarFunctions(Expr* expression, StorageEngine* engine) {
    engine = engine ? engine : &g_engine;
    sqlValueEngine_=engine;
    std::function<void(Expr*)> visit = [&](Expr* node) {
        if (!node) return;
        if (auto* function = dynamic_cast<FunctionCallExpr*>(node)) {
            if (identity_value_detail::bound(function)) {
                identity_value_detail::validate(*function); return;
            }
            if(function->sqlValue!=FunctionCallExpr::SqlValue::None) {
                sql_value_detail::validate(*function);return;
            }
            if (function->schema.empty() && toLower(function->funcName) == "exists" &&
                function->args.size() == 1 && function->args.front()->preparedSubquery)
                return; // SQL grammar owns this child; never register a routine callback.
            auto resolved = resolveScalarFunction(*this, function, currentDB_, engine,functionRegistry());
            if (!resolved.found && !function->setReturning)
                throw DbError("42883", "function does not exist: " + function->funcName);
            if (resolved.name == "array_sort" && resolved.polymorphic && !function->namedArgs.empty()) {
                const auto order = arraySortArgumentOrder(*function);
                if (!order) throw DbError("42883", "function does not exist: array_sort");
                auto positional = std::move(function->args);
                for (size_t i = 0; i < resolved.inputs.size(); ++i) {
                    const auto index = (*order)[i];
                    function->args.push_back(index < positional.size()
                        ? std::move(positional[index])
                        : std::move(function->namedArgs[index - positional.size()].value));
                }
                function->namedArgs.clear();
            }
            for(size_t i=0;i<resolved.inputs.size();++i) {
                const auto input=scalarArgumentType(function->args[i].get(), currentDB_, engine, *this);
                if(input==resolved.inputs[i])continue;
                // CIDR and domains over these address types retain every bit
                // needed by network_show. Avoid a second parse and render.
                if (resolved.catalogText() && !resolved.typeCoercion && resolved.inputs[i] == "inet") continue;
                if (auto* literal = dynamic_cast<LiteralExpr*>(function->args[i].get());
                    input == "unknown" && resolved.takesTextLiteral(i, literal)) {
                    // Retain the quoted spelling, source location and collation.
                    // evalLiteral unquotes a primitive exactly once.
                    literal->typeName = "text";
                    literal->analyzedPrimitiveConstant = true;
                    continue;
                }
                auto target = resolved.inputs[i];
                if (resolved.takesBuiltinWalPosition(i)) {
                    if (auto* literal = dynamic_cast<LiteralExpr*>(function->args[i].get());
                        input == "unknown" && literal && literal->typeName.empty() &&
                        !literal->preparedSubquery && !literal->arraySubquery) {
                        const auto value = castPgLsn(eval(literal, RowContext{}), input);
                        literal->typeName = value.typeName;
                        literal->analyzedPrimitiveConstant = true;
                        if (!value.isNull) literal->value = value.value;
                        continue;
                    }
                    target = "pg_catalog.pg_lsn";
                }
                auto cast=std::make_unique<CastExpr>();cast->typeName=std::move(target);cast->implicit=!resolved.typeCoercion;
                cast->operand=std::move(function->args[i]);function->args[i]=std::move(cast);
            }
            if (!resolved.stored && !resolved.typeCoercion && resolved.schema == "pg_catalog" &&
                !resolved.inputs.empty() && resolved.inputs.front() == "regclass" &&
                (resolved.name == "nextval" || resolved.name == "currval" || resolved.name == "setval")) {
                std::string key = "__dbms_bound_sequence_" + std::to_string(functionRegistry().size());
                while (hasFunction(key)) key += '_';
                registerFunction(key, BoundSequenceFunction{function, resolved.name,
                    std::move(resolved.inputs), std::move(resolved.sequenceLiteral)}, 'v');
                function->funcName = std::move(key);
            } else if ((resolved.name == "date_bin" || resolved.name == "date_trunc") && !resolved.stored) {
                const auto callback = functionRegistry().find(resolved.name);
                if (callback != functionRegistry().end() &&
                    callback->second.target<DeclaredCoreScalarFunction>()) {
                    // This exact runtime site already has a proven builtin
                    // declaration and the selected implicit coercions.
                    std::string key = "__dbms_bound_temporal_" + std::to_string(functionRegistry().size());
                    while (hasFunction(key)) key += '_';
                    registerFunction(key, BoundTemporalScalarFunction{function, resolved.name, resolved.inputs, callback->second},
                                     resolved.declaredVolatility ? resolved.declaredVolatility : volatility(resolved.name));
                    function->funcName = std::move(key);
                }
            } else if (resolved.stored || resolved.catalogText()) {
                if (function->hasOver || function->distinct || function->filter ||
                    !function->orderBy.empty())
                    throw DbError("42809", "scalar routine used as an aggregate or window function");
                std::string key = "__dbms_bound_routine_" + std::to_string(functionRegistry().size());
                while (hasFunction(key)) key += '_';
                // A legacy column can delay overload resolution until a row
                // arrives. Its fallback still needs this evaluator's database.
                if (resolved.deferredCatalogCallback.target<ContextBuiltin>())
                    resolved.deferredCatalogCallback = [this, name=resolved.name](const std::vector<ExprValue>& args) {
                        return evalContextBuiltin(name, args);
                    };
                registerFunction(key, BoundScalarRoutine{engine, currentDB_, resolved,function},
                                 resolved.stored ? resolved.routine.provolatile : volatility("text"));
                function->funcName = key;
            } else if(!function->setReturning && !betweenSyntax(*function)) {
                function->funcName = resolved.name;
            }
            if(!function->setReturning)function->schema.clear();
            for (auto& arg : function->args) visit(arg.get());
            for (auto& arg : function->namedArgs) visit(arg.value.get());
            visit(function->filter.get());
            for (auto& item : function->over.partitionBy) visit(item.get());
            for (auto& item : function->over.orderBy) visit(item.first.get());
            visit(function->over.frameStart.get());
            visit(function->over.frameEnd.get());
        } else if (auto* unary = dynamic_cast<UnaryOpExpr*>(node)) {
            visit(unary->operand.get());
        } else if (auto* binary = dynamic_cast<BinaryOpExpr*>(node)) {
            visit(binary->left.get());
            if (binary->op != "::") visit(binary->right.get());
        } else if (auto* quantified = dynamic_cast<QuantifiedComparisonExpr*>(node)) {
            visit(quantified->left.get()); visit(quantified->right.get());
        } else if (auto* cast = dynamic_cast<CastExpr*>(node)) {
            visit(cast->operand.get());
        } else if (auto* conditional = dynamic_cast<CaseExpr*>(node)) {
            visit(conditional->switchExpr.get());
            for (auto& arm : conditional->whenClauses) {
                visit(arm.first.get()); visit(arm.second.get());
            }
            visit(conditional->elseExpr.get());
        } else if (auto* array = dynamic_cast<ArrayExpr*>(node)) {
            for (auto& item : array->elements) visit(item.get());
        } else if (auto* row = dynamic_cast<RowExpr*>(node)) {
            for (auto& item : row->elements) visit(item.get());
        }
        // Subquery expressions have an independent query namespace and are
        // prepared by the query host, never evaluated as scalar AST nodes.
    };
    visit(expression);
}

ExprValue ExprEvaluator::evalSqlValue(const FunctionCallExpr* e,const RowContext& ctx) const {
    sql_value_detail::validate(*e);
    const auto kind=e->sqlValue;
    const auto declared=sql_value_detail::type(kind);
    if(const auto supplied=ctx.sqlValue(kind)) {
        if(ExprHelper::canonicalResultTypeName(supplied->typeName)!=declared)
            throw DbError("42804","SQL value context changed its declared type");
        return *supplied;
    }
    auto* session=currentSession();
    const auto nameValue=[](const std::string& name) { return ExprValue("name",name,name.empty()); };
    switch(kind) {
    case sql_value_detail::Kind::CurrentUser:
    case sql_value_detail::Kind::CurrentRole:
        return nameValue(session?(session->currentRole.empty()?session->username:session->currentRole):std::string());
    case sql_value_detail::Kind::SessionUser:
        return nameValue(session?(session->originalRole.empty()?session->username:session->originalRole):std::string());
    case sql_value_detail::Kind::CurrentCatalog:
        return nameValue(currentDB_.empty() && session?session->currentDB:currentDB_);
    case sql_value_detail::Kind::CurrentSchema: {
        std::vector<std::string> path;std::string canonical;
        if(!session || !parseSessionSearchPath(session->searchPath,path,canonical))path={"public"};
        auto* engine=sqlValueEngine_?sqlValueEngine_:&g_engine;
        const auto database=currentDB_.empty() && session?session->currentDB:currentDB_;
        std::optional<std::vector<PgNamespaceRow>> namespaces;
        for(const auto& entry:path) {
            auto name=expandSessionSearchPathEntry(entry,session?session->username:std::string{});
            if(name=="pg_temp") {
                if (!session || database.empty() || session->currentDB != database) continue;
                if (!session->tempNamespaceCreated) {
                    // Keep the catalog write under the same owner as CREATE
                    // TABLE. Only the new namespace needs an undo action;
                    // startup already retires abandoned temporary namespaces.
                    DdlTransaction transaction(*engine, database, session);
                    if (!transaction.begin() || !engine->beginCreateTableUndo(database))
                        throw DbError("58030", "could not start temporary schema initialization");
                    auto& catalog = engine->catalogService().get(database);
                    if (!catalog.getTempNamespace(session->pid)) {
                        const auto created = std::make_shared<Oid>(INVALID_OID);
                        engine->registerDdlUndo([engine, database, pid = session->pid, created]() {
                            auto& current = engine->catalogService().get(database);
                            const auto entry = current.getTempNamespace(pid);
                            if (entry && (entry->oid != *created || !current.dropNamespace(entry->oid)))
                                return false;
                            return current.persistAll();
                        });
                        *created = catalog.createTempNamespace(session->pid);
                        if (!*created || (!catalog.persistNamespaces() && !catalog.persistAll()))
                            throw DbError("58030", "could not publish temporary schema");
                    }
                    engine->noteTemporaryObjectAccess(database);
                    if (!transaction.commit())
                        throw DbError("58030", "could not commit temporary schema initialization");
                    session->tempNamespaceCreated = true;
                }
                return nameValue(sessionTempSchemaName(*session));
            }
            if(name=="pg_catalog")return nameValue(name);
            if (!namespaces) {
                namespaces = database.empty() ? std::vector<PgNamespaceRow>{}
                    : engine->catalogService().namespaceSnapshot(database);
            }
            const bool present=std::any_of(namespaces->begin(),namespaces->end(),
                [&](const auto& ns){return ns.nspname==name;});
            const bool stored=!name.empty() && name.size()<MAX_TABLE_NAME_LEN && name!="." && name!=".." &&
                name.find('/')==std::string::npos && name.find('\\')==std::string::npos && name.find('\0')==std::string::npos;
            if(present || (stored && !database.empty() && engine->databaseExists(database) &&
                std::filesystem::exists(engine->dbPath(database)/(".schema_"+name))))return nameValue(name);
        }
        return nameValue("");
    }
    default:break;
    }
    return sqlClockValue(kind, stableClock_, "now", e->sqlValuePrecision.value_or(6));
}

// Bound statement inputs can be constants. A NULL read from a row, a routine
// result, or a metadata placeholder never removes demand for another argument.
static bool nullStatementInput(const Expr* expression, const RowContext& ctx,
                               bool allowCatalogTextAndBool = false) {
    if (!expression || expression->preparedSubquery) return false;
    if (between_input_detail::nullConstant(expression)) return true;
    if (const auto* parameter = dynamic_cast<const ParameterExpr*>(expression))
        return parameter->origin == ParameterOrigin::StatementInput && ctx.parameter(parameter->slot).isNull;
    const auto allowedCast = [allowCatalogTextAndBool](const std::string& type) {
        if (between_input_detail::primitiveType(type)) return true;
        CatalogManager::QualifiedName name;
        return allowCatalogTextAndBool && CatalogManager::parseQualifiedName(type, name, true) &&
               name.schema == "pg_catalog" && (name.name == "text" || name.name == "bool");
    };
    if (const auto* cast = dynamic_cast<const CastExpr*>(expression))
        return cast->typeMods.empty() && allowedCast(cast->typeName) &&
               nullStatementInput(cast->operand.get(), ctx, allowCatalogTextAndBool);
    if (const auto* cast = dynamic_cast<const BinaryOpExpr*>(expression); cast && cast->op == "::") {
        const auto* target = dynamic_cast<const LiteralExpr*>(cast->right.get());
        return target && allowedCast(target->value) &&
               nullStatementInput(cast->left.get(), ctx, allowCatalogTextAndBool);
    }
    return false;
}

static ExprValue evaluateTextSubstring(const std::vector<ExprValue>& args);

ExprValue ExprEvaluator::evalFunctionCall(const FunctionCallExpr* e, const RowContext& ctx,
                                         bool* countedFill) const {
    if (!e) return ExprValue{};
    if (identity_value_detail::bound(e)) {
        identity_value_detail::validate(*e);
        auto* owner = sqlValueEngine_ ? sqlValueEngine_ : &g_engine;
        return ExprValue("bigint", std::to_string(owner->nextIdentityValue(currentDB_, e->identitySequenceOid)));
    }
    if(e->sqlValue!=FunctionCallExpr::SqlValue::None)return evalSqlValue(e,ctx);
    if(e->setReturning)throw DbError("0A000","set-returning routine requires its query-host receiver");
    std::string name = toLower(e->funcName);
    // Raw evaluation can bypass the binder. Quoted catalog identifiers
    // must resolve with their exact case, just as in resolveScalarFunction.
    if (!name.empty() && name.front() == '"' &&
        (e->schema.empty() || e->schema == "pg_catalog" || e->schema == "\"pg_catalog\"")) {
        CatalogManager::QualifiedName identifier;
        if (CatalogManager::parseQualifiedName(e->funcName, identifier, true) &&
            identifier.schema.empty() && (isTrimScalarName(identifier.name) ||
                array_push_type_detail::combinesArrays(identifier.name)))
            name = identifier.name;
    }
    const auto callback=functionRegistry().find(name);
    if (callback != functionRegistry().end() && !name.empty() && name.front() == '_') {
        const auto* bound = callback->second.target<BoundScalarRoutine>();
        if (bound && bound->site == e && bound->resolved.catalogText() && e->args.size() == 1)
            return bound->textResult(eval(e->args.front().get(), ctx));
        if (const auto* sequence = callback->second.target<BoundSequenceFunction>();
            sequence && sequence->site == e && e->args.size() == sequence->inputs.size()) {
            std::vector<ExprValue> values;
            values.reserve(e->args.size());
            if (sequence->literal) values.push_back(*sequence->literal);
            for (size_t i = values.size(); i < e->args.size(); ++i)
                values.push_back(eval(e->args[i].get(), ctx));
            const auto live = functionRegistry().find(sequence->name);
            if (live == functionRegistry().end())
                throw DbError("42883", "function does not exist: " + sequence->name);
            if (!live->second.target<ContextBuiltin>()) return live->second(values);
            for (size_t i = 0; i < values.size(); ++i) {
                const auto& target = sequence->inputs[i];
                if (values[i].typeName != target && scalarSignatureInputType(values[i].typeName) != target)
                    values[i] = evalCast(nullptr, ctx, values[i], target);
            }
            return evalContextBuiltin(sequence->name, values);
        }
        if (const auto* temporal = callback->second.target<BoundTemporalScalarFunction>();
            temporal && temporal->site == e && e->args.size() == temporal->inputs.size()) {
            std::vector<ExprValue> values;
            values.reserve(e->args.size());
            for (const auto& argument : e->args) values.push_back(eval(argument.get(), ctx));
            // As with other scalar callbacks, a native replacement installed
            // during argument evaluation keeps its own call semantics.
            const auto live = functionRegistry().find(temporal->name);
            if (live == functionRegistry().end())
                throw DbError("42883", "function does not exist: " + temporal->name);
            if (!live->second.target<DeclaredCoreScalarFunction>())
                return live->second(values);
            for (size_t i = 0; i < values.size(); ++i) {
                const auto& target = temporal->inputs[i];
                if (values[i].typeName != target &&
                    scalarSignatureInputType(values[i].typeName) != target)
                    values[i] = evalCast(nullptr, ctx, values[i], target);
            }
            return live->second(values);
        }
    }
    if (namespaceColumnReader_ && name == "pg_is_other_temp_schema" &&
        callback != functionRegistry().end() && callback->second.target<SqlTemporarySchemaFunction>() &&
        e->resolvedResultType == "boolean" && e->args.size() == 1 && e->namedArgs.empty() &&
        !e->hasOver && !e->distinct && !e->filter && e->orderBy.empty() && e->aggregateOrderKeys.empty()) {
        // The checked catalog column is already an OID and has no runtime
        // coercion or side effects. The stored-routine and generic paths
        // still perform their usual argument and signature checks.
        if (const auto catalogName = namespaceColumnReader_(e->args.front().get(), ctx))
            return SqlTemporarySchemaFunction::classifyOther(*catalogName, currentDB_);
    }
    if(callback!=functionRegistry().end() && callback->second.target<SqlSerialSequenceFunction>()) {
        if(e->args.size()!=2 || !e->namedArgs.empty())
            throw DbError("42883", "function pg_get_serial_sequence does not exist for these arguments");
        if(e->hasOver || e->distinct || e->filter || !e->orderBy.empty())
            throw DbError("42809", "pg_get_serial_sequence is not an aggregate or window function");
        const auto table=eval(e->args[0].get(),ctx), column=eval(e->args[1].get(),ctx);
        if(table.isNull || column.isNull)return ExprValue("text", "", true);
        auto* owner=sqlValueEngine_?sqlValueEngine_:&g_engine;
        const auto sequence=owner->serialSequenceName(currentDB_,table.value,column.value);
        return ExprValue("text", sequence.value_or(""), !sequence);
    }
    if(callback!=functionRegistry().end() && callback->second.target<SqlTypeOfFunction>()) {
        if(e->args.size()!=1 || !e->namedArgs.empty())
            throw DbError("42883","function pg_typeof does not exist for these arguments");
        if(e->hasOver || e->distinct || e->filter || !e->orderBy.empty())
            throw DbError("42809","pg_typeof is not an aggregate or window function");
        auto* owner=sqlValueEngine_?sqlValueEngine_:&g_engine;
        const auto catalog=regtype_detail::metadata(*owner,currentDB_);
        Oid oid=0;
        const auto* argument = e->args.front().get();
        if (const auto* column = dynamic_cast<const ColumnRefExpr*>(argument); column && column->binding)
            oid = column->binding->typeOid;
        else if (const auto* conditional = dynamic_cast<const CaseExpr*>(argument); conditional && conditional->commonResultMetadata)
            oid = conditional->commonResultMetadata->actualOid;
        else if (const auto* call = dynamic_cast<const FunctionCallExpr*>(argument); call && call->commonResultMetadata)
            oid = call->commonResultMetadata->actualOid;
        if (!oid) {
            const auto type = arrayExpressionType(argument,ctx,currentDB_,this,true,owner);
            oid = resolveDeclaredTypeName(type == "pg_lsn" ? "pg_catalog.pg_lsn" : type,
                                          &catalog,currentSession()).typeOid;
        }
        // Non-strict does not mean unevaluated: preserve argument effects and
        // errors, including for a NULL result or an otherwise unused datum.
        (void)eval(e->args.front().get(),ctx);
        ExprValue result("regtype",regtype_detail::output(oid,catalog,currentSession()));
        result.objectOid=oid;
        return result;
    }
    if (e->schema.empty() && name == "exists" && e->args.size() == 1 &&
        e->args.front()->preparedSubquery) {
        if (!scalarSubqueryExecutor_)
            throw DbError("0A000", "prepared EXISTS requires a query execution context");
        // Send the real EXISTS consumer, not its multirow argument through
        // scalar evaluation/cardinality or the legacy text-table parser.
        return scalarSubqueryExecutor_(e, ctx);
    }
    if (name == "coalesce" && e->commonResultMetadata && e->commonResultMetadata->kind == DatumKind::Scalar) {
        // Binding has checked the common type and inserted any conversions.
        // A NULL produced by an outer join is valid even for a NOT NULL domain.
        const auto finish = [&](ExprValue value) {
            value.typeName = e->resolvedResultType;
            if (!e->commonResultMetadata->enumType)
                applyResultCollation(value, resolvedExplicitResultCollation(e));
            return value;
        };
        for (const auto& argument : e->args) {
            auto value = eval(argument.get(), ctx);
            if (!value.isNull) return finish(std::move(value));
        }
        return finish(ExprValue(e->resolvedResultType, "", true));
    }
    // Fixed-result builtins can use the bound declaration during row
    // evaluation. Catalog callbacks still read the requested objects when
    // invoked. Stored routines and native replacements own their own types.
    bool useBoundResult = false;
    if (!e->resolvedResultType.empty() && e->resolvedResultType != "unknown" &&
        !common_type_detail::array(e->resolvedResultType) && callback != functionRegistry().end()) {
        const auto* substring = callback->second.target<decltype(&evaluateTextSubstring)>();
        const bool catalogText = e->schema.empty() &&
            (name == "format_type" || name == "pg_get_expr" ||
             name == "pg_get_constraintdef" || name == "pg_get_indexdef");
        useBoundResult = (substring && *substring == &evaluateTextSubstring) ||
            (e->resolvedResultType == "integer" && callback->second.target<ArrayCardinalityFunction>()) ||
            ((isDeclaredStringTransform(name) || name == "starts_with" || name == "strpos" || catalogText) &&
             ownsScalarSignatures(name, &callback->second));
    }
    // Polymorphic and unbound calls still infer the type before any argument
    // runs. A brace-looking text value cannot supply an array declaration.
    const auto declaredResult = useBoundResult ? e->resolvedResultType
        : arrayExpressionType(e, ctx, currentDB_, this);
    std::optional<std::string> combinationElement;
    if (array_push_type_detail::combinesArrays(name) && callback != functionRegistry().end() &&
        ownsScalarSignatures(name, &callback->second)) {
        if (e->args.size() != 2 || !e->namedArgs.empty())
            throw DbError("42883", "function does not exist: " + name);
        combinationElement = array_push_type_detail::commonElement(name,
            arrayExpressionType(e->args[0].get(),ctx,currentDB_,this,true),
            arrayExpressionType(e->args[1].get(),ctx,currentDB_,this,true));
    }
    // The chosen datum must have the query's declared common type, not the
    // narrower type of the selected arm. Reuse the real implicit cast path
    // with a runtime cell: this preserves NULL/physical metadata and avoids
    // explicit CHAR(1)/BIT(1) defaults. No other arm is evaluated here.
    const auto commonResultValue = [&](ExprValue value) {
        // Only a real bound declaration owns the common result conversion.
        // Legacy scalar/native hosts infer display hints too, but those are
        // not permission to cast an otherwise unbound short-circuit result.
        if (e->resolvedResultType.empty()) return value;
        const auto target=ExprHelper::canonicalResultTypeName(e->resolvedResultType);
        if (target.empty() || target=="unknown" ||
            ExprHelper::canonicalResultTypeName(value.typeName)==target) return value;
        CastExpr cast;cast.typeName=e->resolvedResultType;cast.implicit=true;
        auto input=std::make_unique<ParameterExpr>();input->slot=0;
        input->declaredType=value.typeName;input->origin=ParameterOrigin::RuntimeCell;
        cast.operand=std::move(input);
        RowContext castRow;castRow.setParameters({std::move(value)});
        return evalCast(&cast,castRow);
    };

    // COALESCE is syntax-like in SQL: stop as soon as the first non-NULL
    // argument is found, so unused arguments are never evaluated.
    if (name == "coalesce") {
        const auto resultCollation = resolvedExplicitResultCollation(e);
        const auto target=common_type_detail::canonical(declaredResult);
        const bool legacyAddressTarget=e->resolvedResultType.empty() &&
            (target=="macaddr" || target=="macaddr8" || target=="inet" || target=="cidr");
        // Legacy scalar SELECT hosts do not always run query transformation.
        // Validate only genuine UNKNOWN string constants, including unused
        // peers; parameters, functions and prepared children stay lazy.
        if (target=="inet" || target=="cidr")
            for (const auto& argument : e->args)
                network_input_detail::validateUnknownInput(argument.get(),target);
        for (const auto& argument : e->args) {
            ExprValue value = eval(argument.get(), ctx);
            if (!value.isNull) {
                value=commonResultValue(std::move(value));
                // A bare SQL string takes the common TEXT declaration. Keep
                // explicitly typed and callback-owned values untouched.
                if (target == "text" && e->resolvedResultType.empty()) {
                    const auto* literal = dynamic_cast<const LiteralExpr*>(argument.get());
                    if (literal && literal->typeName.empty() && isQuotedString(literal->value))
                        value.typeName = "text";
                }
                applyResultCollation(value, resultCollation);
                // Preserve the legacy address conversion contract without
                // extending inferred-type coercion to other unbound calls.
                if (legacyAddressTarget && common_type_detail::canonical(value.typeName)!=target)
                    value=evalCast(nullptr,ctx,value,target);
                return value;
            }
        }
        ExprValue result=commonResultValue(ExprValue("unknown", "", true));
        if (legacyAddressTarget) result.typeName=target;
        applyResultCollation(result, resultCollation);
        return result;
    }

    if (const auto range = betweenSyntax(*e);
        range && functionRegistry().find(name) == functionRegistry().end()) {
        if (e->args.size() != 3 && e->args.size() != 4) return ExprValue("boolean", "f", false);
        const bool negate = range->negated;
        for (const auto& argument : e->args)
            between_input_detail::validateLiteralCasts(argument.get());
        const auto input = [&](size_t position) {
            ExprValue value = eval(e->args[position].get(), ctx);
            const auto* literal = dynamic_cast<const LiteralExpr*>(e->args[position].get());
            if (literal && literal->typeName.empty() && !literal->preparedSubquery &&
                (isQuotedString(literal->value) || toLower(literal->value) == "null"))
                value.typeName = "unknown";
            return value;
        };
        const auto preparedType = [](const std::string& raw) {
            const auto type = ExprHelper::canonicalResultTypeName(raw);
            return isBitStringTypeName(type) || type == "smallint" || type == "integer" ||
                type == "bigint" || type == "timetz" || type == "oid" || type == "pg_lsn";
        };
        const auto comparison = [&](const std::string& operation, size_t lhs, size_t bound) {
            // A genuine constant NULL makes a strict comparison NULL during
            // planning. Do not invoke its otherwise volatile peer just to
            // rediscover that fact; row/provider NULLs are not constants.
            if (nullStatementInput(e->args[lhs].get(), ctx) ||
                nullStatementInput(e->args[bound].get(), ctx)) {
                // Pure peers retain planning errors even under a strict NULL
                // comparison. No row/parameter/routine/child is evaluated.
                ExprEvaluator pure;
                if (between_input_detail::constant(e->args[lhs].get()))
                    (void)pure.eval(e->args[lhs].get(), RowContext{});
                if (between_input_detail::constant(e->args[bound].get()))
                    (void)pure.eval(e->args[bound].get(), RowContext{});
                const auto leftType = arrayExpressionType(e->args[lhs].get(), ctx, currentDB_, this);
                const auto rightType = arrayExpressionType(e->args[bound].get(), ctx, currentDB_, this);
                if (preparedType(leftType) || preparedType(rightType))
                    (void)resolveComparison(operation, leftType, rightType);
                return ExprValue("boolean", "", true);
            }
            // Each logical comparison owns its actual left occurrence. A
            // demanded second pair repeats the left expression, not its value.
            auto left = input(lhs), right = input(bound);
            coerceComparisonLiterals(e->args[lhs].get(), left, e->args[bound].get(), right);
            if (bound < e->predicateArgumentCollations.size())
                applyPredicateCollation(e->predicateArgumentCollations[bound], left, right);
            return preparedType(left.typeName) || preparedType(right.typeName)
                ? comparePrepared(resolveComparison(operation, left.typeName, right.typeName), left, right)
                : applyComparison(operation, left, right);
        };
        const auto checkRange = [&](size_t first, size_t second) {
            const size_t upperLeft = e->args.size() == 4 ? 3 : 0;
            const auto pure = [&](size_t position) { return between_input_detail::constant(e->args[position].get()); };
            std::optional<ExprValue> upper;
            if (range->explicitMode && pure(upperLeft) && pure(second) && !(pure(0) && pure(first))) {
                // A decisive constant peer can eliminate the other comparison
                // before a function or row source is evaluated.
                upper = comparison(negate ? ">" : "<=", upperLeft, second);
                if (!upper->isNull && upper->asBool() == negate) return *upper;
            }
            auto lower = comparison(negate ? "<" : ">=", 0, first);
            if (!lower.isNull && lower.asBool() == negate) return lower;
            if (!upper) upper = comparison(negate ? ">" : "<=", upperLeft, second);
            if (!upper->isNull && upper->asBool() == negate) return *upper;
            if (lower.isNull || upper->isNull) return ExprValue("boolean", "", true);
            return ExprValue("boolean", negate ? "f" : "t", false);
        };
        auto forward = checkRange(1, 2);
        if (!range->symmetric || (!forward.isNull && forward.asBool() != negate)) return forward;
        // A symmetric range tests both orientations as logical expressions.
        // NULL endpoints and volatile inputs cannot be sorted as plain values.
        auto reverse = checkRange(2, 1);
        if (!reverse.isNull && reverse.asBool() != negate) return reverse;
        if (forward.isNull || reverse.isNull) return ExprValue("boolean", "", true);
        return reverse;
    }

    if (name == "current_setting" && callback != functionRegistry().end() &&
        callback->second.target<SqlSessionSettingFunction>() &&
        std::any_of(e->args.begin(), e->args.end(), [&](const auto& argument) {
            // Wire Bind lowers typed NULL to CAST(NULL AS pg_catalog.type).
            return nullStatementInput(argument.get(), ctx, true);
        })) {
        auto* owner = sqlValueEngine_ ? sqlValueEngine_ : &g_engine;
        std::vector<std::string> inputs;
        for (const auto& argument : e->args) {
            between_input_detail::validateLiteralCasts(argument.get());
            inputs.push_back(scalarSignatureInputType(
                arrayExpressionType(argument.get(), ctx, currentDB_, this, true, owner)));
        }
        if (!resolveTypedScalar(name, inputs, e, {"pg_catalog"}, owner, currentDB_).found)
            throw DbError("42883", "function does not exist: " + name);
        return ExprValue("text", "", true);
    }
    const FunctionCallExpr* fillToCount = nullptr;
    if (declaredResult == "integer" && callback != functionRegistry().end() &&
        callback->second.target<ArrayCardinalityFunction>() &&
        e->args.size() == 1 && e->schema.empty() && e->namedArgs.empty() && !e->hasOver && !e->distinct &&
        !e->filter && e->orderBy.empty() && e->aggregateOrderKeys.empty()) {
        const auto* child = dynamic_cast<const FunctionCallExpr*>(e->args.front().get());
        if (child && !child->preparedSubquery && !child->setReturning && !child->hasOver &&
            !child->distinct && !child->filter && child->orderBy.empty() && child->aggregateOrderKeys.empty() &&
            toLower(child->funcName) == "array_fill" && child->schema.empty() && child->namedArgs.empty() &&
            array_detail::isArray(child->resolvedResultType)) {
            const auto registeredFill = functionRegistry().find("array_fill");
            if (registeredFill != functionRegistry().end() &&
                registeredFill->second.target<DeclaredArrayFillScalarFunction>())
                fillToCount = child;
        }
    }

    const bool namedSort = !e->namedArgs.empty() && callback != functionRegistry().end() &&
        callback->second.target<DeclaredArraySortScalarFunction>();
    const auto sortOrder = namedSort ? arraySortArgumentOrder(*e) : std::nullopt;
    if (namedSort && !sortOrder) throw DbError("42883", "function does not exist: array_sort");
    const size_t argumentCount = e->args.size() + (sortOrder ? e->namedArgs.size() : 0);
    const auto argumentAt = [&](size_t i) { return scalarArgument(*e, sortOrder ? (*sortOrder)[i] : i); };
    std::vector<ExprValue> args;
    for (size_t i = 0; i < argumentCount; ++i) {
        const auto* a = argumentAt(i);
        bool counted = false;
        auto value = fillToCount ? evalFunctionCall(fillToCount, ctx, &counted) : eval(a, ctx);
        if (counted) return value;
        // Extrema compare operands AFTER common-type conversion (not just
        // the winner). Keep each conversion before the next argument's
        // effects, while still evaluating every demanded argument.
        if (name=="greatest" || name=="least")
            value=commonResultValue(std::move(value));
        if (combinationElement) {
            const bool arrayArgument = args.empty() ? name != "array_prepend" : name != "array_append";
            const auto target = *combinationElement + (arrayArgument ? "[]" : "");
            // Convert this already evaluated argument before demanding the
            // next, like a genuine implicit FuncExpr argument coercion. No
            // fabricated parameter, expression, source or caller frame.
            if(common_type_detail::canonical(value.typeName)!=target)
                value=evalCast(a,ctx,value,array_push_type_detail::implicitDeclaration(target));
        }
        args.push_back(std::move(value));
    }

    // A native argument callback may replace this evaluator's registration.
    // The immutable base pair remains valid; a real local override owns the
    // post-argument signature decision, as in the original mutable registry.
    const auto updated=functions_.find(name);
    const auto invocationCallback=updated==functions_.end()?callback:&*updated;
    if(invocationCallback!=functionRegistry().end() && !invocationCallback->second.target<BoundScalarRoutine>() &&
       !(name == "extract" && legacyNativeExtractText(*e)) &&
       !combinationElement && !scalarSignatures(name).empty() && ownsScalarSignatures(name,&invocationCallback->second)) {
        auto* owner=sqlValueEngine_?sqlValueEngine_:&g_engine;
        std::vector<std::string> inputs;
        for (size_t i = 0; i < argumentCount; ++i)
            inputs.push_back(scalarSignatureInputType(arrayExpressionType(
                argumentAt(i), ctx, currentDB_, this, true, owner)));
        // Stored callbacks have private, occurrence-owned keys. Only the
        // genuine catalog callback reaches this coercion boundary.
        const auto resolved=resolveTypedScalar(name,inputs,e,{"pg_catalog"},owner,currentDB_,sortOrder);
        if(!resolved.found)throw DbError("42883","function does not exist: "+name);
        if (resolved.typeCoercion)
            return evalCast(argumentAt(0), ctx, args.front(), resolved.output);
        for(size_t i=0;i<args.size();++i) {
            const auto source = scalarSignatureInputType(args[i].typeName);
            // Native BINARY cells carry raw bytes. The BYTEA overload of
            // TRIM reads escaped bytes, even when no SQL cast is required.
            if (source == "bytea" && resolved.inputs[i] == "bytea" &&
                invocationCallback->second.target<DeclaredTrimScalarFunction>() &&
                !isCanonicalByteaType(args[i].typeName)) {
                if (!args[i].isNull)
                    args[i].value = ByteaValue::fromBytes(std::move(args[i].value)).toString();
                args[i].typeName = "bytea";
            }
            if(source==resolved.inputs[i]) continue;
            // The strict function can receive an inferred NULL node without
            // enabling casts or text/binary input for arbitrary node strings.
            if (args[i].isNull && resolved.inputs[i] == "pg_node_tree" &&
                invocationCallback->second.target<SqlGetExpressionFunction>())
                args[i] = ExprValue("pg_node_tree", "", true);
            else if (resolved.inputs[i] == "pg_lsn")
                args[i] = castPgLsn(args[i], source);
            else args[i]=evalCast(nullptr,ctx,args[i],resolved.inputs[i]);
        }
    }

    if (name == "timezone" && args.size() == 2) {
        // Unknown SQL literals select the preferred timestamptz overload;
        // an explicitly typed TEXT value must not gain that implicit cast.
        const auto* literal = dynamic_cast<const LiteralExpr*>(e->args[1].get());
        const bool unknownLiteral = literal && literal->typeName.empty() &&
            (isQuotedString(literal->value) || toLower(literal->value) == "null");
        if (unknownLiteral || toLower(args[1].typeName) == "date")
            args[1] = evalCast(nullptr, ctx, args[1], "timestamptz");
    }

    // SUM and AVG have several numeric overloads.  PostgreSQL cannot select
    // one when their sole argument is an untyped string or NULL literal; a
    // cast makes the call unambiguous (and may then produce 42883 for an
    // unsupported type).  Preserve that distinction instead of treating the
    // literal as text before function resolution.
    if ((name == "sum" || name == "avg") && e->args.size() == 1 &&
        e->args.front() && e->args.front()->type == ExprType::Literal) {
        const auto* literal =
            static_cast<const LiteralExpr*>(e->args.front().get());
        const std::string literalName = toLower(literal->value);
        if (literal->typeName.empty() &&
            (isQuotedString(literal->value) || literalName == "null")) {
            throw std::runtime_error(
                "function " + name +
                "(unknown) is not unique (SQLSTATE 42725)");
        }
    }

    // SIMILAR TO ... ESCAPE / NOT SIMILAR TO ... ESCAPE (parser wraps the
    // three-operand form into a FunctionCallExpr, mirroring LIKE ESCAPE).
    // LIKE ... ESCAPE / NOT LIKE ... ESCAPE (parser wraps the three-operand
    // form into a FunctionCallExpr). The shared SQL matcher preserves explicit
    // escape literals and determines trailing-escape demand during matching.
    if (name == "like escape" || name == "not like escape" ||
        name == "ilike escape" || name == "not ilike escape") {
        if (args.size()==3) { coercePatternTextArgument(args[1]);coercePatternTextArgument(args[2]); }
        if (args.size() < 3 || args[1].isNull || args[2].isNull) {
            return ExprValue("boolean", "", true);
        }
        validatePatternEscapeInput(args[2]);
        if (args[0].isNull) return ExprValue("boolean", "", true);
        if (e->predicateArgumentCollations.size() > 1)
            applyPredicateCollation(e->predicateArgumentCollations[1], args[0], args[1]);
        const bool foldCase = name == "ilike escape" ||
                              name == "not ilike escape";
        const bool bytes = ExprHelper::canonicalResultTypeName(args[0].typeName) == "bytea";
        const std::string locale = collation::normalizeName(args[0].collation.empty()
            ? args[1].collation : args[0].collation);
        bool m = bytes ? likeMatchWithEscape(parseByteaOrThrow(args[0]).bytes(),
            parseByteaOrThrow(args[1]).bytes(), parseByteaOrThrow(args[2]).bytes(), false, true)
            : likeMatchWithEscape(args[0].value, args[1].value, args[2].value, foldCase,
                                  false,locale == "c" || locale == "posix");
        if (name.rfind("not ", 0) == 0) m = !m;
        return ExprValue("boolean", m ? "t" : "f", false);
    }

    if (name == "similar to escape" || name == "not similar to escape") {
        if (args.size()==3) { coercePatternTextArgument(args[1]);coercePatternTextArgument(args[2]); }
        if (args.size() < 3 || args[1].isNull || args[2].isNull) {
            return ExprValue("boolean", "", true);
        }
        validatePatternEscapeInput(args[2]);
        if (args[0].isNull) return ExprValue("boolean", "", true);
        if (e->predicateArgumentCollations.size() > 1)
            applyPredicateCollation(e->predicateArgumentCollations[1], args[0], args[1]);
        const std::string locale = collation::normalizeName(args[0].collation.empty()
            ? args[1].collation : args[0].collation);
        bool m = similarToMatchEscape(args[0].value,args[1].value,args[2].value,
                                     locale == "c" || locale == "posix");
        if (name[0] == 110) m = !m;  // "not ..."
        return ExprValue("boolean", m ? "t" : "f", false);
    }

    if (name == "make_interval") {
        long long mi_months = 0, mi_days = 0, mi_micros = 0;
        auto addIntegerField = [&](const std::string& key,
                                   const long long value) {
            if (key == "years")
                return addScaledIntervalField(mi_months, value, 12);
            if (key == "months")
                return addScaledIntervalField(mi_months, value, 1);
            if (key == "weeks")
                return addScaledIntervalField(mi_days, value, 7);
            if (key == "days")
                return addScaledIntervalField(mi_days, value, 1);
            if (key == "hours")
                return addScaledIntervalField(
                    mi_micros, value, 3600000000LL);
            if (key == "mins")
                return addScaledIntervalField(
                    mi_micros, value, 60000000LL);
            return true;
        };
        auto addIntegerArgument = [&](const std::string& key,
                                      const ExprValue& argument) {
            long long value = 0;
            return parseInt64Exact(argument.value, value) &&
                   addIntegerField(key, value);
        };

        static const char* positionalNames[] = {
            "years", "months", "weeks", "days", "hours", "mins",
            "secs"};
        if (args.size() > std::size(positionalNames))
            return ExprValue("interval", "", true);
        for (size_t i = 0; i < args.size(); ++i) {
            const bool valid = !args[i].isNull &&
                (i == 6
                     ? addIntervalSeconds(mi_micros, args[i].value)
                     : addIntegerArgument(positionalNames[i], args[i]));
            if (!valid) {
                return ExprValue("interval", "", true);
            }
        }

        for (const auto& na : e->namedArgs) {
            ExprValue nv = eval(na.value.get(), ctx);
            if (nv.isNull)
                return ExprValue("interval", "", true);
            std::string k = toLower(na.name);
            if (k != "years" && k != "months" && k != "weeks" &&
                k != "days" && k != "hours" && k != "mins" &&
                k != "secs") {
                throw std::runtime_error(
                    "function make_interval has no argument named \"" + k +
                    "\" (SQLSTATE 42883)");
            }
            const bool valid = k == "secs"
                ? addIntervalSeconds(mi_micros, nv.value)
                : addIntegerArgument(k, nv);
            if (!valid)
                return ExprValue("interval", "", true);
        }
        return ExprValue("interval", intervalToText(mi_months, mi_days, mi_micros), false);
    }
    auto it = functionRegistry().find(name);
    if (it != functionRegistry().end()) {
        if (e->predicateCollation && !args.empty() &&
            (name == "lower" || name == "upper" || name == "initcap"))
            applyPredicateCollation(*e->predicateCollation, args.front(), args.front());
        std::string argumentCollation;
        for (const ExprValue& argument : args) {
            if (isCollatableExprType(argument.typeName))
                argumentCollation = mergeExplicitCollations(
                    argumentCollation, argument.collation);
        }
        ExprValue result;
        if (it->second.target<ContextBuiltin>()) {
            result = evalContextBuiltin(name, args);
        } else if(const auto* keyword=it->second.target<SqlNameFunction>()) {
            FunctionCallExpr intrinsic;
            intrinsic.sqlValue=keyword->kind;
            intrinsic.funcName=keyword->kind==sql_value_detail::Kind::CurrentCatalog?"current_catalog":name;
            result=evalSqlValue(&intrinsic,ctx);
        } else if (const auto* advisory = it->second.target<SqlAdvisoryFunction>()) {
            result = invokeAdvisory(*advisory->function, args, sqlValueEngine_ ? *sqlValueEngine_ : g_engine);
        } else if (const auto* setting = it->second.target<SqlSessionSettingFunction>()) {
            auto* owner = sqlValueEngine_ ? sqlValueEngine_ : &g_engine;
            result = setting->invoke(args, *owner);
        } else if (const auto* position = it->second.target<SqlWalPositionFunction>()) {
            auto* owner = sqlValueEngine_ ? sqlValueEngine_ : &g_engine;
            result = position->invoke(*owner, currentDB_);
        } else if (const auto* visibility = it->second.target<SqlTableVisibilityFunction>()) {
            auto* owner = sqlValueEngine_ ? sqlValueEngine_ : &g_engine;
            result = visibility->invoke(args, *owner, currentDB_);
        } else if (const auto* temporarySchema = it->second.target<SqlTemporarySchemaFunction>()) {
            auto* owner = sqlValueEngine_ ? sqlValueEngine_ : &g_engine;
            result = temporarySchema->invoke(args, *owner, currentDB_);
        } else if (it->second.target<SqlSequenceLastValueFunction>()) {
            if (args.size() != 1) throw DbError("42883", "pg_sequence_last_value requires a regclass");
            auto* owner = sqlValueEngine_ ? sqlValueEngine_ : &g_engine;
            result = owner->sequenceLastValue(currentDB_, args.front());
        } else if (const auto* user = it->second.target<SqlRoleNameFunction>()) {
            auto* owner = sqlValueEngine_ ? sqlValueEngine_ : &g_engine;
            result = user->invoke(args, *owner);
        } else if (const auto* description = it->second.target<SqlDescriptionFunction>()) {
            auto* owner = sqlValueEngine_ ? sqlValueEngine_ : &g_engine;
            result = description->invoke(args, *owner, currentDB_);
        } else if (const auto* type = it->second.target<SqlFormatTypeFunction>()) {
            auto* owner = sqlValueEngine_ ? sqlValueEngine_ : &g_engine;
            result = type->invoke(args, *owner, currentDB_);
        } else if (const auto* expression = it->second.target<SqlGetExpressionFunction>()) {
            auto* owner = sqlValueEngine_ ? sqlValueEngine_ : &g_engine;
            result = expression->invoke(args, *owner, currentDB_);
        } else if (const auto* definition = it->second.target<SqlConstraintDefinitionFunction>()) {
            auto* owner = sqlValueEngine_ ? sqlValueEngine_ : &g_engine;
            result = definition->invoke(args, *owner, currentDB_);
        } else if (const auto* definition = it->second.target<SqlIndexDefinitionFunction>()) {
            auto* owner = sqlValueEngine_ ? sqlValueEngine_ : &g_engine;
            result = definition->invoke(args, *owner, currentDB_);
        } else if (const auto* fill = it->second.target<DeclaredArrayFillScalarFunction>()) {
            bool countOnly = false;
            if (countedFill && !args.empty()) {
                const auto elementType = ExprHelper::canonicalResultTypeName(args.front().typeName);
                const auto consumer = functionRegistry().find("cardinality");
                // A native argument callback may have replaced the consumer
                // during evaluation. It must receive the full original array.
                countOnly = consumer != functionRegistry().end() &&
                    consumer->second.target<ArrayCardinalityFunction>() &&
                    DeclaredArrayFillScalarFunction::supportsTypedElements(elementType) &&
                    common_type_detail::canonical(elementType + "[]") == common_type_detail::canonical(declaredResult);
            }
            result = fill->invoke(args, this, countOnly);
            if (countOnly) {
                *countedFill = true;
                return result;
            }
        } else result = it->second(args);
        const bool typedArray = ((it->second.target<DeclaredArrayFillScalarFunction>() &&
            compound_value_detail::owningElements(result)) ||
            it->second.target<DeclaredArraySortScalarFunction>()) &&
            common_type_detail::canonical(result.typeName) == common_type_detail::canonical(declaredResult);
        if(!combinationElement && !typedArray && array_detail::isArray(declaredResult))
            result=implicitRuntimeValue(*this,std::move(result),declaredResult);
        if (isCollatableExprType(result.typeName))
            result.collation = mergeExplicitCollations(
                result.collation, argumentCollation);
        return result;
    }

    // Built-in fallback for common functions even if not registered
    if (name == "nullif") {
        if (args.size() < 2) return ExprValue("unknown", "", true);
        ExprValue first = args[0];
        ExprValue second = args[1];
        coerceComparisonLiterals(e->args[0].get(), first, e->args[1].get(), second);
        if (second.typeName == "name" && common_type_detail::canonical(first.typeName) == "varchar")
            first.typeName = "text";
        const auto collation = resolvedExplicitResultCollation(e);
        if (e->predicateArgumentCollations.size() > 1) {
            applyPredicateCollation(e->predicateArgumentCollations[1], first, second);
        } else if (collation.identity.empty()) {
            first.collation = mergeExplicitCollations(first.collation, second.collation);
        } else {
            applyResultCollation(first, collation);
            applyResultCollation(second, collation);
        }
        if (first.isNull || second.isNull) return asBaseArray(std::move(first));
        if (applyComparison("=", first, second).asBool()) {
            // NULLIF produces a fresh NULL. Its former object's identity,
            // elements and validation belong only to the non-NULL value.
            auto result = ExprValue(first.typeName, "", true);
            result.collation = std::move(first.collation);
            result.collationUsesSystemLocale = first.collationUsesSystemLocale;
            return result;
        }
        return asBaseArray(std::move(first));
    }
    if (name == "greatest") {
        const auto resultCollation = resolvedExplicitResultCollation(e);
        ExprValue best=commonResultValue(ExprValue("unknown", "", true));
        for (auto a : args) {
            if (isCollatableExprType(a.typeName))
                applyResultCollation(a, resultCollation);
            if (a.isNull) continue;
            if (!best.isNull && e->predicateCollation)
                applyPredicateCollation(*e->predicateCollation, a, best);
            if (best.isNull || compareValues(a, best) > 0) best = a;
        }
        if (best.isNull) applyResultCollation(best, resultCollation);
        return best;
    }
    if (name == "least") {
        const auto resultCollation = resolvedExplicitResultCollation(e);
        ExprValue best=commonResultValue(ExprValue("unknown", "", true));
        for (auto a : args) {
            if (isCollatableExprType(a.typeName))
                applyResultCollation(a, resultCollation);
            if (a.isNull) continue;
            if (!best.isNull && e->predicateCollation)
                applyPredicateCollation(*e->predicateCollation, a, best);
            if (best.isNull || compareValues(a, best) < 0) best = a;
        }
        if (best.isNull) applyResultCollation(best, resultCollation);
        return best;
    }
    // PG 42883: function <name>(<argtypes>) does not exist.
    {
        auto pgTypeName = [](const ExprValue& v) -> std::string {
            std::string t = toLower(v.typeName);
            if (t.empty() || t == "unknown") {
                if (!v.value.empty() &&
                    v.value.find_first_not_of("0123456789-+") == std::string::npos &&
                    v.value != "-" && v.value != "+")
                    return "integer";
                return "unknown";
            }
            if (t == "int" || t == "int4" || t == "int2" || t == "int8" ||
                t == "bigint" || t == "smallint")
                return "integer";
            if (t == "numeric" || t == "decimal") return "numeric";
            if (t == "float" || t == "double" || t == "float8" || t == "float4" ||
                t == "real")
                return "double precision";
            if (t == "varchar" || t == "character varying" || t == "char" ||
                t == "bpchar" || t == "text")
                return "text";
            return t;
        };
        std::string sig;
        for (size_t ai = 0; ai < args.size(); ++ai) {
            if (ai) sig += ", ";
            sig += pgTypeName(args[ai]);
        }
        throw std::runtime_error(
            "function " + name + "(" + sig + ") does not exist (SQLSTATE 42883)");
    }
    return ExprValue{};
}

// ----------------------------------------------------------------------------
// Array / Row expressions
// ----------------------------------------------------------------------------

ExprValue ExprEvaluator::evalArrayExpr(const ArrayExpr* array,const RowContext& row) const {
    auto elementType=array->elementType;
    if(elementType.empty()) {
        const auto type=arrayExpressionType(array,row,currentDB_,this);
        elementType=type.substr(0,type.size()-2);
    }
    const std::string elementCastType=elementType=="character" || elementType=="bpchar"
        ? "pg_catalog.bpchar" : elementType;
    bool nested=array->nestedElements;
    if(array->elementType.empty())for(const auto& item:array->elements) {
        const auto type=arrayExpressionType(item.get(),row,currentDB_,this);
        if(type.size()>=2 && type.compare(type.size()-2,2,"[]")==0)nested=true;
    }
    std::vector<ExprValue> items;
    if(!nested)items.reserve(array->elements.size());
    const auto domain = !nested && !array->elements.empty()
        ? scalarDomainArrayInput(elementType, currentDB_, sqlValueEngine_) : std::nullopt;
    std::vector<DatumArrayDimension> childDimensions;
    size_t width=0;
    for(size_t i=0;i<array->elements.size();++i) {
        auto value=eval(array->elements[i].get(),row);
        if(nested) {
            if(value.isNull)throw DbError("2202E","multidimensional arrays must have matching dimensions");
            if(elementType=="bit" && value.typeName!="bit[]")value=implicitRuntimeValue(*this,std::move(value),"bit[]");
            else if(elementType!="bit")value=evalCast(nullptr,row,value,elementCastType+"[]");
            const auto dims=compound_value_detail::arrayDimensions(value);
            if(i && (dims.size()!=childDimensions.size() ||
                !std::equal(dims.begin(),dims.end(),childDimensions.begin(),[](const auto& a,const auto& b){
                    return a.length==b.length && a.lower==b.lower;
                })))throw DbError("2202E","multidimensional arrays must have matching dimensions");
            auto child=compound_value_detail::elements(value);
            if(i && child.size()!=width)throw DbError("2202E","multidimensional arrays must have matching dimensions");
            childDimensions=dims;width=child.size();
            if(!i && width) {
                if(array->elements.size()>items.max_size()/width)throw DbError("54000","array size exceeds the maximum allowed");
                items.reserve(array->elements.size()*width);
            }
            if(child.size()>items.max_size()-items.size())throw DbError("54000","array size exceeds the maximum allowed");
            items.insert(items.end(),std::make_move_iterator(child.begin()),std::make_move_iterator(child.end()));
        } else {
            if (domain) {
                if (value.typeName != elementType) {
                    value = evalResolvedCast(nullptr, value, domain->ancestry.baseType,
                        domain->base.inputType, false, &domain->base.typeName);
                    domain->engine.validateScalarDomainValue(domain->database, domain->ancestry, value);
                    value.typeName = elementType;
                }
            } else if(elementType=="bit") {value=evalCast(nullptr,row,value,"bit varying");value.typeName="bit";}
            else value=evalCast(nullptr,row,value,elementCastType);
            items.push_back(std::move(value));
        }
    }
    std::vector<DatumArrayDimension> dimensions;
    if(!array->elements.empty() && (!nested || width)) {
        if(array->elements.size()>static_cast<size_t>(INT32_MAX))throw DbError("54000","array size exceeds the maximum allowed");
        dimensions.push_back({static_cast<int32_t>(array->elements.size()),1});
        if(nested)dimensions.insert(dimensions.end(),childDimensions.begin(),childDimensions.end());
    }
    ExprValue result(elementType+"[]",compound_value_detail::render(items,dimensions),false);
    result.collation=explicitResultCollation(array);
    compound_value_detail::attach(result,std::move(items),std::move(dimensions),array->typeMetadata);
    return result;
}

ExprValue ExprEvaluator::evalQuantified(const QuantifiedComparisonExpr* expression,const RowContext& row) const {
    if (!expression) throw DbError("XX000","quantified comparison was not prepared");
    if (expression->comparesQueryRows()) {
        if (!quantifiedExecutor_) throw DbError("0A000","quantified SQL requires its prepared query cursor");
        return quantifiedExecutor_(expression,row);
    }
    if (!expression->comparison) throw DbError("XX000","quantified comparison was not prepared");
    // Scalar-array arguments are evaluated once, completely, in their
    // ordinary left-to-right order before element comparison may stop.
    const auto left=eval(expression->left.get(),row);
    const auto array=eval(expression->right.get(),row);
    if (array.isNull) return ExprValue("boolean","",true);
    auto elements=compound_value_detail::elements(array);
    const bool all=expression->quantifier==QuantifiedComparisonExpr::Quantifier::All;
    bool unknown=false;
    for(auto& right:elements) {
        const std::string arrayType=common_type_detail::canonical(array.typeName);
        if(!common_type_detail::array(arrayType))throw DbError("XX000","quantified ARRAY lost its typed datum");
        right.collation=array.collation;
        const auto truth=comparePrepared(*expression->comparison,left,right);
        if (truth.isNull) unknown=true;
        else if (truth.asBool()!=all) return ExprValue("boolean",all?"f":"t");
    }
    return unknown?ExprValue("boolean","",true):ExprValue("boolean",all?"t":"f");
}

std::vector<ExprValue> ExprEvaluator::arrayElements(const ExprValue& array) {
    const std::string type=common_type_detail::canonical(array.typeName);
    if(!common_type_detail::array(type))throw DbError("42809","array receiver requires a declared array datum");
    return compound_value_detail::elements(array);
}

static ExprValue evaluateRowConstructor(const ExprEvaluator& evaluator, const RowExpr& row,
                                        const RowContext& context, bool render) {
    ExprValue result(row.typeMetadata && !row.typeMetadata->qualifiedScalarName.empty()
        ? row.typeMetadata->qualifiedScalarName : "record", render ? "(" : "", false);
    result.compound=row.resultMetadata;
    if(!result.compound && row.typeMetadata) {
        auto metadata=std::make_shared<CompoundDatum>();metadata->type=row.typeMetadata;
        result.compound=std::move(metadata);
    }
    result.recordFields.emplace();
    result.recordFields->reserve(row.elements.size());
    for (size_t i = 0; i < row.elements.size(); ++i) {
        auto field = evaluator.eval(row.elements[i].get(), context);
        if (i < row.fieldTypes.size()) field.typeName = row.fieldTypes[i];
        else if (const auto* literal = dynamic_cast<const LiteralExpr*>(row.elements[i].get());
                 literal && literal->typeName.empty() && !literal->preparedSubquery &&
                 ExprHelper::inferValuesResultType(literal->value) == "unknown")
            field.typeName = "unknown";
        if (render && i) result.value += ',';
        if (render && !field.isNull) sql_record_text::appendField(result.value, field.value);
        result.recordFields->push_back(std::move(field));
    }
    if (render) result.value += ')';
    return result;
}

ExprValue ExprEvaluator::evalRowExpr(const RowExpr* row, const RowContext& context) const {
    if (!row || !row->constructor) return ExprValue("unknown", "", true);
    if (const auto* array = dynamic_cast<const ArrayUpdate*>(row))
        return array_write_detail::assign(*array, [&](const Expr* child) { return eval(child, context); });
    if (const auto* update = dynamic_cast<const RecordFieldUpdate*>(row)) {
        if (!row->typeMetadata || !row->resultMetadata || row->elements.size() != update->paths.size() + 1)
            throw DbError("XX000", "invalid bound composite field assignment");
        auto result = eval(row->elements.front().get(), context);
        const auto render = [](ExprValue& value) {
            value.value.clear();
            value.value += '(';
            for (size_t i = 0; i < value.recordFields->size(); ++i) {
                const auto& field = (*value.recordFields)[i];
                if (i) value.value += ',';
                if (!field.isNull) sql_record_text::appendField(value.value, field.value);
            }
            value.value += ')';
        };
        for (size_t i = 0; i < update->paths.size(); ++i) {
            auto assigned = eval(row->elements[i+1].get(), context);
            const auto& path = update->paths[i];
            auto* value = &result;
            const auto* type = row->typeMetadata.get();
            std::vector<ExprValue*> changed;
            changed.reserve(path.size());
            for (const auto ordinal : path) {
                if (value->isNull) {
                    value->isNull = false;
                    value->recordFields.emplace();
                    value->recordFields->reserve(type->recordFields.size());
                    for (const auto& field : type->recordFields)
                        value->recordFields->emplace_back(storedFieldTypeName(field), "", true);
                    auto declaration = std::make_shared<CompoundDatum>();
                    declaration->type = DatumTypePtr(row->typeMetadata, type);
                    value->compound = std::move(declaration);
                    value->typeName = storedFieldTypeName(*type);
                }
                if (!value->recordFields || ordinal >= value->recordFields->size())
                    throw DbError("XX001", "composite assignment lost its stored field layout");
                if (value != &result) changed.push_back(value);
                value = &(*value->recordFields)[ordinal];
                type = &type->recordFields.at(ordinal);
            }
            *value = std::move(assigned);
            for (auto it = changed.rbegin(); it != changed.rend(); ++it) render(**it);
        }
        render(result);
        return result;
    }
    return evaluateRowConstructor(*this, *row, context, true);
}

template <typename RightValue>
static ExprValue compareRowFields(const ExprEvaluator& evaluator, const RowExpr& left,
    size_t rightWidth, const std::string& operation, const std::vector<QueryComparisonBinding>& bindings,
    const RowContext& context, RightValue rightAt) {
    if (left.elements.size() != rightWidth)
        throw DbError("42601", "unequal number of entries in row expressions");
    if (left.elements.empty()) throw DbError("0A000", "cannot compare rows of zero length");
    if (bindings.size() != left.elements.size())
        throw DbError("XX000", "row comparison has incomplete field signatures");
    const bool equality = operation == "=" || operation == "<>" || operation == "!=";
    const bool negate = operation != "=";
    bool unknown = false;
    for (size_t i = 0; i < bindings.size(); ++i) {
        const auto first = evaluator.eval(left.elements[i].get(), context);
        const auto& second = rightAt(i);
        if (equality) {
            const auto truth = evaluator.comparePrepared(bindings[i], first, second);
            if (truth.isNull) unknown = true;
            else if (truth.asBool() == negate) return truth;
            continue;
        }
        auto binding = bindings[i];
        binding.op = "=";
        const auto equal = evaluator.comparePrepared(binding, first, second);
        if (equal.isNull) return ExprValue("boolean", "", true);
        if (!equal.asBool()) return evaluator.comparePrepared(bindings[i], first, second);
    }
    if (equality && unknown) return ExprValue("boolean", "", true);
    const bool truth = equality ? !negate : operation == "<=" || operation == ">=";
    return ExprValue("boolean", truth ? "t" : "f");
}

ExprValue ExprEvaluator::evalRowComparison(const RowExpr* left, const RowExpr* right,
    const std::string& operation, const std::vector<QueryComparisonBinding>& bindings,
    const RowContext& context) const {
    return compareRowFields(*this, *left, right->elements.size(), operation, bindings, context,
        [&](size_t i) { return eval(right->elements[i].get(), context); });
}

ExprValue ExprEvaluator::comparePreparedRow(const RowExpr& left, const std::vector<ExprValue>& right,
    const std::string& operation, const std::vector<QueryComparisonBinding>& bindings,
    const RowContext& context) const {
    return compareRowFields(*this, left, right.size(), operation, bindings, context,
        [&](size_t i) -> const ExprValue& { return right[i]; });
}

ExprValue ExprEvaluator::comparePreparedRow(const RowExpr& left,
    const std::function<const std::vector<ExprValue>&()>& readRight, const std::string& operation,
    const std::vector<QueryComparisonBinding>& bindings, const RowContext& context) const {
    return compareRowFields(*this, left, bindings.size(), operation, bindings, context,
        [&](size_t i) -> const ExprValue& { return readRight().at(i); });
}

// ----------------------------------------------------------------------------
// Built-in scalar functions
// ----------------------------------------------------------------------------

// MD5 (RFC 1321) — compact self-contained implementation returning lowercase hex.
static std::string md5Hex(const std::string& msg) {
    static const uint32_t K[64] = {
        0xd76aa478,0xe8c7b756,0x242070db,0xc1bdceee,0xf57c0faf,0x4787c62a,0xa8304613,0xfd469501,
        0x698098d8,0x8b44f7af,0xffff5bb1,0x895cd7be,0x6b901122,0xfd987193,0xa679438e,0x49b40821,
        0xf61e2562,0xc040b340,0x265e5a51,0xe9b6c7aa,0xd62f105d,0x02441453,0xd8a1e681,0xe7d3fbc8,
        0x21e1cde6,0xc33707d6,0xf4d50d87,0x455a14ed,0xa9e3e905,0xfcefa3f8,0x676f02d9,0x8d2a4c8a,
        0xfffa3942,0x8771f681,0x6d9d6122,0xfde5380c,0xa4beea44,0x4bdecfa9,0xf6bb4b60,0xbebfbc70,
        0x289b7ec6,0xeaa127fa,0xd4ef3085,0x04881d05,0xd9d4d039,0xe6db99e5,0x1fa27cf8,0xc4ac5665,
        0xf4292244,0x432aff97,0xab9423a7,0xfc93a039,0x655b59c3,0x8f0ccc92,0xffeff47d,0x85845dd1,
        0x6fa87e4f,0xfe2ce6e0,0xa3014314,0x4e0811a1,0xf7537e82,0xbd3af235,0x2ad7d2bb,0xeb86d391};
    static const int S[64] = {
        7,12,17,22,7,12,17,22,7,12,17,22,7,12,17,22,
        5,9,14,20,5,9,14,20,5,9,14,20,5,9,14,20,
        4,11,16,23,4,11,16,23,4,11,16,23,4,11,16,23,
        6,10,15,21,6,10,15,21,6,10,15,21,6,10,15,21};
    auto rotl = [](uint32_t x, int c) { return (x << c) | (x >> (32 - c)); };

    std::vector<uint8_t> data(msg.begin(), msg.end());
    uint64_t bitlen = static_cast<uint64_t>(data.size()) * 8;
    data.push_back(0x80);
    while (data.size() % 64 != 56) data.push_back(0);
    for (int i = 0; i < 8; ++i) data.push_back(static_cast<uint8_t>(bitlen >> (8 * i)));

    uint32_t a0 = 0x67452301, b0 = 0xefcdab89, c0 = 0x98badcfe, d0 = 0x10325476;
    for (size_t off = 0; off < data.size(); off += 64) {
        uint32_t M[16];
        for (int i = 0; i < 16; ++i) {
            M[i] = static_cast<uint32_t>(data[off + i * 4]) |
                   (static_cast<uint32_t>(data[off + i * 4 + 1]) << 8) |
                   (static_cast<uint32_t>(data[off + i * 4 + 2]) << 16) |
                   (static_cast<uint32_t>(data[off + i * 4 + 3]) << 24);
        }
        uint32_t A = a0, B = b0, C = c0, D = d0;
        for (int i = 0; i < 64; ++i) {
            uint32_t F; int g;
            if (i < 16)      { F = (B & C) | (~B & D); g = i; }
            else if (i < 32) { F = (D & B) | (~D & C); g = (5 * i + 1) % 16; }
            else if (i < 48) { F = B ^ C ^ D;         g = (3 * i + 5) % 16; }
            else             { F = C ^ (B | ~D);      g = (7 * i) % 16; }
            F = F + A + K[i] + M[g];
            A = D; D = C; C = B;
            B = B + rotl(F, S[i]);
        }
        a0 += A; b0 += B; c0 += C; d0 += D;
    }
    uint32_t vals[4] = {a0, b0, c0, d0};
    static const char* hex = "0123456789abcdef";
    std::string out;
    for (int i = 0; i < 4; ++i)
        for (int j = 0; j < 4; ++j) {
            uint8_t byte = static_cast<uint8_t>(vals[i] >> (8 * j));
            out.push_back(hex[byte >> 4]);
            out.push_back(hex[byte & 0xF]);
        }
    return out;
}

// Base64 encode/decode over raw byte strings.
static std::string base64Encode(const std::string& in) {
    static const char* tbl = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string out;
    size_t i = 0;
    size_t column = 0;
    while (i + 2 < in.size()) {
        uint32_t n = (static_cast<uint8_t>(in[i]) << 16) |
                     (static_cast<uint8_t>(in[i + 1]) << 8) |
                     static_cast<uint8_t>(in[i + 2]);
        out.push_back(tbl[(n >> 18) & 63]);
        out.push_back(tbl[(n >> 12) & 63]);
        out.push_back(tbl[(n >> 6) & 63]);
        out.push_back(tbl[n & 63]);
        i += 3;
        // PostgreSQL wraps complete triples, including an exact final line.
        // Its final padded quartet is emitted after this wrapping loop.
        if ((column += 4) == 76) {
            out.push_back('\n');
            column = 0;
        }
    }
    size_t rem = in.size() - i;
    if (rem == 1) {
        uint32_t n = static_cast<uint8_t>(in[i]) << 16;
        out.push_back(tbl[(n >> 18) & 63]);
        out.push_back(tbl[(n >> 12) & 63]);
        out += "==";
    } else if (rem == 2) {
        uint32_t n = (static_cast<uint8_t>(in[i]) << 16) | (static_cast<uint8_t>(in[i + 1]) << 8);
        out.push_back(tbl[(n >> 18) & 63]);
        out.push_back(tbl[(n >> 12) & 63]);
        out.push_back(tbl[(n >> 6) & 63]);
        out.push_back('=');
    }
    return out;
}

static bool base64Decode(const std::string& in, std::string& out) {
    auto val = [](char c) -> int {
        if (c >= 'A' && c <= 'Z') return c - 'A';
        if (c >= 'a' && c <= 'z') return c - 'a' + 26;
        if (c >= '0' && c <= '9') return c - '0' + 52;
        if (c == '+') return 62;
        if (c == '/') return 63;
        return -1;
    };
    out.clear();
    auto fail = [&]() {
        out.clear();
        return false;
    };
    uint32_t buffer = 0;
    int position = 0;
    int padding = 0;
    for (char c : in) {
        if (c == ' ' || c == '\t' || c == '\n' || c == '\r') continue;

        int decoded = 0;
        if (c == '=') {
            if (padding == 0) {
                if (position == 2)
                    padding = 1;
                else if (position == 3)
                    padding = 2;
                else
                    return fail();
            }
        } else {
            decoded = val(c);
            if (decoded < 0) return fail();
        }

        buffer = (buffer << 6) | static_cast<uint32_t>(decoded);
        if (++position == 4) {
            out.push_back(static_cast<char>((buffer >> 16) & 0xff));
            if (padding == 0 || padding > 1)
                out.push_back(static_cast<char>((buffer >> 8) & 0xff));
            if (padding == 0 || padding > 2)
                out.push_back(static_cast<char>(buffer & 0xff));
            buffer = 0;
            position = 0;
        }
    }
    if (position != 0) return fail();
    return true;
}

static std::string hexEncode(const std::string& in) {
    static const char* hex = "0123456789abcdef";
    std::string out;
    out.reserve(in.size() * 2);
    for (unsigned char c : in) {
        out.push_back(hex[c >> 4]);
        out.push_back(hex[c & 0xF]);
    }
    return out;
}

static bool hexDecode(const std::string& in, std::string& out) {
    auto nib = [](char c) -> int {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        if (c >= 'A' && c <= 'F') return c - 'A' + 10;
        return -1;
    };
    out.clear();
    auto fail = [&]() {
        out.clear();
        return false;
    };
    for (size_t i = 0; i < in.size();) {
        const char c = in[i];
        if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
            ++i;
            continue;
        }
        // Whitespace is legal only between complete bytes, never nibbles.
        const int hi = nib(in[i++]);
        if (hi < 0 || i == in.size()) return fail();
        const int lo = nib(in[i++]);
        if (lo < 0) return fail();
        out.push_back(static_cast<char>((hi << 4) | lo));
    }
    return true;
}

static uint32_t byteaCrc(const std::string& bytes, uint32_t polynomial) {
    uint32_t crc = 0xffffffffU;
    for (const unsigned char byte : bytes) {
        crc ^= byte;
        for (unsigned bit = 0; bit < 8; ++bit)
            crc = (crc >> 1) ^ ((crc & 1U) ? polynomial : 0U);
    }
    return crc ^ 0xffffffffU;
}

static bool isBlankPaddedCharacterType(const std::string& typeName) {
    const std::string type = toLower(typeName);
    return type == "char" || type == "character" || type == "bpchar" ||
           type.rfind("char(", 0) == 0 ||
           type.rfind("character(", 0) == 0 ||
           type.rfind("bpchar(", 0) == 0;
}

static size_t logicalCharacterByteLength(const ExprValue& value) {
    size_t length = value.value.size();
    if (isBlankPaddedCharacterType(value.typeName)) {
        while (length > 0 && value.value[length - 1] == ' ') --length;
    }
    return length;
}

static std::string_view textArgumentView(const ExprValue& value) {
    return {value.value.data(), logicalCharacterByteLength(value)};
}

static std::string textArgumentValue(const ExprValue& value) {
    return value.value.substr(0, logicalCharacterByteLength(value));
}

enum class TextCaseConversion { Lower, Upper, Initial };

static std::string convertTextCase(const std::string& input,
                                   const std::string& collationName,
                                   TextCaseConversion conversion) {
    std::vector<uint32_t> characters;
    if (!decodeUtf8(input, characters))
        throw DbError("22021", "invalid byte sequence for encoding UTF8");
    const std::string name = collation::normalizeName(collationName);
    const bool ascii = name == "c" || name == "posix" || name == "ucs_basic";
    const bool unicode = name == "c.utf8" || name == "en_us.utf8";
    // An explicit character locale is independent of the backend's ambient
    // LC_CTYPE. Unspecified locales retain the existing table-path setting.
    const locale_t locale = ascii || unicode
        ? sql_pattern::unicodeLocale(ascii) : nullptr;
    const auto lower = [&](uint32_t c) {
        return static_cast<uint32_t>(locale ? towlower_l(c, locale) : std::towlower(c));
    };
    const auto upper = [&](uint32_t c) {
        return static_cast<uint32_t>(locale ? towupper_l(c, locale) : std::towupper(c));
    };
    std::string result;
    result.reserve(input.size());
    bool startWord = true;
    for (const auto character : characters) {
        const bool capitalize = conversion == TextCaseConversion::Upper ||
            (conversion == TextCaseConversion::Initial && startWord);
        appendUtf8CodePoint(capitalize ? upper(character) : lower(character), result);
        if (conversion == TextCaseConversion::Initial)
            startWord = !(locale ? iswalnum_l(character, locale) : std::iswalnum(character));
    }
    return result;
}

static size_t utf8ByteAt(const std::string& s, size_t charIdx) {
    size_t n = 0, b = 0;
    while (b < s.size()) {
        if (n == charIdx) return b;
        unsigned char c = static_cast<unsigned char>(s[b]);
        b += (c < 0x80) ? 1 : ((c & 0xE0) == 0xC0) ? 2 : ((c & 0xF0) == 0xE0) ? 3 : 4;
        ++n;
    }
    return s.size();
}

// LEFT and RIGHT count code points. A negative length discards characters
// from the opposite end. Walk only the requested distance from that end.
static ExprValue textEdge(const std::vector<ExprValue>& args, bool left) {
    if (args.size() != 2) throw DbError("42883", "expected text and integer");
    if (args[0].isNull || args[1].isNull) return ExprValue("text", "", true);
    const int64_t n = parseInt32Argument(args[1]);
    const auto& text = args[0].value;
    const size_t end = logicalCharacterByteLength(args[0]);
    // PostgreSQL 18.6 SQL clips zero leading characters at INT_MIN.
    // Native projections historically discard all characters at this
    // boundary. Keep the distinction without negating an int32 minimum.
    if (!left && n == std::numeric_limits<int32_t>::min()) {
        const auto* session = currentSession();
        if (session && session->sqlClock.statement)
            return ExprValue("text", text.substr(0, end));
    }
    const size_t count = static_cast<size_t>(n < 0 ? -n : n);
    size_t cut = end;
    if (left == (n >= 0)) {
        cut = std::min(end, utf8ByteAt(text, count));
    } else {
        for (size_t i = 0; i < count && cut; ++i) {
            --cut;
            while (cut && (static_cast<unsigned char>(text[cut]) & 0xc0) == 0x80) --cut;
        }
    }
    return ExprValue("text", left ? text.substr(0, cut) : text.substr(cut, end - cut));
}

static size_t utf8StartByte(const std::string& text, int64_t oneBasedStart) {
    if (oneBasedStart <= 1) return 0;
    const uint64_t characterIndex =
        static_cast<uint64_t>(oneBasedStart - 1);
    const size_t characters = utf8CharCount(text);
    if (characterIndex >= characters) return text.size();
    return utf8ByteAt(text, static_cast<size_t>(characterIndex));
}

static bool decodeFirstUtf8CodePoint(const std::string& text,
                                     uint32_t& codePoint) {
    if (text.empty()) return false;
    const auto byte = [&](size_t index) {
        return static_cast<unsigned char>(text[index]);
    };
    const unsigned char first = byte(0);
    if (first < 0x80) {
        codePoint = first;
        return true;
    }
    auto continuation = [&](size_t index) {
        return index < text.size() && (byte(index) & 0xc0) == 0x80;
    };
    if (first >= 0xc2 && first <= 0xdf && continuation(1)) {
        codePoint = ((first & 0x1f) << 6) | (byte(1) & 0x3f);
        return true;
    }
    if (first >= 0xe0 && first <= 0xef && continuation(1) &&
        continuation(2) && !(first == 0xe0 && byte(1) < 0xa0) &&
        !(first == 0xed && byte(1) >= 0xa0)) {
        codePoint = ((first & 0x0f) << 12) |
                    ((byte(1) & 0x3f) << 6) | (byte(2) & 0x3f);
        return true;
    }
    if (first >= 0xf0 && first <= 0xf4 && continuation(1) &&
        continuation(2) && continuation(3) &&
        !(first == 0xf0 && byte(1) < 0x90) &&
        !(first == 0xf4 && byte(1) > 0x8f)) {
        codePoint = ((first & 0x07) << 18) |
                    ((byte(1) & 0x3f) << 12) |
                    ((byte(2) & 0x3f) << 6) | (byte(3) & 0x3f);
        return true;
    }
    return false;
}

static std::string encodeUtf8CodePoint(uint32_t codePoint) {
    if (codePoint == 0 || codePoint > 0x10ffff ||
        (codePoint >= 0xd800 && codePoint <= 0xdfff)) {
        return "";
    }
    std::string result;
    if (codePoint <= 0x7f) {
        result.push_back(static_cast<char>(codePoint));
    } else if (codePoint <= 0x7ff) {
        result.push_back(static_cast<char>(0xc0 | (codePoint >> 6)));
        result.push_back(static_cast<char>(0x80 | (codePoint & 0x3f)));
    } else if (codePoint <= 0xffff) {
        result.push_back(static_cast<char>(0xe0 | (codePoint >> 12)));
        result.push_back(
            static_cast<char>(0x80 | ((codePoint >> 6) & 0x3f)));
        result.push_back(static_cast<char>(0x80 | (codePoint & 0x3f)));
    } else {
        result.push_back(static_cast<char>(0xf0 | (codePoint >> 18)));
        result.push_back(
            static_cast<char>(0x80 | ((codePoint >> 12) & 0x3f)));
        result.push_back(
            static_cast<char>(0x80 | ((codePoint >> 6) & 0x3f)));
        result.push_back(static_cast<char>(0x80 | (codePoint & 0x3f)));
    }
    return result;
}

static std::vector<std::string> splitUtf8Characters(
    const std::string& text) {
    std::vector<std::string> result;
    const size_t count = utf8CharCount(text);
    result.reserve(count);
    // Split validated UTF-8 in one pass; looking up every character index
    // separately rescans all prefixes and makes long inputs quadratic.
    for (size_t begin = 0; begin < text.size();) {
        size_t end = begin + 1;
        while (end < text.size() &&
               (static_cast<unsigned char>(text[end]) & 0xc0) == 0x80)
            ++end;
        result.push_back(text.substr(begin, end - begin));
        begin = end;
    }
    return result;
}

static std::string trimUtf8Characters(const std::string& text,
                                      const std::string& trimCharacters,
                                      bool trimLeading,
                                      bool trimTrailing) {
    const std::vector<std::string> input = splitUtf8Characters(text);
    const std::vector<std::string> trimSet =
        splitUtf8Characters(trimCharacters);
    const auto shouldTrim = [&](const std::string& character) {
        return std::find(trimSet.begin(), trimSet.end(), character) !=
               trimSet.end();
    };
    size_t begin = 0;
    size_t end = input.size();
    if (trimLeading)
        while (begin < end && shouldTrim(input[begin])) ++begin;
    if (trimTrailing)
        while (end > begin && shouldTrim(input[end - 1])) --end;
    const size_t beginByte = utf8ByteAt(text, begin);
    const size_t endByte = utf8ByteAt(text, end);
    return text.substr(beginByte, endByte - beginByte);
}

static ExprValue evaluateTextSubstring(const std::vector<ExprValue>& args) {
    if (args.empty()) return ExprValue("text", "", true);
    const bool byteaInput = isCanonicalByteaType(args[0].typeName);
    const bool bitInput = isBitStringTypeName(args[0].typeName);
    const char* resultType = byteaInput ? "bytea" : bitInput ? "bit" : "text";
    if (args[0].isNull)
        return ExprValue(resultType, "", true);
    const std::string byteInput = byteaInput
        ? parseByteaOrThrow(args[0]).bytes() : std::string();
    const std::string input = textArgumentValue(args[0]);
    if (args.size() < 2) {
        if (byteaInput) {
            return ExprValue(
                "bytea", ByteaValue::fromBytes(byteInput).toString(), false);
        }
        return ExprValue(bitInput ? "bit" : "text", input, false);
    }
    if (args[1].isNull || (args.size() >= 3 && args[2].isNull))
        return ExprValue(resultType, "", true);

    long long from = 0;
    if (!parseInt64Exact(args[1].value, from))
        return ExprValue("text", "", true);
    const bool hasLength = args.size() >= 3;
    long long length = 0;
    if (hasLength) {
        if (!parseInt64Exact(args[2].value, length))
            return ExprValue("text", "", true);
        if (length < 0) {
            throw DbError("22011", "negative substring length not allowed");
        }
    }

    const size_t total = byteaInput ? byteInput.size()
        : bitInput ? input.size() : utf8CharCount(input);
    const __int128 requestedEnd = hasLength
        ? static_cast<__int128>(from) + length
        : static_cast<__int128>(total) + 1;
    const __int128 requestedStart = std::max<__int128>(from, 1);
    if (requestedStart > static_cast<__int128>(total))
        return ExprValue(resultType,
                         byteaInput ? "\\x" : "", false);

    const size_t beginCharacter =
        static_cast<size_t>(requestedStart - 1);
    __int128 endCharacterWide = requestedEnd - 1;
    if (endCharacterWide < static_cast<__int128>(beginCharacter))
        endCharacterWide = beginCharacter;
    if (endCharacterWide > static_cast<__int128>(total))
        endCharacterWide = total;
    const size_t endCharacter = static_cast<size_t>(endCharacterWide);
    const size_t beginByte = byteaInput || bitInput
        ? beginCharacter : utf8ByteAt(input, beginCharacter);
    const size_t endByte = byteaInput || bitInput
        ? endCharacter : utf8ByteAt(input, endCharacter);
    if (byteaInput) {
        return ExprValue(
            "bytea",
            ByteaValue::fromBytes(
                byteInput.substr(beginByte, endByte - beginByte)).toString(),
            false);
    }
    return ExprValue(
        bitInput ? "bit" : "text",
        input.substr(beginByte, endByte - beginByte), false);
}

static ExprValue evaluateByteaTrim(const std::vector<ExprValue>& args,
                                   bool trimLeading,
                                   bool trimTrailing) {
    if (args.size() < 2) {
        throw std::runtime_error(
            "function does not exist for bytea without a byte set "
            "(SQLSTATE 42883)");
    }
    if (args[0].isNull || args[1].isNull)
        return ExprValue("bytea", "", true);
    std::string bytes = parseByteaOrThrow(args[0]).bytes();
    const std::string trimBytes = parseByteaOrThrow(args[1]).bytes();
    const auto shouldTrim = [&](unsigned char byte) {
        return std::find_if(
                   trimBytes.begin(), trimBytes.end(),
                   [&](unsigned char candidate) { return candidate == byte; }) !=
               trimBytes.end();
    };
    size_t begin = 0;
    size_t end = bytes.size();
    if (trimLeading)
        while (begin < end && shouldTrim(
               static_cast<unsigned char>(bytes[begin]))) ++begin;
    if (trimTrailing)
        while (end > begin && shouldTrim(
               static_cast<unsigned char>(bytes[end - 1]))) --end;
    return ExprValue(
        "bytea",
        ByteaValue::fromBytes(bytes.substr(begin, end - begin)).toString(),
        false);
}

static ExprValue evaluateTextPad(const std::vector<ExprValue>& args,
                                 bool padLeft) {
    if (args.size() < 2 || args[0].isNull || args[1].isNull ||
        (args.size() >= 3 && args[2].isNull)) {
        return ExprValue("text", "", true);
    }
    const int32_t requestedLength = parseInt32Argument(args[1]);
    if (requestedLength <= 0) return ExprValue("text", "", false);

    const size_t targetLength = static_cast<size_t>(requestedLength);
    const std::string input = textArgumentValue(args[0]);
    const size_t inputLength = utf8CharCount(input);
    if (inputLength >= targetLength) {
        return ExprValue(
            "text", input.substr(0, utf8ByteAt(input, targetLength)),
            false);
    }

    const std::string fill = args.size() >= 3
        ? textArgumentValue(args[2]) : " ";
    if (fill.empty()) return ExprValue("text", input, false);
    const std::vector<std::string> fillCharacters = splitUtf8Characters(fill);
    if (fillCharacters.empty())
        return ExprValue("text", input, false);

    const size_t needed = targetLength - inputLength;
    const size_t completeCycles = needed / fillCharacters.size();
    const size_t remainder = needed % fillCharacters.size();
    __int128 paddingBytes =
        static_cast<__int128>(completeCycles) * fill.size();
    for (size_t i = 0; i < remainder; ++i)
        paddingBytes += fillCharacters[i].size();
    if (paddingBytes + input.size() > kMaxTextPayload) {
        throw std::runtime_error(
            "requested text length exceeds the limit (SQLSTATE 54000)");
    }

    std::string padding;
    padding.reserve(static_cast<size_t>(paddingBytes));
    for (size_t i = 0; i < needed; ++i)
        padding += fillCharacters[i % fillCharacters.size()];
    return ExprValue(
        "text", padLeft ? padding + input : input + padding,
        false);
}

static std::string trimStr(const std::string& s) {
    size_t b = 0, e = s.size();
    while (b < e && std::isspace(static_cast<unsigned char>(s[b]))) ++b;
    while (e > b && std::isspace(static_cast<unsigned char>(s[e - 1]))) --e;
    return s.substr(b, e - b);
}

// Split a PostgreSQL array literal '{a,b,...}' into its top-level element
// tokens (raw text, quotes preserved), respecting nested {} and "" quoting.
// Returns false if the text is not a brace-delimited array.
static bool parseArrayElements(const std::string& text, std::vector<std::string>& out) {
    out.clear();
    const auto value=trimStr(text);
    if(value.empty() || (value.front()!='{' && value.front()!='['))return false;
    try{out=sql_array_text::parse(value).elements;return true;}
    catch(const DbError&){return false;}
}

// Strip surrounding double-quotes from an array element token and unescape.
static std::string arrayElemUnquote(const std::string& tok) {
    if (tok.size() >= 2 && tok.front() == '"' && tok.back() == '"') {
        std::string out;
        for (size_t i = 1; i + 1 < tok.size(); ++i) {
            if (tok[i] == '\\' && i + 2 < tok.size()) { out.push_back(tok[++i]); }
            else out.push_back(tok[i]);
        }
        return out;
    }
    return tok;
}

// Quote an array element token if it needs quoting (contains delimiters, braces,
// quotes, leading/trailing space, or is empty / looks like NULL).
static std::string arrayElemQuote(const std::string& v) {
    bool needQuote = v.empty();
    std::string low;
    for (char c : v) low.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
    if (low == "null") needQuote = true;
    for (char c : v) {
        if (c == ',' || c == '{' || c == '}' || c == '"' || c == '\\' ||
            std::isspace(static_cast<unsigned char>(c))) { needQuote = true; break; }
    }
    if (!needQuote) return v;
    std::string out = "\"";
    for (char c : v) {
        if (c == '"' || c == '\\') out.push_back('\\');
        out.push_back(c);
    }
    out += "\"";
    return out;
}

static std::optional<std::vector<size_t>> arrayShapeOf(const std::string& value) {
    std::vector<std::string> elements;
    if(!parseArrayElements(value,elements))return {};
    std::vector<size_t> shape{elements.size()};
    if(elements.empty())return shape;
    const auto first=arrayShapeOf(elements.front());
    for(size_t i=1;i<elements.size();++i){
        const auto child=arrayShapeOf(elements[i]);
        if(child.has_value()!=first.has_value() || (child && *child!=*first))return {};
    }
    if(first)shape.insert(shape.end(),first->begin(),first->end());
    return shape;
}

// JSON value text -> normalized type name ('object'/'array'/'string'/'number'/
// 'boolean'/'null'); empty string for unrecognized input.
static std::string jsonTypeOf(const std::string& s) {
    std::string t = trimStr(s);
    if (t.empty()) return "";
    char c = t[0];
    if (c == '{') return "object";
    if (c == '[') return "array";
    if (c == '"') return "string";
    if (c == 't' || c == 'f') return "boolean";
    if (c == 'n') return "null";
    if (c == '-' || (c >= '0' && c <= '9')) return "number";
    return "";
}

// Split a JSON array/object body into top-level element strings, respecting
// nested {}/[] and "" quoting. open/close are the delimiter braces.
static bool jsonTopLevelSplit(const std::string& s, char open, char close,
                              std::vector<std::string>& out) {
    out.clear();
    std::string t = trimStr(s);
    if (t.size() < 2 || t.front() != open || t.back() != close) return false;
    std::string inner = t.substr(1, t.size() - 2);
    if (trimStr(inner).empty()) return true;
    int depth = 0;
    bool inQ = false;
    std::string cur;
    for (size_t i = 0; i < inner.size(); ++i) {
        char c = inner[i];
        if (inQ) {
            cur.push_back(c);
            if (c == '\\' && i + 1 < inner.size()) cur.push_back(inner[++i]);
            else if (c == '"') inQ = false;
        } else if (c == '"') {
            inQ = true; cur.push_back(c);
        } else if (c == '{' || c == '[') {
            ++depth; cur.push_back(c);
        } else if (c == '}' || c == ']') {
            --depth; cur.push_back(c);
        } else if (c == ',' && depth == 0) {
            out.push_back(trimStr(cur)); cur.clear();
        } else {
            cur.push_back(c);
        }
    }
    out.push_back(trimStr(cur));
    return true;
}

// JSONB equality is structural, not output-text equality. Parse with an
// explicit stack so deeply nested, valid values cannot recurse in C++.
static bool jsonbArrayElementEqual(const std::string& first,const std::string& second) {
    struct Node {
        char kind = 0;
        std::string scalar;
        std::vector<size_t> values;
        std::map<std::string,size_t> members;
    };
    struct Tree {std::vector<Node> nodes;size_t root=0;};
    const auto parse=[](const std::string& input) {
        Tree tree;size_t cursor=0;
        struct Frame {size_t node;bool afterValue=false;bool afterComma=false;};
        std::vector<Frame> frames;
        const auto bad=[](){throw DbError("22P02","invalid input syntax for jsonb array element");};
        const auto whitespace=[&](){
            while(cursor<input.size() && std::isspace(static_cast<unsigned char>(input[cursor])))++cursor;
        };
        const auto string=[&]() {
            if(cursor>=input.size() || input[cursor]!='"')bad();
            const auto begin=cursor++;
            bool closed=false;
            while(cursor<input.size()) {
                const char ch=input[cursor++];
                if(ch=='\\') {if(cursor==input.size())bad();++cursor;}
                else if(ch=='"'){closed=true;break;}
            }
            std::string decoded;
            if(!closed || !jsonUnquoteString(input.substr(begin,cursor-begin),decoded))bad();
            return decoded;
        };
        const auto value=[&]() {
            whitespace();if(cursor==input.size())bad();
            Node node;const char token=input[cursor];
            if(token=='{' || token=='[') {node.kind=token;++cursor;}
            else if(token=='"') {node.kind='"';node.scalar=string();}
            else {
                const auto begin=cursor;
                while(cursor<input.size() && input[cursor]!=',' && input[cursor]!=']' &&
                      input[cursor]!='}' && !std::isspace(static_cast<unsigned char>(input[cursor])))++cursor;
                node.scalar=input.substr(begin,cursor-begin);
                if(node.scalar=="true" || node.scalar=="false")node.kind='b';
                else if(node.scalar=="null")node.kind='z';
                else {
                    const auto number=tryParseNumeric(node.scalar);
                    if(!number)bad();
                    node.kind='d';
                }
            }
            const auto index=tree.nodes.size();tree.nodes.push_back(std::move(node));
            if(token=='{' || token=='[')frames.push_back({index});
            return index;
        };
        tree.root=value();
        while(!frames.empty()) {
            whitespace();if(cursor==input.size())bad();
            const auto parent=frames.back().node;
            const bool object=tree.nodes[parent].kind=='{';
            const char close=object?'}':']';
            if(input[cursor]==close) {
                if(frames.back().afterComma)bad();
                ++cursor;frames.pop_back();continue;
            }
            if(frames.back().afterValue) {
                if(input[cursor++]!=',')bad();
                frames.back().afterValue=false;frames.back().afterComma=true;continue;
            }
            std::string key;
            if(object) {
                key=string();whitespace();
                if(cursor==input.size() || input[cursor++]!=':')bad();
            }
            frames.back().afterValue=true;frames.back().afterComma=false;
            const auto child=value();
            if(object)tree.nodes[parent].members[std::move(key)]=child; // last duplicate wins
            else tree.nodes[parent].values.push_back(child);
        }
        whitespace();if(cursor!=input.size())bad();
        return tree;
    };
    const auto left=parse(first),right=parse(second);
    std::vector<std::pair<size_t,size_t>> pending={{left.root,right.root}};
    while(!pending.empty()) {
        const auto indices=pending.back();pending.pop_back();
        const auto& a=left.nodes[indices.first];const auto& b=right.nodes[indices.second];
        if(a.kind!=b.kind)return false;
        if(a.kind=='d') {
            const auto x=tryParseNumeric(a.scalar),y=tryParseNumeric(b.scalar);
            if(!x || !y || *x!=*y)return false;
        } else if(a.kind=='[') {
            if(a.values.size()!=b.values.size())return false;
            for(size_t i=0;i<a.values.size();++i)pending.emplace_back(a.values[i],b.values[i]);
        } else if(a.kind=='{') {
            if(a.members.size()!=b.members.size())return false;
            auto x=a.members.begin(),y=b.members.begin();
            for(;x!=a.members.end();++x,++y) {
                if(x->first!=y->first)return false;
                pending.emplace_back(x->second,y->second);
            }
        } else if(a.scalar!=b.scalar)return false;
    }
    return true;
}

static std::string jsonQuoteStr(const std::string& v) {
    std::string out = "\"";
    static constexpr char hex[] = "0123456789abcdef";
    for (unsigned char c : v) {
        switch (c) {
            case '"': out += "\\\""; break;
            case '\\': out += "\\\\"; break;
            case '\b': out += "\\b"; break;
            case '\f': out += "\\f"; break;
            case '\n': out += "\\n"; break;
            case '\r': out += "\\r"; break;
            case '\t': out += "\\t"; break;
            default:
                if (c < 0x20) {
                    out += "\\u00";
                    out.push_back(hex[c >> 4]);
                    out.push_back(hex[c & 0x0f]);
                } else {
                    out.push_back(static_cast<char>(c));
                }
                break;
        }
    }
    out += "\"";
    return out;
}

static bool jsonUnquoteString(const std::string& token, std::string& out) {
    const std::string text = trimStr(token);
    if (text.size() < 2 || text.front() != '"' || text.back() != '"')
        return false;

    auto parseHexUnit = [&](size_t begin, uint32_t& value) {
        if (begin + 4 > text.size() - 1) return false;
        value = 0;
        for (size_t i = begin; i < begin + 4; ++i) {
            const char c = text[i];
            uint32_t digit = 0;
            if (c >= '0' && c <= '9') digit = static_cast<uint32_t>(c - '0');
            else if (c >= 'a' && c <= 'f') digit = static_cast<uint32_t>(c - 'a' + 10);
            else if (c >= 'A' && c <= 'F') digit = static_cast<uint32_t>(c - 'A' + 10);
            else return false;
            value = (value << 4) | digit;
        }
        return true;
    };

    out.clear();
    for (size_t i = 1; i + 1 < text.size(); ++i) {
        const unsigned char c = static_cast<unsigned char>(text[i]);
        if (c != '\\') {
            if (c < 0x20) return false;
            out.push_back(static_cast<char>(c));
            continue;
        }
        if (++i >= text.size() - 1) return false;
        switch (text[i]) {
            case '"': out.push_back('"'); break;
            case '\\': out.push_back('\\'); break;
            case '/': out.push_back('/'); break;
            case 'b': out.push_back('\b'); break;
            case 'f': out.push_back('\f'); break;
            case 'n': out.push_back('\n'); break;
            case 'r': out.push_back('\r'); break;
            case 't': out.push_back('\t'); break;
            case 'u': {
                uint32_t codePoint = 0;
                if (!parseHexUnit(i + 1, codePoint)) return false;
                i += 4;
                if (codePoint >= 0xd800 && codePoint <= 0xdbff) {
                    if (i + 6 >= text.size() || text[i + 1] != '\\' ||
                        text[i + 2] != 'u') {
                        return false;
                    }
                    uint32_t low = 0;
                    if (!parseHexUnit(i + 3, low) || low < 0xdc00 ||
                        low > 0xdfff) {
                        return false;
                    }
                    codePoint = 0x10000 + ((codePoint - 0xd800) << 10) +
                                (low - 0xdc00);
                    i += 6;
                } else if (codePoint >= 0xdc00 && codePoint <= 0xdfff) {
                    return false;
                }
                const std::string encoded = encodeUtf8CodePoint(codePoint);
                if (encoded.empty()) return false;
                out += encoded;
                break;
            }
            default: return false;
        }
    }
    return true;
}

// Render an ExprValue as a compact JSON value.
static std::string toJsonValue(const ExprValue& v) {
    if (v.isNull) return "null";
    std::string t = v.typeName;
    for (char& c : t) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    const bool arrayType = t == "array" ||
        (t.size() >= 2 && t.compare(t.size() - 2, 2, "[]") == 0);
    if (arrayType) {
        std::string elementType = "text";
        if (t != "array") {
            elementType = t;
            while (elementType.size() >= 2 &&
                   elementType.compare(elementType.size() - 2, 2, "[]") == 0) {
                elementType.resize(elementType.size() - 2);
            }
        }
        std::function<std::optional<std::string>(const std::string&)> render =
            [&](const std::string& array) -> std::optional<std::string> {
                std::vector<std::string> elements;
                if (!parseArrayElements(array, elements)) return std::nullopt;
                std::string result = "[";
                for (size_t i = 0; i < elements.size(); ++i) {
                    if (i) result += ",";
                    std::vector<std::string> nested;
                    if (parseArrayElements(elements[i], nested)) {
                        const auto nestedJson = render(elements[i]);
                        if (!nestedJson) return std::nullopt;
                        result += *nestedJson;
                        continue;
                    }
                    const std::string token = trimStr(elements[i]);
                    const bool quoted = token.size() >= 2 &&
                        token.front() == '"' && token.back() == '"';
                    const bool elementIsNull =
                        !quoted && toLower(token) == "null";
                    result += toJsonValue(ExprValue(
                        elementType, arrayElemUnquote(token), elementIsNull));
                }
                result += "]";
                return result;
            };
        const auto result = render(v.value);
        return result ? *result : jsonQuoteStr(v.value);
    }
    if (t == "boolean" || t == "bool") {
        std::string lv = v.value;
        for (char& c : lv) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
        return (lv == "t" || lv == "true" || lv == "1") ? "true" : "false";
    }
    bool numeric = (t.find("int") != std::string::npos) || t == "numeric" || t == "decimal" ||
                   t.find("double") != std::string::npos || t == "real" || t == "float" ||
                   t == "smallint" || t == "bigint";
    if (numeric && !v.value.empty()) {
        const auto parsed = tryParseNumeric(v.value);
        if (parsed && !parsed->isFinite())
            return jsonQuoteStr(parsed->toString());
        return v.value;
    }
    if (t == "json" || t == "jsonb") return v.value;  // already JSON
    return jsonQuoteStr(v.value);
}

// Navigate one level into a JSON value: by key for an object member, or by
// integer index for an array element. Returns false if the step does not apply.
static bool jsonStep(const std::string& cur, const std::string& key, std::string& out) {
    std::string t = trimStr(cur);
    if (t.empty()) return false;
    if (t.front() == '{') {
        std::vector<std::string> members;
        if (!jsonTopLevelSplit(t, '{', '}', members)) return false;
        bool found = false;
        for (const auto& m : members) {
            // Split "key": value at the first top-level colon (honoring quotes).
            bool inQ = false;
            size_t colon = std::string::npos;
            for (size_t i = 0; i < m.size(); ++i) {
                char c = m[i];
                if (inQ) { if (c == '\\' && i + 1 < m.size()) ++i; else if (c == '"') inQ = false; }
                else if (c == '"') inQ = true;
                else if (c == ':') { colon = i; break; }
            }
            if (colon == std::string::npos) continue;
            std::string k = trimStr(m.substr(0, colon));
            std::string ku = k;
            if (k.size() >= 2 && k.front() == '"' && k.back() == '"' &&
                !jsonUnquoteString(k, ku)) {
                continue;
            }
            if (ku == key) {
                out = trimStr(m.substr(colon + 1));
                found = true;
            }
        }
        return found;
    }
    if (t.front() == '[') {
        std::vector<std::string> elems;
        if (!jsonTopLevelSplit(t, '[', ']', elems)) return false;
        long idx = 0;
        try { size_t pos = 0; idx = std::stol(key, &pos); if (pos != key.size()) return false; }
        catch (...) { return false; }
        size_t actualIndex = 0;
        if (idx < 0) {
            const auto distanceFromEnd =
                static_cast<unsigned long long>(-(idx + 1)) + 1;
            if (distanceFromEnd > elems.size()) return false;
            actualIndex = elems.size() -
                          static_cast<size_t>(distanceFromEnd);
        } else {
            if (static_cast<unsigned long long>(idx) >= elems.size())
                return false;
            actualIndex = static_cast<size_t>(idx);
        }
        out = elems[actualIndex];
        return true;
    }
    return false;
}

// Build a std::regex from a PostgreSQL-style pattern + flags ('i' case-insensitive,
// 'g' handled by the caller). Uses ECMAScript syntax (close to POSIX ERE for
// common patterns). Sets ok=false on a malformed pattern.
static std::regex buildRegex(const std::string& pattern, const std::string& flags, bool& ok) {
    auto f = std::regex::ECMAScript;
    for (char c : flags) {
        if (c == 'i') f |= std::regex::icase;
        else if (c == 'm') f |= std::regex::multiline;
    }
    ok = true;
    try {
        return std::regex(pattern, f);
    } catch (...) {
        ok = false;
        return std::regex();
    }
}

[[noreturn]] static void throwInvalidRegularExpression() {
    throw std::runtime_error(
        "invalid regular expression (SQLSTATE 2201B)");
}

static int64_t parsePositiveRegexParameter(const ExprValue& value,
                                           const std::string& name) {
    long long parsed = 0;
    if (!parseInt64Exact(value.value, parsed) || parsed < 1) {
        throw std::runtime_error(
            "invalid value for parameter \"" + name + "\": " +
            value.value + " (SQLSTATE 22023)");
    }
    return parsed;
}

static void validateRegexOptions(const std::string& options,
                                 bool allowGlobal,
                                 const std::string& function) {
    static const std::string validOptions = "bceimnpqstwx";
    for (char option : options) {
        if (option == 'g') {
            if (!allowGlobal) {
                throw std::runtime_error(
                    function + "() does not support the global option "
                    "(SQLSTATE 22023)");
            }
            continue;
        }
        if (validOptions.find(option) == std::string::npos) {
            throw std::runtime_error(
                "invalid regular expression option: \"" +
                std::string(1, option) + "\" (SQLSTATE 22023)");
        }
    }
}

// Translate a PostgreSQL replacement string (\1..\9 backrefs, \& whole match,
// \\ literal backslash) into the std::regex_replace ($1, $&) form, escaping any
// literal '$'.
static std::string translateReplacement(const std::string& repl) {
    std::string out;
    for (size_t i = 0; i < repl.size(); ++i) {
        char c = repl[i];
        if (c == '\\' && i + 1 < repl.size()) {
            char n = repl[i + 1];
            if (n >= '0' && n <= '9') { out.push_back('$'); out.push_back(n); ++i; }
            else if (n == '&') { out += "$&"; ++i; }
            else if (n == '\\') { out.push_back('\\'); ++i; }
            else { out.push_back(n); ++i; }
        } else if (c == '$') {
            out += "$$";  // escape literal $ for std::regex_replace
        } else {
            out.push_back(c);
        }
    }
    return out;
}

// Parsed pieces of a range literal: 'empty' or '[lo,hi)' style.
struct RangeParts {
    bool valid = false;
    bool empty = false;
    bool loInc = false, hiInc = false;   // inclusive bound flags
    bool loInf = false, hiInf = false;   // unbounded (infinite) flags
    std::string lo, hi;                  // bound text (unquoted), empty if infinite
};

static RangeParts parseRangeLiteral(const std::string& text) {
    RangeParts r;
    std::string s = trimStr(text);
    std::string low = s;
    for (char& c : low) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    if (low == "empty") { r.valid = true; r.empty = true; return r; }
    if (s.size() < 3) return r;  // need at least "[,]"
    char f = s.front(), b = s.back();
    if ((f != '[' && f != '(') || (b != ']' && b != ')')) return r;
    r.loInc = (f == '[');
    r.hiInc = (b == ']');
    std::string inner = s.substr(1, s.size() - 2);
    // Split at the top-level comma, honoring double quotes.
    bool inQ = false;
    size_t comma = std::string::npos;
    for (size_t i = 0; i < inner.size(); ++i) {
        char c = inner[i];
        if (inQ) { if (c == '\\' && i + 1 < inner.size()) ++i; else if (c == '"') inQ = false; }
        else if (c == '"') inQ = true;
        else if (c == ',') { comma = i; break; }
    }
    if (comma == std::string::npos) return r;
    auto unq = [](std::string v) {
        v = trimStr(v);
        if (v.size() >= 2 && v.front() == '"' && v.back() == '"') {
            std::string o;
            for (size_t i = 1; i + 1 < v.size(); ++i) {
                if (v[i] == '\\' && i + 2 < v.size()) o.push_back(v[++i]);
                else o.push_back(v[i]);
            }
            return o;
        }
        return v;
    };
    r.lo = unq(inner.substr(0, comma));
    r.hi = unq(inner.substr(comma + 1));
    r.loInf = r.lo.empty();
    r.hiInf = r.hi.empty();
    r.valid = true;
    return r;
}

static ExprValue castToIntegerRange(const ExprValue& value,
                                    const std::string& targetType) {
    const RangeParts range = parseRangeLiteral(value.value);
    if (!range.valid) {
        throw std::runtime_error(
            "invalid input syntax for type " + targetType + ": '" +
            value.value + "' (SQLSTATE 22P02)");
    }
    if (range.empty) return ExprValue(targetType, "empty", false);

    const int64_t minimum = targetType == "int4range"
        ? std::numeric_limits<int32_t>::min()
        : std::numeric_limits<int64_t>::min();
    const int64_t maximum = targetType == "int4range"
        ? std::numeric_limits<int32_t>::max()
        : std::numeric_limits<int64_t>::max();
    const auto parseBound = [&](const std::string& text) {
        int64_t parsed = 0;
        const SignedIntegerParseResult status =
            parseSignedInteger(text, parsed);
        if (status == SignedIntegerParseResult::Invalid) {
            throw std::runtime_error(
                "invalid input syntax for type " + targetType + ": '" +
                value.value + "' (SQLSTATE 22P02)");
        }
        if (status == SignedIntegerParseResult::OutOfRange ||
            parsed < minimum || parsed > maximum) {
            throw std::runtime_error(
                std::string(targetType == "int4range" ? "integer" : "bigint") +
                " out of range (SQLSTATE 22003)");
        }
        return parsed;
    };

    int64_t lower = 0;
    int64_t upper = 0;
    if (!range.loInf) lower = parseBound(range.lo);
    if (!range.hiInf) upper = parseBound(range.hi);
    if (!range.loInf && !range.hiInf) {
        if (lower > upper) {
            throw std::runtime_error(
                "range lower bound must be less than or equal to range "
                "upper bound (SQLSTATE 22000)");
        }
        if (lower == upper && !(range.loInc && range.hiInc))
            return ExprValue(targetType, "empty", false);
    }

    if (!range.loInf && !range.loInc) {
        if (lower == maximum) {
            throw std::runtime_error(
                std::string(targetType == "int4range" ? "integer" : "bigint") +
                " out of range (SQLSTATE 22003)");
        }
        ++lower;
    }
    if (!range.hiInf && range.hiInc) {
        if (upper == maximum) {
            throw std::runtime_error(
                std::string(targetType == "int4range" ? "integer" : "bigint") +
                " out of range (SQLSTATE 22003)");
        }
        ++upper;
    }
    if (!range.loInf && !range.hiInf && lower >= upper)
        return ExprValue(targetType, "empty", false);

    const std::string result =
        std::string(range.loInf ? "(" : "[") +
        (range.loInf ? "" : std::to_string(lower)) + "," +
        (range.hiInf ? "" : std::to_string(upper)) + ")";
    return ExprValue(targetType, result, false);
}

static ExprValue castToNumericRange(const ExprValue& value) {
    const RangeParts range = parseRangeLiteral(value.value);
    if (!range.valid) {
        throw std::runtime_error(
            "invalid input syntax for type numrange: '" + value.value +
            "' (SQLSTATE 22P02)");
    }
    if (range.empty) return ExprValue("numrange", "empty", false);

    std::optional<Numeric> lower;
    std::optional<Numeric> upper;
    try {
        if (!range.loInf) lower.emplace(range.lo);
        if (!range.hiInf) upper.emplace(range.hi);
    } catch (const std::invalid_argument& error) {
        const std::string message = error.what();
        if (message.find("exceeds maximum") != std::string::npos ||
            message.find("out of range") != std::string::npos) {
            throw std::runtime_error(
                "numeric value out of range (SQLSTATE 22003)");
        }
        throw std::runtime_error(
            "invalid input syntax for type numeric (SQLSTATE 22P02)");
    }

    if (lower && upper) {
        if (*lower > *upper) {
            throw std::runtime_error(
                "range lower bound must be less than or equal to range "
                "upper bound (SQLSTATE 22000)");
        }
        if (*lower == *upper && !(range.loInc && range.hiInc))
            return ExprValue("numrange", "empty", false);
    }

    const std::string result =
        std::string(range.loInf ? "(" : (range.loInc ? "[" : "(")) +
        (lower ? lower->toString() : "") + "," +
        (upper ? upper->toString() : "") +
        (range.hiInf ? ")" : (range.hiInc ? "]" : ")"));
    return ExprValue("numrange", result, false);
}

static ExprValue castToDateRange(const ExprValue& value) {
    const RangeParts range = parseRangeLiteral(value.value);
    if (!range.valid) {
        throw std::runtime_error(
            "invalid input syntax for type daterange: '" + value.value +
            "' (SQLSTATE 22P02)");
    }
    if (range.empty) return ExprValue("daterange", "empty", false);

    const auto parseBound = [](const std::string& text) -> int64_t {
        const auto key = toLower(text);
        if (key == "-infinity") return INT64_MIN;
        if (key == "infinity") return INT64_MAX;
        const Date date(text.c_str());
        if (!date.year) throw DbError("22008", "date/time field value out of range: '" + text + "'");
        return date.convert();
    };
    const auto finite = [](int64_t value) { return value != INT64_MIN && value != INT64_MAX; };
    auto lower = range.loInf ? INT64_MIN : parseBound(range.lo);
    auto upper = range.hiInf ? INT64_MAX : parseBound(range.hi);
    bool lowerInclusive = !range.loInf && range.loInc;
    bool upperInclusive = !range.hiInf && range.hiInc;
    const auto empty = [&] {
        return !range.loInf && !range.hiInf && lower == upper && !(lowerInclusive && upperInclusive);
    };
    if (lower > upper)
        throw DbError("22000", "range lower bound must be less than or equal to range upper bound");
    if (empty()) return ExprValue("daterange", "empty", false);
    // An explicit infinity is a date value. Only finite dates are advanced
    // when making the discrete range inclusive below and exclusive above.
    if (!lowerInclusive && finite(lower)) { ++lower; lowerInclusive = true; }
    if (upperInclusive && finite(upper)) { ++upper; upperInclusive = false; }
    if (empty()) return ExprValue("daterange", "empty", false);
    const auto renderBound = [](int64_t days) -> std::string {
        if (days == INT64_MIN) return "-infinity";
        if (days == INT64_MAX) return "infinity";
        const auto date = DISCONV(days);
        if (!date.year) throw DbError("22008", "date out of range");
        return str(date);
    };
    const std::string result = std::string(lowerInclusive ? "[" : "(") +
        (range.loInf ? "" : renderBound(lower)) + "," +
        (range.hiInf ? "" : renderBound(upper)) + (upperInclusive ? "]" : ")");
    return ExprValue("daterange", result, false);
}

static ExprValue castToTimestampRange(const ExprValue& value,
                                      const std::string& targetType) {
    const RangeParts range = parseRangeLiteral(value.value);
    if (!range.valid) {
        throw std::runtime_error(
            "invalid input syntax for type " + targetType + ": '" +
            value.value + "' (SQLSTATE 22P02)");
    }
    if (range.empty) return ExprValue(targetType, "empty", false);

    const std::string subtype = targetType == "tstzrange"
        ? "timestamptz" : "timestamp";
    std::optional<std::string> lower;
    std::optional<std::string> upper;
    if (!range.loInf) {
        lower = castToTimestamp(
            ExprValue("text", range.lo, false), subtype).value;
    }
    if (!range.hiInf) {
        upper = castToTimestamp(
            ExprValue("text", range.hi, false), subtype).value;
    }

    const auto compareBounds = [](std::string left, std::string right) {
        const std::string leftLower = toLower(left);
        const std::string rightLower = toLower(right);
        if (leftLower == rightLower) return 0;
        if (leftLower == "-infinity" || rightLower == "infinity") return -1;
        if (leftLower == "infinity" || rightLower == "-infinity") return 1;

        const auto fixedPrecision = [](std::string timestamp) {
            if (timestamp.size() >= 3 &&
                timestamp.compare(timestamp.size() - 3, 3, "+00") == 0) {
                timestamp.resize(timestamp.size() - 3);
            }
            const size_t dot = timestamp.find('.', 11);
            if (dot == std::string::npos) {
                timestamp += ".000000";
            } else {
                const size_t digits = timestamp.size() - dot - 1;
                if (digits < 6) timestamp.append(6 - digits, '0');
            }
            return timestamp;
        };
        left = fixedPrecision(std::move(left));
        right = fixedPrecision(std::move(right));
        return left < right ? -1 : (left > right ? 1 : 0);
    };

    if (lower && upper) {
        const int comparison = compareBounds(*lower, *upper);
        if (comparison > 0) {
            throw std::runtime_error(
                "range lower bound must be less than or equal to range "
                "upper bound (SQLSTATE 22000)");
        }
        if (comparison == 0 && !(range.loInc && range.hiInc))
            return ExprValue(targetType, "empty", false);
    }

    const auto emitBound = [](const std::string& bound) {
        if (bound.find_first_of(" ,\\\"") == std::string::npos)
            return bound;
        std::string output = "\"";
        for (const char c : bound) {
            if (c == '\\' || c == '"') output.push_back('\\');
            output.push_back(c);
        }
        output.push_back('"');
        return output;
    };
    const std::string result =
        std::string(range.loInf ? "(" : (range.loInc ? "[" : "(")) +
        (lower ? emitBound(*lower) : "") + "," +
        (upper ? emitBound(*upper) : "") +
        (range.hiInf ? ")" : (range.hiInc ? "]" : ")"));
    return ExprValue(targetType, result, false);
}

static bool typeIsRange(const std::string& typeName) {
    std::string t = typeName;
    for (char& c : t) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    return t.find("range") != std::string::npos;
}

static std::string rangeBoundType(const std::string& typeName) {
    const std::string type = toLower(typeName);
    if (type == "int4range") return "integer";
    if (type == "int8range") return "bigint";
    if (type == "daterange") return "date";
    if (type == "tsrange") return "timestamp";
    if (type == "tstzrange") return "timestamptz";
    // numrange and user-defined ranges historically use numeric bounds in
    // this evaluator when subtype metadata is unavailable.
    return "numeric";
}

std::optional<bool> ExprEvaluator::rangesOverlap(const ExprValue& left,
                                                 const ExprValue& right) {
    if (left.isNull || right.isNull) return std::nullopt;
    if (toLower(left.typeName) != toLower(right.typeName)) return std::nullopt;

    const RangeParts lhs = parseRangeLiteral(left.value);
    const RangeParts rhs = parseRangeLiteral(right.value);
    if (!lhs.valid || !rhs.valid) return std::nullopt;
    if (lhs.empty || rhs.empty) return false;

    const std::string boundType = rangeBoundType(left.typeName);
    const auto compareBounds = [&](const std::string& a,
                                   const std::string& b) {
        return compareValues(ExprValue(boundType, a, false),
                             ExprValue(boundType, b, false));
    };

    if (!lhs.hiInf && !rhs.loInf) {
        const int comparison = compareBounds(lhs.hi, rhs.lo);
        if (comparison < 0 ||
            (comparison == 0 && !(lhs.hiInc && rhs.loInc))) {
            return false;
        }
    }
    if (!rhs.hiInf && !lhs.loInf) {
        const int comparison = compareBounds(rhs.hi, lhs.lo);
        if (comparison < 0 ||
            (comparison == 0 && !(rhs.hiInc && lhs.loInc))) {
            return false;
        }
    }
    return true;
}

std::optional<bool> ExprEvaluator::rangeContains(const ExprValue& container,
                                                 const ExprValue& contained) {
    if (container.isNull || contained.isNull) return std::nullopt;

    const RangeParts outer = parseRangeLiteral(container.value);
    if (!outer.valid) return std::nullopt;
    const std::string boundType = rangeBoundType(container.typeName);
    const auto compareBoundTo = [&](const std::string& bound,
                                    const ExprValue& value) {
        return compareValues(ExprValue(boundType, bound, false), value);
    };

    if (!typeIsRange(contained.typeName)) {
        if (outer.empty) return false;
        if (!outer.loInf) {
            const int comparison = compareBoundTo(outer.lo, contained);
            if (comparison > 0 || (comparison == 0 && !outer.loInc))
                return false;
        }
        if (!outer.hiInf) {
            const int comparison = compareBoundTo(outer.hi, contained);
            if (comparison < 0 || (comparison == 0 && !outer.hiInc))
                return false;
        }
        return true;
    }

    if (toLower(container.typeName) != toLower(contained.typeName))
        return std::nullopt;
    const RangeParts inner = parseRangeLiteral(contained.value);
    if (!inner.valid) return std::nullopt;
    if (inner.empty) return true;
    if (outer.empty) return false;

    if (!outer.loInf) {
        if (inner.loInf) return false;
        const int comparison = compareBoundTo(
            outer.lo, ExprValue(boundType, inner.lo, false));
        if (comparison > 0 ||
            (comparison == 0 && inner.loInc && !outer.loInc)) {
            return false;
        }
    }
    if (!outer.hiInf) {
        if (inner.hiInf) return false;
        const int comparison = compareBoundTo(
            outer.hi, ExprValue(boundType, inner.hi, false));
        if (comparison < 0 ||
            (comparison == 0 && inner.hiInc && !outer.hiInc)) {
            return false;
        }
    }
    return true;
}

// quote_ident, format %I and catalog name output share the parser's
// ASCII/keyword-aware identifier renderer. Data strings use separate quoting.
static std::string sqlQuoteIdent(const std::string& s) {
    return SQLParser::quoteIdentifier(s);
}

// SQL string-literal quoting (quote_literal / format %L): single-quote, doubling
// embedded quotes.
static std::string sqlQuoteLiteral(const std::string& s) {
    const bool escapeSyntax = s.find('\\') != std::string::npos;
    std::string out = escapeSyntax ? "E'" : "'";
    for (char c : s) {
        if (c == '\'') out += "''";
        else if (c == '\\') out += "\\\\";
        else out.push_back(c);
    }
    out += "'";
    return out;
}

// to_char(date/timestamp, fmt): format an ISO 'YYYY-MM-DD[ HH:MM:SS]' (or a
// time-only 'HH:MM:SS') value per a PostgreSQL-style template. Supported tokens
// (case-insensitive match; letter tokens honour the casing of the template):
//   YYYY YYY YY Y · MM · MON Mon mon · MONTH Month month · DD · DDD · D ·
//   DAY Day day · DY Dy dy · HH HH12 HH24 · MI · SS · AM PM am pm · Q · WW
// Double-quoted runs are emitted verbatim; any other char passes through.
// Note: month/day names are NOT blank-padded to a fixed width (PostgreSQL pads
// MONTH/DAY to 9 chars by default); the natural-width form is returned.
static std::string formatDateTime(const std::string& src, const std::string& fmt) {
    auto num = [&](size_t off, size_t len) -> int {
        if (src.size() < off + len) return 0;
        int v = 0;
        for (size_t i = off; i < off + len; ++i) {
            char c = src[i];
            if (c < '0' || c > '9') return 0;
            v = v * 10 + (c - '0');
        }
        return v;
    };
    bool hasDate = src.size() >= 10 && src[4] == '-' && src[7] == '-';
    int y, mo, d, h, mi, se;
    if (hasDate) {
        y = num(0, 4); mo = num(5, 2); d = num(8, 2);
        h = num(11, 2); mi = num(14, 2); se = num(17, 2);
    } else {
        // Time-only 'HH:MM:SS'.
        y = mo = d = 0;
        h = num(0, 2); mi = num(3, 2); se = num(6, 2);
    }

    static const char* MON_FULL[] = {"January", "February", "March", "April",
        "May", "June", "July", "August", "September", "October", "November", "December"};
    static const char* MON_ABBR[] = {"Jan", "Feb", "Mar", "Apr", "May", "Jun",
        "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"};
    static const char* DAY_FULL[] = {"Sunday", "Monday", "Tuesday", "Wednesday",
        "Thursday", "Friday", "Saturday"};
    static const char* DAY_ABBR[] = {"Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"};

    // Sakamoto's day-of-week: 0=Sunday .. 6=Saturday.
    auto dow = [&]() -> int {
        static const int t[] = {0, 3, 2, 5, 0, 3, 5, 1, 4, 6, 2, 4};
        int yy = y - (mo < 3 ? 1 : 0);
        int w = (yy + yy / 4 - yy / 100 + yy / 400 + t[(mo > 0 ? mo : 1) - 1] + d) % 7;
        return (w < 0) ? w + 7 : w;
    };
    auto doy = [&]() -> int {
        Date cur(y, mo, d), jan1(y, 1, 1);
        return (cur.year != 0 && jan1.year != 0)
                   ? static_cast<int>(cur.convert() - jan1.convert() + 1) : 0;
    };
    // Casing style derived from a matched token: 1=UPPER, 2=Capitalized, 3=lower.
    auto styleOf = [&](size_t pos, size_t len) -> int {
        bool allUpper = true, allLower = true;
        for (size_t i = pos; i < pos + len && i < fmt.size(); ++i) {
            unsigned char c = static_cast<unsigned char>(fmt[i]);
            if (std::isalpha(c)) {
                if (std::islower(c)) allUpper = false;
                if (std::isupper(c)) allLower = false;
            }
        }
        if (allUpper) return 1;
        if (allLower) return 3;
        return 2;
    };
    auto recase = [](std::string s, int style) {
        if (style == 1)
            for (char& c : s) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        else if (style == 3)
            for (char& c : s) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
        else if (style == 2)
            for (size_t i = 0; i < s.size(); ++i)
                s[i] = static_cast<char>(i == 0 ? std::toupper(static_cast<unsigned char>(s[i]))
                                                : std::tolower(static_cast<unsigned char>(s[i])));
        return s;
    };
    auto matches = [&](size_t pos, const char* kw) -> bool {
        size_t n = std::strlen(kw);
        if (pos + n > fmt.size()) return false;
        for (size_t i = 0; i < n; ++i)
            if (std::tolower(static_cast<unsigned char>(fmt[pos + i])) !=
                std::tolower(static_cast<unsigned char>(kw[i])))
                return false;
        return true;
    };
    auto hh12 = [&]() { int x = h % 12; return x == 0 ? 12 : x; };

    char buf[16];
    std::string out;
    size_t i = 0;
    while (i < fmt.size()) {
        char c = fmt[i];
        if (c == '"') {  // quoted literal run
            ++i;
            while (i < fmt.size() && fmt[i] != '"') out.push_back(fmt[i++]);
            if (i < fmt.size()) ++i;  // skip closing quote
            continue;
        }
        // Longest token first so HH24 beats HH, MONTH beats MON beats MM, etc.
        if (matches(i, "HH24")) { std::snprintf(buf, sizeof buf, "%02d", h); out += buf; i += 4; continue; }
        if (matches(i, "HH12")) { std::snprintf(buf, sizeof buf, "%02d", hh12()); out += buf; i += 4; continue; }
        if (matches(i, "YYYY")) { std::snprintf(buf, sizeof buf, "%04d", y); out += buf; i += 4; continue; }
        if (matches(i, "MONTH")) { out += recase(MON_FULL[(mo >= 1 && mo <= 12) ? mo - 1 : 0], styleOf(i, 5)); i += 5; continue; }
        if (matches(i, "MON")) { out += recase(MON_ABBR[(mo >= 1 && mo <= 12) ? mo - 1 : 0], styleOf(i, 3)); i += 3; continue; }
        if (matches(i, "DAY")) { out += recase(DAY_FULL[dow()], styleOf(i, 3)); i += 3; continue; }
        if (matches(i, "DDD")) { std::snprintf(buf, sizeof buf, "%03d", doy()); out += buf; i += 3; continue; }
        if (matches(i, "YYY")) { std::snprintf(buf, sizeof buf, "%03d", y % 1000); out += buf; i += 3; continue; }
        if (matches(i, "DY")) { out += recase(DAY_ABBR[dow()], styleOf(i, 2)); i += 2; continue; }
        if (matches(i, "YY")) { std::snprintf(buf, sizeof buf, "%02d", y % 100); out += buf; i += 2; continue; }
        if (matches(i, "MM")) { std::snprintf(buf, sizeof buf, "%02d", mo); out += buf; i += 2; continue; }
        if (matches(i, "DD")) { std::snprintf(buf, sizeof buf, "%02d", d); out += buf; i += 2; continue; }
        if (matches(i, "HH")) { std::snprintf(buf, sizeof buf, "%02d", hh12()); out += buf; i += 2; continue; }
        if (matches(i, "MI")) { std::snprintf(buf, sizeof buf, "%02d", mi); out += buf; i += 2; continue; }
        if (matches(i, "SS")) { std::snprintf(buf, sizeof buf, "%02d", se); out += buf; i += 2; continue; }
        if (matches(i, "AM") || matches(i, "PM")) { out += recase(h >= 12 ? "PM" : "AM", styleOf(i, 2)); i += 2; continue; }
        if (matches(i, "WW")) { std::snprintf(buf, sizeof buf, "%02d", (doy() - 1) / 7 + 1); out += buf; i += 2; continue; }
        if (c == 'Q' || c == 'q') { std::snprintf(buf, sizeof buf, "%d", mo > 0 ? (mo - 1) / 3 + 1 : 0); out += buf; ++i; continue; }
        if (c == 'J') { // Julian day number
            long mp = mo - 3; if (mp < 0) mp += 12; long yp = y - (mo < 3 ? 1 : 0);
            long jd = d + (153 * mp + 2) / 5 + 365 * yp + yp / 4 - yp / 100 + yp / 400 + 1721119;
            std::snprintf(buf, sizeof buf, "%ld", jd); out += buf; ++i; continue;
        }
        if (c == 'D' || c == 'd') { std::snprintf(buf, sizeof buf, "%d", dow() + 1); out += buf; ++i; continue; }
        if (c == 'Y' || c == 'y') { std::snprintf(buf, sizeof buf, "%d", y % 10); out += buf; ++i; continue; }
        out.push_back(c);
        ++i;
    }
    return out;
}

// to_char(numeric, fmt): minimal number formatter supporting '9'/'0' digit
// placeholders, a '.' decimal point, and a leading 'FM' (fill mode: suppress
// the leading sign-position blank). '0' placeholders zero-pad the integer part.
// Grouping ('G'/','), currency, and sign templates are not implemented.
// Render simple scientific digit pictures without converting exact decimals
// to binary floating point. Other picture tokens keep their existing path.
static std::optional<std::string> formatSimpleScientificNumeric(
    const std::string& input, const std::string& picture) {
    if (input.empty() || picture.size() < 4) return std::nullopt;
    const size_t end = picture.size() - 4;
    if (picture.compare(end, 4, "EEEE") != 0 &&
        picture.compare(end, 4, "eeee") != 0)
        return std::nullopt;
    size_t pre = 0, post = 0;
    bool decimalPoint = false;
    for (size_t i = 0; i < end; ++i) {
        const char c = picture[i];
        if (c == '9' || c == '0') {
            (decimalPoint ? post : pre)++;
        } else if (c == '.' || c == 'D' || c == 'd') {
            if (decimalPoint) return std::nullopt;
            decimalPoint = true;
        } else return std::nullopt;
    }
    const Numeric number(input);
    if (!number.isFinite()) {
        std::string result(pre + post + 6, '#');
        result[0] = ' ';
        result[pre + 1] = '.';
        return result;
    }
    std::string digits = number.toString();
    const bool negative = number.sign() < 0;
    if (!digits.empty() && digits[0] == '-') digits.erase(0, 1);
    const size_t dot = digits.find('.');
    const size_t integerDigits = dot == std::string::npos ? digits.size() : dot;
    if (dot != std::string::npos) digits.erase(dot, 1);
    const size_t first = digits.find_first_not_of('0');
    int exponent = 0;
    std::string significant;
    if (first == std::string::npos) {
        significant.assign(post + 1, '0');
    } else {
        exponent = static_cast<int>(integerDigits) - static_cast<int>(first) - 1;
        significant = digits.substr(first, post + 1);
        significant.resize(post + 1, '0');
        const size_t roundPosition = first + post + 1;
        if (roundPosition < digits.size() && digits[roundPosition] >= '5') {
            size_t cursor = significant.size();
            while (cursor && significant[cursor - 1] == '9')
                significant[--cursor] = '0';
            if (cursor) ++significant[cursor - 1];
            else significant.insert(significant.begin(), '1');
        }
    }
    // PG rounds the significand without renormalizing exponent on carry.
    const size_t beforePoint = significant.size() - post;
    std::string result = negative ? "-" : " ";
    result += significant.substr(0, beforePoint);
    if (post) result += "." + significant.substr(beforePoint);
    result += 'e';
    result += exponent < 0 ? '-' : '+';
    std::string exponentDigits = std::to_string(exponent < 0 ? -exponent : exponent);
    if (exponentDigits.size() < 2) result += '0';
    result += exponentDigits;
    return result;
}

// Round a finite decimal for a fixed numeric picture without treating
// display padding or the V shift as extra stored Numeric precision.
static std::string formatFixedDecimal(const Numeric& value, int scaleShift,
                                      int fracDigits, bool& negative) {
    std::string digits = value.toString();
    negative = value.sign() < 0;
    if (negative) digits.erase(0, 1);
    const size_t point = digits.find('.');
    const size_t integerDigits = point == std::string::npos ? digits.size() : point;
    if (point != std::string::npos) digits.erase(point, 1);
    const size_t retained = integerDigits + static_cast<size_t>(scaleShift) +
                            static_cast<size_t>(fracDigits);
    const bool roundUp = retained < digits.size() && digits[retained] >= '5';
    if (retained < digits.size()) digits.resize(retained);
    else digits.append(retained - digits.size(), '0');
    if (roundUp) {
        size_t i = digits.size();
        while (i && digits[i - 1] == '9') digits[--i] = '0';
        if (i) ++digits[i - 1];
        else digits.insert(digits.begin(), '1');
    }
    const size_t frac = static_cast<size_t>(fracDigits);
    if (digits.size() <= frac) digits.insert(0, frac + 1 - digits.size(), '0');
    const size_t beforePoint = digits.size() - frac;
    size_t first = 0;
    while (first + 1 < beforePoint && digits[first] == '0') ++first;
    if (first) digits.erase(0, first);
    if (frac) digits.insert(digits.size() - frac, 1, '.');
    return digits;
}

// Admit only pictures whose existing simple renderer can faithfully render
// after a Numeric range failure. Complex pictures keep the previous error.
static bool supportsFixedRangeRepair(const std::string& picture) {
    std::string s = picture;
    if (s.size() >= 2 && (s[0] == 'F' || s[0] == 'f') &&
        (s[1] == 'M' || s[1] == 'm')) s.erase(0, 2);
    bool sign = false;
    if (s.compare(0, 1, "S") == 0) { s.erase(0, 1); sign = true; }
    else if (s.compare(0, 2, "MI") == 0 || s.compare(0, 2, "PL") == 0) {
        s.erase(0, 2); sign = true;
    }
    if (!sign && !s.empty() && s.back() == 'S') { s.pop_back(); sign = true; }
    else if (!sign && s.size() >= 2 &&
             (s.compare(s.size()-2, 2, "MI") == 0 ||
              s.compare(s.size()-2, 2, "PR") == 0 ||
              s.compare(s.size()-2, 2, "PL") == 0)) {
        s.erase(s.size()-2); sign = true;
    }
    bool separator = false;
    size_t before = 0;
    for (char c : s) {
        if (c == '9' || c == '0') { if (!separator) ++before; continue; }
        if (c == '.' || c == 'D' || c == 'V') {
            if (separator) return false;
            separator = true;
            continue;
        }
        return false;
    }
    return before > 0;
}

static std::string formatNumeric(double val, const std::string& fmtIn,
                                 const std::string& exactInput = std::string(),
                                 bool exactScientific = false,
                                 const std::string& exactType = std::string()) {
    if (exactScientific)
        if (const auto exact = formatSimpleScientificNumeric(exactInput, fmtIn))
            return *exact;
    const double originalValue = val;
    bool repairedRange = false;
    std::string fmt = fmtIn;
    bool fm = false;
    if (fmt.size() >= 2 && (fmt[0] == 'F' || fmt[0] == 'f') &&
        (fmt[1] == 'M' || fmt[1] == 'm')) { fm = true; fmt = fmt.substr(2); }
    // Treat D as the decimal point (PG locale-independent form).
    size_t dot = fmt.find('.');
    size_t dot0pos = dot;
    if (dot == std::string::npos) dot = fmt.find('D');
    int fracDigits = 0;
    if (dot != std::string::npos)
        for (size_t i = dot + 1; i < fmt.size(); ++i)
            if (fmt[i] == '9' || fmt[i] == '0') ++fracDigits;
    int intPlaces = 0; bool zeroPad = false;
    size_t intEnd = (dot == std::string::npos) ? fmt.size() : dot;
    for (size_t i = 0; i < intEnd; ++i) {
        if (fmt[i] == '9') ++intPlaces;
        else if (fmt[i] == '0') { ++intPlaces; zeroPad = true; }
    }
    bool hasPL = fmt.find("PL") != std::string::npos;
    bool hasPR = fmt.find("PR") != std::string::npos;
    bool hasMI = fmt.find("MI") != std::string::npos;
    bool hasTH = fmt.find("TH") != std::string::npos || fmt.find("th") != std::string::npos;
    bool hasV = fmt.find('V') != std::string::npos;
    bool hasEEEE = fmt.find("EEEE") != std::string::npos;
    bool hasRN = fmt.find("RN") != std::string::npos || fmt.find("rn") != std::string::npos;
    bool hasS = false;    {
        size_t sp2 = fmt.find('S');        while (sp2 != std::string::npos) {            if (sp2 + 1 >= fmt.size() || fmt[sp2 + 1] != 'G') { hasS = true; break; }            sp2 = fmt.find('S', sp2 + 2);        }    }
    const size_t currencyPosition = fmt.find_first_of("Ll");
    bool hasL = currencyPosition != std::string::npos;
    const size_t sgPosition = fmt.find("SG");
    bool hasG = false;
    for (size_t i = 0; i < fmt.size(); ++i)
        if (fmt[i] == 'G' && (i == 0 || fmt[i - 1] != 'S')) hasG = true;
    if (hasRN) {
        // Roman numerals, right-aligned to width 15 (FMRN unpads).
        long n2 = (long)((val < 0) ? -val : val);
        if (n2 < 1 || n2 > 3999) return "";
        static const char* h2[] = {"","I","II","III","IV","V","VI","VII","VIII","IX"};
        static const char* t2[] = {"","X","XX","XXX","XL","L","LX","LXX","LXXX","XC"};
        static const char* h3[] = {"","C","CC","CCC","CD","D","DC","DCC","DCCC","CM"};
        static const char* h4[] = {"","M","MM","MMM"};
        std::string r2 = std::string(h4[n2 / 1000]) + h3[(n2 / 100) % 10] + t2[(n2 / 10) % 10] + h2[n2 % 10];
        std::string rnOut = ((int)r2.size() < 15 && !fm) ? std::string(15 - r2.size(), ' ') + r2 : r2;
        if (fmtIn.find("rn") != std::string::npos) for (auto& rc : rnOut) rc = static_cast<char>(std::tolower((unsigned char)rc));
        return rnOut;
    }
    const double valTH = (val < 0) ? -val : val;
    bool neg = val < 0;
    if (hasEEEE) {
        int sig = intPlaces + fracDigits;
        if (sig < 1) sig = 1;
        char eb[64];
        std::snprintf(eb, sizeof eb, "%.*e", sig - 1, val);
        std::string es(eb);
        size_t ep2 = es.find('e');
        if (ep2 == std::string::npos) return es;
        std::string mant = es.substr(0, ep2);
        std::string expt = es.substr(ep2 + 1);
        char xs = '+';
        if (!expt.empty() && (expt[0] == '+' || expt[0] == '-')) { xs = expt[0]; expt = expt.substr(1); }
        while (expt.size() > 2 && expt[0] == '0') expt = expt.substr(1);
        std::string mout;
        if (!mant.empty() && mant[0] == '-') mout = mant;
        else mout = (fm ? "" : " ") + mant;
        return mout + "e" + xs + expt;
    }
    int scaleShift = 0;
    if (hasV) {
        // V shifts the decimal point: digits after V are scale shifts.
        size_t vPos = fmt.find('V');
        int shift = 0;
        for (size_t i = vPos + 1; i < fmt.size(); ++i)
            if (fmt[i] == '9' || fmt[i] == '0') ++shift;
        scaleShift = shift;
        double av2 = neg ? -val : val;
        for (int k2 = 0; k2 < shift; ++k2) av2 *= 10.0;
        val = av2; neg = false; fracDigits = 0; dot = std::string::npos;
        // intPlaces spans digits on both sides of V.
        intPlaces = 0; zeroPad = false;
        for (size_t i = 0; i < fmt.size(); ++i)
            if (fmt[i] == '9') ++intPlaces;
            else if (fmt[i] == '0') { ++intPlaces; zeroPad = true; }
    }
    std::string roundedText;
    if (!exactInput.empty()) {
        Numeric decimal(exactInput);
        if (decimal.isFinite()) {
            try {
                if (scaleShift > 0)
                    decimal *= Numeric("1" + std::string(static_cast<size_t>(scaleShift), '0'));
                decimal = decimal.withScale(fracDigits);
                neg = decimal.sign() < 0;
                roundedText = (neg ? -decimal : decimal).toString();
                if (fracDigits > 0) {
                    size_t point = roundedText.find('.');
                    if (point == std::string::npos) {
                        roundedText += '.';
                        point = roundedText.size() - 1;
                    }
                    const size_t existing = roundedText.size() - point - 1;
                    if (existing < static_cast<size_t>(fracDigits))
                        roundedText.append(static_cast<size_t>(fracDigits) - existing, '0');
                }
            } catch (const NumericRangeError&) {
                // PostgreSQL uses different paths for smallint and for V on
                // integral types. Preserve their old error unless this is a
                // decimal, or an int4/int8 picture without V.
                const bool decimalType = exactType == "numeric" || exactType == "decimal";
                const bool integralType = exactType == "integer" || exactType == "int" ||
                    exactType == "int4" || exactType == "bigint" || exactType == "int8";
                if (!decimalType && !(integralType && !hasV)) throw;
                // An outer quoted literal can be retained without treating its
                // characters as format directives. Internal quoted runs need
                // a complete picture parser and remain on the old error path.
                std::string picture = fmtIn, prefix, suffix, fmPrefix;
                if (picture.size() >= 2 && (picture[0] == 'F' || picture[0] == 'f') &&
                    (picture[1] == 'M' || picture[1] == 'm')) {
                    fmPrefix = picture.substr(0, 2); picture.erase(0, 2);
                }
                if (!picture.empty() && picture.front() == '"') {
                    const size_t end = picture.find('"', 1);
                    if (end == std::string::npos) throw;
                    prefix = picture.substr(1, end-1); picture.erase(0, end+1);
                }
                if (!picture.empty() && picture.back() == '"') {
                    const size_t begin = picture.rfind('"', picture.size()-2);
                    if (begin == std::string::npos) throw;
                    suffix = picture.substr(begin+1, picture.size()-begin-2);
                    picture.erase(begin);
                }
                if (picture.find('"') != std::string::npos ||
                    !supportsFixedRangeRepair(fmPrefix + picture)) throw;
                if (!prefix.empty() || !suffix.empty())
                    return prefix + formatNumeric(originalValue, fmPrefix + picture,
                                                  exactInput, exactScientific, exactType) + suffix;
                // Preserve the original, unshifted value if multiplication
                // or rescaling already changed the temporary before throwing.
                const Numeric unshifted(exactInput);
                roundedText = formatFixedDecimal(unshifted, scaleShift, fracDigits, neg);
                repairedRange = true;
            }
        }
    }
    if (roundedText.empty()) {
        char numbuf[64];
        std::snprintf(numbuf, sizeof numbuf, "%.*f", fracDigits, neg ? -val : val);
        roundedText = numbuf;
    }
    std::string s = roundedText, ip = s, fp;
    // This also covers rounded zero in the floating-point fallback.
    if (s.find_first_not_of("0.") == std::string::npos) neg = false;
    size_t sp = s.find('.');
    if (sp != std::string::npos) { ip = s.substr(0, sp); fp = s.substr(sp + 1); }
    if (fm && fracDigits > 0) {
        size_t minimumFractionDigits = 0;
        size_t digitPosition = 0;
        for (size_t i = dot + 1; i < fmt.size(); ++i) {
            if (fmt[i] != '9' && fmt[i] != '0') continue;
            ++digitPosition;
            if (fmt[i] == '0') minimumFractionDigits = digitPosition;
        }
        while (fp.size() > minimumFractionDigits && fp.back() == '0') fp.pop_back();
    }
    if (zeroPad && static_cast<int>(ip.size()) < intPlaces)
        ip = std::string(intPlaces - ip.size(), '0') + ip;
    else if (!zeroPad && !fm) {
        // Optional integer zero disappears only before a fractional field;
        // integer-only templates still emit the final zero digit.
        if (ip == "0" && fracDigits > 0) ip = std::string(intPlaces, ' ');
        else if (static_cast<int>(ip.size()) < intPlaces)
            ip = std::string(intPlaces - ip.size(), ' ') + ip;
    }
    if (fm && !zeroPad && ip == "0" && !fp.empty()) ip.clear();
    // PG overflow: more integer digits than 9/0 positions render #.
    if (!ip.empty() && ip.find_first_not_of(" 0123456789") == std::string::npos &&
        static_cast<int>(ip.size()) > intPlaces) {
        ip = std::string(intPlaces, '#');
        fp = std::string(fracDigits, '#');
    }
    if (hasG) {
        // Insert commas every three digits, leaving leading blanks in place.
        size_t firstDig = ip.find_first_not_of(' ');
        if (firstDig == std::string::npos) firstDig = 0;
        std::string digits = ip.substr(firstDig);
        std::string lead = ip.substr(0, firstDig);
        std::string grouped;
        for (size_t k = 0; k < digits.size(); ++k) {
            if (k > 0 && (digits.size() - k) % 3 == 0) grouped += ",";
            grouped += digits[k];
        }
        ip = lead + grouped;
    }
    std::string out;
    std::string currencySuffix;
    std::string signSuffix;
    if (repairedRange && hasPR) {
        if (neg) {
            std::string digits = ip;
            const size_t first = digits.find_first_not_of(' ');
            if (first != std::string::npos) digits.erase(0, first);
            std::string body = "<" + digits;
            const size_t width = static_cast<size_t>(intPlaces) + 1;
            if (!fm && body.size() < width) body.insert(0, width-body.size(), ' ');
            out = std::move(body);
            signSuffix = ">";
        } else { out = (fm ? "" : " ") + ip; signSuffix = fm ? "" : " "; }
    } else if (repairedRange && hasPL && fmt.find("PL") > fmt.find_first_of("90")) {
        if (neg) {
            size_t first = ip.find_first_not_of(' ');
            if (first == std::string::npos) first = ip.size();
            out = ip.substr(0, first) + "-" + ip.substr(first);
        } else out = (fm ? "" : " ") + ip;
        signSuffix = neg ? (fm ? "" : " ") : "+";
    } else if (hasPR && neg) {
        // PR: negatives in angle brackets occupying the sign + digit region.
        std::string trimIp = ip;
    size_t nz = trimIp.find_first_not_of(' ');
    if (nz != std::string::npos) trimIp = trimIp.substr(nz);
    std::string body = "<" + trimIp + ">";
        int width = intPlaces + 2;
        if (static_cast<int>(body.size()) < width)
            body = std::string(width - body.size(), ' ') + body;
        out = body;
    } else if (hasPR) {
        out = fm ? "" : " ";
        out += ip;
        out += " ";
    } else if (hasPL && !neg) {
        out = std::string("+") + (fm ? "" : " ") + ip;
    } else if (hasPL && neg) {
        // PL on negative: blank sign slot, minus adjacent to the digits.
        std::string trimIp2 = ip;
        size_t nz2 = trimIp2.find_first_not_of(' ');
        if (nz2 != std::string::npos) trimIp2 = trimIp2.substr(nz2);
        std::string body = "-" + trimIp2;
        int width = intPlaces + 2;
        if (static_cast<int>(body.size()) < width && !(repairedRange && fm))
            body = std::string(width - body.size(), ' ') + body;
        out = body;
    } else if (hasMI) {
        // MI marks the sign POSITION: minus for negatives,
        // blank otherwise (FM suppresses the blank).
        size_t miPos = fmt.find("MI");
        std::string sgn = neg ? "-" : (fm ? "" : " ");
        size_t firstDig = fmt.find_first_of("90");        
        if (miPos != std::string::npos && firstDig != std::string::npos && miPos < firstDig) {
            out = sgn + ip;
        } else if (repairedRange) {
            out = ip;
            signSuffix = sgn;
        } else {
            out = ip + sgn;
        }
    } else if (sgPosition != std::string::npos) {
        // SG keeps its template position, including before integer padding;
        // its G belongs to the sign token, not to a grouping directive.
        const std::string sign = neg ? "-" : "+";
        if (sgPosition < fmt.find_first_of("90")) out = sign + ip;
        else {
            out = ip;
            signSuffix = sign;
        }
    } else if (hasS) {
        // S: explicit sign (+/-) anchored at its position;
        // FM keeps the sign, only blanks are suppressed.
        size_t sPos = fmt.find('S');
        std::string sg2 = neg ? "-" : "+";
        size_t fd2 = fmt.find_first_of("90");
        if (sPos != std::string::npos && fd2 != std::string::npos && sPos < fd2) {
            // Sign sits ADJACENT to the digits, inside the pad region
            // (PG: S9999 -42 -> "  -42", width intPlaces+1).
            size_t fz = ip.find_first_not_of(' ');
            if (fz == std::string::npos) fz = 0;
            out = ip.substr(0, fz) + sg2 + ip.substr(fz);
        } else if (repairedRange && fmt.find('V') != std::string::npos) {
            size_t first = ip.find_first_not_of(' ');
            if (first == std::string::npos) first = ip.size();
            out = ip.substr(0, first) + sg2 + ip.substr(first);
        } else if (repairedRange) {
            out = ip;
            signSuffix = sg2;
        } else {
            out = ip + sg2;
        }
    } else if (hasL) {
        // Numeric formatting uses the locale's literal currency symbol;
        // unlike MONEY I/O it has no historical dollar fallback in C.
        const std::locale locale(StorageEngine::getMoneyLocale().c_str());
        std::string symbol = std::use_facet<std::moneypunct<char, false>>(
            locale).curr_symbol();
        if (symbol.empty()) symbol = " ";
        if (neg) {
            const size_t firstDigit = ip.find_first_not_of(' ');
            const size_t signPosition = firstDigit == std::string::npos ? ip.size() : firstDigit;
            out = ip.substr(0, signPosition) + "-" + ip.substr(signPosition);
        } else {
            out = (fm ? "" : " ") + ip;
        }
        if (currencyPosition < fmt.find_first_of("90")) out = symbol + out;
        else currencySuffix = std::move(symbol);
    } else {
        if (neg) {
            const size_t firstDigit = ip.find_first_not_of(' ');
            const size_t signPosition = firstDigit == std::string::npos
                ? ip.size() : firstDigit;
            out = ip.substr(0, signPosition) + "-" + ip.substr(signPosition);
        } else {
            out = (fm ? "" : " ") + ip;
        }
    }
    if (fracDigits > 0) out += "." + fp;
    out += signSuffix;
    out += currencySuffix;
    if (hasTH) {
        long iv = (long)std::llround(valTH);
        long a11 = iv % 100; long d1 = iv % 10;
        std::string sfxS = "th";
        if (a11 == 11 || a11 == 12 || a11 == 13) sfxS = "th";
        else if (d1 == 1) sfxS = "st";
        else if (d1 == 2) sfxS = "nd";
        else if (d1 == 3) sfxS = "rd";
        if (fmtIn.find("th") != std::string::npos) for (auto& sc : sfxS) sc = static_cast<char>(std::tolower((unsigned char)sc));
        else for (auto& sc : sfxS) sc = static_cast<char>(std::toupper((unsigned char)sc));
        out += sfxS;
    }
    return out;
}

// ============================================================================
// Full-text search evaluation
//   to_tsvector(text): tokenize (alnum runs, lowercased, trailing
//     punctuation stripped), assign 1-based positions, canonicalize via
//     the engine's tsvector normalizer.
//   to_tsquery(text) / plainto_tsquery(text): AND (&) the query words.
//   @@: does the tsvector (left) satisfy the tsquery (right)?
//   ts_rank(tsvector, tsquery): frequency-weighted match score in [0,1].
// ============================================================================
static std::vector<std::string> tsTokenize(const std::string& text) {
    std::vector<std::string> out;
    std::string cur;
    for (char ch : text) {
        if (std::isalnum(static_cast<unsigned char>(ch))) {
            cur += static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
        } else if (!cur.empty()) {
            out.push_back(cur);
            cur.clear();
        }
    }
    if (!cur.empty()) out.push_back(cur);
    return out;
}

static std::string tsBuildVector(const std::string& text) {
    std::vector<std::string> toks = tsTokenize(text);
    std::string raw;
    for (size_t i = 0; i < toks.size(); ++i) {
        if (!raw.empty()) raw += ' ';
        raw += "'" + toks[i] + "':" + std::to_string(i + 1);
    }
    std::string canon;
    if (!raw.empty() && g_engine.normalizeTsVectorText(raw, canon)) return canon;
    return raw;
}

// Lexeme positions of a stored tsvector literal ('l1':1,2A 'l2':3 ...) —
// tolerant of plain text input (treated as its token set) so @@ composes
// with any text column.  Each occurrence is (position, weight) with weight
// one of 'A'..'D' ('D' when unlabeled, as PostgreSQL implies).
struct TsVectorLex {
    // lexeme -> (position, weight) occurrences
    std::map<std::string, std::vector<std::pair<int, char>>> occ;
};
static TsVectorLex tsLexemesW(const std::string& v) {
    TsVectorLex out;
    size_t i = 0, n = v.size();
    while (i < n) {
        // skip to next lexeme start: bare word or quoted
        while (i < n && (v[i] == ' ' || v[i] == ',')) ++i;
        if (i >= n) break;
        std::string lex;
        if (v[i] == '\'') {
            ++i;
            while (i < n) {
                if (v[i] == '\'' && i + 1 < n && v[i + 1] == '\'') { lex += '\''; i += 2; }
                else if (v[i] == '\'') { ++i; break; }
                else { lex += v[i]; ++i; }
            }
        } else {
            while (i < n && v[i] != ' ' && v[i] != ':') { lex += v[i]; ++i; }
        }
        if (lex.empty()) { if (i < n && v[i] == ':') ++i; continue; }
        std::vector<std::pair<int, char>> positions;
        if (i < n && v[i] == ':') {
            ++i;
            while (i < n && std::isdigit(static_cast<unsigned char>(v[i]))) {
                int p = 0;
                while (i < n && std::isdigit(static_cast<unsigned char>(v[i]))) {
                    p = p * 10 + (v[i] - '0'); ++i;
                }
                char w = 'D';
                if (i < n && v[i] >= 'A' && v[i] <= 'D') { w = v[i]; ++i; }
                positions.push_back({p, w});
                if (i < n && v[i] == ',') { ++i; continue; }
                break;
            }
        }
        if (positions.empty()) positions.push_back({0, 'D'});
        out.occ[lex] = positions;
    }
    return out;
}
// Position-only view (keeps older call sites simple).
static std::map<std::string, std::vector<int>> tsLexemes(const std::string& v) {
    std::map<std::string, std::vector<int>> out;
    TsVectorLex w = tsLexemesW(v);
    for (const auto& kv : w.occ) {
        std::vector<int> ps;
        for (const auto& pw : kv.second) ps.push_back(pw.first);
        out[kv.first] = ps;
    }
    return out;
}

// tsquery parsing with PostgreSQL operator precedence
//   !  (NOT, highest)
//   <-> (phrase / adjacency)
//   &  (AND)
//   |  (OR, lowest)
// Leaf: quoted or bare lexeme.  <-> matches when the two sides occur at
// adjacent positions (left position + 1 == right position), which is the
// default (distance-1) meaning of <-> in PostgreSQL.
struct TsQueryNode {
    enum Kind { Lexeme, Not, Phrase, And, Or } kind = Lexeme;
    std::string lexeme;
    std::unique_ptr<TsQueryNode> l, r;
};
struct TsQueryParser {
    const std::string& q;
    size_t i = 0;
    explicit TsQueryParser(const std::string& s) : q(s) {}
    void skipWs() { while (i < q.size() && std::isspace(static_cast<unsigned char>(q[i]))) ++i; }
    bool eat(const char* tok) {
        skipWs();
        size_t j = i;
        for (const char* p = tok; *p; ++p) {
            if (j >= q.size() || q[j] != *p) return false;
            ++j;
        }
        i = j;
        return true;
    }
    std::unique_ptr<TsQueryNode> parseLeaf() {
        skipWs();
        if (i >= q.size()) return nullptr;
        if (q[i] == '(') {
            ++i;
            auto node = parseOr();
            skipWs();
            if (i < q.size() && q[i] == ')') ++i;
            return node;
        }
        std::string lex;
        if (q[i] == '\'') {
            ++i;
            while (i < q.size()) {
                if (q[i] == '\'' && i + 1 < q.size() && q[i + 1] == '\'') { lex += '\''; i += 2; }
                else if (q[i] == '\'') { ++i; break; }
                else { lex += q[i]; ++i; }
            }
        } else {
            while (i < q.size() && std::isalnum(static_cast<unsigned char>(q[i]))) {
                lex += static_cast<char>(std::tolower(static_cast<unsigned char>(q[i])));
                ++i;
            }
        }
        if (lex.empty()) return nullptr;
        auto n = std::make_unique<TsQueryNode>();
        n->kind = TsQueryNode::Lexeme;
        n->lexeme = lex;
        return n;
    }
    std::unique_ptr<TsQueryNode> parseNot() {
        skipWs();
        if (i < q.size() && q[i] == '!') {
            ++i;
            auto n = std::make_unique<TsQueryNode>();
            n->kind = TsQueryNode::Not;
            n->l = parseNot();
            return n;
        }
        return parsePhraseOperand();
    }
    std::unique_ptr<TsQueryNode> parsePhraseOperand() {
        auto left = parseLeaf();
        if (!left) return nullptr;
        while (eat("<->")) {
            auto right = parseLeaf();
            if (!right) break;
            auto n = std::make_unique<TsQueryNode>();
            n->kind = TsQueryNode::Phrase;
            n->l = std::move(left);
            n->r = std::move(right);
            left = std::move(n);
        }
        return left;
    }
    std::unique_ptr<TsQueryNode> parseAnd() {
        auto left = parseNot();
        if (!left) return nullptr;
        while (true) {
            size_t save = i;
            if (!eat("&")) { i = save; break; }
            auto right = parseNot();
            if (!right) { i = save; break; }
            auto n = std::make_unique<TsQueryNode>();
            n->kind = TsQueryNode::And;
            n->l = std::move(left);
            n->r = std::move(right);
            left = std::move(n);
        }
        return left;
    }
    std::unique_ptr<TsQueryNode> parseOr() {
        auto left = parseAnd();
        if (!left) return nullptr;
        while (true) {
            size_t save = i;
            if (!eat("|")) { i = save; break; }
            auto right = parseAnd();
            if (!right) { i = save; break; }
            auto n = std::make_unique<TsQueryNode>();
            n->kind = TsQueryNode::Or;
            n->l = std::move(left);
            n->r = std::move(right);
            left = std::move(n);
        }
        return left;
    }
};

// Evaluate a query node against the vector, producing the matching
// occurrences; returns whether the node matches at all.
static bool tsEvalNode(const TsQueryNode* n, const TsVectorLex& vec,
                       std::vector<std::pair<int, char>>& out) {
    out.clear();
    if (!n) return false;
    switch (n->kind) {
    case TsQueryNode::Lexeme: {
        auto it = vec.occ.find(n->lexeme);
        if (it == vec.occ.end()) return false;
        out = it->second;
        return true;
    }
    case TsQueryNode::Not: {
        std::vector<std::pair<int, char>> sub;
        if (!tsEvalNode(n->l.get(), vec, sub)) {
            // negation of a non-match: vacuously true at a sentinel position
            out.push_back({0, 'D'});
            return true;
        }
        return false;
    }
    case TsQueryNode::And: {
        std::vector<std::pair<int, char>> a, b;
        if (!tsEvalNode(n->l.get(), vec, a)) return false;
        if (!tsEvalNode(n->r.get(), vec, b)) return false;
        out = a;
        out.insert(out.end(), b.begin(), b.end());
        return true;
    }
    case TsQueryNode::Or: {
        std::vector<std::pair<int, char>> a, b;
        bool ma = tsEvalNode(n->l.get(), vec, a);
        bool mb = tsEvalNode(n->r.get(), vec, b);
        out = a;
        out.insert(out.end(), b.begin(), b.end());
        return ma || mb;
    }
    case TsQueryNode::Phrase: {
        // left <-> right: some position of left is exactly one before a
        // position of right (PostgreSQL distance-1 phrase semantics).
        std::vector<std::pair<int, char>> a, b;
        if (!tsEvalNode(n->l.get(), vec, a)) return false;
        if (!tsEvalNode(n->r.get(), vec, b)) return false;
        bool hasZero = false;
        for (const auto& pw : a) if (pw.first == 0) hasZero = true;
        for (const auto& pw : b) if (pw.first == 0) hasZero = true;
        if (hasZero) {
            // Position information unavailable on a side: degrade to plain
            // co-occurrence (both sides present).
            out = a;
            out.insert(out.end(), b.begin(), b.end());
            return true;
        }
        for (const auto& la : a) {
            for (const auto& rb : b) {
                if (rb.first == la.first + 1) {
                    out.push_back(la);
                    out.push_back(rb);
                    return true;
                }
            }
        }
        return false;
    }
    }
    return false;
}

static bool tsQueryMatch(const TsVectorLex& vec, const std::string& query) {
    TsQueryParser p(query);
    auto root = p.parseOr();
    if (!root) return false;
    std::vector<std::pair<int, char>> hits;
    return tsEvalNode(root.get(), vec, hits);
}

// Every literal lexeme of a query (for ts_rank coverage accounting);
// includes lexemes under <-> phrase nodes.
struct TsQueryTerms {
    bool allAnd = true;               // no '|' encountered
    std::vector<std::string> terms;   // every literal lexeme
};
static TsQueryTerms tsQueryTerms(const std::string& q) {
    TsQueryTerms out;
    std::string cur;
    for (size_t i = 0; i < q.size(); ++i) {
        char ch = q[i];
        if (std::isalnum(static_cast<unsigned char>(ch))) {
            cur += static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
        } else if (!cur.empty()) {
            out.terms.push_back(cur);
            cur.clear();
            if (ch == '|') out.allAnd = false;
        } else if (ch == '|') {
            out.allAnd = false;
        }
    }
    if (!cur.empty()) out.terms.push_back(cur);
    return out;
}

static ExprValue tsMatch(const std::string& vecText, const std::string& query) {
    TsVectorLex lex = tsLexemesW(vecText);
    if (!tsQueryMatch(lex, query)) return ExprValue("boolean", "f", false);
    return ExprValue("boolean", "t", false);
}

void ExprEvaluator::registerStatelessBuiltins() {


    auto requireXmlArity = [](const std::vector<ExprValue>& arguments,
                              size_t expected,
                              const char* signature) {
        if (arguments.size() != expected) {
            throw DbError("42883", std::string("function ") + signature +
                                      " does not exist");
        }
    };
    auto xmlWellFormed = [requireXmlArity](XmlParseMode mode,
                                           const char* signature,
                                           const std::vector<ExprValue>& a) {
        requireXmlArity(a, 1, signature);
        if (a[0].isNull) return ExprValue("boolean", "", true);
        return ExprValue("boolean",
                         validateXml(a[0].value, mode).ok ? "t" : "f",
                         false);
    };
    functions_["xml_is_well_formed_content"] =
        [xmlWellFormed](const std::vector<ExprValue>& a) {
            return xmlWellFormed(XmlParseMode::Content,
                                 "xml_is_well_formed_content(text)", a);
        };
    functions_["xml_is_well_formed_document"] =
        [xmlWellFormed](const std::vector<ExprValue>& a) {
            return xmlWellFormed(XmlParseMode::Document,
                                 "xml_is_well_formed_document(text)", a);
        };
    // xmloption defaults to CONTENT in PostgreSQL and this engine does not
    // expose a mutable xmloption setting yet.
    functions_["xml_is_well_formed"] =
        [xmlWellFormed](const std::vector<ExprValue>& a) {
            return xmlWellFormed(XmlParseMode::Content,
                                 "xml_is_well_formed(text)", a);
        };
    functions_["xml_is_document"] =
        [xmlWellFormed](const std::vector<ExprValue>& a) {
            return xmlWellFormed(XmlParseMode::Document,
                                 "xml_is_document(xml)", a);
        };
    functions_["xmlconcat"] = [](const std::vector<ExprValue>& a) {
        if (a.empty()) {
            throw DbError("42601", "XMLCONCAT requires at least one argument");
        }
        std::string result;
        bool sawValue = false;
        for (const ExprValue& argument : a) {
            if (argument.isNull) continue;
            const auto validation =
                validateXml(argument.value, XmlParseMode::Content);
            if (!validation.ok) {
                throw DbError("2200N", "invalid XML content: " +
                                         validation.message);
            }
            result += stripXmlDeclaration(argument.value);
            sawValue = true;
        }
        return sawValue ? ExprValue("xml", std::move(result), false)
                        : ExprValue("xml", "", true);
    };
    functions_["xmlcomment"] = [requireXmlArity](
        const std::vector<ExprValue>& a) {
        requireXmlArity(a, 1, "xmlcomment(text)");
        if (a[0].isNull) return ExprValue("xml", "", true);
        if (a[0].value.find("--") != std::string::npos ||
            (!a[0].value.empty() && a[0].value.back() == '-')) {
            throw DbError("2200S", "invalid XML comment");
        }
        const std::string value = "<!--" + a[0].value + "-->";
        const auto validation = validateXml(value, XmlParseMode::Content);
        if (!validation.ok) {
            throw DbError("2200S", "invalid XML comment: " +
                                     validation.message);
        }
        return ExprValue("xml", value, false);
    };

    // pg_notify(text, text) is the expression form of NOTIFY. It is volatile
    // and returns PostgreSQL's void pseudo-type; delivery is staged by the
    // same per-session notification transaction as the utility command.
    functions_["pg_notify"] = [](const std::vector<ExprValue>& a) {
        if (a.size() != 2) {
            throw std::runtime_error(
                "function pg_notify requires exactly two arguments "
                "(SQLSTATE 42883)");
        }
        Session* session = currentSession();
        if (!session) {
            throw std::runtime_error(
                "pg_notify has no active session (SQLSTATE XX000)");
        }
        const std::string channel = a[0].isNull ? "" : a[0].value;
        const std::string payload = a[1].isNull ? "" : a[1].value;
        if (channel.empty()) {
            throw std::runtime_error(
                "channel name cannot be empty (SQLSTATE 22023)");
        }
        if (channel.size() >= 64) {
            throw std::runtime_error(
                "channel name too long (SQLSTATE 22023)");
        }
        if (!notificationManager().publish(
                session->pid, session->currentDB, channel, payload)) {
            throw std::runtime_error(
                "notification payload is too long or contains a zero byte "
                "(SQLSTATE 22023)");
        }
        return ExprValue("void", "", false);
    };
    volatility_["pg_notify"] = 'v';

    functions_["pg_notification_queue_usage"] = [](
            const std::vector<ExprValue>& a) {
        if (!a.empty()) {
            throw std::runtime_error(
                "function pg_notification_queue_usage takes no arguments "
                "(SQLSTATE 42883)");
        }
        std::ostringstream value;
        value << std::setprecision(17)
              << notificationManager().queueUsage();
        return ExprValue("double precision", value.str(), false);
    };
    volatility_["pg_notification_queue_usage"] = 'v';

    // ARRAY[...] constructor (emitted by the parser as a function call so it
    // composes with the expression grammar). Renders the canonical
    // {e1,e2,...} literal text; NULL elements render as NULL.
    functions_["__array_construct"] = [](const std::vector<ExprValue>& a) {
        std::string out = "{";
        for (size_t i = 0; i < a.size(); ++i) {
            if (i > 0) out += ",";
            std::string low;
            for (char ch : a[i].value) low += static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
            if (a[i].isNull || low == "null") {
                out += "NULL";
            } else {
                // Quote when the element contains whitespace, braces, commas
                // or quotes (PostgreSQL array output rules).
                const std::string& v = a[i].value;
                // Nested array literals ({...}) stay bare so subscripting and
                // containment compare canonical text; other elements quote on
                // the PostgreSQL triggers (whitespace/braces/commas/quotes).
                bool needQuote = v.empty() ||
                    (v.front() != '{' &&
                     v.find_first_of(" {},\"") != std::string::npos);
                if (!needQuote) {
                    out += v;
                } else {
                    out += '"';
                    for (char c : v) {
                        if (c == '"' || c == '\\') out += '\\';
                        out += c;
                    }
                    out += '"';
                }
            }
        }
        out += "}";
        return ExprValue("text", out, false);
    };

    // timezone(zone, timestamp) — AT TIME ZONE in function form
    functions_["overlaps"] = [](const std::vector<ExprValue>& a) {
        // (s1, e1) OVERLAPS (s2, e2): ISO-format text compares lexicographically.
        // Swap each pair so start <= end, apply the PG point/interval rules.
        // With one NULL endpoint, the non-NULL endpoint is the only known
        // boundary.  A result is true only when it is strictly inside the
        // other period; otherwise the missing endpoint leaves it unknown.
        if (a.size() != 4) return ExprValue("boolean", "", true);
        std::vector<ExprValue> period = a;
        auto materializeIntervalEnd = [&](size_t start, size_t end) {
            if (toLower(period[end].typeName) != "interval") return;
            if (period[start].isNull || period[end].isNull) {
                period[end] = ExprValue("timestamp", "", true);
                return;
            }
            const IntervalParts interval = parseIntervalText(period[end].value);
            const std::string endpoint = interval.ok
                ? timestampShift(period[start].value, interval, true)
                : "";
            period[end] = ExprValue("timestamp", endpoint, endpoint.empty());
            if (toLower(period[start].typeName) == "date" &&
                period[start].value.size() == 10) {
                period[start].value += " 00:00:00";
                period[start].typeName = "timestamp";
            }
        };
        materializeIntervalEnd(0, 1);
        materializeIntervalEnd(2, 3);

        if ((period[0].isNull && period[1].isNull) ||
            (period[2].isNull && period[3].isNull)) {
            return ExprValue("boolean", "", true);
        }
        size_t s1 = 0, e1 = 1, s2 = 2, e2 = 3;
        if (period[s1].isNull ||
            (!period[e1].isNull && period[s1].value > period[e1].value)) {
            std::swap(s1, e1);
        }
        if (period[s2].isNull ||
            (!period[e2].isNull && period[s2].value > period[e2].value)) {
            std::swap(s2, e2);
        }

        if (period[s1].value > period[s2].value) {
            if (period[e2].isNull) return ExprValue("boolean", "", true);
            if (period[s1].value < period[e2].value)
                return ExprValue("boolean", "t", false);
            if (period[e1].isNull) return ExprValue("boolean", "", true);
            return ExprValue("boolean", "f", false);
        }
        if (period[s1].value < period[s2].value) {
            if (period[e1].isNull) return ExprValue("boolean", "", true);
            if (period[s2].value < period[e1].value)
                return ExprValue("boolean", "t", false);
            if (period[e2].isNull) return ExprValue("boolean", "", true);
            return ExprValue("boolean", "f", false);
        }
        if (period[e1].isNull || period[e2].isNull)
            return ExprValue("boolean", "", true);
        return ExprValue("boolean", "t", false);
    };

    functions_["timezone"] = [](const std::vector<ExprValue>& a) {
        if (a.size() != 2)
            throw DbError("42883", "timezone requires two arguments");
        const std::string inTn = toLower(a[1].typeName);
        const bool timestampIn = inTn == "timestamp" ||
                                 inTn == "timestamp without time zone";
        const bool timestamptzIn = inTn == "timestamptz" ||
                                  inTn == "timestamp with time zone";
        const std::string zoneType = toLower(a[0].typeName);
        const bool intervalZone = zoneType == "interval";
        const bool textZone = zoneType == "text" || zoneType == "varchar" ||
            zoneType == "character varying" || zoneType == "char" ||
            zoneType == "character" || zoneType == "bpchar" ||
            zoneType == "name" || zoneType == "unknown";
        if ((!timestampIn && !timestamptzIn) || (!textZone && !intervalZone))
            throw DbError("42883", "function timezone(" + zoneType + ", " + inTn + ") does not exist");
        const std::string resultType = timestampIn ? "timestamptz" : "timestamp";
        // Resolve the overload before NULL propagation, so NULL::integer is
        // still a type error instead of a successful NULL timestamp.
        if (a[0].isNull || a[1].isNull) return ExprValue(resultType, "", true);
        IntervalParts shift;
        if (intervalZone) {
            shift = parseIntervalText(a[0].value);
            if (!shift.ok || shift.months || shift.days)
                throw DbError("22023", "time zone interval must not include months or days");
            if (timestampIn) {
                if (shift.micros == std::numeric_limits<long long>::lowest())
                    throw DbError("22015", "time zone interval is out of range");
                shift.micros = -shift.micros;
            }
        } else {
            const long long offMin = timezoneOffsetAt(a[0].value, a[1].value, timestampIn);
            shift.micros = (timestampIn ? -offMin : offMin) * 60000000LL;
        }
        std::string out = timestampShift(a[1].value, shift, true);
        if (out.empty()) return ExprValue(resultType, "", true);
        // PG: timezone(zone, timestamptz) -> timestamp (local wall time);
        //     timezone(zone, timestamp)  -> timestamptz (UTC instant).
        // Untyped literals resolve to the timestamptz overload here, as in
        // PostgreSQL, and therefore keep the plain local rendering.
        if (!timestampIn) {
            return ExprValue("timestamp", out, false);
        }
        return ExprValue("timestamptz", out + "+00", false);
    };

    // ------------------ full-text search ------------------
    // to_tsvector([config,] text): tokens -> 'lex':pos entries, canonical.
    functions_["to_tsvector"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a.back().isNull) return ExprValue("tsvector", "", true);
        return ExprValue("tsvector", tsBuildVector(a.back().value), false);
    };
    // plainto_tsquery([config,] text): plain words ANDed together.
    functions_["plainto_tsquery"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a.back().isNull) return ExprValue("tsquery", "", true);
        auto toks = tsTokenize(a.back().value);
        std::string q;
        for (const auto& t : toks) {
            if (!q.empty()) q += " & ";
            q += "'" + t + "'";
        }
        return ExprValue("tsquery", q, false);
    };
    // to_tsquery([config,] text): pass through (already &/|/!/<->-shaped),
    // or synthesize &'d terms for plain words.
    functions_["to_tsquery"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a.back().isNull) return ExprValue("tsquery", "", true);
        const std::string& v = a.back().value;
        if (v.find('&') != std::string::npos || v.find('|') != std::string::npos ||
            v.find('!') != std::string::npos || v.find("<->") != std::string::npos) {
            return ExprValue("tsquery", v, false);
        }
        auto toks = tsTokenize(v);
        std::string q;
        for (const auto& t : toks) {
            if (!q.empty()) q += " & ";
            q += "'" + t + "'";
        }
        return ExprValue("tsquery", q, false);
    };
    // setweight(tsvector, 'A'..'D'): tag every lexeme occurrence of the
    // vector with the given weight letter (PostgreSQL semantics; the
    // canonical output keeps only non-D labels).
    functions_["setweight"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull) {
            return ExprValue("tsvector", "", true);
        }
        char w = static_cast<char>(std::toupper(static_cast<unsigned char>(
            !a[1].value.empty() ? a[1].value[0] : 'D')));
        if (w < 'A' || w > 'D') return ExprValue("tsvector", "", true);
        TsVectorLex lex = tsLexemesW(a[0].value);
        std::vector<std::pair<size_t, std::string>> items;  // (sortKey..., lexeme)
        (void)items;
        // Serialize canonically: lexemes sorted length-first then bytewise
        // (the engine normalizer's order), positions merged and sorted.
        std::vector<std::string> keys;
        for (const auto& kv : lex.occ) keys.push_back(kv.first);
        std::sort(keys.begin(), keys.end(), [](const std::string& x, const std::string& y) {
            if (x.size() != y.size()) return x.size() < y.size();
            return x < y;
        });
        std::string out;
        for (const auto& k : keys) {
            auto it = lex.occ.find(k);
            if (it == lex.occ.end()) continue;
            std::map<int, char> pos;  // dedupe by position
            for (const auto& pw : it->second) pos[pw.first] = w;
            if (!out.empty()) out += ' ';
            out += '\'' + k + '\'';
            bool any = false;
            for (const auto& pp : pos) {
                if (pp.first <= 0) continue;  // positionless lexeme stays bare
                out += (any ? "," : ":");
                any = true;
                out += std::to_string(pp.first);
                if (w != 'D') out += w;
            }
        }
        std::string canon;
        if (!out.empty() && g_engine.normalizeTsVectorText(out, canon)) return ExprValue("tsvector", canon, false);
        return ExprValue("tsvector", out, false);
    };
    // ts_rank(tsvector, tsquery [, weights float4[]]): matched-term
    // coverage weighted by the query's term count and positional density
    // of matches.  The optional weights array follows PostgreSQL's
    // {D,C,B,A} ordering (default {0.1,0.2,0.4,1.0}): each occurrence
    // contributes its weight letter's value.
    functions_["ts_rank"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull) {
            return ExprValue("double precision", "", true);
        }
        // weights: array literal {d,c,b,a}
        double w[4] = {0.1, 0.2, 0.4, 1.0};
        if (a.size() >= 3 && !a[2].isNull) {
            const std::string& wv = a[2].value;
            std::vector<double> parsed;
            std::string cur;
            for (char ch : wv) {
                if (ch == '{' || ch == ' ') continue;
                if (ch == ',' || ch == '}') {
                    if (!cur.empty()) {
                        try { parsed.push_back(std::stod(cur)); }
                        catch (...) { parsed.push_back(0.0); }
                        cur.clear();
                    }
                    if (ch == '}') break;
                } else {
                    cur += ch;
                }
            }
            if (parsed.size() >= 4) {
                // PostgreSQL order: {D-weight, C, B, A}
                w[0] = parsed[0]; w[1] = parsed[1]; w[2] = parsed[2]; w[3] = parsed[3];
            }
        }
        TsVectorLex lex = tsLexemesW(a[0].value);
        TsQueryTerms qt = tsQueryTerms(a[1].value);
        if (qt.terms.empty()) {
            return ExprValue("double precision", "0", false);
        }
        size_t matchedTerms = 0;
        double weightedDensity = 0;
        for (const auto& t : qt.terms) {
            auto it = lex.occ.find(t);
            if (it == lex.occ.end()) continue;
            ++matchedTerms;
            for (const auto& pw : it->second) {
                // weights[] is in PostgreSQL's {D,C,B,A} order, so letter A
                // maps to slot 3 and letter D to slot 0.
                int idx = (pw.second >= 'A' && pw.second <= 'D')
                              ? ('D' - pw.second)
                              : 0;
                weightedDensity += w[idx] * (pw.first > 0 ? 1.0 / pw.first : 1.0);
            }
        }
        // Term coverage stays monotone in matched terms; the weights array
        // scales each occurrence's positional-density contribution by its
        // weight letter (PostgreSQL {D,C,B,A} ordering).
        double coverage = static_cast<double>(matchedTerms) /
                          static_cast<double>(qt.terms.size());
        char buf[32];
        std::snprintf(buf, sizeof(buf), "%.4f",
                      0.05 + coverage * 0.4 +
                          (coverage > 0 ? std::min(0.5, weightedDensity * 0.1) : 0.0));
        return ExprValue("double precision", buf, false);
    };

    functions_["abs"] = [](const std::vector<ExprValue>& a) {
        if (a.empty()) return ExprValue("numeric", "", true);
        const std::string type = toLower(a[0].typeName);
        if (a[0].isNull) {
            const std::string resultType =
                type == "real" || type == "float4" ? "real" :
                type == "double precision" || type == "double" ||
                type == "float8" ? "double precision" : a[0].typeName;
            return ExprValue(resultType, "", true);
        }
        if (isIntegerTypeName(a[0].typeName)) {
            long long value = 0;
            const auto declared=common_type_detail::canonical(a[0].typeName);
            const int64_t minimum=declared=="smallint"?std::numeric_limits<int16_t>::lowest():
                declared=="integer"?std::numeric_limits<int32_t>::lowest():std::numeric_limits<int64_t>::lowest();
            const int64_t maximum=declared=="smallint"?std::numeric_limits<int16_t>::max():
                declared=="integer"?std::numeric_limits<int32_t>::max():std::numeric_limits<int64_t>::max();
            if (!parseInt64Exact(a[0].value, value) || value<=minimum || value>maximum)
                throw DbError("22003","integer out of range");
            return ExprValue(
                a[0].typeName,
                std::to_string(value < 0 ? -value : value), false);
        }
        if (isNumericTypeName(a[0].typeName)) {
            auto n = tryParseNumeric(a[0].value);
            if (n) {
                if (n->isNaN())
                    return ExprValue("numeric", "NaN", false);
                if (n->isInfinite())
                    return ExprValue("numeric", "Infinity", false);
                return ExprValue(
                    "numeric", (n->sign() < 0 ? -(*n) : *n).toString(), false);
            }
        }
        if (type == "real" || type == "float4") {
            const float value = std::fabs(
                static_cast<float>(scalarDoubleArgument(a[0])));
            return ExprValue(
                "real", formatFloatingCastValue(value), false);
        }
        const double value = std::fabs(scalarDoubleArgument(a[0]));
        return ExprValue(
            "double precision", formatFloatingCastValue(value), false);
    };
    functions_["text"] = [](const std::vector<ExprValue>& args) {
        if (args.size() != 1) throw DbError("42883", "text requires one argument");
        return declaredTextResult(args.front(), common_type_detail::canonical(args.front().typeName));
    };
    functions_["scale"] = [](const std::vector<ExprValue>& args) {
        if (args.size() != 1)
            throw DbError("42883", "function scale requires one numeric argument");
        if (args.front().isNull) return ExprValue("integer", "", true);
        const auto value = tryParseNumeric(args.front().value);
        if (!value) throw DbError("22P02", "invalid input syntax for type numeric");
        if (!value->isFinite()) return ExprValue("integer", "", true);
        return ExprValue("integer", std::to_string(value->scale()), false);
    };
    const auto trimmedFractionEnd = [](std::string_view text, size_t dot) {
        auto end = text.size();
        while (end > dot + 1 && text[end - 1] == '0') --end;
        return end;
    };
    functions_["min_scale"] = [trimmedFractionEnd](const std::vector<ExprValue>& args) {
        if (args.size() != 1)
            throw DbError("42883", "function min_scale requires one numeric argument");
        if (args.front().isNull) return ExprValue("integer", "", true);
        const auto value = tryParseNumeric(args.front().value);
        if (!value) throw DbError("22P02", "invalid input syntax for type numeric");
        if (!value->isFinite()) return ExprValue("integer", "", true);
        // Inspect the already-typed exact value, never the SQL spelling or a
        // floating approximation. Integer zeroes cannot reduce a scale.
        const auto text = value->toString();
        const auto dot = text.find('.');
        if (dot == std::string::npos) return ExprValue("integer", "0", false);
        return ExprValue("integer", std::to_string(trimmedFractionEnd(text, dot) - dot - 1), false);
    };
    functions_["trim_scale"] = [trimmedFractionEnd](const std::vector<ExprValue>& args) {
        if (args.size() != 1)
            throw DbError("42883", "function trim_scale requires one numeric argument");
        if (args.front().isNull) return ExprValue("numeric", "", true);
        const auto value = tryParseNumeric(args.front().value);
        if (!value) throw DbError("22P02", "invalid input syntax for type numeric");
        auto text = value->toString();
        // Canonical decimal output already has the correct sign and exponent
        // expansion. Removing its fractional padding cannot round the value.
        if (const auto dot = text.find('.'); dot != std::string::npos) {
            const auto end = trimmedFractionEnd(text, dot);
            text.resize(end == dot + 1 ? dot : end);
        }
        return ExprValue("numeric", std::move(text), false);
    };
    functions_["length"] = [](const std::vector<ExprValue>& a) {
        const std::string type = a.empty()?std::string{}:toLower(a[0].typeName);
        const bool geometric=type=="lseg" || type=="path";
        if (a.empty() || a[0].isNull ||
            (a.size() >= 2 && a[1].isNull)) {
            return ExprValue(geometric?"double precision":"integer", "", true);
        }
        if(geometric) {
            GeometryValue value;
            if(!parseGeometryValue(a[0].value,type,value))throw DbError("22P02","invalid input syntax for type "+type);
            double result=0;
            const auto& points=value.coordinates;
            for(size_t i=2;i+1<points.size();i+=2)result+=std::hypot(points[i]-points[i-2],points[i+1]-points[i-1]);
            if(type=="path" && !value.openPath && points.size()>2)
                result+=std::hypot(points[0]-points[points.size()-2],points[1]-points.back());
            return ExprValue("double precision",formatFloatingCastValue(result));
        }
        if(type=="tsvector")return ExprValue("integer",std::to_string(tsLexemesW(a[0].value).occ.size()));
        if(isBitStringTypeName(type))return ExprValue("integer",std::to_string(a[0].value.size()));
        const bool canonicalBytea = isCanonicalByteaType(type);
        const bool byteLength = canonicalBytea || type == "binary" ||
                                type == "varbinary";
        size_t length = 0;
        if (byteLength && a.size() >= 2) {
            const std::string bytes = canonicalBytea
                ? parseByteaOrThrow(a[0]).bytes() : a[0].value;
            (void)convertEncodingOrThrow(
                bytes, parseEncodingOrThrow(a[1]), BuiltinEncoding::Utf8,
                &length);
        } else if (canonicalBytea) {
            length = parseByteaOrThrow(a[0]).bytes().size();
        } else if (byteLength) {
            length = a[0].value.size();
        } else {
            length = utf8CharCount(std::string_view(a[0].value).substr(
                0, logicalCharacterByteLength(a[0])));
        }
        return ExprValue("integer", std::to_string(length), false);
    };
    functions_["lower"] = [](const std::vector<ExprValue>& a) {
        if (a.empty()) return ExprValue("text", "", true);
        // Overload: lower(anyrange) returns the lower bound (NULL if unbounded).
        if (typeIsRange(a[0].typeName)) {
            const std::string boundType = rangeBoundType(a[0].typeName);
            if (a[0].isNull) return ExprValue(boundType, "", true);
            RangeParts r = parseRangeLiteral(a[0].value);
            if (!r.valid || r.empty || r.loInf)
                return ExprValue(boundType, "", true);
            return ExprValue(boundType, r.lo, false);
        }
        ExprValue result("text", a[0].isNull ? "" :
            convertTextCase(textArgumentValue(a[0]), a[0].collation,
                            TextCaseConversion::Lower), a[0].isNull);
        result.collation = a[0].collation;
        return result;
    };
    functions_["upper"] = [](const std::vector<ExprValue>& a) {
        if (a.empty()) return ExprValue("text", "", true);
        // Overload: upper(anyrange) returns the upper bound (NULL if unbounded).
        if (typeIsRange(a[0].typeName)) {
            const std::string boundType = rangeBoundType(a[0].typeName);
            if (a[0].isNull) return ExprValue(boundType, "", true);
            RangeParts r = parseRangeLiteral(a[0].value);
            if (!r.valid || r.empty || r.hiInf)
                return ExprValue(boundType, "", true);
            return ExprValue(boundType, r.hi, false);
        }
        std::string s = a[0].isNull ? "" :
            convertTextCase(textArgumentValue(a[0]), a[0].collation,
                            TextCaseConversion::Upper);
        ExprValue result("text", std::move(s), a[0].isNull);
        result.collation = a[0].collation;
        return result;
    };
    functions_["substring"] = evaluateTextSubstring;
    auto scaleFloatingDecimal = [](double value, int scale,
                                   bool roundToNearest) {
        if (!std::isfinite(value) || value == 0.0) return value;

        // A double can represent decimal exponents down to roughly -324
        // (including subnormals) and finite values only through 1e308.
        // Outside that window the correctly scaled double is known without
        // constructing a zero or infinite pow(10, scale) multiplier.
        if (scale >= 324) return value;
        if (scale < -std::numeric_limits<double>::max_exponent10)
            return std::copysign(0.0, value);

        const double quantum = std::pow(10.0, -scale);
        if (quantum == 0.0) return value;
        if (!std::isfinite(quantum)) return std::copysign(0.0, value);

        const double scaled = value / quantum;
        if (!std::isfinite(scaled)) return value;
        const double integral = roundToNearest
            ? std::nearbyint(scaled) : std::trunc(scaled);
        return integral * quantum;
    };
    functions_["round"] = [scaleFloatingDecimal](const std::vector<ExprValue>& a) {
        if (a.empty()) return ExprValue("double precision", "", true);
        const std::string inputType = toLower(a[0].typeName);
        const bool exactNumeric = inputType == "numeric" ||
                                  inputType == "decimal";
        if (a[0].isNull || (a.size() >= 2 && a[1].isNull)) {
            return ExprValue(
                exactNumeric ? "numeric" : "double precision", "", true);
        }
        if (exactNumeric) {
            auto n = tryParseNumeric(a[0].value);
            if (n) {
                int scale = 0;
                if (a.size() >= 2) {
                    long long requestedScale = 0;
                    if (!parseInt64Exact(a[1].value, requestedScale) ||
                        requestedScale < std::numeric_limits<int>::lowest() ||
                        requestedScale > std::numeric_limits<int>::max()) {
                        throw std::runtime_error(
                            "integer out of range (SQLSTATE 22003)");
                    }
                    scale = static_cast<int>(requestedScale);
                }
                try {
                    return ExprValue(
                        "numeric", n->withScale(scale).toString(), false);
                } catch (const std::invalid_argument&) {
                    throw std::runtime_error(
                        "numeric value out of range (SQLSTATE 22003)");
                }
            }
        }
        // float8 round: half-to-even (rint), like PG float8.
        double v = scalarDoubleArgument(a[0]);
        if (a.size() >= 2) {
            long long requestedScale = 0;
            if (!parseInt64Exact(a[1].value, requestedScale) ||
                requestedScale < std::numeric_limits<int>::lowest() ||
                requestedScale > std::numeric_limits<int>::max()) {
                throw std::runtime_error(
                    "integer out of range (SQLSTATE 22003)");
            }
            const int p = static_cast<int>(requestedScale);
            v = scaleFloatingDecimal(v, p, true);
        } else {
            v = std::nearbyint(v);
        }
        return ExprValue(
            "double precision", formatFloatingCastValue(v), false);
    };
    // Internal IS NULL / IS NOT NULL forms (rewritten from postfix syntax
    // by the projection router and the scalar executor).
    functions_["is_null"] = [](const std::vector<ExprValue>& a) {
        bool n = a.empty() || a[0].isNull;
        return ExprValue("boolean", n ? "t" : "f", false);
    };
    functions_["is_not_null"] = [](const std::vector<ExprValue>& a) {
        bool n = a.empty() || a[0].isNull;
        return ExprValue("boolean", n ? "f" : "t", false);
    };


    // ------------------------------------------------------------------------
    // Math functions
    // ------------------------------------------------------------------------
    // PG float8 text output: shortest decimal that round-trips (Ryu-style
    // dtoa), tried from the fewest significant digits upward.
    auto float8Text = [](double v) {
        if (v != v) return std::string("NaN");
        if (std::isinf(v))
            return std::string(std::signbit(v) ? "-Infinity" : "Infinity");
        char buf[64];
        for (int prec = 15; prec <= 17; ++prec) {
            std::snprintf(buf, sizeof buf, "%.*g", prec, v);
            if (std::strtod(buf, nullptr) == v) break;
        }
        return std::string(buf);
    };
    auto float8Unary = [float8Text](const std::vector<ExprValue>& a,
                                    double (*fn)(double)) {
        if (a.empty() || a[0].isNull) return ExprValue("double precision", "", true);
        return ExprValue("double precision", float8Text(fn(parseDoubleCastValue(a[0]))), false);
    };
    auto boundedFloat8 = [float8Text](const std::vector<ExprValue>& a,
                                      double (*fn)(double), double lower,
                                      double upper) {
        if (a.empty() || a[0].isNull)
            return ExprValue("double precision", "", true);
        const double argument = parseDoubleCastValue(a[0]);
        if (argument < lower || argument > upper) {
            throw DbError("22003", "input is out of range");
        }
        return ExprValue(
            "double precision", float8Text(fn(argument)), false);
    };
    auto finiteFloat8 = [boundedFloat8](const std::vector<ExprValue>& a,
                                        double (*fn)(double)) {
        const double maximum = std::numeric_limits<double>::max();
        return boundedFloat8(a, fn, -maximum, maximum);
    };
    functions_["sin"]   = [finiteFloat8](const auto& a) { return finiteFloat8(a, std::sin); };
    functions_["cos"]   = [finiteFloat8](const auto& a) { return finiteFloat8(a, std::cos); };
    functions_["tan"]   = [finiteFloat8](const auto& a) { return finiteFloat8(a, std::tan); };
    functions_["asin"]  = [boundedFloat8](const auto& a) {
        return boundedFloat8(a, std::asin, -1.0, 1.0);
    };
    functions_["acos"]  = [boundedFloat8](const auto& a) {
        return boundedFloat8(a, std::acos, -1.0, 1.0);
    };
    functions_["atan"]  = [float8Unary](const auto& a) { return float8Unary(a, std::atan); };
    // Parse the resolved numeric overload without converting through double.
    auto parseTranscendentalNumeric = [](const ExprValue& input) {
        try {
            return Numeric(input.value);
        } catch (const NumericRangeError& error) {
            throw DbError("22003", error.what());
        } catch (const std::invalid_argument&) {
            throw DbError("22P02", "invalid numeric input");
        }
    };
    // Exact base-10 powers can be recognized digit-by-digit, without a
    // floating tolerance. Their integer logarithm has no approximation error.
    auto exactPowerTenLog = [](const Numeric& number, int baseScale)
            -> std::optional<ExprValue> {
        if (!number.isFinite() || number.sign() <= 0) return std::nullopt;
        std::string digits = number.toString();
        const size_t point = digits.find('.');
        const size_t integerDigits = point == std::string::npos ? digits.size() : point;
        if (point != std::string::npos) digits.erase(point, 1);
        const size_t first = digits.find_first_not_of('0');
        if (first == std::string::npos || digits[first] != '1' ||
            digits.find_first_not_of('0', first + 1) != std::string::npos)
            return std::nullopt;
        const int exponent = static_cast<int>(integerDigits) - static_cast<int>(first) - 1;
        // PostgreSQL log_var estimates ln weights in decimal to select result
        // scale. For 10^k, ln(10^k) = k * ln(10); k=0 is exact zero.
        int lnWeight = 0;
        if (exponent != 0)
            lnWeight = static_cast<int>(std::log10(std::fabs(static_cast<double>(exponent)) * 2.302585092994046));
        const int scale = std::min(Numeric::kMaxPrecision,
            std::max({0, 16 - lnWeight, number.scale(), baseScale}));
        std::string text = std::to_string(exponent);
        if (scale) text += "." + std::string(static_cast<size_t>(scale), '0');
        // The backend's current 1000-digit numeric representation must be
        // able to carry the same value *and scale* over binary/storage paths.
        try { (void)Numeric(text); }
        catch (const NumericRangeError&) { throw DbError("22003", "numeric value out of range"); }
        return ExprValue("numeric", std::move(text), false);
    };
    auto numericLogarithm = [exactPowerTenLog](const Numeric& value, const Numeric& base) {
        // PostgreSQL checks NaN first, then domain errors, then infinity.
        if (base.isNaN() || value.isNaN()) return ExprValue("numeric", "NaN", false);
        const auto inputSign = [](const Numeric& n) {
            return n.isInfinite() ? (n.toString().front() == '-' ? -1 : 1) : n.sign();
        };
        const int baseSign = inputSign(base), valueSign = inputSign(value);
        const auto reject = [](int sign) {
            if (sign < 0) throw DbError("2201E", "cannot take logarithm of a negative number");
            if (sign == 0) throw DbError("2201E", "cannot take logarithm of zero");
        };
        if (base.isInfinite() || value.isInfinite()) {
            if (baseSign < 0 || valueSign < 0) reject(-1);
            if (baseSign == 0 || valueSign == 0) reject(0);
        } else {
            reject(baseSign);
            reject(valueSign);
        }
        if (!base.isInfinite() && !value.isInfinite() && base == Numeric(1))
            throw DbError("22012", "division by zero");
        // Keep the existing exact power-of-ten fast path, including its scale
        // and actual Numeric capacity check.
        if (base.isFinite() && value.isFinite() && base == Numeric(10))
            if (auto result = exactPowerTenLog(value, base.scale())) return *result;
        try {
            return ExprValue("numeric", value.logarithm(base).toString(), false);
        } catch (const NumericRangeError& error) {
            throw DbError("22003", error.what());
        } catch (const std::domain_error& error) {
            // Base one was handled above, so only a domain failure remains.
            throw DbError("2201E", error.what());
        }
    };
    auto floatTranscendental = [float8Text](const ExprValue& input, bool exponential, bool baseTen) {
        const double argument = parseDoubleCastValue(input);
        double result;
        if (exponential) {
            if (std::isnan(argument)) result = argument;
            else if (std::isinf(argument)) result = argument > 0 ? argument : 0.0;
            else {
                errno = 0;
                result = std::exp(argument);
                if (errno == ERANGE || std::isinf(result) || result == 0.0)
                    throw DbError("22003", "value out of range: overflow or underflow");
            }
        } else {
            if (argument == 0.0) throw DbError("2201E", "cannot take logarithm of zero");
            if (argument < 0.0) throw DbError("2201E", "cannot take logarithm of a negative number");
            result = baseTen ? std::log10(argument) : std::log(argument);
            if ((std::isinf(result) && !std::isinf(argument)) ||
                (result == 0.0 && argument != 1.0))
                throw DbError("22003", "value out of range: overflow or underflow");
        }
        return ExprValue("double precision", float8Text(result), false);
    };
    functions_["exp"] = [floatTranscendental](const auto& a) {
        const bool decimal = !a.empty() &&
            ExprHelper::canonicalResultTypeName(a[0].typeName) == "numeric";
        if (a.empty() || a[0].isNull)
            return ExprValue(decimal ? "numeric" : "double precision", "", true);
        if (!decimal) return floatTranscendental(a[0], true, false);
        try {
            return ExprValue("numeric", Numeric(a[0].value).exponential().toString(), false);
        } catch (const NumericRangeError& error) {
            throw DbError("22003", error.what());
        }
    };
    functions_["ln"] = [parseTranscendentalNumeric, floatTranscendental](const auto& a) {
        const bool decimal = !a.empty() && ExprHelper::canonicalResultTypeName(a[0].typeName) == "numeric";
        if (a.empty() || a[0].isNull) return ExprValue(decimal ? "numeric" : "double precision", "", true);
        if (!decimal) return floatTranscendental(a[0], false, false);
        const Numeric value = parseTranscendentalNumeric(a[0]);
        try {
            return ExprValue("numeric", value.naturalLogarithm().toString(), false);
        } catch (const NumericRangeError& error) {
            throw DbError("22003", error.what());
        } catch (const std::domain_error& error) {
            throw DbError("2201E", error.what());
        }
    };
    functions_["sqrt"] = [](const auto& a) {
        const bool decimal = !a.empty() &&
            ExprHelper::canonicalResultTypeName(a[0].typeName) == "numeric";
        const std::string resultType = decimal ? "numeric" : "double precision";
        if (a.empty() || a[0].isNull) return ExprValue(resultType, "", true);
        if (decimal) {
            const Numeric input(a[0].value);
            try {
                return ExprValue(resultType, input.squareRoot().toString(), false);
            } catch (const std::domain_error& error) {
                throw DbError("2201F", error.what());
            } catch (const std::invalid_argument& error) {
                throw DbError("22003", error.what());
            }
        }
        const double input = ExprHelper::canonicalResultTypeName(a[0].typeName) == "real"
            ? static_cast<double>(parseRealCastValue(a[0])) : parseDoubleCastValue(a[0]);
        if (input < 0) throw DbError("2201F", "cannot take square root of a negative number");
        return ExprValue(resultType, formatFloatingCastValue(std::sqrt(input)), false);
    };
    functions_["log"] = [parseTranscendentalNumeric, numericLogarithm, floatTranscendental](
                            const std::vector<ExprValue>& a) {
        const bool decimal = a.size() >= 2 || (!a.empty() && ExprHelper::canonicalResultTypeName(a[0].typeName) == "numeric");
        if (a.empty() || a[0].isNull) return ExprValue(decimal ? "numeric" : "double precision", "", true);
        if (!decimal) return floatTranscendental(a[0], false, true);
        if (a.size() >= 2) {
            if (a[1].isNull) return ExprValue("numeric", "", true);
            const Numeric base = parseTranscendentalNumeric(a[0]);
            const Numeric value = parseTranscendentalNumeric(a[1]);
            return numericLogarithm(value, base);
        }
        return numericLogarithm(parseTranscendentalNumeric(a[0]), Numeric(10));
    };
    functions_["log10"] = [parseTranscendentalNumeric, numericLogarithm, floatTranscendental](const auto& a) {
        const bool decimal = !a.empty() && ExprHelper::canonicalResultTypeName(a[0].typeName) == "numeric";
        if (a.empty() || a[0].isNull) return ExprValue(decimal ? "numeric" : "double precision", "", true);
        if (!decimal) return floatTranscendental(a[0], false, true);
        return numericLogarithm(parseTranscendentalNumeric(a[0]), Numeric(10));
    };
    auto integralRound = [float8Text](const std::vector<ExprValue>& a,
                                      bool towardPositiveInfinity) {
        if (a.empty())
            return ExprValue("double precision", "", true);
        const std::string type = toLower(a[0].typeName);
        const bool exactNumeric = type == "numeric" || type == "decimal";
        if (a[0].isNull) {
            return ExprValue(
                exactNumeric ? "numeric" : "double precision", "", true);
        }
        if (exactNumeric) {
            const auto value = tryParseNumeric(a[0].value);
            if (!value) return ExprValue("numeric", "", true);
            if (!value->isFinite())
                return ExprValue("numeric", value->toString(), false);

            const std::string text = value->toString();
            const size_t decimalPoint = text.find('.');
            if (decimalPoint == std::string::npos)
                return ExprValue("numeric", text, false);
            const bool hasFraction = std::any_of(
                text.begin() + static_cast<std::ptrdiff_t>(decimalPoint + 1),
                text.end(), [](char digit) { return digit != '0'; });
            std::string integerText = text.substr(0, decimalPoint);
            if (integerText.empty() || integerText == "-") integerText += '0';
            Numeric result(integerText);
            if (hasFraction && towardPositiveInfinity && value->sign() > 0)
                result += Numeric(1);
            if (hasFraction && !towardPositiveInfinity && value->sign() < 0)
                result -= Numeric(1);
            return ExprValue("numeric", result.toString(), false);
        }

        const double result = towardPositiveInfinity
            ? std::ceil(scalarDoubleArgument(a[0])) : std::floor(scalarDoubleArgument(a[0]));
        return ExprValue("double precision", float8Text(result), false);
    };
    functions_["cbrt"]  = [float8Unary](const auto& a) { return float8Unary(a, std::cbrt); };
    functions_["ceil"]  = [integralRound](const auto& a) { return integralRound(a, true); };
    functions_["floor"] = [integralRound](const auto& a) { return integralRound(a, false); };
    functions_["trunc"] = [scaleFloatingDecimal,
                            float8Text](const std::vector<ExprValue>& a) {
        // trunc(x) truncates toward zero; trunc(x, n) keeps n decimal places.
        if (a.empty()) return ExprValue("double precision", "", true);
        const std::string inputType = toLower(a[0].typeName);
        const bool exactNumeric = inputType == "numeric" ||
                                  inputType == "decimal";
        if (a[0].isNull || (a.size() >= 2 && a[1].isNull)) {
            return ExprValue(
                exactNumeric ? "numeric" : "double precision", "", true);
        }
        if (exactNumeric) {
            auto value = tryParseNumeric(a[0].value);
            if (value) {
                long long requestedScale = 0;
                if (a.size() >= 2 &&
                    (!parseInt64Exact(a[1].value, requestedScale) ||
                     requestedScale < std::numeric_limits<int>::lowest() ||
                     requestedScale > std::numeric_limits<int>::max())) {
                    throw std::runtime_error(
                        "integer out of range (SQLSTATE 22003)");
                }

                if (!value->isFinite())
                    return ExprValue("numeric", value->toString(), false);

                std::string text = value->toString();
                if (requestedScale >= 0) {
                    const int scale = static_cast<int>(requestedScale);
                    if (scale >= value->scale()) {
                        try {
                            return ExprValue(
                                "numeric", value->withScale(scale).toString(),
                                false);
                        } catch (const std::invalid_argument&) {
                            throw std::runtime_error(
                                "numeric value out of range (SQLSTATE 22003)");
                        }
                    }

                    const size_t decimalPoint = text.find('.');
                    text.resize(decimalPoint + (scale == 0 ? 0 : 1 + scale));
                    return ExprValue(
                        "numeric", Numeric(text).toString(), false);
                }

                const bool negative = !text.empty() && text.front() == '-';
                const size_t integerStart = negative ? 1 : 0;
                const size_t decimalPoint = text.find('.');
                std::string integerPart = text.substr(
                    integerStart, decimalPoint - integerStart);
                const uint64_t places =
                    static_cast<uint64_t>(-(requestedScale + 1)) + 1;
                if (places >= integerPart.size())
                    return ExprValue("numeric", "0", false);

                integerPart.replace(integerPart.size() - places,
                                    static_cast<size_t>(places),
                                    static_cast<size_t>(places), '0');
                const bool isZero = std::all_of(
                    integerPart.begin(), integerPart.end(),
                    [](char digit) { return digit == '0'; });
                return ExprValue(
                    "numeric",
                    negative && !isZero ? "-" + integerPart : integerPart,
                    false);
            }
        }

        double v = scalarDoubleArgument(a[0]);
        if (a.size() >= 2) {
            long long requestedScale = 0;
            if (!parseInt64Exact(a[1].value, requestedScale) ||
                requestedScale < std::numeric_limits<int>::lowest() ||
                requestedScale > std::numeric_limits<int>::max()) {
                throw std::runtime_error(
                    "integer out of range (SQLSTATE 22003)");
            }
            const int n = static_cast<int>(requestedScale);
            return ExprValue(
                "double precision",
                float8Text(scaleFloatingDecimal(v, n, false)), false);
        }
        return ExprValue(
            "double precision", float8Text(std::trunc(v)), false);
    };

    functions_["atan2"] = [float8Text](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull)
            return ExprValue("double precision", "", true);
        return ExprValue("double precision",
                         float8Text(std::atan2(parseDoubleCastValue(a[0]), parseDoubleCastValue(a[1]))), false);
    };
    // Reduce in degrees before converting to radians. Converting a huge angle
    // first loses the low bits that decide its quadrant. Handle common exact
    // values directly instead of trying to round a result near an axis.
    constexpr double radiansInDegree = 0.0174532925199432957692;
    constexpr double quarterPi = 0.78539816339744830962;
    const auto sineOfAcuteDegree = [radiansInDegree](double x) {
        if (x == 0.0) return x; // Preserve the sign of a zero input.
        if (x == 30.0) return 0.5;
        if (x == 90.0) return 1.0;
        return x <= 45.0 ? std::sin(x * radiansInDegree)
                         : std::cos((90.0 - x) * radiansInDegree);
    };
    const auto forwardDegree = [radiansInDegree, sineOfAcuteDegree](double x, std::string_view op) {
        if (std::isnan(x)) return x;
        if (!std::isfinite(x)) throw DbError("22003", "input is out of range");
        const double reduced = std::abs(x) < 360.0 ? x : std::fmod(x, 360.0);
        double angle = std::abs(reduced);
        bool negativeSine = reduced < 0.0;
        if (angle > 180.0) {
            angle = 360.0 - angle;
            negativeSine = !negativeSine;
        }
        const bool negativeCosine = angle > 90.0;
        if (negativeCosine) angle = 180.0 - angle;
        if (op == "sind") {
            const double sine = sineOfAcuteDegree(reduced == 0.0 ? reduced : angle);
            return negativeSine ? -sine : sine;
        }
        if (op == "cosd") {
            const double cosine = angle <= 45.0 ? std::cos(angle * radiansInDegree)
                                               : sineOfAcuteDegree(90.0 - angle);
            return negativeCosine ? -cosine : cosine;
        }
        const bool cotangent = op == "cotd";
        const bool negative = negativeSine != negativeCosine;
        double magnitude;
        if (angle == 45.0) {
            magnitude = 1.0;
        } else {
            // tan at the complement avoids precision loss near the pole
            // and keeps both TAN and COT to a single libm call.
            const bool nearAxis = angle <= 45.0;
            const double smallTangent = std::tan((nearAxis ? angle : 90.0 - angle) * radiansInDegree);
            magnitude = nearAxis == cotangent ? 1.0 / smallTangent : smallTangent;
        }
        if (magnitude == 0.0) return 0.0;
        return negative || (cotangent && reduced == 0.0 && std::signbit(reduced))
            ? -magnitude : magnitude;
    };
    const auto inverseDegree = [quarterPi](double x, std::string_view op) {
        if (op == "atand") return (std::atan(x) / quarterPi) * 45.0;
        if (std::isnan(x)) return x;
        if (std::abs(x) > 1.0) throw DbError("22003", "input is out of range");
        if (op == "acosd") {
            if (x == 0.5) return 60.0;
            if (x == -0.5) return 120.0;
            return (std::acos(x) / quarterPi) * 45.0;
        }
        if (std::abs(x) == 0.5) return std::copysign(30.0, x);
        return (std::asin(x) / quarterPi) * 45.0;
    };
    for (const auto name : degreeTrigNames) {
        functions_[std::string(name)] = [name, float8Text, forwardDegree, inverseDegree, quarterPi](
            const std::vector<ExprValue>& a) {
            if (a.empty() || a[0].isNull ||
                (name == "atan2d" && (a.size() < 2 || a[1].isNull)))
                return ExprValue("double precision", "", true);
            const double x = parseDoubleCastValue(a[0]);
            const double value = name == "atan2d"
                ? (std::atan2(x, parseDoubleCastValue(a[1])) / quarterPi) * 45.0
                : name.front() == 'a' ? inverseDegree(x, name) : forwardDegree(x, name);
            return ExprValue("double precision", float8Text(value), false);
        };
        volatility_[std::string(name)] = 'i';
    }
    // power(a, b): PG numeric-power semantics. Both args integral and the
    // result exact -> bare integer; otherwise 16 fractional digits (PG's
    // numeric exp/ln presentation, e.g. power(2.5,2) -> 6.2500000000000000).
    functions_["power"] = [float8Text](const std::vector<ExprValue>& a) {
        if (a.size() < 2)
            return ExprValue("double precision", "", true);
        const std::string leftType = toLower(a[0].typeName);
        const std::string rightType = toLower(a[1].typeName);
        const bool exactNumeric = leftType == "numeric" ||
                                  leftType == "decimal" ||
                                  rightType == "numeric" ||
                                  rightType == "decimal";
        const char* resultType = exactNumeric ? "numeric" : "double precision";
        if (a[0].isNull || a[1].isNull)
            return ExprValue(resultType, "", true);
        // A floating overload computes in binary64, not by reparsing a
        // display string as an exact decimal. Preserve IEEE special values.
        if (!exactNumeric) {
            const double base = scalarDoubleArgument(a[0]);
            const double exponent = scalarDoubleArgument(a[1]);
            double result = 0.0;
            if (std::isnan(base) || std::isnan(exponent)) {
                result = exponent == 0.0 || base == 1.0
                    ? 1.0 : std::numeric_limits<double>::quiet_NaN();
            } else {
                if ((base == 0.0 && exponent < 0.0) ||
                    (base < 0.0 && std::isfinite(exponent) &&
                     std::floor(exponent) != exponent))
                    throw DbError("2201F", "invalid argument for power function");
                errno = 0;
                result = std::pow(base, exponent);
                const int error = errno;
                if (std::isfinite(base) && std::isfinite(exponent) &&
                    (error == ERANGE || !std::isfinite(result) ||
                     (result == 0.0 && base != 0.0)))
                    throw DbError("22003", "floating-point value out of range");
            }
            return ExprValue("double precision", float8Text(result), false);
        }
        const long double baseValue = scalarDoubleArgument(a[0]);
        const long double exponentValue = scalarDoubleArgument(a[1]);
        if ((baseValue == 0 && exponentValue < 0) ||
            (baseValue < 0 && std::isfinite(exponentValue) &&
             std::trunc(exponentValue) != exponentValue)) {
            throw std::runtime_error(
                "invalid argument for power function (SQLSTATE 2201F)");
        }
        auto isIntVal = [](const ExprValue& e) {
            if (e.isNull) return false;
            std::string s = e.value;
            return s.find('.') == std::string::npos;
        };
        // PG power presents 17 significant digits: display scale =
        // 17 - integerDigits(result) (6.25 -> 16 frac, 15.625 -> 15,
        // 1801.00081924 -> 13).
        auto displayScale = [](long double val) -> int {
            int intDigits = (val == 0) ? 1 : static_cast<int>(std::floor(std::log10(std::fabs(val > 0 ? val : -val)))) + 1;
            int sc = 17 - intDigits;
            return sc < 0 ? 0 : sc;
        };
        // Small integer exponent on a decimal base: PG multiplies exactly
        // in numeric arithmetic (power_var_int).
        long long integerExponent = 0;
        if (isIntVal(a[1]) &&
            parseInt64Exact(a[1].value, integerExponent)) {
            const long long e = integerExponent;
            auto nb = tryParseNumeric(a[0].value);
            if (nb && e >= -1000 && e <= 1000) {
                try {
                    Numeric r(1);
                    Numeric base = (e < 0) ? (Numeric(1) / *nb) : *nb;
                    const long long exponentMagnitude = e < 0 ? -e : e;
                    for (long long i = 0; i < exponentMagnitude; ++i)
                        r = r * base;
                    if (!r.isFinite() && !exactNumeric) {
                        throw std::runtime_error(
                            "numeric value out of range (SQLSTATE 22003)");
                    }
                    if (!r.isFinite())
                        return ExprValue("numeric", r.toString(), false);
                    if (!exactNumeric && isIntVal(a[0]) && isIntVal(a[1])) {
                        std::string rs = r.toString();
                        if (rs.find('.') == std::string::npos)
                            return ExprValue("double precision", rs, false);
                    }
                    long double rl =
                        std::strtold(r.toString().c_str(), nullptr);
                    return ExprValue(
                        resultType,
                        r.withScale(displayScale(rl)).toString(), false);
                } catch (const std::invalid_argument&) {
                    throw std::runtime_error(
                        "numeric value out of range (SQLSTATE 22003)");
                }
            }
        }
        // PG numeric power computes exp/ln in extended precision; long double matches its 16-digit output.
        long double lv = powl(scalarDoubleArgument(a[0]), scalarDoubleArgument(a[1]));
        if (!std::isfinite(lv) && !exactNumeric) {
            throw std::runtime_error(
                "numeric value out of range (SQLSTATE 22003)");
        }
        if (!std::isfinite(lv)) {
            return ExprValue(
                "numeric", std::isnan(lv) ? "NaN" :
                std::signbit(lv) ? "-Infinity" : "Infinity", false);
        }
        double v = static_cast<double>(lv);
        if (!exactNumeric && isIntVal(a[0]) && isIntVal(a[1]) &&
            v == std::floor(v) && std::fabs(v) < 1e15)
            return ExprValue("double precision", std::to_string(static_cast<long long>(v)), false);
        std::ostringstream out;
        out << std::fixed << std::setprecision(displayScale(lv)) << lv;
        return ExprValue(resultType, out.str(), false);
    };
    functions_["mod"] = [](const std::vector<ExprValue>& a) {
        std::string resultType = "integer";
        if (a.size() >= 2) {
            const auto left = arithmetic_detail::numericTypeName(a[0].typeName);
            const auto right = arithmetic_detail::numericTypeName(a[1].typeName);
            const auto declaredIntegralOrNumeric = [](const std::string& type) {
                return arithmetic_detail::integerWidth(type) || type == "numeric";
            };
            // Pick the finite declared result domain before strict NULL
            // handling, without parsing NULL payloads or tightening the
            // existing permissive native float/TEXT fallback.
            if (declaredIntegralOrNumeric(left) && declaredIntegralOrNumeric(right))
                resultType = *arithmetic_detail::resultType("%", left, right);
        }
        if (a.size() < 2 || a[0].isNull || a[1].isNull)
            return ExprValue(resultType, "", true);
        auto isDecimal = [](const ExprValue& value) {
            const std::string type = toLower(value.typeName);
            return type == "numeric" || type == "decimal" ||
                   value.value.find('.') != std::string::npos;
        };
        if (isDecimal(a[0]) || isDecimal(a[1])) {
            const auto left = tryParseNumeric(a[0].value);
            const auto right = tryParseNumeric(a[1].value);
            if (!left || !right)
                return ExprValue("numeric", "", true);
            if (!left->isNaN() && !right->isNaN() && right->isFinite() &&
                right->sign() == 0) {
                throw std::runtime_error(
                    "division by zero (SQLSTATE 22012)");
            }
            try {
                Numeric remainder;
                if (left->isNaN() || right->isNaN() ||
                    left->isInfinite()) {
                    remainder = Numeric::nan();
                } else if (right->isInfinite()) {
                    remainder = *left;
                } else {
                    remainder = left->exactRemainder(*right);
                }
                const int scale = std::max(
                    numericTextScale(a[0].value, *left),
                    numericTextScale(a[1].value, *right));
                return ExprValue(
                    "numeric", remainder.withScale(scale).toString(), false);
            } catch (const std::invalid_argument&) {
                throw std::runtime_error(
                    "numeric value out of range (SQLSTATE 22003)");
            }
        }
        long long left = 0;
        long long right = 0;
        if (!parseInt64Exact(a[0].value, left) ||
            !parseInt64Exact(a[1].value, right)) {
            throw std::runtime_error(
                "integer out of range (SQLSTATE 22003)");
        }
        if (right == 0)
            throw std::runtime_error(
                "division by zero (SQLSTATE 22012)");
        const long long remainder =
            left == std::numeric_limits<int64_t>::lowest() && right == -1
                ? 0 : left % right;
        return ExprValue(resultType, std::to_string(remainder), false);
    };
    functions_["sign"] = [](const std::vector<ExprValue>& a) {
        if (a.empty())
            return ExprValue("double precision", "", true);
        const std::string type = toLower(a[0].typeName);
        if (a[0].isNull)
            return ExprValue(type == "numeric" || type == "decimal"
                                 ? "numeric" : "double precision", "", true);
        if (type == "numeric" || type == "decimal") {
            const auto value = tryParseNumeric(a[0].value);
            if (!value) return ExprValue("numeric", "", true);
            if (value->isNaN())
                return ExprValue("numeric", "NaN", false);
            int result = value->sign();
            if (value->isInfinite())
                result = value->toString().front() == '-' ? -1 : 1;
            return ExprValue("numeric", std::to_string(result), false);
        }
        const double value = scalarDoubleArgument(a[0]);
        return ExprValue(
            "double precision",
            std::to_string(value > 0 ? 1 : (value < 0 ? -1 : 0)), false);
    };
    functions_["pi"] = [float8Text](const std::vector<ExprValue>&) {
        return ExprValue("double precision", float8Text(std::atan(1.0) * 4.0), false);
    };
    functions_["random"] = [](const std::vector<ExprValue>&) {
        return ExprValue("double precision", std::to_string(static_cast<double>(std::rand()) / RAND_MAX), false);
    };
    functions_["gen_random_uuid"] = [](const std::vector<ExprValue>& a) {
        if (!a.empty()) {
            throw std::runtime_error(
                "function gen_random_uuid() does not accept arguments "
                "(SQLSTATE 42883)");
        }
        return ExprValue("uuid", UuidValue::generateV4().toString(), false);
    };
    functions_["uuidv4"] = [](const std::vector<ExprValue>& a) {
        if (!a.empty()) {
            throw std::runtime_error(
                "function uuidv4() does not accept arguments "
                "(SQLSTATE 42883)");
        }
        return ExprValue("uuid", UuidValue::generateV4().toString(), false);
    };
    functions_["uuidv7"] = [](const std::vector<ExprValue>& a) {
        if (a.size() > 1) {
            throw std::runtime_error(
                "function uuidv7(interval) accepts at most one argument "
                "(SQLSTATE 42883)");
        }
        if (!a.empty() && a[0].isNull)
            return ExprValue("uuid", "", true);
        const auto now = std::chrono::time_point_cast<
            std::chrono::microseconds>(std::chrono::system_clock::now());
        int64_t unixMicros = now.time_since_epoch().count();
        if (!a.empty()) {
            const IntervalParts shift = parseIntervalText(a[0].value);
            if (!shift.ok || !shiftUuidTimestamp(
                                 unixMicros, shift, unixMicros)) {
                throw std::runtime_error(
                    "UUIDv7 timestamp is out of range (SQLSTATE 22008)");
            }
        }
        UuidValue uuid;
        if (!UuidValue::generateV7At(unixMicros, a.empty(), uuid)) {
            throw std::runtime_error(
                "UUIDv7 timestamp is out of range (SQLSTATE 22008)");
        }
        return ExprValue("uuid", uuid.toString(), false);
    };
    functions_["uuid_extract_version"] = [](const std::vector<ExprValue>& a) {
        if (a.size() != 1) {
            throw std::runtime_error(
                "function uuid_extract_version(uuid) requires one argument "
                "(SQLSTATE 42883)");
        }
        if (a[0].isNull) return ExprValue("smallint", "", true);
        UuidValue uuid;
        if (!UuidValue::parse(a[0].value, uuid)) {
            throw std::runtime_error(
                "invalid input syntax for type uuid (SQLSTATE 22P02)");
        }
        const int version = uuid.version();
        return version < 0
            ? ExprValue("smallint", "", true)
            : ExprValue("smallint", std::to_string(version), false);
    };
    functions_["uuid_extract_timestamp"] = [](const std::vector<ExprValue>& a) {
        if (a.size() != 1) {
            throw std::runtime_error(
                "function uuid_extract_timestamp(uuid) requires one argument "
                "(SQLSTATE 42883)");
        }
        if (a[0].isNull) return ExprValue("timestamptz", "", true);
        UuidValue uuid;
        if (!UuidValue::parse(a[0].value, uuid)) {
            throw std::runtime_error(
                "invalid input syntax for type uuid (SQLSTATE 22P02)");
        }
        int64_t unixMicros = 0;
        if (!uuid.extractUnixMicros(unixMicros))
            return ExprValue("timestamptz", "", true);
        const std::string timestamp = formatUuidTimestamp(unixMicros);
        return ExprValue(
            "timestamptz", timestamp, timestamp.empty());
    };
    volatility_["uuid_extract_version"] = 'i';
    volatility_["uuid_extract_timestamp"] = 'i';
    // pow — alias of power; ceiling — alias of ceil
    functions_["pow"] = functions_["power"];
    functions_["ceiling"] = [integralRound](const auto& a) { return integralRound(a, true); };
    // A single binary64 operation avoids overflowing an intermediate x*pi
    // or x*180 when the converted angle is finite. Preserve nonzero
    // subnormals on input; asDouble()'s stod fallback would turn them into 0.
    constexpr double radiansPerDegree = 0.0174532925199432957692;
    functions_["degrees"] = [float8Text, radiansPerDegree](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("double precision", "", true);
        return ExprValue("double precision", float8Text(geometricFloatOperation(
            parseDoubleCastValue(a[0]), radiansPerDegree, true)), false);
    };
    functions_["radians"] = [float8Text, radiansPerDegree](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("double precision", "", true);
        return ExprValue("double precision", float8Text(geometricFloatOperation(
            parseDoubleCastValue(a[0]), radiansPerDegree)), false);
    };
    // cot — cotangent
    functions_["cot"] = [finiteFloat8](const std::vector<ExprValue>& a) {
        return finiteFloat8(a, [](double value) {
            return 1.0 / std::tan(value);
        });
    };
    // Hyperbolic functions
    functions_["sinh"]  = [float8Unary](const auto& a) { return float8Unary(a, std::sinh); };
    functions_["cosh"]  = [float8Unary](const auto& a) { return float8Unary(a, std::cosh); };
    functions_["tanh"]  = [float8Unary](const auto& a) { return float8Unary(a, std::tanh); };
    functions_["asinh"] = [float8Unary](const auto& a) { return float8Unary(a, std::asinh); };
    functions_["acosh"] = [boundedFloat8](const auto& a) {
        return boundedFloat8(
            a, std::acosh, 1.0,
            std::numeric_limits<double>::infinity());
    };
    functions_["atanh"] = [boundedFloat8](const auto& a) {
        return boundedFloat8(a, std::atanh, -1.0, 1.0);
    };
    // gcd / lcm — integer greatest common divisor / least common multiple
    auto integerBinaryResultType = [](const std::vector<ExprValue>& a) {
        for (size_t i = 0; i < std::min<size_t>(2, a.size()); ++i) {
            const std::string type = toLower(a[i].typeName);
            if (type == "bigint" || type == "int8")
                return std::string("bigint");
        }
        return std::string("integer");
    };
    auto decimalGcdLcm = [](const std::vector<ExprValue>& a,
                            bool leastCommonMultiple)
        -> std::optional<ExprValue> {
        bool numericOverload = false;
        for (size_t i = 0; i < std::min<size_t>(2, a.size()); ++i) {
            const std::string type = toLower(a[i].typeName);
            if (type == "numeric" || type == "decimal" ||
                type.rfind("numeric(", 0) == 0 ||
                type.rfind("decimal(", 0) == 0) {
                numericOverload = true;
            }
        }
        if (!numericOverload) return std::nullopt;
        if (a.size() < 2 || a[0].isNull || a[1].isNull)
            return ExprValue("numeric", "", true);

        const auto left = tryParseNumeric(a[0].value);
        const auto right = tryParseNumeric(a[1].value);
        if (!left || !right) {
            throw DbError("22P02", "invalid input syntax for type numeric");
        }
        if (!left->isFinite() || !right->isFinite())
            return ExprValue("numeric", "NaN", false);

        const int scale = std::max(numericTextScale(a[0].value, *left),
                                   numericTextScale(a[1].value, *right));
        const std::string leftMagnitude =
            numericMagnitudeAtScale(*left, scale);
        const std::string rightMagnitude =
            numericMagnitudeAtScale(*right, scale);
        const std::string divisor =
            gcdDecimalMagnitudes(leftMagnitude, rightMagnitude);
        std::string result = divisor;
        if (leastCommonMultiple) {
            if (leftMagnitude == "0" || rightMagnitude == "0") {
                result = "0";
            } else {
                const auto quotient =
                    divideDecimalMagnitudes(leftMagnitude, divisor);
                result = multiplyDecimalMagnitudes(
                    quotient.first, rightMagnitude);
                if (result.size() >
                    static_cast<size_t>(Numeric::kMaxPrecision)) {
                    throw DbError("22003", "numeric value out of range");
                }
            }
        }
        return ExprValue(
            "numeric", formatScaledDecimalMagnitude(result, scale), false);
    };
    functions_["gcd"] = [integerBinaryResultType, decimalGcdLcm](const std::vector<ExprValue>& a) {
        if (const auto numeric = decimalGcdLcm(a, false)) return *numeric;
        const std::string resultType = integerBinaryResultType(a);
        if (a.size() < 2 || a[0].isNull || a[1].isNull)
            return ExprValue(resultType, "", true);
        long long left = 0;
        long long right = 0;
        if (!parseInt64Exact(a[0].value, left) ||
            !parseInt64Exact(a[1].value, right)) {
            throw DbError("22003", "integer out of range");
        }
        auto magnitude = [](const long long value) -> uint64_t {
            return value < 0
                ? static_cast<uint64_t>(-(value + 1)) + 1
                : static_cast<uint64_t>(value);
        };
        uint64_t x = magnitude(left);
        uint64_t y = magnitude(right);
        while (y) { uint64_t t = x % y; x = y; y = t; }
        const uint64_t maximum = resultType == "bigint"
            ? static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
            : static_cast<uint64_t>(std::numeric_limits<int32_t>::max());
        if (x > maximum) {
            throw DbError("22003", "integer out of range");
        }
        return ExprValue(resultType, std::to_string(x), false);
    };
    functions_["lcm"] = [integerBinaryResultType, decimalGcdLcm](const std::vector<ExprValue>& a) {
        if (const auto numeric = decimalGcdLcm(a, true)) return *numeric;
        const std::string resultType = integerBinaryResultType(a);
        if (a.size() < 2 || a[0].isNull || a[1].isNull)
            return ExprValue(resultType, "", true);
        long long left = 0;
        long long right = 0;
        if (!parseInt64Exact(a[0].value, left) ||
            !parseInt64Exact(a[1].value, right)) {
            throw DbError("22003", "integer out of range");
        }
        auto magnitude = [](const long long value) -> uint64_t {
            return value < 0
                ? static_cast<uint64_t>(-(value + 1)) + 1
                : static_cast<uint64_t>(value);
        };
        const uint64_t x = magnitude(left);
        const uint64_t y = magnitude(right);
        if (x == 0 || y == 0) return ExprValue(resultType, "0", false);
        uint64_t gcd = x;
        uint64_t divisor = y;
        while (divisor) {
            const uint64_t remainder = gcd % divisor;
            gcd = divisor;
            divisor = remainder;
        }
        const unsigned __int128 result =
            static_cast<unsigned __int128>(x / gcd) * y;
        const uint64_t maximum = resultType == "bigint"
            ? static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
            : static_cast<uint64_t>(std::numeric_limits<int32_t>::max());
        if (result > maximum) {
            throw DbError("22003", "integer out of range");
        }
        return ExprValue(
            resultType, std::to_string(static_cast<uint64_t>(result)), false);
    };
    // div(y, x) — integer quotient of y / x, truncated toward zero
    functions_["div"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull) return ExprValue("numeric", "", true);
        const auto dividend = tryParseNumeric(a[0].value);
        const auto divisor = tryParseNumeric(a[1].value);
        if (!dividend || !divisor)
            return ExprValue("numeric", "", true);
        // PostgreSQL numeric division propagates NaN before checking for a
        // zero divisor; infinities and finite values still reject division
        // by zero.  truncDivide preserves the NaN result below.
        if (!dividend->isNaN() && divisor->isFinite() && divisor->sign() == 0)
            throw std::runtime_error(
                "division by zero (SQLSTATE 22012)");

        try {
            return ExprValue("numeric",
                numericTruncatedQuotient(*dividend, *divisor).toString(), false);
        } catch (const NumericRangeError&) {
            // The default-value receiver must see this implementation limit
            // as a failure instead of treating the SQL source as a value.
            throw DbError("22003", "numeric value out of range");
        }
    };
    // PostgreSQL returns unconstrained numeric, which can contain 131072
    // integer digits. 32177! fits, 32178! does not. Reject larger inputs
    // before doing any work, independently of NUMERIC(p,s) declarations.
    functions_["factorial"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("numeric", "", true);
        long long n = 0;
        if (!parseInt64Exact(a[0].value, n))
            return ExprValue("numeric", "", true);
        if (n < 0) throw DbError("22003", "factorial of a negative number is undefined");
        if (n > 32177) throw DbError("22003", "value overflows numeric format");

        // Multiply base 10^9 limbs by pairs of factors. Each pair fits
        // uint32_t and the product plus carry fits uint64_t.
        constexpr uint32_t base = 1000000000;
        std::vector<uint32_t> limbs{1};
        for (uint32_t i = static_cast<uint32_t>(n); i > 1; i -= 2) {
            checkForQueryInterrupt();
            const uint32_t factor = i * (i - 1);
            uint64_t carry = 0;
            for (auto& limb : limbs) {
                const uint64_t product = static_cast<uint64_t>(limb) * factor + carry;
                limb = static_cast<uint32_t>(product % base);
                carry = product / base;
            }
            while (carry) {
                limbs.push_back(static_cast<uint32_t>(carry % base));
                carry /= base;
            }
        }
        std::string text = std::to_string(limbs.back());
        text.reserve(9 * limbs.size());
        for (size_t i = limbs.size() - 1; i > 0; --i) {
            const auto digits = std::to_string(limbs[i - 1]);
            text.append(9 - digits.size(), '0');
            text += digits;
        }
        return ExprValue("numeric", std::move(text), false);
    };
    // Four-argument width_bucket has distinct exact-decimal and float8 callees.
    functions_["width_bucket"] = [](const std::vector<ExprValue>& a) {
        if (a.size() != 4)
            throw DbError("42883", "function does not exist: width_bucket");
        if (a[0].isNull || a[1].isNull || a[2].isNull || a[3].isNull)
            return ExprValue("integer", "", true);
        const int32_t count = parseInt32Argument(a[3]);
        if (count <= 0)
            throw DbError("2201G", "count must be greater than zero");
        const auto result = [](int64_t bucket) {
            return ExprValue("integer", std::to_string(bucket), false);
        };
        const auto pastLast = [count]() {
            if (count == std::numeric_limits<int32_t>::max())
                throw DbError("22003", "integer out of range");
            return count + 1;
        };

        // Resolution has coerced all three values to the selected overload.
        // Never pass NUMERIC through binary floating point: nearby endpoints,
        // very small values and finite large exponents must remain distinct.
        if (common_type_detail::canonical(a[0].typeName) == "numeric") {
            std::array<Numeric, 3> values;
            for (size_t i = 0; i < values.size(); ++i) {
                const auto parsed = tryParseNumeric(a[i].value);
                if (!parsed)
                    throw DbError("22P02", "invalid input syntax for type numeric");
                values[i] = *parsed;
            }
            const auto& operand = values[0];
            const auto& low = values[1];
            const auto& high = values[2];
            if (operand.isNaN() || low.isNaN() || high.isNaN())
                throw DbError("2201G",
                    "operand, lower bound, and upper bound cannot be NaN");
            if (low.isInfinite() || high.isInfinite())
                throw DbError("2201G", "lower and upper bounds must be finite");
            if (low == high)
                throw DbError("2201G", "lower bound cannot equal upper bound");
            const bool reversed = low > high;
            if (reversed ? operand > low : operand < low) return result(0);
            if (reversed ? operand <= high : operand >= high)
                return result(pastLast());

            // Scaled unsigned distances avoid rounding the quotient or
            // overflowing the precision cap in an intermediate subtraction.
            // Even a 1000-digit endpoint can have a wider temporary distance.
            const int scale = std::max({operand.scale(), low.scale(), high.scale()});
            const auto distance = [scale](const Numeric& upper, const Numeric& lower) {
                const auto x = numericMagnitudeAtScale(upper, scale);
                const auto y = numericMagnitudeAtScale(lower, scale);
                if (upper.sign() >= 0 && lower.sign() < 0)
                    return addDecimalMagnitudes(x, y);
                return upper.sign() < 0
                    ? subtractDecimalMagnitudes(y, x)
                    : subtractDecimalMagnitudes(x, y);
            };
            const auto numerator = multiplyDecimalMagnitudes(
                reversed ? distance(low, operand) : distance(operand, low),
                std::to_string(count));
            const auto denominator = reversed ? distance(low, high) : distance(high, low);
            const auto quotient = divideDecimalMagnitudes(numerator, denominator).first;
            long long bucket = 0;
            if (!parseInt64Exact(quotient, bucket) || bucket >= count)
                throw DbError("22003", "integer out of range");
            return result(bucket + 1);
        }

        const double operand = parseDoubleCastValue(a[0]);
        const double low = parseDoubleCastValue(a[1]);
        const double high = parseDoubleCastValue(a[2]);
        if (std::isnan(operand) || std::isnan(low) || std::isnan(high))
            throw DbError("2201G",
                "operand, lower bound, and upper bound cannot be NaN");
        if (!std::isfinite(low) || !std::isfinite(high))
            throw DbError("2201G", "lower and upper bounds must be finite");
        if (low == high)
            throw DbError("2201G", "lower bound cannot equal upper bound");
        const bool reversed = low > high;
        if (reversed ? operand > low : operand < low) return result(0);
        if (reversed ? operand <= high : operand >= high)
            return result(pastLast());

        // Use float8 operations for the float8 overload, including its
        // rounding at bucket edges. Halve finite inputs if their span overflows.
        const double span = reversed ? low - high : high - low;
        const double fraction = std::isinf(span)
            ? (reversed ? (low / 2 - operand / 2) / (low / 2 - high / 2)
                        : (operand / 2 - low / 2) / (high / 2 - low / 2))
            : (reversed ? (low - operand) / span : (operand - low) / span);
        const auto bucket = std::min<int64_t>(
            static_cast<int64_t>(count * fraction), count - 1);
        return result(bucket + 1);
    };

    // ------------------------------------------------------------------------
    // String functions
    // ------------------------------------------------------------------------
    functions_["if"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 3) return ExprValue("unknown", "", true);
        return !a[0].isNull && a[0].asBool() ? a[1] : a[2];
    };
    functions_["iif"] = functions_["if"];
    functions_["concat"] = [](const std::vector<ExprValue>& a) {
        // PG concat() ignores NULL arguments rather than returning NULL.
        std::string s;
        for (const auto& v : a) {
            if (v.isNull) continue;
            s += v.value;
        }
        return ExprValue("text", s, false);
    };
    functions_["trim"] = [](const std::vector<ExprValue>& a) {
        // Keyword form: trim([both|leading|trailing] [chars] from s).
        std::string dir = "both";
        size_t idx = 0;
        if (!a.empty() && (a[0].value == "both" || a[0].value == "leading" || a[0].value == "trailing")) { dir = a[0].value; idx = 1; }
        if (a.size() <= idx || a[idx].isNull) return ExprValue("text", "", true);
        if ((idx == 0 && a.size() > 1 && a[1].isNull) ||
            (idx == 1 && a.size() > 2 && a[2].isNull)) {
            return ExprValue("text", "", true);
        }
        std::string s, chars = " ";
        if (idx == 1 && a.size() > 2) {
            chars = textArgumentValue(a[1]);
            s = textArgumentValue(a[2]);
        } else if (idx == 0 && a.size() > 1) {
            s = textArgumentValue(a[0]);
            chars = textArgumentValue(a[1]);
        } else {
            s = textArgumentValue(a[idx]);
        }
        if (dir == "leading") {
            return ExprValue(
                "text", trimUtf8Characters(s, chars, true, false), false);
        }
        if (dir == "trailing") {
            return ExprValue(
                "text", trimUtf8Characters(s, chars, false, true), false);
        }
        return ExprValue(
            "text", trimUtf8Characters(s, chars, true, true), false);
    };
    functions_["ltrim"] = [](const std::vector<ExprValue>& a) {
        if (!a.empty() && isCanonicalByteaType(a[0].typeName))
            return evaluateByteaTrim(a, true, false);
        if (a.empty() || a[0].isNull ||
            (a.size() >= 2 && a[1].isNull)) {
            return ExprValue("text", "", true);
        }
        const std::string s = textArgumentValue(a[0]);
        std::string chars = (a.size() >= 2 && !a[1].isNull)
            ? textArgumentValue(a[1]) : " ";
        return ExprValue(
            "text", trimUtf8Characters(s, chars, true, false), false);
    };
    functions_["rtrim"] = [](const std::vector<ExprValue>& a) {
        if (!a.empty() && isCanonicalByteaType(a[0].typeName))
            return evaluateByteaTrim(a, false, true);
        if (a.empty() || a[0].isNull ||
            (a.size() >= 2 && a[1].isNull)) {
            return ExprValue("text", "", true);
        }
        const std::string s = textArgumentValue(a[0]);
        std::string chars = (a.size() >= 2 && !a[1].isNull)
            ? textArgumentValue(a[1]) : " ";
        return ExprValue(
            "text", trimUtf8Characters(s, chars, false, true), false);
    };
    functions_["replace"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 3 || a[0].isNull || a[1].isNull || a[2].isNull)
            return ExprValue("text", "", true);
        const std::string s = textArgumentValue(a[0]);
        const std::string from = textArgumentValue(a[1]);
        const std::string to = textArgumentValue(a[2]);
        if (from.empty()) return ExprValue("text", s, false);
        size_t pos = s.find(from);
        if (pos == std::string::npos) return ExprValue("text", s, false);

        // Search only the original input. Repeated in-place replacements
        // would move every remaining suffix for dense shrinking/growing
        // matches. Append each unmatched span and replacement once instead;
        // inserted text is never searched and matches remain nonoverlapping.
        std::string result;
        size_t begin = 0;
        do {
            result.append(s, begin, pos - begin);
            result += to;
            begin = pos + from.size();
            pos = s.find(from, begin);
        } while (pos != std::string::npos);
        result.append(s, begin, s.size() - begin);
        return ExprValue("text", std::move(result), false);
    };
    functions_["position"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull)
            return ExprValue("integer", "", true);
        if (isCanonicalByteaType(a[0].typeName) ||
            isCanonicalByteaType(a[1].typeName)) {
            const std::string needle = parseByteaOrThrow(a[0]).bytes();
            const std::string haystack = parseByteaOrThrow(a[1]).bytes();
            const size_t position = haystack.find(needle);
            return ExprValue(
                "integer",
                position == std::string::npos ? "0" :
                    std::to_string(position + 1),
                false);
        }
        const std::string needle = textArgumentValue(a[0]);
        const std::string haystack = textArgumentValue(a[1]);
        size_t pos = haystack.find(needle);
        if (pos == std::string::npos) return ExprValue("integer", "0", false);
        return ExprValue(
            "integer", std::to_string(utf8CharCount(haystack.substr(0, pos)) + 1),
            false);
    };
    functions_["left"] = [](const std::vector<ExprValue>& args) { return textEdge(args, true); };
    functions_["right"] = [](const std::vector<ExprValue>& args) { return textEdge(args, false); };
    functions_["repeat"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull) return ExprValue("text", "", true);
        const int32_t n = parseInt32Argument(a[1]);
        if (n <= 0) return ExprValue("text", "", false);
        const auto input = textArgumentView(a[0]);
        // The result of repeating empty text is known after argument
        // validation, regardless of n. Do not perform n empty appends.
        if (input.empty()) return ExprValue("text", "", false);
        if (static_cast<size_t>(n) > kMaxTextPayload / input.size()) {
            throw std::runtime_error(
                "requested text length exceeds the limit (SQLSTATE 54000)");
        }
        const size_t size = input.size() * static_cast<size_t>(n);
        if (input.size() == 1) return ExprValue("text", std::string(size, input.front()));
        std::string result;
        result.reserve(size);
        result.append(input);
        // The prefix consists of complete copies. Double it in place,
        // then copy only the remaining whole repetitions.
        while (result.size() < size)
            result.append(result, 0, std::min(result.size(), size - result.size()));
        return ExprValue("text", std::move(result));
    };
    functions_["reverse"] = [](const std::vector<ExprValue>& a) {
        const bool byteaInput = !a.empty() &&
                                isCanonicalByteaType(a[0].typeName);
        if (a.empty() || a[0].isNull)
            return ExprValue(byteaInput ? "bytea" : "text", "", true);
        if (byteaInput) {
            std::string bytes = parseByteaOrThrow(a[0]).bytes();
            std::reverse(bytes.begin(), bytes.end());
            return ExprValue(
                "bytea", ByteaValue::fromBytes(std::move(bytes)).toString(),
                false);
        }
        const auto input = textArgumentView(a[0]);
        // Put each code point directly in its final position. Bytea is
        // handled separately above and never interpreted as UTF-8 here.
        std::string result(input.size(), '\0');
        const char* const data = input.data();
        char* out = result.data();
        for (size_t end = input.size(); end;) {
            size_t begin = end - 1;
            while (begin && (static_cast<unsigned char>(data[begin]) & 0xc0) == 0x80)
                --begin;
            if (begin + 1 == end) *out++ = data[begin];
            else {
                std::memcpy(out, data + begin, end - begin);
                out += end - begin;
            }
            end = begin;
        }
        return ExprValue("text", std::move(result));
    };
    functions_["ascii"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("integer", "", true);
        const std::string input = textArgumentValue(a[0]);
        if (input.empty()) return ExprValue("integer", "0", false);
        uint32_t codePoint = 0;
        if (!decodeFirstUtf8CodePoint(input, codePoint))
            return ExprValue("integer", "", true);
        return ExprValue(
            "integer", std::to_string(codePoint), false);
    };
    functions_["chr"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("text", "", true);
        long long value = 0;
        if (!parseInt64Exact(a[0].value, value))
            return ExprValue("text", "", true);
        if (value < 0) {
            throw std::runtime_error(
                "character number must be positive (SQLSTATE 22023)");
        }
        if (value == 0) {
            throw std::runtime_error(
                "null character not permitted (SQLSTATE 54000)");
        }
        if (value > 0x10ffff ||
            (value >= 0xd800 && value <= 0xdfff)) {
            throw std::runtime_error(
                "requested character not valid for encoding (SQLSTATE 54000)");
        }
        const std::string result =
            encodeUtf8CodePoint(static_cast<uint32_t>(value));
        return ExprValue("text", result, false);
    };
    // substr — PostgreSQL alias of substring(str, from[, len])
    functions_["substr"] = evaluateTextSubstring;
    // char_length / character_length — UTF-8 character count
    functions_["char_length"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("integer", "", true);
        return ExprValue("integer",
                         std::to_string(utf8CharCount(a[0].value.substr(
                             0, logicalCharacterByteLength(a[0])))),
                         false);
    };
    functions_["character_length"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("integer", "", true);
        return ExprValue("integer",
                         std::to_string(utf8CharCount(a[0].value.substr(
                             0, logicalCharacterByteLength(a[0])))),
                         false);
    };
    functions_["octet_length"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("integer", "", true);
        const size_t length = isBitStringTypeName(a[0].typeName)
            ? (a[0].value.size() + 7) / 8
            : isCanonicalByteaType(a[0].typeName)
                ? parseByteaOrThrow(a[0]).bytes().size()
                : a[0].value.size();
        return ExprValue("integer", std::to_string(length), false);
    };
    functions_["bit_length"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("integer", "", true);
        if (isCanonicalByteaType(a[0].typeName)) {
            return ExprValue(
                "integer",
                std::to_string(parseByteaOrThrow(a[0]).bytes().size() * 8),
                false);
        }
        if (isBitStringTypeName(a[0].typeName)) {
            return ExprValue(
                "integer", std::to_string(a[0].value.size()), false);
        }
        return ExprValue(
            "integer", std::to_string(logicalCharacterByteLength(a[0]) * 8),
            false);
    };
    // lpad / rpad — pad (or truncate) a string to a target length with a fill string
    functions_["lpad"] = [](const std::vector<ExprValue>& a) {
        return evaluateTextPad(a, true);
    };
    functions_["rpad"] = [](const std::vector<ExprValue>& a) {
        return evaluateTextPad(a, false);
    };
    // btrim(str[, chars]) — trim matching characters (default whitespace) from both ends
    functions_["btrim"] = [](const std::vector<ExprValue>& a) {
        if (!a.empty() && isCanonicalByteaType(a[0].typeName))
            return evaluateByteaTrim(a, true, true);
        if (a.empty() || a[0].isNull ||
            (a.size() >= 2 && a[1].isNull)) {
            return ExprValue("text", "", true);
        }
        const std::string s = textArgumentValue(a[0]);
        std::string chars = (a.size() >= 2 && !a[1].isNull)
            ? textArgumentValue(a[1]) : " ";
        return ExprValue(
            "text", trimUtf8Characters(s, chars, true, true), false);
    };
    // split_part(str, delim, n) — n-th field (1-based; negative counts from the end)
    functions_["split_part"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 3 || a[0].isNull || a[1].isNull || a[2].isNull)
            return ExprValue("text", "", true);
        const auto s = textArgumentView(a[0]);
        const auto delim = textArgumentView(a[1]);
        const int64_t n = parseInt32Argument(a[2]);
        if (n == 0) throw DbError("22023", "field position must not be zero");
        if (delim.empty())
            return ExprValue("text", n == 1 || n == -1 ? std::string(s) : "");

        // A match cannot overlap its neighbour if the first byte never
        // recurs in the separator. In that case we can seek the last few
        // fields directly, including an empty field at either end.
        constexpr auto missing = std::string_view::npos;
        if (n < 0 && delim.find(delim.front(), 1) == missing) {
            size_t end = s.size();
            for (int64_t field = -1;; --field) {
                const size_t pos = end < delim.size() ? missing :
                    (delim.size() == 1 ? s.rfind(delim.front(), end - 1)
                                       : s.rfind(delim, end - delim.size()));
                if (field == n) {
                    const size_t begin = pos == missing ? 0 : pos + delim.size();
                    return ExprValue("text", std::string(s.substr(begin, end - begin)));
                }
                if (pos == missing) return ExprValue("text", "");
                end = pos;
            }
        }

        // Potentially overlapping matches must be consumed from the left:
        // the last field of ('aaa', 'aa') is 'a', not an empty string.
        int64_t wanted = n;
        if (n < 0) {
            int64_t fields = 1;
            size_t begin = 0, end;
            while ((end = s.find(delim, begin)) != missing) {
                ++fields;
                begin = end + delim.size();
            }
            wanted = fields + n + 1;
            if (wanted <= 0) return ExprValue("text", "");
            if (n == -1) return ExprValue("text", std::string(s.substr(begin)));
        }
        size_t begin = 0;
        for (int64_t field = 1;; ++field) {
            const size_t end = s.find(delim, begin);
            if (field == wanted)
                return ExprValue("text", std::string(s.substr(begin, end - begin)));
            if (end == missing) return ExprValue("text", "");
            begin = end + delim.size();
        }
    };
    // strpos(string, substring) — 1-based position of first match, 0 if absent
    functions_["strpos"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull) return ExprValue("integer", "", true);
        const std::string input = textArgumentValue(a[0]);
        const std::string substring = textArgumentValue(a[1]);
        size_t pos = input.find(substring);
        if (pos == std::string::npos) return ExprValue("integer", "0", false);
        return ExprValue(
            "integer", std::to_string(utf8CharCount(input.substr(0, pos)) + 1),
            false);
    };
    // INITCAP classifies complete characters in the selected character locale.
    functions_["initcap"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("text", "", true);
        ExprValue result("text", convertTextCase(textArgumentValue(a[0]),
            a[0].collation, TextCaseConversion::Initial), false);
        result.collation = a[0].collation;
        return result;
    };
    // to_hex(int) — render the two's-complement width of the selected int4
    // or int8 overload, matching PostgreSQL for negative values.
    functions_["to_hex"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("text", "", true);
        long long signedValue = 0;
        if (!parseInt64Exact(a[0].value, signedValue)) {
            throw std::runtime_error(
                "invalid input syntax for type integer (SQLSTATE 22P02)");
        }
        const std::string type = toLower(a[0].typeName);
        const bool int8 = type == "bigint" || type == "int8";
        if (!int8 &&
            (signedValue < std::numeric_limits<int32_t>::lowest() ||
             signedValue > std::numeric_limits<int32_t>::max())) {
            throw std::runtime_error(
                "integer out of range (SQLSTATE 22003)");
        }
        uint64_t v = int8
            ? static_cast<uint64_t>(signedValue)
            : static_cast<uint32_t>(signedValue);
        if (v == 0) return ExprValue("text", "0", false);
        std::string out;
        const char* digits = "0123456789abcdef";
        while (v) { out.push_back(digits[v & 0xF]); v >>= 4; }
        std::reverse(out.begin(), out.end());
        return ExprValue("text", out, false);
    };
    // concat_ws(sep, ...) — join the non-NULL arguments with a separator
    functions_["concat_ws"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("text", "", true);
        const std::string& sep = a[0].value;
        std::string out;
        bool first = true;
        for (size_t i = 1; i < a.size(); ++i) {
            if (a[i].isNull) continue;
            if (!first) out += sep;
            out += a[i].value;
            first = false;
        }
        return ExprValue("text", out, false);
    };
    // starts_with(str, prefix) — boolean prefix test
    functions_["starts_with"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull) return ExprValue("boolean", "", true);
        const std::string s = textArgumentValue(a[0]);
        const std::string p = textArgumentValue(a[1]);
        bool r = s.size() >= p.size() && s.compare(0, p.size(), p) == 0;
        return ExprValue("boolean", r ? "t" : "f", false);
    };
    // translate(str, from, to) — map each "from" char to the matching "to" char,
    // deleting chars whose "from" index has no "to" counterpart
    functions_["translate"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 3 || a[0].isNull || a[1].isNull || a[2].isNull)
            return ExprValue("text", "", true);
        const auto s = textArgumentView(a[0]);
        const auto from = textArgumentView(a[1]);
        const auto to = textArgumentView(a[2]);
        if (s.empty() || from.empty()) return ExprValue("text", std::string(s));
        // ASCII substitutions cannot hit a byte of a multibyte code point.
        // Each duplicate consumes its position, but only the first wins.
        const auto ascii = [](std::string_view text) {
            for (unsigned char ch : text) if (ch >= 128) return false;
            return true;
        };
        if (ascii(from) && ascii(to.substr(0, from.size()))) {
            int16_t map[128];
            std::fill_n(map, 128, -2);
            for (size_t i = 0; i < from.size(); ++i) {
                auto& entry = map[static_cast<unsigned char>(from[i])];
                if (entry == -2) entry = i < to.size() ? to[i] : -1;
            }
            std::string out(s.size(), '\0');
            char* dest = out.data();
            for (unsigned char ch : s) {
                const int replacement = ch < 128 ? map[ch] : -2;
                if (replacement != -1)
                    *dest++ = static_cast<char>(replacement == -2 ? ch : replacement);
            }
            out.resize(static_cast<size_t>(dest - out.data()));
            return ExprValue("text", std::move(out));
        }
        // Use the same UTF-8 character boundaries as splitUtf8Characters,
        // but keep views into these immutable argument strings, not one owning
        // string per input character. Each input character is visited once.
        const auto nextCharacter = [](std::string_view text, size_t& offset) {
            const size_t begin = offset++;
            while (offset < text.size() &&
                   (static_cast<unsigned char>(text[offset]) & 0xc0) == 0x80)
                ++offset;
            return std::string_view(text.data() + begin, offset - begin);
        };
        std::unordered_map<std::string_view, std::string_view> replacements;
        // A leading byte rules out most characters without hashing. Keep
        // a pointer to the first mapping for each lead (stable on rehash).
        // If two keys share a lead, compare the complete UTF-8 sequence.
        const decltype(replacements)::value_type* first[256]{};
        size_t fromOffset = 0, toOffset = 0;
        while (fromOffset < from.size()) {
            const auto character = nextCharacter(from, fromOffset);
            const auto replacement = toOffset < to.size()
                ? nextCharacter(to, toOffset) : std::string_view{};
            const auto inserted = replacements.emplace(character, replacement);
            auto& entry = first[static_cast<unsigned char>(character.front())];
            if (!entry) entry = &*inserted.first;
        }
        std::string out;
        size_t unchanged = 0;
        for (size_t offset = 0; offset < s.size();) {
            const auto* entry = first[static_cast<unsigned char>(s[offset])];
            if (!entry) {
                ++offset;
                continue;
            }
            const size_t begin = offset;
            const auto character = nextCharacter(s, offset);
            if (entry->first != character) {
                const auto found = replacements.find(character);
                if (found == replacements.end()) continue;
                entry = &*found;
            }
            if (begin > unchanged) out.append(s.data() + unchanged, begin - unchanged);
            if (!entry->second.empty()) out.append(entry->second);
            unchanged = offset;
        }
        if (unchanged < s.size()) out.append(s.data() + unchanged, s.size() - unchanged);
        return ExprValue("text", std::move(out));
    };
    // to_date(text, fmt): parse per the pattern (YYYY/MM/DD widths, literal
    // separators); render the ISO date.
    functions_["to_date"] = [](const std::vector<ExprValue>& a) -> ExprValue {
        if (a.empty() || a[0].isNull || (a.size() >= 2 && a[1].isNull))
            return ExprValue("date", "", true);
        const std::string& s = a[0].value;
        const std::string fmt =
            a.size() >= 2 ? a[1].value : "YYYY-MM-DD";
        Date date;
        int32_t timeSeconds = 0;
        if (!parseTemporalFormatValue(s, fmt, date, timeSeconds))
            return ExprValue("date", "", true);
        return ExprValue("date", str(date), false);
    };

    // to_timestamp(text, fmt) interprets parsed wall time in the session zone
    // and stores a UTC instant, which the result boundary renders locally.
    functions_["to_timestamp"] = [](const std::vector<ExprValue>& a) -> ExprValue {
        if (a.empty() || a[0].isNull || (a.size() >= 2 && a[1].isNull))
            return ExprValue("timestamptz", "", true);
        const std::string& s = a[0].value;
        const std::string fmt = a.size() >= 2
            ? a[1].value : "YYYY-MM-DD HH24:MI:SS";
        Date date;
        int32_t timeSeconds = 0;
        if (!parseTemporalFormatValue(s, fmt, date, timeSeconds))
            return ExprValue("timestamptz", "", true);
        int64_t utcSeconds = parseTimestampToSeconds(
            str(date) + " " + formatTimeSeconds(timeSeconds));
        const Session* session = currentSession();
        if (session) {
            int inputOffset = session->timezoneOffsetMinutes;
            if (const auto namedOffset = dbms::ianaTimezoneOffsetMinutes(
                    session->timeZone, utcSeconds, true))
                inputOffset = *namedOffset;
            utcSeconds -= static_cast<int64_t>(inputOffset) * 60;
        }
        const std::string utcText = formatTimestampSeconds(utcSeconds);
        return ExprValue("timestamptz", utcText + "+00", utcText.empty());
    };

    // to_number(text, fmt): extract the numeric literal; pattern characters
    // (9/0 digits, D decimal point, G grouping, S sign, blanks) guide parsing.
    functions_["to_number"] = [](const std::vector<ExprValue>& a) -> ExprValue {
        if (a.empty() || a[0].isNull) return ExprValue("numeric", "", true);
        const std::string& s = a[0].value;
        std::string digits;
        bool seenDot = false, seenSign = false;
        for (char c : s) {
            if ((c >= '0' && c <= '9')) digits += c;
            else if (c == '.' && !seenDot) { digits += c; seenDot = true; }
            else if ((c == '-' || c == '+') && !seenSign && digits.empty()) {
                if (c == '-') digits += c;
                seenSign = true;
            }
            // grouping separators / blanks / template letters are skipped
        }
        if (digits.empty() || digits == "-") return ExprValue("numeric", "0", false);
        return ExprValue("numeric", digits, false);
    };

    // overlay(string, newsub, start[, count]) — replace count chars at 1-based start
    functions_["overlay"] = [](const std::vector<ExprValue>& a) {
        const bool byteaInput = !a.empty() &&
                                isCanonicalByteaType(a[0].typeName);
        if (a.size() < 3 || a[0].isNull || a[1].isNull || a[2].isNull ||
            (a.size() >= 4 && a[3].isNull)) {
            return ExprValue(byteaInput ? "bytea" : "text", "", true);
        }
        const std::string s = byteaInput
            ? parseByteaOrThrow(a[0]).bytes() : textArgumentValue(a[0]);
        const std::string repl = byteaInput
            ? parseByteaOrThrow(a[1]).bytes() : textArgumentValue(a[1]);
        const long long start = parseInt32Argument(a[2]);
        long long count = 0;
        if (a.size() >= 4) {
            count = parseInt32Argument(a[3]);
        } else {
            count = static_cast<long long>(
                byteaInput ? repl.size() : utf8CharCount(repl));
        }
        if (start < 1) {
            throw std::runtime_error(
                "negative substring length not allowed (SQLSTATE 22011)");
        }
        const size_t characters = byteaInput ? s.size() : utf8CharCount(s);
        const uint64_t requestedBegin = static_cast<uint64_t>(start - 1);
        const size_t prefixCharacters = requestedBegin >= characters
            ? characters : static_cast<size_t>(requestedBegin);
        const __int128 suffixStart =
            static_cast<__int128>(start) + count;
        // OVERLAY uses an int4 suffix position even when the input is short.
        // Do not silently clamp a sum that PostgreSQL rejects as overflow.
        if (suffixStart < std::numeric_limits<int32_t>::min() ||
            suffixStart > std::numeric_limits<int32_t>::max()) {
            throw std::runtime_error(
                "integer out of range (SQLSTATE 22003)");
        }
        size_t suffixCharacter = 0;
        if (suffixStart > 1) {
            const __int128 zeroBased = suffixStart - 1;
            suffixCharacter = zeroBased >= static_cast<__int128>(characters)
                ? characters : static_cast<size_t>(zeroBased);
        }
        const size_t prefixByte = byteaInput
            ? prefixCharacters : utf8ByteAt(s, prefixCharacters);
        const size_t suffixByte = byteaInput
            ? suffixCharacter : utf8ByteAt(s, suffixCharacter);
        std::string out = s.substr(0, prefixByte) + repl + s.substr(suffixByte);
        if (byteaInput) {
            return ExprValue(
                "bytea", ByteaValue::fromBytes(std::move(out)).toString(),
                false);
        }
        return ExprValue("text", out, false);
    };
    // quote_literal — single-quote a value, doubling embedded quotes
    functions_["quote_literal"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("text", "", true);
        return ExprValue(
            "text", sqlQuoteLiteral(textArgumentValue(a[0])), false);
    };
    // quote_nullable — quote non-NULL values like quote_literal, but render a
    // SQL NULL as the non-NULL text "NULL" for safe dynamic SQL assembly.
    functions_["quote_nullable"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull)
            return ExprValue("text", "NULL", false);
        return ExprValue(
            "text", sqlQuoteLiteral(textArgumentValue(a[0])), false);
    };
    // quote_ident — double-quote an identifier when it is not a simple lower-case name
    functions_["quote_ident"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("text", "", true);
        return ExprValue(
            "text", sqlQuoteIdent(textArgumentValue(a[0])), false);
    };
    // format(fmtstr, args...) — %s (string), %I (identifier), %L (literal), %% (percent)
    // regexp_matches(text, pattern[, flags]) — PG set-returning form used
    // as a scalar: first match as a text array; capture groups when present.
    functions_["regexp_matches"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull ||
            (a.size() >= 3 && a[2].isNull))
            return ExprValue("text", "", true);
        const std::string options = a.size() >= 3
            ? textArgumentValue(a[2]) : "";
        validateRegexOptions(options, true, "regexp_matches");
        auto fl = std::regex::ECMAScript;
        for (char option : options) {
            if (option == 'i') fl |= std::regex::icase;
        }
        try {
            std::regex re(textArgumentValue(a[1]), fl);
            const std::string input = textArgumentValue(a[0]);
            std::smatch m;
            if (!std::regex_search(input, m, re))
                return ExprValue("text", "", true);
            std::string out = "{";
            if (m.size() > 1) {
                for (size_t k = 1; k < m.size(); ++k) {
                    if (k > 1) out += ",";
                    out += m[k].str();
                }
            } else {
                out += m[0].str();
            }
            out += "}";
            return ExprValue("text", out, false);
        } catch (const std::regex_error&) {
            throwInvalidRegularExpression();
        }
    };

    functions_["format"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("text", "", true);
        const std::string fmt = textArgumentValue(a[0]);
        size_t argi = 1;
        std::string out;
        for (size_t i = 0; i < fmt.size(); ++i) {
            if (fmt[i] != '%') {
                out.push_back(fmt[i]);
                continue;
            }
            if (i + 1 >= fmt.size()) {
                throw std::runtime_error(
                    "unterminated format() type specifier (SQLSTATE 22023)");
            }
            size_t specifierIndex = i + 1;
            size_t argumentIndex = 0;
            bool explicitPosition = false;
            if (std::isdigit(static_cast<unsigned char>(
                    fmt[specifierIndex]))) {
                size_t position = 0;
                const size_t positionStart = specifierIndex;
                while (specifierIndex < fmt.size() &&
                       std::isdigit(static_cast<unsigned char>(
                           fmt[specifierIndex]))) {
                    const size_t digit = static_cast<size_t>(
                        fmt[specifierIndex] - '0');
                    if (position >
                        (std::numeric_limits<size_t>::max() - digit) / 10) {
                        throw std::runtime_error(
                            "format() argument position is out of range "
                            "(SQLSTATE 22023)");
                    }
                    position = position * 10 + digit;
                    ++specifierIndex;
                }
                if (specifierIndex < fmt.size() &&
                    fmt[specifierIndex] == '$') {
                    if (position == 0) {
                        throw std::runtime_error(
                            "format() arguments are numbered from 1 "
                            "(SQLSTATE 22023)");
                    }
                    explicitPosition = true;
                    argumentIndex = position;
                    ++specifierIndex;
                } else {
                    // Digits without '$' are width syntax, handled by the
                    // width parser rather than as a position.
                    specifierIndex = positionStart;
                }
            }
            if (specifierIndex >= fmt.size()) {
                throw std::runtime_error(
                    "unterminated format() type specifier (SQLSTATE 22023)");
            }
            bool leftJustify = false;
            if (fmt[specifierIndex] == '-') {
                leftJustify = true;
                ++specifierIndex;
            }
            size_t width = 0;
            bool hasWidth = false;
            bool dynamicWidth = false;
            bool explicitWidthPosition = false;
            size_t widthArgumentIndex = 0;
            if (specifierIndex < fmt.size() &&
                fmt[specifierIndex] == '*') {
                hasWidth = true;
                dynamicWidth = true;
                ++specifierIndex;
                if (specifierIndex < fmt.size() &&
                    std::isdigit(static_cast<unsigned char>(
                        fmt[specifierIndex]))) {
                    size_t position = 0;
                    while (specifierIndex < fmt.size() &&
                           std::isdigit(static_cast<unsigned char>(
                               fmt[specifierIndex]))) {
                        const size_t digit = static_cast<size_t>(
                            fmt[specifierIndex] - '0');
                        if (position >
                            (std::numeric_limits<size_t>::max() - digit) /
                                10) {
                            throw std::runtime_error(
                                "format() argument position is out of range "
                                "(SQLSTATE 22023)");
                        }
                        position = position * 10 + digit;
                        ++specifierIndex;
                    }
                    if (specifierIndex >= fmt.size() ||
                        fmt[specifierIndex] != '$') {
                        throw std::runtime_error(
                            "invalid format() width specification "
                            "(SQLSTATE 22023)");
                    }
                    if (position == 0) {
                        throw std::runtime_error(
                            "format() arguments are numbered from 1 "
                            "(SQLSTATE 22023)");
                    }
                    explicitWidthPosition = true;
                    widthArgumentIndex = position;
                    ++specifierIndex;
                }
            } else {
                while (specifierIndex < fmt.size() &&
                       std::isdigit(static_cast<unsigned char>(
                           fmt[specifierIndex]))) {
                    hasWidth = true;
                    const size_t digit = static_cast<size_t>(
                        fmt[specifierIndex] - '0');
                    if (width >
                        (std::numeric_limits<size_t>::max() - digit) / 10) {
                        throw std::runtime_error(
                            "format() width is out of range (SQLSTATE 22023)");
                    }
                    width = width * 10 + digit;
                    ++specifierIndex;
                }
            }
            if (specifierIndex >= fmt.size()) {
                throw std::runtime_error(
                    "unterminated format() type specifier (SQLSTATE 22023)");
            }
            char spec = fmt[specifierIndex];
            if (spec == '%') {
                if (explicitPosition || leftJustify || hasWidth) {
                    throw std::runtime_error(
                        "unrecognized format() type specifier \"%\" "
                        "(SQLSTATE 22023)");
                }
                out.push_back('%');
                i = specifierIndex;
                continue;
            }
            if (spec == 's' || spec == 'I' || spec == 'L') {
                if (dynamicWidth) {
                    const size_t dynamicWidthIndex = explicitWidthPosition
                        ? widthArgumentIndex : argi;
                    if (dynamicWidthIndex >= a.size()) {
                        throw std::runtime_error(
                            "too few arguments for format() (SQLSTATE 22023)");
                    }
                    argi = dynamicWidthIndex + 1;
                    if (!a[dynamicWidthIndex].isNull) {
                        int64_t parsedWidth = 0;
                        const SignedIntegerParseResult parsed =
                            parseSignedInteger(
                                a[dynamicWidthIndex].value, parsedWidth);
                        if (parsed == SignedIntegerParseResult::OutOfRange ||
                            parsedWidth < std::numeric_limits<int32_t>::min() ||
                            parsedWidth > std::numeric_limits<int32_t>::max()) {
                            throw std::runtime_error(
                                "format() width is out of range "
                                "(SQLSTATE 22003)");
                        }
                        if (parsed != SignedIntegerParseResult::Ok) {
                            throw std::runtime_error(
                                "invalid input syntax for type integer: '" +
                                a[dynamicWidthIndex].value +
                                "' (SQLSTATE 22P02)");
                        }
                        if (parsedWidth < 0) {
                            leftJustify = true;
                            width = static_cast<size_t>(-parsedWidth);
                        } else {
                            width = static_cast<size_t>(parsedWidth);
                        }
                    }
                }
                if (!explicitPosition) argumentIndex = argi;
                if (argumentIndex >= a.size()) {
                    throw std::runtime_error(
                        "too few arguments for format() (SQLSTATE 22023)");
                }
                argi = argumentIndex + 1;
                const ExprValue& arg = a[argumentIndex];
                std::string rendered;
                if (spec == 's') rendered = arg.isNull ? "" : arg.value;
                else if (spec == 'I') {
                    if (arg.isNull) {
                        throw std::runtime_error(
                            "null values cannot be formatted as an SQL "
                            "identifier (SQLSTATE 22004)");
                    }
                    rendered = sqlQuoteIdent(arg.value);
                }
                else /* L */ rendered = arg.isNull
                    ? "NULL" : sqlQuoteLiteral(arg.value);
                const size_t renderedWidth = utf8CharCount(rendered);
                const size_t padding = hasWidth && width > renderedWidth
                    ? width - renderedWidth : 0;
                if (!leftJustify) out.append(padding, ' ');
                out += rendered;
                if (leftJustify) out.append(padding, ' ');
                i = specifierIndex;
            } else {
                throw std::runtime_error(
                    "unrecognized format() type specifier \"" +
                    std::string(1, spec) + "\" (SQLSTATE 22023)");
            }
        }
        return ExprValue("text", out, false);
    };
    // nvl / ifnull — 2-arg null-coalescing (Oracle/MySQL compatibility)
    functions_["nvl"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2) return ExprValue("unknown", "", true);
        return a[0].isNull ? a[1] : a[0];
    };
    functions_["ifnull"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2) return ExprValue("unknown", "", true);
        return a[0].isNull ? a[1] : a[0];
    };
    // md5(text/bytea) — 32-char lowercase hex digest
    functions_["md5"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("text", "", true);
        const std::string input = isCanonicalByteaType(a[0].typeName)
            ? parseByteaOrThrow(a[0]).bytes() : textArgumentValue(a[0]);
        return ExprValue("text", md5Hex(input), false);
    };
    functions_["sha224"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("bytea", "", true);
        return byteaDigestValue(
            SHA224::digestBytes(parseByteaOrThrow(a[0]).bytes()));
    };
    functions_["sha256"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("bytea", "", true);
        return byteaDigestValue(
            SHA256::digestBytes(parseByteaOrThrow(a[0]).bytes()));
    };
    functions_["sha384"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("bytea", "", true);
        return byteaDigestValue(
            SHA384::digestBytes(parseByteaOrThrow(a[0]).bytes()));
    };
    functions_["sha512"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("bytea", "", true);
        return byteaDigestValue(
            SHA512::digestBytes(parseByteaOrThrow(a[0]).bytes()));
    };
    // encode(data, format) — format is 'hex', 'base64', or 'escape'
    functions_["encode"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull) return ExprValue("text", "", true);
        std::string fmt = toLower(textArgumentValue(a[1]));
        const std::string data = isCanonicalByteaType(a[0].typeName)
            ? parseByteaOrThrow(a[0]).bytes() : a[0].value;
        if (fmt == "hex") return ExprValue("text", hexEncode(data), false);
        if (fmt == "base64") return ExprValue("text", base64Encode(data), false);
        if (fmt == "escape") {
            std::string out;
            for (unsigned char c : data) {
                if (c == '\\') out += "\\\\";
                else if (c == 0 || c >= 0x80) {
                    char buf[5];
                    std::snprintf(buf, sizeof(buf), "\\%03o", c);
                    out += buf;
                } else out.push_back(static_cast<char>(c));
            }
            return ExprValue("text", out, false);
        }
        throw std::runtime_error(
            "unrecognized encoding: \"" + a[1].value +
            "\" (SQLSTATE 22023)");
    };
    // decode(text, format) — inverse of encode, returns canonical bytea.
    functions_["decode"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull) return ExprValue("bytea", "", true);
        std::string fmt = toLower(textArgumentValue(a[1]));
        const std::string text = textArgumentValue(a[0]);
        std::string out;
        if (fmt == "hex") {
            if (!hexDecode(text, out))
                throw std::runtime_error(
                    "invalid hexadecimal data (SQLSTATE 22023)");
            return ExprValue(
                "bytea", ByteaValue::fromBytes(std::move(out)).toString(),
                false);
        }
        if (fmt == "base64") {
            if (!base64Decode(text, out))
                throw std::runtime_error(
                    "invalid base64 data (SQLSTATE 22023)");
            return ExprValue(
                "bytea", ByteaValue::fromBytes(std::move(out)).toString(),
                false);
        }
        if (fmt == "escape") {
            for (size_t i = 0; i < text.size(); ++i) {
                if (text[i] != '\\') {
                    out.push_back(text[i]);
                    continue;
                }
                if (i + 1 < text.size() && text[i + 1] == '\\') {
                    out.push_back('\\');
                    ++i;
                    continue;
                }
                if (i + 3 >= text.size() || text[i + 1] < '0' ||
                    text[i + 1] > '3' || text[i + 2] < '0' ||
                    text[i + 2] > '7' || text[i + 3] < '0' ||
                    text[i + 3] > '7') {
                    throw std::runtime_error(
                        "invalid input syntax for type bytea "
                        "(SQLSTATE 22P02)");
                }
                const int value = (text[i + 1] - '0') * 64 +
                                  (text[i + 2] - '0') * 8 +
                                  (text[i + 3] - '0');
                out.push_back(static_cast<char>(value));
                i += 3;
            }
            return ExprValue(
                "bytea", ByteaValue::fromBytes(std::move(out)).toString(),
                false);
        }
        throw std::runtime_error(
            "unrecognized encoding: \"" + a[1].value +
            "\" (SQLSTATE 22023)");
    };
    functions_["convert"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 3 || a[0].isNull || a[1].isNull || a[2].isNull)
            return ExprValue("bytea", "", true);
        const std::string converted = convertEncodingOrThrow(
            parseByteaOrThrow(a[0]).bytes(), parseEncodingOrThrow(a[1]),
            parseEncodingOrThrow(a[2]));
        return ExprValue(
            "bytea", ByteaValue::fromBytes(converted).toString(), false);
    };
    functions_["convert_from"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull)
            return ExprValue("text", "", true);
        return ExprValue(
            "text",
            convertEncodingOrThrow(
                parseByteaOrThrow(a[0]).bytes(),
                parseEncodingOrThrow(a[1]), BuiltinEncoding::Utf8),
            false);
    };
    functions_["convert_to"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull)
            return ExprValue("bytea", "", true);
        const std::string converted = convertEncodingOrThrow(
            textArgumentValue(a[0]), BuiltinEncoding::Utf8,
            parseEncodingOrThrow(a[1]));
        return ExprValue(
            "bytea", ByteaValue::fromBytes(converted).toString(), false);
    };
    functions_["get_byte"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull)
            return ExprValue("integer", "", true);
        const std::string bytes = parseByteaOrThrow(a[0]).bytes();
        const int64_t offset = parseInt32Argument(a[1]);
        if (offset < 0 || static_cast<uint64_t>(offset) >= bytes.size()) {
            throw std::runtime_error(
                "index out of valid range (SQLSTATE 2202E)");
        }
        return ExprValue(
            "integer",
            std::to_string(static_cast<unsigned char>(
                bytes[static_cast<size_t>(offset)])),
            false);
    };
    functions_["set_byte"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 3 || a[0].isNull || a[1].isNull || a[2].isNull)
            return ExprValue("bytea", "", true);
        std::string bytes = parseByteaOrThrow(a[0]).bytes();
        const int64_t offset = parseInt32Argument(a[1]);
        const int64_t replacement = parseInt32Argument(a[2]);
        if (offset < 0 || static_cast<uint64_t>(offset) >= bytes.size()) {
            throw std::runtime_error(
                "index out of valid range (SQLSTATE 2202E)");
        }
        if (replacement < 0 || replacement > 255) {
            throw std::runtime_error(
                "new byte must be between 0 and 255 "
                "(SQLSTATE 22023)");
        }
        bytes[static_cast<size_t>(offset)] =
            static_cast<char>(replacement);
        return ExprValue(
            "bytea", ByteaValue::fromBytes(std::move(bytes)).toString(),
            false);
    };
    functions_["get_bit"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull)
            return ExprValue("integer", "", true);
        const int64_t offset = parseInt32Argument(a[1]);
        if (isBitStringTypeName(a[0].typeName)) {
            if (offset < 0 ||
                static_cast<uint64_t>(offset) >= a[0].value.size()) {
                throw std::runtime_error(
                    "index out of valid range (SQLSTATE 2202E)");
            }
            return ExprValue(
                "integer",
                a[0].value[static_cast<size_t>(offset)] == '1' ? "1" : "0",
                false);
        }
        const std::string bytes = parseByteaOrThrow(a[0]).bytes();
        if (offset < 0 || static_cast<uint64_t>(offset) >= bytes.size() * 8U) {
            throw std::runtime_error(
                "index out of valid range (SQLSTATE 2202E)");
        }
        const unsigned char byte = static_cast<unsigned char>(
            bytes[static_cast<size_t>(offset) / 8U]);
        const unsigned bit = static_cast<unsigned>(offset) & 7U;
        return ExprValue(
            "integer", ((byte >> bit) & 1U) != 0 ? "1" : "0", false);
    };
    functions_["set_bit"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 3 || a[0].isNull || a[1].isNull || a[2].isNull)
            return ExprValue(
                !a.empty() && isBitStringTypeName(a[0].typeName)
                    ? a[0].typeName : "bytea", "", true);
        const int64_t offset = parseInt32Argument(a[1]);
        const int64_t replacement = parseInt32Argument(a[2]);
        if (isBitStringTypeName(a[0].typeName)) {
            if (offset < 0 ||
                static_cast<uint64_t>(offset) >= a[0].value.size()) {
                throw std::runtime_error(
                    "index out of valid range (SQLSTATE 2202E)");
            }
            if (replacement != 0 && replacement != 1) {
                throw std::runtime_error(
                    "new bit must be 0 or 1 (SQLSTATE 22023)");
            }
            std::string bits = a[0].value;
            bits[static_cast<size_t>(offset)] =
                replacement == 0 ? '0' : '1';
            return ExprValue(a[0].typeName, std::move(bits), false);
        }
        std::string bytes = parseByteaOrThrow(a[0]).bytes();
        if (offset < 0 || static_cast<uint64_t>(offset) >= bytes.size() * 8U) {
            throw std::runtime_error(
                "index out of valid range (SQLSTATE 2202E)");
        }
        if (replacement != 0 && replacement != 1) {
            throw std::runtime_error(
                "new bit must be 0 or 1 (SQLSTATE 22023)");
        }
        unsigned char byte = static_cast<unsigned char>(
            bytes[static_cast<size_t>(offset) / 8U]);
        const unsigned char mask = static_cast<unsigned char>(
            1U << (static_cast<unsigned>(offset) & 7U));
        byte = replacement == 0 ? static_cast<unsigned char>(byte & ~mask)
                                : static_cast<unsigned char>(byte | mask);
        bytes[static_cast<size_t>(offset) / 8U] = static_cast<char>(byte);
        return ExprValue(
            "bytea", ByteaValue::fromBytes(std::move(bytes)).toString(),
            false);
    };
    functions_["bit_count"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("bigint", "", true);
        if (isBitStringTypeName(a[0].typeName)) {
            return ExprValue(
                "bigint",
                std::to_string(std::count(
                    a[0].value.begin(), a[0].value.end(), '1')),
                false);
        }
        const std::string bytes = parseByteaOrThrow(a[0]).bytes();
        uint64_t count = 0;
        for (unsigned char byte : bytes) {
            while (byte != 0) {
                byte &= static_cast<unsigned char>(byte - 1);
                ++count;
            }
        }
        return ExprValue("bigint", std::to_string(count), false);
    };
    functions_["crc32"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("bigint", "", true);
        return ExprValue(
            "bigint",
            std::to_string(byteaCrc(
                parseByteaOrThrow(a[0]).bytes(), 0xedb88320U)),
            false);
    };
    functions_["crc32c"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("bigint", "", true);
        return ExprValue(
            "bigint",
            std::to_string(byteaCrc(
                parseByteaOrThrow(a[0]).bytes(), 0x82f63b78U)),
            false);
    };

    // ------------------------------------------------------------------------
    // Array functions (operate on the '{...}' array literal text)
    // ------------------------------------------------------------------------
    auto parseArrayDimension = [](const std::vector<ExprValue>& arguments,
                                  long long& dimension) {
        if (arguments.size() < 2 || arguments[1].isNull) return false;
        dimension = parseInt32Argument(arguments[1]);
        return true;
    };
    auto arrayExtent = [](const std::string& array,
                          long long dimension) -> std::optional<size_t> {
        if (dimension <= 0) return std::nullopt;
        std::string current = array;
        while (dimension-- > 0) {
            std::vector<std::string> elements;
            if (!parseArrayElements(current, elements) || elements.empty())
                return std::nullopt;
            if (dimension == 0) return elements.size();
            current = elements.front();
        }
        return std::nullopt;
    };
    // array_length(arr, dim) — element count along the requested dimension
    functions_["array_length"] =
        [parseArrayDimension, arrayExtent](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("integer", "", true);
        long long dim = 0;
        if (!parseArrayDimension(a, dim))
            return ExprValue("integer", "", true);
        if(compound_value_detail::owningElements(a[0])) {
            const auto& dims=a[0].compound->dimensions;
            return dim>0 && static_cast<uint64_t>(dim)<=dims.size()
                ? ExprValue("integer",std::to_string(dims[static_cast<size_t>(dim-1)].length),false)
                : ExprValue("integer","",true);
        }
        const auto extent = arrayExtent(a[0].value, dim);
        return extent
            ? ExprValue("integer", std::to_string(*extent), false)
            : ExprValue("integer", "", true);
    };
    // cardinality(arr) — total number of elements across all dimensions
    functions_["cardinality"] = ArrayCardinalityFunction{};
    functions_["array_fill"] = DeclaredArrayFillScalarFunction{};
    volatility_["array_fill"] = 'i';
    functions_["array_sort"] = DeclaredArraySortScalarFunction{};
    volatility_["array_sort"] = 'i';

    // array_ndims(arr) — number of non-empty nested array dimensions
    functions_["array_ndims"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("integer", "", true);
        if(compound_value_detail::owningElements(a[0])) {
            const auto n=a[0].compound->dimensions.size();
            return ExprValue("integer",n?std::to_string(n):std::string{},n==0);
        }
        std::string current = a[0].value;
        int n = 0;
        while (true) {
            std::vector<std::string> elements;
            if (!parseArrayElements(current, elements) || elements.empty())
                break;
            ++n;
            current = elements.front();
        }
        if (n == 0) return ExprValue("integer", "", true);
        return ExprValue("integer", std::to_string(n), false);
    };
    // Array bounds are part of the value, not inferred from element count.
    functions_["array_lower"] =
        [parseArrayDimension](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("integer", "", true);
        long long dim = 0;
        if (!parseArrayDimension(a, dim))
            return ExprValue("integer", "", true);
        const auto dimensions=compound_value_detail::arrayDimensions(a[0]);
        return dim>0 && static_cast<uint64_t>(dim)<=dimensions.size()
            ? ExprValue("integer",std::to_string(dimensions[static_cast<size_t>(dim-1)].lower),false)
            : ExprValue("integer","",true);
    };
    // array_upper(arr, dim) — upper bound == length for the default lower bound 1
    functions_["array_upper"] =
        [parseArrayDimension](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("integer", "", true);
        long long dim = 0;
        if (!parseArrayDimension(a, dim))
            return ExprValue("integer", "", true);
        const auto dimensions=compound_value_detail::arrayDimensions(a[0]);
        if(dim<=0 || static_cast<uint64_t>(dim)>dimensions.size())return ExprValue("integer","",true);
        const auto& metadata=dimensions[static_cast<size_t>(dim-1)];
        return ExprValue("integer",std::to_string(int64_t(metadata.lower)+metadata.length-1),false);
    };
    // array_append(arr, elem) — append element, returning the new array literal
    functions_["array_append"] = DeclaredArrayPushScalarFunction{false};
    // array_prepend(elem, arr) retains each actual owning element.
    functions_["array_prepend"] = DeclaredArrayPushScalarFunction{true};
    // array_cat follows actual dimensions and row-major datums, not display.
    functions_["array_cat"] = DeclaredArrayCatScalarFunction{};
    // array_position(arr, elem) — 1-based index of first matching element, NULL if absent
    // array_dims(arr) — dimensions as PG text, e.g. [1:3].
    functions_["array_dims"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("text", "", true);
        std::string dimensions;
        const auto dims=compound_value_detail::arrayDimensions(a[0]);
        for(const auto& metadata:dims)dimensions+='['+std::to_string(metadata.lower)+':'+std::to_string(int64_t(metadata.lower)+metadata.length-1)+']';
        if (dimensions.empty()) return ExprValue("text", "", true);
        return ExprValue("text", dimensions, false);
    };

    const auto searchArray = [](const std::vector<ExprValue>& a,bool all) {
        const std::string resultType=all?"integer[]":"integer";
        const auto noMatch=[&](){return all?compound_value_detail::constructed("integer[]",{}):ExprValue(resultType,"",true);};
        if (a.size() < 2 || a[0].isNull) return ExprValue(resultType, "", true);
        const auto dimensions=compound_value_detail::arrayDimensions(a[0]);
        if(dimensions.size()>1)throw std::runtime_error(
            "searching for elements in multidimensional arrays is not supported (SQLSTATE 0A000)");
        const auto* actualElements=compound_value_detail::owningElements(a[0]);
        const size_t count=actualElements?actualElements->size():compound_value_detail::elementCount(dimensions);
        const int64_t lower=dimensions.empty()?1:dimensions.front().lower;
        bool hasNull=false;
        if(actualElements)hasNull=a[0].compound->arrayNullBitmap.value_or(
            std::any_of(actualElements->begin(),actualElements->end(),[](const auto& value){return value.isNull;}));
        else {
            const auto literal=sql_array_text::parse(a[0].value);
            hasNull=std::any_of(literal.elements.begin(),literal.elements.end(),[](const auto& token){
                return toLower(trimStr(token))=="null";
            });
        }
        // No NULL bitmap means a NULL needle cannot match. This shortcut
        // precedes NULL-start validation and default equality lookup.
        if(a[1].isNull && !hasNull)return noMatch();
        long long initialPosition = lower;
        if (!all && a.size() >= 3) {
            if (a[2].isNull) {
                // An empty array has no search position to validate. Keep
                // non-NULL start parsing below, including invalid input.
                if (count==0) return noMatch();
                throw std::runtime_error(
                    "initial position must not be null (SQLSTATE 22004)");
            }
            initialPosition = parseInt32Argument(a[2]);
        }
        if(count==0)return noMatch();
        const auto elementType=array_detail::elementType(a[0].typeName);
        static const std::set<std::string> noDefaultEquality={
            "point","line","lseg","box","path","polygon","circle","json","xml"};
        if(noDefaultEquality.count(elementType))
            throw DbError("42883","could not identify an equality operator for type "+elementType);
        std::vector<ExprValue> decoded;
        if(!actualElements){decoded=arrayElements(a[0]);actualElements=&decoded;}
        const auto& elements=*actualElements;
        const auto equal=[&](const ExprValue& left,const ExprValue& right) {
            const auto type=common_type_detail::canonical(left.typeName);
            if(type=="jsonb")return jsonbArrayElementEqual(left.value,right.value);
            if(type=="numrange" || type=="int4range" || type=="int8range" ||
               type=="daterange" || type=="tsrange" || type=="tstzrange") {
                const auto x=parseRangeLiteral(left.value),y=parseRangeLiteral(right.value);
                if(!x.valid || !y.valid)throw DbError("22P02","malformed range array element");
                if(x.empty || y.empty)return x.empty==y.empty;
                if(x.loInf!=y.loInf || x.hiInf!=y.hiInf)return false;
                const auto bound=rangeBoundType(type);
                const auto same=[&](const std::string& first,const std::string& second){
                    return compareValues(ExprValue(bound,first),ExprValue(bound,second))==0;
                };
                return (x.loInf || (x.loInc==y.loInc && same(x.lo,y.lo))) &&
                       (x.hiInf || (x.hiInc==y.hiInc && same(x.hi,y.hi)));
            }
            if(type=="time" || type=="timetz") {
                const auto clock=[](std::string text) {
                    size_t zone=text.find_first_of("+-",1);
                    if(zone==std::string::npos && !text.empty() && (text.back()=='Z' || text.back()=='z'))zone=text.size()-1;
                    const auto body=text.substr(0,zone);
                    if(std::count(body.begin(),body.end(),':')==1)text.insert(body.size(),":00");
                    return parseTimeForExtract(text);
                };
                const auto x=clock(left.value),y=clock(right.value);
                if(x && y)return x->hour==y->hour && x->minute==y->minute &&
                    x->secondMicros==y->secondMicros && (type=="time" || x->offsetMinutes==y->offsetMinutes);
            }
            if(type=="real" || type=="double precision") {
                const double x=type=="real"?static_cast<double>(parseRealCastValue(left)):parseDoubleCastValue(left);
                const double y=type=="real"?static_cast<double>(parseRealCastValue(right)):parseDoubleCastValue(right);
                return (std::isnan(x) && std::isnan(y)) || x==y;
            }
            // Named user types without a primitive descriptor must not turn
            // digit-looking enum labels into numeric values.
            if(!TypeRegistry::instance().findType(type) && !common_type_detail::oidType(type))
                return left.value==right.value;
            return applyComparison("=",left,right).asBool();
        };
        size_t first = 0;
        if (initialPosition > lower) {
            if (static_cast<unsigned long long>(initialPosition-lower) >= count)
                return noMatch();
            first = static_cast<size_t>(initialPosition - lower);
        }
        std::vector<ExprValue> positions;
        for (size_t i = first; i < count; ++i) {
            const auto& element=elements[i];
            if ((a[1].isNull && element.isNull) ||
                (!a[1].isNull && !element.isNull && equal(element,a[1]))) {
                const auto position=std::to_string(static_cast<int64_t>(i)+lower);
                if(!all)return ExprValue("integer",position,false);
                positions.emplace_back("integer",position,false);
            }
        }
        if(all)return compound_value_detail::constructed("integer[]",std::move(positions));
        return noMatch();
    };
    functions_["array_position"] = [searchArray](const std::vector<ExprValue>& a) {
        return searchArray(a,false);
    };
    functions_["array_positions"] = [searchArray](const std::vector<ExprValue>& a) {
        return searchArray(a,true);
    };
    // array_to_string(arr, delim [, null_string]) — join non-NULL elements
    functions_["array_to_string"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull) return ExprValue("text", "", true);
        if(const auto* values=compound_value_detail::owningElements(a[0])) {
            const bool nullText=a.size()>=3 && !a[2].isNull;
            std::string out;bool first=true;
            for(const auto& value:*values) {
                if(value.isNull && !nullText)continue;
                if(!first)out+=a[1].value;
                out+=value.isNull?a[2].value:value.value;first=false;
            }
            return ExprValue("text",std::move(out),false);
        }
        std::vector<std::string> elems;
        if (!parseArrayElements(a[0].value, elems)) return ExprValue("text", "", true);
        const std::string& delim = a[1].value;
        bool hasNullStr = (a.size() >= 3 && !a[2].isNull);
        std::string nullStr = hasNullStr ? a[2].value : "";
        std::string out;
        bool first = true;
        std::function<void(const std::vector<std::string>&)> appendElements =
            [&](const std::vector<std::string>& values) {
                for (const auto& raw : values) {
                    std::vector<std::string> nested;
                    if (parseArrayElements(raw, nested)) {
                        appendElements(nested);
                        continue;
                    }
                    const std::string token = trimStr(raw);
                    const bool quoted = token.size() >= 2 &&
                        token.front() == '"' && token.back() == '"';
                    const bool isNull = !quoted && toLower(token) == "null";
                    if (isNull && !hasNullStr) continue;
                    if (!first) out += delim;
                    out += isNull ? nullStr : arrayElemUnquote(token);
                    first = false;
                }
            };
        appendElements(elems);
        return ExprValue("text", out, false);
    };
    // string_to_array(str, delim [, null_string]) — split into an array literal
    functions_["string_to_array"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull) return ExprValue("ARRAY", "", true);
        const std::string& s = a[0].value;
        bool hasNullStr = (a.size() >= 3 && !a[2].isNull);
        std::string nullStr = hasNullStr ? a[2].value : "";
        std::vector<std::string> parts;
        if (s.empty()) {
            // PostgreSQL represents an empty input as an empty array, not an
            // array containing one empty string.
        } else if (a[1].isNull) {
            // NULL delimiter: split into individual characters, preserving
            // complete UTF-8 code points.
            parts = splitUtf8Characters(s);
        } else {
            const std::string& delim = a[1].value;
            if (delim.empty()) { parts.push_back(s); }
            else {
                size_t pos = 0, next;
                while ((next = s.find(delim, pos)) != std::string::npos) {
                    parts.push_back(s.substr(pos, next - pos));
                    pos = next + delim.size();
                }
                parts.push_back(s.substr(pos));
            }
        }
        std::vector<ExprValue> values;values.reserve(parts.size());
        for(auto& part:parts) {
            const bool null=hasNullStr && part==nullStr;
            values.emplace_back("text",null?std::string{}:std::move(part),null);
        }
        return compound_value_detail::constructed("ARRAY",std::move(values));
    };

    // ------------------------------------------------------------------------
    // JSON functions (operate on JSON value text)
    // ------------------------------------------------------------------------
    auto jsonTypeofFn = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("text", "", true);
        std::string t = jsonTypeOf(a[0].value);
        if (t.empty()) return ExprValue("text", "", true);
        return ExprValue("text", t, false);
    };
    functions_["json_typeof"] = jsonTypeofFn;
    functions_["jsonb_typeof"] = jsonTypeofFn;

    auto jsonArrayLenFn = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("integer", "", true);
        std::vector<std::string> elems;
        if (!jsonTopLevelSplit(a[0].value, '[', ']', elems)) {
            const std::string kind = jsonTypeOf(a[0].value);
            throw std::runtime_error(
                kind == "object"
                    ? "cannot get array length of a non-array "
                      "(SQLSTATE 22023)"
                    : "cannot get array length of a scalar "
                      "(SQLSTATE 22023)");
        }
        return ExprValue("integer", std::to_string(elems.size()), false);
    };
    functions_["json_array_length"] = jsonArrayLenFn;
    functions_["jsonb_array_length"] = jsonArrayLenFn;

    // json_build_array(VARIADIC) -> compact JSON array
    auto jsonBuildArrayFn = [](const std::vector<ExprValue>& a,
                               const std::string& resultType) {
        std::string out = "[";
        for (size_t i = 0; i < a.size(); ++i) {
            if (i) out += ",";
            out += toJsonValue(a[i]);
        }
        out += "]";
        return ExprValue(resultType, out, false);
    };
    functions_["json_build_array"] = [jsonBuildArrayFn](
        const std::vector<ExprValue>& a) {
        return jsonBuildArrayFn(a, "json");
    };
    functions_["jsonb_build_array"] = [jsonBuildArrayFn](
        const std::vector<ExprValue>& a) {
        return jsonBuildArrayFn(a, "jsonb");
    };

    // json_build_object(k1, v1, ...) -> compact JSON object (keys coerced to text)
    auto jsonBuildObjectFn = [](const std::vector<ExprValue>& a,
                                bool binary) {
        if (a.size() % 2 != 0) {
            throw std::runtime_error(
                "argument list must have even number of elements "
                "(SQLSTATE 22023)");
        }
        std::string out = "{";
        bool first = true;
        for (size_t i = 0; i + 1 < a.size(); i += 2) {
            if (a[i].isNull) {
                throw std::runtime_error(
                    binary
                        ? "key must not be null (SQLSTATE 22023)"
                        : "null value not allowed for object key "
                          "(SQLSTATE 22004)");
            }
            if (!first) out += ",";
            out += jsonQuoteStr(a[i].value);
            out += ":";
            out += toJsonValue(a[i + 1]);
            first = false;
        }
        out += "}";
        return ExprValue(binary ? "jsonb" : "json", out, false);
    };
    functions_["json_build_object"] = [jsonBuildObjectFn](
        const std::vector<ExprValue>& a) {
        return jsonBuildObjectFn(a, false);
    };
    functions_["jsonb_build_object"] = [jsonBuildObjectFn](
        const std::vector<ExprValue>& a) {
        return jsonBuildObjectFn(a, true);
    };

    // to_json / to_jsonb -> JSON representation of the argument
    auto toJsonFn = [](const std::vector<ExprValue>& a,
                       const std::string& resultType) {
        if (a.empty()) return ExprValue(resultType, "null", false);
        return ExprValue(resultType, toJsonValue(a[0]), false);
    };
    functions_["to_json"] = [toJsonFn](const std::vector<ExprValue>& a) {
        return toJsonFn(a, "json");
    };
    functions_["to_jsonb"] = [toJsonFn](const std::vector<ExprValue>& a) {
        return toJsonFn(a, "jsonb");
    };

    // json_extract_path(json, key, ...) -> the JSON sub-value at the key/index
    // path, or NULL if any step does not resolve.
    auto jsonExtractFn = [](const std::vector<ExprValue>& a,
                            const std::string& resultType) {
        if (a.empty() || a[0].isNull) return ExprValue(resultType, "", true);
        std::string cur = a[0].value;
        for (size_t i = 1; i < a.size(); ++i) {
            if (a[i].isNull) return ExprValue(resultType, "", true);
            std::string next;
            if (!jsonStep(cur, a[i].value, next))
                return ExprValue(resultType, "", true);
            cur = next;
        }
        return ExprValue(resultType, cur, false);
    };
    functions_["json_extract_path"] = [jsonExtractFn](
        const std::vector<ExprValue>& a) {
        return jsonExtractFn(a, "json");
    };
    functions_["jsonb_extract_path"] = [jsonExtractFn](
        const std::vector<ExprValue>& a) {
        return jsonExtractFn(a, "jsonb");
    };

    // json_extract_path_text(json, key, ...) -> the resolved value as text
    // (JSON strings are unquoted; JSON null becomes SQL NULL).
    auto jsonExtractTextFn = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("text", "", true);
        std::string cur = a[0].value;
        for (size_t i = 1; i < a.size(); ++i) {
            if (a[i].isNull) return ExprValue("text", "", true);
            std::string next;
            if (!jsonStep(cur, a[i].value, next)) return ExprValue("text", "", true);
            cur = next;
        }
        std::string t = trimStr(cur);
        if (t == "null") return ExprValue("text", "", true);
        if (t.size() >= 2 && t.front() == '"' && t.back() == '"') {
            std::string o;
            if (!jsonUnquoteString(t, o))
                return ExprValue("text", "", true);
            return ExprValue("text", o, false);
        }
        return ExprValue("text", t, false);
    };
    functions_["json_extract_path_text"] = jsonExtractTextFn;
    functions_["jsonb_extract_path_text"] = jsonExtractTextFn;

    // Operator forms: json -> key / json -> idx (rewritten from the
    // arrow syntax in expr_helper) share the path machinery.
    functions_["json_get"] = [jsonExtractFn](
        const std::vector<ExprValue>& a) {
        const bool binary = !a.empty() && toLower(a[0].typeName) == "jsonb";
        return jsonExtractFn(a, binary ? "jsonb" : "json");
    };
    functions_["json_get_text"] = jsonExtractTextFn;

    // ------------------------------------------------------------------------
    // Regular expression functions (std::regex, ECMAScript dialect)
    // ------------------------------------------------------------------------
    // regexp_replace(source, pattern, replacement [, flags]) — 'g' = replace all
    functions_["regexp_replace"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 3 || a[0].isNull || a[1].isNull || a[2].isNull ||
            (a.size() >= 4 && a[3].isNull))
            return ExprValue("text", "", true);
        std::string flags = (a.size() >= 4 && !a[3].isNull)
            ? textArgumentValue(a[3]) : "";
        validateRegexOptions(flags, true, "regexp_replace");
        bool ok;
        std::regex re = buildRegex(textArgumentValue(a[1]), flags, ok);
        if (!ok) throwInvalidRegularExpression();
        std::string repl = translateReplacement(textArgumentValue(a[2]));
        const std::string input = textArgumentValue(a[0]);
        auto fmtFlags = (flags.find('g') != std::string::npos)
                            ? std::regex_constants::format_default
                            : std::regex_constants::format_first_only;
        try {
            return ExprValue(
                "text", std::regex_replace(input, re, repl, fmtFlags), false);
        } catch (...) {
            return ExprValue("text", "", true);
        }
    };
    // regexp_match(string, pattern [, flags]) — capture groups of first match as
    // a text array; whole match if the pattern has no groups; NULL if no match
    functions_["regexp_match"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull ||
            (a.size() >= 3 && a[2].isNull))
            return ExprValue("ARRAY", "", true);
        std::string flags = (a.size() >= 3 && !a[2].isNull)
            ? textArgumentValue(a[2]) : "";
        validateRegexOptions(flags, false, "regexp_match");
        bool ok;
        std::regex re = buildRegex(textArgumentValue(a[1]), flags, ok);
        if (!ok) throwInvalidRegularExpression();
        const std::string input = textArgumentValue(a[0]);
        std::smatch m;
        if (!std::regex_search(input, m, re))
            return ExprValue("ARRAY", "", true);  // NULL
        std::vector<ExprValue> values;
        if(m.size()<=1)values.emplace_back("text",m[0].str(),false);
        else {
            values.reserve(m.size()-1);
            for(size_t i=1;i<m.size();++i)
                values.emplace_back("text",m[i].matched?m[i].str():std::string{},!m[i].matched);
        }
        return compound_value_detail::constructed("ARRAY",std::move(values));
    };
    // regexp_split_to_array(string, pattern [, flags]) -> array of the parts
    functions_["regexp_split_to_array"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull ||
            (a.size() >= 3 && a[2].isNull))
            return ExprValue("ARRAY", "", true);
        std::string flags = (a.size() >= 3 && !a[2].isNull)
            ? textArgumentValue(a[2]) : "";
        validateRegexOptions(flags, false, "regexp_split_to_array");
        bool ok;
        std::regex re = buildRegex(textArgumentValue(a[1]), flags, ok);
        if (!ok) throwInvalidRegularExpression();
        const std::string s = textArgumentValue(a[0]);
        std::vector<ExprValue> values;
        try {
            // Split on accepted match boundaries, not token_iterator's
            // unmatched ranges: that iterator drops a final empty field and
            // emits unwanted fields for zero-length matches at the edges.
            size_t fieldBegin = 0, search = 0, previousMatchEnd = 0;
            std::smatch match;
            while (search <= s.size()) {
                const auto options = search == 0
                    ? std::regex_constants::match_default
                    : std::regex_constants::match_prev_avail;
                if (!std::regex_search(s.cbegin() + search, s.cend(),
                                       match, re, options)) break;
                const size_t begin = search + match.position();
                const size_t end = begin + match.length();
                // Ignore empty matches at the beginning/end or immediately
                // after the previous match, as PostgreSQL's split functions
                // do. Nonempty edge matches still produce empty fields.
                if (begin < s.size() && end > previousMatchEnd) {
                    values.emplace_back("text",s.substr(fieldBegin,begin-fieldBegin),false);
                    fieldBegin = end;
                }
                previousMatchEnd = end;
                search = end;
                if (begin == end) {
                    if (search == s.size()) break;
                    // Advance one complete UTF-8 character after an empty
                    // match; advancing one byte would split a code point.
                    ++search;
                    while (search < s.size() &&
                           (static_cast<unsigned char>(s[search]) & 0xc0) == 0x80)
                        ++search;
                }
            }
            values.emplace_back("text",s.substr(fieldBegin),false);
        } catch (...) {
            return ExprValue("ARRAY", "", true);
        }
        return compound_value_detail::constructed("ARRAY",std::move(values));
    };
    // regexp_count(string, pattern [, start [, flags]]) -> number of matches
    functions_["regexp_count"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull ||
            (a.size() >= 3 && a[2].isNull) ||
            (a.size() >= 4 && a[3].isNull))
            return ExprValue("integer", "", true);
        std::string flags = (a.size() >= 4 && !a[3].isNull)
            ? textArgumentValue(a[3]) : "";
        validateRegexOptions(flags, false, "regexp_count");
        bool ok;
        std::regex re = buildRegex(textArgumentValue(a[1]), flags, ok);
        if (!ok) throwInvalidRegularExpression();
        const std::string s = textArgumentValue(a[0]);
        size_t start = 0;
        if (a.size() >= 3 && !a[2].isNull) {
            const int64_t st = parsePositiveRegexParameter(a[2], "start");
            start = utf8StartByte(s, st);
        }
        std::string sub = s.substr(start);
        try {
            auto b = std::sregex_iterator(sub.begin(), sub.end(), re);
            auto e = std::sregex_iterator();
            return ExprValue("integer", std::to_string(std::distance(b, e)), false);
        } catch (...) {
            return ExprValue("integer", "", true);
        }
    };
    // regexp_substr(string, pattern [, start [, N [, flags]]]) -> N-th match substring
    functions_["regexp_substr"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 2 || a[0].isNull || a[1].isNull ||
            (a.size() >= 3 && a[2].isNull) ||
            (a.size() >= 4 && a[3].isNull) ||
            (a.size() >= 5 && a[4].isNull))
            return ExprValue("text", "", true);
        std::string flags = (a.size() >= 5 && !a[4].isNull)
            ? textArgumentValue(a[4]) : "";
        validateRegexOptions(flags, false, "regexp_substr");
        bool ok;
        std::regex re = buildRegex(textArgumentValue(a[1]), flags, ok);
        if (!ok) throwInvalidRegularExpression();
        const std::string s = textArgumentValue(a[0]);
        size_t start = 0;
        if (a.size() >= 3 && !a[2].isNull) {
            const int64_t st = parsePositiveRegexParameter(a[2], "start");
            start = utf8StartByte(s, st);
        }
        const int64_t which = (a.size() >= 4 && !a[3].isNull)
            ? parsePositiveRegexParameter(a[3], "n") : 1;
        std::string sub = s.substr(start);
        try {
            auto it = std::sregex_iterator(sub.begin(), sub.end(), re);
            auto e = std::sregex_iterator();
            int64_t idx = 1;
            for (; it != e; ++it, ++idx)
                if (idx == which) return ExprValue("text", it->str(), false);
        } catch (...) {
            return ExprValue("text", "", true);
        }
        return ExprValue("text", "", true);  // no match -> NULL
    };

    // ------------------------------------------------------------------------
    // Range functions (operate on range literal text '[lo,hi)' / 'empty')
    // ------------------------------------------------------------------------
    functions_["isempty"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("boolean", "", true);
        RangeParts r = parseRangeLiteral(a[0].value);
        if (!r.valid) return ExprValue("boolean", "", true);
        return ExprValue("boolean", r.empty ? "t" : "f", false);
    };
    functions_["lower_inc"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("boolean", "", true);
        RangeParts r = parseRangeLiteral(a[0].value);
        if (!r.valid) return ExprValue("boolean", "", true);
        bool inc = !r.empty && !r.loInf && r.loInc;
        return ExprValue("boolean", inc ? "t" : "f", false);
    };
    functions_["upper_inc"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("boolean", "", true);
        RangeParts r = parseRangeLiteral(a[0].value);
        if (!r.valid) return ExprValue("boolean", "", true);
        bool inc = !r.empty && !r.hiInf && r.hiInc;
        return ExprValue("boolean", inc ? "t" : "f", false);
    };
    functions_["lower_inf"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("boolean", "", true);
        RangeParts r = parseRangeLiteral(a[0].value);
        if (!r.valid) return ExprValue("boolean", "", true);
        return ExprValue("boolean", (!r.empty && r.loInf) ? "t" : "f", false);
    };
    functions_["upper_inf"] = [](const std::vector<ExprValue>& a) {
        if (a.empty() || a[0].isNull) return ExprValue("boolean", "", true);
        RangeParts r = parseRangeLiteral(a[0].value);
        if (!r.valid) return ExprValue("boolean", "", true);
        return ExprValue("boolean", (!r.empty && r.hiInf) ? "t" : "f", false);
    };

    // ------------------------------------------------------------------------
    // Date/time functions
    // ------------------------------------------------------------------------

    for (const auto* name : {"now", "transaction_timestamp", "statement_timestamp", "clock_timestamp",
                             "age", "exists", "nextval", "currval", "lastval", "setval"})
        functions_[name] = ContextBuiltin{};

    // Shared field extractor for extract() / date_part(); src is an ISO date or
    functions_["current_user"]=SqlNameFunction{sql_value_detail::Kind::CurrentUser};
    functions_["session_user"]=SqlNameFunction{sql_value_detail::Kind::SessionUser};
    functions_["current_database"]=SqlNameFunction{sql_value_detail::Kind::CurrentCatalog};
    functions_["current_schema"]=SqlNameFunction{sql_value_detail::Kind::CurrentSchema};
    functions_["pg_typeof"]=SqlTypeOfFunction{};
    functions_["pg_sequence_last_value"] = SqlSequenceLastValueFunction{};
    volatility_["pg_sequence_last_value"] = 'v';
    functions_["pg_get_serial_sequence"]=SqlSerialSequenceFunction{};
    functions_["pg_table_is_visible"] = SqlTableVisibilityFunction{};
    volatility_["pg_table_is_visible"] = 's';
    functions_["pg_my_temp_schema"] = SqlTemporarySchemaFunction{false};
    volatility_["pg_my_temp_schema"] = 's';
    functions_["pg_is_other_temp_schema"] = SqlTemporarySchemaFunction{true};
    volatility_["pg_is_other_temp_schema"] = 's';
    functions_["pg_get_userbyid"] = SqlRoleNameFunction{};
    functions_["obj_description"] = SqlDescriptionFunction{false};
    volatility_["obj_description"] = 's';
    functions_["col_description"] = SqlDescriptionFunction{true};
    volatility_["col_description"] = 's';
    volatility_["pg_get_userbyid"] = 's';
    functions_["format_type"] = SqlFormatTypeFunction{};
    volatility_["format_type"] = 's';
    functions_["pg_get_expr"] = SqlGetExpressionFunction{};
    volatility_["pg_get_expr"] = 's';
    functions_["pg_get_constraintdef"] = SqlConstraintDefinitionFunction{};
    volatility_["pg_get_constraintdef"] = 's';
    functions_["pg_get_indexdef"] = SqlIndexDefinitionFunction{};
    volatility_["pg_get_indexdef"] = 's';
    for (const auto& function : advisoryFunctions) {
        functions_[std::string(function.name)] = SqlAdvisoryFunction{&function};
        volatility_[std::string(function.name)] = 'v';
    }
    functions_["current_setting"] = SqlSessionSettingFunction{false};
    functions_["pg_current_wal_lsn"] = SqlWalPositionFunction{};
    functions_["pg_current_wal_insert_lsn"] = SqlWalPositionFunction{};
    functions_["pg_current_wal_flush_lsn"] = SqlWalPositionFunction{true};
    functions_["pg_wal_lsn_diff"] = SqlWalLsnDiffFunction{};
    volatility_["pg_wal_lsn_diff"] = 'i';
    functions_["set_config"] = SqlSessionSettingFunction{true};
    functions_["version"]=SqlVersionFunction{};
    for(const auto* name:{"current_user","session_user","current_database","current_schema"})
        volatility_[name]='s';
    // timestamp 'YYYY-MM-DD[ HH:MM:SS]'.
    auto extractImpl = [](const std::vector<ExprValue>& a, bool intervalNumeric) -> ExprValue {
        const bool declaredInterval = a.size() >= 2 &&
            toLower(a[1].typeName).find("interval") != std::string::npos;
        const char* intervalResultType = intervalNumeric || !declaredInterval ? "numeric" : "double precision";
        if (a.size() < 2 || a[0].isNull || a[1].isNull)
            return ExprValue(intervalResultType, "", true);
        std::string field = toLower(a[0].value);
        const std::string& src = a[1].value;
        if (declaredInterval) {
            const auto nullResult = [&] { return ExprValue(intervalResultType, "", true); };
            const auto integralResult = [&](long long value) {
                return ExprValue(intervalResultType,
                    intervalNumeric ? std::to_string(value) : formatFloatingCastValue(static_cast<double>(value)), false);
            };
            // EXTRACT uses the interval-unit namespace first, then date/time
            // keywords. PG compares the first ten unit bytes, without trimming
            // whitespace. Keep this normalization local to INTERVAL input.
            static const std::map<std::string, std::string> units = {
                {"year","year"},{"years","year"},{"y","year"},{"yr","year"},{"yrs","year"},
                {"month","month"},{"months","month"},{"mon","month"},{"mons","month"},
                {"quarter","quarter"},{"qtr","quarter"},
                {"decade","decade"},{"decades","decade"},{"dec","decade"},{"decs","decade"},
                {"century","century"},{"centuries","century"},{"c","century"},{"cent","century"},
                {"millennium","millennium"},{"millennia","millennium"},{"mil","millennium"},{"mils","millennium"},
                {"week","week"},{"weeks","week"},{"w","week"},
                {"day","day"},{"days","day"},{"d","day"},
                {"hour","hour"},{"hours","hour"},{"h","hour"},{"hr","hour"},{"hrs","hour"},
                {"minute","minute"},{"minutes","minute"},{"m","minute"},{"min","minute"},{"mins","minute"},{"mm","minute"},
                {"second","second"},{"seconds","second"},{"s","second"},{"sec","second"},{"secs","second"},
                {"millisecon","milliseconds"},{"ms","milliseconds"},{"msec","milliseconds"},
                {"msecond","milliseconds"},{"mseconds","milliseconds"},{"msecs","milliseconds"},
                {"microsecon","microseconds"},{"us","microseconds"},{"usec","microseconds"},
                {"usecond","microseconds"},{"useconds","microseconds"},{"usecs","microseconds"},
                {"epoch","epoch"}
            };
            const auto token = field.substr(0, 10);
            const auto unit = units.find(token);
            const auto spelling = toLower(trimStr(src));
            const IntervalParts interval = parseIntervalText(src);
            const bool positiveInfinity = spelling == "infinity" || spelling == "+infinity" ||
                (interval.ok && interval.months == std::numeric_limits<int32_t>::max() &&
                 interval.days == std::numeric_limits<int32_t>::max() &&
                 interval.micros == std::numeric_limits<int64_t>::max());
            const bool negativeInfinity = spelling == "-infinity" ||
                (interval.ok && interval.months == std::numeric_limits<int32_t>::min() &&
                 interval.days == std::numeric_limits<int32_t>::min() &&
                 interval.micros == std::numeric_limits<int64_t>::min());
            const bool infinite = positiveInfinity || negativeInfinity;
            static const std::set<std::string> unsupported = {
                "dow","isodow","doy","isoyear","julian","j","jd",
                "timezone","timezone_h","timezone_m"
            };
            static const std::set<std::string> reserved = {
                "now","today","tomorrow","yesterday","allballs","infinity","+infinity","-infinity"
            };
            if (unit == units.end()) {
                const auto state = unsupported.count(token) || (infinite && reserved.count(token))
                    ? "0A000" : "22023";
                throw DbError(state, "unit \"" + field + "\" " +
                    (std::string(state) == "0A000" ? "not supported" : "not recognized") + " for type interval");
            }
            field = unit->second;
            if (infinite) {
                if (field == "year" || field == "decade" || field == "century" ||
                    field == "millennium" || field == "day" || field == "hour" || field == "epoch")
                    return ExprValue(intervalResultType, negativeInfinity ? "-Infinity" : "Infinity", false);
                return nullResult();
            }
            if (!interval.ok) return nullResult();
            if (field == "epoch") {
                // Complete years use 365.25 days; only residual months use
                // thirty days. Numeric keeps the entire sum exact in micros.
                if (intervalNumeric) {
                    const __int128 quarterDays = static_cast<__int128>(interval.months / 12) * 1461 +
                        static_cast<__int128>(interval.months % 12) * 120 +
                        static_cast<__int128>(interval.days) * 4;
                    return ExprValue("numeric", formatMicrosNumeric(quarterDays * 21600000000LL + interval.micros), false);
                }
                // DATE_PART owns float8 arithmetic. Preserve the same ordered
                // additions instead of rounding one exact numeric sum at end.
                double value = static_cast<double>(interval.micros) / 1000000.0;
                value += static_cast<double>(interval.months / 12) * 31557600.0;
                value += static_cast<double>(interval.months % 12) * 2592000.0;
                value += static_cast<double>(interval.days) * 86400.0;
                return ExprValue("double precision", formatFloatingCastValue(value), false);
            }
            if (field == "year") return integralResult(interval.months / 12);
            if (field == "month") return integralResult(interval.months % 12);
            if (field == "quarter") {
                // PG18.6's int32-minimum endpoint yields +1. Emulate that
                // captured field result explicitly, without negating INT32_MIN.
                const auto reflected = interval.months == std::numeric_limits<int32_t>::min()
                    ? interval.months : -interval.months;
                return integralResult(interval.months < 0 ? -(reflected % 12 / 3 + 1)
                                                         : interval.months % 12 / 3 + 1);
            }
            if (field == "decade") return integralResult(interval.months / 120);
            if (field == "century") return integralResult(interval.months / 1200);
            if (field == "millennium") return integralResult(interval.months / 12000);
            if (field == "week") return integralResult(interval.days / 7);
            if (field == "day") return integralResult(interval.days);
            if (field == "hour") return integralResult(interval.micros / 3600000000LL);
            if (field == "minute") return integralResult(interval.micros / 60000000LL % 60);
            const long long secondMicros = interval.micros % 60000000LL;
            if (field == "microseconds") return integralResult(secondMicros);
            if (!intervalNumeric) {
                const auto seconds = secondMicros / 1000000LL;
                const auto fraction = secondMicros % 1000000LL;
                const double value = field == "second"
                    ? static_cast<double>(seconds) + static_cast<double>(fraction) / 1000000.0
                    : static_cast<double>(seconds) * 1000.0 + static_cast<double>(fraction) / 1000.0;
                return ExprValue("double precision", formatFloatingCastValue(value), false);
            }
            if (field == "second")
                return ExprValue("numeric", formatMicrosNumeric(secondMicros), false);
            const bool negative = secondMicros < 0;
            const auto magnitude = static_cast<unsigned long long>(negative ? -secondMicros : secondMicros);
            std::string fraction = std::to_string(magnitude % 1000);
            fraction.insert(fraction.begin(), 3 - fraction.size(), '0');
            return ExprValue("numeric", (negative ? "-" : "") + std::to_string(magnitude / 1000) + "." + fraction, false);
        }

        static const std::set<std::string> temporalUnits = {
            "year", "month", "day", "hour", "minute", "second",
            "milliseconds", "microseconds", "quarter", "decade",
            "century", "millennium", "dow", "isodow", "doy", "week",
            "isoyear", "julian", "epoch", "timezone", "timezone_hour",
            "timezone_minute"
        };
        if (!temporalUnits.count(field)) {
            throw DbError("22023",
                "unit \"" + field +
                "\" not recognized for temporal type");
        }
        const std::string sourceType = toLower(a[1].typeName);
        // The date overload of DATE_PART uses timestamp at midnight.
        // EXTRACT on a date instead rejects time-of-day units.
        if (sourceType == "date" && intervalNumeric) {
            static const std::set<std::string> unsupportedDateUnits = {
                "hour", "minute", "second", "milliseconds",
                "microseconds", "timezone", "timezone_hour",
                "timezone_minute"
            };
            if (unsupportedDateUnits.count(field)) {
                throw DbError("0A000",
                    "unit \"" + field +
                    "\" not supported for type date");
            }
        }
        const bool timeInput = sourceType == "time" ||
            sourceType == "time without time zone" ||
            sourceType == "timetz" ||
            sourceType == "time with time zone";
        if (timeInput) {
            const bool zonedTime = sourceType == "timetz" ||
                sourceType == "time with time zone";
            static const std::set<std::string> supportedTimeUnits = {
                "hour", "minute", "second", "milliseconds",
                "microseconds", "epoch", "timezone", "timezone_hour",
                "timezone_minute"
            };
            if (!supportedTimeUnits.count(field) ||
                (!zonedTime && (field == "timezone" ||
                                field == "timezone_hour" ||
                                field == "timezone_minute"))) {
                throw DbError("0A000",
                    "unit \"" + field + "\" not supported for type " +
                    (zonedTime ? "time with time zone" :
                                 "time without time zone"));
            }
            const auto parsedTime = parseTimeForExtract(a[1].value);
            if (!parsedTime)
                return ExprValue("numeric", "", true);
            if (field == "hour") {
                return ExprValue(
                    "numeric", std::to_string(parsedTime->hour), false);
            }
            if (field == "minute") {
                return ExprValue(
                    "numeric", std::to_string(parsedTime->minute), false);
            }
            if (field == "second") {
                if (parsedTime->secondMicros % 1000000LL == 0) {
                    return ExprValue(
                        "numeric",
                        std::to_string(
                            parsedTime->secondMicros / 1000000LL),
                        false);
                }
                return ExprValue(
                    "numeric",
                    formatMicrosNumeric(parsedTime->secondMicros), false);
            }
            if (field == "milliseconds") {
                const uint64_t micros =
                    static_cast<uint64_t>(parsedTime->secondMicros);
                std::string fraction = std::to_string(micros % 1000);
                fraction.insert(fraction.begin(), 3 - fraction.size(), '0');
                return ExprValue(
                    "numeric", std::to_string(micros / 1000) + "." +
                        fraction, false);
            }
            if (field == "microseconds") {
                return ExprValue(
                    "numeric", std::to_string(parsedTime->secondMicros),
                    false);
            }
            if (field == "timezone") {
                return ExprValue(
                    "numeric",
                    std::to_string(parsedTime->offsetMinutes * 60), false);
            }
            if (field == "timezone_hour") {
                return ExprValue(
                    "numeric",
                    std::to_string(parsedTime->offsetMinutes / 60), false);
            }
            if (field == "timezone_minute") {
                return ExprValue(
                    "numeric",
                    std::to_string(parsedTime->offsetMinutes % 60), false);
            }
            const __int128 localMicros =
                (static_cast<__int128>(parsedTime->hour) * 3600 +
                 parsedTime->minute * 60) * 1000000 +
                parsedTime->secondMicros;
            const __int128 epochMicros = localMicros -
                (zonedTime
                     ? static_cast<__int128>(parsedTime->offsetMinutes) *
                           60000000
                     : 0);
            return ExprValue(
                "numeric", formatMicrosNumeric(epochMicros), false);
        }
        if (field == "timezone" || field == "timezone_hour" ||
            field == "timezone_minute") {
            const bool withTimeZone = sourceType == "timestamptz" ||
                sourceType == "timestamp with time zone";
            if (!withTimeZone) {
                throw DbError("0A000",
                    "unit \"" + field +
                    "\" not supported for timestamp without time zone");
            }
            // This evaluator's session/time-zone model is UTC-only.
            return ExprValue("numeric", "0", false);
        }

        const bool withTimeZone = sourceType == "timestamptz" ||
            sourceType == "timestamp with time zone";
        const auto parsedTimestamp =
            parseComparableTimestamp(src, withTimeZone);
        if (!parsedTimestamp)
            return ExprValue("numeric", "", true);
        if (parsedTimestamp->infinity != 0) {
            const bool monotonicField =
                field == "epoch" || field == "year" ||
                field == "decade" || field == "century" ||
                field == "millennium";
            if (!monotonicField)
                return ExprValue("numeric", "", true);
            return ExprValue(
                "numeric",
                parsedTimestamp->infinity > 0 ? "Infinity" : "-Infinity",
                false);
        }
        const int64_t secondMicros =
            parsedTimestamp->micros % 60000000LL;
        const std::string calendarSource = formatTimestampSeconds(
            parsedTimestamp->micros / 1000000LL);
        if (calendarSource.empty())
            return ExprValue("numeric", "", true);
        auto num = [&](size_t off, size_t len) -> int {
            if (calendarSource.size() < off + len) return 0;
            int v = 0;
            for (size_t i = off; i < off + len; ++i) {
                char c = calendarSource[i];
                if (c < '0' || c > '9') return 0;
                v = v * 10 + (c - '0');
            }
            return v;
        };
        int y = num(0, 4), mo = num(5, 2), d = num(8, 2);
        int h = num(11, 2), mi = num(14, 2);
        auto sundayBasedWeekday = [](int year, int month, int day) {
            static const int offsets[] = {
                0, 3, 2, 5, 0, 3, 5, 1, 4, 6, 2, 4
            };
            const int adjustedYear = year - (month < 3 ? 1 : 0);
            return (adjustedYear + adjustedYear / 4 -
                    adjustedYear / 100 + adjustedYear / 400 +
                    offsets[month - 1] + day) % 7;
        };
        auto isoWeeksInYear = [&](int year) {
            const int januaryFirst = sundayBasedWeekday(year, 1, 1);
            const int isoJanuaryFirst = januaryFirst == 0
                ? 7 : januaryFirst;
            const bool leap =
                (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
            return isoJanuaryFirst == 4 ||
                   (isoJanuaryFirst == 3 && leap) ? 53 : 52;
        };
        int64_t r = 0;
        if (field == "year") r = y;
        else if (field == "month") r = mo;
        else if (field == "day") r = d;
        else if (field == "hour") r = h;
        else if (field == "minute") r = mi;
        else if (field == "second") {
            if (secondMicros % 1000000LL == 0) {
                r = secondMicros / 1000000LL;
            } else {
                return ExprValue(
                    "numeric", formatMicrosNumeric(secondMicros), false);
            }
        }
        else if (field == "milliseconds") {
            std::string fraction = std::to_string(secondMicros % 1000);
            fraction.insert(fraction.begin(), 3 - fraction.size(), '0');
            return ExprValue(
                "numeric", std::to_string(secondMicros / 1000) + "." +
                    fraction, false);
        }
        else if (field == "microseconds") r = secondMicros;
        else if (field == "quarter") r = mo > 0 ? (mo - 1) / 3 + 1 : 0;
        else if (field == "decade") r = y / 10;
        else if (field == "century") r = y > 0 ? (y - 1) / 100 + 1 : 0;
        else if (field == "millennium") r = y > 0 ? (y - 1) / 1000 + 1 : 0;
        else if (field == "week" || field == "isoyear") {
            const Date current(y, mo, d);
            const Date firstDay(y, 1, 1);
            if (current.year == 0 || firstDay.year == 0)
                return ExprValue("numeric", "", true);
            const int dayOfYear = static_cast<int>(
                current.convert() - firstDay.convert() + 1);
            const int weekday = sundayBasedWeekday(y, mo, d);
            const int isoWeekday = weekday == 0 ? 7 : weekday;
            int isoYear = y;
            int isoWeek = (dayOfYear - isoWeekday + 10) / 7;
            if (isoWeek < 1) {
                if (isoYear == 1)
                    return ExprValue("numeric", "", true); // BC unsupported
                --isoYear;
                isoWeek = isoWeeksInYear(isoYear);
            } else if (isoWeek > isoWeeksInYear(isoYear)) {
                ++isoYear;
                isoWeek = 1;
            }
            r = field == "week" ? isoWeek : isoYear;
        }
        else if (field == "dow" || field == "isodow") {
            const int w = sundayBasedWeekday(y, mo, d);
            if (field == "isodow") r = (w == 0) ? 7 : w;  // 1=Mon .. 7=Sun
            else r = w;                                    // 0=Sun .. 6=Sat
        } else if (field == "doy") {
            Date cur(y, mo, d), jan1(y, 1, 1);
            r = (cur.year != 0 && jan1.year != 0) ? cur.convert() - jan1.convert() + 1 : 0;
        } else if (field == "julian") {
            const int calendarOffset = (14 - mo) / 12;
            const int shiftedYear = y + 4800 - calendarOffset;
            const int shiftedMonth = mo + 12 * calendarOffset - 3;
            const int64_t julianDay =
                d + (153LL * shiftedMonth + 2) / 5 +
                365LL * shiftedYear + shiftedYear / 4 -
                shiftedYear / 100 + shiftedYear / 400 - 32045;
            const long double dayFraction =
                (static_cast<long double>(h * 3600 + mi * 60) *
                     1000000.0L +
                 static_cast<long double>(secondMicros)) /
                86400000000.0L;
            std::ostringstream out;
            out << std::fixed << std::setprecision(6)
                << static_cast<long double>(julianDay) + dayFraction;
            return ExprValue("numeric", out.str(), false);
        } else if (field == "epoch") {
            // Timestamp: seconds since 1970-01-01 00:00:00, numeric
            // scale 6 (86400.000000).
            const __int128 epochMicros =
                static_cast<__int128>(parsedTimestamp->micros) -
                static_cast<__int128>(parseTimestampToSeconds(
                    "1970-01-01 00:00:00")) * 1000000;
            if (sourceType == "date")
                return ExprValue("numeric", std::to_string(static_cast<int64_t>(epochMicros / 1000000)), false);
            return ExprValue(
                "numeric", formatMicrosNumeric(epochMicros), false);
        } else {
            return ExprValue("numeric", "", true);
        }
        return ExprValue("numeric", std::to_string(r), false);
    };
    functions_["extract"] = [extractImpl](const std::vector<ExprValue>& a) { return extractImpl(a, true); };
    functions_["date_part"] = [extractImpl](const std::vector<ExprValue>& a) {
        const auto result = extractImpl(a, false);
        if (result.isNull) return ExprValue("double precision", "", true);
        if (result.typeName == "double precision") return result;
        return ExprValue("double precision", formatFloatingCastValue(parseDoubleCastValue(result)), false);
    };

    // make_date(y, m, d) -> 'YYYY-MM-DD'
    functions_["make_date"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 3 || a[0].isNull || a[1].isNull || a[2].isNull)
            return ExprValue("date", "", true);
        const int64_t y = a[0].asInt();
        const int64_t m = a[1].asInt();
        const int64_t d = a[2].asInt();
        if (y < 1 || y > 9999 || m < 1 || m > 12 || d < 1 || d > 31) {
            throw std::runtime_error(
                "date field value out of range (SQLSTATE 22008)");
        }
        Date date(static_cast<int>(y), static_cast<int>(m),
                  static_cast<int>(d));
        if (date.year == 0) {
            throw std::runtime_error(
                "date field value out of range (SQLSTATE 22008)");
        }
        return ExprValue("date", str(date), false);
    };
    // make_time(h, m, s) -> 'HH:MM:SS'
    functions_["make_time"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 3 || a[0].isNull || a[1].isNull || a[2].isNull)
            return ExprValue("time", "", true);
        const int64_t h = a[0].asInt();
        const int64_t m = a[1].asInt();
        const std::string result = formatTimeFields(h, m, a[2].value);
        if (result.empty()) {
            throw std::runtime_error(
                "time field value out of range (SQLSTATE 22008)");
        }
        return ExprValue("time", result, false);
    };
    // make_timestamp(y, m, d, h, mi, s) -> 'YYYY-MM-DD HH:MM:SS'
    functions_["make_timestamp"] = [](const std::vector<ExprValue>& a) {
        if (a.size() < 6) return ExprValue("timestamp", "", true);
        for (int i = 0; i < 6; ++i) if (a[i].isNull) return ExprValue("timestamp", "", true);
        const int64_t y = a[0].asInt();
        const int64_t mo = a[1].asInt();
        const int64_t d = a[2].asInt();
        const int64_t h = a[3].asInt();
        const int64_t mi = a[4].asInt();
        if (y < 1 || y > 9999 || mo < 1 || mo > 12 || d < 1 || d > 31) {
            throw std::runtime_error(
                "timestamp field value out of range (SQLSTATE 22008)");
        }
        Date date(static_cast<int>(y), static_cast<int>(mo),
                  static_cast<int>(d));
        if (date.year == 0) {
            throw std::runtime_error(
                "timestamp field value out of range (SQLSTATE 22008)");
        }
        int dayCarry = 0;
        const std::string time =
            formatTimeFields(h, mi, a[5].value, &dayCarry);
        if (time.empty()) {
            throw std::runtime_error(
                "timestamp field value out of range (SQLSTATE 22008)");
        }
        if (dayCarry != 0) {
            Date advanced(date.year, date.month, date.day + 1);
            if (advanced.year == 0) {
                int year = date.year;
                int month = date.month + 1;
                if (month > 12) {
                    month = 1;
                    ++year;
                }
                if (year > 9999) {
                    throw std::runtime_error(
                        "timestamp field value out of range "
                        "(SQLSTATE 22008)");
                }
                advanced = Date(year, month, 1);
            }
            if (advanced.year == 0) {
                throw std::runtime_error(
                    "timestamp field value out of range "
                    "(SQLSTATE 22008)");
            }
            date = advanced;
        }
        return ExprValue("timestamp", str(date) + " " + time, false);
    };
    // DATE_BIN operates on instants already coerced to the selected
    // declaration. A "day" in the stride always contains 24 hours here.
    functions_["date_bin"] = [](const std::vector<ExprValue>& a) {
        using namespace temporal_storage_detail;
        if (a.size() != 3) throw DbError("42883", "function date_bin requires three arguments");
        const bool zoned = common_type_detail::canonical(a[1].typeName) == "timestamptz";
        const char* type = zoned ? "timestamptz" : "timestamp";
        if (a[0].isNull || a[1].isNull || a[2].isNull)
            return ExprValue(type, "", true);
        const auto source = parseTimestampMicros(a[1].value);
        if (!source) throw DbError("22007", "invalid timestamp input");
        if (isInfiniteTimestamp(*source)) return ExprValue(type, a[1].value, false);

        // Reuse only successfully decoded canonical inputs. This tiny
        // worker-local cache sees no SQL, plan, session or table state.
        // Any time zone conversion took place before these bytes arrived.
        struct BinGrid {
            std::string strideText, originText;
            int64_t width = 0, origin = 0;
            bool zoned = false;
        };
        thread_local BinGrid grid;
        if (grid.width == 0 || grid.zoned != zoned ||
            grid.strideText != a[0].value || grid.originText != a[2].value) {
            const auto origin = parseTimestampMicros(a[2].value);
            if (!origin || isInfiniteTimestamp(*origin))
                throw DbError("22008", "origin out of range");
            const auto& stride = a[0].value;
            if (stride == "infinity" || stride == "-infinity")
                throw DbError("22008", "timestamps cannot be binned into infinite intervals");
            const auto parts = parseIntervalInput(stride);
            if (const auto error = intervalInputSqlState(parts); !error.empty())
                throw DbError(error, "invalid date_bin interval");
            if (parts.months != 0)
                throw DbError("0A000", "timestamps cannot be binned into intervals containing months or years");
            const __int128 days = static_cast<__int128>(parts.days) * MicrosPerDay;
            const __int128 width = days + parts.micros;
            if (days < INT64_MIN || days > INT64_MAX || width < INT64_MIN || width > INT64_MAX)
                throw DbError("22008", "interval out of range");
            if (width <= 0) throw DbError("22008", "stride must be greater than zero");
            grid = {stride, a[2].value, static_cast<int64_t>(width), *origin, zoned};
        }

        const __int128 distance = static_cast<__int128>(*source) - grid.origin;
        if (distance < INT64_MIN || distance > INT64_MAX)
            throw DbError("22008", "interval out of range");
        const int64_t remainder = static_cast<int64_t>(distance) % grid.width;
        const int64_t left = remainder < 0 ? remainder + grid.width : remainder;
        const __int128 boundary = static_cast<__int128>(*source) - left;
        if (boundary <= TIMESTAMP_NEGATIVE_INFINITY || boundary >= TIMESTAMP_POSITIVE_INFINITY)
            throw DbError("22008", "timestamp out of range");
        auto value = formatTimestampMicros(static_cast<int64_t>(boundary), zoned);
        if (value.empty()) throw DbError("22008", "timestamp out of range");
        return ExprValue(type, std::move(value), false);
    };
    volatility_["date_bin"] = 'i';

    functions_["date_trunc"] = [](const std::vector<ExprValue>& a) {
        using namespace temporal_storage_detail;
        using namespace timestamp_truncation;
        if (a.size() != 2 && a.size() != 3)
            throw DbError("42883", "function date_trunc requires two or three arguments");
        const auto type = common_type_detail::canonical(a[1].typeName);
        const bool zoned = type == "timestamptz";
        const bool interval = type == "interval";
        if (std::any_of(a.begin(), a.end(), [](const auto& value) { return value.isNull; }))
            return ExprValue(type, "", true);
        const auto& source = a[1].value;
        const auto* session = currentSession();
        static const std::string utc = "UTC";
        const auto& zone = a.size() == 3 ? a[2].value : (session ? session->timeZone : utc);
        const auto sourceMicros = interval ? std::optional<int64_t>{} : parseTimestampMicros(source);
        if (!interval && !sourceMicros) throw DbError("22007", "invalid timestamp input");
        const bool infinite = source == "infinity" || source == "-infinity";
        const auto* truncationZone = zoned ? &zone : nullptr;
        const auto offset = zoneOffsetSeconds(truncationZone, infinite ? 0 : sourceMicros.value_or(0), false);

        const auto field = normalizeField(a[0].value);
        const auto found = findUnit(field);
        const char* displayType = interval ? "interval" :
            zoned ? "timestamp with time zone" : "timestamp without time zone";
        if (!found)
            throw DbError("22023", "unit \"" + field + "\" not recognized for type " + displayType);
        const auto unit = *found;
        if (unit == Unit::Unsupported || (interval && unit == Unit::Week))
            throw DbError("0A000", "unit \"" + field + "\" not supported for type " + displayType);
        if (infinite) return ExprValue(type, source, false);

        if (interval) {
            auto parts = parseIntervalInput(source);
            if (const auto error = intervalInputSqlState(parts); !error.empty())
                throw DbError(error, "invalid interval input");
            if (unit < Unit::Day) {
                const auto width = timeWidth(unit);
                parts.micros = parts.micros / width * width;
            } else {
                parts.micros = 0;
                if (unit >= Unit::Month) {
                    constexpr int monthWidths[] = {1, 3, 12, 120, 1200, 12000};
                    const auto width = monthWidths[static_cast<int>(unit) - static_cast<int>(Unit::Month)];
                    parts.months = parts.months / width * width;
                    parts.days = 0;
                }
            }
            return ExprValue(type, formatIntervalInput(parts.months, parts.days, parts.micros, true), false);
        }

        auto value = formatTimestampMicros(truncateMicros(*sourceMicros, unit, truncationZone, offset), zoned);
        if (value.empty()) throw DbError("22008", "timestamp out of range");
        return ExprValue(type, std::move(value), false);
    };
    volatility_["date_trunc"] = 's';
    // to_char(value, fmt): format a date/timestamp/time or number as text. The
    // input is treated as temporal when its declared type is date/time/timestamp
    // or its value looks like 'YYYY-MM-DD...' / 'HH:MM:SS'; otherwise numeric.
    // justify_hours/days/interval: PG interval normalization.

    auto justifyCommon = [](const std::string& in,
                             int mode) -> std::optional<std::string> {
        const auto spelling = toLower(trimStr(in));
        if (spelling == "infinity" || spelling == "+infinity")
            return std::string("infinity");
        if (spelling == "-infinity") return spelling;
        const IntervalParts p = parseIntervalText(in);
        if (!p.ok) return std::nullopt;
        long long months = p.months, days = p.days, micros = p.micros;
        constexpr long long dayMicros = 86400000000LL;
        const auto calendar = [](__int128 value) -> long long {
            if (value < std::numeric_limits<int32_t>::min() ||
                value > std::numeric_limits<int32_t>::max())
                throw DbError("22008", "interval out of range");
            return static_cast<long long>(value);
        };
        const auto carryMonths = [&] {
            months = calendar(static_cast<__int128>(months) + days / 30);
            days %= 30;
        };
        if (mode == 2 && ((days > 0 && micros > 0) ||
                          (days < 0 && micros < 0))) {
            // Reduce days first when the following same-sign time carry
            // could otherwise overflow the int32 day field.
            carryMonths();
        }
        if (mode != 1) {
            days = calendar(static_cast<__int128>(days) + micros / dayMicros);
            micros %= dayMicros;
        }
        if (mode != 0) {
            // Check the actual month carry before subsequent sign borrows;
            // do not reassociate an overflowing intermediate away.
            carryMonths();
            if (months > 0 && (days < 0 ||
                (mode == 2 && days == 0 && micros < 0))) {
                --months; days += 30;
            } else if (months < 0 && (days > 0 ||
                (mode == 2 && days == 0 && micros > 0))) {
                ++months; days -= 30;
            }
        }
        if (mode != 1) {
            if (days > 0 && micros < 0) {
                --days; micros += dayMicros;
            } else if (days < 0 && micros > 0) {
                ++days; micros -= dayMicros;
            }
        }
        // Use the shared unsigned-magnitude renderer: justify_days leaves
        // time unchanged, including a legitimate INT64_MIN microsecond field.
        return formatIntervalInput(months, days, micros, true);
    };
    // isfinite(interval/date/timestamp): false for infinity/NaN.
    functions_["isfinite"] = [](const std::vector<ExprValue>& a) -> ExprValue {
        if (a.empty() || a[0].isNull) return ExprValue("bool", "", true);
        std::string v = a[0].value, lv;
        for (char c : v)
            lv += static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
        bool finite = lv.find("infinity") == std::string::npos &&
                      lv.find("nan") == std::string::npos;
        return ExprValue("bool", finite ? "t" : "f", false);
    };
    functions_["justify_hours"] = [justifyCommon](const std::vector<ExprValue>& a) -> ExprValue {
        if (a.empty() || a[0].isNull)
            return ExprValue("interval", "", true);
        const auto result = justifyCommon(a[0].value, 0);
        return ExprValue("interval", result.value_or(""), !result);
    };
    functions_["justify_days"] = [justifyCommon](const std::vector<ExprValue>& a) -> ExprValue {
        if (a.empty() || a[0].isNull)
            return ExprValue("interval", "", true);
        const auto result = justifyCommon(a[0].value, 1);
        return ExprValue("interval", result.value_or(""), !result);
    };
    // age(ts [, ts]): with one argument PostgreSQL subtracts the timestamp
    // from current_date at midnight; two arguments subtract right from left.

    // EXISTS (SELECT ... FROM t [WHERE ...]) as a SELECT-list item:
    // PG returns boolean true/false.  The subquery text arrives as
    // the single argument; parse the table and conditions, then ask
    // the storage engine whether any row satisfies them.

    functions_["justify_interval"] = [justifyCommon](const std::vector<ExprValue>& a) -> ExprValue {
        if (a.empty() || a[0].isNull)
            return ExprValue("interval", "", true);
        const auto result = justifyCommon(a[0].value, 2);
        return ExprValue("interval", result.value_or(""), !result);
    };
    functions_["to_char"] = [](const std::vector<ExprValue>& a) -> ExprValue {
        if (a.size() < 2 || a[0].isNull || a[1].isNull) return ExprValue("text", "", true);
        // Unwrap typed literals: date '...' / timestamp '...' / numeric '...'
        std::string vval = a[0].value;
        {
            static const char* kws[] = {"date ", "timestamp ", "timestamptz ", "interval ", "boolean ", "time ", "numeric ", "int ", "text "};
            for (const char* kw : kws) {
                std::string kwd(kw);
                if (vval.size() > kwd.size()) {
                    std::string low = vval.substr(0, kwd.size());
                    for (auto& lc : low) lc = static_cast<char>(std::tolower((unsigned char)lc));
                    if (low == kwd) {
                        vval = vval.substr(kwd.size());
                        if (vval.size() >= 2 && vval.front() == (char)39 && vval.back() == (char)39)
                            vval = vval.substr(1, vval.size() - 2);
                        break;
                    }
                }
            }
        }
        const std::string& v = vval;
        const std::string& fmt = a[1].value;
        std::string tn = toLower(a[0].typeName);
        bool temporal = tn.find("date") != std::string::npos ||
                        tn.find("timestamp") != std::string::npos ||
                        tn.find("time") != std::string::npos;
        if (!temporal) {
            bool looksDate = v.size() >= 10 && v[4] == '-' && v[7] == '-' &&
                             std::isdigit(static_cast<unsigned char>(v[0]));
            bool looksTime = v.size() >= 5 && v[2] == ':' &&
                             std::isdigit(static_cast<unsigned char>(v[0]));
            temporal = looksDate || looksTime;
        }
        // Interval input: format HH24/MI/SS from the interval parts
        // (PG renders interval time-of-day fields).
        if (tn == "interval") {
            IntervalParts ip = parseIntervalText(vval);
            if (!ip.ok) return ExprValue("text", "", true);
            {
                long long totalSecs = ip.micros / 1000000LL;
                long long hh = totalSecs / 3600;
                long long mm = (totalSecs % 3600) / 60;
                long long ss = totalSecs % 60;
                auto formatIntervalField = [](long long value) {
                    std::string field = std::to_string(value);
                    if (field.size() < 2) field.insert(field.begin(), '0');
                    return field;
                };
                std::string out;
                for (size_t fi = 0; fi < fmt.size(); ++fi) {
                    if (fmt.compare(fi, 4, "HH24") == 0) {
                        out += formatIntervalField(hh); fi += 3; continue;
                    }
                    if (fmt.compare(fi, 2, "MI") == 0) {
                        out += formatIntervalField(mm); fi += 1; continue;
                    }
                    if (fmt.compare(fi, 2, "SS") == 0) {
                        out += formatIntervalField(ss); fi += 1; continue;
                    }
                    out += fmt[fi];
                }
                return ExprValue("text", out, false);
            }
        }
        if (temporal) return ExprValue("text", formatDateTime(v, fmt), false);
        const bool exactNumeric = tn == "numeric" || tn == "decimal" ||
            tn == "integer" || tn == "int" || tn == "smallint" ||
            tn == "bigint" || tn == "int2" || tn == "int4" || tn == "int8";
        if (exactNumeric) {
            try {
                return ExprValue("text", formatNumeric(scalarDoubleArgument(a[0]), fmt,
                    vval, tn == "numeric" || tn == "decimal" ||
                          tn == "bigint" || tn == "int8", tn), false);
            } catch (const NumericRangeError&) {
                throw DbError("22003", "numeric value out of range");
            }
        }
        return ExprValue("text", formatNumeric(scalarDoubleArgument(a[0]), fmt,
            std::string()), false);
    };

    // ------------------------------------------------------------------------
    // Sequence functions (delegate to the global StorageEngine)
    // ------------------------------------------------------------------------

    decorateBuiltinCallbacks();

    // Volatility metadata for builtins (safe default is 'v' set by registerFunction).
    volatility_["abs"] = 'i';
    volatility_["text"] = 'i';
    volatility_["scale"] = 'i';
    volatility_["min_scale"] = 'i';
    volatility_["trim_scale"] = 'i';
    volatility_["gcd"] = 'i';
    volatility_["lcm"] = 'i';
    volatility_["factorial"] = 'i';
    volatility_["length"] = 'i';
    volatility_["left"] = 'i';
    volatility_["right"] = 'i';
    volatility_["repeat"] = 'i';
    volatility_["reverse"] = 'i';
    volatility_["initcap"] = 'i';
    volatility_["translate"] = 'i';
    volatility_["split_part"] = 'i';
    volatility_["array_append"] = 'i';
    volatility_["array_prepend"] = 'i';
    volatility_["array_cat"] = 'i';
    volatility_["array_position"] = 'i';
    volatility_["array_positions"] = 'i';
    volatility_["lower"] = 'i';
    volatility_["upper"] = 'i';
    volatility_["substring"] = 'i';
    volatility_["round"] = 'i';
    volatility_["sin"] = 'i';
    volatility_["cos"] = 'i';
    volatility_["tan"] = 'i';
    volatility_["asin"] = 'i';
    volatility_["acos"] = 'i';
    volatility_["atan"] = 'i';
    volatility_["exp"] = 'i';
    volatility_["ln"] = 'i';
    volatility_["log"] = 'i';
    volatility_["log10"] = 'i';
    volatility_["sqrt"] = 'i';
    volatility_["cbrt"] = 'i';
    volatility_["ceil"] = 'i';
    volatility_["floor"] = 'i';
    volatility_["trunc"] = 'i';
    volatility_["atan2"] = 'i';
    volatility_["now"] = 's';
    volatility_["current_date"] = 's';
    volatility_["current_timestamp"] = 's';
    volatility_["localtimestamp"] = 's';
    volatility_["transaction_timestamp"] = 's';
    volatility_["statement_timestamp"] = 's';
    volatility_["current_time"] = 's';
    volatility_["localtime"] = 's';
    volatility_["clock_timestamp"] = 'v';
    volatility_["current_user"] = 's';
    volatility_["pg_typeof"] = 's';
    volatility_["pg_get_serial_sequence"] = 's';
    volatility_["current_setting"] = 's';
    volatility_["set_config"] = 'v';
    volatility_["version"] = 's';
    volatility_["session_user"] = 's';
    volatility_["nextval"] = 'v';
    volatility_["currval"] = 'v';
    volatility_["lastval"] = 'v';
    volatility_["setval"] = 'v';
    volatility_["random"] = 'v';
    volatility_["xml_is_well_formed"] = 's';
    volatility_["xml_is_well_formed_content"] = 'i';
    volatility_["xml_is_well_formed_document"] = 'i';
    volatility_["xml_is_document"] = 'i';
    volatility_["xmlconcat"] = 'i';
    volatility_["xmlcomment"] = 'i';
}

ExprValue ExprEvaluator::evalContextBuiltin(const std::string& name, const std::vector<ExprValue>& a) const {
    using Kind = FunctionCallExpr::SqlValue;
    if (isClockFunction(name)) {
        if (!a.empty()) throw DbError("42883", "function " + name + " does not exist");
        return sqlClockValue(Kind::CurrentTimestamp, stableClock_, name, 6);
    }
    auto intervalToTextPg = [](long long months, long long days, long long micros) -> std::string {
        std::string o;
        auto part = [&](long long v, const char* one, const char* many) {
            if (!v) return;
            if (!o.empty()) o += " ";
            o += std::to_string(v) + " " + ((v == 1) ? one : many);
        };
        long long yy = months / 12, mm = months % 12;
        part(yy, "year", "years"); part(mm, "mon", "mons"); part(days, "day", "days");
        if (micros || o.empty()) {
            bool tn = micros < 0; long long au = tn ? -micros : micros;
            long long hh = au / 3600000000LL; au %= 3600000000LL;
            long long mi = au / 60000000LL; au %= 60000000LL;
            long long se = au / 1000000LL;
            long long frac = au % 1000000LL;
            char tb[64];
            if (frac) {
                std::snprintf(tb, sizeof tb, "%s%02lld:%02lld:%02lld.%06lld",
                              tn ? "-" : "", hh, mi, se, frac);
            } else {
                std::snprintf(tb, sizeof tb, "%s%02lld:%02lld:%02lld",
                              tn ? "-" : "", hh, mi, se);
            }
            if (!o.empty()) o += " ";
            o += tb;
        }
        return o;
    };

    auto requireSequenceArity = [](const std::vector<ExprValue>& arguments,
                                   size_t expected,
                                   const char* signature) {
        if (arguments.size() != expected) {
            throw DbError("42883", std::string("function ") + signature +
                                       " does not exist");
        }
    };

    if (name == "age") {
        const auto stableDate = sqlClockValue(Kind::CurrentDate, stableClock_, "now", 6).value;
        if (a.empty() || a[0].isNull ||
            (a.size() >= 2 && a[1].isNull) || stableDate.empty())
            return ExprValue("interval", "", true);
        const std::string lhs = a.size() == 1
            ? stableDate + " 00:00:00"
            : a[0].value;
        const std::string& rhs = a.size() == 1 ? a[0].value : a[1].value;
        auto splitTs = [](const std::string& v, long long& Y, long long& Mo,
                          long long& D, long long& us) {
            int y = 0, mo = 0, d = 0;
            if (std::sscanf(v.substr(0, 10).c_str(), "%d-%d-%d", &y, &mo, &d) != 3)
                return false;
            Y = y; Mo = mo; D = d;
            long long h = 0, mi = 0, se = 0, fr = 0;
            if (v.size() > 11) {
                std::sscanf(v.substr(11).c_str(), "%lld:%lld:%lld", &h, &mi, &se);
                size_t dot = v.find(46, 11);
                if (dot != std::string::npos) {
                    size_t digits = 0;
                    for (size_t i = dot + 1;
                         i < v.size() && v[i] >= '0' && v[i] <= '9' &&
                         digits < 6;
                         ++i, ++digits) {
                        fr = fr * 10 + (v[i] - '0');
                    }
                    if (digits == 0) return false;
                    while (digits++ < 6) fr *= 10;
                }
            }
            us = ((h * 3600 + mi * 60 + se) * 1000000LL) + fr;
            return true;
        };
        long long y1 = 0, m1 = 0, d1 = 0, us1 = 0, y2 = 0, m2 = 0, d2 = 0, us2 = 0;
        if (!splitTs(lhs, y1, m1, d1, us1) ||
            !splitTs(rhs, y2, m2, d2, us2))
            return ExprValue("interval", "", true);
        // PG renders a reversed age (earlier first) as the negated
        // swap: age(2020-01-01, 2026-05-06) = -6 years -4 mons -5 days.
        // Swap the operands and negate every field at the end.
        bool swapped = false;
        auto tsLess = [](long long y, long long mo, long long d, long long us2,
                        long long yB, long long moB, long long dB, long long usB) {
            if (y != yB) return y < yB;
            if (mo != moB) return mo < moB;
            if (d != dB) return d < dB;
            return us2 < usB;
        };
        if (tsLess(y1, m1, d1, us1, y2, m2, d2, us2)) {
            std::swap(y1, y2); std::swap(m1, m2); std::swap(d1, d2);
            std::swap(us1, us2);
            swapped = true;
        }
        long long months = (y1 * 12 + m1) - (y2 * 12 + m2);
        long long days = d1 - d2;
        long long micros = us1 - us2;
        if (micros < 0) { micros += 86400000000LL; days -= 1; }
        if (days < 0) {
            // PG timestamp_age borrow: the day field borrows the
            // length of the EARLIER timestamp's own month (dt2.mon
            // in dt2.year), not the preceding month of dt1.  Derived
            // empirically against reference PG 17 and verified on 16
            // samples including leap-February and year-wrap borrows:
            // age(2026-05-06, 2000-01-15) = 26y 3m 22d (Jan=31).
            long long plen = civilToDays((int)(y2 + (m2 == 12 ? 1 : 0)),
                                         (unsigned)(m2 == 12 ? 1 : m2 + 1), 1) -
                             civilToDays((int)y2, (unsigned)m2, 1);
            days += plen; months -= 1;
        }
        if (months < 0) { months += 12; y1 -= 1; }
        if (swapped) { months = -months; days = -days; micros = -micros; }
        return ExprValue("interval", intervalToTextPg(months, days, micros), false);
    }

    if (name == "exists") {
        if (a.empty() || a[0].isNull) return ExprValue("boolean", "", true);
        std::string sub = a[0].value;
        // the argument arrives wrapped by the caller: strip one
        // balanced outer paren pair if present
        while (sub.size() >= 2 && sub.front() == '(' && sub.back() == ')') {
            int depth = 0; bool bal = true;
            for (size_t i = 0; i < sub.size(); ++i) {
                if (sub[i] == '(') ++depth;
                else if (sub[i] == ')') { --depth; if (depth == 0 && i + 1 != sub.size()) { bal = false; break; } }
            }
            if (!bal || depth != 0) break;
            sub = sub.substr(1, sub.size() - 2);
        }
        std::string low;
        for (char c : sub) low += static_cast<char>(tolower(static_cast<unsigned char>(c)));
        size_t fp = low.find(" from ");
        if (fp == std::string::npos) return ExprValue("boolean", "f", false);
        size_t wp = low.find(" where ");
        std::string table = trimStr(sub.substr(fp + 6, (wp == std::string::npos ? sub.size() : wp) - fp - 6));
        size_t sp = table.find_first_of(" ,;)");
        if (sp != std::string::npos) table = table.substr(0, sp);
        std::string condRaw;
        if (wp != std::string::npos) {
            condRaw = trimStr(sub.substr(wp + 7));
            // parseConditions expects whitespace-separated tokens:
            // pad comparison operators with spaces when missing.
            std::string padded;
            for (size_t i = 0; i < condRaw.size(); ++i) {
                char c = condRaw[i];
                char prev = padded.empty() ? ' ' : padded.back();
                bool isOp = (c == '=' || c == '<' || c == '>');
                bool prevIsOp = (prev == '=' || prev == '<' || prev == '>' || prev == '!');
                if (isOp && prev != ' ' && !prevIsOp) padded += ' ';
                padded += c;
                char next = (i + 1 < condRaw.size()) ? condRaw[i + 1] : ' ';
                bool nextIsOp = (next == '=' || next == '<' || next == '>');
                if (isOp && next != ' ' && !nextIsOp) padded += ' ';
            }
            condRaw = padded;
        }
        std::vector<std::string> condTexts;
        if (!condRaw.empty()) {
            // parseConditions expects the operator FIRST, glued to
            // the column name: "id = 1" -> "=id 1".  Split the
            // (already space-padded) text into three tokens and
            // re-emit in engine order.
            std::istringstream iss(condRaw);
            std::string lhs, op, rhs;
            iss >> lhs >> op >> rhs;
            if (!lhs.empty() && !op.empty() && !rhs.empty()) {
                std::string rest;
                std::getline(iss, rest);
                std::string tail = trimStr(rest);
                if (!tail.empty()) rhs += ' ' + tail;
                condTexts.push_back(op + lhs + ' ' + rhs);
            }
        }

        auto conds = dbms::StorageEngine::parseConditions(condTexts);
        bool scanFailed = false;
        bool indexReadFailed = false;
        bool any = g_engine.anyRowMatches(
            currentDB_, table, conds, &scanFailed, &indexReadFailed);
        if (indexReadFailed) {
            throw DbError("XX001", "B-tree index read failed for relation \"" +
                table + "\"");
        }
        (void)scanFailed;
        return ExprValue("boolean", any ? "t" : "f", false);
    }

    if (name == "nextval") {
        requireSequenceArity(a, 1, "nextval(regclass)");
        if (a[0].isNull) return ExprValue("bigint", "", true);
        auto& engine = sqlValueEngine_ ? *sqlValueEngine_ : g_engine;
        const int64_t v = a[0].objectOid ? engine.nextvalByOid(currentDB_, *a[0].objectOid)
                                        : engine.nextval(currentDB_, a[0].value);
        return ExprValue("bigint", std::to_string(v), false);
    }

    if (name == "currval") {
        requireSequenceArity(a, 1, "currval(regclass)");
        if (a[0].isNull) return ExprValue("bigint", "", true);
        auto& engine = sqlValueEngine_ ? *sqlValueEngine_ : g_engine;
        const int64_t v = a[0].objectOid ? engine.currvalByOid(currentDB_, *a[0].objectOid)
                                        : engine.currval(currentDB_, a[0].value);
        return ExprValue("bigint", std::to_string(v), false);
    }

    if (name == "lastval") {
        requireSequenceArity(a, 0, "lastval()");
        const int64_t v = (sqlValueEngine_ ? *sqlValueEngine_ : g_engine).lastval();
        return ExprValue("bigint", std::to_string(v), false);
    }

    if (name == "setval") {
        if (a.size() != 2 && a.size() != 3) {
            throw DbError("42883",
                          "function setval(regclass, bigint [, boolean]) "
                          "does not exist");
        }
        for (const auto& argument : a) {
            if (argument.isNull) return ExprValue("bigint", "", true);
        }
        long long parsedValue = 0;
        if (!parseInt64Exact(a[1].value, parsedValue)) {
            throw DbError("22P02", "invalid input syntax for type bigint");
        }
        bool isCalled = true;
        if (a.size() == 3) {
            const auto parsedBoolean = parsePostgresBoolean(a[2].value);
            if (!parsedBoolean) {
                throw DbError("22P02", "invalid input syntax for type boolean");
            }
            isCalled = *parsedBoolean;
        }
        auto& engine = sqlValueEngine_ ? *sqlValueEngine_ : g_engine;
        const int64_t v = a[0].objectOid ? engine.setvalByOid(currentDB_, *a[0].objectOid, parsedValue, isCalled)
                                        : engine.setval(currentDB_, a[0].value, parsedValue, isCalled);
        return ExprValue("bigint", std::to_string(v), false);
    }

    throw DbError("XX000", "unknown contextual builtin");
}

void ExprEvaluator::decorateBuiltinCallbacks() {
    for(auto& entry:functions_) {
        if(isCoreOverloadedScalarName(entry.first))
            entry.second=DeclaredCoreScalarFunction{std::move(entry.second)};
        else if(isFixedFloat8ScalarName(entry.first))
            entry.second=DeclaredFloat8ScalarFunction{std::move(entry.second)};
        else if(isStringLengthScalarName(entry.first))
            entry.second=DeclaredStringLengthScalarFunction{std::move(entry.second)};
        else if(isCharacterCodeScalarName(entry.first))
            entry.second=DeclaredCharacterCodeScalarFunction{std::move(entry.second)};
        else if(entry.first=="starts_with")
            entry.second=DeclaredStartsWithScalarFunction{std::move(entry.second)};
        else if(entry.first=="strpos")
            entry.second=DeclaredStrposScalarFunction{std::move(entry.second)};
        else if(entry.first=="to_tsvector" || entry.first=="setweight")
            entry.second=DeclaredTsVectorScalarFunction{std::move(entry.second)};
        else if(entry.first=="json_array_length" || entry.first=="jsonb_array_length")
            entry.second=DeclaredJsonArrayLengthScalarFunction{std::move(entry.second)};
        else if(isTrimScalarName(entry.first)) {
            entry.second=DeclaredTrimScalarFunction{std::move(entry.second)};
            volatility_[entry.first]='i';
        }
        else if(isJustifyScalarName(entry.first))
            entry.second=DeclaredJustifyScalarFunction{std::move(entry.second)};
        else if(entry.first=="string_to_array")
            entry.second=DeclaredStringToArrayScalarFunction{std::move(entry.second)};
        else if(entry.first=="width_bucket")
            entry.second=DeclaredWidthBucketScalarFunction{std::move(entry.second)};
        else if(isArraySearchScalarName(entry.first))
            entry.second=DeclaredArraySearchScalarFunction{std::move(entry.second)};
        else if(isIntegralRoundingScalarName(entry.first) || entry.first=="round")
            entry.second=IntegralRoundingScalarFunction{std::move(entry.second)};
        else if(entry.first=="mod")
            entry.second=ModResultScalarFunction{std::move(entry.second)};
    }
}

const ExprEvaluator::BuiltinRegistry& ExprEvaluator::builtinRegistry() {
    // C++17 initialization is once-only and synchronized. The completed table
    // is const; callbacks retain their concrete std::function::target types.
    // The immutable table has bounded process lifetime. In particular, later
    // static destructors cannot observe a function-local map already destroyed.
    // This is registry storage only: no evaluator, row, AST or callback owner
    // from an executing query is retained here.
    static const BuiltinRegistry* const registry = [] {
        ExprEvaluator seed(BuiltinRegistrySeed{});
        return new BuiltinRegistry{std::move(seed.functions_),
                                   std::move(seed.volatility_)};
    }();
    return *registry;
}


ExprValue ExprEvaluator::assignGenerated(const Expr* expression,const RowContext& row,
    const ExprValue& value,const GeneratedColumnProgram& program) const {
    const auto& column=program.target;
    if(!program.assignmentState.empty())throw DbError(program.assignmentState,program.assignmentError);
    const std::string& target=program.assignmentType;
    // A frozen builtin integer target already identifies its cast. Keep the
    // integer codec (including narrowing and overflow) for typed integer input.
    if (program.resultType && program.resultType->kind == DatumKind::Scalar &&
        program.resultType->actualOid == program.resultType->codecOid && column.domainName.empty() &&
        !column.isArray && !column.isUnsigned && !value.compound &&
        (value.typeName == "smallint" || value.typeName == "integer" || value.typeName == "bigint")) {
        std::optional<IntegerCastTarget> integer;
        switch (program.resultType->actualOid) {
            case 21: integer = IntegerCastTarget::SmallInt; break;
            case 23: integer = IntegerCastTarget::Integer; break;
            case 20: integer = IntegerCastTarget::BigInt; break;
        }
        if (integer) {
            auto result = value.isNull ? ExprValue(integerCastTypeName(*integer), "", true)
                                       : castToInteger(value, *integer);
            result.collation = column.collation;
            return result;
        }
    }
    ExprValue convertedInput;
    const ExprValue* input=&value;
    const bool characterArray=column.isArray && (column.dataType=="varchar" || column.dataType=="character varying" ||
        column.dataType=="char" || column.dataType=="character" || column.dataType=="bpchar");
    const auto characterBound=character_column::varying(column)
        ?character_column::characterLimit(column):std::optional<size_t>{column.dsize};
    if(!value.isNull && characterArray && !compound_value_detail::owningElements(value)) {
        // The same existing array-input owner handles a genuine raw input
        // representation (including a typed builtin result such as
        // string_to_array). An already owning array never enters this path.
        // No record display is used to reconstruct tuple field identity.
        if(value.recordFields)throw DbError("42846","cannot assign record to character array");
        auto elements=compound_value_detail::elements(value);
        auto dimensions=compound_value_detail::arrayDimensions(value);
        const auto declaration=compound_value_detail::originalArrayDeclaration(value,expression);
        const auto bitmap=value.compound?value.compound->arrayNullBitmap:std::optional<bool>{};
        convertedInput=value;
        compound_value_detail::attach(convertedInput,std::move(elements),std::move(dimensions),declaration,bitmap,true);
        input=&convertedInput;
    }
    if(!value.isNull && characterArray && characterBound) {
        for(const auto& element:*input->compound->arrayElements)if(!element.isNull && utf8CharCount(element.value)>*characterBound) {
            const size_t boundary=utf8ByteAt(element.value,*characterBound);
            if(std::any_of(element.value.begin()+boundary,element.value.end(),[](char c){return c!=' ';}))
                throw DbError("22001","value too long for type "+target);
        }
    }
    if(!value.isNull && !column.isArray && characterBound &&
       (column.dataType=="varchar" || column.dataType=="character varying" || column.dataType=="char" || column.dataType=="character" || column.dataType=="bpchar")) {
        const size_t length=utf8CharCount(value.value);
        if(length>*characterBound) {
            const size_t boundary=utf8ByteAt(value.value,*characterBound);
            if(std::any_of(value.value.begin()+boundary,value.value.end(),[](char c){return c!=' ';}))
                throw DbError("22001","value too long for type "+target);
        }
    }
    auto result=evalCast(expression,row,*input,target);
    result.collation=column.collation;
    return result;
}

} // namespace dbms
