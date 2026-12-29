#include "prepared_query_execution.h"
#include "expression/PreparedCast.h"
#include <exception>
#include "commands/TableManage.h"
#include "catalog/CatalogService.h"
#include "catalog/catalog.h"
#include "common/Config.h"
#include "common/DbError.h"
#include "expression/ArrayDatumInput.h"
#include "expression/LogarithmFunctions.h"
#include "expression/DegreeTrigonometry.h"
#include "expression/CompoundValueOps.h"
#include "expression/RecordFieldUpdate.h"
#include "expression/ArrayUpdate.h"
#include "expression/PlannedArrayConstant.h"
#include "expression/ArrayPushType.h"
#include "network/SimpleQueryResultScope.h"
#include "expression/NamedRecordInput.h"
#include "expression/StoredRecordValue.h"
#include "expression/TimestampSessionCast.h"
#include "parser/BetweenSyntax.h"
#include "expression/expr_helper.h"
#include "expression/aggregate_type.h"
#include "parser/parser.h"
#include "utils/Session.h"
#include <algorithm>
#include <charconv>
#include <new>
#include <optional>
#include <limits>

extern dbms::Config g_config;

namespace dbms {
namespace {
std::string quoteIdentifier(const std::string& name) {
    std::string quoted = "\"";
    for (char c : name) { quoted += c; if (c == '"') quoted += c; }
    return quoted + '"';
}
// Routine registration may lower names to execution-private callback keys.
// Keep those edits in an expression copy owned by this execution, not in the
// shared prepared AST used by metadata, another execution, or ORDER identity.
ExprPtr copyExpression(const Expr* source, std::map<const Expr*, const Expr*>& sites,
                       std::map<const Expr*, const Expr*>& independentChildren,
                       bool independent = false) {
    if (!source) return {};
    ExprPtr result;
    const auto copy = [&](const ExprPtr& node) { return copyExpression(node.get(), sites, independentChildren, independent); };
    const auto window = [&](const WindowDef& source, WindowDef& target) {
        target.name = source.name; target.frameMode = source.frameMode;
        target.frameExclusion = source.frameExclusion;
        target.frameStartKind = source.frameStartKind;
        target.frameEndKind = source.frameEndKind;
        target.frameBetween = source.frameBetween;
        target.orderNullsFirst = source.orderNullsFirst;
        target.orderDirectionSpecified = source.orderDirectionSpecified;
        target.referenceName = source.referenceName;
        target.partitionComparisons = source.partitionComparisons;
        target.orderComparisons = source.orderComparisons;
        for (const auto& expr : source.partitionBy) target.partitionBy.push_back(copy(expr));
        for (const auto& expr : source.orderBy) target.orderBy.emplace_back(copy(expr.first),expr.second);
        target.frameStart = copy(source.frameStart); target.frameEnd = copy(source.frameEnd);
    };
    if (const auto* node = dynamic_cast<const LiteralExpr*>(source)) result = std::make_unique<LiteralExpr>(*node);
    else if (const auto* node = dynamic_cast<const ColumnRefExpr*>(source)) result = std::make_unique<ColumnRefExpr>(*node);
    else if (const auto* node = dynamic_cast<const ParameterExpr*>(source)) result = std::make_unique<ParameterExpr>(*node);
    else if (const auto* node = dynamic_cast<const UnaryOpExpr*>(source)) {
        auto target = std::make_unique<UnaryOpExpr>(); target->op = node->op;
        target->collationBinding = node->collationBinding;
        target->operand = copy(node->operand); result = std::move(target);
    } else if (const auto* node = dynamic_cast<const BinaryOpExpr*>(source)) {
        std::unique_ptr<BinaryOpExpr> target;
        if (node->op == "::") target = std::make_unique<PreparedCast<BinaryOpExpr>>();
        else target = std::make_unique<BinaryOpExpr>();
        target->op = node->op;
        target->networkCharacterCast = node->networkCharacterCast;
        target->compositeField = node->compositeField;
        target->arrayConcat = node->arrayConcat;
        target->comparison = node->comparison;
        target->rowComparison = node->rowComparison;
        target->rowComparisons = node->rowComparisons;
        target->left = copy(node->left); target->right = copy(node->right); result = std::move(target);
    } else if (const auto* node = dynamic_cast<const QuantifiedComparisonExpr*>(source)) {
        auto target = std::make_unique<QuantifiedComparisonExpr>();
        target->op=node->op;target->quantifier=node->quantifier;target->comparison=node->comparison;
        target->rowComparisons = node->rowComparisons;
        target->left=copy(node->left);target->right=copy(node->right);result=std::move(target);
    } else if (const auto* node = dynamic_cast<const CastExpr*>(source)) {
        std::unique_ptr<CastExpr> target;
        if (const auto* record = dynamic_cast<const NamedRecordInputCast*>(node)) {
            auto text = std::make_unique<NamedRecordInputCast>();
            text->inputPlan = record->inputPlan;
            text->arrayDeclaration = record->arrayDeclaration;
            text->convertedLiteral = record->convertedLiteral;
            target = std::move(text);
        } else if (const auto* field = dynamic_cast<const RecordFieldAssignmentCast*>(node)) {
            auto assignment = std::make_unique<RecordFieldAssignmentCast>();
            assignment->characterLimit = field->characterLimit;
            target = std::move(assignment);
        } else if (dynamic_cast<const ArraySliceInput*>(node)) {
            target = std::make_unique<ArraySliceInput>();
        } else target = std::make_unique<PreparedCast<CastExpr>>();
        target->typeName = node->typeName;
        target->implicit = node->implicit;
        target->networkCharacterCast = node->networkCharacterCast;
        target->typeMods = node->typeMods; target->operand = copy(node->operand); result = std::move(target);
    } else if (const auto* node = dynamic_cast<const CaseExpr*>(source)) {
        auto target = std::make_unique<CaseExpr>();
        target->simpleComparisonTypes = node->simpleComparisonTypes;
        target->simpleEnumComparisons = node->simpleEnumComparisons;
        target->resolvedResultType = node->resolvedResultType;
        target->commonResultMetadata = node->commonResultMetadata;
        target->switchExpr = copy(node->switchExpr); target->elseExpr = copy(node->elseExpr);
        for (const auto& arm : node->whenClauses) target->whenClauses.emplace_back(copy(arm.first),copy(arm.second));
        result = std::move(target);
    } else if (const auto* node = dynamic_cast<const FunctionCallExpr*>(source)) {
        auto target = std::make_unique<FunctionCallExpr>();
        target->schema = node->schema; target->funcName = node->funcName;
        target->sqlValue = node->sqlValue; target->sqlValuePrecision = node->sqlValuePrecision;
        target->setReturning = node->setReturning;
        target->resolvedResultType = node->resolvedResultType;
        target->commonResultMetadata = node->commonResultMetadata;
        target->identitySequenceOid = node->identitySequenceOid;
        target->distinct = node->distinct; target->orderBy = node->orderBy; target->hasOver = node->hasOver;
        for (const auto& key : node->aggregateOrderKeys)
            target->aggregateOrderKeys.push_back({copy(key.expr), key.ascending, key.nullsFirst, key.enumComparison, key.usingOperator});
        for (const auto& arg : node->args) target->args.push_back(copy(arg));
        const auto operation = SQLParser::toLower(node->funcName);
        if (node->schema.empty() && node->args.size() == 3 &&
            (operation == "between" || operation == "not between")) {
            // The second logical pair is a separate SQL occurrence. Its
            // scalar children have independent InitPlan memo cells while
            // retaining the real prepared child/column/parameter bindings.
            target->args.push_back(copyExpression(node->args[0].get(), sites, independentChildren, true));
        }
        // The binder deliberately leaves EXTRACT's unqualified grammar field
        // outside SQL value namespaces. Lower that one role in the execution
        // copy, not a qualified/stored function's ordinary value argument.
        if (node->schema.empty() && SQLParser::toLower(node->funcName) == "extract" &&
            !target->args.empty()) {
            const auto* field = dynamic_cast<const ColumnRefExpr*>(node->args.front().get());
            if (field && !field->binding && field->schema.empty() && field->table.empty()) {
                auto literal = std::make_unique<LiteralExpr>();
                literal->typeName = "text"; literal->value = "'" + field->column + "'";
                target->args.front() = std::move(literal);
            }
        }
        for (const auto& arg : node->namedArgs) target->namedArgs.push_back({arg.name,copy(arg.value)});
        target->filter = copy(node->filter); window(node->over,target->over); result = std::move(target);
    } else if (const auto* node = dynamic_cast<const ArrayExpr*>(source)) {
        auto target = std::make_unique<ArrayExpr>();
        target->elementType = node->elementType;
        target->nestedElements = node->nestedElements;
        target->typeMetadata = node->typeMetadata;
        for (const auto& arg : node->elements) target->elements.push_back(copy(arg));
        result = std::move(target);
    } else if (const auto* node = dynamic_cast<const RowExpr*>(source)) {
        std::unique_ptr<RowExpr> target;
        if (const auto* field = dynamic_cast<const RecordFieldUpdate*>(node)) {
            auto assignment = std::make_unique<RecordFieldUpdate>();
            assignment->paths = field->paths;
            target = std::move(assignment);
        } else if (const auto* array = dynamic_cast<const ArrayUpdate*>(node)) {
            auto assignment = std::make_unique<ArrayUpdate>();
            assignment->writes = array->writes;
            target = std::move(assignment);
        } else target = copyRowOrSliceShape(*node);
        target->constructor = node->constructor;
        target->fieldTypes = node->fieldTypes;
        target->typeMetadata = node->typeMetadata;
        target->resultMetadata = node->resultMetadata;
        for (const auto& arg : node->elements) target->elements.push_back(copy(arg));
        result = std::move(target);
    } else throw DbError("0A000", "prepared execution requires a structured value expression");
    result->sourceBegin = source->sourceBegin; result->sourceEnd = source->sourceEnd;
    result->preparedSubquery = source->preparedSubquery;
    if (independent && source->preparedSubquery)
        independentChildren.emplace(result.get(), source);
    sites.emplace(result.get(),source);
    return result;
}

ExprPtr withResultCollation(ExprPtr expression, ExpressionCollation collation) {
    if (collation.comparisonName.empty()) return expression;
    if (!collation.identity.empty() &&
        ExprEvaluator::explicitCollationOf(expression.get()).identity == collation.identity) return expression;
    auto collate = std::make_unique<UnaryOpExpr>();
    collate->op = "COLLATE " + quoteIdentifier(collation.comparisonName);
    collate->collationBinding = std::move(collation);
    collate->sourceBegin = expression->sourceBegin;
    collate->sourceEnd = expression->sourceEnd;
    collate->operand = std::move(expression);
    return collate;
}

ExprPtr constantExpression(const ExprValue& value, const Expr* source,
                           bool canonicalTemporal = false) {
    auto literal = std::make_unique<LiteralExpr>();
    literal->typeName = value.typeName;
    static const std::set<std::string> primitiveTypes={"unknown","boolean","smallint","integer","bigint",
        "numeric","real","double precision","text","character varying","character","bit","bit varying","pg_lsn"};
    literal->analyzedPrimitiveConstant=(canonicalTemporal || primitiveTypes.count(ExprHelper::canonicalResultTypeName(value.typeName))) &&
        !value.objectOid && value.elementOids.empty() && !value.recordFields;
    const bool analyzedPrimitive=literal->analyzedPrimitiveConstant;
    if (value.isNull) literal->value = "NULL";
    else {
        literal->value = "'";
        for (char c : value.value) { literal->value += c; if (c == '\'') literal->value += c; }
        literal->value += '\'';
    }
    ExprPtr result = std::move(literal);
    // Literal NULL itself has unknown type; retain a typed NULL datum without
    // changing the shared query's output descriptor or original expression.
    if (!analyzedPrimitive && value.isNull && value.typeName != "unknown" && !value.typeName.empty()) {
        auto cast = std::make_unique<CastExpr>();
        cast->typeName = value.typeName; cast->operand = std::move(result);
        result = std::move(cast);
    }
    // A folded datum carries its original collation identity and comparator.
    auto collation = ExprEvaluator::explicitCollationOf(source);
    if (collation.identity.empty()) {
        collation.comparisonName = value.collation;
        collation.usesSystemLocale = value.collationUsesSystemLocale;
    }
    result = withResultCollation(std::move(result), std::move(collation));
    if (source) { result->sourceBegin = source->sourceBegin; result->sourceEnd = source->sourceEnd; }
    return result;
}

// CASE has a planning boundary as well as a lazy runtime boundary. Substitute
// structural constants in its strict equality tests only after whole-query
// binding. Never infer that a nullable column/parameter is a constant NULL,
// and never execute a routine or a child query to obtain a planning value.
struct ConstantPlanningRoles {
    std::function<bool(const FunctionCallExpr*)> coalesce;
    std::function<std::string(const FunctionCallExpr*)> resultType;
    std::function<bool(const FunctionCallExpr*)> patternEscape;
    std::function<std::string(const FunctionCallExpr*)> immutableBuiltin;
    std::function<std::string(const FunctionCallExpr*)> strictStringResult;
    std::function<bool(const BinaryOpExpr*)> textConcatenation;
};

bool ownsBuiltinCoalesce(const FunctionCallExpr* call, const ExprEvaluator& evaluator,
                         StorageEngine* engine) {
    if (!call->schema.empty() || SQLParser::toLower(call->funcName) != "coalesce" ||
        !call->namedArgs.empty() || call->hasOver || call->filter || call->distinct ||
        !call->orderBy.empty() || !evaluator.hasScalarFunction(call, engine)) return false;
    FunctionCallExpr builtin;
    builtin.funcName = "coalesce";
    for (size_t i = 0; i < call->args.size(); ++i) {
        auto null = std::make_unique<LiteralExpr>();
        null->value = "NULL";
        builtin.args.push_back(std::move(null));
    }
    return evaluator.scalarFunctionIdentity(call, engine) ==
        evaluator.scalarFunctionIdentity(&builtin, engine);
}

// Catalog-defined input can run domain checks. Its value must be produced
// when the expression is reached, even when the operand is a literal.
bool runtimeCastInput(const std::string& spelling) {
    const auto declaration = ExprHelper::declaredTypeInput(spelling);
    return declaration == "record" || (!declaration.empty() && declaration.front() == '"' &&
        declaration.find("\".\"") != std::string::npos);
}

// Like timestamp input, interval_in is STABLE. A typed string requires
// its conversion at execution. UNKNOWN input belongs to literal analysis.
bool temporalCastUsesSessionSettings(std::string_view source, std::string_view target) {
    if (target == "interval" && (source == "text" || source == "character varying" ||
        source == "character" || source == "name")) return true;
    return timestampCastUsesSessionSettings(source, target);
}

std::optional<ExprValue> simplifyCaseConstants(ExprPtr& expression,
    const ExprEvaluator& evaluator, const ConstantPlanningRoles* roles = nullptr) {
    if (!expression || expression->preparedSubquery) return std::nullopt;
    if (const auto* literal = dynamic_cast<const LiteralExpr*>(expression.get())) {
        if (literal->value == "*") return std::nullopt;
        return evaluator.eval(literal, RowContext{});
    }
    if (auto* conditional = dynamic_cast<CaseExpr*>(expression.get())) {
        const auto collation = ExprEvaluator::explicitCollationOf(conditional);
        const auto switchValue = simplifyCaseConstants(conditional->switchExpr, evaluator, roles);
        std::vector<std::pair<ExprPtr,ExprPtr>> remaining;
        std::vector<std::pair<std::string,std::string>> comparisons;
        std::vector<std::optional<QueryComparisonBinding>> enumComparisons;
        std::vector<PredicateCollationBinding> predicateCollations;
        bool definiteMatch = false;
        for (size_t i=0; i<conditional->whenClauses.size(); ++i) {
            auto& arm = conditional->whenClauses[i];
            // Fold pure condition subexpressions before applying strict NULL:
            // NULL = (1/0) still reports the planner's division-by-zero error.
            const auto conditionValue = simplifyCaseConstants(arm.first, evaluator, roles);
            std::optional<bool> matches;
            if (conditional->switchExpr) {
                if ((switchValue && switchValue->isNull) ||
                    (conditionValue && conditionValue->isNull)) matches = false;
                else if (switchValue && conditionValue &&
                         conditional->simpleComparisonTypes.size()==conditional->whenClauses.size() &&
                         !timestampComparisonUsesSessionSettings(switchValue->typeName, conditionValue->typeName)) {
                    CaseExpr comparison;
                    comparison.switchExpr = constantExpression(*switchValue, nullptr);
                    comparison.simpleComparisonTypes.push_back(conditional->simpleComparisonTypes[i]);
                    if(!conditional->simpleEnumComparisons.empty())
                        comparison.simpleEnumComparisons.push_back(conditional->simpleEnumComparisons.at(i));
                    if (!conditional->simplePredicateCollations.empty())
                        comparison.simplePredicateCollations.push_back(conditional->simplePredicateCollations.at(i));
                    auto yes = std::make_unique<LiteralExpr>(); yes->value = "true";
                    auto no = std::make_unique<LiteralExpr>(); no->value = "false";
                    comparison.whenClauses.emplace_back(constantExpression(*conditionValue,nullptr),std::move(yes));
                    comparison.elseExpr = std::move(no);
                    matches = evaluator.eval(&comparison,RowContext{}).asBool();
                }
            } else if (conditionValue) matches = !conditionValue->isNull && conditionValue->asBool();
            if (matches && !*matches) continue; // Do not plan the discarded THEN.
            simplifyCaseConstants(arm.second,evaluator,roles);
            if (matches && *matches) {
                conditional->elseExpr = std::move(arm.second);
                definiteMatch = true;
                break; // Later WHENs and the original ELSE are unreachable.
            }
            remaining.emplace_back(std::move(arm.first),std::move(arm.second));
            if (!conditional->simpleComparisonTypes.empty())
                comparisons.push_back(conditional->simpleComparisonTypes.at(i));
            if (!conditional->simpleEnumComparisons.empty())
                enumComparisons.push_back(conditional->simpleEnumComparisons.at(i));
            if (!conditional->simplePredicateCollations.empty())
                predicateCollations.push_back(conditional->simplePredicateCollations.at(i));
        }
        if (!definiteMatch) simplifyCaseConstants(conditional->elseExpr,evaluator,roles);
        conditional->whenClauses = std::move(remaining);
        conditional->simpleComparisonTypes = std::move(comparisons);
        conditional->simpleEnumComparisons = std::move(enumComparisons);
        conditional->simplePredicateCollations = std::move(predicateCollations);
        if (conditional->whenClauses.empty()) {
            // The surviving arm can carry the base type of a catalog declaration.
            // Keep the bound CASE to return the common type, including for NULL.
            if (conditional->commonResultMetadata && conditional->commonResultMetadata->kind == DatumKind::Scalar)
                return std::nullopt;
            auto fallback = std::move(conditional->elseExpr);
            if (!fallback) fallback = constantExpression(ExprValue("unknown","",true),conditional);
            expression = withResultCollation(std::move(fallback), collation);
            return simplifyCaseConstants(expression,evaluator,roles);
        }
        expression = withResultCollation(std::move(expression), collation);
        return std::nullopt;
    }
    bool constant = false;
    if (auto* unary = dynamic_cast<UnaryOpExpr*>(expression.get()))
        constant = simplifyCaseConstants(unary->operand,evaluator,roles).has_value();
    else if (auto* cast = dynamic_cast<CastExpr*>(expression.get())) {
        constant = simplifyCaseConstants(cast->operand,evaluator,roles).has_value();
        // record_in is STABLE, not IMMUTABLE. UNKNOWN input was checked by
        // binding; typed string I/O must wait for a reached runtime value.
        if (dynamic_cast<const NamedRecordInputCast*>(cast) || runtimeCastInput(cast->typeName)) return std::nullopt;
        if (constant && temporalCastUsesSessionSettings(ExprHelper::canonicalResultTypeName(
                ExprHelper::inferParsedInputType(cast->operand.get())),
                ExprHelper::canonicalResultTypeName(cast->typeName))) return std::nullopt;
    }
    else if (auto* binary = dynamic_cast<BinaryOpExpr*>(expression.get())) {
        const auto op = SQLParser::toLower(binary->op);
        if (binary->rowComparison) {
            auto* left = dynamic_cast<RowExpr*>(binary->left.get());
            auto* right = dynamic_cast<RowExpr*>(binary->right.get());
            if (!left || !right || !left->constructor)
                throw DbError("XX000","row comparison has no constructor owner");
            std::vector<std::optional<ExprValue>> first;
            for (auto& field : left->elements)
                first.push_back(simplifyCaseConstants(field,evaluator,roles));
            const auto pair = [&](RowExpr& peer,
                                  const std::vector<QueryComparisonBinding>& bindings) {
                std::vector<std::optional<ExprValue>> second;
                for (auto& field : peer.elements)
                    second.push_back(simplifyCaseConstants(field,evaluator,roles));
                bool all = true;
                bool falseEquality = false;
                for (size_t i = 0; i < first.size(); ++i) {
                    all = all && first[i].has_value() && second[i].has_value();
                    if (!first[i] || !second[i]) continue;
                    auto binding = bindings.at(i); binding.op = "=";
                    if (timestampComparisonUsesSessionSettings(binding.leftType, binding.rightType)) {
                        all = false;
                        continue;
                    }
                    const auto equal = evaluator.comparePrepared(binding,*first[i],*second[i]);
                    if (!equal.isNull && !equal.asBool()) falseEquality = true;
                }
                return std::pair<bool,bool>{all,falseEquality};
            };
            if (op == "in" || op == "not in") {
                std::vector<ExprPtr> peers;
                std::vector<std::vector<QueryComparisonBinding>> signatures;
                for (size_t i = 0; i < right->elements.size(); ++i) {
                    auto* peer = dynamic_cast<RowExpr*>(right->elements[i].get());
                    if (!peer || !peer->constructor)
                        throw DbError("XX000","row IN lost a constructor member");
                    const auto constants = pair(*peer,binary->rowComparisons.at(i));
                    // SQL row equality is a conjunction. A genuine constant
                    // false field makes this entire peer unreachable without
                    // invoking any volatile field on either side.
                    if (constants.second) continue;
                    peers.push_back(std::move(right->elements[i]));
                    signatures.push_back(binary->rowComparisons[i]);
                }
                right->elements = std::move(peers);
                binary->rowComparisons = std::move(signatures);
                if (right->elements.empty()) {
                    const ExprValue result("boolean",op == "in" ? "f" : "t");
                    expression = constantExpression(result,expression.get()); return result;
                }
                return std::nullopt;
            }
            const auto constants = pair(*right,binary->rowComparisons.at(0));
            if ((op == "=" || op == "<>" || op == "!=") && constants.second) {
                const ExprValue result("boolean",op == "=" ? "f" : "t");
                expression = constantExpression(result,expression.get()); return result;
            }
            if (!constants.first) return std::nullopt;
            const auto result = evaluator.eval(binary,RowContext{});
            expression = constantExpression(result,expression.get()); return result;
        }
        if(op=="[]" && dynamic_cast<BinaryOpExpr*>(binary->left.get()) &&
           static_cast<BinaryOpExpr*>(binary->left.get())->op=="[]") {
            // Scalar multidimensional fetch owns the whole postfix chain.
            // Folding its inner single-index fetch independently would
            // replace a valid N-index operation by an intermediate NULL.
            ExprPtr* receiver=&binary->left;
            std::vector<ExprPtr*> indexes{&binary->right};
            while(auto* index=dynamic_cast<BinaryOpExpr*>(receiver->get())) {
                if(index->op!="[]")break;
                indexes.push_back(&index->right);receiver=&index->left;
            }
            constant=simplifyCaseConstants(*receiver,evaluator,roles).has_value();
            for(auto index=indexes.rbegin();index!=indexes.rend();++index)
                constant=simplifyCaseConstants(**index,evaluator,roles).has_value() && constant;
            if(!constant)return std::nullopt;
            const auto value=evaluator.eval(expression.get(),RowContext{});
            expression=constantExpression(value,expression.get());return value;
        }
        const auto left = simplifyCaseConstants(binary->left,evaluator,roles);
        if (binary->op == "::") {
            const auto* target = dynamic_cast<const LiteralExpr*>(binary->right.get());
            if (target && (runtimeCastInput(target->value) || (left && temporalCastUsesSessionSettings(
                    ExprHelper::canonicalResultTypeName(ExprHelper::inferParsedInputType(binary->left.get())),
                    ExprHelper::canonicalResultTypeName(target->value))))) return std::nullopt;
        }
        // Match boolean constant demand rather than folding a dead right arm.
        if (left && !left->isNull &&
            ((op=="and" && !left->asBool()) || (op=="or" && left->asBool()))) {
            const ExprValue result("boolean",op=="or"?"t":"f",false);
            expression = constantExpression(result,expression.get()); return result;
        }
        const auto right = binary->op=="::" ? std::optional<ExprValue>(ExprValue{})
            : simplifyCaseConstants(binary->right,evaluator,roles);
        // After walking the left operand (including its constant errors),
        // a decisive right constant can discard any remaining runtime call.
        // NULL is never decisive under SQL three-valued logic.
        if (right && !right->isNull &&
            ((op == "and" && !right->asBool()) || (op == "or" && right->asBool()))) {
            const ExprValue result("boolean", op == "or" ? "t" : "f");
            expression = constantExpression(result, binary);
            return result;
        }
        if (roles && roles->textConcatenation && op == "||" &&
            ((left && left->isNull) || (right && right->isNull)) &&
            roles->textConcatenation(binary)) {
            ExprValue result("text", "", true);
            const auto collation = ExprEvaluator::explicitCollationOf(binary);
            result.collation = collation.comparisonName;
            result.collationUsesSystemLocale = collation.usesSystemLocale;
            expression = constantExpression(result, binary);
            return result;
        }
        constant = left.has_value() && right.has_value();
        if (constant && isTimestampComparisonOperator(op) &&
            timestampComparisonUsesSessionSettings(ExprHelper::inferParsedInputType(binary->left.get()),
                                                    ExprHelper::inferParsedInputType(binary->right.get())))
            return std::nullopt;
    } else if (auto* quantified=dynamic_cast<QuantifiedComparisonExpr*>(expression.get())) {
        simplifyCaseConstants(quantified->left,evaluator,roles);
        // A prepared SQL child has its own planning boundary, never execute
        // or fold its result as an outer expression's constant datum.
        simplifyCaseConstants(quantified->right,evaluator,roles);
        return std::nullopt;
    } else if (auto* call = dynamic_cast<FunctionCallExpr*>(expression.get())) {
        if (const auto range = betweenSyntax(*call);
            range && (call->args.size() == 3 || call->args.size() == 4)) {
            const bool negate = range->negated;
            const auto pair = [&](bool lower, size_t bound) -> std::optional<ExprValue> {
                auto& left = call->args[!lower && call->args.size() == 4 ? 3 : 0];
                auto& right = call->args[bound];
                const auto leftType = ExprHelper::inferParsedInputType(left.get());
                const auto rightType = ExprHelper::inferParsedInputType(right.get());
                auto a = simplifyCaseConstants(left, evaluator, roles);
                auto b = simplifyCaseConstants(right, evaluator, roles);
                // Fold pure peers before strict NULL. Runtime routines and
                // children are never called to discover a constant datum.
                if ((a && a->isNull) || (b && b->isNull)) return ExprValue("boolean", "", true);
                if (!a || !b) return std::nullopt;
                if (timestampComparisonUsesSessionSettings(leftType, rightType)) return std::nullopt;
                if (leftType == "unknown") a->typeName = "unknown";
                if (rightType == "unknown") b->typeName = "unknown";
                const auto op = lower ? (negate ? "<" : ">=") : (negate ? ">" : "<=");
                const auto bit = [](const std::string& input) {
                    const auto type = ExprHelper::canonicalResultTypeName(input);
                    return type == "bit" || type == "bit varying";
                };
                if (bit(a->typeName) || bit(b->typeName))
                    return evaluator.comparePrepared(ExprEvaluator::resolveComparison(op, a->typeName, b->typeName), *a, *b);
                BinaryOpExpr comparison; comparison.op = op;
                comparison.left = constantExpression(*a, nullptr);
                comparison.right = constantExpression(*b, nullptr);
                return evaluator.eval(&comparison, RowContext{});
            };
            const auto checkRange = [&](size_t first, size_t second) -> std::optional<ExprValue> {
                auto lower = pair(true, first);
                if (lower && !lower->isNull && lower->asBool() == negate) return lower;
                auto upper = pair(false, second);
                if (range->explicitMode && upper && !upper->isNull && upper->asBool() == negate) return upper;
                if (!lower || !upper) return std::nullopt;
                if (!upper->isNull && upper->asBool() == negate) return upper;
                if (lower->isNull || upper->isNull) return ExprValue("boolean", "", true);
                return ExprValue("boolean", negate ? "f" : "t", false);
            };
            auto result = checkRange(1, 2);
            if (range->symmetric && (!result || result->isNull || result->asBool() == negate)) {
                auto reverse = checkRange(2, 1);
                if (!result || !reverse) return std::nullopt;
                if (!reverse->isNull && reverse->asBool() != negate) result = std::move(reverse);
                else if (result->isNull || reverse->isNull) result = ExprValue("boolean", "", true);
            }
            if (result) expression = constantExpression(*result, expression.get());
            return result;
        }
        if (roles && roles->patternEscape && roles->patternEscape(call)) {
            std::vector<std::optional<ExprValue>> inputs;
            for (auto& argument : call->args)
                inputs.push_back(simplifyCaseConstants(argument,evaluator,roles));
            // The parser's strict normalizer consumes pattern/escape before
            // the outer strict match consumes lhs. Never run a query or a
            // routine to discover whether one of these inputs is NULL.
            if ((inputs[1] && inputs[1]->isNull) ||
                (inputs[2] && inputs[2]->isNull)) {
                const ExprValue result("boolean","",true);
                expression=constantExpression(result,expression.get());return result;
            }
            if (inputs[1] && inputs[2])
                ExprEvaluator::validatePatternEscapeInput(*inputs[2]);
            if (inputs[0] && inputs[0]->isNull) {
                const ExprValue result("boolean","",true);
                expression=constantExpression(result,expression.get());return result;
            }
            if (inputs[0] && inputs[1] && inputs[2]) {
                const auto result=evaluator.eval(call,RowContext{});
                expression=constantExpression(result,expression.get());return result;
            }
            return std::nullopt;
        }
        // COALESCE is a SQL demand construct, not a user routine. Resolve
        // its real builtin identity before applying this rule; a quoted or
        // qualified stored function must retain ordinary argument demand.
        if (roles && roles->coalesce(call)) {
            const auto type = call->commonResultMetadata ? call->resolvedResultType : roles->resultType(call);
            const auto collation = ExprEvaluator::explicitCollationOf(call);
            bool knownPrefix = true;
            for (size_t i = 0; i < call->args.size(); ++i) {
                const auto value = simplifyCaseConstants(call->args[i],evaluator,roles);
                if (!value) knownPrefix = false;
                if (!value || value->isNull) continue;
                if (knownPrefix) {
                    auto datum = *value;
                    if (ExprHelper::canonicalResultTypeName(datum.typeName) != type) {
                        CastExpr conversion; conversion.typeName = type; conversion.implicit = true;
                        conversion.operand = constantExpression(datum,nullptr);
                        datum = evaluator.eval(&conversion,RowContext{});
                    }
                    if (!collation.identity.empty()) {
                        datum.collation = collation.comparisonName;
                        datum.collationUsesSystemLocale = collation.usesSystemLocale;
                    }
                    expression = constantExpression(datum,expression.get());
                    return datum;
                }
                call->args.resize(i + 1); // later arguments are unreachable
                // Retain the full expression's type even after demand pruning.
                for (auto& argument : call->args) {
                    auto cast = std::make_unique<CastExpr>(); cast->typeName = type; cast->implicit = true;
                    cast->operand = std::move(argument); argument = std::move(cast);
                }
                expression = withResultCollation(std::move(expression), collation);
                return std::nullopt;
            }
            if (knownPrefix) {
                ExprValue result(type,"",true);
                result.collation = collation.comparisonName;
                result.collationUsesSystemLocale = collation.usesSystemLocale;
                expression = constantExpression(result,expression.get()); return result;
            }
            return std::nullopt;
        }
        // Only a positively resolved builtin may consume structural constant
        // datums here. A user routine (even IMMUTABLE), row, parameter or SQL
        // child is never executed to discover a planning value.
        std::vector<ExprValue> constants;
        bool allConstant=call->namedArgs.empty();
        for (auto& arg : call->args) {
            const auto value=simplifyCaseConstants(arg,evaluator,roles);
            if(value)constants.push_back(*value);else allConstant=false;
        }
        for (auto& arg : call->namedArgs) simplifyCaseConstants(arg.value,evaluator,roles);
        for (auto& key : call->aggregateOrderKeys) simplifyCaseConstants(key.expr,evaluator,roles);
        if (roles && roles->strictStringResult && std::any_of(constants.begin(), constants.end(),
                [](const ExprValue& value) { return value.isNull; })) {
            const auto type = roles->strictStringResult(call);
            if (!type.empty()) {
                ExprValue result(type, "", true);
                const auto collation = ExprEvaluator::explicitCollationOf(call);
                result.collation = collation.comparisonName;
                result.collationUsesSystemLocale = collation.usesSystemLocale;
                expression = constantExpression(result, call);
                return result;
            }
        }
        const auto builtin=allConstant && roles && roles->immutableBuiltin
            ?roles->immutableBuiltin(call):std::string{};
        if(!builtin.empty()) {
            FunctionCallExpr operation;operation.funcName=builtin;operation.schema="pg_catalog";
            // Keep the overload's selected declarations. FACTORIAL takes
            // BIGINT, and DATE_BIN has an INTERVAL before its two timestamps.
            const bool dateTrunc = builtin == "date_trunc";
            const auto target=builtin=="factorial" ? std::string{"bigint"} :
                (builtin=="abs" || builtin=="gcd" || builtin=="lcm" ||
                 isLogarithmScalarName(builtin) || builtin=="sqrt" || isDegreeTrigScalarName(builtin) || builtin=="date_bin" || dateTrunc)
                    ?roles->resultType(call):std::string{};
            for(size_t i=0;i<constants.size();++i) {
                auto value=constants[i];
                // A SQL UNKNOWN string remains UNKNOWN while resolving a
                // polymorphic call. The literal evaluator's VARCHAR datum
                // must not become a new, incompatible input declaration.
                if((builtin=="array_position" || builtin=="array_positions") &&
                   ExprHelper::inferParsedInputType(call->args[i].get())=="unknown")
                    value.typeName="unknown";
                auto argument=constantExpression(value,nullptr);
                // These concrete numeric overloads have identical input/output
                // declarations. UNKNOWN SQL strings keep their selected domain,
                // not the literal evaluator's temporary VARCHAR datum.
                // FACTORIAL differs: its input is BIGINT, not its NUMERIC
                // result. Keep the declaration selected before folding.
                const auto argumentTarget = dateTrunc && i != 1 ? "text" :
                    builtin=="date_bin" && i==0 ? "interval" : target;
                if(!argumentTarget.empty() && ExprHelper::canonicalResultTypeName(value.typeName)!=argumentTarget) {
                    auto cast=std::make_unique<CastExpr>();cast->typeName=argumentTarget;cast->implicit=true;
                    cast->operand=std::move(argument);argument=std::move(cast);
                }
                operation.args.push_back(std::move(argument));
            }
            const auto value=evaluator.eval(&operation,RowContext{});
            expression=constantExpression(value,expression.get(),dateTrunc);return value;
        }
        return std::nullopt;
    } else if (auto* array = dynamic_cast<ArrayExpr*>(expression.get())) {
        for (auto& element : array->elements) simplifyCaseConstants(element,evaluator,roles);
        return std::nullopt;
    } else if (auto* row = dynamic_cast<RowExpr*>(expression.get())) {
        for (auto& element : row->elements) simplifyCaseConstants(element,evaluator,roles);
        return std::nullopt;
    }
    if (!constant) return std::nullopt;
    const auto value = evaluator.eval(expression.get(),RowContext{});
    expression = constantExpression(value,expression.get());
    return value;
}

// Do not introduce constant-fold timing changes in unrelated expressions.
void planCaseConstants(ExprPtr& expression, const ExprEvaluator& evaluator) {
    if (!expression || expression->preparedSubquery) return;
    if (dynamic_cast<CaseExpr*>(expression.get())) { simplifyCaseConstants(expression,evaluator); return; }
    if (auto* unary=dynamic_cast<UnaryOpExpr*>(expression.get())) planCaseConstants(unary->operand,evaluator);
    else if (auto* cast=dynamic_cast<CastExpr*>(expression.get())) planCaseConstants(cast->operand,evaluator);
    else if (auto* binary=dynamic_cast<BinaryOpExpr*>(expression.get())) {
        planCaseConstants(binary->left,evaluator);
        if(binary->op!="::")planCaseConstants(binary->right,evaluator);
    } else if(auto* quantified=dynamic_cast<QuantifiedComparisonExpr*>(expression.get())) {
        planCaseConstants(quantified->left,evaluator);
        planCaseConstants(quantified->right,evaluator);
    } else if (auto* call=dynamic_cast<FunctionCallExpr*>(expression.get())) {
        for(auto& arg:call->args)planCaseConstants(arg,evaluator);
        for(auto& arg:call->namedArgs)planCaseConstants(arg.value,evaluator);
        for(auto& key:call->aggregateOrderKeys)planCaseConstants(key.expr,evaluator);
    } else if(auto* array=dynamic_cast<ArrayExpr*>(expression.get())) {
        for(auto& element:array->elements)planCaseConstants(element,evaluator);
    } else if(auto* row=dynamic_cast<RowExpr*>(expression.get())) {
        for(auto& element:row->elements)planCaseConstants(element,evaluator);
    }
}

// Value roles only; no statement/range crossing and no :: type-label role.
void visitStructuredValue(const Expr* expression,
    const std::function<void(const Expr*)>& visitor) {
    if (!expression) return;
    visitor(expression);
    if (expression->preparedSubquery) return;
    const auto value = [&](const ExprPtr& child) { visitStructuredValue(child.get(), visitor); };
    if (const auto* node = dynamic_cast<const UnaryOpExpr*>(expression)) value(node->operand);
    else if (const auto* node = dynamic_cast<const CastExpr*>(expression)) value(node->operand);
    else if (const auto* node = dynamic_cast<const BinaryOpExpr*>(expression)) {
        value(node->left); if (node->op != "::") value(node->right);
    } else if (const auto* node = dynamic_cast<const QuantifiedComparisonExpr*>(expression)) {
        value(node->left); value(node->right);
    } else if (const auto* node = dynamic_cast<const CaseExpr*>(expression)) {
        value(node->switchExpr); value(node->elseExpr);
        for (const auto& arm : node->whenClauses) { value(arm.first); value(arm.second); }
    } else if (const auto* node = dynamic_cast<const FunctionCallExpr*>(expression)) {
        for (const auto& arg : node->args) value(arg);
        for (const auto& arg : node->namedArgs) value(arg.value);
        for (const auto& key : node->aggregateOrderKeys) value(key.expr);
        value(node->filter);
        for (const auto& arg : node->over.partitionBy) value(arg);
        for (const auto& arg : node->over.orderBy) value(arg.first);
        value(node->over.frameStart); value(node->over.frameEnd);
    } else if (const auto* node = dynamic_cast<const ArrayExpr*>(expression)) {
        for (const auto& arg : node->elements) value(arg);
    } else if (const auto* node = dynamic_cast<const RowExpr*>(expression)) {
        for (const auto& arg : node->elements) value(arg);
    }
}
}

PreparedQueryExecution::PreparedQueryExecution(std::shared_ptr<PreparedQuery> query,
    StorageEngine* engine, std::string database)
    : query_(std::move(query)), engine_(engine), database_(std::move(database)) {
    if (!query_ || !query_->ast || !engine_)
        throw DbError("XX000", "prepared execution requires an owned query and engine");
    indexStatement(query_->ast.get(), nullptr);
    // Verify every retained column against its actual owner/ancestor. Unique
    // ordinal numbers are not permission to bind a sibling's SQL namespace.
    for (const auto& entry : owners_) {
        const auto* column = dynamic_cast<const ColumnRefExpr*>(entry.first);
        if (!column || !column->binding) continue;
        const auto& binding = *column->binding;
        const auto& range = sourceRange(binding.sourceOrdinal);
        if (!isAncestor(range.owner, entry.second) ||
            (range.owner == entry.second) != (binding.scopeDepth == 0) ||
            binding.columnOrdinal >= range.columns.size() ||
            binding.mergedUsing != range.mergedUsing ||
            ExprHelper::canonicalResultTypeName(binding.declaredType) !=
                ExprHelper::canonicalResultTypeName(range.columns[binding.columnOrdinal].type))
            throw DbError("XX000", "prepared column binding does not belong to its SQL scope");
    }
    for (const auto& projection : query_->projectionBindings) {
        if (!parents_.count(projection.first))
            throw DbError("XX000", "projection metadata has no genuine prepared owner");
        for (const auto& output : projection.second) {
            const auto owner = owners_.find(output.expression);
            if (owner == owners_.end() || owner->second != projection.first)
                throw DbError("XX000", "projection metadata has no original expression site");
            if (!output.column) continue;
            const auto& binding = *output.column;
            const auto& source = sourceRange(binding.sourceOrdinal);
            if (!isAncestor(source.owner,projection.first) ||
                (source.owner==projection.first)!=(binding.scopeDepth==0) ||
                binding.columnOrdinal>=source.columns.size() || binding.mergedUsing!=source.mergedUsing ||
                ExprHelper::canonicalResultTypeName(binding.declaredType)!=
                    ExprHelper::canonicalResultTypeName(source.columns[binding.columnOrdinal].type))
                throw DbError("XX000", "projection metadata does not belong to its SQL source occurrence");
        }
    }
    std::set<size_t> namespaceRanges;
    for (const auto& range : query_->sourceRanges) {
        if (range.relationSchema == "pg_catalog" && range.relationName == "pg_namespace" &&
            !range.mergedUsing && !range.cteStatement && !range.viewQuery && !range.columns.empty() &&
            range.columns[0].name == "oid" && range.columns[0].typeOid == 26)
            namespaceRanges.insert(range.ordinal);
    }
    if (!namespaceRanges.empty()) {
        // Resolve direct catalog OIDs against one checked lookup index. Older
        // catalogs can contain duplicate OIDs, so the physical source row's
        // name is not necessarily the result of a lookup by that OID.
        evaluator_.setNamespaceColumnReader(
            [ranges = std::move(namespaceRanges), revision = CatalogManager::namespaceRevision(),
             engine = engine_, database = database_, index = std::optional<CatalogManager::NamespaceIdentityNames>{}]
            (const Expr* argument, const RowContext& context) mutable -> std::optional<std::string_view> {
                const auto* column = dynamic_cast<const ColumnRefExpr*>(argument);
                if (!column || column->preparedSubquery || column->generatedBaseDeclaration ||
                    !column->binding || column->binding->columnOrdinal != 0 || column->binding->typeOid != 26 ||
                    !ranges.count(column->binding->sourceOrdinal) ||
                    revision != CatalogManager::namespaceRevision()) return std::nullopt;
                const auto* value = context.findBoundColumn(column->binding->sourceOrdinal, 0);
                if (!value || value->isNull || value->typeName != "oid") return std::nullopt;
                Oid oid = 0;
                if (value->objectOid) {
                    oid = *value->objectOid;
                } else {
                    const char* end = value->value.data() + value->value.size();
                    const auto parsed = std::from_chars(value->value.data(), end, oid);
                    if (parsed.ec != std::errc{} || parsed.ptr != end) return std::nullopt;
                }
                if (!index) {
                    index = engine->catalogService().namespaceIdentityNames(database);
                    if (revision != CatalogManager::namespaceRevision()) return std::nullopt;
                }
                const auto name = index->find(oid);
                return name == index->end() ? std::string_view{} : std::string_view(name->second);
            });
    }
    // Classify correlation structurally from range owners. An internally
    // correlated grandchild does not make its containing initplan correlated
    // with this query's caller.
    for (const auto& entry : owners_) {
        const Expr* expression = entry.first;
        if (!expression->preparedSubquery) continue;
        Child child;
        if (expression->sourceBegin == std::string::npos ||
            expression->sourceEnd > query_->source.size())
            throw DbError("XX000", "prepared child has no original source span");
        const size_t open = query_->source.find('(', expression->sourceBegin);
        const size_t close = query_->source.rfind(')', expression->sourceEnd - 1);
        if (open == std::string::npos || close == std::string::npos ||
            open >= close || close >= expression->sourceEnd)
            throw DbError("XX000", "prepared child has an invalid original source span");
        child.begin = open + 1; child.end = close;
        const Stmt* root = expression->preparedSubquery.get();
        for (const auto& owned : owners_) {
            if (const auto* parameter = dynamic_cast<const ParameterExpr*>(owned.first);
                parameter && isAncestor(root, owned.second) &&
                parameter->origin != ParameterOrigin::StatementInput)
                child.runtimeParameters = true;
            const auto* column = dynamic_cast<const ColumnRefExpr*>(owned.first);
            if (!column || !column->binding || !isAncestor(root, owned.second)) continue;
            const auto& range = sourceRange(column->binding->sourceOrdinal);
            if (isAncestor(root, range.owner)) continue;
            if (!isAncestor(range.owner, entry.second))
                throw DbError("XX000", "prepared child has a non-ancestor correlation");
            if (column->sourceBegin < child.begin || column->sourceEnd > child.end ||
                column->sourceBegin >= column->sourceEnd)
                throw DbError("XX000", "prepared correlation has no child source span");
            child.correlations.push_back(column);
        }
        // Replacing a bare projected outer column must not change its output
        // name into CAST. Labels remain canonical quoted identifiers.
        for (const auto& owned : parents_) {
            if (!isAncestor(root, owned.first)) continue;
            const auto* select = dynamic_cast<const SelectStmt*>(owned.first);
            if (!select) continue;
            for (const auto& item : select->selectList) {
                const auto* column = dynamic_cast<const ColumnRefExpr*>(item.expr.get());
                if (!column || !item.alias.empty() ||
                    std::find(child.correlations.begin(), child.correlations.end(), column) == child.correlations.end()) continue;
                if (item.sourceExpressionEnd == std::string::npos ||
                    item.sourceExpressionEnd < child.begin || item.sourceExpressionEnd > child.end)
                    throw DbError("XX000", "correlated projection has no source label position");
                child.aliases.emplace_back(item.sourceExpressionEnd, quoteIdentifier(column->column));
            }
        }
        children_.emplace(expression, std::move(child));
    }
    evaluator_.setCurrentDB(database_);
    evaluator_.setProjectedReferenceResolver([this](const Expr* reference) {
        const auto found = originalSites_.find(reference);
        return found == originalSites_.end() ? reference : found->second;
    });
    evaluator_.setScalarSubqueryExecutor([this](const Expr* expression, const RowContext& row) {
        const auto found = originalSites_.find(expression);
        if (found == originalSites_.end()) throw DbError("XX000", "compiled child has no prepared site");
        return executeChild(found->second, row);
    });
    evaluator_.setQuantifiedExecutor([this](const QuantifiedComparisonExpr* expression,const RowContext& row) {
        return executeQuantified(expression,row);
    });
}

bool PreparedQueryExecution::isAncestor(const Stmt* ancestor, const Stmt* descendant) const {
    if (!ancestor || !descendant) return false;
    for (const Stmt* current = descendant; current;) {
        if (current == ancestor) return true;
        const auto parent = parents_.find(current);
        if (parent == parents_.end()) return false;
        current = parent->second;
    }
    return false;
}

const PreparedQuery::SourceRange& PreparedQueryExecution::sourceRange(size_t ordinal) const {
    const auto found = std::find_if(query_->sourceRanges.begin(), query_->sourceRanges.end(),
        [&](const PreparedQuery::SourceRange& source) { return source.ordinal == ordinal; });
    if (found == query_->sourceRanges.end() || !parents_.count(found->owner))
        throw DbError("XX000", "prepared source occurrence has no statement owner");
    return *found;
}

const std::vector<const ColumnRefExpr*>& PreparedQueryExecution::childCorrelations(const Expr* child) const {
    const auto found = children_.find(child);
    if (found == children_.end())
        throw DbError("XX000", "query child lost its prepared correlation descriptor");
    return found->second.correlations;
}

RowContext PreparedQueryExecution::context() const {
    RowContext row; row.setParameters(query_->parameters); return row;
}

RowContext PreparedQueryExecution::context(const RowContext& caller) const {
    auto row = caller;
    auto cells = query_->parameters;
    if (caller.parameterCount()) {
        for (const auto& owned : owners_) {
            const auto* parameter = dynamic_cast<const ParameterExpr*>(owned.first);
            if (!parameter || parameter->origin == ParameterOrigin::StatementInput) continue;
            if (caller.parameterCount() != cells.size())
                throw DbError("XX000", "prepared caller has a different parameter frame width");
            if (parameter->slot >= cells.size())
                throw DbError("XX000", "runtime parameter has no owned frame slot");
            const auto& value = caller.parameter(parameter->slot);
            if (ExprHelper::canonicalResultTypeName(value.typeName) !=
                ExprHelper::canonicalResultTypeName(parameter->declaredType))
                throw DbError("XX000", "runtime parameter differs from its declared metadata type");
            cells[parameter->slot] = value;
        }
    }
    row.setParameters(std::move(cells));
    return row;
}

static bool physicalRecordSource(const PreparedQuery::SourceRange& range) {
    return !range.relationName.empty() && !range.viewQuery && !range.cteStatement &&
        !range.triggerTransition && !range.mergedUsing &&
        (!range.source || range.source->type == FromItem::Type::Table);
}

static void loadPhysicalCompoundColumn(ExprValue& cell, const QueryOutputColumn& column,
                                       const std::string& boundType) {
    const auto& type = column.typeMetadata;
    if (!type) return;
    if (type->kind == DatumKind::Array) {
        const auto& element = type->arrayElement;
        // Older catalog attributes stored element_oid + attndims. The
        // attribute factory has verified the catalog array/element pair.
        // This physical range can mark raw text without a string type guess.
        if (element && element->kind == DatumKind::Scalar && !element->enumType &&
            element->actualOid != element->codecOid && type->actualOid == type->codecOid &&
            type->actualOid == column.typeOid && !element->qualifiedScalarName.empty()) {
            // A stored array of domains was checked when written. Keep its
            // declared element identity for subsequent assignments.
            if (!compound_value_detail::decodeArrayStorageInput(cell, type))
                throw DbError("XX001", "could not decode stored array of domains");
        } else if (element && element->kind == DatumKind::Record &&
            (column.typeOid == type->actualOid || column.typeOid == element->actualOid))
            (void)compound_value_detail::decodeArrayStorageInput(cell, type);
        return;
    }
    if (type->kind != DatumKind::Record || type->actualOid != column.typeOid || type->actualOid == 2249) return;
    stored_record_detail::load(cell, type);
    cell.typeName = boundType;
}

void PreparedQueryExecution::setSourceRow(RowContext& row, size_t ordinal,
    std::vector<ExprValue> cells) const {
    const auto& source = sourceRange(ordinal);
    if (source.columns.size() != cells.size())
        throw DbError("XX000", "prepared source row width differs from its descriptor");
    auto declaration = sourceColumnTypes_.find(ordinal);
    if (declaration == sourceColumnTypes_.end()) {
        std::vector<std::string> types;
        types.reserve(source.columns.size());
        for (const auto& column : source.columns)
            types.push_back(ExprHelper::canonicalResultTypeName(column.type));
        declaration = sourceColumnTypes_.emplace(ordinal, std::move(types)).first;
    }
    row.clearAttachedSource(ordinal);
    const bool physical = physicalRecordSource(source);
    for (size_t i = 0; i < cells.size(); ++i) {
        auto& cell = cells[i];
        const auto& type = declaration->second[i];
        if (physical) loadPhysicalCompoundColumn(cell, source.columns[i], type);
        if (cell.typeName != type) {
            if (!cell.typeName.empty() && ExprHelper::canonicalResultTypeName(cell.typeName) != type)
                throw DbError("XX000", "prepared source cell type differs from its descriptor");
            cell.typeName = type;
        }
        row.setBoundColumn(ordinal, i, std::move(cell));
    }
}

GeneratedReadPtr PreparedQueryExecution::generatedSourceRead(size_t source,size_t column) const {
    if(std::none_of(query_->sourceRanges.begin(),query_->sourceRanges.end(),[&](const auto& range){return range.ordinal==source;}))return {};
    const auto& range=sourceRange(source);
    if(!range.generatedRelation || column>=range.generatedRelation->columns.size() ||
       !range.generatedRelation->columns[column])return {};
    const auto key=std::make_pair(source,column);
    if(!generatedReads_)generatedReads_=std::make_unique<std::map<std::pair<size_t,size_t>,GeneratedReadPtr>>();
    const auto found=generatedReads_->find(key);
    if(found!=generatedReads_->end())return found->second;
    auto read=bindGeneratedColumn(range.generatedRelation->columns[column],source);
    generatedReads_->emplace(key,read);return read;
}

static ExprValue nullExtendedSourceCell(const QueryOutputColumn& field) {
    ExprValue cell(field.type, "", true);
    const auto& type = field.typeMetadata;
    if (type && type->kind == DatumKind::Array && type->actualOid && type->actualOid == field.typeOid &&
        type->codecOid && type->actualOid != type->codecOid && type->arrayElement &&
        type->arrayElement->kind == DatumKind::Scalar && type->arrayElement->actualOid &&
        !type->arrayElement->enumType && mapBuiltinTypeNameToOid(field.type) == type->codecOid) {
        // An outer join supplies a NULL already of the input's actual type.
        // An exact-domain assignment may reuse this typed NULL. The storage
        // owner still applies the target column's own NOT NULL constraint.
        compound_value_detail::decodeArrayStorageInput(cell, type, {}, type->actualOid);
    }
    return cell;
}

void PreparedQueryExecution::setSourceInputs(RowContext& row,size_t source,
    std::vector<ExprValue> cells,bool present) const {
    const auto& range=sourceRange(source);
    if(!range.generatedRelation){setSourceRow(row,source,std::move(cells));return;}
    if(cells.size()!=range.columns.size() || range.generatedRelation->columns.size()!=cells.size())
        throw DbError("XX000","generated source inputs lost the real declaration width");
    row.clearAttachedSource(source);
    const bool physical = physicalRecordSource(range);
    for(size_t i=0;i<cells.size();++i) {
        if(auto read=generatedSourceRead(source,i)){row.setGeneratedBound(source,i,std::move(read),present);continue;}
        auto cell=present?std::move(cells[i]):nullExtendedSourceCell(range.columns[i]);
        const auto declared=ExprHelper::canonicalResultTypeName(range.columns[i].type);
        if (physical) loadPhysicalCompoundColumn(cell, range.columns[i], declared);
        if(!cell.typeName.empty() && ExprHelper::canonicalResultTypeName(cell.typeName)!=declared)
            throw DbError("XX000","stored generated-source input changed its actual declaration");
        cell.typeName=declared;row.setBoundColumn(source,i,std::move(cell));
    }
}
void PreparedQueryExecution::copySourceInputs(RowContext& row,size_t source,const RowContext* actual) const {
    if (const auto* input = actual ? actual->projectedSource(source) : nullptr) {
        if (input->source->outputWidth != sourceRange(source).columns.size())
            throw DbError("XX000", "copied projection differs from its source declaration");
        row.setProjectedSource(source, *input);
        return;
    }
    const auto& range=sourceRange(source);std::vector<ExprValue> cells;cells.reserve(range.columns.size());
    for(size_t i=0;i<range.columns.size();++i) {
        if(generatedSourceRead(source,i))cells.emplace_back();
        else if(actual)cells.push_back(actual->boundColumn(source,i));
        else if(range.generatedRelation)cells.emplace_back(); // the generated-source owner supplies the NULL below
        else cells.push_back(nullExtendedSourceCell(range.columns[i]));
    }
    setSourceInputs(row,source,std::move(cells),actual!=nullptr);
    if(actual)row.copyGeneratedSource(*actual,source);
}

static const QueryColumnBinding* joinKeyBinding(const PreparedQuery& query, const Expr* expression) {
    const auto* column = dynamic_cast<const ColumnRefExpr*>(expression);
    if (!column || !column->binding || column->preparedSubquery || column->binding->scopeDepth)
        return nullptr;
    const auto& bind = *column->binding;
    const auto& range = query.sourceRanges.at(bind.sourceOrdinal);
    if (range.ordinal != bind.sourceOrdinal || range.columns.at(bind.columnOrdinal).generated ||
        (range.generatedRelation && range.generatedRelation->columns.at(bind.columnOrdinal))) return nullptr;
    return &bind;
}

std::shared_ptr<PreparedJoinKeyFilter> PreparedJoinKeyFilter::prepareArrayUsing(const PreparedQuery& query,
    const std::vector<ExprPtr>& comparisons) {
    if (comparisons.empty()) return {};
    std::vector<Key> keys;
    keys.reserve(comparisons.size());
    for (const auto& expression : comparisons) {
        const auto* equality = dynamic_cast<const BinaryOpExpr*>(expression.get());
        if (!equality || equality->op != "=" || equality->comparison) return {};
        const auto* left = joinKeyBinding(query, equality->left.get());
        const auto* right = joinKeyBinding(query, equality->right.get());
        if (!left || !right) return {};
        const auto& a = query.sourceRanges[left->sourceOrdinal].columns[left->columnOrdinal];
        const auto& b = query.sourceRanges[right->sourceOrdinal].columns[right->columnOrdinal];
        const auto& type = a.typeMetadata;
        if (!type || !b.typeMetadata || b.typeMetadata->codecOid != type->codecOid) return {};
        Key key{{left->sourceOrdinal,left->columnOrdinal}, {right->sourceOrdinal,right->columnOrdinal},
                "", "", type->codecOid, 0};
        switch (type->codecOid) {
        case 1005: key.type = "smallint[]"; key.elementType = "smallint"; key.bits = 16; break;
        case 1007: key.type = "integer[]"; key.elementType = "integer"; key.bits = 32; break;
        case 1016: key.type = "bigint[]"; key.elementType = "bigint"; key.bits = 64; break;
        default: return {};
        }
        if (a.type != key.type || b.type != key.type) return {};
        keys.push_back(key);
    }
    return std::shared_ptr<PreparedJoinKeyFilter>(new PreparedJoinKeyFilter(std::move(keys)));
}

std::shared_ptr<PreparedJoinKeyFilter> PreparedJoinKeyFilter::prepareIntegerEquality(const PreparedQuery& query,
    const Expr* condition, const std::vector<size_t>& leftInputs, const std::vector<size_t>& rightInputs) {
    const auto* equality = dynamic_cast<const BinaryOpExpr*>(condition);
    if (!equality || equality->preparedSubquery || equality->op != "=") return {};
    const auto* left = joinKeyBinding(query, equality->left.get());
    const auto* right = joinKeyBinding(query, equality->right.get());
    if (!left || !right || left->mergedUsing || right->mergedUsing || left->typeOid != right->typeOid) return {};
    const auto belongs = [](const std::vector<size_t>& inputs, const QueryColumnBinding& binding) {
        return std::find(inputs.begin(), inputs.end(), binding.sourceOrdinal) != inputs.end();
    };
    if (belongs(rightInputs, *left) && belongs(leftInputs, *right)) std::swap(left, right);
    if (!belongs(leftInputs, *left) || !belongs(rightInputs, *right)) return {};
    Key key{{left->sourceOrdinal, left->columnOrdinal}, {right->sourceOrdinal, right->columnOrdinal},
            nullptr, nullptr, left->typeOid, 0};
    switch (key.codecOid) {
    case 21: key.type = "smallint"; key.bits = 16; break;
    case 23: key.type = "integer"; key.bits = 32; break;
    case 20: key.type = "bigint"; key.bits = 64; break;
    case 26: key.type = "oid"; break;
    default: return {};
    }
    const auto matchesType = [&](const QueryColumnBinding& binding) {
        const auto& field = query.sourceRanges.at(binding.sourceOrdinal).columns.at(binding.columnOrdinal);
        return field.typeOid == key.codecOid && ExprHelper::canonicalResultTypeName(binding.declaredType) == key.type;
    };
    if (!matchesType(*left) || !matchesType(*right)) return {};
    const auto builtin = ExprEvaluator::resolveComparison("=", key.type, key.type);
    if (!builtin.strict || !builtin.hashable || builtin.leftType != key.type || builtin.rightType != key.type ||
        (equality->comparison && (!equality->comparison->strict || equality->comparison->identity != builtin.identity)))
        return {};
    return std::shared_ptr<PreparedJoinKeyFilter>(new PreparedJoinKeyFilter({key}));
}

static bool parseJoinInteger(std::string_view text, unsigned bits, int64_t& number) {
    if (!text.empty() && text.front() == '+') text.remove_prefix(1);
    const auto end = text.data() + text.size();
    const auto parsed = std::from_chars(text.data(), end, number);
    return parsed.ec == std::errc{} && parsed.ptr == end &&
        (bits != 16 || (number >= INT16_MIN && number <= INT16_MAX)) &&
        (bits != 32 || (number >= INT32_MIN && number <= INT32_MAX));
}

PreparedJoinKeyFilter::Fingerprint PreparedJoinKeyFilter::fingerprint(const RowContext& row, bool left) const {
    uint64_t hash = 14695981039346656037ULL;
    const auto mix = [&](uint64_t value) { hash = (hash ^ value) * 1099511628211ULL; };
    try {
        for (const auto& key : keys_) {
            const auto [source,column] = left ? key.left : key.right;
            if (row.generatedBound(source,column)) return {};
            const auto& value = row.boundColumn(source,column);
            if (value.typeName != key.type) return {};
            if (value.isNull) return {Fingerprint::State::Null, 0};
            if (!key.elementType) {
                if (key.codecOid == 26) {
                    if (value.objectOid) return {Fingerprint::State::Value, *value.objectOid};
                    Oid oid = 0;
                    const auto end = value.value.data() + value.value.size();
                    const auto parsed = std::from_chars(value.value.data(), end, oid);
                    if (parsed.ec != std::errc{} || parsed.ptr != end) return {};
                    return {Fingerprint::State::Value, oid};
                }
                int64_t number = 0;
                if (!parseJoinInteger(value.value, key.bits, number)) return {};
                return {Fingerprint::State::Value, static_cast<uint64_t>(number)};
            }
            if (value.compound && value.compound->type &&
                (value.compound->type->kind != DatumKind::Array || value.compound->type->codecOid != key.codecOid))
                return {};

            std::vector<ExprValue> decoded;
            std::vector<DatumArrayDimension> bounds;
            const auto* elements = compound_value_detail::owningElements(value);
            const auto* dimensions = elements ? &value.compound->dimensions : &bounds;
            if (!elements) {
                const auto literal = sql_array_text::parse(value.value);
                bounds = compound_value_detail::dimensions(literal);
                decoded = compound_value_detail::textElements(value,literal,bounds);
                elements = &decoded;
            } else if (compound_value_detail::elementCount(*dimensions) != elements->size()) return {};

            mix(key.codecOid);
            mix(dimensions->size());
            for (const auto& dimension : *dimensions) {
                mix(static_cast<uint32_t>(dimension.length));
                mix(static_cast<uint32_t>(dimension.lower));
            }
            for (size_t i = 0; i < elements->size(); ++i) {
                if ((i & 127U) == 0) checkForQueryInterrupt();
                const auto& element = (*elements)[i];
                mix(element.isNull);
                if (element.isNull) continue;
                if (element.typeName != key.elementType) return {};
                int64_t number = 0;
                if (!parseJoinInteger(element.value, key.bits, number)) return {};
                mix(static_cast<uint64_t>(number));
            }
        }
    } catch (const DbError& error) {
        // A noncanonical key belongs to the original comparison, including
        // its NULL/error order. Cancellation is still delivered immediately.
        if (error.sqlState() == "22P02" || error.sqlState() == "2202E" || error.sqlState() == "54000")
            return {};
        throw;
    }
    return {Fingerprint::State::Value, hash};
}

void PreparedJoinKeyFilter::prepareLeft(size_t leftOrdinal, const RowContext& left) {
    if (leftOrdinal_ != leftOrdinal) {
        left_ = fingerprint(left, true);
        leftOrdinal_ = leftOrdinal;
    }
}

static uint64_t orderedIntegerKey(uint64_t key) {
    return key ^ (uint64_t{1} << 63);
}

void PreparedJoinKeyFilter::observeRightInteger(size_t ordinal, Fingerprint key) {
    auto& run = *rightRun_;
    if (key.state != Fingerprint::State::Value || ordinal != run.count) {
        rightRun_.reset();
        return;
    }
    const uint64_t ordered = orderedIntegerKey(key.hash);
    if (ordinal == 0) run.first = ordered;
    if (ordinal == 1) run.ascending = ordered > run.first;
    // Subtract only in the verified direction, including near signed limits.
    const bool consecutive = run.ascending
        ? ordered >= run.first && ordered - run.first == ordinal
        : ordered <= run.first && run.first - ordered == ordinal;
    if (consecutive) ++run.count;
    else rightRun_.reset();
}

bool PreparedJoinKeyFilter::mayMatch(size_t leftOrdinal, const RowContext& left,
    size_t rightOrdinal, const RowContext& right) {
    if ((rightOrdinal & 127U) == 0) checkForQueryInterrupt();
    // The scalar lookup already selected the candidates. Unavailable left
    // keys can still use the sequential path and the original ON comparison.
    if (!keys_.front().elementType && lookupBuilt()) return true;
    prepareLeft(leftOrdinal, left);
    // The integer path can read the materialized rows directly after EOF.
    // Before then it does not allocate an auxiliary copy of the right keys.
    Fingerprint candidate;
    if (keys_.front().elementType) {
        if (rightOrdinal == right_.size()) right_.push_back(fingerprint(right, false));
        candidate = right_.at(rightOrdinal);
    } else {
        candidate = fingerprint(right, false);
        if (lookupState_ == LookupState::Reading && rightRun_)
            observeRightInteger(rightOrdinal, candidate);
    }
    if (left_.state == Fingerprint::State::Unavailable || candidate.state == Fingerprint::State::Unavailable)
        return true;
    return left_.state == Fingerprint::State::Value && candidate.state == Fingerprint::State::Value &&
           left_.hash == candidate.hash;
}

void PreparedJoinKeyFilter::finishRightScan() {
    if (lookupState_ == LookupState::Reading) lookupState_ = LookupState::Complete;
}

void PreparedJoinKeyFilter::buildLookup(const std::vector<RowContext>* materializedRight) {
    // A full, consecutive run maps each value to its actual source ordinal.
    // No allocation, second decoding pass or sort is required for that run.
    if (materializedRight && rightRun_ && rightRun_->count == materializedRight->size()) {
        lookupState_ = LookupState::Direct;
        return;
    }
    lookupState_ = LookupState::Unavailable;
    const auto* session = currentSession();
    const size_t workMemKb = session ? session->workMem.effective(g_config.workMemKb) : g_config.workMemKb;
    const auto workMemBytes = workMemKb > std::numeric_limits<size_t>::max() / 1024
        ? std::numeric_limits<size_t>::max() : workMemKb * 1024;
    const auto limit = workMemBytes / sizeof(LookupEntry);
    size_t entries = materializedRight ? materializedRight->size() : 0;
    if (entries > limit) return;
    if (!materializedRight) {
        for (size_t i = 0; i < right_.size(); ++i) {
            if ((i & 127U) == 0) checkForQueryInterrupt();
            const auto state = right_[i].state;
            if (state == Fingerprint::State::Unavailable) return;
            if (state == Fingerprint::State::Value && ++entries > limit) return;
        }
    }
    std::vector<LookupEntry> index;
    if (entries > index.max_size()) return;
    try { index.reserve(entries); }
    catch (const std::bad_alloc&) { return; }
    const auto rightCount = materializedRight ? materializedRight->size() : right_.size();
    bool alreadySorted = materializedRight != nullptr;
    for (size_t i = 0; i < rightCount; ++i) {
        if ((i & 127U) == 0) checkForQueryInterrupt();
        const auto key = materializedRight ? fingerprint((*materializedRight)[i], false) : right_[i];
        if (key.state == Fingerprint::State::Unavailable) return;
        if (key.state == Fingerprint::State::Value) {
            const LookupEntry entry{key.hash, i};
            if (alreadySorted && !index.empty() && entry < index.back()) alreadySorted = false;
            index.push_back(entry);
        }
    }
    // Sorting by original ordinal within each fingerprint preserves duplicate
    // order, including when the consumer stops and resumes the current probe.
    if (!alreadySorted) {
        size_t comparisons = 0;
        std::sort(index.begin(), index.end(), [&](const auto& a, const auto& b) {
            if ((comparisons++ & 127U) == 0) checkForQueryInterrupt();
            return a < b;
        });
    }
    checkForQueryInterrupt();
    lookup_ = std::move(index);
    lookupState_ = LookupState::Sorted;
}

size_t PreparedJoinKeyFilter::nextRight(size_t leftOrdinal, const RowContext& left, size_t next,
                                       const std::vector<RowContext>* materializedRight) {
    if (lookupState_ == LookupState::Reading || lookupState_ == LookupState::Unavailable) return next;
    if (next == 0) checkForQueryInterrupt();
    const auto rightCount = materializedRight ? materializedRight->size() : right_.size();
    if (rightCount == 0) return 0;
    prepareLeft(leftOrdinal, left);
    if (left_.state == Fingerprint::State::Unavailable) return next;
    if (lookupState_ == LookupState::Complete) buildLookup(materializedRight);
    if (!lookupBuilt()) return next;
    if (left_.state == Fingerprint::State::Null) return rightCount;
    if (directLookup()) {
        const auto& run = *rightRun_;
        const uint64_t key = orderedIntegerKey(left_.hash);
        if ((run.ascending && key < run.first) || (!run.ascending && key > run.first)) return rightCount;
        const uint64_t ordinal = run.ascending ? key - run.first : run.first - key;
        return ordinal < rightCount && ordinal >= next ? static_cast<size_t>(ordinal) : rightCount;
    }
    const auto match = std::lower_bound(lookup_.begin(),lookup_.end(),LookupEntry{left_.hash,next});
    return match != lookup_.end() && match->first == left_.hash ? match->second : rightCount;
}

void PreparedJoinKeyFilter::reset() {
    leftOrdinal_.reset();
    right_.clear();
    std::vector<LookupEntry>().swap(lookup_);
    if (!keys_.front().elementType) rightRun_.emplace();
    lookupState_ = LookupState::Reading;
}

ExprValue PreparedQueryExecution::readSourceColumn(const RowContext& row,size_t source,size_t column,
                                                   const Expr* reference) const {
    return evaluator_.readBoundColumn(source,column,row,reference);
}

ExprValue PreparedQueryExecution::evaluateMergedUsing(const PreparedQuery::SourceRange& merged,
    size_t index, const BinaryOpExpr& comparison, const RowContext& row,
    const ExprEvaluator& evaluator) const {
    const auto key = query_->arrayUsingKeys.find({merged.ordinal, index});
    if (key == query_->arrayUsingKeys.end()) {
        // Legacy comparison operands can coerce either input. Check the raw
        // left input for NULL before evaluating the selected operand.
        const Expr* left = comparison.left.get();
        if (const auto* cast = dynamic_cast<const CastExpr*>(left)) left = cast->operand.get();
        const auto* column = dynamic_cast<const ColumnRefExpr*>(left);
        if (!column || !column->binding)
            throw DbError("XX000", "prepared USING key lost its bound left operand");
        const auto& binding = *column->binding;
        const auto input = evaluator.readBoundColumn(binding.sourceOrdinal, binding.columnOrdinal, row);
        return evaluator.eval(input.isNull ? comparison.right.get() : comparison.left.get(), row);
    }

    using Output = PreparedQuery::ArrayUsingKey::Output;
    const auto side = key->second.output;
    auto value = evaluator.eval(side == Output::Right ? comparison.right.get() : comparison.left.get(), row);
    if (side == Output::Coalesce && value.isNull)
        value = evaluator.eval(comparison.right.get(), row);

    const auto& field = merged.columns.at(index);
    const auto& type = field.typeMetadata;
    if (!type || type->kind != DatumKind::Array || !type->actualOid ||
        type->actualOid != field.typeOid || !type->codecOid || !type->arrayElement)
        throw DbError("XX000", "prepared array USING key lost its common declaration");
    const auto& payload = value.compound;
    if (payload && payload->type && (payload->type->kind != DatumKind::Array ||
        payload->type->codecOid != type->codecOid))
        throw DbError("XX000", "prepared array USING key has a different value codec");
    if (payload && payload->type == type && (!payload->validatedArrayDomainOid ||
        payload->validatedArrayDomainOid == type->actualOid)) return value;

    // Use the declared common type, including its typmod, without evaluating
    // any domain constraint. A mixed input cannot lend its domain proof.
    auto relabeled = payload ? std::make_shared<CompoundDatum>(*payload) : std::make_shared<CompoundDatum>();
    relabeled->type = type;
    if (relabeled->validatedArrayDomainOid != type->actualOid)
        relabeled->validatedArrayDomainOid = 0;
    value.compound = std::move(relabeled);
    return value;
}


namespace {
void lowerAggregateColumns(ExprPtr& expression,
    const std::map<const Expr*, QueryColumnBinding>& columns,
    const std::map<const Expr*, const Expr*>& sites) {
    if (!expression || expression->preparedSubquery) return;
    const auto original = sites.find(expression.get());
    if (original != sites.end()) {
        const auto column = columns.find(original->second);
        if (column != columns.end()) {
            auto result = std::make_unique<ColumnRefExpr>();
            result->column = "__aggregate_result";
            result->binding = column->second;
            result->sourceBegin = expression->sourceBegin;
            result->sourceEnd = expression->sourceEnd;
            expression = std::move(result);
            return;
        }
    }
    const auto lower = [&](ExprPtr& child) { lowerAggregateColumns(child, columns, sites); };
    if (auto* call = dynamic_cast<FunctionCallExpr*>(expression.get())) {
        for (auto& argument : call->args) lower(argument);
        for (auto& argument : call->namedArgs) lower(argument.value);
        for (auto& key : call->aggregateOrderKeys) lower(key.expr);
        lower(call->filter);
    } else if (auto* unary = dynamic_cast<UnaryOpExpr*>(expression.get())) lower(unary->operand);
    else if (auto* binary = dynamic_cast<BinaryOpExpr*>(expression.get())) {
        lower(binary->left);
        if (binary->op != "::") lower(binary->right);
    } else if (auto* comparison = dynamic_cast<QuantifiedComparisonExpr*>(expression.get())) {
        lower(comparison->left); lower(comparison->right);
    } else if (auto* cast = dynamic_cast<CastExpr*>(expression.get())) lower(cast->operand);
    else if (auto* conditional = dynamic_cast<CaseExpr*>(expression.get())) {
        lower(conditional->switchExpr); lower(conditional->elseExpr);
        for (auto& arm : conditional->whenClauses) { lower(arm.first); lower(arm.second); }
    } else if (auto* array = dynamic_cast<ArrayExpr*>(expression.get()))
        for (auto& child : array->elements) lower(child);
    else if (auto* row = dynamic_cast<RowExpr*>(expression.get()))
        for (auto& child : row->elements) lower(child);
}

// Match exact original value occurrences, never textual/semantic identities.
// An independently owned SQL child and the OVER key/frame trees keep their
// original execution sites. Only the actual input operator supplies this
// separate private computed-column namespace.
void lowerWindowInputColumns(ExprPtr& expression,
    const std::map<const Expr*, QueryColumnBinding>& columns,
    std::map<const Expr*, const Expr*>& sites,
    const std::map<const Expr*, const Stmt*>& owners, const Stmt* owner) {
    if (!expression || columns.empty()) return;
    const auto site = sites.find(expression.get());
    if (site != sites.end()) {
        const auto source = owners.find(site->second);
        const auto column = columns.find(site->second);
        if (source != owners.end() && source->second == owner && column != columns.end()) {
            const auto* original = site->second;
            auto result = std::make_unique<ColumnRefExpr>();
            result->column = "__window_input";
            result->binding = column->second;
            result->sourceBegin = expression->sourceBegin;
            result->sourceEnd = expression->sourceEnd;
            visitStructuredValue(expression.get(), [&](const Expr* value) { sites.erase(value); });
            sites[result.get()] = original;
            expression = std::move(result);
            return;
        }
    }
    if (expression->preparedSubquery) return;
    const auto lower = [&](ExprPtr& child) {
        lowerWindowInputColumns(child, columns, sites, owners, owner);
    };
    if (auto* call = dynamic_cast<FunctionCallExpr*>(expression.get())) {
        for (auto& argument : call->args) lower(argument);
        for (auto& argument : call->namedArgs) lower(argument.value);
        for (auto& key : call->aggregateOrderKeys) lower(key.expr);
        lower(call->filter);
    } else if (auto* unary = dynamic_cast<UnaryOpExpr*>(expression.get())) lower(unary->operand);
    else if (auto* binary = dynamic_cast<BinaryOpExpr*>(expression.get())) {
        lower(binary->left);
        if (binary->op != "::" && binary->op != "COLLATE") lower(binary->right);
    } else if (auto* quantified = dynamic_cast<QuantifiedComparisonExpr*>(expression.get())) {
        lower(quantified->left); lower(quantified->right);
    } else if (auto* cast = dynamic_cast<CastExpr*>(expression.get())) lower(cast->operand);
    else if (auto* conditional = dynamic_cast<CaseExpr*>(expression.get())) {
        lower(conditional->switchExpr); lower(conditional->elseExpr);
        for (auto& arm : conditional->whenClauses) { lower(arm.first); lower(arm.second); }
    } else if (auto* array = dynamic_cast<ArrayExpr*>(expression.get()))
        for (auto& child : array->elements) lower(child);
    else if (auto* row = dynamic_cast<RowExpr*>(expression.get()))
        for (auto& child : row->elements) lower(child);
}
}

QueryColumnBinding PreparedQueryExecution::registerAggregateColumn(
    const FunctionCallExpr* call, const std::string& type) {
    if (!call || !owners_.count(call) || type.empty())
        throw DbError("XX000", "aggregate result requires an original prepared call");
    auto [position, inserted] = aggregateColumns_.try_emplace(call);
    if (inserted) {
        position->second.sourceOrdinal = std::numeric_limits<size_t>::max();
        position->second.columnOrdinal = aggregateColumns_.size() - 1;
        position->second.declaredType = type;
        // Whole-query planning can precede constructing a reached child graph.
        // Lower that child's existing copies too; never mutate its shared AST.
        for (auto& compiled : compiled_)
            lowerAggregateColumns(compiled.second, aggregateColumns_, originalSites_);
    } else if (position->second.declaredType != type) {
        throw DbError("XX000", "aggregate call changed its result descriptor");
    }
    return position->second;
}

bool PreparedQueryExecution::aggregateColumnDemanded(const FunctionCallExpr* call) const {
    const auto binding = aggregateColumns_.find(call);
    if (binding == aggregateColumns_.end())
        throw DbError("XX000", "aggregate demand requires its registered result column");
    bool demanded = false;
    for (const auto* original : prepared_)
        visitStructuredValue(compiled_.at(original).get(), [&](const Expr* value) {
            const auto* column = dynamic_cast<const ColumnRefExpr*>(value);
            if (column && column->binding &&
                column->binding->sourceOrdinal == binding->second.sourceOrdinal &&
                column->binding->columnOrdinal == binding->second.columnOrdinal) demanded = true;
        });
    return demanded;
}

QueryColumnBinding PreparedQueryExecution::registerWindowInputColumn(
    const Expr* expression, const std::string& type, bool includeWindowArguments) {
    const auto owner = owners_.find(expression);
    const auto* select = owner == owners_.end() ? nullptr : dynamic_cast<const SelectStmt*>(owner->second);
    if (!expression || !select || type.empty())
        throw DbError("XX000", "window input requires an original prepared SELECT value");
    if (const auto* call = dynamic_cast<const FunctionCallExpr*>(expression); call && call->hasOver)
        throw DbError("XX000", "a window producer cannot be registered as its input");
    std::function<bool(const Expr*)> contains = [&](const Expr* value) {
        if (!value) return false;
        if (value == expression) return true;
        if (value->preparedSubquery) return false;
        if (const auto* call = dynamic_cast<const FunctionCallExpr*>(value)) {
            if (call->hasOver && !includeWindowArguments) return false;
            // The real aggregate operator already owns its argument demand.
            // It is not a projection/window-input occurrence.
            if (!call->hasOver && !aggregate_type_detail::builtinName(call, true).empty() &&
                !evaluator_.hasScalarFunction(call, engine_)) return false;
            for (const auto& argument : call->args) if (contains(argument.get())) return true;
            for (const auto& argument : call->namedArgs) if (contains(argument.value.get())) return true;
            if (call->hasOver) {
                for (const auto& key : call->over.partitionBy) if (contains(key.get())) return true;
                for (const auto& key : call->over.orderBy) if (contains(key.first.get())) return true;
            }
            return contains(call->filter.get());
        }
        if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(value)) return contains(unary->operand.get());
        if (const auto* cast = dynamic_cast<const CastExpr*>(value)) return contains(cast->operand.get());
        if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(value))
            return contains(binary->left.get()) ||
                (binary->op != "::" && binary->op != "COLLATE" && contains(binary->right.get()));
        if (const auto* quantified = dynamic_cast<const QuantifiedComparisonExpr*>(value))
            return contains(quantified->left.get()) || contains(quantified->right.get());
        if (const auto* conditional = dynamic_cast<const CaseExpr*>(value)) {
            if (contains(conditional->switchExpr.get()) || contains(conditional->elseExpr.get())) return true;
            for (const auto& arm : conditional->whenClauses)
                if (contains(arm.first.get()) || contains(arm.second.get())) return true;
        } else if (const auto* array = dynamic_cast<const ArrayExpr*>(value)) {
            for (const auto& field : array->elements) if (contains(field.get())) return true;
        } else if (const auto* row = dynamic_cast<const RowExpr*>(value))
            for (const auto& field : row->elements) if (contains(field.get())) return true;
        return false;
    };
    bool eligible = false;
    for (const auto& target : select->selectList) if (contains(target.expr.get())) { eligible = true; break; }
    if (!eligible) for (const auto& order : select->orderBy)
        if (contains(order.expr.get())) { eligible = true; break; }
    // A grouped predicate consumes its materialized key just as a
    // window expression consumes a computed input from an earlier stage.
    if (!eligible) eligible = contains(select->having.get());
    if (!eligible && includeWindowArguments) for (const auto& definition : select->windowDefs) {
        if (std::any_of(definition.partitionBy.begin(), definition.partitionBy.end(),
                        [&](const auto& key) { return contains(key.get()); }) ||
            std::any_of(definition.orderBy.begin(), definition.orderBy.end(),
                        [&](const auto& key) { return contains(key.first.get()); })) {
            eligible = true;
            break;
        }
    }
    if (!eligible)
        throw DbError("XX000", "computed input is outside its original SELECT, ORDER BY or HAVING scope");
    auto [position, inserted] = windowInputColumns_.try_emplace(expression);
    if (inserted) {
        // This is an execution-private computed namespace, not a query
        // SourceRange, parameter/frame slot, or a replacement aggregate site.
        position->second.sourceOrdinal = std::numeric_limits<size_t>::max() - 1;
        position->second.columnOrdinal = windowInputColumns_.size() - 1;
        position->second.declaredType = type;
        for (auto& compiled : compiled_) {
            const auto original = owners_.find(compiled.first);
            if (original != owners_.end() && original->second == select)
                lowerWindowInputColumns(compiled.second, windowInputColumns_, originalSites_, owners_, select);
        }
    } else if (ExprHelper::canonicalResultTypeName(position->second.declaredType) !=
               ExprHelper::canonicalResultTypeName(type))
        throw DbError("XX000", "window input changed its result descriptor");
    return position->second;
}

std::optional<QueryColumnBinding> PreparedQueryExecution::windowInputColumn(const Expr* expression) const {
    const auto column = windowInputColumns_.find(expression);
    return column == windowInputColumns_.end() ? std::nullopt
        : std::optional<QueryColumnBinding>(column->second);
}

bool PreparedQueryExecution::windowInputColumnDemanded(const Expr* expression) const {
    const auto binding = windowInputColumns_.find(expression);
    if (binding == windowInputColumns_.end())
        throw DbError("XX000", "window input demand requires its registered result column");
    const auto owner = owners_.at(expression);
    bool demanded = false;
    for (const auto* original : prepared_) {
        if (owners_.at(original) != owner) continue;
        visitStructuredValue(compiled_.at(original).get(), [&](const Expr* value) {
            const auto* column = dynamic_cast<const ColumnRefExpr*>(value);
            if (column && column->binding &&
                column->binding->sourceOrdinal == binding->second.sourceOrdinal &&
                column->binding->columnOrdinal == binding->second.columnOrdinal) demanded = true;
        });
    }
    return demanded;
}

void PreparedQueryExecution::setPredicateCollations(const Expr* predicate,
    std::function<ExpressionCollation(const ColumnRefExpr&)> declaration) {
    predicateCollation_ = std::move(declaration);
    predicateCollationSites_.clear();
    // WHERE may prepare an independently evaluated branch for NULL-aware
    // short circuit. Every such copy needs the same source declarations.
    visitStructuredValue(predicate, [&](const Expr* value) { predicateCollationSites_.insert(value); });
}

// A top-level constructor or concatenation is immutable only when all
// leaves are primitive literals with built-in conversions. Never descend
// into a conditional, SQL child, parameter, domain check or routine.
bool constantArrayInput(const Expr* node) {
    if (!node || node->preparedSubquery) return false;
    const auto primitive = [](const std::string& spelling) {
        if (spelling == "pg_catalog.bpchar[]" || spelling == "bpchar[]") return true;
        if (runtimeCastInput(spelling)) return false;
        auto type = ExprHelper::canonicalResultTypeName(spelling);
        if (type.size() >= 2 && type.compare(type.size()-2, 2, "[]") == 0)
            type.resize(type.size()-2);
        return type == "integer" || type == "smallint" || type == "bigint" ||
            type == "text" || type == "character" || type == "character varying" ||
            type == "bit" || type == "bit varying" || type == "boolean";
    };
    if (const auto* literal = dynamic_cast<const LiteralExpr*>(node))
        return !literal->arraySubquery && !literal->parenthesizedQuery() &&
            (literal->typeName.empty() || primitive(literal->typeName));
    if (const auto* cast = dynamic_cast<const CastExpr*>(node))
        return primitive(cast->typeName) && constantArrayInput(cast->operand.get());
    if (const auto* array = dynamic_cast<const ArrayExpr*>(node))
        return primitive(array->elementType) && std::all_of(array->elements.begin(), array->elements.end(),
            [](const auto& item) { return constantArrayInput(item.get()); });
    if (const auto* op = dynamic_cast<const BinaryOpExpr*>(node)) {
        if (op->op == "::") {
            const auto* target = dynamic_cast<const LiteralExpr*>(op->right.get());
            return target && primitive(target->value) && constantArrayInput(op->left.get());
        }
        return op->arrayConcat && primitive(op->arrayConcat->elementType) &&
            constantArrayInput(op->left.get()) && constantArrayInput(op->right.get());
    }
    return false;
}

void PreparedQueryExecution::prepareExpression(Expr* expression) {
    if (!expression || prepared_.count(expression)) return;
    if (!owners_.count(expression))
        throw DbError("XX000", "expression does not belong to this prepared execution");
    const auto planArray = [&](ExprPtr& root) {
        if (!SimpleQueryResultScope::active()) return;
        const auto* binary = dynamic_cast<const BinaryOpExpr*>(root.get());
        const auto* cast = dynamic_cast<const CastExpr*>(root.get());
        const Expr* operand = cast ? cast->operand.get() :
            binary && binary->op == "::" ? binary->left.get() : root.get();
        if (const auto* call = dynamic_cast<const FunctionCallExpr*>(root.get())) {
            // A dimension mismatch between constant arguments is a planning
            // error. Never execute a same-named routine or a dynamic argument
            // while the simple query is preparing its row description.
            CatalogManager::QualifiedName name;
            if (!CatalogManager::parseQualifiedName(call->funcName, name, true) ||
                !array_push_type_detail::combinesArrays(name.name) || call->args.size() != 2 ||
                !call->namedArgs.empty() || call->hasOver || call->setReturning || call->distinct ||
                call->filter || !call->orderBy.empty() || !call->aggregateOrderKeys.empty() ||
                !constantArrayInput(call->args[0].get()) || !constantArrayInput(call->args[1].get()) ||
                !evaluator_.hasScalarFunction(call, engine_) ||
                evaluator_.scalarFunctionIdentity(call, engine_).rfind("builtin", 0) != 0 ||
                evaluator_.scalarFunctionVolatility(call, engine_) != 'i') return;
        } else {
            if ((!binary || !binary->arrayConcat) && !dynamic_cast<const ArrayExpr*>(operand)) return;
            if (!constantArrayInput(root.get())) return;
        }
        auto result = std::make_unique<PlannedArrayConstant>(evaluator_.eval(root.get(), RowContext{}));
        result->sourceBegin = root->sourceBegin;
        result->sourceEnd = root->sourceEnd;
        root = std::move(result);
    };
    const auto bindInputs = [&](Expr* root) {
        evaluator_.bindScalarFunctions(root, engine_);
        // Convert an unknown array literal once per execution, including
        // domain input checks. Constructors and row expressions stay dynamic.
        auto* update = dynamic_cast<ArrayUpdate*>(root);
        if (!update) return;
        for (auto& child : update->elements) {
            auto* slice = dynamic_cast<ArraySliceInput*>(child.get());
            if (!slice || slice->literal) continue;
            const auto* literal = dynamic_cast<const LiteralExpr*>(slice->operand.get());
            if (literal && literal->typeName.empty() && !literal->value.empty() &&
                literal->value.front() == '\'')
                slice->literal = std::make_shared<const ExprValue>(evaluator_.eval(slice, RowContext{}));
        }
    };
    if (const auto planned = compiled_.find(expression); planned != compiled_.end()) {
        // Explicit pure planning does not bind runtime callbacks or give an
        // aggregate/window/SRF a scalar execution role. The actual consumer
        // still performs its normal preparation before evaluation.
        lowerWindowInputColumns(planned->second, windowInputColumns_, originalSites_, owners_, owners_.at(expression));
        planArray(planned->second);
        bindInputs(planned->second.get());
        prepared_.insert(expression);
        return;
    }
    std::map<const Expr*, const Expr*> sites;
    std::map<const Expr*, const Expr*> independentChildren;
    auto compiled = copyExpression(expression,sites,independentChildren);
    lowerAggregateColumns(compiled, aggregateColumns_, sites);
    lowerWindowInputColumns(compiled, windowInputColumns_, sites, owners_, owners_.at(expression));
    for (const auto& child : independentChildren) {
        const auto source = children_.find(child.second);
        if (source == children_.end()) throw DbError("XX000", "range child has no prepared owner");
        children_[child.first] = source->second;
        memo_.erase(child.first);
        sites[child.first] = child.first;
    }
    ExprHelper::prepareArrayTypes(compiled.get(), {}, database_, engine_, nullptr, nullptr, &collations_);
    ExprEvaluator::analyzeExplicitResultCollation(compiled.get());
    if (predicateCollationSites_.count(expression)) {
        ExprEvaluator::bindPredicateCollations(compiled.get(), predicateCollation_);
        // Only a resolved COALESCE can discard unevaluated arguments here.
        // Comparisons keep the input rule from the complete, unpruned tree.
        ConstantPlanningRoles roles;
        roles.coalesce = [&](const FunctionCallExpr* call) {
            return call->predicateCollation && ownsBuiltinCoalesce(call, evaluator_, engine_);
        };
        roles.resultType = [&](const FunctionCallExpr* call) {
            return ExprHelper::canonicalResultTypeName(
                ExprHelper::inferParsedResultType(call, {}, database_, engine_));
        };
        simplifyCaseConstants(compiled, evaluator_, &roles);
    } else {
        planCaseConstants(compiled,evaluator_);
    }
    if(std::any_of(query_->sourceRanges.begin(),query_->sourceRanges.end(),[](const auto& range){return bool(range.generatedRelation);}))
    visitStructuredValue(compiled.get(),[&](const Expr* value) {
        auto* column=const_cast<ColumnRefExpr*>(dynamic_cast<const ColumnRefExpr*>(value));
        if(column && column->binding)column->generatedRead=generatedSourceRead(column->binding->sourceOrdinal,column->binding->columnOrdinal);
    });
    planArray(compiled);
    bindInputs(compiled.get());
    for (const auto& site : sites) originalSites_[site.first] = site.second;
    for (const auto& site : sites)
        if (const auto* quantified=dynamic_cast<const QuantifiedComparisonExpr*>(site.second);
            quantified && quantified->comparesQueryRows())
            quantifiedSites_.insert(quantified);
    compiled_.emplace(expression,std::move(compiled));
    prepared_.insert(expression);
}

void PreparedQueryExecution::planExpressionConstants(Expr* expression) {
    std::set<const Stmt*> visited;
    planExpressionConstants(expression, visited);
}

void PreparedQueryExecution::planStatementConstants(const Stmt* statement) {
    std::set<const Stmt*> visited;
    planStatementConstants(statement, visited);
}

void PreparedQueryExecution::planExpressionConstants(Expr* expression,
    std::set<const Stmt*>& visited) {
    if (!expression) return;
    if (!owners_.count(expression))
        throw DbError("XX000", "constant planning requires a genuine prepared expression owner");
    if (!compiled_.count(expression)) {
        std::map<const Expr*, const Expr*> sites;
        std::map<const Expr*, const Expr*> independentChildren;
        auto compiled = copyExpression(expression, sites, independentChildren);
        lowerAggregateColumns(compiled, aggregateColumns_, sites);
        for (const auto& child : independentChildren) {
            const auto source = children_.find(child.second);
            if (source == children_.end()) throw DbError("XX000", "range child has no prepared owner");
            children_[child.first] = source->second;
            memo_.erase(child.first);
            sites[child.first] = child.first;
        }
        ExprHelper::prepareArrayTypes(compiled.get(), {}, database_, engine_, nullptr, nullptr, &collations_);
        ExprEvaluator::analyzeExplicitResultCollation(compiled.get());
        if (predicateCollationSites_.count(expression))
            ExprEvaluator::bindPredicateCollations(compiled.get(), predicateCollation_);
        for (const auto& site : sites) originalSites_[site.first] = site.second;
        for (const auto& site : sites)
            if (const auto* quantified = dynamic_cast<const QuantifiedComparisonExpr*>(site.second);
                quantified && quantified->comparesQueryRows())
                quantifiedSites_.insert(quantified);
        compiled_.emplace(expression, std::move(compiled));
    }
    planCompiledConstants(compiled_.at(expression), visited);
}

void PreparedQueryExecution::planCompiledConstants(ExprPtr& expression,
    std::set<const Stmt*>& visited) {
    if (!expression) return;
    // Simplify demand first. A child in a discarded CASE/boolean arm must
    // not be planned, although the whole binder already checked its names
    // and analysis-phase input conversions. Neither simplification nor this
    // visitor obtains a child's result or invokes a registered routine.
    const ConstantPlanningRoles roles{
        [&](const FunctionCallExpr* call) {
            return ownsBuiltinCoalesce(call, evaluator_, engine_);
        },
        [&](const FunctionCallExpr* call) {
            return ExprHelper::canonicalResultTypeName(ExprHelper::inferParsedResultType(call,{},database_,engine_));
        },
        [](const FunctionCallExpr* call) {
            // Exact parser grammar roles, not a quoted/qualified user routine
            // whose decoded name happens to look like a SQL operator.
            static const std::set<std::string> names={"LIKE ESCAPE","NOT LIKE ESCAPE",
                "ILIKE ESCAPE","NOT ILIKE ESCAPE","SIMILAR TO ESCAPE","NOT SIMILAR TO ESCAPE"};
            return call->schema.empty() && names.count(call->funcName) && call->args.size()==3 &&
                call->namedArgs.empty() && !call->hasOver && !call->filter && !call->distinct && call->orderBy.empty();
        },
        [&](const FunctionCallExpr* call)->std::string {
            CatalogManager::QualifiedName name;
            if(!CatalogManager::parseQualifiedName(call->funcName,name,true))return {};
            // Both families have numeric and double precision overloads
            // whose argument types match their result type.
            const bool numericMath = isLogarithmScalarName(name.name) || name.name == "sqrt";
            const bool degreeTrig = isDegreeTrigScalarName(name.name);
            const bool dateBin = name.name=="date_bin";
            const bool dateTrunc = name.name=="date_trunc";
            const bool extractField = name.name=="date_part" || name.name=="extract";
            if((!numericMath && !degreeTrig && !dateBin && !dateTrunc && !extractField && name.name!="abs" && name.name!="factorial" && name.name!="array_position" && name.name!="array_positions" && name.name!="gcd" && name.name!="lcm") ||
               (numericMath && call->args.size()!=1 && !(name.name=="log" && call->args.size()==2)) ||
               (degreeTrig && call->args.size()!=(name.name=="atan2d" ? 2u : 1u)) ||
               (extractField && call->args.size()!=2) ||
               (dateBin && call->args.size()!=3) ||
               (dateTrunc && call->args.size()!=2 && call->args.size()!=3) ||
               ((name.name=="gcd" || name.name=="lcm") && call->args.size()!=2) ||
               ((name.name=="abs" || name.name=="factorial") && call->args.size()!=1) ||
               (name.name=="array_position" && call->args.size()!=2 && call->args.size()!=3) ||
               (name.name=="array_positions" && call->args.size()!=2) ||
               !call->namedArgs.empty() || call->hasOver || call->filter ||
               call->distinct || !call->orderBy.empty() || !call->aggregateOrderKeys.empty() ||
               !evaluator_.hasScalarFunction(call,engine_))return {};
            FunctionCallExpr builtin;builtin.funcName=name.name;builtin.schema="pg_catalog";
            for(const auto& argument:call->args) {
                auto declaration=std::make_unique<ParameterExpr>();
                declaration->declaredType=ExprHelper::inferParsedInputType(argument.get(),{},database_,engine_);
                declaration->origin=ParameterOrigin::MetadataPlaceholder;builtin.args.push_back(std::move(declaration));
            }
            const auto identity = evaluator_.scalarFunctionIdentity(call, engine_);
            if (name.name != "abs" && identity.rfind("builtin", 0) != 0) return {};
            if (extractField) {
                // The timestamptz overload reads the session time zone.
                if (evaluator_.scalarFunctionVolatility(call, engine_) != 'i') return {};
                const auto source = ExprHelper::canonicalResultTypeName(
                    ExprHelper::inferParsedInputType(call->args[1].get(), {}, database_, engine_));
                if (source != "interval" && source != "date" && source != "time" &&
                    source != "timetz" && source != "timestamp") return {};
            }
            if (dateTrunc) {
                if (evaluator_.scalarFunctionVolatility(call,engine_) != 'i') return {};
                // An implicit date/timestamp to timestamptz cast uses the
                // session zone even when the truncation has an explicit one.
                if (call->args.size() == 3) {
                    const auto source = ExprHelper::inferParsedInputType(call->args[1].get(),{},database_,engine_);
                    if (source != "timestamptz" && source != "unknown") return {};
                }
            }
            if(dateBin) {
                const auto type=ExprHelper::canonicalResultTypeName(
                    ExprHelper::inferParsedResultType(call,{},database_,engine_));
                if((type!="timestamp" && type!="timestamptz") ||
                   evaluator_.scalarFunctionVolatility(call,engine_)!='i')return {};
            }
            if(numericMath || degreeTrig) {
                const auto type=ExprHelper::canonicalResultTypeName(
                    ExprHelper::inferParsedResultType(call,{},database_,engine_));
                if((type!="double precision" && (!numericMath || type!="numeric")) ||
                   evaluator_.scalarFunctionVolatility(call,engine_)!='i')return {};
            }
            if(name.name=="gcd" || name.name=="lcm") {
                const auto type=ExprHelper::canonicalResultTypeName(
                    ExprHelper::inferParsedResultType(call,{},database_,engine_));
                if((type!="integer" && type!="bigint" && type!="numeric") ||
                   evaluator_.scalarFunctionVolatility(call,engine_)!='i')return {};
            }
            if(name.name=="factorial" &&
               (ExprHelper::canonicalResultTypeName(ExprHelper::inferParsedResultType(call,{},database_,engine_))!="numeric" ||
                evaluator_.scalarFunctionVolatility(call,engine_)!='i'))return {};
            if(!evaluator_.hasScalarFunction(&builtin,engine_) ||
               identity != evaluator_.scalarFunctionIdentity(&builtin,engine_))return {};
            return name.name;
        },
        [&](const FunctionCallExpr* call) { return evaluator_.strictStringResultType(call, engine_); },
        [&](const BinaryOpExpr* operation) {
            return !operation->arrayConcat &&
                ExprHelper::inferParsedInputType(operation->left.get(), {}, database_, engine_) == "text" &&
                ExprHelper::inferParsedInputType(operation->right.get(), {}, database_, engine_) == "text";
        }
    };
    simplifyCaseConstants(expression, evaluator_, &roles);
    if (expression->preparedSubquery) {
        planStatementConstants(expression->preparedSubquery.get(), visited);
        return;
    }
    const auto value = [&](ExprPtr& child) { planCompiledConstants(child, visited); };
    const auto window = [&](WindowDef& definition) {
        for (auto& item : definition.partitionBy) value(item);
        for (auto& item : definition.orderBy) value(item.first);
        value(definition.frameStart); value(definition.frameEnd);
    };
    if (auto* node = dynamic_cast<UnaryOpExpr*>(expression.get())) value(node->operand);
    else if (auto* node = dynamic_cast<CastExpr*>(expression.get())) value(node->operand);
    else if (auto* node = dynamic_cast<BinaryOpExpr*>(expression.get())) {
        value(node->left);
        if (node->op != "::") value(node->right); // RHS is a type grammar role.
    } else if (auto* node = dynamic_cast<QuantifiedComparisonExpr*>(expression.get())) {
        value(node->left); value(node->right);
    } else if (auto* node = dynamic_cast<CaseExpr*>(expression.get())) {
        value(node->switchExpr);
        for (auto& arm : node->whenClauses) { value(arm.first); value(arm.second); }
        value(node->elseExpr);
    } else if (auto* node = dynamic_cast<FunctionCallExpr*>(expression.get())) {
        for (auto& item : node->args) value(item);
        for (auto& item : node->namedArgs) value(item.value);
        for (auto& key : node->aggregateOrderKeys) value(key.expr);
        value(node->filter); window(node->over);
    } else if (auto* node = dynamic_cast<ArrayExpr*>(expression.get())) {
        for (auto& item : node->elements) value(item);
    } else if (auto* node = dynamic_cast<RowExpr*>(expression.get())) {
        for (auto& item : node->elements) value(item);
    }
}

void PreparedQueryExecution::planStatementConstants(const Stmt* statement,
    std::set<const Stmt*>& visited, const std::set<size_t>* outputDemand) {
    if (!statement) return;
    if (!parents_.count(statement))
        throw DbError("XX000", "constant planning requires a genuine prepared statement owner");
    const bool firstVisit = visited.insert(statement).second;
    if (!firstVisit && !dynamic_cast<const SelectStmt*>(statement)) return;
    std::set<size_t> plannedOutputs;
    const auto value = [&](const ExprPtr& expression) {
        planExpressionConstants(expression.get(), visited);
    };
    const auto items = [&](const std::vector<SelectItem>& list) {
        for (const auto& item : list) value(item.expr);
    };
    const auto window = [&](const WindowDef& definition) {
        for (const auto& item : definition.partitionBy) value(item);
        for (const auto& item : definition.orderBy) value(item.first);
        value(definition.frameStart); value(definition.frameEnd);
    };
    const auto writers = [&](const std::vector<SelectStmt::CTE>& ctes) {
        for (const auto& cte : ctes)
            if (cte.query && (cte.query->command == SqlCommand::Insert ||
                cte.query->command == SqlCommand::Update || cte.query->command == SqlCommand::Delete ||
                cte.query->command == SqlCommand::Merge))
                planStatementConstants(cte.query.get(), visited);
    };
    // A logical read CTE is reachable by its bound statement identity, not
    // text/name matching. Unreferenced SELECT CTEs receive analysis checks
    // from the binder but are not planned/executed merely because they exist.
    const auto retainedTarget = [&](const Expr* expression) {
        bool retained = false;
        visitStructuredValue(expression, [&](const Expr* value) {
            if (const auto* call = dynamic_cast<const FunctionCallExpr*>(value)) {
                if (call->setReturning || (evaluator_.hasScalarFunction(call, engine_) &&
                    evaluator_.scalarFunctionVolatility(call, engine_) == 'v')) retained = true;
            }
        });
        return retained;
    };
    // Top-level nonvolatile ANY tests with a real local source reference
    // become a semi-join qualification before boolean simplification. Its
    // child is consequently planned even if another AND arm is constant
    // false. ALL, OR/CASE arms, constant tests and volatile tests remain
    // ordinary lazy SubPlans. Follow true query owners for references inside
    // scalar test operands; a child-local or higher-ancestor Var is not a
    // reference to this qualification's local relation set.
    const auto localNonvolatileTest = [&](const Expr* expression) {
        bool local = false, volatileTest = false;
        std::set<const Expr*> seen;
        std::function<void(const Expr*)> inspect = [&](const Expr* root) {
            visitStructuredValue(root, [&](const Expr* value) {
                if (!seen.insert(value).second) return;
                if (const auto* column = dynamic_cast<const ColumnRefExpr*>(value);
                    column && column->binding && sourceRange(column->binding->sourceOrdinal).owner == statement)
                    local = true;
                if (const auto* call = dynamic_cast<const FunctionCallExpr*>(value);
                    call && evaluator_.hasScalarFunction(call, engine_) &&
                    evaluator_.scalarFunctionVolatility(call, engine_) == 'v')
                    volatileTest = true;
                if (value->preparedSubquery) {
                    const Stmt* child = value->preparedSubquery.get();
                    for (const auto& owned : owners_)
                        if (isAncestor(child, owned.second)) inspect(owned.first);
                    // Expanded stars may carry a genuine correlated source
                    // binding in projection metadata rather than their '*'
                    // syntax node. Do not rediscover that binding by name.
                    for (const auto& projection : query_->projectionBindings)
                        if (isAncestor(child, projection.first))
                            for (const auto& output : projection.second)
                                if (output.column && sourceRange(output.column->sourceOrdinal).owner == statement)
                                    local = true;
                }
            });
        };
        inspect(expression);
        return local && !volatileTest;
    };
    const auto qualification = [&](const ExprPtr& expression) {
        std::function<void(const Expr*)> pulledChildren = [&](const Expr* root) {
            if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(root);
                binary && SQLParser::toLower(binary->op) == "and") {
                pulledChildren(binary->left.get()); pulledChildren(binary->right.get());
            } else if (const auto* any = dynamic_cast<const QuantifiedComparisonExpr*>(root);
                any && any->quantifier == QuantifiedComparisonExpr::Quantifier::Any &&
                any->comparesQueryRows() && localNonvolatileTest(any->left.get())) {
                planStatementConstants(any->right->preparedSubquery.get(), visited);
            }
        };
        pulledChildren(expression.get());
        value(expression);
    };
    const auto sourceDemand = [&](const PreparedQuery::SourceRange& source) {
        std::set<size_t> columns;
        // USING/NATURAL equality consumes its input key columns even when
        // the merged output is not projected. These canonical names belong
        // to this exact bound occurrence, not a global identifier cache.
        if (source.source)
            for (size_t i=0;i<source.columns.size();++i)
                if (source.hiddenUnqualified.count(source.columns[i].name)) columns.insert(i);
        if (const auto* select = dynamic_cast<const SelectStmt*>(statement)) {
            const auto projected = query_->projectionBindings.find(select);
            if (projected != query_->projectionBindings.end())
                for (size_t i : plannedOutputs) {
                    const auto& output = projected->second.at(i);
                    if (output.column && output.column->sourceOrdinal == source.ordinal)
                        columns.insert(output.column->columnOrdinal);
                }
        }
        for (const auto& compiled : compiled_) {
            if (!isAncestor(statement,owners_.at(compiled.first))) continue;
            visitStructuredValue(compiled.second.get(), [&](const Expr* value) {
                if (const auto* column = dynamic_cast<const ColumnRefExpr*>(value)) {
                    if (column->binding && column->binding->sourceOrdinal == source.ordinal)
                        columns.insert(column->binding->columnOrdinal);
                }
            });
        }
        return columns;
    };
    const auto cteBarrier = [&](const Stmt* child) {
        for (const auto& parent : parents_) {
            const std::vector<SelectStmt::CTE>* definitions = nullptr;
            if (const auto* select = dynamic_cast<const SelectStmt*>(parent.first)) definitions = &select->ctes;
            else if (const auto* with = dynamic_cast<const WithStmt*>(parent.first)) definitions = &with->ctes;
            if (!definitions) continue;
            for (const auto& cte : *definitions) if (cte.query.get() == child) {
                if (cte.recursive || (cte.materializationSpecified && cte.materialized)) return true;
                const auto references = std::count_if(query_->sourceRanges.begin(),query_->sourceRanges.end(),
                    [&](const auto& source) { return source.cteStatement == child; });
                if (references > 1 && !cte.materializationSpecified) return true;
                if (const auto* select = dynamic_cast<const SelectStmt*>(child))
                    for (const auto& target : select->selectList) if (retainedTarget(target.expr.get())) return true;
            }
        }
        return false;
    };
    const auto sources = [&] {
        for (const auto& range : query_->sourceRanges) {
            if (range.owner != statement || !range.cteStatement) continue;
            const auto demand = sourceDemand(range);
            planStatementConstants(range.cteStatement, visited, cteBarrier(range.cteStatement) ? nullptr : &demand);
        }
    };
    std::function<void(const FromItem*)> from = [&](const FromItem* item) {
        if (!item) return;
        if (item->subquery) {
            const auto range = std::find_if(query_->sourceRanges.begin(),query_->sourceRanges.end(),
                [&](const auto& source) { return source.owner == statement && source.source == item; });
            if (range == query_->sourceRanges.end())
                throw DbError("XX000", "derived planning source has no bound occurrence");
            const auto demand = sourceDemand(*range);
            planStatementConstants(item->subquery.get(), visited, &demand);
        }
        from(item->left.get()); from(item->right.get());
    };
    std::function<void(const FromItem*)> qualifications = [&](const FromItem* source) {
        if (!source) return;
        qualifications(source->left.get()); qualifications(source->right.get()); value(source->joinCondition);
    };
    if (const auto* node = dynamic_cast<const WithStmt*>(statement)) {
        writers(node->ctes);
        planStatementConstants(node->statement.get(), visited);
    } else if (const auto* node = dynamic_cast<const SelectStmt*>(statement)) {
        writers(node->ctes);
        planStatementConstants(node->setOpLhs.get(), visited);
        planStatementConstants(node->setOpRhs.get(), visited);
        // The caller may discard unused derived/default-inline CTE outputs.
        // DISTINCT/set operations retain their complete row identity; ORDER
        // aliases/ordinals and volatile/SRF targets retain their actual slots.
        auto demanded = outputDemand ? *outputDemand : std::set<size_t>{};
        const bool all = !node->existsTargetPrunable &&
            (!outputDemand || node->distinct || !node->distinctOn.empty() || node->setOp != SetOp::None);
        const auto output = query_->statementOutputs.find(statement);
        for (const auto& order : node->orderBy) {
            if (node->existsTargetPrunable) break;
            if (const auto* column = dynamic_cast<const ColumnRefExpr*>(order.expr.get()); column && !column->binding &&
                column->table.empty() && column->schema.empty() && output != query_->statementOutputs.end()) {
                for (size_t i = 0; i < output->second.size(); ++i)
                    if (output->second[i].name == column->column) demanded.insert(i);
            } else if (const auto* literal = dynamic_cast<const LiteralExpr*>(order.expr.get()); literal &&
                !literal->value.empty() && std::all_of(literal->value.begin(), literal->value.end(),
                    [](unsigned char c) { return c >= '0' && c <= '9'; })) {
                size_t ordinal = 0;
                for (char c : literal->value) { if (ordinal > node->selectList.size()) break; ordinal = ordinal * 10 + size_t(c-'0'); }
                if (ordinal) demanded.insert(ordinal - 1);
            }
        }
        const auto projected = query_->projectionBindings.find(node);
        const auto aliases=query_->sortOutputOwners.find(node);
        if(aliases!=query_->sortOutputOwners.end()) {
            const auto original=demanded;
            for(size_t ordinal:original)if(ordinal<aliases->second.size())demanded.insert(aliases->second[ordinal]);
        }
        if (projected == query_->projectionBindings.end() && !node->selectList.empty())
            throw DbError("XX000", "SELECT constant planning requires bound projection ordinals");
        std::set<const Expr*> usedExpressions;
        auto& previousOutputs = plannedOutputOrdinals_[node];
        for (const auto& target : node->selectList) {
            const bool forced = all || (!node->existsTargetPrunable && retainedTarget(target.expr.get()));
            if (projected != query_->projectionBindings.end())
                for (size_t i=0;i<projected->second.size();++i)
                    if ((aliases==query_->sortOutputOwners.end() || aliases->second.at(i)==i) &&
                        projected->second[i].expression == target.expr.get() && (forced || demanded.count(i) || previousOutputs.count(i))) {
                        usedExpressions.insert(target.expr.get()); plannedOutputs.insert(i);
                    }
        }
        const bool additional = std::any_of(plannedOutputs.begin(),plannedOutputs.end(),
            [&](size_t ordinal) { return !previousOutputs.count(ordinal); });
        if (!firstVisit && !additional) return;
        previousOutputs.insert(plannedOutputs.begin(),plannedOutputs.end());
        for (const auto& target : node->selectList) {
            if (usedExpressions.count(target.expr.get())) value(target.expr);
        }
        qualification(node->whereClause);
        for (const auto& item : node->groupBy) value(item);
        for (const auto& element : node->groupByElems)
            for (const auto& item : element.exprs) value(item);
        value(node->having);
        for (const auto& item : node->distinctOn) value(item);
        if (!node->existsTargetPrunable)
            for (const auto& item : node->orderBy) value(item.expr);
        for (const auto& row : node->valuesRows) for (const auto& item : row) value(item);
        for (const auto& definition : node->windowDefs) window(definition);
        qualifications(node->fromClause.get()); sources(); from(node->fromClause.get());
    } else if (const auto* node = dynamic_cast<const InsertStmt*>(statement)) {
        for (const auto& row : node->values) for (const auto& item : row) value(item);
        planStatementConstants(node->selectSource.get(), visited);
        for (const auto& item : node->preparedDefaults) value(item.second);
        for (const auto& item : node->conflictUpdateSet) value(item.second);
        value(node->conflictWhere); items(node->returning);
        sources();
    } else if (const auto* node = dynamic_cast<const UpdateStmt*>(statement)) {
        for (const auto& item : node->setClauses) value(item.second);
        qualification(node->whereClause); items(node->returning);
        qualifications(node->fromClause.get()); sources(); from(node->fromClause.get());
    } else if (const auto* node = dynamic_cast<const DeleteStmt*>(statement)) {
        qualification(node->whereClause); items(node->returning);
        qualifications(node->usingClause.get()); sources(); from(node->usingClause.get());
    } else if (const auto* node = dynamic_cast<const MergeStmt*>(statement)) {
        qualifications(node->source.get()); sources(); from(node->source.get());
        qualification(node->joinCondition);
        for (const auto& branch : node->whenClauses) {
            qualification(branch.condition);
            for (const auto& assignment : branch.updateSet) value(assignment.second);
            for (const auto& group : branch.updateSubqueries) planStatementConstants(group.query.get(), visited);
            for (const auto& expr : branch.insertValues) value(expr);
        }
        items(node->returning);
    } else if (const auto* node = dynamic_cast<const ExplainStmt*>(statement)) {
        planStatementConstants(node->query.get(), visited);
    } else if (const auto* node = dynamic_cast<const CreateTableStmt*>(statement)) {
        planStatementConstants(node->preparedAsQuery.get(), visited);
        for (const auto& column : node->columns) value(column.defaultValue);
    } else throw DbError("0A000", "constant planning requires a supported structured query statement");
}

void PreparedQueryExecution::prepareProjectionColumn(ColumnRefExpr* column, const Stmt* owner) {
    if (!column || !column->binding || !parents_.count(owner))
        throw DbError("XX000", "synthetic projection requires a genuine prepared owner");
    const auto& binding = *column->binding;
    const auto& range = sourceRange(binding.sourceOrdinal);
    if (range.owner != owner || binding.scopeDepth || binding.mergedUsing != range.mergedUsing ||
        binding.columnOrdinal >= range.columns.size() ||
        ExprHelper::canonicalResultTypeName(binding.declaredType) !=
            ExprHelper::canonicalResultTypeName(range.columns[binding.columnOrdinal].type))
        throw DbError("XX000", "synthetic projection column has an invalid positional binding");
    owners_.emplace(column, owner);
    prepareExpression(column);
}

void PreparedQueryExecution::setQueryExecutor(PreparedChildExecutor executor) {
    memo_.clear();
    queryExecutor_ = std::move(executor);
}

void PreparedQueryExecution::setChildCursorFactory(PreparedChildCursorFactory factory,
    bool ownsScalarChildren) {
    closeChildCursors();
    quantified_.clear();
    scalarCursors_.clear();
    memo_.clear();
    childCursorFactory_ = std::move(factory);
    cursorOwnsScalarChildren_ = ownsScalarChildren;
}

ExprValue PreparedQueryExecution::evaluate(const Expr* expression, const RowContext& row) const {
    if (!expression || !prepared_.count(expression))
        throw DbError("XX000", "prepared expression was not registered before execution");
    try { return evaluator_.eval(compiled_.at(expression).get(), row); }
    catch (...) {
        // A failed child may restore storage caches or abort the statement.
        // Previously successful initplans cannot leak past that boundary.
        memo_.clear();
        const auto failure=std::current_exception();
        try {const_cast<PreparedQueryExecution*>(this)->closeChildCursors();} catch (...) {}
        quantified_.clear();
        scalarCursors_.clear();
        std::rethrow_exception(failure);
    }
}

void PreparedQueryExecution::preserveGroupingInput(Expr* expression) {
    if (groupingInputs_.count(expression)) return;
    prepareExpression(expression);
    auto input = compiled_.extract(expression);
    groupingInputs_.insert(std::move(input));
    prepared_.erase(expression);
}

ExprValue PreparedQueryExecution::evaluateGroupingInput(const Expr* expression, const RowContext& row) const {
    const auto input = groupingInputs_.find(expression);
    return input == groupingInputs_.end() ? evaluate(expression, row) : evaluator_.eval(input->second.get(), row);
}

static bool sameQuantifiedType(const std::string& actual, const std::string& declared) {
    return actual == declared || ExprHelper::canonicalResultTypeName(actual) ==
        ExprHelper::canonicalResultTypeName(declared);
}

PreparedQueryExecution::QuantifiedState& PreparedQueryExecution::quantifiedState(
    const QuantifiedComparisonExpr* original,const RowContext& row) const {
    const auto* child=original->right.get();
    const auto found=children_.find(child);
    if (found==children_.end() || (!original->comparison && original->rowComparisons.empty()) || !childCursorFactory_)
        throw DbError("0A000","quantified SQL requires its original prepared child cursor");
    auto [position,inserted]=quantified_.try_emplace(child);
    auto& state=position->second;
    if (inserted || !state.cursor) {
        state.cursor=childCursorFactory_(child->preparedSubquery.get(),row);
        if (!state.cursor) throw DbError("XX000","quantified factory returned no child cursor");
        const auto output=query_->statementOutputs.find(child->preparedSubquery.get());
        const auto& descriptor=state.cursor->descriptor();
        const size_t width = original->rowComparisons.empty() ? 1 : original->rowComparisons.size();
        if (output==query_->statementOutputs.end() || output->second.size()!=width || descriptor.size()!=width ||
            !std::equal(descriptor.begin(), descriptor.end(), output->second.begin(),
                [](const auto& actual, const auto& expected) {
                    return sameQuantifiedType(actual.type, expected.type);
                }))
            throw DbError("XX000","quantified cursor lost its declared descriptor");
        if ((!found->second.correlations.empty() || found->second.runtimeParameters) &&
            !state.cursor->supportsRestart())
            throw DbError("0A000","correlated query source requires a parameterized cursor provider");
    }
    return state;
}

void PreparedQueryExecution::prepareChildCursors() {
    // A cloned site registry describes every original expression, including
    // branches removed by pure root planning. Only actual prepared runtime
    // roots may acquire a child graph: constructing a discarded child's CASE
    // target could otherwise raise an error the root deliberately pruned.
    std::set<const QuantifiedComparisonExpr*> reached;
    for(const auto* root:prepared_)
        visitStructuredValue(compiled_.at(root).get(),[&](const Expr* value) {
            const auto* quantified=dynamic_cast<const QuantifiedComparisonExpr*>(value);
            if(!quantified || !quantified->comparesQueryRows())return;
            const auto mapped=originalSites_.find(quantified);
            const auto* original=mapped==originalSites_.end()?nullptr:
                dynamic_cast<const QuantifiedComparisonExpr*>(mapped->second);
            if(!original || !quantifiedSites_.count(original))
                throw DbError("XX000","prepared quantified expression lost its original site");
            reached.insert(original);
        });
    for(const auto* site:reached)(void)quantifiedState(site,context());
}
void PreparedQueryExecution::closeChildCursors() {
    std::exception_ptr failure;
    const auto close = [&](const std::unique_ptr<PreparedQueryCursor>& cursor) {
        if (cursor) try { cursor->close(); } catch (...) { if (!failure) failure = std::current_exception(); }
    };
    for (auto& site : quantified_) close(site.second.cursor);
    for (auto& site : scalarCursors_) close(site.second);
    if(failure)std::rethrow_exception(failure);
}
void PreparedQueryExecution::releaseQueryCallbacks() {
    queryExecutor_={};childCursorFactory_={};memo_.clear();
}
std::vector<Operator*> PreparedQueryExecution::childPlans(const Expr* scope) const {
    std::set<const Expr*> sites;
    std::function<void(const Expr*)> gather=[&](const Expr* node) {
        if (!node) return;
        if (node->preparedSubquery) { sites.insert(node); return; }
        if(const auto* quantified=dynamic_cast<const QuantifiedComparisonExpr*>(node)) {
            if(quantified->comparesQueryRows())sites.insert(quantified->right.get());
            gather(quantified->left.get());gather(quantified->right.get());
        } else if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(node)) {gather(binary->left.get());gather(binary->right.get());}
        else if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(node))gather(unary->operand.get());
        else if(const auto* cast=dynamic_cast<const CastExpr*>(node))gather(cast->operand.get());
        else if(const auto* conditional=dynamic_cast<const CaseExpr*>(node)) {
            gather(conditional->switchExpr.get());gather(conditional->elseExpr.get());
            for(const auto& arm:conditional->whenClauses){gather(arm.first.get());gather(arm.second.get());}
        } else if(const auto* call=dynamic_cast<const FunctionCallExpr*>(node)) {
            for(const auto& arg:call->args)gather(arg.get());for(const auto& arg:call->namedArgs)gather(arg.value.get());
            for(const auto& key:call->aggregateOrderKeys)gather(key.expr.get());
        } else if(const auto* array=dynamic_cast<const ArrayExpr*>(node))for(const auto& value:array->elements)gather(value.get());
    };
    gather(scope);
    std::vector<Operator*> plans;
    for (const auto& site:quantified_) if((!scope || sites.count(site.first)) && site.second.cursor && site.second.cursor->plan())
        plans.push_back(site.second.cursor->plan());
    for (const auto& site : scalarCursors_)
        if ((!scope || sites.count(site.first)) && site.second->plan()) plans.push_back(site.second->plan());
    return plans;
}

ExprValue PreparedQueryExecution::executeQuantified(const QuantifiedComparisonExpr* compiled,
    const RowContext& row) const {
    const auto mapped=originalSites_.find(compiled);
    const auto* original=mapped==originalSites_.end()?nullptr:dynamic_cast<const QuantifiedComparisonExpr*>(mapped->second);
    if(!original || (!compiled->comparison && compiled->rowComparisons.empty()))
        throw DbError("XX000","quantified expression has no original prepared site");
    const auto* child=original->right.get();
    const auto description=children_.find(child);
    if(description==children_.end())throw DbError("XX000","quantified child belongs to another execution");
    auto& state=quantifiedState(original,row);
    const bool callerDependent=!description->second.correlations.empty() || description->second.runtimeParameters;
    if(callerDependent) {
        state.cursor->close();state.cursor->restart(row);
        state.values.clear();state.hash.clear();state.eof=false;state.hasNull=false;state.hashBuilt=false;
    }
    const bool all=compiled->quantifier==QuantifiedComparisonExpr::Quantifier::All;
    ExprValue answer("boolean",all?"t":"f");
    if (!compiled->rowComparisons.empty()) {
        const auto& record = static_cast<const RowExpr&>(*compiled->left);
        const auto& descriptor = state.cursor->descriptor();
        const auto readRow = [&](std::vector<ExprValue>& output) {
            if (!state.cursor->next(output)) return false;
            if (output.size() != descriptor.size() ||
                !std::equal(output.begin(), output.end(), descriptor.begin(),
                    [](const auto& cell, const auto& column) {
                        return sameQuantifiedType(cell.typeName, column.type);
                    }))
                throw DbError("XX000", "quantified cursor lost its typed row");
            return true;
        };
        std::vector<ExprValue> cells;
        if (compiled->quantifier == QuantifiedComparisonExpr::Quantifier::SingleRow) {
            const auto requireEnd = [&](std::vector<ExprValue>& extra) {
                if (readRow(extra))
                    throw DbError("21000", "more than one row returned by a subquery used as an expression");
                state.cursor->close();
            };
            if (callerDependent) {
                if (!readRow(cells)) {
                    state.cursor->close();
                    return ExprValue("boolean", "", true);
                }
                const auto result = evaluator_.comparePreparedRow(
                    record, cells, compiled->op, compiled->rowComparisons, row);
                requireEnd(cells);
                return result;
            }
            if (state.eof)
                return evaluator_.comparePreparedRow(
                    record, state.rows.front(), compiled->op, compiled->rowComparisons, row);
            // An independent subquery supplies a row once. Start reading it
            // when the comparison first reaches a right-hand field, after
            // evaluating that field's left operand.
            const auto right = [&]() -> const std::vector<ExprValue>& {
                if (!state.eof) {
                    if (readRow(cells)) {
                        std::vector<ExprValue> extra;
                        requireEnd(extra);
                    } else {
                        state.cursor->close();
                        cells.clear();
                        for (const auto& column : descriptor)
                            cells.emplace_back(column.type, "", true);
                    }
                    state.rows.push_back(std::move(cells));
                    state.eof = true;
                }
                return state.rows.front();
            };
            return evaluator_.comparePreparedRow(record, right, compiled->op, compiled->rowComparisons, row);
        }
        bool unknown = false;
        for (size_t i = 0; ; ++i) {
            const auto* current = &cells;
            if (i < state.rows.size()) {
                current = &state.rows[i];
            } else {
                if (state.eof) break;
                if (!readRow(cells)) {
                    state.cursor->close();
                    state.eof = !callerDependent;
                    break;
                }
                if (!callerDependent) {
                    state.rows.push_back(std::move(cells));
                    current = &state.rows.back();
                }
            }
            const auto truth = evaluator_.comparePreparedRow(
                record, *current, compiled->op, compiled->rowComparisons, row);
            if (truth.isNull) unknown = true;
            else if (truth.asBool() != all) {
                answer = truth;
                unknown = false;
                break;
            }
        }
        if (callerDependent) state.cursor->close();
        return unknown ? ExprValue("boolean", "", true) : answer;
    }
    const auto& binding=*compiled->comparison;
    const auto at=[&](size_t ordinal)->const ExprValue* {
        if(ordinal<state.values.size())return &state.values[ordinal];
        if(state.eof)return nullptr;
        std::vector<ExprValue> cells;
        if(!state.cursor->next(cells)) {state.cursor->close();state.eof=true;return nullptr;}
        if(cells.size()!=1 || !sameQuantifiedType(cells.front().typeName, state.cursor->descriptor().front().type))
            throw DbError("XX000","quantified cursor lost its typed output cell");
        state.values.push_back(evaluator_.coerceComparison(binding,cells.front(),false));
        return &state.values.back();
    };
    if(!all && !callerDependent && binding.strict && binding.hashable) {
        if(!state.hashBuilt) {
            for(size_t i=0;;++i) {
                const auto* value=at(i);if(!value)break;
                if(value->isNull)state.hasNull=true;
                else state.hash.emplace(ExprEvaluator::comparisonHashKey(binding,*value,false),i);
            }
            state.hashBuilt=true;
        }
        // Empty hashed SQL RHS also skips the left expression altogether.
        if(state.values.empty())return answer;
        const auto left=evaluator_.coerceComparison(binding,evaluator_.eval(compiled->left.get(),row),true);
        if(left.isNull)return ExprValue("boolean","",true);
        const auto range=state.hash.equal_range(ExprEvaluator::comparisonHashKey(binding,left,true));
        for(auto item=range.first;item!=range.second;++item) {
            const auto match=evaluator_.comparePrepared(binding,left,state.values[item->second]);
            if(!match.isNull && match.asBool())return ExprValue("boolean","t");
        }
        // The resolved strict builtin comparator remains authoritative for
        // mixed representations. This fallback never reexecutes a RHS row.
        for(const auto& value:state.values)if(!value.isNull && evaluator_.comparePrepared(binding,left,value).asBool())
            return ExprValue("boolean","t");
        return state.hasNull?ExprValue("boolean","",true):answer;
    }
    bool unknown=false;
    for(size_t i=0;;++i) {
        const auto* right=at(i);if(!right)break;
        // Scan-mode PostgreSQL evaluates its left test expression per RHS
        // tuple, including cached tuples; an empty child never evaluates it.
        const auto left=evaluator_.eval(compiled->left.get(),row);
        const auto truth=evaluator_.comparePrepared(binding,left,*right);
        if(truth.isNull)unknown=true;
        else if(truth.asBool()!=all) {answer=ExprValue("boolean",all?"f":"t");unknown=false;break;}
    }
    if(callerDependent)state.cursor->close();
    return unknown?ExprValue("boolean","",true):answer;
}

static ExprValue collectSubqueryArray(const LiteralExpr& expression, const QueryOutputColumn& input,
                                     PreparedQueryCursor& cursor) {
    if (!expression.arraySubqueryType)
        throw DbError("XX000", "ARRAY subquery lacks its bound type");
    const bool stacked = expression.arraySubqueryType->actualOid == input.typeOid;
    const auto inputType = ExprHelper::canonicalResultTypeName(input.type);
    std::vector<ExprValue> row;
    std::vector<ExprValue> elements;
    std::vector<DatumArrayDimension> dimensions;
    int32_t length = 0;
    while (cursor.next(row)) {
        checkForQueryInterrupt();
        if (row.size() != 1 || (row.front().typeName != input.type &&
            ExprHelper::canonicalResultTypeName(row.front().typeName) != inputType))
            throw DbError("XX000", "ARRAY subquery cursor lost its declared column");
        if (length == INT32_MAX) throw DbError("54000", "array size exceeds the maximum allowed");
        if (stacked) {
            if (row.front().isNull) throw DbError("22004", "cannot accumulate null arrays");
            const auto shape = compound_value_detail::arrayDimensions(row.front());
            if (shape.empty()) throw DbError("2202E", "cannot accumulate empty arrays");
            if (shape.size() >= 6) throw DbError("54000", "number of array dimensions exceeds the maximum allowed (6)");
            if (dimensions.empty()) dimensions = shape;
            else if (!std::equal(dimensions.begin(), dimensions.end(), shape.begin(), shape.end(),
                [](const auto& a, const auto& b) { return a.length == b.length && a.lower == b.lower; }))
                throw DbError("2202E", "cannot accumulate arrays of different dimensionality");
            auto slice = compound_value_detail::elements(row.front());
            if (slice.size() > static_cast<size_t>(INT32_MAX) - elements.size())
                throw DbError("54000", "array size exceeds the maximum allowed");
            elements.insert(elements.end(), std::make_move_iterator(slice.begin()), std::make_move_iterator(slice.end()));
        } else {
            elements.push_back(std::move(row.front()));
        }
        ++length;
    }
    if (length) dimensions.insert(dimensions.begin(), {length, 1});
    ExprValue result(expression.typeName, compound_value_detail::render(elements, dimensions));
    compound_value_detail::attach(result, std::move(elements), std::move(dimensions), expression.arraySubqueryType);
    return result;
}

ExprValue PreparedQueryExecution::executeChild(const Expr* expression, const RowContext& row) const {
    const Expr* consumer = expression;
    const auto* call = dynamic_cast<const FunctionCallExpr*>(expression);
    const bool existence = call && call->schema.empty() && SQLParser::toLower(call->funcName) == "exists" &&
        call->args.size() == 1 && call->args.front()->preparedSubquery;
    if (existence) expression = call->args.front().get();
    const auto found = children_.find(expression);
    if (found == children_.end()) throw DbError("XX000", "scalar child belongs to another execution");
    const Child& child = found->second;
    const bool memoizable = child.correlations.empty() && !child.runtimeParameters;
    if (memoizable) {
        const auto cached = memo_.find(consumer);
        if (cached != memo_.end()) return cached->second;
    }
    const auto* literal = dynamic_cast<const LiteralExpr*>(expression);
    const bool array = literal && literal->arraySubquery;
    if (array && !childCursorFactory_)
        throw DbError("0A000", "ARRAY subquery requires a prepared query cursor");
    if (childCursorFactory_ && (existence || array || cursorOwnsScalarChildren_ ||
        (!queryExecutor_ && !engine_->hasPlpgsqlQueryExecutor()))) {
        const Stmt* statement = expression->preparedSubquery.get();
        const auto output = query_->statementOutputs.find(statement);
        if (output == query_->statementOutputs.end() || (!existence && output->second.size() != 1))
            throw DbError("42601", "subquery must return only one column");
        const bool mayReuse = !memoizable && !array;
        std::unique_ptr<PreparedQueryCursor> fresh;
        PreparedQueryCursor* cursor = nullptr;
        if (mayReuse) {
            const auto retained = scalarCursors_.find(expression);
            if (retained != scalarCursors_.end()) {
                if (retained->second->canReuseScalarPlan()) cursor = retained->second.get();
                else scalarCursors_.erase(retained);
            }
        }
        try {
            if (cursor) {
                cursor->restart(row);
            } else {
                fresh = childCursorFactory_(statement, row);
                if (!fresh) throw DbError("XX000", "prepared child cursor factory returned no cursor");
                cursor = fresh.get();
                if (mayReuse && cursor->canReuseScalarPlan()) {
                    auto [retained, inserted] = scalarCursors_.try_emplace(expression);
                    if (inserted) retained->second = std::move(fresh);
                }
            }
            const auto& descriptor = cursor->descriptor();
            if (existence) {
                if (descriptor.size() != output->second.size())
                    throw DbError("XX000", "EXISTS cursor lost its declared descriptor");
                std::vector<ExprValue> values;
                const bool present = cursor->next(values);
                if (present && values.size() != descriptor.size())
                    throw DbError("XX000", "EXISTS cursor lost its structured width");
                cursor->close();
                const ExprValue result("boolean", present ? "t" : "f", false);
                if (memoizable) memo_.emplace(consumer, result);
                return result;
            }
            if (descriptor.size() != 1 || (array && descriptor.front().typeOid != output->second.front().typeOid) ||
                ExprHelper::canonicalResultTypeName(descriptor.front().type) !=
                    ExprHelper::canonicalResultTypeName(output->second.front().type))
                throw DbError("XX000", "prepared child cursor lost its declared descriptor");
            if (array) {
                auto result = collectSubqueryArray(*literal, descriptor.front(), *cursor);
                cursor->close();
                if (memoizable) memo_.emplace(expression, result);
                return result;
            }
            std::vector<ExprValue> values;
            ExprValue result(output->second.front().type, "", true);
            if (cursor->next(values)) {
                if (values.size() != 1 ||
                    ExprHelper::canonicalResultTypeName(values.front().typeName) !=
                        ExprHelper::canonicalResultTypeName(descriptor.front().type))
                    throw DbError("XX000", "prepared child cursor lost its structured width or type");
                result = values.front();
                if (cursor->next(values))
                    throw DbError("21000", "more than one row returned by a subquery used as an expression");
            }
            cursor->close();
            if (memoizable) memo_.emplace(expression, result);
            return result;
        } catch (...) {
            // A close failure cannot replace the actual scalar/cardinality
            // failure. The factory's cursor must make close idempotent.
            const auto failure = std::current_exception();
            try { if (cursor) cursor->close(); } catch (...) {}
            std::rethrow_exception(failure);
        }
    }
    if (queryExecutor_) {
        const Stmt* statement = expression->preparedSubquery.get();
        const auto output = query_->statementOutputs.find(statement);
        if (output == query_->statementOutputs.end() || (!existence && output->second.size() != 1))
            throw DbError("42601", "subquery must return only one column");
        const auto rows = queryExecutor_(statement, row, existence ? 1 : 2);
        if (existence) {
            const ExprValue result("boolean", rows.empty() ? "f" : "t", false);
            if (memoizable) memo_.emplace(consumer, result);
            return result;
        }
        if (rows.size() > 1)
            throw DbError("21000", "more than one row returned by a subquery used as an expression");
        ExprValue result(output->second.front().type, "", true);
        if (!rows.empty()) {
            if (rows.front().size() != 1) throw DbError("XX000", "scalar child lost its structured width");
            result = rows.front().front();
        }
        if (memoizable) memo_.emplace(expression, result);
        return result;
    }
    if (existence) throw DbError("0A000", "EXISTS requires its prepared child cursor or row receiver");
    PreparedQuery adapter;
    adapter.source = query_->source.substr(child.begin, child.end - child.begin);
    adapter.parameters = query_->parameters;
    for (const auto& use : query_->uses) {
        if (use.begin < child.begin || use.end > child.end) continue;
        if (use.slot >= adapter.parameters.size()) throw DbError("XX000", "child parameter has no declared cell");
        const auto& parameter = row.parameter(use.slot);
        if (ExprHelper::canonicalResultTypeName(parameter.typeName) !=
            ExprHelper::canonicalResultTypeName(adapter.parameters[use.slot].typeName))
            throw DbError("XX000", "child parameter cell has an unexpected declared type");
        adapter.parameters[use.slot] = parameter;
        adapter.uses.push_back({use.begin - child.begin, use.end - child.begin, use.slot});
    }
    for (const auto& alias : query_->projectionAliases)
        if (alias.first >= child.begin && alias.first <= child.end)
            adapter.projectionAliases.emplace_back(alias.first - child.begin, alias.second);
    for (const auto* column : child.correlations) {
        const auto& binding = *column->binding;
        ExprValue cell = readSourceColumn(row,binding.sourceOrdinal,binding.columnOrdinal,column);
        const auto type = ExprHelper::canonicalResultTypeName(binding.declaredType);
        if (ExprHelper::canonicalResultTypeName(cell.typeName) != type)
            throw DbError("XX000", "correlated runtime cell has an unexpected declared type");
        cell.typeName = type;
        const size_t slot = adapter.parameters.size();
        adapter.parameters.push_back(std::move(cell));
        adapter.uses.push_back({column->sourceBegin - child.begin, column->sourceEnd - child.begin, slot});
    }
    for (const auto& alias : child.aliases)
        adapter.projectionAliases.emplace_back(alias.first - child.begin, alias.second);
    // Keep the existing embedding host's rendered-SQL contract, but never
    // make that rendering the actual native typed child's executable input.
    // The original Binder's parameter roles, source metadata, namespace and
    // real runtime caller cells cross this boundary together.
    ExprValue result = engine_->executeScalarSubquery(database_, adapter.legacySql(),
        query_, expression->preparedSubquery.get(), row);
    // Failed executions are not cached, and structured SQL NULL is retained.
    if (memoizable) memo_.emplace(expression, result);
    return result;
}

void PreparedQueryExecution::indexExpression(const Expr* expression, const Stmt* owner) {
    if (!expression) return;
    const auto inserted = owners_.emplace(expression, owner);
    if (!inserted.second) throw DbError("XX000", "prepared expression has multiple statement owners");
    if (expression->preparedSubquery) {
        indexStatement(expression->preparedSubquery.get(), owner); return;
    }
    const auto value = [&](const ExprPtr& node) { indexExpression(node.get(), owner); };
    if (const auto* node = dynamic_cast<const UnaryOpExpr*>(expression)) value(node->operand);
    else if (const auto* node = dynamic_cast<const BinaryOpExpr*>(expression)) { value(node->left); value(node->right); }
    else if (const auto* node = dynamic_cast<const QuantifiedComparisonExpr*>(expression)) { value(node->left); value(node->right); }
    else if (const auto* node = dynamic_cast<const CastExpr*>(expression)) value(node->operand);
    else if (const auto* node = dynamic_cast<const CaseExpr*>(expression)) {
        value(node->switchExpr); value(node->elseExpr);
        for (const auto& arm : node->whenClauses) { value(arm.first); value(arm.second); }
    } else if (const auto* node = dynamic_cast<const FunctionCallExpr*>(expression)) {
        for (const auto& arg : node->args) value(arg);
        for (const auto& arg : node->namedArgs) value(arg.value);
        value(node->filter);
        for (const auto& key : node->aggregateOrderKeys) value(key.expr);
        for (const auto& arg : node->over.partitionBy) value(arg);
        for (const auto& arg : node->over.orderBy) value(arg.first);
        value(node->over.frameStart); value(node->over.frameEnd);
    } else if (const auto* node = dynamic_cast<const ArrayExpr*>(expression)) for (const auto& arg : node->elements) value(arg);
    else if (const auto* node = dynamic_cast<const RowExpr*>(expression)) for (const auto& arg : node->elements) value(arg);
}

void PreparedQueryExecution::indexStatement(const Stmt* statement, const Stmt* parent) {
    if (!statement) return;
    if (!parents_.emplace(statement, parent).second)
        throw DbError("XX000", "prepared statement has multiple owners");
    const auto value = [&](const ExprPtr& expression) { indexExpression(expression.get(), statement); };
    const auto items = [&](const std::vector<SelectItem>& list) { for (const auto& item : list) value(item.expr); };
    const auto window = [&](const WindowDef& def) {
        for (const auto& expr : def.partitionBy) value(expr);
        for (const auto& expr : def.orderBy) value(expr.first);
        value(def.frameStart); value(def.frameEnd);
    };
    std::function<void(const FromItem*)> from = [&](const FromItem* item) {
        if (!item) return;
        indexStatement(item->subquery.get(), statement); value(item->joinCondition);
        if (item->tableSample) {
            for (const auto& argument : item->tableSample->arguments) value(argument);
            value(item->tableSample->repeatable);
        }
        from(item->left.get()); from(item->right.get());
    };
    if (const auto* node = dynamic_cast<const WithStmt*>(statement)) {
        for (const auto& cte : node->ctes) indexStatement(cte.query.get(), statement);
        indexStatement(node->statement.get(), statement);
    } else if (const auto* node = dynamic_cast<const SelectStmt*>(statement)) {
        for (const auto& cte : node->ctes) indexStatement(cte.query.get(), statement);
        indexStatement(node->setOpLhs.get(), statement); indexStatement(node->setOpRhs.get(), statement);
        items(node->selectList); from(node->fromClause.get()); value(node->whereClause); value(node->having);
        for (const auto& expr : node->groupBy) value(expr);
        for (const auto& elem : node->groupByElems) for (const auto& expr : elem.exprs) value(expr);
        for (const auto& expr : node->distinctOn) value(expr);
        for (const auto& order : node->orderBy) value(order.expr);
        for (const auto& row : node->valuesRows) for (const auto& expr : row) value(expr);
        value(node->limitExpr); value(node->offsetExpr);
        for (const auto& def : node->windowDefs) window(def);
    } else if (const auto* node = dynamic_cast<const InsertStmt*>(statement)) {
        for (const auto& row : node->values) for (const auto& expr : row) value(expr);
        indexStatement(node->selectSource.get(), statement);
        for (const auto& expr : node->preparedDefaults) value(expr.second);
        value(node->conflictTargetPredicate);
        for (const auto& expr : node->conflictUpdateSet) value(expr.second);
        value(node->conflictWhere); items(node->returning);
    } else if (const auto* node = dynamic_cast<const UpdateStmt*>(statement)) {
        for (const auto& expr : node->setClauses) value(expr.second);
        from(node->fromClause.get()); value(node->whereClause); items(node->returning);
    } else if (const auto* node = dynamic_cast<const DeleteStmt*>(statement)) {
        from(node->usingClause.get()); value(node->whereClause); items(node->returning);
    } else if (const auto* node = dynamic_cast<const MergeStmt*>(statement)) {
        from(node->source.get()); value(node->joinCondition); items(node->returning);
        for (const auto& branch : node->whenClauses) {
            value(branch.condition);
            for (const auto& assignment : branch.updateSet) value(assignment.second);
            for (const auto& group : branch.updateSubqueries) indexStatement(group.query.get(), statement);
            for (const auto& expr : branch.insertValues) value(expr);
        }
    } else if (const auto* node = dynamic_cast<const ExplainStmt*>(statement)) {
        indexStatement(node->query.get(), statement);
    } else if (const auto* node = dynamic_cast<const CreateTableStmt*>(statement)) {
        indexStatement(node->preparedAsQuery.get(), statement);
        for (const auto& column : node->columns) value(column.defaultValue);
    }
}
} // namespace dbms
