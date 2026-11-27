#pragma once

#include "common/DbError.h"
#include "common/PgLsnCodec.h"
#include "expression/ExprEvaluator.h"
#include "expression/common_type.h"
#include "expression/expr_helper.h"
#include "expression/macaddr_input.h"
#include "expression/network_input.h"
#include "parser/query_binding.h"
#include "parser/parser.h"
#include "utils/interval.h"
#include "utils/interval_type.h"
#include "utils/numeric_type.h"
#include <set>

namespace dbms {
namespace assignment_input_detail {

inline bool unknownLiteral(const LiteralExpr* literal) {
    return literal && !literal->preparedSubquery && literal->typeName.empty();
}

inline void intervalLiteral(const LiteralExpr& literal, int32_t modifier = -1,
                            bool array = false) {
    // Decode one actual SQL literal only. No expression folding, stored
    // function lookup, parameters, rows, or scalar children are evaluated.
    ExprEvaluator evaluator;
    CastExpr conversion;
    conversion.typeName = array ? "interval[]" : "interval";
    conversion.typeMods = interval_type_detail::unpack(modifier);
    conversion.operand = std::make_unique<LiteralExpr>(literal);
    // Reuse actual interval input, including valid symbolic infinity, rather
    // than imposing a second finite-only parser contract. The operand is
    // still one genuine literal: no row/routine/query is folded here.
    (void)evaluator.eval(&conversion, RowContext{});
}

inline void declaredIntervalLiteral(const Expr* source) {
    if (!source || source->preparedSubquery) return;
    if (const auto* literal = dynamic_cast<const LiteralExpr*>(source)) {
        if (ExprHelper::canonicalResultTypeName(literal->typeName) == "interval")
            intervalLiteral(*literal);
        return;
    }
    const Expr* operand = nullptr;
    std::string target;
    if (const auto* cast = dynamic_cast<const CastExpr*>(source)) {
        operand = cast->operand.get(); target = cast->typeName;
    } else if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(source);
               binary && SQLParser::toLower(binary->op) == "::") {
        const auto* type = dynamic_cast<const LiteralExpr*>(binary->right.get());
        if (!type) return;
        operand = binary->left.get(); target = type->value;
    } else return;
    // Only unknown-to-interval input conversion belongs to analysis. A CAST
    // of an already typed expression is not evaluated here: even a pure
    // numeric narrowing/division can have a later planning-time error.
    if (ExprHelper::canonicalResultTypeName(target) == "interval") {
        const auto* literal = dynamic_cast<const LiteralExpr*>(operand);
        if (unknownLiteral(literal)) intervalLiteral(*literal);
    }
}

} // namespace assignment_input_detail

// Metadata-only assignment input analysis. The caller must
// resolve all siblings of one VALUES row before this callback, and must not
// bind a later row first. CTE/derived unknown output types must be finalized
// to text; only a direct source leaf retains contextual unknown input.
// Other target types deliberately retain their existing contract. Interval
// arrays use their actual element modifier when validating unknown input.
inline void validateAssignmentInput(const QueryOutputColumn& target,
                                    const Expr* source,
                                    const std::string& sourceType) {
    const auto targetType = ExprHelper::canonicalResultTypeName(target.type);
    if (targetType == "pg_lsn") {
        const auto inputType = ExprHelper::canonicalResultTypeName(sourceType);
        if (!inputType.empty() && inputType != "unknown" && inputType != "pg_lsn")
            throw DbError("42804", "column \"" + target.name +
                "\" is of type pg_lsn but expression is of type " + inputType);
        const auto* literal = dynamic_cast<const LiteralExpr*>(source);
        if ((inputType.empty() || inputType == "unknown") &&
            assignment_input_detail::unknownLiteral(literal) && !literal->value.empty() &&
            literal->value.front() == '\'')
            (void)pg_lsn::require(ExprEvaluator{}.eval(literal, RowContext{}).value);
        return;
    }
    if (targetType == "oid") {
        const auto inputType = common_type_detail::canonical(sourceType);
        if (!common_type_detail::implicit(inputType, targetType))
            throw DbError("42804", "column \"" + target.name + "\" is of type oid but expression is of type " + inputType);
        return;
    }
    if (targetType=="inet" || targetType=="cidr") {
        const auto inputType=ExprHelper::canonicalResultTypeName(sourceType);
        if (inputType.empty() || inputType=="unknown")
            network_input_detail::validateUnknownInput(source,targetType);
        else if (inputType!="inet" && inputType!="cidr")
            throw DbError("42804","column \"" + target.name + "\" is of type " + targetType +
                          " but expression is of type " + inputType);
        return;
    }
    if (targetType=="macaddr" || targetType=="macaddr8") {
        const auto inputType=ExprHelper::canonicalResultTypeName(sourceType);
        if (inputType.empty() || inputType=="unknown")
            macaddr_input_detail::validateUnknownInput(source,targetType);
        else if (inputType!=targetType && inputType!="macaddr" && inputType!="macaddr8")
            throw DbError("42804","column \"" + target.name + "\" is of type " + targetType +
                          " but expression is of type " + inputType);
        return;
    }
    if (targetType == "numeric" || targetType == "numeric[]") {
        const auto type = ExprHelper::canonicalResultTypeName(sourceType);
        const auto* literal = dynamic_cast<const LiteralExpr*>(source);
        if ((type.empty() || type == "unknown") &&
            assignment_input_detail::unknownLiteral(literal) &&
            SQLParser::toLower(literal->value) != "default") {
            // Only direct contextual unknown input is converted at analysis.
            // Typed numeric expressions retain their runtime evaluation order.
            CastExpr conversion;
            conversion.typeName = targetType;
            conversion.typeMods = numeric_type_detail::unpack(target.typeMod);
            conversion.operand = std::make_unique<LiteralExpr>(*literal);
            ExprEvaluator evaluator;
            (void)evaluator.eval(&conversion, RowContext{});
        } else if (!type.empty() && type != "unknown") {
            static const std::set<std::string> numeric = {
                "smallint", "integer", "bigint", "numeric", "real", "double precision"
            };
            const bool array = targetType == "numeric[]";
            const auto element = array && type.size() >= 2 &&
                type.compare(type.size() - 2, 2, "[]") == 0
                ? type.substr(0, type.size() - 2) : type;
            if ((array && (type.size() < 2 || type.compare(type.size() - 2, 2, "[]") != 0)) ||
                (!array && type != element) || !numeric.count(element))
                throw DbError("42804", "column \"" + target.name +
                    "\" is of type " + targetType + " but expression is of type " + type);
        }
        return;
    }
    if (targetType != "interval" && targetType != "interval[]") return;
    const auto type = ExprHelper::canonicalResultTypeName(sourceType);
    if (type.empty() || type == "unknown") {
        const auto* literal = dynamic_cast<const LiteralExpr*>(source);
        if (assignment_input_detail::unknownLiteral(literal)) {
            if (SQLParser::toLower(literal->value) == "default") return;
            assignment_input_detail::intervalLiteral(*literal, target.typeMod, targetType == "interval[]");
        }
        return;
    }
    if (type != targetType)
        throw DbError("42804", "column \"" + target.name +
            "\" is of type " + targetType + " but expression is of type " + type);
    assignment_input_detail::declaredIntervalLiteral(source);
}

} // namespace dbms
