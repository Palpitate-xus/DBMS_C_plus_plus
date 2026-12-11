#pragma once

#include "parser/ast.h"

#include <algorithm>

namespace dbms {

// Keep the direct heap GROUP BY receiver unless the SELECT needs a typed
// stage that the legacy receiver cannot provide.
inline bool usesComposedGrouping(const Stmt* statement, bool derived = false);

template<typename Predicate>
inline bool groupingExpressionContains(const Expr* value, const Predicate& matches) {
    if (!value || value->preparedSubquery) return false;
    if (matches(*value)) return true;
    const auto contains = [&](const auto& arg) { return groupingExpressionContains(arg.get(), matches); };
    if (const auto* call = dynamic_cast<const FunctionCallExpr*>(value)) {
        return std::any_of(call->args.begin(), call->args.end(), contains) ||
            std::any_of(call->namedArgs.begin(), call->namedArgs.end(), [&](const auto& arg) { return contains(arg.value); });
    }
    if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(value))
        return contains(binary->left) || (binary->op != "::" && binary->op != "COLLATE" && contains(binary->right));
    if (const auto* comparison = dynamic_cast<const QuantifiedComparisonExpr*>(value))
        return contains(comparison->left) || contains(comparison->right);
    if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(value)) return contains(unary->operand);
    if (const auto* cast = dynamic_cast<const CastExpr*>(value)) return contains(cast->operand);
    if (const auto* conditional = dynamic_cast<const CaseExpr*>(value))
        return contains(conditional->switchExpr) || contains(conditional->elseExpr) ||
            std::any_of(conditional->whenClauses.begin(), conditional->whenClauses.end(),
                [&](const auto& arm) { return contains(arm.first) || contains(arm.second); });
    if (const auto* array = dynamic_cast<const ArrayExpr*>(value))
        return std::any_of(array->elements.begin(), array->elements.end(), contains);
    if (const auto* row = dynamic_cast<const RowExpr*>(value))
        return std::any_of(row->elements.begin(), row->elements.end(), contains);
    return false;
}

inline bool groupingProjectionHasWindow(const Expr* value) {
    return groupingExpressionContains(value, [](const Expr& expr) {
        const auto* call = dynamic_cast<const FunctionCallExpr*>(&expr);
        return call && call->hasOver;
    });
}

inline bool groupingOrderHasRecordArray(const Expr* value) {
    return groupingExpressionContains(value, [](const Expr& expr) {
        const auto* array = dynamic_cast<const ArrayExpr*>(&expr);
        return array && std::any_of(array->elements.begin(), array->elements.end(), [](const auto& element) {
            return dynamic_cast<const RowExpr*>(element.get()) != nullptr;
        });
    });
}

inline bool groupingHasRecordConstructor(const Expr* value) {
    return groupingExpressionContains(value, [](const Expr& expr) {
        return dynamic_cast<const RowExpr*>(&expr) != nullptr;
    });
}

inline bool hasGroupedFromChild(const FromItem* from) {
    return from && (usesComposedGrouping(from->subquery.get(), true) ||
        hasGroupedFromChild(from->left.get()) || hasGroupedFromChild(from->right.get()));
}

inline bool usesComposedGrouping(const Stmt* statement, bool derived) {
    const auto* select = dynamic_cast<const SelectStmt*>(statement);
    if (!select) return false;
    // Even an unused WINDOW declaration can introduce a regular aggregate.
    // Its terms must be bound by the same owner as the SELECT and HAVING.
    if (!select->windowDefs.empty()) return true;
    if (select->groupingClause && (derived || !select->fromClause ||
            select->fromClause->type != FromItem::Type::Table ||
            !select->distinctOn.empty() ||
            std::any_of(select->groupBy.begin(), select->groupBy.end(),
                [](const auto& key) { return groupingHasRecordConstructor(key.get()); }) ||
            std::any_of(select->selectList.begin(), select->selectList.end(),
                [](const auto& item) {
                    // A key alias or ordinal can refer to this projection.
                    return groupingProjectionHasWindow(item.expr.get()) || groupingHasRecordConstructor(item.expr.get());
                }) ||
            std::any_of(select->orderBy.begin(), select->orderBy.end(),
                [](const auto& item) {
                    return groupingProjectionHasWindow(item.expr.get()) || groupingOrderHasRecordArray(item.expr.get());
                }))) return true;
    return hasGroupedFromChild(select->fromClause.get()) ||
        usesComposedGrouping(select->setOpLhs.get(), true) ||
        usesComposedGrouping(select->setOpRhs.get(), true) ||
        std::any_of(select->ctes.begin(), select->ctes.end(), [](const auto& cte) {
            return usesComposedGrouping(cte.query.get());
        });
}

}  // namespace dbms
