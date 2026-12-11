#pragma once

#include "parser/ast.h"

#include <algorithm>

namespace dbms {

// The direct heap GROUP BY receiver retains its specialized paths unless
// the same SELECT needs a window stage over its grouped output.
inline bool usesComposedGrouping(const Stmt* statement, bool derived = false);

inline bool groupingProjectionHasWindow(const Expr* value) {
    if (!value || value->preparedSubquery) return false;
    const auto hasWindow = [](const auto& arg) { return groupingProjectionHasWindow(arg.get()); };
    if (const auto* call = dynamic_cast<const FunctionCallExpr*>(value)) {
        return call->hasOver || std::any_of(call->args.begin(), call->args.end(), hasWindow) ||
            std::any_of(call->namedArgs.begin(), call->namedArgs.end(), [&](const auto& arg) { return hasWindow(arg.value); });
    }
    if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(value))
        return hasWindow(binary->left) || (binary->op != "::" && binary->op != "COLLATE" && hasWindow(binary->right));
    if (const auto* comparison = dynamic_cast<const QuantifiedComparisonExpr*>(value))
        return hasWindow(comparison->left) || hasWindow(comparison->right);
    if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(value)) return hasWindow(unary->operand);
    if (const auto* cast = dynamic_cast<const CastExpr*>(value)) return hasWindow(cast->operand);
    if (const auto* conditional = dynamic_cast<const CaseExpr*>(value))
        return hasWindow(conditional->switchExpr) || hasWindow(conditional->elseExpr) ||
            std::any_of(conditional->whenClauses.begin(), conditional->whenClauses.end(),
                [&](const auto& arm) { return hasWindow(arm.first) || hasWindow(arm.second); });
    if (const auto* array = dynamic_cast<const ArrayExpr*>(value))
        return std::any_of(array->elements.begin(), array->elements.end(), hasWindow);
    if (const auto* row = dynamic_cast<const RowExpr*>(value))
        return std::any_of(row->elements.begin(), row->elements.end(), hasWindow);
    return false;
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
            std::any_of(select->selectList.begin(), select->selectList.end(),
                [](const auto& item) { return groupingProjectionHasWindow(item.expr.get()); }) ||
            std::any_of(select->orderBy.begin(), select->orderBy.end(),
                [](const auto& item) { return groupingProjectionHasWindow(item.expr.get()); }))) return true;
    return hasGroupedFromChild(select->fromClause.get()) ||
        usesComposedGrouping(select->setOpLhs.get(), true) ||
        usesComposedGrouping(select->setOpRhs.get(), true) ||
        std::any_of(select->ctes.begin(), select->ctes.end(), [](const auto& cte) {
            return usesComposedGrouping(cte.query.get());
        });
}

}  // namespace dbms
