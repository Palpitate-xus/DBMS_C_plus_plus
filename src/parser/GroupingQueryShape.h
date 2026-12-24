#pragma once

#include "common/DbError.h"
#include "expression/TimestampSessionCast.h"
#include "expression/expr_helper.h"
#include "parser/ast.h"

#include <algorithm>
#include <cctype>
#include <string_view>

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

inline bool groupingUsesTemporalTruncation(const Expr* value) {
    return groupingExpressionContains(value, [](const Expr& expr) {
        const auto* call = dynamic_cast<const FunctionCallExpr*>(&expr);
        if (!call) return false;
        // Route candidate syntax only. Whole-query binding, not this probe,
        // chooses the overload or a same-named user function.
        std::string_view name = call->funcName;
        if (const auto dot = name.rfind('.'); dot != std::string_view::npos)
            name.remove_prefix(dot + 1);
        if (name == "\"date_bin\"" || name == "\"date_trunc\"") return true;
        const auto sameName = [&](std::string_view target) {
            return std::equal(name.begin(), name.end(), target.begin(), target.end(),
                [](unsigned char left, char right) { return std::tolower(left) == right; });
        };
        return sameName("date_bin") || sameName("date_trunc");
    });
}

inline bool groupingUsesTimestampComparison(const SelectStmt& select, bool requireBoundTypes) {
    if (!select.groupingClause) return false;
    const auto contains = [&](const Expr* value) {
        return groupingExpressionContains(value, [&](const Expr& node) {
            const auto* comparison = dynamic_cast<const BinaryOpExpr*>(&node);
            if (!comparison || !isTimestampComparisonOperator(comparison->op)) return false;
            const auto type = [](const Expr* operand) -> std::string {
                // This probe also runs on syntax before source binding. A
                // nested unbound column cannot supply an arithmetic type.
                if (groupingExpressionContains(operand, [](const Expr& input) {
                        const auto* column = dynamic_cast<const ColumnRefExpr*>(&input);
                        return column && !column->binding;
                    })) return "unknown";
                try {
                    return ExprHelper::inferParsedInputType(operand);
                } catch (const DbError&) {
                    // Analysis with the real query scope owns diagnostics.
                    return "unknown";
                }
            };
            const auto left = type(comparison->left.get()), right = type(comparison->right.get());
            const auto possibleTime = [](std::string_view type) {
                return type == "unknown" || isLocalTimestampType(type) || isZonedTimestampType(type);
            };
            if (left == "unknown" || right == "unknown")
                return !requireBoundTypes && possibleTime(left) && possibleTime(right);
            return timestampComparisonUsesSessionSettings(left, right);
        });
    };
    return contains(select.having.get()) ||
        std::any_of(select.selectList.begin(), select.selectList.end(),
            [&](const auto& item) { return contains(item.expr.get()); }) ||
        std::any_of(select.orderBy.begin(), select.orderBy.end(),
            [&](const auto& item) { return contains(item.expr.get()); }) ||
        std::any_of(select.groupBy.begin(), select.groupBy.end(),
            [&](const auto& key) { return contains(key.get()); }) ||
        std::any_of(select.groupByElems.begin(), select.groupByElems.end(), [&](const auto& elem) {
            return std::any_of(elem.exprs.begin(), elem.exprs.end(), [&](const auto& key) { return contains(key.get()); });
        });
}

inline bool hasGroupedFromChild(const FromItem* from) {
    return from && (usesComposedGrouping(from->subquery.get(), true) ||
        hasGroupedFromChild(from->left.get()) || hasGroupedFromChild(from->right.get()));
}

inline bool usesComposedGroupingInBody(const SelectStmt* select, bool derived = false) {
    // Even an unused WINDOW declaration can introduce a regular aggregate.
    // Its terms must be bound by the same owner as the SELECT and HAVING.
    if (!select->windowDefs.empty()) return true;
    if (select->groupingClause && (derived || !select->fromClause ||
            select->fromClause->type != FromItem::Type::Table ||
            !select->distinctOn.empty() ||
            groupingUsesTimestampComparison(*select, true) ||
            groupingUsesTemporalTruncation(select->having.get()) ||
            std::any_of(select->groupByElems.begin(), select->groupByElems.end(), [](const auto& elem) {
                return std::any_of(elem.exprs.begin(), elem.exprs.end(),
                    [](const auto& key) { return groupingUsesTemporalTruncation(key.get()); });
            }) ||
            std::any_of(select->groupBy.begin(), select->groupBy.end(),
                [](const auto& key) { return groupingHasRecordConstructor(key.get()) || groupingUsesTemporalTruncation(key.get()); }) ||
            std::any_of(select->selectList.begin(), select->selectList.end(),
                [](const auto& item) {
                    // A key alias or ordinal can refer to this projection.
                    return groupingProjectionHasWindow(item.expr.get()) || groupingHasRecordConstructor(item.expr.get()) ||
                        groupingUsesTemporalTruncation(item.expr.get());
                }) ||
            std::any_of(select->orderBy.begin(), select->orderBy.end(),
                [](const auto& item) {
                    return groupingProjectionHasWindow(item.expr.get()) || groupingOrderHasRecordArray(item.expr.get()) ||
                        groupingUsesTemporalTruncation(item.expr.get());
                }))) return true;
    return hasGroupedFromChild(select->fromClause.get()) ||
        usesComposedGrouping(select->setOpLhs.get(), true) ||
        usesComposedGrouping(select->setOpRhs.get(), true);
}

inline bool usesComposedGrouping(const Stmt* statement, bool derived) {
    const auto* select = dynamic_cast<const SelectStmt*>(statement);
    if (!select) return false;
    return usesComposedGroupingInBody(select, derived) ||
        std::any_of(select->ctes.begin(), select->ctes.end(), [](const auto& cte) {
            return usesComposedGrouping(cte.query.get());
        });
}

}  // namespace dbms
