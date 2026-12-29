#pragma once

#include "common/DbError.h"
#include "expression/TimestampSessionCast.h"
#include "expression/expr_helper.h"
#include "expression/aggregate_type.h"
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
        return contains(call->filter) || std::any_of(call->aggregateOrderKeys.begin(), call->aggregateOrderKeys.end(),
                [&](const auto& key) { return contains(key.expr); }) ||
            std::any_of(call->args.begin(), call->args.end(), contains) ||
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

inline bool groupingOperationIn(const Expr* expression) {
    return groupingExpressionContains(expression, [](const Expr& node) {
        const auto* call = dynamic_cast<const FunctionCallExpr*>(&node);
        return call && call->schema.empty() && SQLParser::toLower(call->funcName) == "grouping";
    });
}

inline bool joinUsesGrouping(const FromItem* from) {
    return from && from->type == FromItem::Type::Join && (groupingOperationIn(from->joinCondition.get()) ||
        joinUsesGrouping(from->left.get()) || joinUsesGrouping(from->right.get()));
}

// The direct receiver can sort an aggregate already in its output. A
// hidden aggregate or an expression over it needs a bound sort key before
// projection, including when the input is an inheritance tree.
inline bool groupingOrderNeedsProjection(const SelectStmt& select, const Expr* expression) {
    const auto* call = dynamic_cast<const FunctionCallExpr*>(expression);
    const auto plain = [](const FunctionCallExpr* fn) {
        return fn && fn->args.size() == 1 && fn->namedArgs.empty() && !fn->hasOver &&
            !fn->filter && fn->orderBy.empty() && fn->aggregateOrderKeys.empty();
    };
    if (plain(call)) {
        const auto* column = dynamic_cast<const ColumnRefExpr*>(call->args[0].get());
        const auto* literal = dynamic_cast<const LiteralExpr*>(call->args[0].get());
        for (const auto& item : select.selectList) {
            const auto* target = dynamic_cast<const FunctionCallExpr*>(item.expr.get());
            if (!plain(target) || target->schema != call->schema || target->funcName != call->funcName ||
                target->distinct != call->distinct) continue;
            if (column) {
                const auto* key = dynamic_cast<const ColumnRefExpr*>(target->args[0].get());
                if (key && key->column == column->column && key->schema == column->schema &&
                    key->table == column->table && key->isWildcard == column->isWildcard) return false;
            } else if (literal && literal->value == "*") {
                const auto* arg = dynamic_cast<const LiteralExpr*>(target->args[0].get());
                if (arg && arg->value == "*") return false;
            }
        }
    }
    return groupingExpressionContains(expression, [expression](const Expr& node) {
        const auto* fn = dynamic_cast<const FunctionCallExpr*>(&node);
        if (!fn || fn->hasOver || fn->setReturning) return false;
        return (fn != expression && fn->schema.empty() && SQLParser::toLower(fn->funcName) == "grouping") ||
            !aggregate_type_detail::builtinName(fn).empty();
    });
}

inline bool groupingRequiresBinding(const SelectStmt& select) {
    // GROUPING is a query-level operation. Resolve the owner and validate
    // placement even when no GROUP BY clause or input rows are present.
    if (groupingOperationIn(select.whereClause.get()) || joinUsesGrouping(select.fromClause.get()) ||
        groupingOperationIn(select.limitExpr.get()) || groupingOperationIn(select.offsetExpr.get())) return true;
    for (const auto& item : select.selectList) if (groupingOperationIn(item.expr.get())) return true;
    if (groupingOperationIn(select.having.get())) return true;
    if (!select.groupingClause) {
        for (const auto& item : select.orderBy) if (groupingOperationIn(item.expr.get())) return true;
    }
    for (const auto& expr : select.groupBy) if (groupingOperationIn(expr.get())) return true;
    for (const auto& item : select.groupByElems)
        for (const auto& expr : item.exprs) if (groupingOperationIn(expr.get())) return true;
    return false;
}

inline bool usesComposedGroupingInBody(const SelectStmt* select, bool derived = false) {
    if (groupingRequiresBinding(*select)) return true;
    // A statistical aggregate needs a typed transition for both integral
    // and floating inputs, including an ungrouped single result row.
    const auto needsTypedAggregate = [](const Expr* expr) {
        return groupingExpressionContains(expr, [](const Expr& value) {
            const auto* call = dynamic_cast<const FunctionCallExpr*>(&value);
            const auto name = aggregate_type_detail::builtinName(call);
            return aggregate_type_detail::statistical(name) ||
                ((name == "sum" || name == "avg") && call->distinct);
        });
    };
    if (needsTypedAggregate(select->having.get()) ||
        std::any_of(select->selectList.begin(), select->selectList.end(),
            [&](const auto& item) { return needsTypedAggregate(item.expr.get()); }) ||
        std::any_of(select->orderBy.begin(), select->orderBy.end(),
            [&](const auto& item) { return needsTypedAggregate(item.expr.get()); })) return true;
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
                [select](const auto& item) {
                    return groupingProjectionHasWindow(item.expr.get()) || groupingOrderHasRecordArray(item.expr.get()) ||
                        groupingOrderNeedsProjection(*select, item.expr.get()) ||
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
