#pragma once

#include "parser/ast.h"

namespace dbms {

inline const BinaryOpExpr* compositeStar(const Expr* expression) {
    const auto* access = dynamic_cast<const BinaryOpExpr*>(expression);
    if (!access || access->op != ".") return nullptr;
    const auto* token = dynamic_cast<const LiteralExpr*>(access->right.get());
    return token && token->value == "*" ? access : nullptr;
}

inline BinaryOpExpr* compositeStar(Expr* expression) {
    return const_cast<BinaryOpExpr*>(compositeStar(static_cast<const Expr*>(expression)));
}

inline bool hasCompositeStar(const std::vector<ExprPtr>& items) {
    for (const auto& item : items) if (compositeStar(item.get())) return true;
    return false;
}

inline bool hasExpandedValues(const SelectStmt& statement) {
    if (statement.command != SqlCommand::Values) return false;
    for (const auto& row : statement.valuesRows) if (hasCompositeStar(row)) return true;
    return false;
}

} // namespace dbms
