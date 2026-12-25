#pragma once

#include "common/PgNameCodec.h"
#include "parser/ast.h"

namespace dbms::pg_name {

// A direct UNKNOWN string compared with NAME is input to the NAME codec.
// A typed text/varchar expression selects a cross-type operator instead.
inline const LiteralExpr* unknownString(const Expr* expression) {
    const auto* value = dynamic_cast<const LiteralExpr*>(expression);
    if (!value || value->preparedSubquery || value->arraySubquery || value->parenthesizedQuery() ||
        value->analyzedPrimitiveConstant || !value->typeName.empty() || value->value.size() < 2 ||
        value->value.front() != '\'' || value->value.back() != '\'') return nullptr;
    return value;
}

} // namespace dbms::pg_name
