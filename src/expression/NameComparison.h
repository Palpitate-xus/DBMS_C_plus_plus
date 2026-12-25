#pragma once

#include "common/PgNameCodec.h"
#include "parser/ast.h"

namespace dbms::pg_name {

// For IN lists PostgreSQL chooses a type for the constant array, starting
// with the left operand. VARCHAR -> NAME is implicit, but NAME -> VARCHAR
// is assignment-only. TEXT and NAME can both convert implicitly to each other.
enum class ListType { Unknown, Varchar, Text, Name, Unsupported };

inline ListType listType(std::string_view type) {
    if (type == "unknown") return ListType::Unknown;
    if (type == "name") return ListType::Name;
    if (type == "text") return ListType::Text;
    if (type == "varchar" || type == "character varying") return ListType::Varchar;
    return ListType::Unsupported;
}

inline ListType mergeListType(ListType current, ListType next) {
    if (next == ListType::Unsupported || current == ListType::Unknown) return next;
    if (current == ListType::Varchar && next == ListType::Name) return ListType::Name;
    return current;
}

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
