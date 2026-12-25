#pragma once

#include "parser/ast.h"

namespace dbms {

struct ExprValue;

// Only an execution-owned copy may cache a converted SQL literal.
struct ArraySliceInput final : CastExpr {
    std::shared_ptr<const ExprValue> literal;
};

// Consecutive brackets form a single subscript operation. Keep supplied
// bounds as children in source order. An absent bound is not a SQL NULL.
struct ArraySliceBounds final : RowExpr {
    struct Axis {
        bool slice = false;
        bool lower = false;
        bool upper = false;
    };
    using Subscripts = std::vector<Axis>;
    static bool isSlice(const Subscripts& axes) {
        for (const auto& axis : axes) if (axis.slice) return true;
        return false;
    }
    Subscripts axes;
    ArraySliceBounds() { constructor = true; }
    std::string toString() const override {
        std::string text;
        size_t pos = 0;
        for (const auto& axis : axes) {
            text += '[';
            if (axis.lower) text += elements.at(pos++)->toString();
            if (axis.slice) text += ':';
            if (axis.upper) text += elements.at(pos++)->toString();
            text += ']';
        }
        return text;
    }
};

// The parser keeps each SET site separate. Binding combines writes to one
// column in statement order and prepends a single reference to the OLD array.
// Each axis consumes its supplied bounds, then each write consumes one RHS.
// Existing row walkers can visit every expression, including parameter sites.
struct ArrayUpdate final : RowExpr {
    using Subscripts = ArraySliceBounds::Subscripts;
    std::vector<Subscripts> writes;
    ArrayUpdate() { constructor = true; }
    static bool isSlice(const Subscripts& axes) { return ArraySliceBounds::isSlice(axes); }
};

} // namespace dbms
