#pragma once

#include "parser/ast.h"

namespace dbms {

struct ExprValue;

// Only an execution-owned copy may cache a converted SQL literal.
struct ArraySliceInput final : CastExpr {
    std::shared_ptr<const ExprValue> literal;
};

// The parser keeps each SET site separate. Binding combines writes to one
// column in statement order and prepends a single reference to the OLD array.
// Each axis consumes its supplied bounds, then each write consumes one RHS.
// Existing row walkers can visit every expression, including parameter sites.
struct ArrayUpdate final : RowExpr {
    struct Axis {
        bool slice = false;
        bool lower = false;
        bool upper = false;
    };
    using Subscripts = std::vector<Axis>;
    std::vector<Subscripts> writes;
    ArrayUpdate() { constructor = true; }
    static bool isSlice(const Subscripts& axes) {
        for (const auto& axis : axes) if (axis.slice) return true;
        return false;
    }
};

} // namespace dbms
