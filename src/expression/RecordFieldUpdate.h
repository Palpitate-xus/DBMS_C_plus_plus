#pragma once

#include "parser/ast.h"

namespace dbms {

// A bound UPDATE assignment, never emitted by the SQL expression parser.
// The first child is the OLD column; remaining children are converted RHS
// values in SQL order. Keep all children in RowExpr for existing expression
// walkers (read demand, correlated expressions, and parameters).
struct RecordFieldUpdate final : RowExpr {
    std::vector<std::vector<size_t>> paths;
    RecordFieldUpdate() { constructor = true; }
};

// Assignment limits must not silently truncate non-space characters as an
// explicit varchar(n) cast may do.
struct RecordFieldAssignmentCast final : CastExpr {
    size_t characterLimit = 0;
};

} // namespace dbms
