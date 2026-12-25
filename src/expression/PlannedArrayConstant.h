#pragma once

#include "expression/ExprEvaluator.h"
#include "parser/ast.h"

namespace dbms {

// Structural proof only. The caller does not evaluate SQL to infer metadata.
bool constantArrayInput(const Expr* node);

// Execution-local constant. Keep the typed elements, dimensions and NULL
// bitmap together instead of parsing the display string for every row.
struct PlannedArrayConstant final : LiteralExpr {
    explicit PlannedArrayConstant(ExprValue result) : datum(std::move(result)) {
        typeName = datum.typeName;
    }
    ExprValue datum;
};

} // namespace dbms
