#pragma once

#include "expression/ExprEvaluator.h"
#include "parser/ast.h"

namespace dbms {

// Structural proof only. The caller does not evaluate SQL to infer metadata.
bool constantArrayInput(const Expr* node);

} // namespace dbms
