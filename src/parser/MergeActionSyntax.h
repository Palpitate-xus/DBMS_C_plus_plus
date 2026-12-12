#pragma once

#include "parser/parser.h"

namespace dbms {

// The parser retains quotes in function names. A qualified or quoted name
// goes through normal routine lookup, even if its spelling is merge_action.
inline bool isMergeAction(const FunctionCallExpr& call) {
    return call.schema.empty() && SQLParser::toLower(call.funcName) == "merge_action";
}

} // namespace dbms
