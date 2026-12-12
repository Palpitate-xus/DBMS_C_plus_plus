#pragma once

#include "parser/parser.h"

namespace dbms {

// The parser retains quotes in function names. A qualified or quoted name
// goes through normal routine lookup, even if its spelling is merge_action.
inline bool isMergeAction(const FunctionCallExpr& call) {
    return call.schema.empty() && SQLParser::toLower(call.funcName) == "merge_action";
}

// A byte that cannot be part of a SQL identifier keeps the bound action
// cell out of user namespaces, including aliases that use quotes.
inline const std::string& mergeActionRangeName() {
    static const std::string name(1, '\0');
    return name;
}

} // namespace dbms
