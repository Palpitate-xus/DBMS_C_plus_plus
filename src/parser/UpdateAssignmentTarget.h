#pragma once

#include "parser/parser.h"

namespace dbms::update_target_detail {

// The parser stores the lexical spelling, not a normalized identifier. A
// quoted column name can itself contain dots; only separate dot tokens are
// field separators. Do not tokenize ordinary targets on the scalar path.
inline std::vector<std::string> path(const std::string& spelling) {
    if (spelling.find('.') == std::string::npos) return {};
    const auto tokens = SQLParser::tokenize(spelling);
    if (tokens.size() < 3) return {};
    std::vector<std::string> fields;
    for (size_t i = 0; i < tokens.size(); i += 2) fields.push_back(tokens[i]);
    return fields;
}

} // namespace dbms::update_target_detail
