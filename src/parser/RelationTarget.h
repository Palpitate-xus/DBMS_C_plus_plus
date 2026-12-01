#pragma once

#include <cstddef>
#include <string>
#include <vector>

namespace dbms {

// Parse one PostgreSQL relation expression with optional ONLY or trailing *.
bool parseRelationTarget(const std::vector<std::string>& tokens, std::size_t& pos,
                         std::string& name, bool& only);

} // namespace dbms
