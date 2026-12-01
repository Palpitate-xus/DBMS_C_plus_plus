#pragma once

#include <string>
#include <unordered_set>
#include <vector>

struct Session;

namespace dbms {

// Return qualified SQL names for ordinary inheritance descendants of storage roots.
std::vector<std::string> additionalInheritedRelationNames(
    Session& session, const std::vector<std::string>& roots,
    const std::unordered_set<std::string>& resolved);

} // namespace dbms
