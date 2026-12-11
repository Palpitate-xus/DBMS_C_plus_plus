#pragma once

#include <string>
#include <unordered_set>
#include <vector>

struct Session;

namespace dbms {

class StorageEngine;

// An explicit LOCK TABLE covers the stored hierarchy, independently of
// whether a data query can access another session's temporary child.
std::vector<std::string> storedInheritanceDescendantsForLock(
    StorageEngine& engine, const std::string& database, const std::string& parent);

// Return qualified SQL names for ordinary inheritance descendants of storage roots.
std::vector<std::string> additionalInheritedRelationNames(
    Session& session, const std::vector<std::string>& roots,
    const std::unordered_set<std::string>& resolved);

} // namespace dbms
