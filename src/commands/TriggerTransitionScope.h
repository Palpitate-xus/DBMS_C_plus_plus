#pragma once

#include "parser/query_binding.h"

namespace dbms {
class StorageEngine;

// Only the current routine invocation may see a transition alias. A
// qualified name and a called ordinary function use the regular catalog.
std::optional<QueryRelationMetadata> routineTriggerTransition(const StorageEngine&,
    const std::string& database, const std::string& spelling);
} // namespace dbms
