#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace dbms {
// The slash cannot occur in a physical table name. A dropped sequence's
// grants must never be applied to its replacement, even in the same schema.
inline constexpr std::string_view sequencePrivilegePrefix = "sequence/";
inline std::string sequencePrivilegeKey(uint32_t oid) {
    return std::string(sequencePrivilegePrefix) + std::to_string(oid);
}
inline bool isSequencePrivilege(std::string_view key) {
    return key.substr(0, sequencePrivilegePrefix.size()) == sequencePrivilegePrefix;
}
} // namespace dbms
