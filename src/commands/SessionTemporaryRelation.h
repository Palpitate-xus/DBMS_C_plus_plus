#pragma once

#include "utils/Session.h"

#include <string>
#include <string_view>

namespace dbms::session_temp {

// Keep this exact format shared by table creation, startup cleanup and
// inheritance traversal. A lookalike ordinary name is not a temp table.
inline std::string_view physicalPrefix(std::string_view name) {
    constexpr std::string_view prefix = "__tmp_";
    if (name.substr(0, prefix.size()) != prefix) return {};
    const auto separator = name.find('_', prefix.size());
    if (separator == name.npos || separator == prefix.size() || separator + 1 >= name.size()) return {};
    for (auto i = prefix.size(); i < separator; ++i)
        if (name[i] < '0' || name[i] > '9') return {};
    return name.substr(0, separator + 1);
}

class RelationVisibility {
public:
    explicit RelationVisibility(const Session* session)
        : session_(session), prefix_(session ? tempTablePrefix(*session, "") : std::string()) {}

    bool includes(std::string_view physical) const {
        const auto prefix = physicalPrefix(physical);
        if (prefix.empty()) return true;
        if (prefix != prefix_) return false;
        const std::string logical(physical.substr(prefix.size()));
        return session_->tempTables.count(logical) || session_->transientTempTables.count(logical);
    }

private:
    const Session* session_;
    std::string prefix_;
};

} // namespace dbms::session_temp
