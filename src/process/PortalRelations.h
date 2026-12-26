#pragma once

#include <cstdint>
#include <functional>

namespace dbms {

// DDL looks up the actual table after privilege and name checks. Borrow
// the connection's live portal set for the duration of command execution,
// including nested SQL. The engine never owns a portal or its descriptor.
class PortalRelations {
public:
    using Lookup = std::function<bool(uint32_t, bool)>;

    explicit PortalRelations(const Lookup& lookup) noexcept : previous_(current_) {
        current_ = &lookup;
    }
    ~PortalRelations() { current_ = previous_; }
    PortalRelations(const PortalRelations&) = delete;
    PortalRelations& operator=(const PortalRelations&) = delete;

    static bool active() noexcept { return current_ != nullptr; }
    static bool contains(uint32_t oid, bool inherited = false) {
        return current_ && (*current_)(oid, inherited);
    }

private:
    const Lookup* previous_;
    inline static thread_local const Lookup* current_ = nullptr;
};

} // namespace dbms
