#pragma once

#include "AdvisoryLockManager.h"
#include <optional>
#include <string_view>

struct Session;

namespace dbms {
struct ExprValue;
struct SelectStmt;
class StorageEngine;

struct AdvisoryFunction {
    std::string_view name;
    AdvisoryLockScope scope;
    AdvisoryLockMode mode;
    enum class Action { Lock, Try, Unlock, UnlockAll } action;
    constexpr bool returnsBoolean() const {
        return action == Action::Try || action == Action::Unlock;
    }
    constexpr bool takesKey() const { return action != Action::UnlockAll; }
};

inline constexpr AdvisoryFunction advisoryFunctions[] = {
    {"pg_advisory_lock", AdvisoryLockScope::Session, AdvisoryLockMode::Exclusive, AdvisoryFunction::Action::Lock},
    {"pg_advisory_lock_shared", AdvisoryLockScope::Session, AdvisoryLockMode::Shared, AdvisoryFunction::Action::Lock},
    {"pg_try_advisory_lock", AdvisoryLockScope::Session, AdvisoryLockMode::Exclusive, AdvisoryFunction::Action::Try},
    {"pg_try_advisory_lock_shared", AdvisoryLockScope::Session, AdvisoryLockMode::Shared, AdvisoryFunction::Action::Try},
    {"pg_advisory_xact_lock", AdvisoryLockScope::Transaction, AdvisoryLockMode::Exclusive, AdvisoryFunction::Action::Lock},
    {"pg_advisory_xact_lock_shared", AdvisoryLockScope::Transaction, AdvisoryLockMode::Shared, AdvisoryFunction::Action::Lock},
    {"pg_try_advisory_xact_lock", AdvisoryLockScope::Transaction, AdvisoryLockMode::Exclusive, AdvisoryFunction::Action::Try},
    {"pg_try_advisory_xact_lock_shared", AdvisoryLockScope::Transaction, AdvisoryLockMode::Shared, AdvisoryFunction::Action::Try},
    {"pg_advisory_unlock", AdvisoryLockScope::Session, AdvisoryLockMode::Exclusive, AdvisoryFunction::Action::Unlock},
    {"pg_advisory_unlock_shared", AdvisoryLockScope::Session, AdvisoryLockMode::Shared, AdvisoryFunction::Action::Unlock},
    {"pg_advisory_unlock_all", AdvisoryLockScope::Session, AdvisoryLockMode::Exclusive, AdvisoryFunction::Action::UnlockAll}
};

inline const AdvisoryFunction* advisoryFunction(std::string_view name) {
    if (name.size() < 16 || name.substr(0, 3) != "pg_") return nullptr;
    for (const auto& function : advisoryFunctions)
        if (function.name == name) return &function;
    return nullptr;
}

uint64_t advisoryOwner(Session& session);
ExprValue invokeAdvisory(const AdvisoryFunction&, const std::vector<ExprValue>&, StorageEngine&);
struct AdvisoryProjection {
    std::string column;
    std::string type;
    std::string value;
    bool isNull;
};
std::optional<AdvisoryProjection> simpleAdvisoryProjection(
    const SelectStmt&, Session&, StorageEngine&);
} // namespace dbms
