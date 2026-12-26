#pragma once

#include "common/DbError.h"

namespace dbms {

// The native DML bridge returns a status for duplicate keys. Only clients
// with a structured error handler opt in to an exception for this case.
class ScopedUniqueViolationErrors {
public:
    ScopedUniqueViolationErrors() : previous_(std::exchange(active_, true)) {}
    ~ScopedUniqueViolationErrors() { active_ = previous_; }
    ScopedUniqueViolationErrors(const ScopedUniqueViolationErrors&) = delete;
    ScopedUniqueViolationErrors& operator=(const ScopedUniqueViolationErrors&) = delete;

    static bool active() noexcept { return active_; }

private:
    inline static thread_local bool active_ = false;
    bool previous_;
};

// Own the object identity and the permission-checked detail across statement
// rollback. No catalog lookup or parsing of message text is needed on send.
class UniqueViolation final : public DbError {
public:
    UniqueViolation(std::string schema, std::string table, std::string constraint, std::string detail)
        : DbError("23505", "duplicate key value violates unique constraint \"" + constraint + "\""),
          schema(std::move(schema)), table(std::move(table)),
          constraint(std::move(constraint)), detail(std::move(detail)) {}

    std::string schema;
    std::string table;
    std::string constraint;
    std::string detail;
};

} // namespace dbms
