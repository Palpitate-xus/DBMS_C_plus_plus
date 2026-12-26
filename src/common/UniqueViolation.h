#pragma once

#include "common/DbError.h"

#include <memory>
#include <vector>

struct Session;

namespace dbms {

struct TableSchema;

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

// Keep the normal status return through lock release, COPY cleanup and
// commit/rollback. A nested protocol operation owns a separate diagnostic.
class ScopedUniqueViolationErrors {
public:
    explicit ScopedUniqueViolationErrors(Session& session)
        : session_(session), previous_(std::exchange(current_, this)) {}
    ~ScopedUniqueViolationErrors() { current_ = previous_; }
    ScopedUniqueViolationErrors(const ScopedUniqueViolationErrors&) = delete;
    ScopedUniqueViolationErrors& operator=(const ScopedUniqueViolationErrors&) = delete;

    static bool active() noexcept { return current_ != nullptr; }
    struct DeferredWriter {
        const std::string& role;
        bool rowSecurity;
    };

    static void record(const std::string& database, const TableSchema& table,
                       const std::string& constraint, const std::vector<size_t>& columns,
                       const std::vector<std::string>& values, const DeferredWriter* writer = nullptr) noexcept;

    static void recordNamed(const std::string& database, const TableSchema& table,
                            const std::string& constraint, const std::vector<std::string>& columns,
                            const std::vector<std::string>& values, const DeferredWriter* writer = nullptr) noexcept;

    std::shared_ptr<const UniqueViolation> take() noexcept { return std::move(error_); }

private:
    inline static thread_local ScopedUniqueViolationErrors* current_ = nullptr;
    Session& session_;
    ScopedUniqueViolationErrors* previous_;
    std::shared_ptr<const UniqueViolation> error_;
};

} // namespace dbms
