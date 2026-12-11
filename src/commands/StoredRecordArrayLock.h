#pragma once

#include <optional>
#include <string>

namespace dbms {

struct TableSchema;

// Preserve a row-local predicate over a named record array for the locking
// reader, instead of reducing it to text keys or disjoint compact atoms.
// Callers can drop qualification only after validating it against the
// original SELECT's source occurrence and alias.
std::optional<std::string> storedRecordArrayLockWhere(const TableSchema& table,
    const std::string& sql, bool qualifiersValidated = false);

} // namespace dbms
