#pragma once

#include "commands/TableManage.h"

namespace dbms::composite_key_lookup {

// Empty means the predicates do not prove equality on the complete key.
std::map<std::string, std::string> compactValues(
    const TableSchema& table, const std::vector<StorageEngine::Condition>& conditions);

// Storage predicates for a complete target key that safely rejects other rows.
// The original bound WHERE still owns qualification and locked-row rechecks.
std::map<std::string, std::string> boundMutationValues(
    const TableSchema& table, const Expr* predicate, size_t target,
    const PreparedQuery* query = nullptr);

using SourceKeyReader = std::function<std::optional<std::map<std::string, std::string>>(const RowContext&)>;
SourceKeyReader boundMutationSourceKey(const TableSchema& table, const Expr* predicate,
    size_t target, const PreparedQuery& query, const std::vector<size_t>& sources);

} // namespace dbms::composite_key_lookup
