#pragma once

#include "commands/TableManage.h"

namespace dbms {

class Expr;
struct PreparedQuery;
struct QueryColumnBinding;

// Only return intervals when they describe the entire TRUE set of the
// expression on this signed integer column. NULL is tracked separately.
std::optional<StorageEngine::IntegerPartitionFilter> boundIntegerPredicate(
    const Expr*, const QueryColumnBinding&, const PreparedQuery*);
bool matchesIntegerIntervals(const StorageEngine::IntegerPartitionFilter&, int64_t);

} // namespace dbms
