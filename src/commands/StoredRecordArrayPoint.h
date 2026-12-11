#pragma once

#include "commands/HeapScanCursor.h"
#include "common/DatumType.h"

#include <optional>

namespace dbms {

class StorageEngine;
struct TableSchema;

struct StoredRecordArrayPoint {
    size_t ordinal;
    std::string column;
    DatumTypePtr declaration;
    std::string value;
};

// Call under the data relation lock after establishing the statement
// snapshot. An engaged result covers every candidate, including an empty
// result. The SQL equality predicate still rechecks the original values.
std::optional<std::vector<HeapScanRow>> readStoredRecordArrayPoint(
    StorageEngine& engine, const std::string& database, const TableSchema& schema,
    const StoredRecordArrayPoint& point, size_t byteBudget);

} // namespace dbms
