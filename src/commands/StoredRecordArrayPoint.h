#pragma once

#include "commands/HeapScanCursor.h"
#include "common/DatumType.h"

#include <optional>

namespace dbms {

class StorageEngine;
struct TableSchema;
struct Expr;
struct NamedRecordInputCast;

struct BoundStoredRecordArrayLookup {
    uint64_t physicalRelationId;
    size_t ordinal;
    std::string column;
    DatumTypePtr declaration;
    std::vector<const NamedRecordInputCast*> inputs; // owned by the bound statement
};

// Recognize a single-column equality, IN, or OR of those shapes. Do not
// select a partial union or evaluate inputs at binding time.
std::optional<BoundStoredRecordArrayLookup> bindStoredRecordArrayLookup(
    const TableSchema& schema, const Expr* predicate, size_t sourceOrdinal);

// Call under the data relation lock after establishing the statement
// snapshot. An engaged result covers every candidate, including an empty
// result. The original SQL predicate still rechecks the original values.
std::optional<std::vector<HeapScanRow>> readStoredRecordArrayLookup(
    StorageEngine& engine, const std::string& database, const TableSchema& schema,
    const BoundStoredRecordArrayLookup& lookup, size_t byteBudget);

} // namespace dbms
