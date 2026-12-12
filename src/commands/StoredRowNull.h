#pragma once

#include "commands/TableManage.h"
#include "storage/HeapTupleHeader.h"
#include "storage/PageAllocator.h"
#include "storage/PageWrapper.h"
#include "storage/StoredIntegerField.h"

namespace dbms::detail {

// A consumer already owns this exact physical row's captured bitmap. This
// scope borrows it only until destruction; it never retains a page/allocator
// or changes RID ownership. The caller must keep both arguments alive and
// must prove that the bitmap belongs to the row being decoded.
class ScopedStoredRowNullBitmap {
public:
    ScopedStoredRowNullBitmap(const TableSchema& schema,
                             const std::vector<bool>& nulls) noexcept;
    ~ScopedStoredRowNullBitmap() noexcept;
    ScopedStoredRowNullBitmap(const ScopedStoredRowNullBitmap&) = delete;
    ScopedStoredRowNullBitmap& operator=(const ScopedStoredRowNullBitmap&) = delete;
    ScopedStoredRowNullBitmap(ScopedStoredRowNullBitmap&&) = delete;
    ScopedStoredRowNullBitmap& operator=(ScopedStoredRowNullBitmap&&) = delete;
private:
    const TableSchema* oldSchema_;
    const std::vector<bool>* oldNulls_;
    bool active_;
};

// Capture one tuple's bitmap under the existing scan/schema owner. This does
// not cache across rows or skip the allocator's current-file validation.
inline std::optional<std::vector<bool>> storedRowNullBitmap(
    const StorageEngine& engine, const std::string& database,
    const std::string& table, const TableSchema& schema, int64_t rid) {
    if (schema.formatVersion != DATA_FILE_FORMAT_VERSION || rid <= 0)
        return std::nullopt;
    auto* allocator = engine.getPageAllocator(database, table);
    if (!allocator) return std::nullopt;
    uint32_t pageId = 0;
    uint16_t slotId = 0;
    StorageEngine::decodeRid(rid, pageId, slotId);
    char* buffer = allocator->fetchPage(pageId);
    if (!buffer) return std::nullopt;
    struct Pin {
        PageAllocator* allocator;
        uint32_t page;
        ~Pin() { allocator->unpinPage(page); }
    } pin{allocator, pageId};
    PageWrapper page(buffer, allocator->pageSize(), schema.formatVersion);
    const char* tuple = nullptr;
    size_t length = 0;
    if (!page.read(slotId, tuple, length) || length < sizeof(HeapTupleHeaderData))
        return std::nullopt;
    std::vector<bool> nulls(schema.len(), false);
    for (size_t i = 0; i < schema.len(); ++i)
        if (schema.cols[i].isNull)
            nulls[i] = dbms::isNull(castHeapHeader(tuple), static_cast<int>(i));
    return nulls;
}

// Decode with a captured physical bitmap while preserving virtual-column and
// TOAST handling. The implementation restores nested bindings on all exits.
void decodeStoredRowValues(StorageEngine& engine, const std::string& database,
                          const std::string& raw, const TableSchema& schema,
                          const std::vector<bool>& storedNulls,
                          std::vector<std::string>& values,
                          std::vector<bool>& nulls);

// The scan owns the schema until it closes. Bind field positions once to
// that layout, then decode only the selected values of each visible row.
class StoredRowProjection {
    struct Field {
        size_t column;
        size_t variable;
        std::optional<StoredIntegerField> integer;
    };
    const TableSchema* schema_;
    size_t fixedSize_, variableCount_;
    std::vector<Field> fields_;

    explicit StoredRowProjection(const TableSchema& schema);

public:
    static std::optional<StoredRowProjection> bind(const TableSchema&, const std::set<std::string>& selected);
    bool decode(StorageEngine&, const std::string& database, const std::string& raw,
                const std::vector<bool>& storedNulls, std::vector<std::string>& values,
                std::vector<bool>& nulls) const;
};

// A single-row caller can bind and decode in one call.
bool decodeStoredRowProjection(StorageEngine& engine,
                               const std::string& database,
                               const std::string& raw,
                               const TableSchema& schema,
                               const std::vector<bool>& storedNulls,
                               const std::set<std::string>& selected,
                               std::vector<std::string>& values,
                               std::vector<bool>& nulls);

// Prepared physical-input role: virtual cells are opaque positional
// placeholders, never computed values or an absent-row/SQL-NULL signal.
// Only the connected prepared source may use these inputs; setSourceInputs
// installs its genuine frozen generated reads and explicit row presence.
// The original full-row decoder above remains unchanged for full consumers.
void decodeStoredRowInputs(StorageEngine& engine, const std::string& database,
                          const std::string& raw, const TableSchema& schema,
                          const std::vector<bool>& storedNulls,
                          std::vector<std::string>& values,
                          std::vector<bool>& nulls,
                          const std::vector<bool>& projectedColumns = {});

// A bound physical source can share the logical element declaration without
// turning the raw array or its storage generation markers into SQL values.
DatumTypePtr storedRecordArrayElementDeclaration(
    const TableSchema& schema, size_t ordinal, const DatumTypePtr& type);
std::string readStoredProjectionText(
    StorageEngine& engine, const std::string& database, const TableSchema& schema,
    size_t ordinal, const std::string& raw);
std::optional<std::string> readStoredRecordArrayElement(
    StorageEngine& engine, const std::string& database, const TableSchema& schema,
    size_t ordinal, const std::string& raw, const std::vector<int32_t>& subscripts);

// A scan/decoder already owns this physical schema under its relation lock.
// Reading the tuple bitmap must not re-resolve domains or reload the catalog
// for every cell. Unbound native callers still resolve their schema first.
inline bool storedRowColumnIsNull(const StorageEngine& engine,
                                 const std::string& database,
                                 const std::string& table,
                                 const TableSchema& schema,
                                 int64_t rid, size_t column) {
    if (column >= schema.len() || !schema.cols[column].isNull) return false;
    auto* allocator = engine.getPageAllocator(database, table);
    if (!allocator) return false;
    uint32_t pageId = 0;
    uint16_t slotId = 0;
    StorageEngine::decodeRid(rid, pageId, slotId);
    char* buffer = allocator->fetchPage(pageId);
    if (!buffer) return false;
    struct Pin {
        PageAllocator* allocator;
        uint32_t page;
        ~Pin() { allocator->unpinPage(page); }
    } pin{allocator, pageId};
    PageWrapper page(buffer, allocator->pageSize(), schema.formatVersion);
    const char* tuple = nullptr;
    size_t length = 0;
    return page.read(slotId, tuple, length) &&
        schema.formatVersion == DATA_FILE_FORMAT_VERSION &&
        length >= sizeof(HeapTupleHeaderData) &&
        dbms::isNull(castHeapHeader(tuple), static_cast<int>(column));
}

} // namespace dbms::detail
