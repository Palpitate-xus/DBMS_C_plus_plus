#include "executor/ExecutionPlan.h"
#include "catalog/type_registry.h"
#include "commands/HeapScanBatch.h"
#include "storage/HeapTupleHeader.h"
#include "test_utils.h"

#include <cassert>
#include <iostream>
#include <future>
#include <malloc.h>

extern dbms::StorageEngine g_engine;

static size_t liveBytes() {
    const auto info = mallinfo2();
    return info.uordblks + info.hblkhd;
}

int main() {
    using namespace dbms;
    TypeRegistry::instance().bootstrap();
    const auto database = testDbPath("table_scan_streaming");
    assert(g_engine.createDatabase(database, "utf8") == DBStatus::OK);
    TableSchema schema;
    schema.tablename = "rows";
    schema.formatVersion = DATA_FILE_FORMAT_VERSION;
    schema.append(makeIntColumn("id", false, 2));
    schema.append(makeTextColumn("payload", true));
    assert(g_engine.createTable(database, schema) == DBStatus::OK);
    constexpr size_t count = 192, width = 16384;
    const auto payload = [](size_t id) {
        if (id % 23 == 0) return std::optional<std::string>{};
        if (id % 29 == 0) return std::optional<std::string>("");
        if (id % 31 == 0) return std::optional<std::string>("NULL");
        return std::optional<std::string>(std::string(width, 'a' + id % 23));
    };
    assert(g_engine.beginTransaction(database) == DBStatus::OK);
    for (size_t id = 0; id < count; ++id)
        assert(g_engine.insertRow(database, schema.tablename,
            {{"id", std::to_string(id)}, {"payload", payload(id)}}) == DBStatus::OK);
    assert(g_engine.commitTransaction() == DBStatus::OK);
    schema = g_engine.getTableSchema(database, schema.tablename);
    // Warm the real heap/TOAST pools without keeping any row strings.
    assert(g_engine.forEachRow(database, schema.tablename,
        [&](uint32_t, uint16_t, const char* data, size_t length) {
            bool ok = false;
            (void)g_engine.resolveToastValues(database, schema.tablename,
                                             std::string(data, length), schema, &ok);
            assert(ok);
        }));
    StorageEngine::unbindNullRow();
    size_t controls = 0, failures = 0;
    const auto check = [&](const char* label, bool passed) {
        ++controls; failures += !passed;
        std::cout << "TABLE_SCAN " << label << " passed=" << passed << '\n';
    };
    auto& locks = g_engine.getLockManager();
    auto canWritePage = [&](uint32_t page) {
        return std::async(std::launch::async, [&locks, &database, &schema, page] {
            if (!locks.pageLockExclusiveNoWait(database, schema.tablename, page)) return false;
            locks.pageUnlock(database, schema.tablename, page);
            return true;
        }).get();
    };
    const auto checkNested = [&](const char* label, const auto& inner) {
        uint32_t held = 0;
        assert(g_engine.forEachRow(database, schema.tablename,
            [&](uint32_t page, uint16_t slot, const char*, size_t) {
                if (held) return;
                held = page;
                check("outer scan protects row bytes", !canWritePage(page));
                inner(page, slot);
                check(label, !canWritePage(page));
            }));
        check("outer scan releases its own lock", held && canWritePage(held));
    };
    checkNested("nested table scan preserves outer page", [&](uint32_t, uint16_t) {
        size_t visits = 0;
        assert(g_engine.forEachRow(database, schema.tablename,
            [&](uint32_t, uint16_t, const char*, size_t) { ++visits; }));
        assert(visits == count);
    });
    checkNested("nested index fetch preserves outer page", [&](uint32_t page, uint16_t slot) {
        std::string bytes;
        assert(g_engine.readIndexedRowByRid(database, schema.tablename,
            StorageEngine::encodeRid(page, slot), bytes, schema));
    });
    checkNested("nested cursor preserves outer page", [&](uint32_t, uint16_t) {
        auto cursor = g_engine.beginHeapScan(database, schema.tablename, schema);
        HeapScanRow result;
        assert(cursor && cursor->next(result));
    });

    checkNested("nested page range preserves outer page", [&](uint32_t page, uint16_t) {
        size_t visits = 0;
        assert(g_engine.forEachRowPageRange(database, schema.tablename, page, page + 1,
            [&](uint32_t, uint16_t, const char*, size_t) { ++visits; }));
        assert(visits > 0);
    });
    struct StopRange {};
    uint32_t interrupted = 0;
    try {
        g_engine.forEachRowPageRange(database, schema.tablename, 1, 2,
            [&](uint32_t page, uint16_t, const char*, size_t) { interrupted = page; throw StopRange{}; });
    } catch (const StopRange&) {}
    const bool released = interrupted && canWritePage(interrupted);
    check("throwing range callback releases its page", released);
    if (!released && interrupted) locks.pageUnlock(database, schema.tablename, interrupted);

    std::vector<int64_t> identities;
    assert(g_engine.forEachRow(database, schema.tablename,
        [&](uint32_t page, uint16_t slot, const char*, size_t) {
            identities.push_back(StorageEngine::encodeRid(page, slot));
        }));
    assert(identities.size() == count);
    for (const auto mode : {HeapScanBatch::Mode::Count, HeapScanBatch::Mode::Tuples}) {
        auto cursor = g_engine.beginHeapScan(database, schema.tablename, schema);
        auto* pages = dynamic_cast<BatchHeapScanCursor*>(cursor.get());
        assert(pages);
        HeapScanBatch batch(mode);
        size_t visible = 0, nonempty = 0;
        while (pages->nextPage(batch)) {
            if (!batch.visible) continue;
            ++nonempty;
            if (mode == HeapScanBatch::Mode::Count) {
                assert(batch.page.empty() && batch.tuples.empty());
                visible += batch.visible;
                continue;
            }
            assert(batch.tuples.size() == batch.visible);
            for (const auto& item : batch.tuples) {
                assert(item.offset + item.length <= batch.page.size() && item.payload <= item.length);
                const char* tuple = batch.page.data() + item.offset;
                const auto* header = castHeapHeader(tuple);
                assert(header->t_hoff == item.payload);
                assert(item.rid == identities.at(visible));
                assert(dbms::isNull(header, 1) == !payload(visible).has_value());
                const std::string row(tuple + item.payload, item.length - item.payload);
                assert(g_engine.extractColumnValue(row, schema, 0, database) == std::to_string(visible));
                ++visible;
            }
        }
        check("batch counts all pages", nonempty > 1 && visible == count);
        check("batch does not retain page locks", canWritePage(1));
        check("batch EOF clears the previous selection",
              !pages->nextPage(batch) && batch.visible == 0 && batch.tuples.empty());
    }

    TableScanOp scan(&g_engine, database, schema.tablename);
    const auto before = liveBytes();
    assert(scan.open());
    const auto after = liveBytes();
    const auto retained = after > before ? after - before : 0;
    std::cout << "TABLE_SCAN retained_at_open_bytes=" << retained << '\n';
    check("bounded open allocations", retained < 1024 * 1024);
    std::string row;
    assert(scan.next(row));
    check("first row identity", scan.lastRid() > 0 &&
          g_engine.extractColumnValue(row, schema, 0, database) == "0");
    check("physical NULL", scan.lastColumnIsNull(1));
    scan.close();
    check("early close locks", g_engine.getLockManager().captureCheckpoint().tableCounts.empty());
    assert(scan.open());
    size_t seen = 0;
    bool exact = true;
    while (scan.next(row)) {
        const auto expected = payload(seen);
        bool isNull = false;
        const auto value = g_engine.extractColumnValue(row, schema, 1, database, true, &isNull);
        exact = exact && g_engine.extractColumnValue(row, schema, 0, database) == std::to_string(seen)
            && scan.lastColumnIsNull(1) == !expected && isNull == !expected
            && (expected ? value == *expected : value.empty());
        ++seen;
    }
    check("complete values after reopen", exact && seen == count && !scan.hasError());
    scan.close();
    check("complete close locks", g_engine.getLockManager().captureCheckpoint().tableCounts.empty());
    // A surviving row keeps the source slot, NULLs and logical TOAST value.
    // Reopen after both an early stop and a fully drained page stream.
    StorageEngine::Condition lower;
    lower.colName = "id";
    lower.op = ">=";
    lower.value = "161";
    lower.decodedLiteralRhs = true;
    auto heap = std::make_unique<TableScanOp>(&g_engine, database, schema.tablename);
    auto* input = heap.get();
    FilterOp filtered(std::move(heap), schema, std::vector<StorageEngine::Condition>{lower});
    for (const bool stopEarly : {true, false, false}) {
        input->resetRuntimeStats();
        assert(filtered.open());
        size_t id = 161;
        while (filtered.next(row)) {
            assert(id < count && filtered.scanOrigin().rid == identities[id]);
            const auto expected = payload(id);
            assert(filtered.lastColumnIsNull(1) == !expected);
            if (expected)
                assert(g_engine.extractColumnValue(row, schema, 1, database) == *expected);
            ++id;
            if (stopEarly) break;
        }
        assert(!filtered.hasError() && id == (stopEarly ? 162 : count));
        assert(input->runtimeRows() == id);
        if (!stopEarly) assert(!filtered.next(row) && input->runtimeRows() == count);
        const auto attrs = input->preparedPlanAttributes();
        assert(attrs.at("pageRowsRejected") == "161");
        uint32_t lastPage = 0;
        uint16_t lastSlot = 0;
        StorageEngine::decodeRid(identities[id - 1], lastPage, lastSlot);
        assert(std::stoul(attrs.at("filterPagesRead")) == lastPage);
        filtered.close();
        check("filtered close locks", locks.captureCheckpoint().tableCounts.empty());
    }
    assert(g_engine.dropDatabase(database) == DBStatus::OK);
    std::cout << "TABLE_SCAN_CHECKED=" << controls << " FAILURES=" << failures << '\n';
    return failures ? 1 : 0;
}
