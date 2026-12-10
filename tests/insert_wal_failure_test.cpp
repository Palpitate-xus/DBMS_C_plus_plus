// test_link_flags: -Wl,--wrap=_ZN4dbms10WALManager10XLogInsertEhhmRKSt6vectorIcSaIcEE
#include "access/BPTree.h"
#include "catalog/type_registry.h"
#include "commands/TableManage.h"
#include "storage/PageAllocator.h"
#include "storage/WAL.h"
#include "test_utils.h"
#include "wal_tail_failure_fixture.h"

#include <cassert>
#include <iostream>
#include <string>
#include <vector>

extern dbms::StorageEngine g_engine;

namespace {
thread_local bool failNextAfterImage = false;
}

extern "C" dbms::Lsn __real__ZN4dbms10WALManager10XLogInsertEhhmRKSt6vectorIcSaIcEE(
    dbms::WALManager*, uint8_t, uint8_t, uint64_t, const std::vector<char>&);
extern "C" dbms::Lsn __wrap__ZN4dbms10WALManager10XLogInsertEhhmRKSt6vectorIcSaIcEE(
    dbms::WALManager* wal, uint8_t resource, uint8_t action, uint64_t xid, const std::vector<char>& bytes) {
    if (failNextAfterImage && resource == dbms::RM_HEAP_ID && action == dbms::XLOG_HEAP_PAGE_AFTER) {
        failNextAfterImage = false;
        return dbms::INVALID_LSN;
    }
    return __real__ZN4dbms10WALManager10XLogInsertEhhmRKSt6vectorIcSaIcEE(wal, resource, action, xid, bytes);
}

namespace {

void test_insert_stops_before_heap_when_wal_fails() {
    const std::string testName = "insert_wal_failure";
    const std::string database = testDbPath(testName);
    cleanupTestDb(testName);
    assert(g_engine.createDatabase(database, "utf8") == dbms::DBStatus::OK);

    dbms::TableSchema schema;
    schema.tablename = "t";
    schema.formatVersion = 2;
    schema.append(dbms::makeIntColumn("id", false, 4, true));
    assert(g_engine.createTable(database, schema) == dbms::DBStatus::OK);
    assert(g_engine.insert(database, "t", {{"id", "0"}}) ==
           dbms::DBStatus::OK);
    assert(g_engine.createTrigger(database, {
               "break_wal", "before", "insert", "t", "break_wal", "",
               true, true, {}}) == dbms::DBStatus::OK);
    assert(g_engine.createTrigger(database, {
               "observe_after", "after", "insert", "t", "observe_after", "",
               false, true, {}}) == dbms::DBStatus::OK);

    WalTailFailure failure(g_engine, database);
    bool beforeFired = false;
    bool afterFired = false;
    g_engine.setTriggerExecutor([&](const std::string& action) {
        if (action == "break_wal") {
            failure.inject();
            beforeFired = true;
        } else if (action == "observe_after") {
            afterFired = true;
        }
        return false;
    });

    const dbms::DBStatus status =
        g_engine.insert(database, "t", {{"id", "1"}});
    g_engine.setTriggerExecutor({});

    assert(beforeFired);
    assert(!afterFired);
    assert(status == dbms::DBStatus::IO_ERROR);
    failure.verifyFailureAndFinishRollback();
    assert(g_engine.query(database, "t", {"=id 1"}, {"id"}).empty());
    int64_t rid = -1;
    dbms::BPTree* primary = g_engine.getPKIndex(database, "t");
    assert(primary != nullptr);
    assert(!primary->search("1", rid));

    // A failed AFTER insert cannot publish even a provisional line pointer.
    assert(primary->search("0", rid));
    uint32_t block = 0;
    uint16_t slot = 0;
    dbms::StorageEngine::decodeRid(rid, block, slot);
    auto* allocator = g_engine.getPageAllocator(database, "t");
    assert(allocator);
    const auto pageImage = [&]() {
        auto* bytes = allocator->fetchPage(block);
        assert(bytes);
        std::string result(bytes, allocator->pageSize());
        allocator->unpinPage(block);
        return result;
    };
    const auto before = pageImage();
    failNextAfterImage = true;
    assert(g_engine.insert(database, "t", {{"id", "1"}}) == dbms::DBStatus::IO_ERROR);
    assert(!failNextAfterImage && !g_engine.inTransaction());
    assert(pageImage() == before);
    primary = g_engine.getPKIndex(database, "t");
    assert(primary && !primary->search("1", rid));

    // Repairing the injected WAL tail makes a later normal INSERT usable.
    assert(g_engine.insert(database, "t", {{"id", "1"}}) ==
           dbms::DBStatus::OK);
    assert(g_engine.query(database, "t", {"=id 1"}, {"id"}).size() == 1);

    cleanupTestDb(testName);
    std::cout << "[INSERT WAL FAILURE] failed WAL left heap and index untouched OK"
              << std::endl;
}

}  // namespace

int main() {
    dbms::TypeRegistry::instance().bootstrap();
    test_insert_stops_before_heap_when_wal_fails();
    finalCleanupTestData();
    return 0;
}
