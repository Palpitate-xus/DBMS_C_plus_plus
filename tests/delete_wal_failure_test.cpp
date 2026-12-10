#include "access/BPTree.h"
#include "catalog/type_registry.h"
#include "commands/TableManage.h"
#include "test_utils.h"
#include "wal_tail_failure_fixture.h"

#include <cassert>
#include <iostream>
#include <string>

extern dbms::StorageEngine g_engine;

namespace {

void test_delete_stops_when_page_wal_fails() {
    const std::string database = testDbPath("delete_wal_failure");
    cleanupTestDb("delete_wal_failure");
    assert(g_engine.createDatabase(database, "utf8") == dbms::DBStatus::OK);

    dbms::TableSchema schema;
    schema.tablename = "t";
    schema.formatVersion = 2;
    schema.append(dbms::makeIntColumn("id", false, 4, true));
    assert(g_engine.createTable(database, schema) == dbms::DBStatus::OK);
    assert(g_engine.insert(database, "t", {{"id", "1"}}) ==
           dbms::DBStatus::OK);

    assert(g_engine.createTrigger(database, {
               "break_wal", "before", "delete", "t", "break_wal", "",
               false, true, {}}) == dbms::DBStatus::OK);
    assert(g_engine.createTrigger(database, {
               "observe_after", "after", "delete", "t", "observe_after", "",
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
        g_engine.remove(database, "t", {"=id 1"});
    g_engine.setTriggerExecutor({});

    assert(beforeFired);
    assert(!afterFired);
    assert(status == dbms::DBStatus::IO_ERROR);
    failure.verifyFailureAndFinishRollback();
    assert(g_engine.query(database, "t", {"=id 1"}, {"id"}).size() == 1);
    int64_t rid = -1;
    dbms::BPTree* primary = g_engine.getPKIndex(database, "t");
    assert(primary != nullptr);
    assert(primary->search("1", rid));

    cleanupTestDb("delete_wal_failure");
    std::cout << "[DELETE WAL FAILURE] heap and primary index preserved OK"
              << std::endl;
}

}  // namespace

int main() {
    dbms::TypeRegistry::instance().bootstrap();
    test_delete_stops_when_page_wal_fails();
    finalCleanupTestData();
    return 0;
}
