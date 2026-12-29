// test_link_flags: -Wl,--wrap=rename
// Hold a real checkpoint just after replacing its control file. A cold
// catalog reader must still be able to describe and read committed rows.
#include "commands/TableManage.h"
#include "catalog/CatalogService.h"
#include "test_utils.h"

#include <cassert>
#include <chrono>
#include <condition_variable>
#include <future>
#include <iostream>
#include <mutex>
#include <thread>

namespace {
thread_local bool checkpointThread = false;
std::mutex gate;
std::condition_variable changed;
bool published = false;
bool release = false;
}

extern "C" int __real_rename(const char*, const char*);
extern "C" int __wrap_rename(const char* source, const char* target) {
    const int result = __real_rename(source, target);
    if (result == 0 && checkpointThread &&
        std::filesystem::path(target).filename() == "checkpoint") {
        std::unique_lock<std::mutex> lock(gate);
        published = true;
        changed.notify_all();
        assert(changed.wait_for(lock, std::chrono::seconds(30), [] { return release; }));
    }
    return result;
}

int main() {
    using namespace dbms;
    cleanupTestDb("checkpoint_catalog_reader");
    const auto db = testDbPath("checkpoint_catalog_reader");
    StorageEngine engine;
    engine.setBackgroundIntervals(60000, 600000);
    assert(engine.createDatabase(db) == DBStatus::OK);
    TableSchema table;
    table.tablename = "items";
    table.formatVersion = 2;
    table.append(makeIntColumn("id", false, 0, true));
    assert(engine.createTable(db, table) == DBStatus::OK);
    assert(engine.beginTransaction(db) == DBStatus::OK);
    assert(engine.insertRow(db, "items", {{"id", "7"}}) == DBStatus::OK);
    assert(engine.commitTransaction() == DBStatus::OK);

    auto checkpoint = std::async(std::launch::async, [&] {
        checkpointThread = true;
        return engine.checkpoint(db);
    });
    {
        std::unique_lock<std::mutex> lock(gate);
        assert(changed.wait_for(lock, std::chrono::seconds(10), [] { return published; }));
    }
    // The checkpoint must continue excluding new writers and transactions.
    engine.getLockManager().setLockTimeout(50);
    assert(engine.beginTransaction(db) == DBStatus::LOCK_CONFLICT);
    assert(engine.beginTransaction(db, true) == DBStatus::LOCK_CONFLICT);
    assert(!engine.inTransaction());
    assert(!engine.catalogService().has(db));
    assert(engine.query(db, "items", {}, {"id"}) == std::vector<std::string>{"7 "});
    assert(engine.catalogReadOwnership("./" + db).mayReadCurrentFiles);
    assert(checkpoint.wait_for(std::chrono::seconds(0)) == std::future_status::timeout);
    {
        std::lock_guard<std::mutex> lock(gate);
        release = true;
    }
    changed.notify_all();
    assert(checkpoint.get());
    assert(engine.beginTransaction(db, true) == DBStatus::OK);
    assert(!std::async(std::launch::async, [&] {
        return engine.catalogReadOwnership(db).mayReadCurrentFiles;
    }).get());
    assert(engine.rollbackTransaction() == DBStatus::OK);
    assert(engine.dropDatabase(db) == DBStatus::OK);
    std::cout << "[CHECKPOINT] cold catalog reads and database exclusion passed\n";
}
