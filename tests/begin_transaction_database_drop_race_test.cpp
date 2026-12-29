#include "TableManage.h"
#include "storage/CommitLog.h"
#include "test_utils.h"

#include <atomic>
#include <cassert>
#include <chrono>
#include <filesystem>
#include <thread>
#include <exception>
#include <execinfo.h>
#include <unistd.h>

int main() {
    // Keep a stack for otherwise opaque uncaught failures in the competing
    // backend. No recovery or relaxed assertion is introduced here.
    std::set_terminate([] {
        void* frames[48];
        const int count = ::backtrace(frames, 48);
        ::backtrace_symbols_fd(frames, count, STDERR_FILENO);
        std::abort();
    });
    namespace fs = std::filesystem;
    const std::string db = testDbPath("begin_transaction_drop_race");
    const std::string moved = db + ".moved";
    fs::remove_all(db);
    fs::remove_all(moved);
    dbms::StorageEngine engine;
    engine.setBackgroundIntervals(1, 300000);
    assert(engine.createDatabase(db) == dbms::DBStatus::OK);
    assert(engine.beginTransaction(db, true) == dbms::DBStatus::OK);

    // A pending bit on an otherwise untouched segment makes eviction
    // observable: destroying this cache entry would flush it to disk.
    using Log = dbms::CommitLog;
    constexpr auto marker = 17 * Log::kXidsPerSegment + 1;
    auto* const log = engine.getCommitLog(db);
    log->setStatus(marker, Log::Status::Aborted);
    assert(Log(db).getStatus(marker) == Log::Status::InProgress);

    std::atomic<bool> started{false};
    std::atomic<bool> finished{false};
    dbms::DBStatus result = dbms::DBStatus::OK;
    std::thread starter([&] {
        started.store(true, std::memory_order_release);
        result = engine.beginTransaction(db);
        if (result == dbms::DBStatus::OK) engine.rollbackTransaction();
        finished.store(true, std::memory_order_release);
    });
    while (!started.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    assert(!finished.load(std::memory_order_acquire));

    // A normal DROP/RENAME also takes this exclusive database lock. Replace
    // the owned name with a symlink while it is held. The lock holder can
    // still flush its open files through the link, but a waiting BEGIN must
    // reject that name as a different, invalid database generation.
    fs::rename(db, moved);
    fs::create_directory_symlink(moved, db);
    // CREATE invokes the same cache pruning synchronously in a different
    // backend. A lock on the symlink target alone misses the active owner.
    const auto other = testDbPath("force_cache_prune");
    std::thread pruner([&] {
        assert(engine.createDatabase(other) == dbms::DBStatus::OK);
    });
    pruner.join();
    assert(Log(moved).getStatus(marker) == Log::Status::InProgress);
    assert(engine.getCommitLog(db) == log);
    assert(log->getStatus(marker) == Log::Status::Aborted);
    // Give the real background pruner time to observe the replaced name
    // while this transaction still owns its WAL/CLOG and exclusive lock.
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    assert(engine.commitTransaction() == dbms::DBStatus::OK);
    starter.join();
    assert(result == dbms::DBStatus::DATABASE_NOT_FOUND);
    assert(!engine.databaseExists(db));
    assert(Log(moved).getStatus(marker) == Log::Status::Aborted);
}
