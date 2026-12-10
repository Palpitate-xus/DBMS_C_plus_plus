// test_link_flags: -Wl,--wrap=fsync
#include "access/BPTree.h"
#include "catalog/CatalogService.h"
#include "catalog/type_registry.h"
#include "common/DbError.h"
#include "commands/TableManage.h"
#include "storage/PageCrypto.h"
#include "Session.h"
#include "test_utils.h"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <future>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <vector>
#include <sys/stat.h>
#include <unistd.h>

extern dbms::StorageEngine g_engine;
extern "C" int __real_fsync(int fd);

namespace {

struct MarkerWait {
    std::promise<void>& reached;
    std::future<void>& resume;
};
thread_local MarkerWait* markerWait = nullptr;

} // namespace

extern "C" int __wrap_fsync(int fd) {
    if (markerWait) {
        char descriptor[64], path[4096];
        std::snprintf(descriptor, sizeof(descriptor), "/proc/self/fd/%d", fd);
        const auto length = ::readlink(descriptor, path, sizeof(path));
        if (length > 0 &&
            std::string_view(path, static_cast<size_t>(length)).find("/.t.reindex_swap.tmp.") !=
                std::string_view::npos) {
            auto& gate = *markerWait;
            markerWait = nullptr;
            gate.reached.set_value();
            gate.resume.wait();
        }
    }
    return __real_fsync(fd);
}

namespace {

struct TestRow {
    std::string id;
    std::string tag;
    std::string part;
};

void createIndexedTable(const std::string& database,
                        const std::vector<TestRow>& rows) {
    using dbms::DBStatus;

    assert(g_engine.createDatabase(database, "utf8") == DBStatus::OK);
    dbms::TableSchema table;
    table.tablename = "t";
    table.formatVersion = 2;
    table.append(dbms::makeIntColumn("id", false, 4, true));
    table.append(dbms::makeVarCharColumn("tag", false, 40));
    table.append(dbms::makeVarCharColumn("part", false, 40));
    assert(g_engine.createTable(database, table) == DBStatus::OK);
    assert(g_engine.createIndex(database, "t", "tag") == DBStatus::OK);
    assert(g_engine.createCompositeIndex(
               database, "t", {"tag", "part"}, "tag_part_idx") ==
           DBStatus::OK);
    for (const auto& row : rows) {
        assert(g_engine.insert(
                   database, "t",
                   {{"id", row.id}, {"tag", row.tag}, {"part", row.part}}) ==
               DBStatus::OK);
    }
}

void assertIndexed(const std::string& database,
                   const std::vector<TestRow>& rows) {
    dbms::BPTree* primary = g_engine.getPKIndex(database, "t");
    dbms::BPTree* secondary =
        g_engine.getSecondaryIndex(database, "t", "tag");
    dbms::BPTree* composite =
        g_engine.getCompositeIndexTree(database, "t", "tag_part_idx");
    assert(primary && secondary && composite);

    for (const auto& row : rows) {
        int64_t rid = -1;
        assert(primary->search(row.id, rid));
        const auto secondaryRids = secondary->searchMulti(row.tag);
        const auto compositeRids = composite->searchMulti(
            row.tag + std::string(1, '\x01') + row.part);
        assert(secondaryRids.size() == 1 && secondaryRids.front() == rid);
        assert(compositeRids.size() == 1 && compositeRids.front() == rid);
    }
}

void assertNotIndexed(const std::string& database, const TestRow& row) {
    dbms::BPTree* primary = g_engine.getPKIndex(database, "t");
    dbms::BPTree* secondary =
        g_engine.getSecondaryIndex(database, "t", "tag");
    dbms::BPTree* composite =
        g_engine.getCompositeIndexTree(database, "t", "tag_part_idx");
    assert(primary && secondary && composite);

    int64_t rid = -1;
    assert(!primary->search(row.id, rid));
    assert(secondary->searchMulti(row.tag).empty());
    assert(composite->searchMulti(
               row.tag + std::string(1, '\x01') + row.part).empty());
}

void assertNoReindexArtifacts(const std::string& database) {
    for (const auto& entry : std::filesystem::directory_iterator(database)) {
        const std::string filename = entry.path().filename().string();
        assert(filename.find(".reindex.tmp.") == std::string::npos);
        assert(filename.find(".reindex.old.") == std::string::npos);
        assert(filename.find(".reindex_swap") == std::string::npos);
    }
}

void test_failed_build_preserves_live_indexes() {
    using dbms::DBStatus;

    const std::string testName = "reindex_failure_atomicity";
    const std::string database = testDbPath(testName);
    cleanupTestDb(testName);
    const std::vector<TestRow> rows = {
        {"1", "alpha", "one"}, {"2", "bravo", "two"}};
    createIndexedTable(database, rows);
    assertIndexed(database, rows);

    // Ensure the process-lock directory and this table's lock file already
    // exist before making the relation directory read-only.
    auto& locks = g_engine.getLockManager();
    locks.setResourceNamespace(database);
    assert(locks.lockMetadata("t"));
    locks.unlock("t");

    std::error_code error;
    const auto originalPermissions =
        std::filesystem::status(database, error).permissions();
    assert(!error);
    constexpr auto writePermissions =
        std::filesystem::perms::owner_write |
        std::filesystem::perms::group_write |
        std::filesystem::perms::others_write;
    std::filesystem::permissions(
        database, writePermissions, std::filesystem::perm_options::remove,
        error);
    assert(!error);

    const DBStatus status = g_engine.reindex(database, "t");

    // Restore access before asserting so a deliberately failing result never
    // prevents test cleanup or the successful retry below.
    error.clear();
    std::filesystem::permissions(
        database, originalPermissions,
        std::filesystem::perm_options::replace, error);
    assert(!error);

    assert(status == DBStatus::IO_ERROR);
    assertIndexed(database, rows);
    assertNoReindexArtifacts(database);

    assert(g_engine.reindex(database, "t") == DBStatus::OK);
    assertIndexed(database, rows);
    assertNoReindexArtifacts(database);

    // REINDEX must include the current transaction's eagerly indexed INSERT.
    // ROLLBACK then removes it from the replacement just as it would from the
    // original tree.
    const TestRow rolledBack = {"3", "charlie", "three"};
    assert(g_engine.beginTransaction(database) == DBStatus::OK);
    assert(g_engine.insert(
               database, "t",
               {{"id", rolledBack.id},
                {"tag", rolledBack.tag},
                {"part", rolledBack.part}}) == DBStatus::OK);
    assert(g_engine.reindex(database, "t") == DBStatus::OK);
    assert(g_engine.rollbackTransaction() == DBStatus::OK);
    assertIndexed(database, rows);
    assertNotIndexed(database, rolledBack);

    // Internal DDL transactions already own the exclusive database snapshot
    // lock and remain able to invoke REINDEX during table rewrites.
    assert(g_engine.beginTransaction(database, true) == DBStatus::OK);
    assert(g_engine.reindex(database, "t") == DBStatus::OK);
    assert(g_engine.commitTransaction() == DBStatus::OK);
    assertIndexed(database, rows);

    cleanupTestDb(testName);
}

void test_missing_live_index_generation_is_rebuilt() {
    using dbms::DBStatus;

    const std::string testName = "reindex_missing_generation";
    const std::string database = testDbPath(testName);
    cleanupTestDb(testName);
    dbms::PageCrypto::disable();
    createIndexedTable(database, {});
    assert(g_engine.checkpoint(database));

    // ALTER-style heap rewrites can leave an empty table with no B-tree main
    // files while stale sidecars from the previous generation still exist.
    // REINDEX must publish complete replacement pairs instead of rejecting
    // that recoverable state.
    const std::vector<std::filesystem::path> indexPaths = {
        std::filesystem::path(database) / "t.idx",
        std::filesystem::path(database) / "t_tag.idx",
        std::filesystem::path(database) / "t.idx_tag_part_idx"};
    for (const auto& path : indexPaths) {
        assert(std::filesystem::remove(path));
        assert(std::filesystem::is_regular_file(path.string() + ".tde"));
    }

    assert(g_engine.reindex(database, "t") == DBStatus::OK);
    for (const auto& path : indexPaths) {
        assert(std::filesystem::is_regular_file(path));
        assert(std::filesystem::is_regular_file(path.string() + ".tde"));
    }
    const std::vector<TestRow> rows = {{"1", "alpha", "one"}};
    assert(g_engine.insert(
               database, "t",
               {{"id", "1"}, {"tag", "alpha"}, {"part", "one"}}) ==
           DBStatus::OK);
    assertIndexed(database, rows);
    assertNoReindexArtifacts(database);
    cleanupTestDb(testName);
}

void test_peer_cache_reopens_replaced_generation() {
    using dbms::DBStatus;

    const std::string testName = "reindex_peer_cache";
    const std::string database = testDbPath(testName);
    cleanupTestDb(testName);
    const TestRow first = {"1", "alpha", "one"};
    const TestRow second = {"2", "bravo", "two"};
    createIndexedTable(database, {first});
    assert(g_engine.checkpoint(database));

    {
        dbms::StorageEngine peer;
        dbms::BPTree* peerPrimary = peer.getPKIndex(database, "t");
        dbms::BPTree* peerSecondary =
            peer.getSecondaryIndex(database, "t", "tag");
        dbms::BPTree* peerComposite =
            peer.getCompositeIndexTree(database, "t", "tag_part_idx");
        assert(peerPrimary && peerSecondary && peerComposite);
        int64_t firstRid = -1;
        assert(peerPrimary->search(first.id, firstRid));
        assert(peerSecondary->searchMulti(first.tag).size() == 1);
        assert(peerComposite->searchMulti(
                   first.tag + std::string(1, '\x01') + first.part).size() ==
               1);

        // Warm the peer's old node caches, then add data and replace all
        // three index files through another engine instance.
        assert(g_engine.insert(
                   database, "t",
                   {{"id", second.id},
                    {"tag", second.tag},
                    {"part", second.part}}) == DBStatus::OK);
        assert(g_engine.reindex(database, "t") == DBStatus::OK);

        peerPrimary = peer.getPKIndex(database, "t");
        peerSecondary = peer.getSecondaryIndex(database, "t", "tag");
        peerComposite =
            peer.getCompositeIndexTree(database, "t", "tag_part_idx");
        assert(peerPrimary && peerSecondary && peerComposite);
        int64_t secondRid = -1;
        assert(peerPrimary->search(second.id, secondRid));
        const auto secondaryRids = peerSecondary->searchMulti(second.tag);
        const auto compositeRids = peerComposite->searchMulti(
            second.tag + std::string(1, '\x01') + second.part);
        assert(secondaryRids.size() == 1 &&
               secondaryRids.front() == secondRid);
        assert(compositeRids.size() == 1 &&
               compositeRids.front() == secondRid);
    }

    cleanupTestDb(testName);
}

void test_reindex_preserves_inflight_transaction_state() {
    using dbms::DBStatus;
    using namespace std::chrono_literals;

    const std::string testName = "reindex_inflight_transaction";
    const std::string database = testDbPath(testName);
    cleanupTestDb(testName);
    const TestRow first = {"1", "alpha", "one"};
    const TestRow second = {"2", "bravo", "two"};
    createIndexedTable(database, {first});

    const auto threadName = [](std::thread::id id) {
        std::ostringstream out;
        out << id;
        return out.str();
    };
    const auto rebuildAfter = [&](const auto& write, bool commit) {
        std::promise<void> written;
        std::promise<void> release;
        auto mayFinish = release.get_future();
        std::thread writer([&] {
            assert(g_engine.beginTransaction(database) == DBStatus::OK);
            assert(write() == DBStatus::OK);
            written.set_value();
            mayFinish.wait();
            assert((commit ? g_engine.commitTransaction()
                           : g_engine.rollbackTransaction()) == DBStatus::OK);
        });
        const std::string writerName = threadName(writer.get_id());
        written.get_future().wait();

        std::promise<std::string> reindexStarted;
        auto reindexResult = std::async(std::launch::async, [&] {
            reindexStarted.set_value(threadName(std::this_thread::get_id()));
            return g_engine.reindex(database, "t");
        });
        const auto reindexName = reindexStarted.get_future().get();
        // Plain REINDEX must not publish a new generation while a conflicting
        // write transaction is open. Require a real wait edge rather than
        // treating a slow or unscheduled worker as proof of blocking.
        bool waitingForWriter = false;
        const auto deadline = std::chrono::steady_clock::now() + 10s;
        while (std::chrono::steady_clock::now() < deadline &&
               reindexResult.wait_for(0ms) != std::future_status::ready) {
            for (const auto& wait : g_engine.getLockManager().getLockWaits()) {
                if (wait.waiterTid == reindexName &&
                    std::find(wait.holderTids.begin(), wait.holderTids.end(), writerName)
                        != wait.holderTids.end()) {
                    waitingForWriter = true;
                    break;
                }
            }
            if (waitingForWriter) break;
            std::this_thread::sleep_for(2ms);
        }
        release.set_value();
        writer.join();
        assert(waitingForWriter);
        assert(reindexResult.wait_for(10s) == std::future_status::ready);
        assert(reindexResult.get() == DBStatus::OK);
        assertNoReindexArtifacts(database);
    };

    const auto insertSecond = [&] {
        return g_engine.insert(database, "t", {{"id", second.id}, {"tag", second.tag},
                                               {"part", second.part}});
    };
    const auto deleteSecond = [&] { return g_engine.remove(database, "t", {"=id 2"}); };

    rebuildAfter(insertSecond, false);
    assertIndexed(database, {first});
    assertNotIndexed(database, second);
    rebuildAfter(insertSecond, true);
    assertIndexed(database, {first, second});
    rebuildAfter(deleteSecond, false);
    assertIndexed(database, {first, second});
    rebuildAfter(deleteSecond, true);
    assertIndexed(database, {first});
    assertNotIndexed(database, second);
    cleanupTestDb(testName);
}

void test_standalone_reindex_allows_prepared_writer_to_finish() {
    using dbms::DBStatus;
    using namespace std::chrono_literals;

    const std::string testName = "reindex_prepared_writer";
    const std::string database = testDbPath(testName);
    cleanupTestDb(testName);
    const TestRow first = {"1", "alpha", "one"};
    const TestRow pending = {"2", "bravo", "two"};
    createIndexedTable(database, {first});
    assert(g_engine.createBrinIndex(database, "t", "id", 2) == DBStatus::OK);
    // SQL prepares have already loaded the catalog. Mirror that state for
    // this direct StorageEngine fixture before its exclusive rebuild starts.
    (void)g_engine.catalogService().get(database);
    assert(g_engine.catalogService().has(database));
    const auto primaryPath = std::filesystem::path(database) / "t.idx";
    const auto dirtyPath = std::filesystem::path(database) / "t.specialized_index_dirty";

    for (bool commit : {false, true}) {
        const std::string xid = commit ? "reindex_before_prepared_commit"
                                       : "reindex_before_prepared_rollback";
        assert(g_engine.beginTransaction(database) == DBStatus::OK);
        assert(g_engine.insert(database, "t", {{"id", pending.id}, {"tag", pending.tag},
                                               {"part", pending.part}}) == DBStatus::OK);
        assert(g_engine.prepareTransaction(xid) == DBStatus::OK);
        assert(std::filesystem::exists(dirtyPath));
        struct stat before {};
        assert(::stat(primaryPath.c_str(), &before) == 0);

        std::promise<void> waiting;
        auto enteredWait = waiting.get_future();
        auto result = std::async(std::launch::async, [&] {
            auto& locks = g_engine.getLockManager();
            locks.setLockTimeout(5000);
            int polls = 0;
            // The lock manager invokes the handler during each acquisition
            // attempt. Repeated polls prove the reindex reached the held
            // table lock even though prepared holders aren't live threads.
            locks.setInterruptHandler([&] {
                if (++polls == 4) waiting.set_value();
            });
            auto status = g_engine.tryStandaloneReindex(database, [] {
                return dbms::StorageEngine::ReindexBinding{"t", {"t_pkey", "primary", {}}};
            });
            locks.clearInterruptHandler();
            return status;
        });
        assert(enteredWait.wait_for(5s) == std::future_status::ready);
        assert(result.wait_for(0s) != std::future_status::ready);
        const auto finished = commit ? g_engine.commitPrepared(xid)
                                     : g_engine.rollbackPrepared(xid);
        if (finished != DBStatus::OK) {
            std::cerr << "Prepared writer could not finish before reindex, status "
                      << static_cast<int>(finished) << '\n';
        }
        assert(finished == DBStatus::OK);
        assert(!std::filesystem::exists(dirtyPath));
        assert(result.wait_for(5s) == std::future_status::ready);
        assert(result.get() == DBStatus::OK);
        struct stat after {};
        assert(::stat(primaryPath.c_str(), &after) == 0);
        assert(before.st_ino != after.st_ino);
        assertIndexed(database, {first});
        if (commit) assertIndexed(database, {pending});
        else assertNotIndexed(database, pending);
        assertNoReindexArtifacts(database);
    }
    cleanupTestDb(testName);
}

void test_standalone_reindex_stages_without_excluding_other_tables() {
    using dbms::DBStatus;
    using namespace std::chrono_literals;

    const std::string testName = "reindex_private_phase";
    const std::string database = testDbPath(testName);
    cleanupTestDb(testName);
    const TestRow row = {"1", "alpha", "one"};
    createIndexedTable(database, {row});
    dbms::TableSchema other;
    other.tablename = "other";
    other.append(dbms::makeIntColumn("id", false, 4, true));
    assert(g_engine.createTable(database, other) == DBStatus::OK);
    assert(g_engine.createBrinIndex(database, "other", "id", 2) == DBStatus::OK);

    const auto primaryPath = std::filesystem::path(database) / "t.idx";
    for (int trial = 0; trial != 3; ++trial) {
        struct stat before {};
        assert(::stat(primaryPath.c_str(), &before) == 0);
        auto interrupt = std::make_shared<SessionInterruptState>();
        std::promise<void> staged;
        auto stagedFile = staged.get_future();
        std::promise<void> release;
        auto resume = release.get_future();
        auto result = std::async(std::launch::async, [&] {
            bool signaled = false;
            auto& locks = g_engine.getLockManager();
            dbms::setCurrentQueryInterruptState(interrupt);
            locks.setInterruptHandler([&] {
                if (signaled) return;
                for (const auto& entry : std::filesystem::directory_iterator(database)) {
                    if (entry.path().filename().string().rfind("t.idx.reindex.tmp.", 0) != 0)
                        continue;
                    signaled = true;
                    staged.set_value();
                    resume.wait();
                    return;
                }
            });
            DBStatus status = DBStatus::IO_ERROR;
            try {
                status = g_engine.tryStandaloneReindex(database, [] {
                    return dbms::StorageEngine::ReindexBinding{"t", {"t_pkey", "primary", {}}};
                }).value_or(DBStatus::FEATURE_NOT_SUPPORTED);
                assert(trial != 2 && "cancelled rebuild returned without reporting cancellation");
            } catch (const dbms::DbError& error) {
                assert(trial == 2 && error.sqlState() == "57014");
            }
            locks.clearInterruptHandler();
            dbms::setCurrentQueryInterruptState({});
            return status;
        });
        assert(stagedFile.wait_for(10s) == std::future_status::ready);
        if (trial == 0) {
            assert(g_engine.beginTransaction(database) == DBStatus::OK);
            assert(g_engine.insert(database, "other", {{"id", "7"}}) == DBStatus::OK);
            assert(g_engine.commitTransaction() == DBStatus::OK);
            auto& locks = g_engine.getLockManager();
            locks.setResourceNamespace(database);
            assert(!locks.lockTable("t", dbms::LockManager::LockMode::IntentExclusive, true));
        } else if (trial == 1) {
            // The legacy mapping API can change metadata without taking a
            // table lock. A staged build must not publish stale definitions.
            assert(g_engine.registerIndexName(database, "t", "tag_btree", "btree", "tag"));
        } else {
            interrupt->cancelRequested.store(true, std::memory_order_release);
        }
        assert(result.wait_for(0s) != std::future_status::ready);
        release.set_value();
        assert(result.wait_for(10s) == std::future_status::ready);
        assert(result.get() == (trial == 0 ? DBStatus::OK :
                               trial == 1 ? DBStatus::LOCK_CONFLICT : DBStatus::IO_ERROR));
        struct stat after {};
        assert(::stat(primaryPath.c_str(), &after) == 0);
        assert((before.st_ino != after.st_ino) == (trial == 0));
        assertIndexed(database, {row});
        assertNoReindexArtifacts(database);
    }
    int64_t rid = -1;
    assert(g_engine.getPKIndex(database, "other")->search("7", rid));
    cleanupTestDb(testName);
}

void test_standalone_reindex_marker_does_not_stop_unrelated_commits() {
    using dbms::DBStatus;
    using namespace std::chrono_literals;

    const std::string testName = "reindex_publish_phase";
    const std::string database = testDbPath(testName);
    cleanupTestDb(testName);
    const TestRow row = {"1", "alpha", "one"};
    createIndexedTable(database, {row});
    dbms::TableSchema other;
    other.tablename = "other";
    other.append(dbms::makeIntColumn("id", false, 4, true));
    assert(g_engine.createTable(database, other) == DBStatus::OK);
    assert(g_engine.createBrinIndex(database, "other", "id", 2) == DBStatus::OK);
    // Exercise admission with a real, already durable cached catalog.
    (void)g_engine.catalogService().get(database);
    assert(g_engine.catalogService().persistAll(database));

    std::promise<void> reached, release;
    auto atMarker = reached.get_future();
    auto resume = release.get_future();
    auto reindex = std::async(std::launch::async, [&] {
        MarkerWait gate{reached, resume};
        markerWait = &gate;
        const auto result = g_engine.tryStandaloneReindex(database, [] {
            return dbms::StorageEngine::ReindexBinding{"t", {"t_pkey", "primary", {}}};
        });
        markerWait = nullptr;
        return result;
    });
    assert(atMarker.wait_for(10s) == std::future_status::ready);

    auto writer = std::async(std::launch::async, [&] {
        assert(g_engine.beginTransaction(database) == DBStatus::OK);
        assert(g_engine.insert(database, "other", {{"id", "3"}}) == DBStatus::OK);
        return g_engine.commitTransaction();
    });
    const bool committedBeforeFsync = writer.wait_for(5s) == std::future_status::ready;
    assert(reindex.wait_for(0s) != std::future_status::ready);
    release.set_value();
    assert(committedBeforeFsync && "unrelated BRIN transaction must finish while marker is unsynced");
    assert(writer.get() == DBStatus::OK);
    assert(reindex.wait_for(10s) == std::future_status::ready);
    assert(reindex.get() == DBStatus::OK);
    int64_t rid = -1;
    assert(g_engine.getPKIndex(database, "other")->search("3", rid));
    assertIndexed(database, {row});
    assertNoReindexArtifacts(database);
    cleanupTestDb(testName);
}

void test_tde_sidecars_follow_rebuilt_indexes() {
    using dbms::DBStatus;
    using dbms::PageCrypto;

    const std::string testName = "reindex_tde_pair";
    const std::string database = testDbPath(testName);
    cleanupTestDb(testName);
    PageCrypto::disable();
    assert(PageCrypto::enable(std::string(64, 'a')));

    const std::vector<TestRow> rows = {
        {"1", "alpha", "one"},
        {"2", "bravo", "two"},
        {"3", "charlie", "three"}};
    createIndexedTable(database, rows);
    assert(g_engine.checkpoint(database));

    assert(g_engine.reindex(database, "t") == DBStatus::OK);
    // REINDEX evicts all three live cache entries before swapping the files,
    // so these probes necessarily reopen the published encrypted generations.
    assertIndexed(database, rows);
    assertNoReindexArtifacts(database);

    const std::vector<std::filesystem::path> sidecars = {
        std::filesystem::path(database) / "t.idx.tde",
        std::filesystem::path(database) / "t_tag.idx.tde",
        std::filesystem::path(database) / "t.idx_tag_part_idx.tde"};
    for (const auto& sidecar : sidecars) {
        assert(std::filesystem::is_regular_file(sidecar));
        assert(std::filesystem::file_size(sidecar) >
               PageCrypto::kRecordSize);
    }

    assert(g_engine.dropDatabase(database) == DBStatus::OK);
    PageCrypto::disable();
    cleanupTestDb(testName);
}

void test_interrupted_tde_swap_recovers_on_startup() {
    using dbms::DBStatus;
    using dbms::PageCrypto;

    const std::string testName = "reindex_tde_recovery";
    const std::string database = testDbPath(testName);
    cleanupTestDb(testName);
    PageCrypto::disable();
    assert(PageCrypto::enable(std::string(64, 'b')));
    const std::vector<TestRow> rows = {
        {"1", "alpha", "one"}, {"2", "bravo", "two"}};

    const auto target =
        std::filesystem::absolute(
            std::filesystem::path(database) / "t.idx").lexically_normal();
    const auto targetSidecar =
        std::filesystem::path(target.string() + ".tde");
    const auto temporary =
        std::filesystem::path(target.string() + ".reindex.tmp.999.1");
    const auto temporarySidecar =
        std::filesystem::path(temporary.string() + ".tde");
    const auto backup =
        std::filesystem::path(target.string() + ".reindex.old.999.1");
    const auto backupSidecar =
        std::filesystem::path(backup.string() + ".tde");

    {
        dbms::StorageEngine source;
        assert(source.createDatabase(database, "utf8") == DBStatus::OK);
        dbms::TableSchema table;
        table.tablename = "t";
        table.formatVersion = 2;
        table.append(dbms::makeIntColumn("id", false, 4, true));
        table.append(dbms::makeVarCharColumn("tag", false, 40));
        table.append(dbms::makeVarCharColumn("part", false, 40));
        assert(source.createTable(database, table) == DBStatus::OK);
        for (const auto& row : rows) {
            assert(source.insert(
                       database, "t",
                       {{"id", row.id},
                        {"tag", row.tag},
                        {"part", row.part}}) == DBStatus::OK);
        }
        assert(source.checkpoint(database));

        // Preserve generation A, let REINDEX create generation B, then model
        // a crash after B's main file was renamed but before its sidecar.
        assert(std::filesystem::copy_file(target, backup));
        assert(std::filesystem::copy_file(targetSidecar, backupSidecar));
        assert(source.reindex(database, "t") == DBStatus::OK);
        assert(std::filesystem::copy_file(target, temporary));
        assert(std::filesystem::copy_file(targetSidecar, temporarySidecar));
        assert(std::filesystem::copy_file(
            backup, target, std::filesystem::copy_options::overwrite_existing));
        assert(std::filesystem::copy_file(
            backupSidecar, targetSidecar,
            std::filesystem::copy_options::overwrite_existing));
        assert(std::filesystem::copy_file(
            temporary, target,
            std::filesystem::copy_options::overwrite_existing));
        assert(std::filesystem::remove(temporary));

        const auto marker =
            std::filesystem::path(database) / ".t.reindex_swap";
        std::ofstream output(marker);
        output << "DBMS_REINDEX_SWAP_V1\n1\n"
               << std::quoted(target.string()) << ' '
               << std::quoted(temporary.string()) << ' '
               << std::quoted(backup.string()) << '\n';
        output.close();
        assert(output);
    }

    {
        dbms::StorageEngine recovered;
        dbms::BPTree* primary = recovered.getPKIndex(database, "t");
        assert(primary);
        for (const auto& row : rows) {
            int64_t rid = -1;
            assert(primary->search(row.id, rid));
        }
        assertNoReindexArtifacts(database);
        assert(recovered.dropDatabase(database) == DBStatus::OK);
    }

    PageCrypto::disable();
    cleanupTestDb(testName);
}

}  // namespace

int main() {
    dbms::TypeRegistry::instance().bootstrap();
    test_failed_build_preserves_live_indexes();
    test_missing_live_index_generation_is_rebuilt();
    test_peer_cache_reopens_replaced_generation();
    test_reindex_preserves_inflight_transaction_state();
    test_standalone_reindex_allows_prepared_writer_to_finish();
    test_standalone_reindex_stages_without_excluding_other_tables();
    test_standalone_reindex_marker_does_not_stop_unrelated_commits();
    test_tde_sidecars_follow_rebuilt_indexes();
    test_interrupted_tde_swap_recovers_on_startup();
    finalCleanupTestData();
    std::cout << "[REINDEX ATOMICITY] replacement and snapshot safety OK"
              << std::endl;
    return 0;
}
