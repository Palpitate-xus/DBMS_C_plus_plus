#include "commands/TableManage.h"
#include "storage/HeapWalIdentity.h"
#include "storage/PageAllocator.h"

#include <cassert>
#include <filesystem>
#include <iostream>
#include <set>
#include <sys/wait.h>
#include <unistd.h>

using namespace dbms;

static TableSchema schema(const std::string& name) {
    TableSchema result;
    result.tablename = name;
    result.append(makeIntColumn("id", false, 4, true));
    return result;
}

static void ddlSnapshot(StorageEngine& engine, const std::string& database) {
    assert(engine.beginTransaction(database) == DBStatus::OK);
    engine.preserveTransactionBackupOnRollback(true);
    assert(engine.createTransactionBackup());
    engine.restoreTransactionBackupBeforeRowUndo(true);
    engine.markTransactionBackupDirty();
}

// More live relations than the replay cache holds, with the same names
// but different physical layouts in a second database.
static constexpr int replayTables = 35;
static std::string replayName(int i) { return "stock_" + std::to_string(i); }

static void writeReplayTables(StorageEngine& engine, const std::string& database, bool wide) {
    assert(engine.createDatabase(database) == DBStatus::OK);
    for (int i = 0; i < replayTables; ++i) {
        auto table = schema(replayName(i));
        if (wide) table.append(makeVarCharColumn("label", true, 24));
        assert(engine.createTable(database, table) == DBStatus::OK);
    }
    const auto fill = [&](int start) {
        for (int i = 0; i < replayTables; ++i) {
            const auto id = std::to_string(start + i);
            std::map<std::string, std::string> values{{"id", id}};
            if (wide) values.emplace("label", "sku" + id);
            assert(engine.insert(database, replayName(i), values) == DBStatus::OK);
        }
    };
    assert(engine.beginTransaction(database) == DBStatus::OK);
    fill(wide ? 100 : 200);
    fill(wide ? 300 : 400);
    assert(engine.commitTransaction() == DBStatus::OK);
}

static void writer(const std::string& scenario) {
    const std::string database = "__t_heap_wal_crash_" + scenario;
    StorageEngine engine;
    if (scenario == "rotation") {
        writeReplayTables(engine, database, false);
        writeReplayTables(engine, database + "_wide", true);
        assert(engine.beginTransaction(database) == DBStatus::OK);
        for (int i = 0; i < replayTables; ++i) {
            assert(engine.insert(database, replayName(i), {{"id", "999"}}) == DBStatus::OK);
            assert(engine.getPageAllocator(database, replayName(i))->flush());
        }
        _exit(0);
    }
    assert(engine.createDatabase(database) == DBStatus::OK);
    assert(engine.createTable(database, schema("items")) == DBStatus::OK);
    const uint64_t original = engine.getTableSchema(database, "items").physicalRelationId;
    assert(original != 0);
    assert(engine.insert(database, "items", {{"id", "99"}}) == DBStatus::OK);
    ddlSnapshot(engine, database);
    assert(engine.getTableSchema(database, "items").physicalRelationId == original);
    if (scenario == "drop") {
        assert(engine.dropTable(database, "items") == DBStatus::OK);
    } else {
        assert(engine.alterTableRenameTable(database, "items", "archived") == DBStatus::OK);
        assert(engine.getTableSchema(database, "archived").physicalRelationId == original);
    }
    assert(engine.createTable(database, schema("items")) == DBStatus::OK);
    const uint64_t replacement = engine.getTableSchema(database, "items").physicalRelationId;
    assert(replacement > original);
    WALManager* wal = engine.getWAL(database);
    assert(wal);
    Lsn lsn = wal->currentWriteLsn();
    assert(engine.insert(database, "items", {{"id", "100"}}) == DBStatus::OK);
    std::vector<uint8_t> heapImages;
    const Lsn end = wal->currentWriteLsn();
    while (lsn < end) {
        const auto record = wal->ReadRecord(lsn);
        assert(record);
        if (record->rmid() == RM_HEAP_ID &&
            (record->info() == XLOG_HEAP_PAGE_BEFORE ||
             record->info() == XLOG_HEAP_PAGE_AFTER)) {
            std::optional<uint64_t> identity;
            assert(heap_wal_identity::image(*record, identity) && identity == replacement);
            heapImages.push_back(record->info());
        }
        lsn += record->header.xl_tot_len;
    }
    assert((heapImages == std::vector<uint8_t>{XLOG_HEAP_PAGE_BEFORE, XLOG_HEAP_PAGE_AFTER}));
    if (scenario == "abort") {
        assert(engine.getPageAllocator(database, "items")->flush());
        _exit(0);
    }
    assert(engine.commitTransaction() == DBStatus::OK);
    assert(engine.beginTransaction(database) == DBStatus::OK);
    assert(engine.insert(database, "items", {{"id", "101"}}) == DBStatus::OK);
    assert(engine.getPageAllocator(database, "items")->flush());
    _exit(0);
}

static void checkRows(StorageEngine& engine, const std::string& database,
                      const std::string& table, const std::set<std::string>& expected) {
    const auto rows = engine.query(database, table, {}, {"id"});
    std::cerr << "[HEAP WAL IDENTITY CRASH] " << database << '/' << table
              << " actual=" << rows.size() << " expected=" << expected.size() << '\n';
    for (const auto& row : rows) std::cerr << "actual row [" << row << "]\n";
    assert(rows.size() == expected.size());
    assert(std::set<std::string>(rows.begin(), rows.end()) == expected);
}

int main(int argc, char** argv) {
    if (argc == 3 && std::string(argv[1]) == "--writer") writer(argv[2]);
    char executable[4096];
    const auto length = readlink("/proc/self/exe", executable, sizeof(executable) - 1);
    assert(length > 0);
    executable[length] = '\0';
    const std::vector<std::string> scenarios = argc == 2
        ? std::vector<std::string>{argv[1]} : std::vector<std::string>{"rename", "drop", "abort", "rotation"};
    for (const std::string& scenario : scenarios) {
        const auto child = fork();
        assert(child >= 0);
        if (child == 0) {
            execl(executable, executable, "--writer", scenario.c_str(), static_cast<char*>(nullptr));
            _exit(127);
        }
        int status = 0;
        assert(waitpid(child, &status, 0) == child);
        assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
        const std::string database = "__t_heap_wal_crash_" + std::string(scenario);
        StorageEngine recovered;
        assert(recovered.recoverAllDatabases());
        if (scenario == "rotation") {
            for (int i = 0; i < replayTables; ++i) {
                const auto name = replayName(i);
                checkRows(recovered, database, name,
                          {std::to_string(200 + i) + " ", std::to_string(400 + i) + " "});
                const auto tags = recovered.query(database + "_wide", name, {}, {"label"});
                const std::set<std::string> expected{"sku" + std::to_string(100 + i) + " ",
                                                     "sku" + std::to_string(300 + i) + " "};
                assert(tags.size() == 2);
                assert(std::set<std::string>(tags.begin(), tags.end()) == expected);
            }
        } else if (std::string(scenario) == "abort") {
            assert(!recovered.tableExists(database, "archived"));
            checkRows(recovered, database, "items", {"99 "});
        } else {
            checkRows(recovered, database, "items", {"100 "});
            if (std::string(scenario) == "rename")
                checkRows(recovered, database, "archived", {"99 "});
        }
        std::cout << "[HEAP WAL IDENTITY CRASH] " << scenario << " passed\n";
    }
}
