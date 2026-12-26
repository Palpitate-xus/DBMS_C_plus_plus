#include "commands/TableManage.h"
#include "storage/WAL.h"
#include "test_utils.h"

#include <cassert>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <map>
#include <string>
#include <vector>

using namespace dbms;

namespace {
const std::string db = testDbPath("index_wal_owner");

void create(StorageEngine& engine, const std::string& name, bool unlogged) {
    TableSchema table;
    table.tablename = name;
    table.isUnlogged = unlogged;
    table.append(makeIntColumn("id", false, 4, true));
    table.append(makeIntColumn("v", false, 4, false));
    assert(engine.createTable(db, table) == DBStatus::OK);
    assert(engine.getTableSchema(db, name).isUnlogged == unlogged);
    assert(engine.createIndex(db, name, "v") == DBStatus::OK);
    assert(engine.createCompositeIndex(db, name, {"id", "v"}, "by_pair") == DBStatus::OK);
    assert(engine.createHashIndex(db, name, "v") == DBStatus::OK);
    assert(engine.createBloomIndex(db, name, "v") == DBStatus::OK);
}

using Images = std::map<std::string, std::vector<uint8_t>>;
Images readImages(WALManager& wal, Lsn first) {
    Images images;
    const Lsn end = wal.currentWriteLsn();
    while (first < end) {
        const auto record = wal.ReadRecord(first);
        assert(record && record->header.xl_tot_len > 0);
        first += record->header.xl_tot_len;
        if (record->rmid() != RM_INDEX_ID) continue;
        const auto& data = record->data;
        uint32_t length = 0;
        assert(data.size() >= sizeof(length));
        std::memcpy(&length, data.data(), sizeof(length));
        assert(length > 0 && length <= data.size() - sizeof(length));
        const std::filesystem::path file(std::string(data.data() + sizeof(length), length));
        assert(file.parent_path() == db);
        images[file.filename().string()].push_back(record->info());
    }
    assert(first == end);
    return images;
}
} // namespace

int main() {
    StorageEngine engine;
    assert(engine.createDatabase(db) == DBStatus::OK);
    // a_b.idx is a primary index on a_b. No index named b exists on a.
    create(engine, "a", true);
    create(engine, "a_b", false);
    create(engine, "a_b_c", true);
    create(engine, "control", false);
    auto* wal = engine.getWAL(db);
    assert(wal);
    const std::vector<uint8_t> pair{XLOG_INDEX_FILE_BEFORE, XLOG_INDEX_FILE_AFTER};
    Images expected;
    for (const std::string owner : {"a_b", "control"}) {
        for (const auto* suffix : {".idx", ".idx_by_pair", "_v.idx", "_v.hidx", "_v.bidx"})
            expected.emplace(owner + suffix, pair);
    }
    for (int round = 1; round <= 3; ++round) {
        if (round == 3) assert(engine.checkpoint(db));
        const auto start = wal->currentWriteLsn();
        assert(engine.beginTransaction(db) == DBStatus::OK);
        for (const auto* table : {"a", "a_b", "a_b_c", "control"}) {
            assert(engine.insert(db, table, {{"id", std::to_string(round)}, {"v", "11"}})
                   == DBStatus::OK);
        }
        assert(engine.commitTransaction() == DBStatus::OK);
        const auto images = readImages(*wal, start);
        assert(images == (round == 2 ? Images{} : expected));
    }
    assert(engine.beginTransaction(db) == DBStatus::OK);
    assert(engine.insert(db, "a_b", {{"id", "4"}, {"v", "12"}}) == DBStatus::OK);
    assert(engine.rollbackTransaction() == DBStatus::OK);
    assert(engine.query(db, "a_b", {"=id 4"}, {"id"}).empty());
    assert(engine.query(db, "a_b", {}, {"id"}).size() == 3);
    assert(engine.dropDatabase(db) == DBStatus::OK);
    std::cout << "Index WAL ownership and checkpoint epochs passed\n";
}
