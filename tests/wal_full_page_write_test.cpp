// WAL full page write test: verify checkpoint and subsequent page images.

#include "TableManage.h"
#include "Config.h"
#include "WAL.h"
#include "storage/HeapWalIdentity.h"
#include <filesystem>
#include <iostream>
#include <cassert>

dbms::Config g_config;

using namespace dbms;

int main() {
    std::string dbname = "wal_fpw_db";
    std::filesystem::remove_all(dbname);
    std::filesystem::remove_all(dbname + ".txn_backup");
    std::filesystem::remove_all(".txnid");

    {
        StorageEngine engine;
        assert(engine.createDatabase(dbname) == DBStatus::OK);

        TableSchema tbl;
        tbl.tablename = "t";
        tbl.formatVersion = 2;
        tbl.append(makeIntColumn("id", false, 0, true));
        tbl.append(makeVarCharColumn("name", false, 50, false));
        assert(engine.createTable(dbname, tbl) == DBStatus::OK);

        // Insert first row and commit.
        assert(engine.beginTransaction(dbname) == DBStatus::OK);
        std::map<std::string, std::string> vals;
        vals["id"] = "1";
        vals["name"] = "alice";
        assert(engine.insert(dbname, "t", vals) == DBStatus::OK);
        assert(engine.commitTransaction() == DBStatus::OK);

        // Checkpoint.
        engine.checkpoint(dbname);

        // Insert second row and commit.
        assert(engine.beginTransaction(dbname) == DBStatus::OK);
        vals["id"] = "2";
        vals["name"] = "bob";
        assert(engine.insert(dbname, "t", vals) == DBStatus::OK);
        assert(engine.commitTransaction() == DBStatus::OK);
    }

    std::filesystem::path walDir = std::filesystem::path(dbname) / "pg_wal";
    WALManager wal(walDir);
    assert(wal.ensureOpen());

    bool foundCheckpoint = false;
    bool foundPostCheckpointImage = false;
    bool postCheckpoint = false;
    Lsn checkpointLsn = 0;
    Lsn lsn = 0;
    while (true) {
        auto recOpt = wal.ReadRecord(lsn);
        if (!recOpt) break;
        const XLogRecord& rec = *recOpt;
        if (rec.rmid() == RM_CHECKPOINT_ID) {
            foundCheckpoint = true;
            checkpointLsn = lsn;
            postCheckpoint = true;
        }
        if (postCheckpoint && rec.rmid() == RM_HEAP_ID &&
            (rec.info() == XLOG_HEAP_PAGE_BEFORE || rec.info() == XLOG_HEAP_PAGE_AFTER)) {
            foundPostCheckpointImage = true;
            heap_wal_identity::PageImage image;
            assert(heap_wal_identity::decodePageImage(rec, image) && image.gapLength > 4096);
            assert(image.relationId);
            const auto unexpected = [](const auto&...) { return false; };
            assert(RedoApplyRecord(rec,
                [](const std::string& table, uint32_t block, uint32_t fork, const char* bytes, size_t size) {
                    return table == "t" && fork == 0 && size == PgPage::PAGE_SIZE &&
                        PgPage(const_cast<char*>(bytes)).isValid(block);
                }, unexpected, unexpected, unexpected));
        }
        lsn += rec.header.xl_tot_len;
    }
    assert(foundCheckpoint);
    assert(foundPostCheckpointImage);
    assert(checkpointLsn > 0);
    std::cout << "[WAL FPW] checkpoint record and post-checkpoint page image found\n";

    // Cleanup
    std::filesystem::remove_all(dbname);
    std::filesystem::remove_all(dbname + ".txn_backup");
    std::filesystem::remove_all(".txnid");

    std::cout << "[WAL FPW] all passed\n";
    return 0;
}
