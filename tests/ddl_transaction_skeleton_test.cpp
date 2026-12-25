// ============================================================================
// DDL Transaction Skeleton Test — Phase 4 Wave 0.4
// ============================================================================

#include "commands/DdlTransaction.h"
#include "commands/DdlExecutor.h"
#include "commands/TableManage.h"
#include "parser/parser.h"
#include "Session.h"
#include "catalog/type_registry.h"
#include "catalog/CatalogService.h"
#include "catalog/systables.h"
#include "access/BPTree.h"
#include "storage/WAL.h"
#include <algorithm>
#include <cassert>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <string>
#include <atomic>
#include <chrono>
#include <thread>
#include "test_utils.h"

extern dbms::StorageEngine g_engine;

namespace fs = std::filesystem;

static void cleanup(const std::string& db) {
    if (!fs::exists(db)) return;
    // Close cached files and coordinate with background writeback before
    // removing a database that is still known to the shared engine.
    const auto status = g_engine.dropDatabase(db);
    assert(status == dbms::DBStatus::OK);
    assert(!fs::exists(db));
}

static bool pathExistsWithPrefix(const std::string& prefix) {
    for (const auto& entry : fs::directory_iterator(".")) {
        if (entry.path().filename().string().rfind(prefix, 0) == 0) {
            return true;
        }
    }
    return false;
}

static void setupSession(Session& s, const std::string& db) {
    s.username = "testuser";
    s.permission = 1;
    s.currentDB = db;
}

static void test_rollback_create() {
    std::string db = testDbPath("ddl_txn_t1");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    Session s;
    setupSession(s, db);
    dbms::DdlTransaction txn(s);
    assert(txn.begin());

    dbms::TableSchema tbl;
    tbl.tablename = "rollback_tbl";
    dbms::Column col = dbms::makeIntColumn("id", true, 2, true);
    tbl.append(col);
    assert(g_engine.createTable(db, tbl) == dbms::DBStatus::OK);
    assert(g_engine.tableExists(db, "rollback_tbl"));

    txn.recordCreate(dbms::DdlObjectKind::Table, "rollback_tbl");
    txn.rollback();

    assert(!g_engine.tableExists(db, "rollback_tbl"));
    assert(!g_engine.inTransaction());

    cleanup(db);
    std::cout << "[DDL-TXN] rollback create OK" << std::endl;
}

static void test_commit_survives() {
    std::string db = testDbPath("ddl_txn_t2");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    Session s;
    setupSession(s, db);
    dbms::DdlTransaction txn(s);
    assert(txn.begin());

    dbms::TableSchema tbl;
    tbl.tablename = "commit_tbl";
    tbl.append(dbms::makeIntColumn("id", true, 2, true));
    assert(g_engine.createTable(db, tbl) == dbms::DBStatus::OK);
    txn.recordCreate(dbms::DdlObjectKind::Table, "commit_tbl");
    txn.commit();

    assert(g_engine.tableExists(db, "commit_tbl"));
    assert(!g_engine.inTransaction());

    cleanup(db);
    std::cout << "[DDL-TXN] commit survives OK" << std::endl;
}

static void test_commit_failure_is_propagated_and_restored() {
    std::string db = testDbPath("ddl_txn_t_commit_failure");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    Session s;
    setupSession(s, db);
    dbms::DdlExecutor ddl;
    assert(!ddl.executeSql(
        "CREATE TABLE deferred_tbl (id INT PRIMARY KEY, price INT, "
        "CONSTRAINT chk_price CHECK (price > 0) DEFERRABLE INITIALLY DEFERRED)",
        s));

    dbms::DdlTransaction txn(s);
    assert(txn.begin());
    txn.enableSnapshotRollback();
    txn.markSnapshotDirty();
    dbms::Column extra = dbms::makeIntColumn("extra", false, 0, false);
    assert(g_engine.alterTableAddColumn(db, "deferred_tbl", extra) == dbms::DBStatus::OK);
    assert(g_engine.getTableSchema(db, "deferred_tbl").len() == 3);
    assert(g_engine.insert(db, "deferred_tbl", {{"id", "1"}, {"price", "0"},
                                                  {"extra", "7"}}) == dbms::DBStatus::OK);

    // The deferred CHECK aborts the engine transaction.  DdlTransaction must
    // return failure and restore the physical DDL snapshot instead of letting
    // the caller print a success message for a failed commit.
    assert(!txn.commit());
    assert(!txn.isActive());
    assert(!txn.isCommitted());
    assert(!g_engine.inTransaction());
    assert(g_engine.getTableSchema(db, "deferred_tbl").len() == 2);
    assert(g_engine.query(db, "deferred_tbl", {"=id 1"}, {"price"}).empty());

    cleanup(db);
    std::cout << "[DDL-TXN] commit failure propagation and snapshot restore OK" << std::endl;
}

static void test_engine_transaction_backup_lifecycle() {
    std::string db = testDbPath("ddl_txn_t_backup_lifecycle");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    dbms::TableSchema tbl;
    tbl.tablename = "lifecycle_tbl";
    tbl.append(dbms::makeIntColumn("id", false, 2, true));
    assert(g_engine.createTable(db, tbl) == dbms::DBStatus::OK);

    assert(g_engine.beginTransaction(db) == dbms::DBStatus::OK);
    assert(g_engine.insert(db, "lifecycle_tbl", {{"id", "1"}}) == dbms::DBStatus::OK);
    assert(g_engine.commitTransaction() == dbms::DBStatus::OK);
    assert(!fs::exists(db + ".txn_backup"));

    assert(g_engine.beginTransaction(db) == dbms::DBStatus::OK);
    assert(g_engine.insert(db, "lifecycle_tbl", {{"id", "2"}}) == dbms::DBStatus::OK);
    assert(g_engine.rollbackTransaction() == dbms::DBStatus::OK);
    assert(!fs::exists(db + ".txn_backup"));

    cleanup(db);
    std::cout << "[DDL-TXN] engine backup lifecycle OK" << std::endl;
}

static void test_unlogged_drop_rollback_preserves_rows() {
    const std::string db = testDbPath("ddl_txn_unlogged_drop_rollback");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    dbms::TableSchema table;
    table.tablename = "unlogged_rollback";
    table.formatVersion = 2;
    table.isUnlogged = true;
    table.append(dbms::makeIntColumn("v", false, 4));
    table.append(dbms::makeTextColumn("payload", false));
    assert(g_engine.createTable(db, table) == dbms::DBStatus::OK);
    assert(g_engine.createIndex(db, "unlogged_rollback", "v") ==
           dbms::DBStatus::OK);
    const std::string committedPayload(5000, 'x');
    const std::string rolledBackPayload(5000, 'y');
    assert(g_engine.insert(db, "unlogged_rollback",
                           {{"v", "7"}, {"payload", committedPayload}}) ==
           dbms::DBStatus::OK);

    Session session;
    setupSession(session, db);
    dbms::DdlExecutor ddl;
    assert(g_engine.beginTransaction(db) == dbms::DBStatus::OK);
    assert(g_engine.insert(db, "unlogged_rollback",
                           {{"v", "8"}, {"payload", rolledBackPayload}}) ==
           dbms::DBStatus::OK);
    assert(!ddl.executeSql("DROP TABLE unlogged_rollback", session));
    assert(!g_engine.tableExists(db, "unlogged_rollback"));
    assert(g_engine.rollbackTransaction() == dbms::DBStatus::OK);
    assert(g_engine.tableExists(db, "unlogged_rollback"));
    assert(g_engine.query(db, "unlogged_rollback", {}, {"v"}) ==
           std::vector<std::string>{"7 "});
    assert(g_engine.query(db, "unlogged_rollback", {"=v 7"}, {"payload"}) ==
           std::vector<std::string>{committedPayload + " "});
    dbms::BPTree* index = g_engine.getSecondaryIndex(
        db, "unlogged_rollback", "v");
    assert(index && index->searchMulti("7").size() == 1);
    assert(index->searchMulti("8").empty());

    cleanup(db);
    std::cout << "[DDL-TXN] unlogged DROP rollback keeps rows OK" << std::endl;
}

static void test_nested_begin_preserves_active_transaction() {
    std::string db = testDbPath("ddl_txn_t_nested_begin");
    std::string otherDb = testDbPath("ddl_txn_t_nested_begin_other");
    cleanup(db);
    cleanup(otherDb);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);
    assert(g_engine.createDatabase(otherDb, "utf8") == dbms::DBStatus::OK);

    Session s;
    setupSession(s, db);
    dbms::DdlExecutor ddl;
    assert(!ddl.executeSql(
        "CREATE TABLE deferred_begin (id INT PRIMARY KEY, price INT, "
        "CONSTRAINT chk_price CHECK (price > 0) DEFERRABLE INITIALLY DEFERRED)",
        s));

    assert(g_engine.beginTransaction(db) == dbms::DBStatus::OK);
    assert(g_engine.insert(db, "deferred_begin", {{"id", "1"}, {"price", "0"}}) ==
           dbms::DBStatus::OK);
    // PostgreSQL treats BEGIN inside an active transaction as a warning/no-op.
    // It must not run deferred checks or publish the current transaction.
    assert(g_engine.beginTransaction(db) == dbms::DBStatus::OK);
    assert(g_engine.inTransaction());
    assert(g_engine.query(
               db, "deferred_begin", {"=id 1"}, {"price"}).size() == 1);

    // An embedded caller also cannot switch databases by starting a second
    // transaction; rejection must leave the original transaction intact.
    assert(g_engine.beginTransaction(otherDb) == dbms::DBStatus::INVALID_VALUE);
    assert(g_engine.inTransaction());
    assert(g_engine.rollbackTransaction() == dbms::DBStatus::OK);
    assert(g_engine.query(
               db, "deferred_begin", {"=id 1"}, {"price"}).empty());
    assert(!fs::exists(db + ".txn_backup"));

    cleanup(db);
    cleanup(otherDb);
    std::cout << "[DDL-TXN] nested BEGIN preserves active transaction OK"
              << std::endl;
}

static void test_snapshot_ddl_serializes_database_backends(
        dbms::DdlTransaction::SnapshotTiming snapshotTiming) {
    std::string db = testDbPath("ddl_txn_t_snapshot_lock");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    dbms::TableSchema tbl;
    tbl.tablename = "snapshot_lock_tbl";
    tbl.append(dbms::makeIntColumn("id", false, 2, true));
    assert(g_engine.createTable(db, tbl) == dbms::DBStatus::OK);

    // A file snapshot is only safe while the database is quiescent. The
    // second backend must wait instead of committing data that a later
    // physical restore could erase.
    auto other = std::make_unique<dbms::StorageEngine>();
    Session s;
    setupSession(s, db);
    dbms::DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    assert(txn.begin(snapshotTiming));
    const bool deferred = snapshotTiming == dbms::DdlTransaction::SnapshotTiming::BeforeChange;
    assert(g_engine.hasTransactionBackup() == !deferred);

    std::atomic<bool> returned{false};
    dbms::DBStatus otherStatus = dbms::DBStatus::INVALID_VALUE;
    std::thread worker([&] {
        otherStatus = other->beginTransaction(db);
        returned = true;
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    assert(!returned.load());
    if (deferred) {
        assert(txn.enableSnapshotRollback());
        assert(g_engine.hasTransactionBackup());
        assert(!returned.load());
    }

    txn.rollback();
    worker.join();
    assert(returned.load());
    assert(otherStatus == dbms::DBStatus::OK);
    assert(other->rollbackTransaction() == dbms::DBStatus::OK);
    other.reset();
    assert(!pathExistsWithPrefix(db + ".txn_backup."));

    cleanup(db);
    std::cout << "[DDL-TXN] snapshot database lock serialization OK" << std::endl;
}

static void test_unfinished_snapshot_recovers_on_restart() {
    const std::string db = testDbPath("ddl_txn_t_snapshot_recovery");
    const std::string backup = db + ".txn_backup.900001";
    const std::string statementBackup =
        db + ".ddl_statement_backup.900001.0";
    cleanup(db);
    fs::remove_all(backup);
    fs::remove_all(statementBackup);

    {
        dbms::StorageEngine source;
        assert(source.createDatabase(db, "utf8") == dbms::DBStatus::OK);
        dbms::TableSchema tbl;
        tbl.tablename = "recovery_tbl";
        tbl.append(dbms::makeIntColumn("id", false, 2, true));
        assert(source.createTable(db, tbl) == dbms::DBStatus::OK);
        assert(source.physicalBackup(db, backup));
        assert(source.physicalBackup(db, statementBackup));
        assert(source.alterTableAddColumn(
                   db, "recovery_tbl", dbms::makeIntColumn("after_crash", true, 0, false)) ==
               dbms::DBStatus::OK);
        assert(source.getTableSchema(db, "recovery_tbl").len() == 2);
    }

    // No COMMIT record exists for the synthetic snapshot xid, so startup
    // recovery must restore the pre-DDL image and remove the snapshot.
    {
        dbms::StorageEngine restarted;
        assert(restarted.getTableSchema(db, "recovery_tbl").len() == 1);
        assert(!std::filesystem::exists(backup));
        assert(!std::filesystem::exists(statementBackup));
    }

    cleanup(db);
    fs::remove_all(statementBackup);
    std::cout << "[DDL-TXN] unfinished snapshot restart recovery OK" << std::endl;
}

static void test_create_table_post_action_rollback() {
    std::string db = testDbPath("ddl_txn_t_post_action");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    // Force persistConstraintMetadata() to fail after the physical table has
    // already been created. DdlTransaction must remove the relation.
    fs::create_directory(db + "/constraint_fail.params");
    Session s;
    setupSession(s, db);
    dbms::DdlExecutor ddl;
    bool err = ddl.executeSql(
        "CREATE TABLE constraint_fail (id INT, CONSTRAINT ck CHECK (id > 0))", s);
    assert(err);
    assert(!g_engine.tableExists(db, "constraint_fail"));
    assert(!fs::exists(db + "/constraint_fail.stc"));
    assert(!fs::exists(db + "/constraint_fail.dt"));
    for (const auto& name : g_engine.getTableNames(db)) assert(name != "constraint_fail");

    fs::create_directory(db + "/identity_constraint_fail.params");
    err = ddl.executeSql(
        "CREATE TABLE identity_constraint_fail (id INT GENERATED BY DEFAULT AS IDENTITY, "
        "CONSTRAINT ck CHECK (id > 0))", s);
    assert(err);
    assert(!g_engine.tableExists(db, "identity_constraint_fail"));
    assert(!g_engine.sequenceExists(db, "identity_constraint_fail_id_seq"));

    cleanup(db);
    std::cout << "[DDL-TXN] post-create failure rollback OK" << std::endl;
}

static void test_wal_catalog_record() {
    std::string db = testDbPath("ddl_txn_t3");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    Session s;
    setupSession(s, db);
    dbms::DdlExecutor ddl;
    bool err = ddl.executeSql("CREATE TABLE wal_tbl (id INT)", s);
    assert(!err);
    assert(g_engine.tableExists(db, "wal_tbl"));

    dbms::WALManager* wal = g_engine.getWAL(db);
    assert(wal != nullptr);

    bool found = false;
    uint64_t catalogXid = 0;
    bool committed = false;
    size_t records = 0;
    // This is an exact-position scan. ReadNextRecord skips the record at
    // a nonzero position, so advancing that position by the returned length
    // can skip the catalog record and eventually read inside a record.
    dbms::Lsn lsn = wal->earliestAvailableLsn();
    while (true) {
        auto rec = wal->ReadRecord(lsn);
        if (!rec) break;
        ++records;
        if (rec->rmid() == dbms::RM_CATALOG_ID) {
            // Keep the original real SQL producer and verify its actual
            // operation, table name and transaction, not any catalog record.
            assert(rec->info() == dbms::XLOG_CATALOG_CREATE);
            const std::string type = "table";
            const std::string name = "wal_tbl";
            std::vector<char> expected{static_cast<char>(type.size())};
            expected.insert(expected.end(), type.begin(), type.end());
            expected.push_back(static_cast<char>(name.size()));
            expected.insert(expected.end(), name.begin(), name.end());
            assert(rec->data.size() >= expected.size());
            assert(std::equal(expected.begin(), expected.end(), rec->data.begin()));
            assert(rec->header.xl_xid != 0);
            catalogXid = rec->header.xl_xid;
            found = true;
        }
        if (rec->rmid() == dbms::RM_XACT_ID &&
            rec->info() == dbms::XLOG_XACT_COMMIT &&
            catalogXid != 0 && rec->header.xl_xid == catalogXid) committed = true;
        assert(rec->header.xl_tot_len >= sizeof(dbms::XLogRecHeader));
        assert(lsn + rec->header.xl_tot_len > lsn);
        lsn += rec->header.xl_tot_len;
    }

    assert(found);
    assert(committed);
    std::cout << "[DDL-TXN WAL] scanned=" << records
              << " actual CREATE table=wal_tbl xid=" << catalogXid
              << " matching COMMIT=" << committed << std::endl;

    cleanup(db);
    std::cout << "[DDL-TXN] WAL catalog record OK" << std::endl;
}

static void test_executor_uses_transaction() {
    std::string db = testDbPath("ddl_txn_t4");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    Session s;
    setupSession(s, db);
    dbms::DdlExecutor ddl;

    assert(!g_engine.inTransaction());
    bool err = ddl.executeSql("CREATE TABLE exec_tbl (id INT)", s);
    assert(!err);
    assert(g_engine.tableExists(db, "exec_tbl"));
    assert(!g_engine.inTransaction());

    cleanup(db);
    std::cout << "[DDL-TXN] executor uses transaction OK" << std::endl;
}

static void test_explicit_transaction_ddl_rollback_and_savepoint() {
    const std::string db = testDbPath("ddl_txn_t_outer_transaction");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    Session s;
    setupSession(s, db);
    dbms::DdlExecutor ddl;

    assert(g_engine.beginTransaction(db) == dbms::DBStatus::OK);
    assert(!ddl.executeSql("CREATE TABLE outer_first (id INT PRIMARY KEY)", s));
    assert(!ddl.executeSql("CREATE TABLE outer_second (id INT PRIMARY KEY)", s));
    assert(g_engine.tableExists(db, "outer_first"));
    assert(g_engine.tableExists(db, "outer_second"));
    // get() is borrowed only until refresh/rollback. Inspect the actual
    // current owner after each boundary instead of dereferencing an evicted
    // model; retained-generation lifetime has separate explicit-lease tests.
    const auto catalog = [&]() -> dbms::CatalogManager& {
        return g_engine.catalogService().get(db);
    };
    assert(catalog().resolveRelation("outer_first", {"public"}) != nullptr);
    assert(catalog().resolveRelation("outer_second", {"public"}) != nullptr);
    assert(g_engine.prepareTransaction("ddl_prepare_rejected") ==
           dbms::DBStatus::INVALID_VALUE);
    assert(g_engine.rollbackTransaction() == dbms::DBStatus::OK);
    assert(!g_engine.tableExists(db, "outer_first"));
    assert(!g_engine.tableExists(db, "outer_second"));
    assert(catalog().resolveRelation("outer_first", {"public"}) == nullptr);
    assert(catalog().resolveRelation("outer_second", {"public"}) == nullptr);

    assert(g_engine.beginTransaction(db) == dbms::DBStatus::OK);
    assert(!ddl.executeSql("CREATE TABLE savepoint_first (id INT PRIMARY KEY)", s));
    assert(g_engine.savepoint("after_first") == dbms::DBStatus::OK);
    assert(!ddl.executeSql("CREATE TABLE savepoint_second (id INT PRIMARY KEY)", s));
    assert(catalog().resolveRelation("savepoint_first", {"public"}) != nullptr);
    assert(catalog().resolveRelation("savepoint_second", {"public"}) != nullptr);
    assert(g_engine.rollbackToSavepoint("after_first") == dbms::DBStatus::OK);
    assert(g_engine.tableExists(db, "savepoint_first"));
    assert(!g_engine.tableExists(db, "savepoint_second"));
    assert(catalog().resolveRelation("savepoint_first", {"public"}) != nullptr);
    assert(catalog().resolveRelation("savepoint_second", {"public"}) == nullptr);
    assert(g_engine.commitTransaction() == dbms::DBStatus::OK);
    assert(g_engine.tableExists(db, "savepoint_first"));

    g_engine.catalogService().evict(db);
    dbms::CatalogManager& reloaded = g_engine.catalogService().get(db);
    assert(reloaded.resolveRelation("savepoint_first", {"public"}) != nullptr);
    assert(reloaded.resolveRelation("savepoint_second", {"public"}) == nullptr);

    g_engine.catalogService().evict(db);
    cleanup(db);
    std::cout << "[DDL-TXN] explicit transaction DDL rollback and savepoint OK" << std::endl;
}

static void test_drop_and_replace_restore_before_outer_row_undo() {
    const std::string db = testDbPath("ddl_txn_t_drop_restore");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    Session s;
    setupSession(s, db);
    dbms::DdlExecutor ddl;
    assert(!ddl.executeSql("CREATE TABLE drop_restore (id INT PRIMARY KEY)", s));
    assert(!ddl.executeSql("CREATE TABLE replace_source (id INT PRIMARY KEY)", s));
    assert(g_engine.insert(db, "drop_restore", {{"id", "1"}}) == dbms::DBStatus::OK);
    assert(!ddl.executeSql("CREATE VIEW replace_restore AS SELECT id FROM drop_restore", s));
    const std::string oldViewSql = g_engine.getViewSQL(db, "replace_restore");

    assert(g_engine.beginTransaction(db) == dbms::DBStatus::OK);
    assert(g_engine.insert(db, "drop_restore", {{"id", "2"}}) == dbms::DBStatus::OK);
    assert(!ddl.executeSql("DROP TABLE drop_restore CASCADE", s));
    assert(!g_engine.tableExists(db, "drop_restore"));
    assert(g_engine.savepoint("after_drop") == dbms::DBStatus::OK);
    // A later full-snapshot statement owns an auxiliary image; it may join
    // the transaction without consuming the image reserved for full rollback.
    assert(!ddl.executeSql(
        "CREATE OR REPLACE VIEW replace_restore AS SELECT id FROM replace_source", s));
    assert(!g_engine.getViewSQL(db, "replace_restore").empty());
    assert(g_engine.rollbackToSavepoint("after_drop") == dbms::DBStatus::OK);
    assert(!g_engine.tableExists(db, "drop_restore"));
    assert(g_engine.getViewSQL(db, "replace_restore").empty());

    // ROLLBACK TO retains its target. Repeating the same DDL and rollback
    // verifies that the consumed physical image is recreated for the target.
    assert(!ddl.executeSql(
        "CREATE OR REPLACE VIEW replace_restore AS SELECT id FROM replace_source", s));
    assert(g_engine.rollbackToSavepoint("after_drop") == dbms::DBStatus::OK);
    assert(g_engine.getViewSQL(db, "replace_restore").empty());
    assert(!ddl.executeSql(
        "CREATE OR REPLACE VIEW replace_restore AS SELECT id FROM replace_source", s));

    // The snapshot is restored first, then the row undo removes id=2 from
    // the restored table and the pre-transaction view definition survives.
    assert(g_engine.rollbackTransaction() == dbms::DBStatus::OK);
    assert(g_engine.tableExists(db, "drop_restore"));
    const auto restoredId2 = g_engine.query(db, "drop_restore", {"=id 2"}, {"id"});
    const auto restoredId1 = g_engine.query(db, "drop_restore", {"=id 1"}, {"id"});
    assert(restoredId2.empty());
    assert(restoredId1.size() == 1);
    assert(g_engine.getViewSQL(db, "replace_restore") == oldViewSql);

    assert(g_engine.beginTransaction(db) == dbms::DBStatus::OK);
    assert(!ddl.executeSql(
        "CREATE OR REPLACE VIEW replace_restore AS SELECT id FROM replace_source", s));
    assert(g_engine.getViewSQL(db, "replace_restore") != oldViewSql);
    assert(g_engine.rollbackTransaction() == dbms::DBStatus::OK);
    assert(g_engine.getViewSQL(db, "replace_restore") == oldViewSql);

    cleanup(db);
    std::cout << "[DDL-TXN] DROP/REPLACE restore before row undo OK" << std::endl;
}

static void test_alter_statement_rollback() {
    std::string db = testDbPath("ddl_txn_t_alter_atomic");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    Session s;
    setupSession(s, db);
    dbms::DdlExecutor ddl;
    assert(!ddl.executeSql("CREATE TABLE alter_atomic (id INT)", s));

    // The first subcommand succeeds; the second one fails semantically.  A
    // PostgreSQL-style statement boundary must remove the first change too.
    bool err = ddl.executeSql(
        "ALTER TABLE alter_atomic ADD COLUMN first_value INT, DROP COLUMN missing_value", s);
    assert(err);
    const auto table = g_engine.getTableSchema(db, "alter_atomic");
    assert(table.len() == 1);
    assert(table.cols[0].dataName == "id");
    assert(!fs::exists(db + ".txn_backup"));
    assert(!g_engine.inTransaction());

    cleanup(db);
    std::cout << "[DDL-TXN] ALTER statement rollback OK" << std::endl;
}

static void test_alter_and_truncate_join_outer_transaction() {
    const std::string db = testDbPath("ddl_txn_outer_rewrite");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    Session s;
    setupSession(s, db);
    dbms::DdlExecutor ddl;
    assert(!ddl.executeSql("CREATE TABLE rewrite_target (id INT)", s));
    assert(g_engine.insert(db, "rewrite_target", {{"id", "1"}}) ==
           dbms::DBStatus::OK);

    assert(g_engine.beginTransaction(db) == dbms::DBStatus::OK);
    assert(g_engine.insert(db, "rewrite_target", {{"id", "2"}}) ==
           dbms::DBStatus::OK);
    assert(!ddl.executeSql(
        "ALTER TABLE rewrite_target ADD COLUMN rolled_back INT", s));
    assert(g_engine.inTransaction());
    assert(g_engine.rollbackTransaction() == dbms::DBStatus::OK);
    auto schema = g_engine.getTableSchema(db, "rewrite_target");
    assert(schema.len() == 1 && schema.cols[0].dataName == "id");
    assert(g_engine.query(db, "rewrite_target", {}, {"id"}) ==
           std::vector<std::string>{"1 "});

    // A savepoint declared before the first physical DDL uses the outer
    // transaction image plus row undo to recover its earlier boundary.
    assert(g_engine.beginTransaction(db) == dbms::DBStatus::OK);
    assert(g_engine.savepoint("before_rewrite") == dbms::DBStatus::OK);
    assert(g_engine.insert(db, "rewrite_target", {{"id", "2"}}) ==
           dbms::DBStatus::OK);
    assert(!ddl.executeSql(
        "ALTER TABLE rewrite_target ADD COLUMN savepoint_value INT", s));
    assert(g_engine.rollbackToSavepoint("before_rewrite") ==
           dbms::DBStatus::OK);
    schema = g_engine.getTableSchema(db, "rewrite_target");
    assert(schema.len() == 1 && schema.cols[0].dataName == "id");
    assert(g_engine.query(db, "rewrite_target", {}, {"id"}) ==
           std::vector<std::string>{"1 "});
    assert(g_engine.commitTransaction() == dbms::DBStatus::OK);

    // A savepoint created after DDL captures that DDL state. Later rewrites
    // can be rolled back repeatedly without losing the earlier ALTER.
    assert(g_engine.beginTransaction(db) == dbms::DBStatus::OK);
    assert(!ddl.executeSql(
        "ALTER TABLE rewrite_target ADD COLUMN kept_by_savepoint INT", s));
    assert(g_engine.savepoint("after_rewrite") == dbms::DBStatus::OK);
    assert(!ddl.executeSql(
        "ALTER TABLE rewrite_target ADD COLUMN removed_once INT", s));
    assert(g_engine.rollbackToSavepoint("after_rewrite") ==
           dbms::DBStatus::OK);
    schema = g_engine.getTableSchema(db, "rewrite_target");
    assert(schema.len() == 2);
    assert(schema.cols[1].dataName == "kept_by_savepoint");
    assert(!ddl.executeSql(
        "ALTER TABLE rewrite_target ADD COLUMN removed_twice INT", s));
    assert(g_engine.rollbackToSavepoint("after_rewrite") ==
           dbms::DBStatus::OK);
    schema = g_engine.getTableSchema(db, "rewrite_target");
    assert(schema.len() == 2);
    assert(schema.cols[1].dataName == "kept_by_savepoint");
    assert(g_engine.releaseSavepoint("after_rewrite") == dbms::DBStatus::OK);
    assert(!pathExistsWithPrefix(db + ".ddl_statement_backup."));
    assert(g_engine.rollbackTransaction() == dbms::DBStatus::OK);
    schema = g_engine.getTableSchema(db, "rewrite_target");
    assert(schema.len() == 1 && schema.cols[0].dataName == "id");

    // Row changes made after the DDL snapshot are already removed by the
    // physical restore. They must not be replayed against the older schema.
    assert(g_engine.beginTransaction(db) == dbms::DBStatus::OK);
    assert(!ddl.executeSql(
        "ALTER TABLE rewrite_target ADD COLUMN later_value INT", s));
    assert(g_engine.insert(
               db, "rewrite_target", {{"id", "4"}, {"later_value", "9"}}) ==
           dbms::DBStatus::OK);
    assert(g_engine.rollbackTransaction() == dbms::DBStatus::OK);
    schema = g_engine.getTableSchema(db, "rewrite_target");
    assert(schema.len() == 1 && schema.cols[0].dataName == "id");
    assert(g_engine.query(db, "rewrite_target", {}, {"id"}) ==
           std::vector<std::string>{"1 "});

    // Multiple file-rewriting DDL statements may share one outer transaction.
    assert(g_engine.beginTransaction(db) == dbms::DBStatus::OK);
    assert(!ddl.executeSql(
        "ALTER TABLE rewrite_target ADD COLUMN first_change INT", s));
    assert(!ddl.executeSql(
        "ALTER TABLE rewrite_target ADD COLUMN second_change INT", s));
    schema = g_engine.getTableSchema(db, "rewrite_target");
    assert(schema.len() == 3);
    assert(g_engine.rollbackTransaction() == dbms::DBStatus::OK);
    schema = g_engine.getTableSchema(db, "rewrite_target");
    assert(schema.len() == 1 && schema.cols[0].dataName == "id");
    assert(!pathExistsWithPrefix(db + ".ddl_statement_backup."));

    // COMMIT keeps both schema changes and removes both the outer and
    // statement-level images; neither may be replayed at the next startup.
    assert(g_engine.beginTransaction(db) == dbms::DBStatus::OK);
    assert(!ddl.executeSql(
        "ALTER TABLE rewrite_target ADD COLUMN committed_first INT", s));
    assert(g_engine.savepoint("commit_image") == dbms::DBStatus::OK);
    assert(!ddl.executeSql(
        "ALTER TABLE rewrite_target ADD COLUMN committed_second INT", s));
    assert(g_engine.commitTransaction() == dbms::DBStatus::OK);
    schema = g_engine.getTableSchema(db, "rewrite_target");
    assert(schema.len() == 3);
    assert(schema.cols[1].dataName == "committed_first");
    assert(schema.cols[2].dataName == "committed_second");
    assert(!pathExistsWithPrefix(db + ".txn_backup."));
    assert(!pathExistsWithPrefix(db + ".ddl_statement_backup."));

    // Failure in a later statement restores only that statement. The first
    // successful DDL remains visible until the outer transaction rolls back.
    assert(g_engine.beginTransaction(db) == dbms::DBStatus::OK);
    assert(!ddl.executeSql(
        "ALTER TABLE rewrite_target ADD COLUMN retained_change INT", s));
    assert(ddl.executeSql(
        "ALTER TABLE rewrite_target ADD COLUMN leaked_change INT, "
        "DROP COLUMN missing_change", s));
    schema = g_engine.getTableSchema(db, "rewrite_target");
    assert(schema.len() == 4);
    assert(schema.cols[3].dataName == "retained_change");
    assert(g_engine.rollbackTransaction() == dbms::DBStatus::OK);
    schema = g_engine.getTableSchema(db, "rewrite_target");
    assert(schema.len() == 3);
    assert(schema.cols[1].dataName == "committed_first");
    assert(schema.cols[2].dataName == "committed_second");

    assert(g_engine.beginTransaction(db) == dbms::DBStatus::OK);
    assert(g_engine.insert(db, "rewrite_target", {{"id", "3"}}) ==
           dbms::DBStatus::OK);
    assert(!ddl.executeSql("TRUNCATE rewrite_target", s));
    assert(g_engine.inTransaction());
    assert(g_engine.rollbackTransaction() == dbms::DBStatus::OK);
    assert(g_engine.query(db, "rewrite_target", {}, {"id"}) ==
           std::vector<std::string>{"1 "});

    cleanup(db);
    std::cout << "[DDL-TXN] ALTER/TRUNCATE join outer transaction OK"
              << std::endl;
}

static void test_catalog_drop_plan_is_deferred() {
    std::string db = testDbPath("ddl_txn_t_drop_plan");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    Session s;
    setupSession(s, db);
    dbms::DdlExecutor ddl;
    assert(!ddl.executeSql("CREATE TABLE drop_plan_tbl (id INT)", s));

    auto& cat = g_engine.catalogService().get(db);
    const auto* cls = cat.resolveRelation("drop_plan_tbl", {"public"});
    assert(cls != nullptr);
    const auto plan = cat.planDrop(dbms::PgClassOid_Class, cls->oid,
                                   dbms::CatalogManager::DropBehavior::Restrict);
    assert(plan.ok());
    assert(g_engine.tableExists(db, "drop_plan_tbl"));
    assert(cat.applyDropPlan(plan));
    assert(!cat.resolveRelation("drop_plan_tbl", {"public"}));
    // The plan is independent from physical storage; the executor applies it
    // only after StorageEngine::dropTable succeeds.
    assert(g_engine.tableExists(db, "drop_plan_tbl"));

    assert(g_engine.dropTable(db, "drop_plan_tbl") == dbms::DBStatus::OK);
    cleanup(db);
    std::cout << "[DDL-TXN] catalog drop plan ordering OK" << std::endl;
}

static void test_schema_drop_plan_is_deferred() {
    std::string db = testDbPath("ddl_txn_t_schema_drop_plan");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    Session s;
    setupSession(s, db);
    dbms::DdlExecutor ddl;
    assert(!ddl.executeSql("CREATE SCHEMA app", s));

    auto& cat = g_engine.catalogService().get(db);
    const auto* ns = cat.findNamespaceByName("app");
    assert(ns != nullptr);
    const auto plan = cat.planDrop(dbms::PgClassOid_Namespace, ns->oid,
                                   dbms::CatalogManager::DropBehavior::Restrict);
    assert(plan.ok());
    assert(g_engine.schemaExists(db, "app"));
    assert(cat.applyDropPlan(plan));
    assert(!cat.findNamespaceByName("app"));
    // Catalog planning is independent from physical storage.  The executor
    // applies the plan only after the storage-only schema marker primitive
    // succeeds. The public dropSchema owner also owns catalog planning and
    // must not be called after this test has independently applied its plan.
    assert(g_engine.schemaExists(db, "app"));

    assert(g_engine.dropSchemaMarker(db, "app") == dbms::DBStatus::OK);
    cleanup(db);
    std::cout << "[DDL-TXN] schema catalog drop plan ordering OK" << std::endl;
}

static void test_auxiliary_object_rollback() {
    std::string db = testDbPath("ddl_txn_t_auxiliary_objects");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    Session s;
    setupSession(s, db);
    dbms::DdlTransaction txn(s);
    assert(txn.begin());

    assert(g_engine.createView(db, "rollback_view", "SELECT id FROM rollback_tbl") ==
           dbms::DBStatus::OK);
    txn.recordCreate(dbms::DdlObjectKind::View, "rollback_view");

    dbms::TableSchema relation;
    relation.tablename = "rollback_tbl";
    relation.formatVersion = dbms::DATA_FILE_FORMAT_VERSION;
    relation.append(dbms::makeIntColumn("id", true, 2, true));
    assert(g_engine.createTable(db, relation) == dbms::DBStatus::OK);
    txn.recordCreate(dbms::DdlObjectKind::Table, "rollback_tbl");

    dbms::StorageEngine::Trigger trigger;
    trigger.name = "rollback_trigger";
    trigger.timing = "before";
    trigger.event = "insert";
    trigger.tableName = "rollback_tbl";
    trigger.action = "SELECT 1";
    trigger.forEachRow = true;
    assert(g_engine.createTrigger(db, trigger) == dbms::DBStatus::OK);
    txn.recordCreate(dbms::DdlObjectKind::Trigger, trigger.name, trigger.tableName);

    dbms::StorageEngine::RowPolicy policy;
    policy.name = "rollback_policy";
    policy.cmd = "ALL";
    policy.usingExpr = "true";
    policy.withCheckExpr = "true";
    assert(g_engine.createPolicy(db, "rollback_tbl", policy) == dbms::DBStatus::OK);
    txn.recordCreate(dbms::DdlObjectKind::Policy, policy.name, "rollback_tbl");

    assert(g_engine.createUDF(db, "rollback_udf", "x", "x + 1") == dbms::DBStatus::OK);
    txn.recordCreate(dbms::DdlObjectKind::Function, "rollback_udf");
    assert(g_engine.createTVF(db, "rollback_tvf", "x", "SELECT x") == dbms::DBStatus::OK);
    txn.recordCreate(dbms::DdlObjectKind::Function, "rollback_tvf");

    assert(g_engine.createProcedure(db, "rollback_proc", {}, {"SELECT 1"}) ==
           dbms::DBStatus::OK);
    txn.recordCreate(dbms::DdlObjectKind::Procedure, "rollback_proc");

    dbms::TableSchema materializedBacking;
    materializedBacking.tablename = dbms::StorageEngine::materializedViewPrefix("rollback_mv");
    materializedBacking.formatVersion = dbms::DATA_FILE_FORMAT_VERSION;
    materializedBacking.append(dbms::makeIntColumn("id", true, 2, true));
    assert(g_engine.createTable(db, materializedBacking) == dbms::DBStatus::OK);
    std::filesystem::create_directories(g_engine.viewsDir(db));
    {
        std::ofstream mview(g_engine.viewsDir(db) / "rollback_mv.mview");
        mview << "SELECT 1";
    }
    txn.recordCreate(dbms::DdlObjectKind::MaterializedView, "rollback_mv");

    assert(g_engine.createCollation(db, "rollback_collation_a", "libc", "C") ==
           dbms::DBStatus::OK);
    txn.recordCreate(dbms::DdlObjectKind::Collation, "rollback_collation_a");
    assert(g_engine.createCollation(db, "rollback_collation_b", "libc", "C") ==
           dbms::DBStatus::OK);
    txn.recordCreate(dbms::DdlObjectKind::Collation, "rollback_collation_b");

    txn.rollback();

    assert(!g_engine.viewExists(db, "rollback_view"));
    assert(!g_engine.tableExists(db, "rollback_tbl"));
    assert(!g_engine.udfExists(db, "rollback_udf"));
    assert(!g_engine.tvfExists(db, "rollback_tvf"));
    assert(!g_engine.procedureExists(db, "rollback_proc"));
    assert(!g_engine.isMaterializedView(db, "rollback_mv"));
    assert(!std::filesystem::exists(db + "/.collations"));
    assert(!g_engine.inTransaction());

    cleanup(db);
    std::cout << "[DDL-TXN] auxiliary object rollback OK" << std::endl;
}

static void test_create_index_outer_rollback_restores_all_paths() {
    const std::string db = testDbPath("ddl_txn_index_rollback");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    Session s;
    setupSession(s, db);
    dbms::DdlExecutor ddl;
    assert(!ddl.executeSql("CREATE TABLE indexed (id INT, value TEXT)", s));
    assert(g_engine.insert(db, "indexed", {{"id", "1"}, {"value", "hello world"}}) ==
           dbms::DBStatus::OK);

    const auto assertCatalogAbsent = [&](const std::string& indexName) {
        auto& catalog = g_engine.catalogService().get(db);
        const auto* ns = catalog.findNamespaceByName("public");
        assert(ns != nullptr);
        assert(catalog.findClassByName(indexName, ns->oid) == nullptr);
    };
    const auto rollbackCreate = [&](const std::string& sql,
                                    const std::string& indexName) {
        assert(g_engine.beginTransaction(db) == dbms::DBStatus::OK);
        assert(!ddl.executeSql(sql, s));
        assert(g_engine.getNamedIndex(db, "indexed", indexName).has_value());
        assert(g_engine.rollbackTransaction() == dbms::DBStatus::OK);
        assert(!g_engine.getNamedIndex(db, "indexed", indexName).has_value());
        assertCatalogAbsent(indexName);
    };

    rollbackCreate("CREATE INDEX rollback_btree ON indexed (id)", "rollback_btree");
    assert(g_engine.getIndexedColumns(db, "indexed").empty());
    rollbackCreate("CREATE INDEX rollback_hash ON indexed USING HASH (id)", "rollback_hash");
    assert(g_engine.getHashIndexedColumns(db, "indexed").empty());
    rollbackCreate("CREATE INDEX rollback_gin ON indexed USING GIN (value)", "rollback_gin");
    assert(g_engine.getGinIndexedColumns(db, "indexed").empty());
    rollbackCreate("CREATE INDEX rollback_brin ON indexed USING BRIN (id)", "rollback_brin");
    assert(g_engine.getBrinIndexedColumns(db, "indexed").empty());

    cleanup(db);
    std::cout << "[DDL-TXN] CREATE INDEX outer rollback restores physical/catalog paths OK" << std::endl;
}

int main() {
    dbms::TypeRegistry::instance().bootstrap();
    test_rollback_create();
    test_commit_survives();
    test_commit_failure_is_propagated_and_restored();
    test_engine_transaction_backup_lifecycle();
    test_unlogged_drop_rollback_preserves_rows();
    test_nested_begin_preserves_active_transaction();
    test_snapshot_ddl_serializes_database_backends(dbms::DdlTransaction::SnapshotTiming::AtBegin);
    test_snapshot_ddl_serializes_database_backends(dbms::DdlTransaction::SnapshotTiming::BeforeChange);
    test_unfinished_snapshot_recovers_on_restart();
    test_create_table_post_action_rollback();
    test_wal_catalog_record();
    test_executor_uses_transaction();
    test_explicit_transaction_ddl_rollback_and_savepoint();
    test_drop_and_replace_restore_before_outer_row_undo();
    test_alter_statement_rollback();
    test_alter_and_truncate_join_outer_transaction();
    test_catalog_drop_plan_is_deferred();
    test_schema_drop_plan_is_deferred();
    test_auxiliary_object_rollback();
    test_create_index_outer_rollback_restores_all_paths();
    std::cout << "[DDL-TXN] all passed" << std::endl;
    return 0;
}
