// ============================================================================
// Partitioning execution test — Phase 4 Wave 4.26
// The partitioning machinery (CREATE TABLE ... PARTITION BY, PARTITION OF,
// INSERT routing, ALTER TABLE ATTACH/DETACH PARTITION, sub-partitioning, and
// full-table scan over all partitions) is already implemented in the engine.
// This test exercises the lower-level TableSchema API; DDL-level wiring is
// covered by create_table_options_test.cpp.
// ============================================================================

#include "commands/TableManage.h"
#include "commands/DdlExecutor.h"
#include "catalog/type_registry.h"
#include "common/Config.h"
#include "common/DbError.h"
#include "executor/ExecutionPlan.h"
#include "storage/PageAllocator.h"
#include "storage/PageCrypto.h"
#include "process/MaintenanceProgress.h"
#include "Session.h"
#include <cassert>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <iterator>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>
#include "test_utils.h"

extern dbms::StorageEngine g_engine;
extern dbms::Config g_config;
static void cleanup(const std::string& db) { if (std::filesystem::exists(db)) std::filesystem::remove_all(db); }

static dbms::TableSchema makeSchema(const std::string& tname, const std::vector<std::string>& colDefs) {
    dbms::TableSchema tbl;
    tbl.tablename = tname;
    for (const auto& def : colDefs) {
        size_t sp = def.find(' ');
        std::string cname = def.substr(0, sp);
        std::string ctype = (sp == std::string::npos) ? "" : def.substr(sp + 1);
        dbms::Column col;
        if (ctype == "int") col = dbms::makeIntColumn(cname, true, 2);
        else if (ctype == "date") col = dbms::makeDateColumn(cname, true);
        else if (ctype == "timestamp") col = dbms::makeTimestampColumn(cname, true);
        else if (ctype == "text") col = dbms::makeTextColumn(cname, true);
        else if (ctype == "varchar") col = dbms::makeVarCharColumn(cname, true, 20);
        else col = dbms::makeVarCharColumn(cname, true, 20);
        tbl.append(col);
    }
    return tbl;
}

static std::map<std::string, std::string> readRowKeyedById(const std::string& db, const std::string& tbl) {
    dbms::TableSchema schema = g_engine.getTableSchema(db, tbl);
    std::map<std::string, std::string> out;
    g_engine.forEachRow(db, tbl, [&](uint32_t, uint16_t, const char* data, size_t len) {
        std::string row(data, len);
        std::string id = g_engine.extractColumnValue(row, schema, 0);
        std::string v = g_engine.extractColumnValue(row, schema, 1);
        out[id] = v;
    });
    return out;
}

static size_t rowCount(const std::string& db, const std::string& tbl) {
    size_t n = 0;
    g_engine.forEachRow(db, tbl, [&](uint32_t, uint16_t, const char*, size_t) { ++n; });
    return n;
}

static size_t rowCountInPartitions(
    const std::string& db, const std::string& tbl,
    const std::vector<std::string>& partitions) {
    size_t n = 0;
    assert(g_engine.forEachRow(
        db, tbl,
        [&](uint32_t, uint16_t, const char*, size_t) { ++n; },
        nullptr, partitions));
    return n;
}

// Partition heap names currently share a delimiter-based namespace with
// standalone relation names. Reject both creation orders and renames that
// would alias files, while preserving the already-created relation.
static void test_relation_name_storage_collision_guard() {
    const std::string db = testDbPath("part_locator_collision");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    auto parent = makeSchema("orders", {"id int", "region varchar"});
    parent.partitionType = dbms::TableSchema::PartitionType::List;
    parent.partitionKey = "region";
    parent.listPartitions = {{"p1", {"north"}}};
    assert(g_engine.createTable(db, parent) == dbms::DBStatus::OK);
    assert(g_engine.insert(
               db, "orders", {{"id", "1"}, {"region", "north"}}) ==
           dbms::DBStatus::OK);

    auto unrelated = makeSchema("orders2", {"id int", "region varchar"});
    assert(g_engine.createTable(db, unrelated) == dbms::DBStatus::OK);

    auto renameSource = makeSchema("rename_source", {"id int", "region varchar"});
    assert(g_engine.createTable(db, renameSource) == dbms::DBStatus::OK);
    assert(g_engine.alterTableRenameTable(
               db, "rename_source", "orders#p1") ==
           dbms::DBStatus::INVALID_VALUE);
    assert(g_engine.tableExists(db, "rename_source"));

    auto standalone = makeSchema("orders#p1", {"id int", "region varchar"});
    assert(g_engine.createTable(db, standalone) ==
           dbms::DBStatus::INVALID_ARGUMENT);
    assert(!g_engine.tableExists(db, "orders#p1"));
    assert(rowCount(db, "orders") == 1);
    assert(std::filesystem::is_regular_file(
        std::filesystem::path(db) / "orders#p1.dt"));

    // Simulate a legacy database created before the namespace guard. The
    // overlapping catalog entry now aliases a real partition heap; DROP on
    // either name must fail closed and leave that heap in place.
    const auto legacySchema = std::filesystem::path(db) / "orders#p1.stc";
    std::filesystem::copy_file(
        std::filesystem::path(db) / "orders2.stc", legacySchema);
    std::string tableNameRecord(dbms::MAX_TABLE_NAME_LEN, '\0');
    const std::string legacyName = "orders#p1";
    for (size_t i = 0; i < legacyName.size(); ++i) {
        tableNameRecord[i] = legacyName[i];
    }
    {
        std::ofstream tableList(
            std::filesystem::path(db) / "tlist.lst",
            std::ios::binary | std::ios::app);
        tableList.write(tableNameRecord.data(),
                        static_cast<std::streamsize>(tableNameRecord.size()));
        assert(tableList.good());
    }
    assert(g_engine.tableExists(db, legacyName));
    assert(g_engine.dropTable(db, legacyName) == dbms::DBStatus::INVALID_VALUE);
    assert(g_engine.dropTable(db, "orders") == dbms::DBStatus::INVALID_VALUE);
    assert(std::filesystem::is_regular_file(
        std::filesystem::path(db) / "orders#p1.dt"));

    const std::string reverseDb = testDbPath("part_locator_collision_reverse");
    cleanup(reverseDb);
    assert(g_engine.createDatabase(reverseDb, "utf8") == dbms::DBStatus::OK);
    auto reverseStandalone =
        makeSchema("events#p1", {"id int", "region varchar"});
    assert(g_engine.createTable(reverseDb, reverseStandalone) ==
           dbms::DBStatus::OK);
    assert(g_engine.insert(
               reverseDb, "events#p1",
               {{"id", "7"}, {"region", "south"}}) ==
           dbms::DBStatus::OK);

    auto reverseParent = makeSchema("events", {"id int", "region varchar"});
    reverseParent.partitionType = dbms::TableSchema::PartitionType::List;
    reverseParent.partitionKey = "region";
    reverseParent.listPartitions = {{"p1", {"south"}}};
    assert(g_engine.createTable(reverseDb, reverseParent) ==
           dbms::DBStatus::INVALID_ARGUMENT);
    assert(!g_engine.tableExists(reverseDb, "events"));
    assert(rowCount(reverseDb, "events#p1") == 1);
    assert(std::filesystem::is_regular_file(
        std::filesystem::path(reverseDb) / "events#p1.dt"));

    cleanup(db);
    cleanup(reverseDb);
    std::cout << "[PART] relation storage namespace collisions rejected" << std::endl;
}

// Range-partitioned table: rows route to p1/p2/p3 based on year.
static void test_range_partitioning() {
    std::string db = testDbPath("part_range");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    auto tbl = makeSchema("logs", {"id int", "yr int"});
    tbl.partitionType = dbms::TableSchema::PartitionType::Range;
    tbl.partitionKey = "yr";
    tbl.rangePartitions = {{"p1", "2020"}, {"p2", "2025"}, {"p3", "2100"}};
    tbl.cols[0].isPrimaryKey = true;
    tbl.pkColIndices = {0};
    assert(g_engine.createTable(db, tbl) == dbms::DBStatus::OK);

    assert(g_engine.insert(db, "logs", {{"id", "1"}, {"yr", "2018"}}) == dbms::DBStatus::OK);
    assert(g_engine.insert(db, "logs", {{"id", "2"}, {"yr", "2022"}}) == dbms::DBStatus::OK);
    assert(g_engine.insert(db, "logs", {{"id", "3"}, {"yr", "2030"}}) == dbms::DBStatus::OK);
    assert(g_engine.insert(db, "logs", {{"id", "4"}, {"yr", "2099"}}) == dbms::DBStatus::OK);

    assert(rowCount(db, "logs") == 4);
    auto rows = readRowKeyedById(db, "logs");
    assert(rows["1"] == "2018");
    assert(rows["3"] == "2030");

    const auto checkSample = [&](dbms::HeapSample::Method method, uint64_t cutoff, size_t expected) {
        dbms::TableScanOp scan(&g_engine, db, "logs");
        scan.setTableSample(method, [=] { return dbms::HeapSample{method, cutoff, 17}; });
        assert(scan.open());
        size_t count = 0;
        std::string raw;
        while (scan.next(raw)) ++count;
        assert(!scan.hasError() && count == expected);
        const auto pages = std::stoul(scan.preparedPlanAttributes().at("samplePagesRead"));
        assert(expected == 0 ? pages == 0 : pages >= 3);
        scan.close();
    };
    checkSample(dbms::HeapSample::Method::System, 0, 0);
    checkSample(dbms::HeapSample::Method::System, dbms::HeapSample::full, 4);
    checkSample(dbms::HeapSample::Method::Bernoulli, dbms::HeapSample::full, 4);

    // The existing primary-key index does not retain the leaf identity.
    // Writes using this index must reject the operation before touching a row.
    auto matches = g_engine.query(db, "logs", {"=id 2"}, {});
    assert(matches.size() == 1);
    dbms::PlanContext planContext;
    planContext.dbname = db;
    planContext.tablename = "logs";
    planContext.conds = {{"=", "id", "2"}};
    auto plan = dbms::QueryPlanner::buildSelectPlan(&g_engine, planContext);
    const std::string explain =
        dbms::QueryPlanner::explain(plan, &g_engine, db);
    assert(explain.find("Index Scan") == std::string::npos);
    assert(plan->open());
    std::string plannedRow;
    assert(plan->next(plannedRow));
    assert(!plan->next(plannedRow));
    plan->close();
    assert(g_engine.update(db, "logs", {{"id", "20"}}, {"=id 2"}) ==
           dbms::DBStatus::FEATURE_NOT_SUPPORTED);
    rows = readRowKeyedById(db, "logs");
    assert(rows["2"] == "2022");
    assert(rows.count("20") == 0);
    assert(g_engine.remove(db, "logs", {"=id 1"}) ==
           dbms::DBStatus::FEATURE_NOT_SUPPORTED);
    assert(rowCount(db, "logs") == 4);

    // The primary-key index still stores leaf-local row addresses without
    // recording which leaf owns them.
    assert(g_engine.beginTransaction(db) == dbms::DBStatus::OK);
    assert(g_engine.insert(db, "logs", {{"id", "6"}, {"yr", "2019"}}) ==
           dbms::DBStatus::FEATURE_NOT_SUPPORTED);
    assert(g_engine.rollbackTransaction() == dbms::DBStatus::OK);
    assert(rowCount(db, "logs") == 4);

    // ATTACH a new range partition and insert into it.
    auto res = g_engine.attachPartition(db, "logs", "p4", "FOR VALUES FROM (2100) TO (2200)");
    assert(res == dbms::DBStatus::OK);
    assert(g_engine.insert(db, "logs", {{"id", "5"}, {"yr", "2150"}}) == dbms::DBStatus::OK);
    assert(rowCount(db, "logs") == 5);
    assert(rowCountInPartitions(db, "logs", {"p4"}) == 1);

    // DETACH removes the partition from routing.
    res = g_engine.detachPartition(db, "logs", "p4");
    assert(res == dbms::DBStatus::OK);
    assert(rowCount(db, "logs") == 4);

    cleanup(db);
    std::cout << "[PART] range partitioning OK" << std::endl;
}

// List-partitioned table with a DEFAULT partition.
static void test_list_partitioning() {
    std::string db = testDbPath("part_list");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    auto tbl = makeSchema("events", {"id int", "region varchar"});
    tbl.partitionType = dbms::TableSchema::PartitionType::List;
    tbl.partitionKey = "region";
    tbl.listPartitions = {{"east", {"NY", "NJ"}}, {"west", {"CA", "OR"}}};
    tbl.defaultPartitionName = "other";
    assert(g_engine.createTable(db, tbl) == dbms::DBStatus::OK);

    assert(g_engine.insert(db, "events", {{"id", "1"}, {"region", "NY"}}) == dbms::DBStatus::OK);
    assert(g_engine.insert(db, "events", {{"id", "2"}, {"region", "CA"}}) == dbms::DBStatus::OK);
    assert(g_engine.insert(db, "events", {{"id", "3"}, {"region", "TX"}}) == dbms::DBStatus::OK);

    assert(rowCount(db, "events") == 3);
    auto rows = readRowKeyedById(db, "events");
    assert(rows["1"] == "NY");
    assert(rows["3"] == "TX");

    cleanup(db);
    std::cout << "[PART] list partitioning OK" << std::endl;
}

// RANGE DEFAULT is a physical leaf too: inserts routed past the final bound
// must remain visible to full scans and partition-pruned reads.
static void test_range_default_partition() {
    std::string db = testDbPath("part_range_default");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    auto tbl = makeSchema("measurements", {"id int", "bucket int"});
    tbl.partitionType = dbms::TableSchema::PartitionType::Range;
    tbl.partitionKey = "bucket";
    tbl.rangePartitions = {{"bounded", "20"}};
    tbl.defaultPartitionName = "fallback";
    assert(g_engine.createTable(db, tbl) == dbms::DBStatus::OK);
    assert(std::filesystem::is_regular_file(
        std::filesystem::path(db) / "measurements#fallback.dt"));

    assert(g_engine.insert(
               db, "measurements", {{"id", "1"}, {"bucket", "10"}}) ==
           dbms::DBStatus::OK);
    assert(g_engine.insert(
               db, "measurements", {{"id", "2"}, {"bucket", "30"}}) ==
           dbms::DBStatus::OK);
    assert(rowCount(db, "measurements") == 2);
    const auto fallbackRows =
        g_engine.query(db, "measurements", {"=bucket 30"}, {"id"});
    assert(fallbackRows.size() == 1);
    assert(fallbackRows.front().find('2') != std::string::npos);

    cleanup(db);
    std::cout << "[PART] range default partition OK" << std::endl;
}

static void test_integer_range_query_pruning() {
    using dbms::DBStatus;
    const std::string db = testDbPath("part_range_query_pruning");
    const std::string table = "events";
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == DBStatus::OK);
    auto schema = makeSchema(table, {"k int"});
    schema.partitionType = dbms::TableSchema::PartitionType::Range;
    schema.partitionKey = "k";
    schema.rangePartitions = {{"early", "10"}, {"later", "20"}};
    schema.rangePartitionLowerBounds = {"5", "15"};
    schema.defaultPartitionName = "fallback";
    assert(g_engine.createTable(db, schema) == DBStatus::OK);
    for (const std::string value : {"5", "9", "10", "15", "19", "20"})
        assert(g_engine.insert(db, table, {{"k", value}}) == DBStatus::OK);
    assert(g_engine.checkpoint(db));

    const auto prepared = [&](const std::string& relation, const std::string& predicate) {
        auto query = g_engine.prepareBoundQuery(db,
            "SELECT k FROM " + relation + " WHERE " + predicate + " ORDER BY k LIMIT 10");
        return dbms::QueryPlanner::executePlanWithPrefix(
            dbms::QueryPlanner::buildPreparedSelectPlan(&g_engine, db, relation, std::move(query)));
    };
    const auto lateHeap = std::filesystem::path(db) / "events#later.dt";
    const auto saved = std::filesystem::path(db) / "events#later.saved";
    std::filesystem::rename(lateHeap, saved);
    std::ofstream(lateHeap, std::ios::binary).put('x');

    const auto early = prepared(table, "5 <= k AND k < 10");
    assert(early.ok && (early.structuredRows == std::vector<std::vector<std::string>>{{"5"}, {"9"}}));
    const auto gap = prepared(table, "k >= 10 AND k < 15");
    assert(gap.ok && (gap.structuredRows == std::vector<std::vector<std::string>>{{"10"}}));
    const auto empty = prepared(table, "k >= 20 AND k < 20");
    assert(empty.ok && empty.structuredRows.empty());
    const auto included = prepared(table, "k >= 15 AND k < 20");
    assert(!included.ok && included.errorSqlState == "58030");

    const auto between = prepared(table, "k BETWEEN 5 AND 9");
    assert(between.ok && (between.structuredRows == std::vector<std::vector<std::string>>{{"5"}, {"9"}}));
    const auto outside = prepared(table, "k BETWEEN 5 AND 20 AND k NOT BETWEEN 15 AND 19");
    assert(outside.ok &&
        (outside.structuredRows == std::vector<std::vector<std::string>>{{"5"}, {"9"}, {"10"}, {"20"}}));
    const auto reversed = prepared(table, "k BETWEEN 9 AND 5");
    assert(reversed.ok && reversed.structuredRows.empty());
    const auto wanted = prepared(table, "k BETWEEN 15 AND 19 AND k NOT BETWEEN 19 AND 15");
    assert(!wanted.ok && wanted.errorSqlState == "58030");
    const auto symmetric = prepared(table, "k BETWEEN SYMMETRIC 9 AND 5");
    assert(symmetric.ok && symmetric.structuredRows == between.structuredRows);
    const auto symmetricOutside = prepared(table, "k BETWEEN 5 AND 20 AND k NOT BETWEEN SYMMETRIC 19 AND 15");
    assert(symmetricOutside.ok && symmetricOutside.structuredRows == outside.structuredRows);
    const auto asymmetric = prepared(table, "k BETWEEN ASYMMETRIC 19 AND 15");
    assert(asymmetric.ok && asymmetric.structuredRows.empty());

    std::vector<std::vector<std::string>> directRows;
    std::vector<std::vector<bool>> directNulls;
    const std::vector<std::vector<std::string>> branches{{">=k 5", "<k 10"}, {"=k 20"}};
    g_engine.query(db, table, branches.front(), {"k"}, {}, false, false, false, 0, {},
        &directRows, &directNulls, nullptr, {}, nullptr, nullptr, branches);
    assert((directRows == std::vector<std::vector<std::string>>{{"5"}, {"9"}, {"20"}}));
    assert(std::filesystem::file_size(lateHeap) == 1);

    const auto fallbackHeap = std::filesystem::path(db) / "events#fallback.dt";
    const auto savedFallback = std::filesystem::path(db) / "events#fallback.saved";
    std::filesystem::rename(fallbackHeap, savedFallback);
    std::ofstream(fallbackHeap, std::ios::binary).put('x');
    assert(prepared(table, "k BETWEEN 5 AND 9").ok);
    const auto withNull = prepared(table, "(k BETWEEN 5 AND 9) OR k IS NULL");
    assert(!withNull.ok && withNull.errorSqlState == "58030");
    std::filesystem::rename(savedFallback, fallbackHeap);

    std::filesystem::rename(saved, lateHeap);
    const auto restored = prepared(table, "k >= 15 AND k < 20");
    assert(restored.ok && (restored.structuredRows == std::vector<std::vector<std::string>>{{"15"}, {"19"}}));

    auto oldBounds = makeSchema("old_bounds", {"k int"});
    oldBounds.partitionType = dbms::TableSchema::PartitionType::Range;
    oldBounds.partitionKey = "k";
    oldBounds.rangePartitions = {{"low", "20 "}};
    oldBounds.defaultPartitionName = "fallback";
    assert(g_engine.createTable(db, oldBounds) == DBStatus::OK);
    assert(g_engine.insert(db, "old_bounds", {{"k", "3"}}) == DBStatus::OK);
    assert(rowCountInPartitions(db, "old_bounds", {"fallback"}) == 1);
    const auto legacyBounds = prepared("old_bounds", "k > 2 AND k < 4");
    assert(legacyBounds.ok && (legacyBounds.structuredRows == std::vector<std::vector<std::string>>{{"3"}}));
    assert(g_engine.query(db, "old_bounds", {">k 2", "<k 4"}, {"k"}).size() == 1);

    auto oldRows = makeSchema("old_rows", {"k int"});
    oldRows.partitionType = dbms::TableSchema::PartitionType::Range;
    oldRows.partitionKey = "k";
    oldRows.rangePartitions = {{"low", "-10"}, {"middle", "0"}, {"high", "10"}};
    oldRows.defaultPartitionName = "fallback";
    assert(g_engine.createTable(db, oldRows) == DBStatus::OK);
    assert(g_engine.insert(db, "old_rows", {{"k", "+-3"}}) == DBStatus::OK);
    assert(g_engine.insert(db, "old_rows", {{"k", "0000000000000000000020"}}) == DBStatus::OK);
    const auto legacySign = prepared("old_rows", "k >= -5 AND k < -2");
    assert(legacySign.ok && (legacySign.structuredRows == std::vector<std::vector<std::string>>{{"-3"}}));
    assert(g_engine.query(db, "old_rows", {">=k -5", "<k -2"}, {"k"}).size() == 1);
    assert(rowCountInPartitions(db, "old_rows", {"fallback"}) == 1);
    // A long spelling is encoded using the first bytes of the legacy
    // integer sentinel. Verify the stored value despite its routed location.
    int32_t encodedFailure;
    const auto failure = dbms::INF;
    std::memcpy(&encodedFailure, &failure, sizeof(encodedFailure));
    const auto value = std::to_string(encodedFailure);
    const auto legacyLong = prepared("old_rows", "k = " + value);
    assert(legacyLong.ok && (legacyLong.structuredRows == std::vector<std::vector<std::string>>{{value}}));
    assert(g_engine.query(db, "old_rows", {"=k " + value}, {"k"}).size() == 1);

    dbms::TableSchema oldZero;
    oldZero.tablename = "old_zero";
    oldZero.append(dbms::makeIntColumn("k", true, 4));
    oldZero.partitionType = dbms::TableSchema::PartitionType::Range;
    oldZero.partitionKey = "k";
    oldZero.rangePartitions = {{"low", "10"}};
    oldZero.rangePartitionLowerBounds = {"-10"};
    oldZero.defaultPartitionName = "fallback";
    assert(g_engine.createTable(db, oldZero) == DBStatus::OK);
    assert(g_engine.insert(db, "old_zero", {{"k", "+-0"}}) == DBStatus::OK);
    assert(rowCountInPartitions(db, "old_zero", {"fallback"}) == 1);
    const auto legacyZero = prepared("old_zero", "k = 0");
    assert(legacyZero.ok && (legacyZero.structuredRows == std::vector<std::vector<std::string>>{{"0"}}));
    assert(g_engine.query(db, "old_zero", {"=k 0"}, {"k"}).size() == 1);
    cleanup(db);
}

// Attaching a range must not strand already-routed DEFAULT rows outside the
// new partition's constraint. PostgreSQL rejects that ATTACH with 23514.
static void test_range_attach_validates_default_rows() {
    std::string db = testDbPath("part_attach_default_validation");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    auto conflicting = makeSchema("conflicting", {"id int", "value int"});
    conflicting.partitionType = dbms::TableSchema::PartitionType::Range;
    conflicting.partitionKey = "value";
    conflicting.rangePartitions = {{"below10", "10"}};
    conflicting.defaultPartitionName = "fallback";
    assert(g_engine.createTable(db, conflicting) == dbms::DBStatus::OK);
    assert(g_engine.insert(
               db, "conflicting", {{"id", "1"}, {"value", "15"}}) ==
           dbms::DBStatus::OK);
    assert(g_engine.insert(
               db, "conflicting", {{"id", "2"}, {"value", "25"}}) ==
           dbms::DBStatus::OK);

    const dbms::DBStatus conflictingAttach = g_engine.attachPartition(
        db, "conflicting", "middle", "FOR VALUES FROM (10) TO (20)");
    assert(conflictingAttach == dbms::DBStatus::CHECK_VIOLATION);
    const auto unchanged = g_engine.getTableSchema(db, "conflicting");
    assert(unchanged.rangePartitions.size() == 1);
    assert(unchanged.rangePartitions[0].first == "below10");
    assert(rowCountInPartitions(db, "conflicting", {"fallback"}) == 2);
    assert(rowCount(db, "conflicting") == 2);

    // The SQL DDL boundary should report PostgreSQL's check-violation SQLSTATE
    // and roll back its DDL transaction when the storage check rejects attach.
    Session session;
    session.username = "admin";
    session.permission = 1;
    session.currentDB = db;
    dbms::DdlExecutor ddl;
    auto attachTarget = makeSchema("middle", {"id int", "value int"});
    assert(g_engine.createTable(db, attachTarget) == dbms::DBStatus::OK);
    bool reportedCheckViolation = false;
    try {
        ddl.executeSql(
            "ALTER TABLE conflicting ATTACH PARTITION middle "
            "FOR VALUES FROM (10) TO (20)", session);
    } catch (const dbms::DbError& error) {
        reportedCheckViolation = error.sqlState() == "23514";
    }
    assert(reportedCheckViolation);
    assert(g_engine.getTableSchema(db, "conflicting").rangePartitions.size() == 1);
    assert(rowCountInPartitions(db, "conflicting", {"fallback"}) == 2);

    auto disjoint = makeSchema("disjoint", {"id int", "value int"});
    disjoint.partitionType = dbms::TableSchema::PartitionType::Range;
    disjoint.partitionKey = "value";
    disjoint.rangePartitions = {{"below10", "10"}};
    disjoint.defaultPartitionName = "fallback";
    assert(g_engine.createTable(db, disjoint) == dbms::DBStatus::OK);
    assert(g_engine.insert(
               db, "disjoint", {{"id", "1"}, {"value", "25"}}) ==
           dbms::DBStatus::OK);
    assert(g_engine.attachPartition(
               db, "disjoint", "disjoint_middle",
               "FOR VALUES FROM (10) TO (20)") == dbms::DBStatus::OK);
    assert(g_engine.insert(
               db, "disjoint", {{"id", "2"}, {"value", "15"}}) ==
           dbms::DBStatus::OK);
    assert(rowCountInPartitions(db, "disjoint", {"disjoint_middle"}) == 1);
    assert(rowCountInPartitions(db, "disjoint", {"fallback"}) == 1);

    cleanup(db);
    std::cout << "[PART] RANGE attach validates DEFAULT rows OK" << std::endl;
}

static void test_typed_range_routing_and_predicates() {
    std::string db = testDbPath("part_range_typed");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    auto tbl = makeSchema("numbers", {"id int", "value int"});
    tbl.partitionType = dbms::TableSchema::PartitionType::Range;
    tbl.partitionKey = "value";
    tbl.rangePartitions = {{"lt10", "10"}, {"lt100", "100"}};
    tbl.defaultPartitionName = "overflow";
    assert(g_engine.createTable(db, tbl) == dbms::DBStatus::OK);

    for (const auto& [id, value] :
         std::vector<std::pair<std::string, std::string>>{
             {"1", "2"}, {"2", "10"}, {"3", "20"}, {"4", "100"}}) {
        assert(g_engine.insert(
                   db, "numbers", {{"id", id}, {"value", value}}) ==
               dbms::DBStatus::OK);
    }
    assert(rowCountInPartitions(db, "numbers", {"lt10"}) == 1);
    assert(rowCountInPartitions(db, "numbers", {"lt100"}) == 2);
    assert(rowCountInPartitions(db, "numbers", {"overflow"}) == 1);

    assert(g_engine.query(db, "numbers", {"<value 10"}, {"id"}).size() == 1);
    assert(g_engine.query(db, "numbers", {"<=value 10"}, {"id"}).size() == 2);
    assert(g_engine.query(db, "numbers", {">value 10"}, {"id"}).size() == 2);
    assert(g_engine.query(db, "numbers", {">=value 10"}, {"id"}).size() == 3);
    assert(g_engine.query(db, "numbers", {"=value 20"}, {"id"}).size() == 1);

    auto finite = makeSchema("finite", {"id int", "value int"});
    finite.partitionType = dbms::TableSchema::PartitionType::Range;
    finite.partitionKey = "value";
    finite.rangePartitions = {{"lt10", "10"}};
    assert(g_engine.createTable(db, finite) == dbms::DBStatus::OK);
    assert(g_engine.insert(
               db, "finite", {{"id", "1"}, {"value", "10"}}) ==
           dbms::DBStatus::INVALID_VALUE);

    // Date ordering must not depend on zero padding or separator spelling.
    auto dates = makeSchema("dates", {"id int", "value date"});
    dates.partitionType = dbms::TableSchema::PartitionType::Range;
    dates.partitionKey = "value";
    dates.rangePartitions = {
        {"before_february", "2024/2/1"}, {"later", "2025-1-1"}};
    assert(g_engine.createTable(db, dates) == dbms::DBStatus::OK);
    assert(g_engine.insert(
               db, "dates", {{"id", "1"}, {"value", "2024-01-31"}}) ==
           dbms::DBStatus::OK);
    assert(g_engine.insert(
               db, "dates", {{"id", "2"}, {"value", "2024-10-01"}}) ==
           dbms::DBStatus::OK);
    assert(rowCountInPartitions(
               db, "dates", {"before_february"}) == 1);
    assert(rowCountInPartitions(db, "dates", {"later"}) == 1);

    // MAXVALUE is special only in catalog bounds.  The same text in a row is
    // an ordinary collatable value and sorts before the literal upper bound N.
    auto words = makeSchema("words", {"id int", "value text"});
    words.partitionType = dbms::TableSchema::PartitionType::Range;
    words.partitionKey = "value";
    words.rangePartitions = {{"before_n", "N"}, {"remainder", "MAXVALUE"}};
    assert(g_engine.createTable(db, words) == dbms::DBStatus::OK);
    assert(g_engine.insert(
               db, "words", {{"id", "1"}, {"value", "MAXVALUE"}}) ==
           dbms::DBStatus::OK);
    assert(rowCountInPartitions(db, "words", {"before_n"}) == 1);

    // Contiguous ATTACH operations used to compare the existing upper bound
    // to the new lower bound, reversing adjacent ranges with equal endpoints.
    auto attached = makeSchema("attached", {"id int", "value int"});
    attached.partitionType = dbms::TableSchema::PartitionType::Range;
    attached.partitionKey = "value";
    assert(g_engine.createTable(db, attached) == dbms::DBStatus::OK);
    assert(g_engine.attachPartition(
               db, "attached", "lt10", "FOR VALUES FROM (0) TO (10)") ==
           dbms::DBStatus::OK);
    assert(g_engine.attachPartition(
               db, "attached", "lt100", "FOR VALUES FROM (10) TO (100)") ==
           dbms::DBStatus::OK);
    const auto attachedSchema = g_engine.getTableSchema(db, "attached");
    assert(attachedSchema.rangePartitions.size() == 2);
    assert(attachedSchema.rangePartitions[0].first == "lt10");
    assert(attachedSchema.rangePartitions[1].first == "lt100");
    assert(g_engine.insert(
               db, "attached", {{"id", "1"}, {"value", "20"}}) ==
           dbms::DBStatus::OK);
    assert(rowCountInPartitions(db, "attached", {"lt100"}) == 1);

    // ATTACH must retain both endpoints. The previous schema only stored the
    // upper endpoint, routing values below 10 into this [10, 20) partition
    // and accepting an overlapping [15, 25) partition.
    auto bounded = makeSchema("bounded", {"id int", "value int"});
    bounded.partitionType = dbms::TableSchema::PartitionType::Range;
    bounded.partitionKey = "value";
    assert(g_engine.createTable(db, bounded) == dbms::DBStatus::OK);
    assert(g_engine.attachPartition(
               db, "bounded", "from10to20",
               "FOR VALUES FROM (10) TO (20)") == dbms::DBStatus::OK);
    assert(g_engine.insert(
               db, "bounded", {{"id", "1"}, {"value", "15"}}) ==
           dbms::DBStatus::OK);
    const bool belowRangeWasAccepted =
        g_engine.insert(db, "bounded", {{"id", "2"}, {"value", "5"}}) ==
        dbms::DBStatus::OK;
    const bool upperBoundaryWasAccepted =
        g_engine.insert(db, "bounded", {{"id", "3"}, {"value", "20"}}) ==
        dbms::DBStatus::OK;
    const dbms::DBStatus overlappingAttachStatus = g_engine.attachPartition(
        db, "bounded", "from15to25", "FOR VALUES FROM (15) TO (25)");
    assert(!belowRangeWasAccepted);
    assert(!upperBoundaryWasAccepted);
    assert(overlappingAttachStatus == dbms::DBStatus::INVALID_VALUE);
    assert(g_engine.attachPartition(
               db, "bounded", "from20to30",
               "FOR VALUES FROM (20) TO (30)") == dbms::DBStatus::OK);
    assert(g_engine.insert(
               db, "bounded", {{"id", "4"}, {"value", "20"}}) ==
           dbms::DBStatus::OK);
    const auto boundedSchema = g_engine.getTableSchema(db, "bounded");
    assert(boundedSchema.rangePartitions.size() == 2);
    assert(boundedSchema.rangePartitions[0].first == "from10to20");
    assert(boundedSchema.rangePartitions[1].first == "from20to30");
    assert(boundedSchema.rangePartitionLowerBounds.size() == 2);
    assert(boundedSchema.rangePartitionLowerBounds[0] == "10");
    assert(boundedSchema.rangePartitionLowerBounds[1] == "20");
    {
        dbms::StorageEngine reopened;
        const auto persistedSchema =
            reopened.getTableSchema(db, "bounded");
        assert(persistedSchema.rangePartitionLowerBounds.size() == 2);
        assert(persistedSchema.rangePartitionLowerBounds[0] == "10");
        assert(persistedSchema.rangePartitionLowerBounds[1] == "20");
        assert(reopened.insert(
                   db, "bounded", {{"id", "5"}, {"value", "25"}}) ==
               dbms::DBStatus::OK);
        assert(reopened.insert(
                   db, "bounded", {{"id", "6"}, {"value", "5"}}) ==
               dbms::DBStatus::INVALID_VALUE);
    }

    cleanup(db);
    std::cout << "[PART] typed range routing and predicates OK" << std::endl;
}

// Hash-partitioned table: rows distribute across p0/p1/p2/p3.
static void test_hash_partitioning() {
    std::string db = testDbPath("part_hash");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    auto tbl = makeSchema("htable", {"id int", "key varchar"});
    tbl.partitionType = dbms::TableSchema::PartitionType::Hash;
    tbl.partitionKey = "key";
    tbl.hashPartitions = 4;
    assert(g_engine.createTable(db, tbl) == dbms::DBStatus::OK);

    for (int i = 1; i <= 20; ++i)
        assert(g_engine.insert(db, "htable", {{"id", std::to_string(i)}, {"key", "k" + std::to_string(i)}}) == dbms::DBStatus::OK);

    assert(rowCount(db, "htable") == 20);

    // ATTACH p4 (must be the next hash partition).
    auto res = g_engine.attachPartition(db, "htable", "p4", "");
    assert(res == dbms::DBStatus::OK);
    assert(g_engine.insert(db, "htable", {{"id", "21"}, {"key", "k21"}}) == dbms::DBStatus::OK);
    assert(rowCount(db, "htable") == 21);

    cleanup(db);
    std::cout << "[PART] hash partitioning OK" << std::endl;
}

// Sub-partitioning: RANGE partition + HASH sub-partition on a second column.
static void test_subpartitioning() {
    std::string db = testDbPath("part_sub");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    auto tbl = makeSchema("subtbl", {"id int", "yr int", "tag varchar"});
    tbl.partitionType = dbms::TableSchema::PartitionType::Range;
    tbl.partitionKey = "yr";
    tbl.rangePartitions = {{"p2020", "2021"}, {"p2025", "2026"}};
    tbl.subPartitionType = dbms::TableSchema::PartitionType::Hash;
    tbl.subPartitionKey = "tag";
    tbl.subHashPartitions = 2;
    assert(g_engine.createTable(db, tbl) == dbms::DBStatus::OK);

    assert(g_engine.insert(db, "subtbl", {{"id", "1"}, {"yr", "2020"}, {"tag", "a"}}) == dbms::DBStatus::OK);
    assert(g_engine.insert(db, "subtbl", {{"id", "2"}, {"yr", "2020"}, {"tag", "b"}}) == dbms::DBStatus::OK);
    assert(g_engine.insert(db, "subtbl", {{"id", "3"}, {"yr", "2025"}, {"tag", "c"}}) == dbms::DBStatus::OK);

    assert(rowCount(db, "subtbl") == 3);

    cleanup(db);
    std::cout << "[PART] sub-partitioning OK" << std::endl;
}

static void test_drop_removes_partition_storage() {
    std::string db = testDbPath("part_drop_storage");
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    auto tbl = makeSchema("dropme", {"id int", "bucket int", "tag text"});
    tbl.partitionType = dbms::TableSchema::PartitionType::Range;
    tbl.partitionKey = "bucket";
    tbl.rangePartitions = {{"low", "10"}, {"high", "20"}};
    tbl.defaultPartitionName = "overflow";
    tbl.subPartitionType = dbms::TableSchema::PartitionType::Hash;
    tbl.subPartitionKey = "tag";
    tbl.subHashPartitions = 2;
    assert(g_engine.createTable(db, tbl) == dbms::DBStatus::OK);

    const std::vector<std::string> partitions = {"low", "high", "overflow"};
    std::vector<std::filesystem::path> relationFiles;
    for (const auto& partition : partitions) {
        for (size_t sub = 0; sub < tbl.subHashPartitions; ++sub) {
            const auto heap = std::filesystem::path(db) /
                ("dropme#" + partition + "#sp" + std::to_string(sub) +
                 ".dt");
            relationFiles.push_back(heap);
            relationFiles.emplace_back(heap.string() + ".tde");
        }
    }
    for (const auto& path : relationFiles) {
        assert(std::filesystem::is_regular_file(path));
    }
    assert(g_engine.insert(
               db, "dropme",
               {{"id", "1"}, {"bucket", "5"}, {"tag", "left"}}) ==
           dbms::DBStatus::OK);
    assert(g_engine.insert(
               db, "dropme",
               {{"id", "2"}, {"bucket", "25"}, {"tag", "right"}}) ==
           dbms::DBStatus::OK);

    assert(g_engine.dropTable(db, "dropme") == dbms::DBStatus::OK);
    for (const auto& path : relationFiles) {
        assert(!std::filesystem::exists(path));
    }

    // Reusing the relation name must start with empty partition heaps rather
    // than reopening tuples left behind by the dropped table.
    assert(g_engine.createTable(db, tbl) == dbms::DBStatus::OK);
    assert(rowCount(db, "dropme") == 0);

    cleanup(db);
    std::cout << "[PART] DROP removes partition storage OK" << std::endl;
}

static std::string incompressiblePayload(size_t length) {
    std::string payload;
    payload.reserve(length);
    uint32_t state = 0x12345678u;
    for (size_t index = 0; index < length; ++index) {
        state = state * 1664525u + 1013904223u;
        payload.push_back(static_cast<char>(33 + state % 90));
    }
    return payload;
}

static void test_rename_preserves_partition_storage() {
    std::string db = testDbPath("part_rename_storage");
    cleanup(db);
    dbms::PageCrypto::disable();
    assert(dbms::PageCrypto::enable(std::string(64, '8')));
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);

    auto tbl = makeSchema(
        "old_events", {"id int", "bucket int", "tag text", "payload text"});
    tbl.partitionType = dbms::TableSchema::PartitionType::Range;
    tbl.partitionKey = "bucket";
    tbl.rangePartitions = {{"low", "10"}, {"high", "20"}};
    tbl.defaultPartitionName = "overflow";
    tbl.subPartitionType = dbms::TableSchema::PartitionType::Hash;
    tbl.subPartitionKey = "tag";
    tbl.subHashPartitions = 2;
    assert(g_engine.createTable(db, tbl) == dbms::DBStatus::OK);

    const std::string payload = incompressiblePayload(9000);
    assert(g_engine.insert(
               db, "old_events",
               {{"id", "1"}, {"bucket", "5"}, {"tag", "left"},
                {"payload", payload}}) == dbms::DBStatus::OK);
    assert(g_engine.insert(
               db, "old_events",
               {{"id", "2"}, {"bucket", "25"}, {"tag", "right"},
                {"payload", "inline"}}) == dbms::DBStatus::OK);
    assert(g_engine.checkpoint(db));

    const std::vector<std::string> partitions = {"low", "high", "overflow"};
    std::vector<std::filesystem::path> oldFiles;
    std::vector<std::filesystem::path> newFiles;
    for (const auto& partition : partitions) {
        for (size_t sub = 0; sub < tbl.subHashPartitions; ++sub) {
            const std::string suffix = "#" + partition + "#sp" +
                std::to_string(sub) + ".dt";
            const auto oldHeap =
                std::filesystem::path(db) / ("old_events" + suffix);
            const auto newHeap =
                std::filesystem::path(db) / ("new_events" + suffix);
            oldFiles.push_back(oldHeap);
            oldFiles.emplace_back(oldHeap.string() + ".tde");
            newFiles.push_back(newHeap);
            newFiles.emplace_back(newHeap.string() + ".tde");
        }
    }
    for (const char* suffix : {
             ".toastmeta", ".toast.dt", ".toast.dt.tde",
             ".toast.idx", ".toast.idx.tde"}) {
        oldFiles.emplace_back(
            std::filesystem::path(db) /
            (std::string("old_events") + suffix));
        newFiles.emplace_back(
            std::filesystem::path(db) /
            (std::string("new_events") + suffix));
    }
    for (const auto& path : oldFiles) {
        assert(std::filesystem::is_regular_file(path));
    }

    assert(g_engine.alterTableRenameTable(
               db, "old_events", "new_events") == dbms::DBStatus::OK);
    assert(!g_engine.tableExists(db, "old_events"));
    assert(g_engine.tableExists(db, "new_events"));
    for (const auto& path : oldFiles) assert(!std::filesystem::exists(path));
    for (const auto& path : newFiles) {
        assert(std::filesystem::is_regular_file(path));
    }

    auto rows = g_engine.query(db, "new_events", {"=id 1"}, {"payload"});
    assert(rows.size() == 1);
    assert(rows.front().find(payload) != std::string::npos);
    {
        dbms::StorageEngine reopened;
        rows = reopened.query(
            db, "new_events", {"=id 2"}, {"payload"});
        assert(rows.size() == 1);
        assert(rows.front().find("inline") != std::string::npos);
    }

    assert(g_engine.dropTable(db, "new_events") == dbms::DBStatus::OK);
    cleanup(db);
    dbms::PageCrypto::disable();
    std::cout << "[PART] RENAME preserves partition storage OK" << std::endl;
}

// Partition page images must replay into the physical partition fork.  The
// parent heap is intentionally empty and must stay empty across startup.
static void test_partition_wal_routing() {
    std::string db = testDbPath("part_wal");
    cleanup(db);
    {
        dbms::StorageEngine writer;
        assert(writer.createDatabase(db, "utf8") == dbms::DBStatus::OK);

        auto tbl = makeSchema("walpart", {"id int", "yr int"});
        tbl.partitionType = dbms::TableSchema::PartitionType::Range;
        tbl.partitionKey = "yr";
        tbl.rangePartitions = {{"old", "2020"}, {"new", "MAXVALUE"}};
        assert(writer.createTable(db, tbl) == dbms::DBStatus::OK);
        assert(writer.insert(db, "walpart", {{"id", "1"}, {"yr", "2019"}}) ==
               dbms::DBStatus::OK);
        assert(writer.insert(db, "walpart", {{"id", "2"}, {"yr", "2024"}}) ==
               dbms::DBStatus::OK);

        auto* parent = writer.getPageAllocator(db, "walpart");
        assert(parent && parent->numPages() == 1);
    }

    // Model loss of both partition heaps after WAL reached disk.  Recovery
    // must reconstruct each file from its own fork images; merely preserving
    // the already-flushed files would not exercise redo routing.
    assert(std::filesystem::remove(
        std::filesystem::path(db) / "walpart#old.dt"));
    assert(std::filesystem::remove(
        std::filesystem::path(db) / "walpart#new.dt"));

    {
        dbms::StorageEngine reopened;
        auto* reopenedParent = reopened.getPageAllocator(db, "walpart");
        assert(reopenedParent && reopenedParent->numPages() == 1);
        size_t count = 0;
        assert(reopened.forEachRow(
            db, "walpart",
            [&](uint32_t, uint16_t, const char*, size_t) { ++count; }));
        assert(count == 2);
    }

    cleanup(db);
    std::cout << "[PART] WAL partition routing OK" << std::endl;
}

static void test_transactional_partition_inserts() {
    using dbms::DBStatus;
    const std::string db = testDbPath("part_txn_insert");
    const std::string table = "events";
    cleanup(db);

    const std::string longText = incompressiblePayload(9000);
    const std::map<std::string, std::string> committed = {
        {"1", "left " + longText}, {"2", "right " + longText}};
    const auto read = [&](dbms::StorageEngine& engine) {
        std::map<std::string, std::string> rows;
        const auto schema = engine.getTableSchema(db, table);
        assert(engine.forEachRow(db, table,
            [&](uint32_t, uint16_t, const char* bytes, size_t size) {
                const std::string row(bytes, size);
                const auto id = engine.extractColumnValue(row, schema, 0, db);
                const auto payload = engine.extractColumnValue(row, schema, 2, db);
                assert(rows.emplace(id, payload).second);
            }));
        return rows;
    };

    {
        dbms::StorageEngine writer;
        assert(writer.createDatabase(db, "utf8") == DBStatus::OK);
        auto schema = makeSchema(table, {"id int", "bucket int", "payload text"});
        schema.partitionType = dbms::TableSchema::PartitionType::Range;
        schema.partitionKey = "bucket";
        schema.rangePartitions = {{"low", "10"}, {"high", "20"}};
        assert(writer.createTable(db, schema) == DBStatus::OK);
        const auto insert = [&](int id, int bucket, const std::string& payload) {
            return writer.insert(db, table, {{"id", std::to_string(id)},
                {"bucket", std::to_string(bucket)}, {"payload", payload}});
        };

        assert(writer.beginTransaction(db) == DBStatus::OK);
        assert(insert(1, 5, committed.at("1")) == DBStatus::OK);
        assert(insert(2, 15, committed.at("2")) == DBStatus::OK);
        assert(writer.savepoint("keep") == DBStatus::OK);
        assert(insert(3, 5, "discard left " + longText) == DBStatus::OK);
        assert(insert(4, 15, "discard right " + longText) == DBStatus::OK);
        assert(read(writer).size() == 4);
        assert(writer.rollbackToSavepoint("keep") == DBStatus::OK);
        assert(read(writer) == committed);
        assert(writer.commitTransaction() == DBStatus::OK);

        assert(writer.beginTransaction(db) == DBStatus::OK);
        assert(insert(5, 5, "rollback left " + longText) == DBStatus::OK);
        assert(insert(6, 15, "rollback right " + longText) == DBStatus::OK);
        assert(writer.prepareTransaction("partition-insert") == DBStatus::FEATURE_NOT_SUPPORTED);
        assert(writer.truncateTable(db, table) == DBStatus::FEATURE_NOT_SUPPORTED);
        assert(writer.rollbackTransaction() == DBStatus::OK);
        assert(read(writer) == committed);
    }

    {
        dbms::StorageEngine reopened;
        assert(read(reopened) == committed);
        assert(reopened.beginTransaction(db) == DBStatus::OK);
        assert(reopened.savepoint("before_insert") == DBStatus::OK);
        assert(reopened.insert(db, table, {{"id", "7"}, {"bucket", "5"},
            {"payload", longText}}) == DBStatus::OK);
        assert(reopened.rollbackToSavepoint("before_insert") == DBStatus::OK);
        assert(reopened.dropTable(db, table) == DBStatus::OK);
        assert(reopened.commitTransaction() == DBStatus::OK);
    }
    {
        dbms::StorageEngine reopened;
        assert(!reopened.tableExists(db, table));
    }

    cleanup(db);
    std::cout << "[PART] Transactional partition inserts OK" << std::endl;
}

static void test_transactional_partition_deletes() {
    using dbms::DBStatus;
    using SqlRow = dbms::StorageEngine::SqlRow;
    const std::string db = testDbPath("part_txn_delete");
    const std::string table = "events";
    const std::string longText = incompressiblePayload(9000);
    cleanup(db);

    const auto read = [&](dbms::StorageEngine& engine) {
        auto query = engine.prepareBoundQuery(db,
            "SELECT id, bucket, payload FROM events ORDER BY id");
        auto result = dbms::QueryPlanner::executePlanWithPrefix(
            dbms::QueryPlanner::buildPreparedSelectPlan(
                &engine, db, table, std::move(query)));
        assert(result.ok && result.structuredRowsAvailable);
        std::map<std::string, SqlRow> rows;
        assert(result.structuredRows.size() == result.structuredNulls.size());
        for (size_t i = 0; i < result.structuredRows.size(); ++i) {
            const auto& row = result.structuredRows[i];
            const auto& nulls = result.structuredNulls[i];
            assert(row.size() == 3 && nulls.size() == 3);
            assert(!nulls[0] && !nulls[1]);
            SqlRow values{{"id", row[0]}, {"bucket", row[1]}};
            values["payload"] = nulls[2] ? std::nullopt
                                           : std::optional<std::string>(row[2]);
            assert(rows.emplace(row[0], std::move(values)).second);
        }
        return rows;
    };

    {
        dbms::StorageEngine writer;
        assert(writer.createDatabase(db, "utf8") == DBStatus::OK);
        auto schema = makeSchema(table, {"id int", "bucket int", "payload text"});
        schema.partitionType = dbms::TableSchema::PartitionType::Range;
        schema.partitionKey = "bucket";
        schema.rangePartitions = {{"low", "10"}, {"high", "20"}};
        assert(writer.createTable(db, schema) == DBStatus::OK);
        assert(writer.beginTransaction(db) == DBStatus::OK);
        assert(writer.insertRow(db, table, {{"id", "1"}, {"bucket", "5"},
                                          {"payload", std::nullopt}}) == DBStatus::OK);
        assert(writer.insertRow(db, table, {{"id", "2"}, {"bucket", "15"},
                                          {"payload", ""}}) == DBStatus::OK);
        assert(writer.insertRow(db, table, {{"id", "3"}, {"bucket", "6"},
                                          {"payload", "keep"}}) == DBStatus::OK);
        assert(writer.insertRow(db, table, {{"id", "4"}, {"bucket", "16"},
                                          {"payload", longText}}) == DBStatus::OK);
        assert(writer.commitTransaction() == DBStatus::OK);

        // The first physical slot in each leaf has the same local RID. A
        // parent-only RID set would silently delete or miss the wrong row.
        const auto firstRid = [&](const std::string& leaf, const std::string& id) {
            int64_t rid = -1;
            assert(writer.forEachRow(db, table,
                [&](uint32_t page, uint16_t slot, const char* data, size_t length) {
                    const auto value = writer.extractColumnValue(
                        std::string(data, length), schema, 0, db);
                    if (value == id) rid = dbms::StorageEngine::encodeRid(page, slot);
                }, nullptr, {leaf}));
            assert(rid >= 0);
            return rid;
        };
        assert(firstRid("low", "1") == firstRid("high", "2"));

        assert(writer.beginTransaction(db) == DBStatus::OK);
        assert(writer.savepoint("both_leaves") == DBStatus::OK);
        std::vector<SqlRow> pairDeleted;
        size_t pairCount = 0;
        assert(writer.removeRows(db, table, {}, &pairDeleted,
            [](const SqlRow& row) {
                return row.at("id") == "1" || row.at("id") == "2";
            }, &pairCount) == DBStatus::OK);
        assert(pairCount == 2 && pairDeleted.size() == 2);
        auto pairedRemainder = read(writer);
        assert(pairedRemainder.size() == 2 && pairedRemainder.count("3") &&
               pairedRemainder.count("4"));
        assert(writer.rollbackToSavepoint("both_leaves") == DBStatus::OK);
        assert(read(writer).size() == 4);
        assert(writer.commitTransaction() == DBStatus::OK);

        const auto removeId = [&](const std::string& id) {
            std::vector<SqlRow> deleted;
            size_t affected = 0;
            const auto status = writer.removeRows(db, table, {"=id " + id},
                                                  &deleted, {}, &affected);
            if (status != DBStatus::OK)
                std::cerr << "[PART] delete id " << id << " returned status "
                          << static_cast<int>(status) << std::endl;
            assert(status == DBStatus::OK);
            assert(affected == 1 && deleted.size() == 1);
            assert(deleted[0].at("id") == id);
            return deleted[0];
        };

        assert(writer.beginTransaction(db) == DBStatus::OK);
        const auto emptyDeleted = removeId("2");
        assert(emptyDeleted.at("payload").has_value());
        assert(emptyDeleted.at("payload").value().empty());
        assert(writer.savepoint("after_first") == DBStatus::OK);
        const auto nullDeleted = removeId("1");
        assert(!nullDeleted.at("payload").has_value());
        auto rows = read(writer);
        assert(rows.size() == 2 && rows.count("3") && rows.count("4"));
        assert(rows.at("4").at("payload") == longText);
        assert(writer.rollbackToSavepoint("after_first") == DBStatus::OK);
        rows = read(writer);
        assert(rows.size() == 3 && rows.count("1") && !rows.count("2"));
        assert(!rows.at("1").at("payload").has_value());
        assert(writer.commitTransaction() == DBStatus::OK);

        // A row inserted before a savepoint must survive rolling back its
        // later deletion; full rollback must undo insert-then-delete as well.
        assert(writer.beginTransaction(db) == DBStatus::OK);
        assert(writer.insertRow(db, table, {{"id", "5"}, {"bucket", "5"},
                                          {"payload", "own"}}) == DBStatus::OK);
        assert(writer.savepoint("own_insert") == DBStatus::OK);
        assert(removeId("5").at("payload") == "own");
        assert(!read(writer).count("5"));
        assert(writer.rollbackToSavepoint("own_insert") == DBStatus::OK);
        assert(read(writer).at("5").at("payload") == "own");
        assert(writer.commitTransaction() == DBStatus::OK);

        assert(writer.beginTransaction(db) == DBStatus::OK);
        assert(writer.insertRow(db, table, {{"id", "6"}, {"bucket", "15"},
                                          {"payload", "discard"}}) == DBStatus::OK);
        removeId("6");
        assert(writer.rollbackTransaction() == DBStatus::OK);
        assert(!read(writer).count("6"));
    }

    {
        dbms::StorageEngine reopened;
        const auto rows = read(reopened);
        assert(rows.size() == 4 && rows.count("1") && !rows.count("2") &&
               rows.count("3") && rows.count("4") && rows.count("5"));
        assert(!rows.at("1").at("payload").has_value());
        assert(rows.at("3").at("payload") == "keep");
        assert(rows.at("4").at("payload") == longText);
        assert(rows.at("5").at("payload") == "own");
    }
    cleanup(db);
    std::cout << "[PART] Transactional partition deletes OK" << std::endl;
}

static void test_transactional_partition_updates() {
    using dbms::DBStatus;
    using Engine = dbms::StorageEngine;
    using SqlRow = Engine::SqlRow;
    using UpdateRowImage = Engine::UpdateRowImage;
    const std::string db = testDbPath("part_txn_update");
    const std::string table = "events";
    const std::string longText = incompressiblePayload(9000);
    cleanup(db);

    const auto read = [&](Engine& engine) {
        auto query = engine.prepareBoundQuery(db,
            "SELECT id, bucket, payload FROM events ORDER BY id");
        auto result = dbms::QueryPlanner::executePlanWithPrefix(
            dbms::QueryPlanner::buildPreparedSelectPlan(
                &engine, db, table, std::move(query)));
        assert(result.ok && result.structuredRowsAvailable);
        assert(result.structuredRows.size() == result.structuredNulls.size());
        std::map<std::string, SqlRow> rows;
        for (size_t i = 0; i < result.structuredRows.size(); ++i) {
            const auto& row = result.structuredRows[i];
            const auto& nulls = result.structuredNulls[i];
            assert(row.size() == 3 && nulls.size() == 3 && !nulls[0] && !nulls[1]);
            SqlRow values{{"id", row[0]}, {"bucket", row[1]}};
            values["payload"] = nulls[2] ? std::nullopt
                                           : std::optional<std::string>(row[2]);
            assert(rows.emplace(row[0], std::move(values)).second);
        }
        return rows;
    };

    {
        Engine writer;
        assert(writer.createDatabase(db, "utf8") == DBStatus::OK);
        auto schema = makeSchema(table, {"id int", "bucket int", "payload text"});
        schema.partitionType = dbms::TableSchema::PartitionType::Range;
        schema.partitionKey = "bucket";
        schema.rangePartitions = {{"low", "10"}, {"high", "20"}};
        assert(writer.createTable(db, schema) == DBStatus::OK);
        assert(writer.beginTransaction(db) == DBStatus::OK);
        assert(writer.insertRow(db, table, {{"id", "1"}, {"bucket", "5"},
                                            {"payload", std::nullopt}}) == DBStatus::OK);
        assert(writer.insertRow(db, table, {{"id", "2"}, {"bucket", "15"},
                                            {"payload", ""}}) == DBStatus::OK);
        assert(writer.insertRow(db, table, {{"id", "3"}, {"bucket", "6"},
                                            {"payload", longText}}) == DBStatus::OK);
        assert(writer.insertRow(db, table, {{"id", "4"}, {"bucket", "16"},
                                            {"payload", "keep"}}) == DBStatus::OK);
        assert(writer.commitTransaction() == DBStatus::OK);

        const auto localRid = [&](const std::string& leaf, const std::string& id) {
            int64_t rid = -1;
            assert(writer.forEachRow(db, table,
                [&](uint32_t page, uint16_t slot, const char* data, size_t length) {
                    if (writer.extractColumnValue(std::string(data, length), schema, 0, db) == id)
                        rid = Engine::encodeRid(page, slot);
                }, nullptr, {leaf}));
            assert(rid >= 0);
            return rid;
        };
        assert(localRid("low", "1") == localRid("high", "2"));

        const auto shareQuery = [&](const std::vector<std::string>& conditions,
                                    bool noWait, bool skipLocked,
                                    std::optional<size_t> maxRows = std::nullopt) {
            std::vector<std::vector<std::string>> cells;
            std::vector<std::vector<bool>> nulls;
            Engine::RowLockOptions lockOptions;
            lockOptions.shared = true;
            lockOptions.maxRows = maxRows;
            Engine::OrderBySpec order;
            order.colName = "id";
            (void)writer.query(db, table, conditions, {"id"}, {order}, false, noWait,
                skipLocked, 0, {}, &cells, &nulls, nullptr, {}, nullptr, nullptr,
                {}, lockOptions);
            assert(cells.size() == nulls.size());
            return cells;
        };

        // A concurrent FOR UPDATE NOWAIT must conflict with this UPDATE's
        // leaf-qualified row lock, while the same local RID in the other
        // leaf remains independently lockable. No timing or sleeps are
        // needed: the writer's transaction is held until the reader exits.
        assert(writer.beginTransaction(db) == DBStatus::OK);
        size_t lockedUpdateCount = 0;
        assert(writer.updateRows(db, table, {{"payload", "locked"}}, {"=id 1"},
            nullptr, {}, {}, &lockedUpdateCount) == DBStatus::OK && lockedUpdateCount == 1);
        std::exception_ptr readerFailure;
        std::thread reader([&] {
            try {
                assert(writer.beginTransaction(db) == DBStatus::OK);
                bool conflict = false;
                try {
                    (void)writer.query(db, table, {"=id 1"}, {"id"}, {}, true, true);
                } catch (const dbms::DbError& error) {
                    conflict = error.sqlState() == "55P03";
                }
                assert(conflict);
                conflict = false;
                try {
                    (void)shareQuery({"=id 1"}, true, false);
                } catch (const dbms::DbError& error) {
                    conflict = error.sqlState() == "55P03";
                }
                assert(conflict);
                assert(shareQuery({"=id 1"}, false, true).empty());
                const auto other = writer.query(db, table, {"=id 2"}, {"id"}, {}, true, true);
                assert((other == std::vector<std::string>{"2 "}));
                assert((shareQuery({}, false, true, size_t{1}) ==
                        std::vector<std::vector<std::string>>{{"2"}}));
                assert(writer.rollbackTransaction() == DBStatus::OK);
            } catch (...) {
                readerFailure = std::current_exception();
                if (writer.inTransaction()) (void)writer.rollbackTransaction();
            }
        });
        reader.join();
        if (readerFailure) std::rethrow_exception(readerFailure);
        assert(writer.rollbackTransaction() == DBStatus::OK);

        // LIMIT 0 must not acquire row locks. Two real FOR SHARE readers on
        // the same leaf are compatible, but their lock blocks an exclusive
        // writer while the equal RID in another leaf remains independent.
        assert(writer.beginTransaction(db) == DBStatus::OK);
        assert(writer.getLockManager().captureCheckpoint().rowLocks.empty());
        assert(shareQuery({}, false, false, size_t{0}).empty());
        assert(writer.getLockManager().captureCheckpoint().rowLocks.empty());
        assert((shareQuery({}, true, false, size_t{1}) ==
                std::vector<std::vector<std::string>>{{"1"}}));
        assert((shareQuery({"=id 1"}, true, false) ==
                std::vector<std::vector<std::string>>{{"1"}}));
        readerFailure = nullptr;
        std::thread sharedReader([&] {
            try {
                assert(writer.beginTransaction(db) == DBStatus::OK);
                assert((shareQuery({"=id 1"}, true, false) ==
                        std::vector<std::vector<std::string>>{{"1"}}));
                auto& locks = writer.getLockManager();
                const auto rid = localRid("low", "1");
                assert(!locks.rowLockExclusiveNoWait(table + "#low", rid));
                assert(locks.rowLockExclusiveNoWait(table + "#high", rid));
                locks.rowUnlock(table + "#high", rid);
                const auto later = localRid("low", "3");
                assert(locks.rowLockExclusiveNoWait(table + "#low", later));
                locks.rowUnlock(table + "#low", later);
                assert(writer.rollbackTransaction() == DBStatus::OK);
            } catch (...) {
                readerFailure = std::current_exception();
                if (writer.inTransaction()) (void)writer.rollbackTransaction();
            }
        });
        sharedReader.join();
        if (readerFailure) std::rethrow_exception(readerFailure);
        assert(writer.rollbackTransaction() == DBStatus::OK);

        // One statement sees distinct physical rows whose local RIDs match.
        // Each assignment and both RETURNING images retain that row's NULL.
        assert(writer.beginTransaction(db) == DBStatus::OK);
        assert(writer.savepoint("before_pair") == DBStatus::OK);
        std::vector<SqlRow> updated;
        std::vector<UpdateRowImage> images;
        size_t count = 0;
        assert(writer.updateRows(db, table, {{"payload", "changed"}}, {}, &updated, {},
            [](const SqlRow& row) { return row.at("id") == "1" || row.at("id") == "2"; },
            &count, &images) == DBStatus::OK);
        assert(count == 2 && updated.size() == 2 && images.size() == 2);
        std::map<std::string, UpdateRowImage> byId;
        for (const auto& image : images) {
            assert(image.oldRow.at("id").has_value());
            assert(byId.emplace(*image.oldRow.at("id"), image).second);
            assert(image.newRow.at("id") == image.oldRow.at("id"));
            assert(image.newRow.at("payload") == "changed");
        }
        assert(byId.size() == 2 && !byId.at("1").oldRow.at("payload").has_value());
        assert(byId.at("2").oldRow.at("payload") == "");
        auto rows = read(writer);
        assert(rows.size() == 4 && rows.at("1").at("payload") == "changed" &&
               rows.at("2").at("payload") == "changed" &&
               rows.at("3").at("payload") == longText && rows.at("4").at("payload") == "keep");
        assert(writer.rollbackToSavepoint("before_pair") == DBStatus::OK);
        rows = read(writer);
        assert(!rows.at("1").at("payload").has_value() && rows.at("2").at("payload") == "");
        assert(writer.commitTransaction() == DBStatus::OK);

        // The new range key 7 is still in the original low leaf. Verify OLD
        // and NEW separately, then roll back a second update to a savepoint.
        assert(writer.beginTransaction(db) == DBStatus::OK);
        updated.clear(); images.clear(); count = 0;
        assert(writer.updateRows(db, table, {{"bucket", "7"}, {"payload", longText}},
            {"=id 1"}, &updated, {}, {}, &count, &images) == DBStatus::OK);
        assert(count == 1 && updated.size() == 1 && images.size() == 1);
        assert(images[0].oldRow.at("bucket") == "5" &&
               !images[0].oldRow.at("payload").has_value());
        assert(images[0].newRow.at("bucket") == "7" &&
               images[0].newRow.at("payload") == longText);
        assert(updated[0] == images[0].newRow);
        assert(writer.savepoint("keep_first") == DBStatus::OK);
        updated.clear(); images.clear(); count = 0;
        assert(writer.updateRows(db, table, {{"payload", std::nullopt}},
            {"=id 3"}, &updated, {}, {}, &count, &images) == DBStatus::OK);
        assert(count == 1 && images.size() == 1 && images[0].oldRow.at("payload") == longText &&
               !images[0].newRow.at("payload").has_value());
        assert(writer.rollbackToSavepoint("keep_first") == DBStatus::OK);
        rows = read(writer);
        assert(rows.at("1").at("bucket") == "7" && rows.at("1").at("payload") == longText &&
               rows.at("3").at("payload") == longText);
        assert(writer.commitTransaction() == DBStatus::OK);

        const auto leafHasId = [&](const std::string& leaf, const std::string& id) {
            bool found = false;
            assert(writer.forEachRow(db, table,
                [&](uint32_t, uint16_t, const char* data, size_t length) {
                    found = found || writer.extractColumnValue(
                        std::string(data, length), schema, 0, db) == id;
                }, nullptr, {leaf}));
            return found;
        };
        // A change from 15 to 8 physically moves the row from high to low.
        // Rolling it back restores both the source and destination views.
        assert(writer.beginTransaction(db) == DBStatus::OK);
        assert(writer.savepoint("before_move") == DBStatus::OK);
        const auto moveToLow = [&]() {
            updated.clear(); images.clear(); count = 0;
            assert(writer.updateRows(db, table, {{"bucket", "8"}, {"payload", "moved"}},
                {"=id 2"}, &updated, {}, {}, &count, &images) == DBStatus::OK);
            assert(count == 1 && updated.size() == 1 && images.size() == 1);
            assert(images[0].oldRow.at("bucket") == "15" &&
                   images[0].oldRow.at("payload") == "");
            assert(images[0].newRow.at("bucket") == "8" &&
                   images[0].newRow.at("payload") == "moved");
            assert(updated[0] == images[0].newRow);
            assert(leafHasId("low", "2") && !leafHasId("high", "2"));
        };
        moveToLow();
        assert(writer.rollbackToSavepoint("before_move") == DBStatus::OK);
        assert(!leafHasId("low", "2") && leafHasId("high", "2"));
        assert(read(writer).at("2").at("payload") == "");
        moveToLow();
        assert(writer.commitTransaction() == DBStatus::OK);

        // No RANGE destination accepts 99. The failing multi-row statement
        // must restore every earlier row and output container while keeping
        // the successful UPDATE that preceded it in the transaction.
        assert(writer.beginTransaction(db) == DBStatus::OK);
        count = 0;
        assert(writer.updateRows(db, table, {{"payload", "prior"}},
            {"=id 4"}, nullptr, {}, {}, &count) == DBStatus::OK && count == 1);
        const auto beforeFailure = read(writer);
        updated = {SqlRow{{"sentinel", "unchanged"}}};
        images = {UpdateRowImage{SqlRow{{"sentinel", "old"}}, SqlRow{{"sentinel", "new"}}}};
        count = 99;
        const auto destinationById = [](const SqlRow& old, SqlRow& values) {
            values["bucket"] = old.at("id") == "1" ? "7" : "99";
            return true;
        };
        const auto firstTwo = [](const SqlRow& row) {
            return row.at("id") == "1" || row.at("id") == "2";
        };
        assert(writer.updateRows(db, table, {}, {}, &updated, destinationById,
                                 firstTwo, &count, &images) == DBStatus::CHECK_VIOLATION);
        assert(count == 0 && updated.size() == 1 && updated[0].at("sentinel") == "unchanged");
        assert(images.size() == 1 && images[0].oldRow.at("sentinel") == "old" &&
               images[0].newRow.at("sentinel") == "new");
        assert(read(writer) == beforeFailure);
        assert(writer.commitTransaction() == DBStatus::OK);

        // An own INSERT updated later must still be undone completely when
        // the transaction rolls back.
        assert(writer.beginTransaction(db) == DBStatus::OK);
        assert(writer.insertRow(db, table, {{"id", "5"}, {"bucket", "15"},
                                            {"payload", "own"}}) == DBStatus::OK);
        count = 0;
        assert(writer.updateRows(db, table, {{"payload", "changed own"}},
            {"=id 5"}, nullptr, {}, {}, &count) == DBStatus::OK && count == 1);
        assert(read(writer).at("5").at("payload") == "changed own");
        assert(writer.rollbackTransaction() == DBStatus::OK);
        assert(!read(writer).count("5"));
    }

    {
        Engine reopened;
        const auto rows = read(reopened);
        assert(rows.size() == 4 && rows.at("1").at("bucket") == "7" &&
               rows.at("1").at("payload") == longText &&
               rows.at("2").at("bucket") == "8" &&
               rows.at("2").at("payload") == "moved" &&
               rows.at("3").at("payload") == longText &&
               rows.at("4").at("payload") == "prior");
    }
    cleanup(db);
    std::cout << "[PART] Transactional partition updates OK" << std::endl;
}

static void test_partition_scan_uses_leaf_nulls() {
    using dbms::DBStatus;
    const std::string db = testDbPath("part_scan_nulls");
    const std::string table = "events";
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == DBStatus::OK);
    auto schema = makeSchema(table, {"bucket int", "value int"});
    schema.partitionType = dbms::TableSchema::PartitionType::Range;
    schema.partitionKey = "bucket";
    schema.rangePartitions = {{"low", "10"}, {"high", "20"}};
    assert(g_engine.createTable(db, schema) == DBStatus::OK);
    assert(g_engine.insertRow(db, table, {{"bucket", "5"}, {"value", std::nullopt}}) ==
           DBStatus::OK);
    assert(g_engine.insertRow(db, table, {{"bucket", "15"}, {"value", "0"}}) ==
           DBStatus::OK);

    dbms::TableScanOp scan(&g_engine, db, table);
    assert(scan.open());
    std::string row;
    std::map<std::string, bool> observed;
    int64_t firstRid = -1;
    while (scan.next(row)) {
        const auto bucket = g_engine.extractColumnValue(row, schema, 0, db);
        const bool valueIsNull = scan.lastColumnIsNull(1);
        assert(observed.emplace(bucket, valueIsNull).second);
        std::vector<bool> nulls;
        assert(scan.lastStoredNullBitmap(nulls));
        assert(nulls == std::vector<bool>({false, valueIsNull}));
        if (firstRid == -1) firstRid = scan.lastRid();
        else assert(scan.lastRid() == firstRid);
    }
    scan.close();
    const std::map<std::string, bool> expected = {{"5", true}, {"15", false}};
    assert(observed == expected);

    // A scan transfers its buffered rows to the caller. Reopening it must
    // build a fresh buffer for both leaves.
    assert(scan.open());
    size_t reopenedRows = 0;
    while (scan.next(row)) {
        assert(!row.empty());
        ++reopenedRows;
    }
    scan.close();
    assert(reopenedRows == expected.size());

    dbms::StorageEngine::SelectExpr bucket;
    bucket.colName = "bucket";
    dbms::StorageEngine::SelectExpr withFallback;
    withFallback.isScalar = true;
    withFallback.funcName = "coalesce";
    withFallback.funcArgs = {"value", "777"};
    dbms::StorageEngine::SelectExpr isNull;
    isNull.isScalar = true;
    isNull.funcName = "is_null";
    isNull.funcArgs = {"value"};
    dbms::StorageEngine::OrderBySpec order;
    order.colName = "bucket";
    auto options = dbms::StorageEngine::defaultQueryExprOptions();
    options.conditionAlternatives = {{"=bucket 5"}, {"=bucket 15"}, {"=bucket 5"}};
    std::vector<std::vector<std::string>> rows;
    std::vector<std::vector<bool>> nulls;
    g_engine.queryExpr(db, table, options.conditionAlternatives.front(),
        {bucket, withFallback, isNull}, {order}, &rows, &nulls, nullptr, options);
    const std::vector<std::vector<std::string>> projected = {
        {"5", "777", "t"}, {"15", "0", "f"}};
    assert(rows == projected);
    assert(nulls == std::vector<std::vector<bool>>(2, {false, false, false}));

    // Use the same qualifying rows through the plain projection. The
    // unselected sort key must keep its NULL bit after the scan finishes.
    dbms::StorageEngine::OrderBySpec hiddenOrder;
    hiddenOrder.colName = "value";
    for (bool nullsFirst : {false, true}) {
        hiddenOrder.nullsFirst = nullsFirst;
        g_engine.query(db, table, options.conditionAlternatives.front(),
            {"bucket"}, {hiddenOrder}, false, false, false, 0, {},
            &rows, &nulls, nullptr, {}, nullptr, nullptr,
            options.conditionAlternatives);
        const std::vector<std::vector<std::string>> expectedBuckets =
            nullsFirst ? std::vector<std::vector<std::string>>{{"5"}, {"15"}}
                       : std::vector<std::vector<std::string>>{{"15"}, {"5"}};
        assert(rows == expectedBuckets);
        assert(nulls == std::vector<std::vector<bool>>(2, {false}));
    }

    const auto readPage = [&](const std::string& pageClause) {
        auto prepared = g_engine.prepareBoundQuery(db,
            "SELECT bucket, value FROM events WHERE bucket = 5 OR bucket = 15 " + pageClause);
        return dbms::QueryPlanner::executePlanWithPrefix(
            dbms::QueryPlanner::buildPreparedSelectPlan(&g_engine, db, table, std::move(prepared)));
    };
    assert(g_engine.checkpoint(db));
    const auto lateHeap = std::filesystem::path(db) / "events#high.dt";
    const auto savedHeap = std::filesystem::path(db) / "events#high.saved";
    std::filesystem::rename(lateHeap, savedHeap);
    std::ofstream(lateHeap, std::ios::binary).put('x');

    // The second leaf has an invalid file. Only a query that needs it
    // should report the read error.
    const auto zero = readPage("LIMIT 0 OFFSET 1");
    assert(zero.ok && zero.structuredRowsAvailable && zero.structuredRows.empty());
    const auto first = readPage("LIMIT 1");
    assert(first.ok && first.structuredRowsAvailable);
    assert((first.structuredRows == std::vector<std::vector<std::string>>{{"5", ""}}));
    assert((first.structuredNulls == std::vector<std::vector<bool>>{{false, true}}));
    const auto late = readPage("LIMIT 1 OFFSET 1");
    assert(!late.ok && late.errorSqlState == "58030");
    // The bounded sort still has to consider rows from every partition.
    const auto sorted = readPage("ORDER BY bucket DESC LIMIT 1");
    assert(!sorted.ok);
    assert(std::filesystem::file_size(lateHeap) == 1);

    std::filesystem::rename(savedHeap, lateHeap);
    const auto second = readPage("LIMIT 1 OFFSET 1");
    assert(second.ok && second.structuredRowsAvailable);
    assert((second.structuredRows == std::vector<std::vector<std::string>>{{"15", "0"}}));
    assert((second.structuredNulls == std::vector<std::vector<bool>>{{false, false}}));
    const auto sortedSecond = readPage("ORDER BY value ASC NULLS LAST LIMIT 1 OFFSET 1");
    assert(sortedSecond.ok && sortedSecond.structuredRows == first.structuredRows);
    assert(sortedSecond.structuredNulls == first.structuredNulls);

    assert(g_engine.insertRow(db, table, {{"bucket", "6"}, {"value", "0"}}) ==
           DBStatus::OK);
    options.conditionAlternatives.push_back({"=bucket 6"});
    g_engine.query(db, table, options.conditionAlternatives.front(),
        {"value"}, {order}, false, false, false, 0, {}, &rows, &nulls,
        nullptr, {}, nullptr, nullptr, options.conditionAlternatives);
    const std::vector<std::vector<std::string>> values = {{""}, {"0"}, {"0"}};
    const std::vector<std::vector<bool>> valueNulls = {{true}, {false}, {false}};
    assert(rows == values);
    assert(nulls == valueNulls);

    cleanup(db);
    std::cout << "[PART] Partition scans retain each leaf's NULL bitmap OK" << std::endl;
}

static void test_partition_sort_reads_long_values_for_output_rows() {
    using dbms::DBStatus;
    const std::string db = testDbPath("part_sort_long_values");
    const std::string table = "events";
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == DBStatus::OK);
    auto schema = makeSchema(table, {"id int", "payload text"});
    schema.partitionType = dbms::TableSchema::PartitionType::Range;
    schema.partitionKey = "id";
    schema.rangePartitions = {{"early", "10"}, {"later", "20"}};
    assert(g_engine.createTable(db, schema) == DBStatus::OK);
    const std::string longValue(6200, 'z');
    assert(g_engine.insertRow(db, table, {{"id", "5"}, {"payload", "short"}}) == DBStatus::OK);
    assert(g_engine.insertRow(db, table, {{"id", "15"}, {"payload", longValue}}) == DBStatus::OK);
    assert(g_engine.insertRow(db, table, {{"id", "19"}, {"payload", std::nullopt}}) == DBStatus::OK);
    assert(g_engine.checkpoint(db));

    const auto readSorted = [&](const std::string& orderClause) {
        auto prepared = g_engine.prepareBoundQuery(db,
            "SELECT id, payload FROM events ORDER BY " + orderClause);
        return dbms::QueryPlanner::executePlanWithPrefix(
            dbms::QueryPlanner::buildPreparedSelectPlan(&g_engine, db, table, std::move(prepared)));
    };
    const auto toast = std::filesystem::path(db) / "events.toast.dt";
    const auto saved = std::filesystem::path(db) / "events.toast.saved";
    assert(std::filesystem::file_size(toast) > 8192);
    std::filesystem::rename(toast, saved);

    const auto first = readSorted("id LIMIT 1");
    assert(first.ok && (first.structuredRows == std::vector<std::vector<std::string>>{{"5", "short"}}));
    const auto larger = readSorted("id LIMIT 1 OFFSET 1");
    assert(!larger.ok && larger.errorSqlState == "58030");
    const auto afterLongValue = readSorted("id LIMIT 1 OFFSET 2");
    assert(afterLongValue.ok);
    assert((afterLongValue.structuredRows == std::vector<std::vector<std::string>>{{"19", ""}}));
    assert((afterLongValue.structuredNulls == std::vector<std::vector<bool>>{{false, true}}));
    const auto pastEnd = readSorted("id LIMIT 1 OFFSET 3");
    assert(pastEnd.ok && pastEnd.structuredRows.empty());
    assert(!readSorted("payload LIMIT 1").ok);
    assert(!std::filesystem::exists(toast));

    std::filesystem::rename(saved, toast);
    const auto second = readSorted("id LIMIT 1 OFFSET 1");
    assert(second.ok && (second.structuredRows == std::vector<std::vector<std::string>>{{"15", longValue}}));
    assert((second.structuredNulls == std::vector<std::vector<bool>>{{false, false}}));
    cleanup(db);
}

// The SQL frontend cannot yet create real partition children, so exercise
// the parent-owned leaf format through the native storage API. Lock the same
// physical page tokens used by the scanner to inspect both leaf transitions.
static void test_analyze_partition_progress() {
    using namespace std::chrono_literals;
    const std::string db = testDbPath("part_analyze_progress");
    const std::string table = "progress_parts";
    cleanup(db);
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);
    auto tbl = makeSchema(table, {"id int", "region varchar"});
    tbl.append(dbms::makeVarCharColumn("payload", false, 1000));
    tbl.partitionType = dbms::TableSchema::PartitionType::List;
    tbl.partitionKey = "region";
    tbl.listPartitions = {{"first", {"a"}}, {"empty", {"b"}}, {"last", {"c"}}};
    assert(g_engine.createTable(db, tbl) == dbms::DBStatus::OK);
    assert(g_engine.insert(db, table, {{"id", "1"}, {"region", "a"}, {"payload", "first"}})
           == dbms::DBStatus::OK);
    for (int i = 0; i < 30; ++i) {
        assert(g_engine.insert(db, table,
            {{"id", std::to_string(i + 2)}, {"region", "c"}, {"payload", std::string(500, 'x')}})
            == dbms::DBStatus::OK);
    }
    assert(g_engine.checkpoint(db));
    const auto blocks = [&](const char* leaf) {
        const auto path = std::filesystem::path(db) / (table + "#" + leaf + ".dt");
        const auto bytes = std::filesystem::file_size(path);
        assert(bytes >= dbms::PgPage::PAGE_SIZE && bytes % dbms::PgPage::PAGE_SIZE == 0);
        return bytes / dbms::PgPage::PAGE_SIZE - 1;
    };
    assert(blocks("first") == 1);
    assert(blocks("empty") == 0);
    const auto lastBlocks = blocks("last");
    assert(lastBlocks > 1);

    auto& locks = g_engine.getLockManager();
    assert(locks.pageLockExclusive(db, table, 1));
    assert(locks.pageLockExclusive(db, table, 2));
    constexpr int32_t pid = 1234567;
    auto analyze = std::async(std::launch::async, [&] {
        Session session;
        session.username = "partition_progress_user";
        session.currentDB = db;
        session.pid = pid;
        dbms::setCurrentSession(&session);
        struct RestoreSession {
            ~RestoreSession() { dbms::setCurrentSession(nullptr); }
        } restore;
        return g_engine.analyzeTable(db, table);
    });
    const auto observe = [&](uint64_t done, uint64_t total, uint64_t scanned) {
        const auto deadline = std::chrono::steady_clock::now() + 8s;
        std::string lastObservation = "no progress row";
        while (std::chrono::steady_clock::now() < deadline) {
            const auto rows = dbms::getMaintenanceProgress(dbms::MaintenanceCommand::Analyze);
            for (const auto& row : rows) {
                if (row.pid != pid) continue;
                lastObservation = std::string(row.phase ? row.phase : "<null>") +
                    " blocks=" + std::to_string(row.counters[1]) + "/" +
                    std::to_string(row.counters[0]) + " children=" +
                    std::to_string(row.counters[5]) + "/" + std::to_string(row.counters[4]);
                if (std::string(row.phase) != "acquiring inherited sample rows" ||
                    row.counters[5] != done || row.counters[1] != scanned ||
                    row.counters[0] != total || row.counters[4] != 3) continue;
                assert(row.database == db && row.user == "partition_progress_user");
                assert(row.counters[2] == 0 && row.counters[3] == 0);
                assert(row.counters[6] == 0); // no independent child catalog OID
                return true;
            }
            std::this_thread::sleep_for(5ms);
        }
        std::cerr << "[PART] expected inherited progress blocks=" << scanned << "/" << total
                  << " children=" << done << "/3; observed " << lastObservation << std::endl;
        return false;
    };
    assert(observe(0, 1, 0));
    locks.pageUnlock(db, table, 1);
    // The empty middle leaf completes without taking a page lock. The last
    // leaf then scans page 1 and parks on page 2 until the test releases it.
    assert(observe(2, lastBlocks, 1));
    locks.pageUnlock(db, table, 2);
    assert(analyze.wait_for(8s) == std::future_status::ready && analyze.get());
    for (const auto& row : dbms::getMaintenanceProgress(dbms::MaintenanceCommand::Analyze))
        assert(row.pid != pid);

    // Cancellation must remove the progress row while the actual page lock
    // is still held, just as it does for a blocked protocol worker.
    assert(locks.pageLockExclusive(db, table, 1));
    const auto interrupt = std::make_shared<SessionInterruptState>();
    interrupt->queryActive.store(true);
    auto cancelAnalyze = std::async(std::launch::async, [&] {
        Session session;
        session.username = "partition_progress_user";
        session.currentDB = db;
        session.pid = pid;
        dbms::setCurrentSession(&session);
        dbms::setCurrentQueryInterruptState(interrupt);
        locks.setInterruptHandler([] { dbms::checkForQueryInterrupt(); });
        struct RestoreInterrupt {
            dbms::LockManager& locks;
            ~RestoreInterrupt() {
                locks.clearInterruptHandler();
                dbms::setCurrentQueryInterruptState(nullptr);
                dbms::setCurrentSession(nullptr);
            }
        } restore{locks};
        try {
            (void)g_engine.analyzeTable(db, table);
        } catch (const dbms::DbError& error) {
            return error.sqlState();
        }
        return std::string{};
    });
    assert(observe(0, 1, 0));
    interrupt->cancelRequested.store(true);
    assert(cancelAnalyze.wait_for(8s) == std::future_status::ready);
    assert(cancelAnalyze.get() == "57014");
    for (const auto& row : dbms::getMaintenanceProgress(dbms::MaintenanceCommand::Analyze))
        assert(row.pid != pid);
    locks.pageUnlock(db, table, 1);
    assert(rowCount(db, table) == 31);
    cleanup(db);
    std::cout << "[PART] ANALYZE inherited progress and cleanup OK" << std::endl;
}

static void test_partition_auto_analyze_counts_logical_rows() {
    using dbms::DBStatus;
    struct Restore {
        bool enabled = g_config.autoAnalyzeEnabled;
        int threshold = g_config.autoAnalyzeThreshold;
        ~Restore() {
            g_config.autoAnalyzeEnabled = enabled;
            g_config.autoAnalyzeThreshold = threshold;
        }
    } restore;
    g_config.autoAnalyzeEnabled = true;
    g_config.autoAnalyzeThreshold = 2;
    const std::string db = testDbPath("part_analyze_rows");
    const std::string table = "events";
    cleanup(db);
    dbms::StorageEngine writer;
    assert(writer.createDatabase(db, "utf8") == DBStatus::OK);
    auto schema = makeSchema(table, {"id int", "bucket int"});
    schema.partitionType = dbms::TableSchema::PartitionType::Range;
    schema.partitionKey = "bucket";
    schema.rangePartitions = {{"low", "10"}, {"high", "20"}};
    assert(writer.createTable(db, schema) == DBStatus::OK);
    assert(writer.beginTransaction(db) == DBStatus::OK);
    assert(writer.insertRow(db, table, {{"id", "1"}, {"bucket", "5"}}) == DBStatus::OK);
    assert(writer.insertRow(db, table, {{"id", "2"}, {"bucket", "6"}}) == DBStatus::OK);
    assert(writer.commitTransaction() == DBStatus::OK);
    const auto stats = [&] {
        std::ifstream input(std::filesystem::path(db) / ".stats");
        assert(input.is_open());
        return std::string(std::istreambuf_iterator<char>(input), {});
    };
    const auto initial = stats();
    assert(initial.find("events __rows__ 2||") != std::string::npos);
    assert(writer.updateRows(db, table, {{"bucket", "15"}}, {"=id 1"}) == DBStatus::OK);
    assert(stats() == initial);
    assert(writer.removeRows(db, table, {"=id 2"}) == DBStatus::OK);
    assert(stats().find("events __rows__ 1||") != std::string::npos);
    assert(rowCountInPartitions(db, table, {"high"}) == 1);
    cleanup(db);
}

int main() {
    dbms::TypeRegistry::instance().bootstrap();
    test_relation_name_storage_collision_guard();
    test_range_partitioning();
    test_list_partitioning();
    test_range_default_partition();
    test_integer_range_query_pruning();
    test_range_attach_validates_default_rows();
    test_typed_range_routing_and_predicates();
    test_hash_partitioning();
    test_subpartitioning();
    test_drop_removes_partition_storage();
    test_rename_preserves_partition_storage();
    test_partition_wal_routing();
    test_transactional_partition_inserts();
    test_transactional_partition_deletes();
    test_transactional_partition_updates();
    test_partition_scan_uses_leaf_nulls();
    test_partition_sort_reads_long_values_for_output_rows();
    test_analyze_partition_progress();
    test_partition_auto_analyze_counts_logical_rows();
    std::cout << "[PART] all passed" << std::endl;
    return 0;
}
