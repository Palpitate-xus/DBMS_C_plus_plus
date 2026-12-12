// test_link_flags: -Wl,--wrap=_ZN4dbms6BPTree5flushEv -Wl,--wrap=_ZN4dbms6BPTree11insertMultiERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEEl
#include "access/BPTree.h"
#include "catalog/type_registry.h"
#include "commands/TableManage.h"
#include "test_utils.h"

#include <cassert>
#include <filesystem>
#include <iostream>
#include <string>

extern dbms::StorageEngine g_engine;

namespace {

enum class Failure { None, Insert, Flush };
thread_local Failure failure = Failure::None;
thread_local std::filesystem::path indexPath;

// Closing a cached undeclared file before CREATE no longer reaches the
// build. Close the real tree at the requested operation, once, instead.
void closeForFailure(dbms::BPTree* index, Failure operation) {
    if (operation != failure || std::filesystem::path(index->filePath()).filename() != indexPath.filename())
        return;
    failure = Failure::None;
    index->close();
}
} // namespace

extern "C" bool __real__ZN4dbms6BPTree5flushEv(dbms::BPTree*);
extern "C" bool __wrap__ZN4dbms6BPTree5flushEv(dbms::BPTree* tree) {
    closeForFailure(tree, Failure::Flush);
    return __real__ZN4dbms6BPTree5flushEv(tree);
}
extern "C" bool __real__ZN4dbms6BPTree11insertMultiERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEEl(dbms::BPTree*, const std::string&, int64_t);
extern "C" bool __wrap__ZN4dbms6BPTree11insertMultiERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEEl(dbms::BPTree* tree, const std::string& key, int64_t rid) {
    closeForFailure(tree, Failure::Insert);
    return __real__ZN4dbms6BPTree11insertMultiERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEEl(tree, key, rid);
}

namespace {
dbms::TableSchema makeTable(const std::string& name) {
    dbms::TableSchema table;
    table.tablename = name;
    table.formatVersion = 2;
    table.append(dbms::makeIntColumn("id", false, 4, true));
    table.append(dbms::makeVarCharColumn("left_value", false, 40));
    table.append(dbms::makeVarCharColumn("right_value", false, 40));
    return table;
}

void test_single_column_insert_failure(const std::string& database) {
    using dbms::DBStatus;

    assert(g_engine.createTable(database, makeTable("single_failure")) ==
           DBStatus::OK);
    assert(g_engine.insert(
               database, "single_failure",
               {{"id", "1"}, {"left_value", "alpha"},
                {"right_value", "one"}}) == DBStatus::OK);

    indexPath = std::filesystem::path(database) / "single_failure_left_value.idx";
    failure = Failure::Insert;

    assert(g_engine.createIndex(
               database, "single_failure", "left_value") ==
           DBStatus::IO_ERROR);
    assert(g_engine.getIndexMetadata(
               database, "single_failure").empty());
    assert(failure == Failure::None && !std::filesystem::exists(indexPath));

    // Failure cleanup must evict the closed cache entry and release the
    // metadata lock so an ordinary retry can build a complete index.
    assert(g_engine.createIndex(
               database, "single_failure", "left_value") == DBStatus::OK);
    const auto rids = g_engine.getSecondaryIndex(
        database, "single_failure", "left_value")->searchMulti("alpha");
    assert(rids.size() == 1);
}

void test_single_column_flush_failure(const std::string& database) {
    using dbms::DBStatus;

    assert(g_engine.createTable(database, makeTable("flush_failure")) ==
           DBStatus::OK);
    indexPath = std::filesystem::path(database) / "flush_failure_left_value.idx";
    failure = Failure::Flush;

    // With no rows there is no insert to fail. CREATE must still detect that
    // the finished tree cannot be flushed before metadata is published.
    assert(g_engine.createIndex(
               database, "flush_failure", "left_value") ==
           DBStatus::IO_ERROR);
    assert(g_engine.getIndexMetadata(
               database, "flush_failure").empty());
    assert(failure == Failure::None && !std::filesystem::exists(indexPath));
    assert(g_engine.createIndex(
               database, "flush_failure", "left_value") == DBStatus::OK);
}

void test_composite_insert_failure(const std::string& database) {
    using dbms::DBStatus;

    assert(g_engine.createTable(database, makeTable("composite_failure")) ==
           DBStatus::OK);
    assert(g_engine.insert(
               database, "composite_failure",
               {{"id", "1"}, {"left_value", "alpha"},
                {"right_value", "one"}}) == DBStatus::OK);

    indexPath = std::filesystem::path(database) / "composite_failure.idx_pair_idx";
    failure = Failure::Insert;

    assert(g_engine.createCompositeIndex(
               database, "composite_failure",
               {"left_value", "right_value"}, "pair_idx") ==
           DBStatus::IO_ERROR);
    assert(g_engine.getCompositeIndexes(
               database, "composite_failure").empty());
    assert(failure == Failure::None && !std::filesystem::exists(indexPath));

    assert(g_engine.createCompositeIndex(
               database, "composite_failure",
               {"left_value", "right_value"}, "pair_idx") ==
           DBStatus::OK);
    const auto rids = g_engine.getCompositeIndexTree(
        database, "composite_failure", "pair_idx")
                          ->searchMulti("alpha\x01one");
    assert(rids.size() == 1);
}

}  // namespace

int main() {
    dbms::TypeRegistry::instance().bootstrap();
    const std::string testName = "index_build_failure";
    const std::string database = testDbPath(testName);
    cleanupTestDb(testName);
    assert(g_engine.createDatabase(database, "utf8") == dbms::DBStatus::OK);

    test_single_column_insert_failure(database);
    test_single_column_flush_failure(database);
    test_composite_insert_failure(database);

    cleanupTestDb(testName);
    finalCleanupTestData();
    std::cout << "[INDEX BUILD FAILURE] failed trees were not published OK"
              << std::endl;
    return 0;
}
