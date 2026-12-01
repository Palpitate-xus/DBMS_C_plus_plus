#include "access/BPTree.h"
#include "catalog/type_registry.h"
#include "commands/TableManage.h"
#include "storage/HeapWalIdentity.h"
#include "storage/WAL.h"
#include "test_utils.h"

#include <algorithm>
#include <cassert>
#include <cerrno>
#include <cstring>
#include <dlfcn.h>
#include <iostream>
#include <set>
#include <unistd.h>

extern dbms::StorageEngine g_engine;

namespace {
size_t failAfterImage = 0;
bool failBeforeImage = false;
size_t observedImages = 0;
}

extern "C" ssize_t pwrite(int fd, const void* bytes, size_t size, off_t offset) {
    using Original = ssize_t(*)(int, const void*, size_t, off_t);
    static const auto next = reinterpret_cast<Original>(::dlsym(RTLD_NEXT, "pwrite"));
    if (!next) ::_exit(86);
    if (failAfterImage && size >= sizeof(dbms::XLogRecHeader)) {
        dbms::XLogRecHeader header{};
        std::memcpy(&header, bytes, sizeof(header));
        const auto expected = failBeforeImage ? dbms::XLOG_HEAP_PAGE_BEFORE : dbms::XLOG_HEAP_PAGE_AFTER;
        if (header.xl_tot_len == size && header.xl_info == ((dbms::RM_HEAP_ID << 8) | expected)) {
            if (++observedImages == failAfterImage) {
                failAfterImage = 0;
                errno = EIO;
                return -1;
            }
        }
    }
    return next(fd, bytes, size, offset);
}

namespace {
using namespace dbms;

std::string fixture(const std::string& name, int count, size_t width) {
    cleanupTestDb(name);
    const auto database = testDbPath(name);
    assert(g_engine.createDatabase(database) == DBStatus::OK);
    TableSchema table;
    table.tablename = "item";
    table.formatVersion = 2;
    table.append(makeIntColumn("id", false, 4, true));
    table.append(makeVarCharColumn("note", false, 1800));
    assert(g_engine.createTable(database, table) == DBStatus::OK);
    for (int i = 1; i <= count; ++i)
        assert(g_engine.insert(database, "item", {{"id", std::to_string(i)},
                               {"note", std::string(width, char('a' + i % 26))}}) == DBStatus::OK);
    return database;
}

std::map<uint32_t, size_t> physicalPages(const std::string& database, int count,
                                         size_t width, bool checkValues) {
    auto* primary = g_engine.getPKIndex(database, "item");
    assert(primary);
    std::map<uint32_t, size_t> pages;
    for (int i = 1; i <= count; ++i) {
        int64_t rid = 0;
        const auto key = std::to_string(i);
        assert(primary->search(key, rid));
        uint32_t block;
        uint16_t slot;
        StorageEngine::decodeRid(rid, block, slot);
        ++pages[block];
        if (checkValues) {
            std::vector<std::vector<std::string>> rows;
            std::vector<std::vector<bool>> nulls;
            g_engine.query(database, "item", {"=id " + key}, {"id", "note"}, {},
                           false, false, false, 0, {}, &rows, &nulls);
            assert((rows == std::vector<std::vector<std::string>>{{key, std::string(width, char('a' + i % 26))}}));
            assert((nulls == std::vector<std::vector<bool>>{{false, false}}));
        }
    }
    return pages;
}

void groupedWal() {
    const std::string fixtureName = "grouped_delete_wal";
    constexpr int count = 15;
    constexpr size_t width = 1320;
    const auto database = fixture(fixtureName, count, width);
    const auto expected = physicalPages(database, count, width, false);
    assert(expected.size() > 1 && expected.size() < count);
    assert(g_engine.beginTransaction(database) == DBStatus::OK);
    assert(g_engine.savepoint("keep") == DBStatus::OK);
    auto* wal = g_engine.getWAL(database);
    assert(wal);
    const auto before = wal->lastRecordPosition().value();
    size_t affected = 0;
    std::vector<StorageEngine::SqlRow> result;
    assert(g_engine.removeRows(database, "item", {}, &result, {}, &affected) == DBStatus::OK);
    assert(affected == count && result.size() == count);
    for (int i = 1; i <= count; ++i) {
        assert(result[i - 1].at("id").value() == std::to_string(i));
        assert(result[i - 1].at("note").value() == std::string(width, char('a' + i % 26)));
    }
    assert(g_engine.query(database, "item", {}, {"id"}).empty());
    std::map<uint32_t, size_t> previous, edited;
    for (auto lsn = wal->lastRecordPosition().value(); lsn != before;) {
        assert(lsn > before);
        auto record = wal->ReadRecord(lsn);
        assert(record);
        heap_wal_identity::PageImage page;
        if (heap_wal_identity::decodePageImage(*record, page) && page.table == "item") {
            assert(page.fork == 0);
            ++(record->info() == XLOG_HEAP_PAGE_AFTER ? edited : previous)[page.block];
        }
        lsn = record->header.xl_prev;
    }
    std::cout << "DELETE physical pages " << expected.size() << ", WAL page records after DELETE ";
    for (const auto& [page, changes] : edited) std::cout << page << "=" << changes << " ";
    std::cout << std::endl;
    assert(g_engine.rollbackToSavepoint("keep") == DBStatus::OK);
    assert(g_engine.commitTransaction() == DBStatus::OK);
    assert(physicalPages(database, count, width, true) == expected);
    cleanupTestDb(fixtureName);
    assert(previous.size() == expected.size() && edited.size() == expected.size());
    for (const auto& [page, countOnPage] : expected) {
        assert(countOnPage > 0 && previous.at(page) == 1 && edited.at(page) == 1);
    }
}

void failedAppend(bool beforeImage, size_t ordinal) {
    const std::string name = "grouped_delete_fault_" + std::string(beforeImage ? "before_" : "after_") +
        std::to_string(ordinal);
    constexpr int count = 15;
    constexpr size_t width = 1320;
    const auto database = fixture(name, count, width);
    const auto expected = physicalPages(database, count, width, false);
    assert(expected.size() >= ordinal);
    assert(g_engine.beginTransaction(database) == DBStatus::OK);
    assert(g_engine.savepoint("keep") == DBStatus::OK);
    failBeforeImage = beforeImage;
    observedImages = 0;
    failAfterImage = ordinal;
    std::vector<StorageEngine::SqlRow> output{{{"sentinel", "keep"}}};
    size_t affected = 0;
    const auto result = g_engine.removeRows(database, "item", {}, &output, {}, &affected);
    assert(failAfterImage == 0 && observedImages == ordinal);
    assert(result == DBStatus::IO_ERROR);
    assert(affected == 0 && output.size() == 1 && output[0].at("sentinel").value() == "keep");
    assert(g_engine.inTransaction());
    assert(g_engine.rollbackToSavepoint("keep") == DBStatus::OK);
    assert(g_engine.commitTransaction() == DBStatus::OK);
    assert(physicalPages(database, count, width, true) == expected);
    cleanupTestDb(name);
    std::cout << "failed " << (beforeImage ? "before" : "after") << " image "
              << ordinal << ": heap and index restored" << std::endl;
}
}

int main(int argc, char** argv) {
    dbms::TypeRegistry::instance().bootstrap();
    const std::string mode = argc == 2 ? argv[1] : "all";
    if (mode != "failure") groupedWal();
    if (mode != "wal") {
        failedAppend(true, 1);
        failedAppend(false, 1);
        failedAppend(false, 2);
    }
    finalCleanupTestData();
}
