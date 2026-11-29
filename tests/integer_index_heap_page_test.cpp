// test_link_flags: -Wl,--wrap=stat
#include "catalog/type_registry.h"
#include "commands/TableManage.h"
#include "common/DataDirectory.h"
#include "common/DbError.h"
#include "storage/PageAllocator.h"
#include "test_utils.h"

#include <algorithm>
#include <cassert>
#include <cerrno>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <sys/stat.h>

extern dbms::StorageEngine g_engine;

namespace {
thread_local std::string statusPath;
thread_local unsigned reads = 0;
thread_local unsigned failOn = 0;

void checkPageReads(const std::string& db) {
    using namespace dbms;
    TableSchema schema;
    schema.tablename = "events";
    schema.append(makeIntColumn("id", false, 2, true));
    schema.append(makeTextColumn("note", true));
    assert(g_engine.createTable(db, schema) == DBStatus::OK);
    assert(g_engine.beginTransaction(db) == DBStatus::OK);
    for (int i = 0; i < 160; ++i)
        assert(g_engine.insert(db, "events", {{"id", std::to_string(i)}, {"note", std::string(400, 'p')}})
               == DBStatus::OK);
    assert(g_engine.commitTransaction() == DBStatus::OK);
    schema = g_engine.getTableSchema(db, "events");
    auto* heap = g_engine.getPageAllocator(db, "events");
    assert(heap && heap->numPages() > 2);
    const auto checkReleased = [&] {
        const auto locks = g_engine.getLockManager().captureCheckpoint();
        assert(locks.tableCounts.empty() && locks.pageLocks.empty());
        const auto frames = heap->bufferPool()->getFrameInfo();
        assert(std::none_of(frames.begin(), frames.end(), [](const auto& f) { return f.pinCount != 0; }));
    };
    for (bool projectNote : {false, true}) {
        const auto scan = [&] {
            return g_engine.tryReadOrderedIntegerPrimaryKey(db, "events", schema, 0, false, 128,
                1024 * 1024, {}, {}, {}, false, {}, {true, projectNote});
        };
        statusPath = db + "/pg_xact/0";
        reads = 0;
        failOn = 2;
        bool failed = false;
        try { (void)scan(); }
        catch (const DbError& e) { failed = e.sqlState() == "58030"; }
        assert(failed && reads == failOn);
        checkReleased();

        failOn = 0;
        reads = 0;
        const auto result = scan();
        statusPath.clear();
        assert(result && result->orderedIndex && result->rows.size() == 128);
        assert(reads > 1 && reads < result->rows.size() / 2);
        for (size_t i = 0; i < result->rows.size(); ++i)
            assert(StorageEngine::extractColumnValueStatic(result->rows[i].data, schema, 0) == std::to_string(i));
        checkReleased();
    }
}
} // namespace

extern "C" int __real_stat(const char*, struct stat*);
extern "C" int __wrap_stat(const char* path, struct stat* result) {
    if (!statusPath.empty() && statusPath == path && ++reads == failOn) {
        errno = EIO;
        return -1;
    }
    return __real_stat(path, result);
}

int main() {
    namespace fs = std::filesystem;
    const auto previous = fs::current_path();
    char directory[] = "integer-index-pages-XXXXXX";
    assert(::mkdtemp(directory));
    const auto cluster = fs::absolute(directory);
    assert(::setenv("DBMS_DATA_DIR", cluster.c_str(), 1) == 0);
    std::string error;
    assert(dbms::bootstrapDataDirectory(error));
    dbms::TypeRegistry::instance().bootstrap();
    const auto db = testDbPath("integer_pages");
    assert(g_engine.createDatabase(db, "utf8") == dbms::DBStatus::OK);
    checkPageReads(db);
    assert(g_engine.dropDatabase(db) == dbms::DBStatus::OK);
    fs::current_path(previous);
    fs::remove_all(cluster);
    std::cout << "Ordered integer index runs release page pins and locks on failure and retry\n";
}
