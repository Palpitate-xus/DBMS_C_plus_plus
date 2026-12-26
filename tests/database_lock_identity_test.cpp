#include "commands/TableManage.h"
#include "test_utils.h"

#include <cassert>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>

int main() {
    namespace fs = std::filesystem;
    using namespace dbms;
    const std::string db = testDbPath("lock_identity");
    const std::string source = testDbPath("lock_source");
    const auto absolute = fs::absolute(db);
    assert(!fs::exists(db) && !fs::exists(source));
    StorageEngine engine;
    assert(engine.createDatabase(source) == DBStatus::OK);
    // Use a second backend. Taking an exclusive lock while holding the
    // same shared_mutex in the calling thread is not a valid contention test.
    const auto other = [](auto operation) {
        return std::async(std::launch::async, operation).get();
    };
    for (const auto& path : {absolute.string(), "./" + db, db + "/", "././" + db}) {
        const auto reader = engine.catalogReadOwnership(path);
        assert(reader.mayReadCurrentFiles && reader.lifetime);
        assert(other([&] { return engine.createDatabase(db); }) == DBStatus::DATABASE_IN_USE);
        assert(other([&] { return engine.renameDatabase(source, db); }) == DBStatus::DATABASE_IN_USE);
        assert(!fs::exists(db) && engine.databaseExists(source));
    }
    // A name held while missing must continue to exclude DDL when a
    // directory appears, even if it came from outside this engine.
    {
        const auto reader = engine.catalogReadOwnership(db);
        fs::create_directory(db);
        std::ofstream(absolute / "tlist.lst").close();
        assert(other([&] { return engine.dropDatabase(db); }) == DBStatus::DATABASE_IN_USE);
        assert(engine.databaseExists(db));
        fs::remove_all(absolute);
    }
    assert(engine.renameDatabase(source, db) == DBStatus::OK);
    const auto link = source + "_alias";
    fs::create_directory_symlink(absolute, link);
    for (const auto& path : {db, absolute.string(), link, db + "/.", "./" + db + "/"}) {
        const auto reader = engine.catalogReadOwnership(path);
        assert(reader.mayReadCurrentFiles && reader.lifetime);
        assert(other([&] { return engine.dropDatabase(db); }) == DBStatus::DATABASE_IN_USE);
        assert(other([&] { return engine.renameDatabase(db, source); }) == DBStatus::DATABASE_IN_USE);
    }
    assert(!engine.databaseExists(link));
    assert(engine.beginTransaction(db, true) == DBStatus::OK);
    for (const auto& path : {db, absolute.string(), link, "./" + db}) {
        const auto owner = engine.catalogReadOwnership(path);
        assert(owner.mayReadCurrentFiles && owner.writeTransaction && !owner.lifetime);
        assert(!other([&] { return engine.catalogReadOwnership(path).mayReadCurrentFiles; }));
    }
    assert(engine.rollbackTransaction() == DBStatus::OK);
    fs::remove(link);
    assert(engine.databaseExists(db));
    const auto marker = absolute / ".dbms_physical_backup";
    fs::create_symlink("missing_backup_marker", marker);
    assert(!engine.databaseExists(db));
    fs::remove(marker);
    assert(engine.databaseExists(db));
    assert(engine.dropDatabase(db) == DBStatus::OK);
    assert(engine.createDatabase(db) == DBStatus::OK);
    assert(engine.dropDatabase(db) == DBStatus::OK);
    const auto unnamed = engine.catalogReadOwnership("");
    assert(unnamed.mayReadCurrentFiles && unnamed.lifetime);
    std::cout << "Database name locks and catalog aliases passed\n";
}
