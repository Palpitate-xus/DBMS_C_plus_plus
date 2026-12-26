// test_link_flags: -Wl,--wrap=fsync,--wrap=fdatasync
#include "access/BPTree.h"
#include "commands/TableManage.h"
#include "test_utils.h"

#include <cassert>
#include <cerrno>
#include <filesystem>
#include <sys/stat.h>
#include <unistd.h>

using namespace dbms;

#if defined(__linux__)
namespace {
struct SyncProbe {
    struct stat target{};
    int dataCalls = 0, fullCalls = 0;
    int dataError = 0, fullError = 0;

    void arm(const std::filesystem::path& path, int data = 0, int full = 0) {
        assert(::stat(path.c_str(), &target) == 0);
        dataCalls = fullCalls = 0;
        dataError = data;
        fullError = full;
    }

    bool matches(int fd) const {
        struct stat s{};
        return target.st_ino && ::fstat(fd, &s) == 0 &&
               s.st_dev == target.st_dev && s.st_ino == target.st_ino;
    }
};
thread_local SyncProbe probe;
} // namespace

extern "C" int __real_fsync(int);
extern "C" int __real_fdatasync(int);

extern "C" int __wrap_fsync(int fd) {
    if (probe.matches(fd) && ++probe.fullCalls == 1 && probe.fullError) {
        errno = probe.fullError;
        return -1;
    }
    return __real_fsync(fd);
}

extern "C" int __wrap_fdatasync(int fd) {
    if (probe.matches(fd) && ++probe.dataCalls == 1 && probe.dataError) {
        errno = probe.dataError;
        return -1;
    }
    return __real_fdatasync(fd);
}
#endif

int main() {
#if defined(__linux__)
    const std::string db = testDbPath("bptree_data_sync");
    StorageEngine engine;
    assert(engine.createDatabase(db) == DBStatus::OK);
    const auto path = std::filesystem::path(db) / "direct.idx";
    {
        BPTree tree(path);
        assert(tree.open());
        assert(tree.insert("1", 1));
        probe.arm(path, 0, EINTR);
        assert(tree.flush());
        assert(probe.dataCalls == 0 && probe.fullCalls == 2);

        assert(tree.insert("2", 2));
        probe.arm(path, EINTR);
        assert(tree.flush());
        assert(probe.dataCalls == 2 && probe.fullCalls == 0);

        int key = 2;
        for (int error : {EIO, ENOSPC}) {
            ++key;
            assert(tree.insert(std::to_string(key), key));
            probe.arm(path, error);
            assert(!tree.flush() && tree.hasDirtyPages());
            assert(probe.dataCalls == 1 && probe.fullCalls == 0);
            assert(tree.flush() && !tree.hasDirtyPages());
            assert(probe.dataCalls == 2 && probe.fullCalls == 0);
        }
        for (int error : {ENOSYS, EINVAL, EOPNOTSUPP}) {
            ++key;
            assert(tree.insert(std::to_string(key), key));
            probe.arm(path, error, EIO);
            assert(!tree.flush() && tree.hasDirtyPages());
            assert(probe.dataCalls == 1 && probe.fullCalls == 1);
            probe.arm(path, error);
            assert(tree.flush() && !tree.hasDirtyPages());
            assert(probe.dataCalls == 1 && probe.fullCalls == 1);
        }
        probe.arm(path);
        assert(tree.flush());
        assert(probe.dataCalls == 0 && probe.fullCalls == 1);
        tree.close();
        assert(tree.open());
        for (int i = 1; i <= key; ++i) {
            int64_t value = 0;
            assert(tree.search(std::to_string(i), value) && value == i);
        }
    }
    assert(std::filesystem::remove(path));
    TableSchema table;
    table.tablename = "t";
    table.append(makeIntColumn("id", false, 4, true));
    assert(engine.createTable(db, table) == DBStatus::OK);
    assert(engine.insert(db, "t", {{"id", "1"}}) == DBStatus::OK);
    probe.arm(std::filesystem::path(db) / "t.idx", EIO);
    assert(engine.beginTransaction(db) == DBStatus::OK);
    assert(engine.insert(db, "t", {{"id", "2"}}) == DBStatus::OK);
    assert(engine.commitTransaction() == DBStatus::IO_ERROR);
    assert(probe.dataCalls > 0);
    assert(engine.query(db, "t", {"=id 1"}, {"id"}).size() == 1);
    assert(engine.query(db, "t", {"=id 2"}, {"id"}).empty());
    assert(engine.insert(db, "t", {{"id", "2"}}) == DBStatus::OK);
    assert(engine.query(db, "t", {}, {"id"}).size() == 2);
    assert(engine.dropDatabase(db) == DBStatus::OK);
#endif
}
