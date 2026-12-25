// test_sources: src/catalog/oid.cpp
#include "catalog/oid.h"
#include "common/DbError.h"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

static void test_counter_receipt_checks_the_file() {
    using namespace std::chrono_literals;
    namespace fs = std::filesystem;
    const fs::path counter = "oid_counter_receipt";
    const fs::path replacement = "oid_counter_receipt.replacement";
    const auto readCount = [&] {
        dbms::Oid value = 0;
        std::ifstream input(counter);
        assert(input >> value);
        return value;
    };
    dbms::OidGenerator generator(counter.string());
    const auto first = generator.allocate();
    assert(generator.persist());
    const auto wanted = generator.peekNext();
    const auto written = fs::last_write_time(counter);
    std::this_thread::sleep_for(20ms);
    assert(generator.persist() && generator.counterIsCurrent());
    assert(fs::last_write_time(counter) == written);

    // A previous DDL image can return via rename, preserving its mtime.
    { std::ofstream file(replacement); file << first << '\n'; }
    fs::last_write_time(replacement, written);
    fs::rename(replacement, counter);
    assert(!generator.counterIsCurrent());
    assert(generator.persist() && readCount() == wanted);

    // A restore can also copy old contents onto the same inode, with the
    // same size and mtime. The change time detects that rewrite.
    const auto repaired = fs::last_write_time(counter);
    std::this_thread::sleep_for(20ms);
    { std::ofstream file(counter); file << first << '\n'; }
    fs::last_write_time(counter, repaired);
    assert(!generator.counterIsCurrent());
    assert(generator.persist() && readCount() == wanted);

    // A failed write must not make a later call accept the missing file.
    fs::remove(counter);
    fs::create_directory(counter);
    assert(!generator.persist());
    assert(!generator.counterIsCurrent());
    fs::remove(counter);
    assert(generator.persist() && readCount() == wanted);

    // Peers share the high-water mark. Saving through an older object must
    // still advance the file even if that object itself allocated nothing.
    dbms::OidGenerator peer(counter.string());
    const auto peerNext = peer.allocate(true) + 1;
    assert(peerNext > wanted && readCount() == wanted);
    assert(generator.persist() && readCount() == peerNext);

    // A clean counter does not mean the free-list publication can be skipped.
    generator.deallocate(first, true);
    assert(generator.persist(true));
    dbms::OidGenerator reopened(counter.string());
    assert(reopened.peekNext() == peerNext);
    assert(reopened.allocate() == first);
    fs::remove(counter);
    fs::remove(counter.string() + ".free");
}

static void test_normal_allocation() {
    namespace fs = std::filesystem;
    using Generator = dbms::OidGenerator;
    const auto cwd = fs::current_path();
    const fs::path root = "oid_normal_range";
    if (!fs::create_directory(root)) throw std::runtime_error("OID test directory already exists");
    fs::create_directory(root / "child");
    const auto path = root / "counter";
    const auto free = path.string() + ".free";
    { std::ofstream output(path); output << "10026\n"; }
    { std::ofstream output(free); output << "10011\n16384\n17000\n"; }
    Generator owner(path.string(), Generator::Reuse::Never);
    Generator peer((root / "child" / ".." / "counter").string(), Generator::Reuse::Never);
    assert(owner.freeCount() == 0 && peer.freeCount() == 0);
    owner.advanceToAtLeast(Generator::kFirstNormalOid);
    const auto first = peer.allocate(true);
    assert(first == 16384);
    owner.deallocate(first, true);
    assert(owner.allocateBatch(3) == first + 1);
    peer.advanceToAtLeast(10100);
    assert(peer.allocate(true) == first + 4);
    // A relative counter belongs to its original directory even when
    // subsequent work happens from a different current directory.
    fs::current_path(root / "child");
    assert(owner.persist(true));
    assert(peer.counterIsCurrent());
    assert(!fs::exists(path));
    fs::current_path(cwd);
    assert(fs::file_size(free) == 0);
    Generator reopened(path.string(), Generator::Reuse::Never);
    assert(reopened.allocate() == first + 5);
    fs::remove_all(root);
}

int main() {
    test_normal_allocation();
    test_counter_receipt_checks_the_file();
    const std::string counter = "oid_rewind_identity_counter";
    dbms::Oid first;
    {
        dbms::OidGenerator generator(counter);
        first = generator.allocate();
        assert(generator.persist());
    }
    // Simulate restoring a physical DDL snapshot taken before allocation.
    { std::ofstream savedImage(counter); savedImage << first << '\n'; }
    {
        dbms::OidGenerator restored(counter);
        assert(restored.allocate() > first);
        const dbms::Oid start = restored.allocateBatch(3);
        assert(start > first);
        assert(restored.peekNext() == start + 3);
    }
    dbms::OidGenerator left(counter), right(counter);
    std::vector<dbms::Oid> allocated;
    std::mutex valuesMutex;
    const auto reserve = [&](dbms::OidGenerator& generator) {
        for (int i = 0; i < 100; ++i) {
            const dbms::Oid oid = generator.allocate();
            std::lock_guard<std::mutex> lock(valuesMutex);
            allocated.push_back(oid);
        }
    };
    std::thread a(reserve, std::ref(left)), b(reserve, std::ref(right));
    a.join(); b.join();
    std::sort(allocated.begin(), allocated.end());
    assert(allocated.size() == 200);
    assert(std::adjacent_find(allocated.begin(), allocated.end()) == allocated.end());
    assert(left.persist() && right.persist());
    dbms::OidGenerator reopened(counter);
    assert(reopened.allocate() > allocated.back());
    dbms::OidGenerator exhausted("oid_exhaustion_identity_counter");
    exhausted.setNext(std::numeric_limits<dbms::Oid>::max() - 1);
    assert(exhausted.allocateBatch(0) == dbms::OidGenerator::kInvalidOid);
    try {
        (void)exhausted.allocateBatch(2);
        assert(false);
    } catch (const dbms::DbError& error) {
        assert(error.sqlState() == "54000");
    }
    assert(exhausted.peekNext() == std::numeric_limits<dbms::Oid>::max() - 1);
    assert(exhausted.allocate() == std::numeric_limits<dbms::Oid>::max() - 1);
    try {
        (void)exhausted.allocate();
        assert(false);
    } catch (const dbms::DbError& error) {
        assert(error.sqlState() == "54000");
    }
    std::cout << "[OID REWIND IDENTITY] passed" << std::endl;
}
