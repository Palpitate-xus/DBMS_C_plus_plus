// test_link_flags: -Wl,--wrap=pwrite
#include "query_scratch_probe.h"
#include "executor/GroupedAggregationSpill.h"
#include "commands/TableManage.h"

#include <cassert>
#include <cerrno>
#include <filesystem>
#include <iostream>
#include <map>
#include <vector>

using namespace dbms;
using group_spill_detail::Batch;
using group_spill_detail::Partitions;

namespace {
bool diskFull = false, reached = false;

size_t openTapes() {
    size_t result = 0;
    for (const auto& entry : std::filesystem::directory_iterator("/proc/self/fd")) {
        std::error_code error;
        const auto link = std::filesystem::read_symlink(entry.path(), error).string();
        if (!error && test::isQueryScratchTarget(link)) {
            assert(link.find(" (deleted)") != std::string::npos);
            ++result;
        }
    }
    return result;
}

template<class Function>
void expectError(const char* state, Function run) {
    try { run(); assert(false); }
    catch (const DbError& error) { assert(error.sqlState() == state); }
}
}

extern "C" ssize_t __real_pwrite(int, const void*, size_t, off_t);
extern "C" ssize_t __wrap_pwrite(int fd, const void* bytes, size_t size, off_t offset) {
    if (!diskFull) return __real_pwrite(fd, bytes, size, offset);
    reached = true;
    errno = ENOSPC;
    return -1;
}

int main() {
    assert(!openTapes());
    {
        // Groups in each partition preserve source record order and go to
        // exactly one partition. The next partition ignores shared bits.
        Partitions spill(0, 64);
        std::map<size_t, std::vector<uint32_t>> expected;
        for (uint32_t i = 0; i < 256; ++i) {
            const auto partition = (i * 13) % 8;
            const auto hash = uint64_t(partition) | (uint64_t(i/8) << 17);
            spill.append(hash, [&](auto& writer) { writer.scalar(i); });
            expected[partition].push_back(i);
        }
        std::vector<Batch> queue;
        uint64_t bytes = 0, rows = 0;
        spill.finish(queue, bytes, rows);
        assert(queue.size() == 8 && openTapes() == 8 && bytes == 256 * sizeof(uint32_t) && rows == 256);
        for (size_t partition = 0; partition < 8; ++partition) {
            auto batch = std::move(queue.back()); queue.pop_back();
            assert(batch.rows == expected.at(partition).size() && batch.nextBit == 17);
            sort_detail::Reader read(batch.tape->fd(), 0, batch.bytes, 64);
            for (uint32_t want : expected.at(partition)) assert(read.scalar<uint32_t>() == want);
            assert(read.remaining() == 0);
        }
    }
    assert(!openTapes());
    for (unsigned bit : {0U, 64U}) {
        Partitions spill(bit, 64);
        for (int i = 0; i < 17; ++i) spill.append(9, [&](auto& writer) { writer.scalar(i); });
        std::vector<Batch> queue;
        uint64_t bytes = 0, rows = 0;
        spill.finish(queue, bytes, rows);
        assert(queue.size() == 1 && rows == 17 && queue.front().nextBit == 64);
        assert(ftruncate(queue.front().tape->fd(), 0) == 0);
        sort_detail::Reader read(queue.front().tape->fd(), 0, bytes, 64);
        expectError("58030", [&] { (void)read.scalar<int>(); });
    }
    assert(!openTapes());
    diskFull = true;
    expectError("53100", [] {
        Partitions spill(0, 64);
        spill.append(0, [](auto& writer) { writer.scalar(uint64_t{1}); });
        assert(openTapes() == 1);
        std::vector<Batch> queue;
        uint64_t bytes = 0, rows = 0;
        spill.finish(queue, bytes, rows);
    });
    assert(reached && !openTapes());
    diskFull = false;
    expectError("57014", [] {
        Partitions spill(0, 64);
        spill.append(0, [](auto& writer) { writer.scalar(uint64_t{1}); });
        auto state = std::make_shared<SessionInterruptState>();
        state->cancelRequested = true;
        setCurrentQueryInterruptState(state);
        std::vector<Batch> queue;
        uint64_t bytes = 0, rows = 0;
        spill.finish(queue, bytes, rows);
    });
    setCurrentQueryInterruptState({});
    assert(!openTapes());
    for (const auto& entry : std::filesystem::directory_iterator("."))
        assert(entry.path().filename().string().rfind(".dbms-sort-", 0) != 0);
    std::cout << "group batching tapes preserve order, cleanup on error, and skip common hash bits\n";
}
