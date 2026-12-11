// test_link_flags: -Wl,--wrap=pwrite,--wrap=pread
#include "query_scratch_probe.h"
#include "executor/GroupedRowSort.h"
#include "Session.h"

#include <algorithm>
#include <cassert>
#include <cerrno>
#include <filesystem>
#include <iostream>
#include <numeric>
#include <string>
#include <unistd.h>

using namespace dbms;

namespace {
constexpr size_t count = 384;
enum class IoFault { None, Write, Read };
thread_local IoFault fault = IoFault::None;
thread_local bool faultReached = false;

bool isAnonymousSort(const std::filesystem::path& path) {
    std::error_code error;
    const auto name = std::filesystem::read_symlink(path, error).string();
    return !error && test::isQueryScratchTarget(name) &&
        name.find(" (deleted)") != std::string::npos;
}

size_t openSortFiles() {
    size_t matching = 0;
    for (const auto& fd : std::filesystem::directory_iterator("/proc/self/fd"))
        matching += isAnonymousSort(fd.path());
    return matching;
}

bool namedSortExists() {
    for (const auto& entry : std::filesystem::directory_iterator("."))
        if (entry.path().filename().string().rfind(".dbms-sort-", 0) == 0) return true;
    return false;
}

unsigned key(size_t index, bool lateWide) {
    return lateWide ? (index == 40 ? 0 : 1 + index % 15) : (index * 37) % 13;
}

std::string payload(size_t index, bool lateWide) {
    if (lateWide && index == 40) return std::string(80 * 1024, 'L');
    if (index % 13 == 0) return "";
    if (index % 13 == 1) return "NULL";
    std::string result("\0\n\xcf\x80", 4);
    result.append(lateWide ? 16 : 1024, 'a' + index % 17);
    return result;
}

class Rows final : public Operator {
    bool lateWide_, lateError_;
    Session* switchTo_;
public:
    size_t position = 0, closes = 0;
    Rows(bool lateWide = false, bool lateError = false, Session* switchTo = nullptr)
        : lateWide_(lateWide), lateError_(lateError), switchTo_(switchTo) {}

    bool open() override { position = 0; clearError(); return true; }
    bool next(std::string& display) override {
        if (position == count) {
            if (lateError_) setError("failed after rows were spooled");
            return false;
        }
        if (!position && switchTo_) setCurrentSession(switchTo_);
        display = "group " + std::to_string(position++);
        return true;
    }
    bool lastStructuredRow(std::vector<std::string>& values, std::vector<bool>& nulls) const override {
        const auto index = position - 1;
        values = {std::to_string(key(index, lateWide_)), std::to_string(index), payload(index, lateWide_)};
        nulls = {!lateWide_ && index % 11 == 0, false, index % 13 == 0};
        return true;
    }
    void close() override { ++closes; }
};

int compare(const std::vector<std::string>& a, const std::vector<bool>& an,
            const std::vector<std::string>& b, const std::vector<bool>& bn) {
    if (an[0] != bn[0]) return an[0] ? 1 : -1;
    if (an[0]) return 0;
    const int x = std::stoi(a[0]), y = std::stoi(b[0]);
    return (x > y) - (x < y);
}

std::vector<size_t> reference(bool lateWide) {
    std::vector<size_t> order(count);
    std::iota(order.begin(), order.end(), 0);
    std::stable_sort(order.begin(), order.end(), [&](size_t a, size_t b) {
        const bool an = !lateWide && a % 11 == 0, bn = !lateWide && b % 11 == 0;
        if (an != bn) return !an;
        return !an && key(a, lateWide) < key(b, lateWide);
    });
    return order;
}

void checkRows(GroupedRowSort& sort, size_t limit, bool lateWide = false, bool exhaust = true) {
    const auto expected = reference(lateWide);
    std::vector<std::string> values;
    std::vector<bool> nulls;
    std::string display;
    for (size_t j = 0; j < limit; ++j) {
        const auto i = expected[j];
        assert(sort.next(display) && sort.lastStructuredRow(values, nulls));
        assert((values == std::vector<std::string>{
            std::to_string(key(i, lateWide)), std::to_string(i), payload(i, lateWide)}));
        assert((nulls == std::vector<bool>{!lateWide && i % 11 == 0, false, i % 13 == 0}));
        assert(display == "group " + std::to_string(i));
    }
    if (exhaust) {
        assert(!sort.next(display));
        assert(!sort.lastStructuredRow(values, nulls));
    }
}

template<class Run> void expectError(const char* state, Run action) {
    bool found = false;
    try { action(); }
    catch (const DbError& error) { assert(error.sqlState() == state); found = true; }
    assert(found);
}

void checkMode(GroupedRowSort& sort, bool spill) {
    assert(sort.preparedPlanAttributes().at("sortMethod") == (spill ? "external merge" : "memory"));
    assert(openSortFiles() == (spill ? 1 : 0));
    assert(!namedSortExists());
}

} // namespace

extern "C" ssize_t __real_pwrite(int, const void*, size_t, off_t);
extern "C" ssize_t __real_pread(int, void*, size_t, off_t);

extern "C" ssize_t __wrap_pwrite(int fd, const void* bytes, size_t size, off_t offset) {
    if (fault == IoFault::Write && isAnonymousSort("/proc/self/fd/" + std::to_string(fd))) {
        faultReached = true;
        errno = ENOSPC;
        return -1;
    }
    return __real_pwrite(fd, bytes, size, offset);
}

extern "C" ssize_t __wrap_pread(int fd, void* bytes, size_t size, off_t offset) {
    if (fault == IoFault::Read && isAnonymousSort("/proc/self/fd/" + std::to_string(fd))) {
        faultReached = true;
        errno = EIO;
        return -1;
    }
    return __real_pread(fd, bytes, size, offset);
}

int main(int argc, char** argv) {
    Session low, high;
    low.workMem.assign(64, false);
    high.workMem.assign(8192, false);
    setCurrentSession(&low);
    if (argc == 2 && std::string(argv[1]) == "--hold") {
        GroupedRowSort sort(std::make_unique<Rows>(), compare, 0);
        assert(sort.open());
        checkMode(sort, true);
        std::cout << "grouped sort on disk" << std::endl;
        std::cin.get();
        return 0;
    }
    assert(argc == 1);
    assert(!openSortFiles() && !namedSortExists());
    {
        auto child = std::make_unique<Rows>();
        auto* input = child.get();
        GroupedRowSort sort(std::move(child), compare, 0);
        assert(!sort.preparedPlanAttributes().count("sortMethod"));
        assert(sort.open());
        checkMode(sort, true);
        assert(input->position == count && input->closes == 1);
        checkRows(sort, count);
        sort.close();
        assert(!openSortFiles());
        setCurrentSession(&high);
        assert(sort.open());
        checkMode(sort, false);
        checkRows(sort, count);
        sort.close();
        assert(input->closes == 2);
    }
    setCurrentSession(&low);
    for (size_t bound : {3, 71}) {
        GroupedRowSort sort(std::make_unique<Rows>(), compare, bound);
        assert(sort.open());
        checkMode(sort, bound == 71);
        checkRows(sort, bound);
        assert(sort.open()); // Close an earlier result before opening again.
        checkRows(sort, 1, false, false);
        sort.close();
        assert(!openSortFiles());
    }
    {
        // A better but oversized row replaces the heap head. Previously
        // rejected rows must remain excluded without changing the prefix.
        GroupedRowSort sort(std::make_unique<Rows>(true), compare, 3);
        assert(sort.open());
        checkMode(sort, true);
        checkRows(sort, 3, true);
    }
    assert(!openSortFiles());
    {
        GroupedRowSort sort(std::make_unique<Rows>(false, false, &high), compare, 0);
        assert(sort.open());
        checkMode(sort, true); // work_mem was read before the child changed it.
        sort.close();
        setCurrentSession(&low);
    }
    {
        auto child = std::make_unique<Rows>(false, true);
        auto* input = child.get();
        GroupedRowSort sort(std::move(child), compare, 0);
        assert(!sort.open() && sort.hasError());
        assert(sort.errorMessage() == "failed after rows were spooled");
        assert(input->closes == 1 && !openSortFiles());
    }
    {
        GroupedRowSort sort(std::make_unique<Rows>(), compare, 0);
        fault = IoFault::Write;
        expectError("53100", [&] { sort.open(); });
        assert(faultReached && !openSortFiles());
        fault = IoFault::None;
        assert(sort.open());
        faultReached = false;
        fault = IoFault::Read;
        expectError("58030", [&] {
            std::string row;
            while (sort.next(row)) {}
        });
        assert(faultReached && !openSortFiles());
        fault = IoFault::None;
        assert(sort.open());
        auto interrupt = std::make_shared<SessionInterruptState>();
        interrupt->cancelRequested = true;
        setCurrentQueryInterruptState(interrupt);
        expectError("57014", [&] { std::string row; sort.next(row); });
        setCurrentQueryInterruptState({});
        assert(!openSortFiles());
    }
    assert(!namedSortExists());
    setCurrentSession(nullptr);
    std::cout << "[GROUPED SORT SPILL] full/page/wide rows, work_mem, cancellation, disk and cleanup passed\n";
}
