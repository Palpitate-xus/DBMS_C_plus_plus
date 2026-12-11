// test_link_flags: -Wl,--wrap=pwrite
#include "query_scratch_probe.h"
#include "executor/WindowRowStore.h"

#include <cassert>
#include <cerrno>
#include <filesystem>
#include <iostream>

using namespace dbms;
using window_detail::RowStore;

namespace {
bool diskFull = false, wrote = false;

std::vector<int> tapes() {
    std::vector<int> result;
    if (!std::filesystem::exists("/proc/self/fd")) return result;
    for (const auto& entry : std::filesystem::directory_iterator("/proc/self/fd")) {
        std::error_code error;
        const auto link = std::filesystem::read_symlink(entry.path(), error).string();
        if (!error && test::isQueryScratchTarget(link)) {
            assert(link.find(" (deleted)") != std::string::npos);
            result.push_back(std::stoi(entry.path().filename().string()));
        }
    }
    return result;
}

RowContext makeRow(int id, size_t width = 1200) {
    RowContext row;
    row.set("entry", ExprValue("text", std::string(width, 'a' + id % 26)));
    row.setParameters({ExprValue("integer", std::to_string(id)), ExprValue("integer", "", true)});
    row.setBoundColumn(7, 2, ExprValue("text", id % 2 ? "NULL" : "", id % 2 == 0));
    row.setSqlValue(FunctionCallExpr::SqlValue::CurrentUser, ExprValue("name", "witness"));
    return row;
}

void verify(const RowContext& row, int id, size_t width = 1200) {
    assert(row.get("entry")->value == std::string(width, 'a' + id % 26));
    assert(row.parameter(0).asInt() == id && row.parameter(1).isNull);
    assert(row.boundColumn(7, 2).isNull == (id % 2 == 0));
    if (id % 2) assert(row.boundColumn(7, 2).value == "NULL");
    assert(row.sqlValue(FunctionCallExpr::SqlValue::CurrentUser)->value == "witness");
}

template<class Run>
void fails(const char* sqlstate, Run run) {
    try { run(); assert(false); }
    catch (const DbError& error) { assert(error.sqlState() == sqlstate); }
}
}

extern "C" ssize_t __real_pwrite(int, const void*, size_t, off_t);
extern "C" ssize_t __wrap_pwrite(int fd, const void* data, size_t bytes, off_t offset) {
    if (!diskFull) return __real_pwrite(fd, data, bytes, offset);
    wrote = true;
    errno = ENOSPC;
    return -1;
}

int main() {
    constexpr size_t budget = 16 * 1024;
    RowStore rows;
    rows.open(budget);
    for (int i = 0; i < 3; ++i) rows.append(makeRow(i));
    assert(rows.stats().rows == 3 && rows.stats().spilledRows == 0 && tapes().empty());
    verify(rows.at(1), 1);
    for (int i = 3; i < 70; ++i) {
        rows.append(makeRow(i));
        // Interleave writes and reads forwards and backwards on the same
        // file, including a read that needs pending writes made visible.
        verify(rows.at(i), i);
        verify(rows.at(i - 3), i - 3);
    }
    const auto bytes = rows.stats().spilledBytes;
    assert(rows.stats().spilledRows == 70 && bytes > 70 * 1200);
    assert(rows.stats().peakBytes <= budget);
    for (int i = 69; i >= 0; --i) verify(rows.at(i), i);
    const auto reads = rows.stats().readRows;
    verify(rows.at(0), 0);
    assert(rows.stats().readRows == reads && rows.stats().spilledBytes == bytes);
    rows.close();
    assert(tapes().empty() && rows.stats().spilledRows == 70);

    // Within the byte budget, a short lookbehind should reuse the payload
    // fetched earlier for output even when physical ordinals are shuffled.
    rows.open(64 * 1024);
    for (int i = 0; i < 70; ++i) rows.append(makeRow(i));
    for (int p = 0; p < 70; ++p) {
        if (p >= 9) {
            const auto prior = (p - 9) * 53 % 70;
            verify(rows.at(prior), prior);
        }
        const auto current = p * 53 % 70;
        verify(rows.at(current), current);
    }
    assert(rows.stats().readRows == 70 && rows.stats().peakBytes <= 64 * 1024);
    rows.close();

    rows.open(1024);
    assert(rows.stats().rows == 0);
    rows.append(makeRow(0, 20000));
    assert(rows.stats().spilledRows == 1);
    verify(rows.at(0), 0, 20000);
    if (auto fds = tapes(); !fds.empty()) {
        assert(fds.size() == 1);
        rows.append(makeRow(1));
        rows.append(makeRow(2));
        verify(rows.at(2), 2); // finish pending writes before truncating
        assert(ftruncate(fds.front(), 0) == 0);
        fails("58030", [&] { (void)rows.at(1); });
    }
    rows.close();
    assert(tapes().empty());

    diskFull = true;
    fails("53100", [] { RowStore spill; spill.open(1024); spill.append(makeRow(1, 8192)); });
    assert(wrote && tapes().empty());
    diskFull = false;
    fails("57014", [] {
        RowStore spill;
        spill.open(1024);
        spill.append(makeRow(1));
        auto state = std::make_shared<SessionInterruptState>();
        state->cancelRequested = true;
        setCurrentQueryInterruptState(state);
        (void)spill.at(0);
    });
    setCurrentQueryInterruptState({});
    assert(tapes().empty());
    std::cout << "window row store supports bounded, typed random access and error cleanup\n";
}
