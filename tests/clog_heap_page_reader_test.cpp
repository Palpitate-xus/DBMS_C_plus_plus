// test_sources: src/storage/CommitLog.cpp
// test_link_flags: -Wl,--wrap=stat
#include "storage/CommitLog.h"
#include "common/DbError.h"

#include <cerrno>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <sys/stat.h>

namespace {
using Log = dbms::CommitLog;
using Status = Log::Status;
std::string watched;
unsigned checks;
bool failStat;

void require(bool ok, const char* label) {
    if (!ok) throw std::runtime_error(label);
}

void run(const std::string& directory) {
    Log owner(directory), peer(directory);
    std::vector<std::pair<dbms::TxnId, Status>> entries;
    for (dbms::TxnId xid = 1; xid <= 520; ++xid)
        entries.emplace_back(xid, xid % 3 ? Status::Committed : Status::Aborted);
    entries.emplace_back(601, Status::SubCommitted);
    entries.emplace_back(Log::kXidsPerSegment, Status::Committed);
    entries.emplace_back(UINT64_MAX, Status::Aborted);
    require(peer.setStatuses(entries), "publish status fixtures");
    watched = directory + "/pg_xact/0";

    Log::HeapPageReader page(owner);
    require(page.getStatus(0) == Status::InProgress && checks == 0, "invalid xid");
    for (dbms::TxnId xid = 1; xid <= 520; ++xid)
        require(page.getStatus(xid) == (xid % 3 ? Status::Committed : Status::Aborted), "packed states");
    require(checks > 0 && checks < 10, "adjacent finalized xids share metadata reads");
    require(page.getStatus(Log::kXidsPerSegment) == Status::Committed, "next segment");
    require(page.getStatus(UINT64_MAX) == Status::Aborted, "highest xid");
    require(page.getStatus(1) == Status::Committed, "return to first segment");
    const auto beforeCrossSegment = checks;
    for (int i = 0; i < 8; ++i) {
        require(page.getStatus(UINT64_MAX) == Status::Aborted, "reuse highest segment");
        require(page.getStatus(1) == Status::Committed, "reuse first segment");
    }
    require(checks == beforeCrossSegment, "retain two separate segments on one heap page");

    Log::HeapPageReader versions(owner);
    require(versions.getStatus(2) == Status::Committed, "inserting xid");
    require(versions.getStatus(519) == Status::Aborted, "deleting xid");
    const auto before = checks;
    for (int i = 0; i < 16; ++i) {
        require(versions.getStatus(2) == Status::Committed, "repeat xmin");
        require(versions.getStatus(519) == Status::Aborted, "repeat xmax");
    }
    require(checks == before, "reuse both finalized windows");
    require(peer.setStatuses({{2, Status::Aborted}, {521, Status::Committed}}), "publish both windows");
    require(versions.getStatus(521) == Status::Committed, "refresh unsettled window");
    require(versions.getStatus(2) == Status::Aborted, "related window follows validated generation");
    require(peer.setStatuses({{2, Status::Committed}}), "restore inserting xid");

    require(page.getStatus(600) == Status::InProgress, "in progress");
    require(page.getStatus(601) == Status::SubCommitted, "subcommitted");
    require(peer.setStatuses({{600, Status::Committed}, {601, Status::Aborted}}), "resolve transactions");
    require(page.getStatus(600) == Status::Committed && page.getStatus(601) == Status::Aborted,
            "recheck unfinished states");
    require(peer.setStatuses({{600, Status::Aborted}}), "replace generation");
    require(owner.getStatus(600) == Status::Aborted, "ordinary lookup reads replacement");
    Log::HeapPageReader next(owner);
    require(next.getStatus(600) == Status::Aborted, "next heap page reads replacement");

    owner.setStatus(611, Status::Aborted);
    Log::HeapPageReader dirty(owner);
    require(dirty.getStatus(611) == Status::Aborted, "local pending state");
    owner.setStatus(611, Status::Committed);
    require(dirty.getStatus(611) == Status::Committed, "pending state cannot seed reusable block");
    require(owner.flush(), "publish pending state");

    require(next.getStatus(2) == Status::Committed, "prime earlier block");
    failStat = true;
    bool failed = false;
    try { (void)next.getStatus(1024); }
    catch (const dbms::DbError& error) { failed = error.sqlState() == "58030"; }
    failStat = false;
    require(failed, "metadata failure propagates");
    require(peer.setStatuses({{2, Status::Aborted}}), "replace after read error");
    require(next.getStatus(2) == Status::Aborted, "retry discards previously selected block");

    std::filesystem::remove(watched);
    Log::HeapPageReader missing(owner);
    require(missing.getStatus(2) == Status::InProgress, "removed segment");
    require(peer.setStatuses({{2, Status::Committed}}), "recreate segment");
    require(missing.getStatus(2) == Status::Committed, "later publication after missing segment");
}
}

extern "C" int __real_stat(const char*, struct stat*);
extern "C" int __wrap_stat(const char* path, struct stat* result) {
    if (watched == path) {
        ++checks;
        if (failStat) { errno = EIO; return -1; }
    }
    return __real_stat(path, result);
}

int main() {
    char directory[] = "/tmp/dbms-page-clog-XXXXXX";
    require(::mkdtemp(directory), "mkdtemp");
    try { run(directory); }
    catch (...) { std::filesystem::remove_all(directory); throw; }
    std::filesystem::remove_all(directory);
    std::cout << "Heap page transaction status checks passed\n";
}
