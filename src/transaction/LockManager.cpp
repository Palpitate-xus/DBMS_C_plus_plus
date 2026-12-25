#include "LockManager.h"
#include "TableLockModes.h"
#include "common/TimeoutSetting.h"
#include "common/sha256.h"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <fcntl.h>
#include <filesystem>
#include <limits>
#include <optional>
#include <string_view>
#include <sys/file.h>
#include <unistd.h>

namespace dbms {

static bool lockModeUsesSharedPhysicalToken(LockManager::LockMode mode) {
    return mode != LockManager::LockMode::Exclusive && mode != LockManager::LockMode::Metadata;
}

static pg_table_lock::Mode pgMode(LockManager::LockMode mode) {
    using Local = LockManager::LockMode;
    using Mode = pg_table_lock::Mode;
    switch (mode) {
        case Local::Shared: case Local::IntentShared: return Mode::AccessShare;
        case Local::RowShare: return Mode::RowShare;
        case Local::IntentExclusive: return Mode::RowExclusive;
        case Local::ShareUpdateExclusive: return Mode::ShareUpdateExclusive;
        case Local::SqlShare: return Mode::Share;
        case Local::ShareRowExclusive: return Mode::ShareRowExclusive;
        case Local::SqlExclusive: return Mode::Exclusive;
        case Local::Exclusive: case Local::Metadata: return Mode::AccessExclusive;
    }
    return Mode::AccessExclusive;
}
static LockManager::LockMode combinedMode(LockManager::LockMode held, LockManager::LockMode requested) {
    const auto combined = pg_table_lock::combine(pgMode(held),pgMode(requested));
    if (combined == pgMode(held)) return held;
    if (combined == pgMode(requested)) return requested;
    // The only incomparable pair is ROW EXCLUSIVE (or SHARE UPDATE EXCLUSIVE)
    // with SHARE; together their conflict set equals SHARE ROW EXCLUSIVE.
    return LockManager::LockMode::ShareRowExclusive;
}

static bool isCompatible(LockManager::LockMode requested,
                         LockManager::LockMode held, bool sameThread);

LockManager& LockManager::global() {
    static LockManager manager;
    return manager;
}

LockManager::~LockManager() {
    {
        std::lock_guard<std::mutex> guard(globalMutex_);
        for (auto& entry : locks_) {
            entry.second.suspendedTransactions.clear();
            releaseProcessLock(entry.second);
        }
    }
    {
        std::lock_guard<std::mutex> guard(rowMutex_);
        for (auto& entry : rowLocks_) {
            entry.second.suspendedTransactions.clear();
            releaseProcessLock(entry.second);
        }
    }
    {
        std::lock_guard<std::mutex> guard(pageMutex_);
        for (auto& entry : pageLocks_) {
            entry.second.suspendedTransactions.clear();
            releaseProcessLock(entry.second);
        }
    }
    {
        std::lock_guard<std::mutex> guard(gapMutex_);
        preparedGapLocks_.clear();
        for (const auto& entry : gapProcessLockFds_) {
            (void)::flock(entry.second, LOCK_UN);
            ::close(entry.second);
        }
    }
}

bool LockManager::suspendCurrentLocksForPrepared(uint64_t txnId) {
    if (txnId == 0) return false;
    const std::thread::id self = std::this_thread::get_id();
    std::lock_guard<std::mutex> globalGuard(globalMutex_);
    std::lock_guard<std::mutex> rowGuard(rowMutex_);
    std::lock_guard<std::mutex> pageGuard(pageMutex_);
    std::lock_guard<std::mutex> gapGuard(gapMutex_);

    auto suspendTable = [&](LockState& state) {
        auto modeIt = state.holderModes.find(self);
        if (modeIt == state.holderModes.end()) return;
        const LockMode mode = modeIt->second;
        switch (mode) {
            case LockMode::RowShare: case LockMode::ShareUpdateExclusive: case LockMode::SqlShare: case LockMode::ShareRowExclusive: case LockMode::SqlExclusive: case LockMode::Shared: state.mtx.unlock_shared(); --state.sharedCount; break;
            case LockMode::Exclusive: state.mtx.unlock(); state.exclusive = false; break;
            case LockMode::IntentShared: state.mtx.unlock_shared(); --state.intentSharedCount; break;
            case LockMode::IntentExclusive: state.mtx.unlock_shared(); --state.intentExclusiveCount; break;
            case LockMode::Metadata: state.mtx.unlock(); state.metadata = false; break;
        }
        state.holders.erase(std::remove(state.holders.begin(), state.holders.end(), self),
                            state.holders.end());
        state.holderModes.erase(self);
        state.holderCounts.erase(self);
        state.suspendedTransactions[txnId] = mode;
    };
    for (auto& [key, state] : locks_) suspendTable(state);

    auto suspendSimple = [&](auto& registry) {
        for (auto& [key, state] : registry) {
            const auto holder = std::find(state.holders.begin(), state.holders.end(), self);
            if (holder == state.holders.end()) continue;
            const LockMode mode = state.exclusive ? LockMode::Exclusive : LockMode::Shared;
            if (state.exclusive) {
                state.mtx.unlock();
                state.exclusive = false;
            } else {
                state.mtx.unlock_shared();
                --state.sharedCount;
            }
            state.holders.erase(holder);
            state.suspendedTransactions[txnId] = mode;
        }
    };
    suspendSimple(rowLocks_);
    suspendSimple(pageLocks_);

    for (auto it = gapLocks_.begin(); it != gapLocks_.end(); ) {
        auto& gaps = it->second;
        const bool owned = std::any_of(gaps.begin(), gaps.end(),
                                       [&](const GapLock& gap) { return gap.holder == self; });
        if (owned) {
            preparedGapLocks_[it->first][txnId] = LockMode::Exclusive;
            gaps.erase(std::remove_if(gaps.begin(), gaps.end(),
                                      [&](const GapLock& gap) { return gap.holder == self; }),
                        gaps.end());
        }
        if (gaps.empty()) {
            // Keep the advisory fd open in gapProcessLockFds_; it is now owned
            // by preparedGapLocks_ and must survive this backend transition.
            it = gapLocks_.erase(it);
        } else {
            ++it;
        }
    }
    removeWaitEdges(self);
    return true;
}

void LockManager::releasePreparedLocks(uint64_t txnId) {
    if (txnId == 0) return;
    {
        std::lock_guard<std::mutex> guard(globalMutex_);
        for (auto it = locks_.begin(); it != locks_.end(); ) {
            auto& state = it->second;
            if (state.suspendedTransactions.erase(txnId)) releaseUnusedTableModes(state);
            if (state.holders.empty() && state.suspendedTransactions.empty()) {
                releaseProcessLock(state);
                it = locks_.erase(it);
            } else {
                ++it;
            }
        }
    }
    {
        std::lock_guard<std::mutex> guard(rowMutex_);
        for (auto it = rowLocks_.begin(); it != rowLocks_.end(); ) {
            it->second.suspendedTransactions.erase(txnId);
            if (it->second.suspendedTransactions.empty() && it->second.holders.empty()) {
                releaseProcessLock(it->second);
                it = rowLocks_.erase(it);
            } else {
                ++it;
            }
        }
    }
    {
        std::lock_guard<std::mutex> guard(pageMutex_);
        for (auto it = pageLocks_.begin(); it != pageLocks_.end(); ) {
            it->second.suspendedTransactions.erase(txnId);
            if (it->second.suspendedTransactions.empty() && it->second.holders.empty()) {
                releaseProcessLock(it->second);
                it = pageLocks_.erase(it);
            } else {
                ++it;
            }
        }
    }
    {
        std::lock_guard<std::mutex> guard(gapMutex_);
        for (auto it = preparedGapLocks_.begin(); it != preparedGapLocks_.end(); ) {
            it->second.erase(txnId);
            if (!it->second.empty()) {
                ++it;
                continue;
            }
            auto fd = gapProcessLockFds_.find(it->first);
            if (fd != gapProcessLockFds_.end()) {
                (void)::flock(fd->second, LOCK_UN);
                ::close(fd->second);
                gapProcessLockFds_.erase(fd);
            }
            it = preparedGapLocks_.erase(it);
        }
    }
}

bool LockManager::restorePreparedLocks(
    uint64_t txnId, const std::string& dbname,
    const std::vector<PreparedLockInfo>& locks) {
    if (txnId == 0 || dbname.empty()) return false;

    auto canAddPrepared = [&](const LockState& state, LockMode mode) {
        if (!state.holders.empty()) return false;
        for (const auto& [existingXid, existingMode] : state.suspendedTransactions) {
            if (existingXid == txnId) {
                if (existingMode != mode) return false;
                continue;
            }
            if (!isCompatible(mode, existingMode, false)) return false;
        }
        return true;
    };

    std::lock_guard<std::mutex> globalGuard(globalMutex_);
    std::lock_guard<std::mutex> rowGuard(rowMutex_);
    std::lock_guard<std::mutex> pageGuard(pageMutex_);
    std::lock_guard<std::mutex> gapGuard(gapMutex_);

    for (const auto& lock : locks) {
        if (lock.dbname != dbname || lock.table.empty()) {
            return false;
        }
        if (lock.kind == PreparedLockInfo::Kind::Table) {
            const std::string key = resourceKeyForNamespace(dbname, lock.table);
            auto& state = locks_[key];
            if (!canAddPrepared(state, lock.mode)) {
                return false;
            }
            if (state.suspendedTransactions.count(txnId)) continue;
            const auto result = tryAcquireProcessLock(
                state, dbname, "table", lock.table, lock.mode, true);
            if (result != ProcessLockResult::Acquired) {
                return false;
            }
            state.suspendedTransactions[txnId] = lock.mode;
        } else if (lock.kind == PreparedLockInfo::Kind::Row) {
            const std::string resource = lock.table + ":" + std::to_string(lock.rid);
            const std::string key = resourceKeyForNamespace(dbname, resource);
            auto& state = rowLocks_[key];
            if (!canAddPrepared(state, lock.mode)) {
                return false;
            }
            if (state.suspendedTransactions.count(txnId)) continue;
            const auto result = tryAcquireProcessLock(
                state, dbname, "row", key, lock.mode, true);
            if (result != ProcessLockResult::Acquired) {
                return false;
            }
            state.suspendedTransactions[txnId] = lock.mode;
        } else if (lock.kind == PreparedLockInfo::Kind::Page) {
            const std::string key = "page:" + dbname + ":" + lock.table + ":" +
                                    std::to_string(lock.pageId);
            auto& state = pageLocks_[key];
            if (!canAddPrepared(state, lock.mode)) {
                return false;
            }
            if (state.suspendedTransactions.count(txnId)) continue;
            const auto result = tryAcquireProcessLock(
                state, dbname, "page", key, lock.mode, true);
            if (result != ProcessLockResult::Acquired) {
                return false;
            }
            state.suspendedTransactions[txnId] = lock.mode;
        } else {
            if (lock.mode != LockMode::Exclusive) {
                return false;
            }
            const std::string key = resourceKeyForNamespace(dbname, lock.table);
            const auto existing = preparedGapLocks_.find(key);
            if (existing != preparedGapLocks_.end() && existing->second.count(txnId)) continue;
            if (!tryAcquireGapProcessLock(dbname, lock.table)) {
                return false;
            }
            preparedGapLocks_[key][txnId] = LockMode::Exclusive;
        }
    }
    return true;
}

LockManager::ThreadSettings& LockManager::threadSettings() const {
    return threadSettings_[instanceId_];
}

void LockManager::setResourceNamespace(const std::string& dbname) const {
    threadSettings().resourceNamespace = dbname;
}

std::string LockManager::resourceKey(const std::string& resource) const {
    return resourceKeyForNamespace(threadSettings().resourceNamespace, resource);
}

std::string LockManager::resourceKeyForNamespace(const std::string& resourceNamespace,
                                                 const std::string& resource) {
    if (resourceNamespace.empty()) return resource;
    return resourceNamespace + '\x1f' + resource;
}

std::string LockManager::rowResourceKey(const std::string& table, int64_t rid) const {
    return resourceKey(table + ":" + std::to_string(rid));
}

std::string LockManager::processLockPath(const std::string& resourceNamespace,
                                         const std::string& kind,
                                         const std::string& resource) const {
    if (resourceNamespace.empty()) return {};
    std::filesystem::path path(resourceNamespace);
    path /= ".lockmgr";
    // Retain every existing short token byte-for-byte for mixed-version
    // coordination. Hex expansion of a long resource can exceed NAME_MAX
    // even when both SQL identifier components are legal. Bound only the
    // file locator; in-memory/prepared ownership still uses the full name.
    constexpr size_t maxFilenameBytes = 255;
    const size_t hexOverhead = kind.size() + 1 + 5; // '-' and '.lock'
    if (hexOverhead > maxFilenameBytes ||
        resource.size() > (maxFilenameBytes - hexOverhead) / 2) {
        // "sha256-" is outside the legacy hexadecimal alphabet, keeping the
        // two pathname formats disjoint without truncating common prefixes.
        path /= kind + "-sha256-" + SHA256::hash(resource) + ".lock";
        return path.string();
    }
    // Resource names can originate from SQL or from the low-level API. Encode
    // every byte so a name can never escape the lock directory or collide with
    // a different path spelling (for example, "a/b" versus "a_b").
    static constexpr char hex[] = "0123456789abcdef";
    std::string encoded = kind + "-";
    encoded.reserve(kind.size() + resource.size() * 2 + 1);
    for (const unsigned char byte : resource) {
        encoded.push_back(hex[byte >> 4]);
        encoded.push_back(hex[byte & 0x0f]);
    }
    path /= encoded + ".lock";
    return path.string();
}

struct ForeignKeyLockAddress {
    std::string_view relation;
    off_t offset;
};

static std::optional<ForeignKeyLockAddress> foreignKeyLockAddress(
    std::string_view database, std::string_view kind, std::string_view resource) {
    if (kind != "row" || resource.size() <= database.size() + 1 ||
        resource.substr(0, database.size()) != database ||
        resource[database.size()] != '\x1f') return std::nullopt;
    resource.remove_prefix(database.size() + 1);
    if (resource.front() != '\0') return std::nullopt;
    resource.remove_prefix(1);
    const auto separator = resource.rfind(':');
    if (separator == std::string_view::npos || separator == 0) return std::nullopt;
    int64_t slot = 0;
    const auto end = resource.data() + resource.size();
    const auto parsed = std::from_chars(resource.data() + separator + 1, end, slot);
    if (parsed.ec != std::errc{} || parsed.ptr != end || slot >= 0) return std::nullopt;
    return ForeignKeyLockAddress{resource.substr(0, separator),
        static_cast<off_t>(-(slot + 1) & (std::numeric_limits<off_t>::max() / 2))};
}

static int setProcessLock(int fd, int operation, off_t offset = 0) {
    // An unsuccessful flock conversion may drop the original shared lock.
    // Converting the same open-file-description lock keeps it on conflict.
    struct flock lock{};
    lock.l_type = operation == LOCK_EX ? F_WRLCK : operation == LOCK_SH ? F_RDLCK : F_UNLCK;
    lock.l_whence = SEEK_SET;
    lock.l_start = offset;
    lock.l_len = 1;
    return ::fcntl(fd, F_OFD_SETLK, &lock);
}

uint8_t LockManager::tableModes(const LockState& state, std::thread::id exclude) const {
    uint8_t mask = 0;
    for (const auto& [thread,mode] : state.holderModes)
        if (thread != exclude) mask |= 1u << static_cast<unsigned>(pgMode(mode));
    for (const auto& [xid, mode] : state.suspendedTransactions)
        mask |= 1u << static_cast<unsigned>(pgMode(mode));
    return mask;
}
static pg_table_lock::Tokens tableModeTokens(uint8_t mask) {
    pg_table_lock::Tokens result{};
    for (unsigned n = 0; n < 8; ++n) {
        if (!(mask & (1u << n))) continue;
        const auto next = pg_table_lock::tokens(static_cast<pg_table_lock::Mode>(n));
        for (size_t i = 0; i < result.size(); ++i) result[i] = std::max(result[i],next[i]);
    }
    return result;
}
LockManager::ProcessLockResult LockManager::publishTableModes(
    LockState& state, const std::string& database, const std::string& table, uint8_t mask) {
    if (database.empty()) return ProcessLockResult::Acquired;
    if (!mask) { releaseProcessLock(state); return ProcessLockResult::Acquired; }
    if (state.tableModeMask == mask && state.processLockFd >= 0) return ProcessLockResult::Acquired;
    const bool opening = state.processLockFd < 0;
    int fd = state.processLockFd;
    if (opening) {
        const auto path = std::filesystem::path(processLockPath(database,"table",table));
        std::error_code ec;
        if (!std::filesystem::is_directory(path.parent_path().parent_path(),ec) || ec)
            return ProcessLockResult::Error;
        std::filesystem::create_directories(path.parent_path(),ec);
        if (ec) return ProcessLockResult::Error;
        fd = ::open(path.c_str(),O_RDWR|O_CREAT|O_CLOEXEC,0644);
        if (fd < 0) return ProcessLockResult::Error;
    }
    if (!pg_table_lock::change(fd,tableModeTokens(state.tableModeMask),tableModeTokens(mask))) {
        const int e=errno;
        if (opening) ::close(fd);
        return e==EAGAIN || e==EACCES ? ProcessLockResult::Busy : ProcessLockResult::Error;
    }
    state.tableModeMask=mask;
    if (opening) {
        state.processLockFd=fd;
        state.processLockKind="table";
        state.processLockNamespace=database;
        state.processLockResource=table;
    }
    return ProcessLockResult::Acquired;
}
void LockManager::releaseUnusedTableModes(LockState& state) {
    if (state.processLockFd >= 0)
        (void)publishTableModes(state,state.processLockNamespace,state.processLockResource,tableModes(state));
}

LockManager::ProcessLockResult LockManager::tryAcquireProcessLock(
    LockState& state, const std::string& resourceNamespace,
    const std::string& kind, const std::string& resource, LockMode mode,
    bool restoringPrepared, uint64_t completingXid) {
    if (kind == "table") {
        if (!restoringPrepared) {
            for (const auto& [xid,held] : state.suspendedTransactions)
                if (xid != completingXid && !isCompatible(mode, held, false))
                    return ProcessLockResult::Busy;
        }
        const uint8_t mask = tableModes(state,restoringPrepared ? std::thread::id{} : std::this_thread::get_id()) |
            (1u << static_cast<unsigned>(pgMode(mode)));
        return publishTableModes(state,resourceNamespace,resource,mask);
    }
    const bool exclusive = !lockModeUsesSharedPhysicalToken(mode);
    const auto address = foreignKeyLockAddress(resourceNamespace, kind, resource);
    const off_t offset = address ? address->offset : 0;
    if (!state.suspendedTransactions.empty() && !restoringPrepared) {
        // Prepared row-exclusive table ownership (IX) must keep blocking DDL
        // and conflicting row writers, but it does not block MVCC readers.
        for (const auto& [preparedXid, preparedMode] : state.suspendedTransactions) {
            (void)preparedXid;
            if (!isCompatible(mode, preparedMode, false)) {
                return ProcessLockResult::Busy;
            }
        }
        if (state.processLockFd < 0) return ProcessLockResult::Error;
        return ProcessLockResult::Acquired;
    }
    if (state.processLockFd >= 0) {
        const bool processExclusive =
            !lockModeUsesSharedPhysicalToken(state.processLockMode);
        if (!processExclusive && exclusive) {
            // Upgrades reach this point only for the sole local holder.
            if (!state.holders.empty() &&
                (state.holders.size() != 1 || state.holders.front() != std::this_thread::get_id()))
                return ProcessLockResult::Busy;
            if (setProcessLock(state.processLockFd, LOCK_EX, offset) != 0) {
                if (errno == EAGAIN || errno == EACCES)
                    return ProcessLockResult::Busy;
                return ProcessLockResult::Error;
            }
            state.processLockMode = LockMode::Exclusive;
        } else if (processExclusive && !exclusive) {
            if (setProcessLock(state.processLockFd, LOCK_SH, offset) != 0) {
                if (errno == EAGAIN || errno == EACCES) return ProcessLockResult::Busy;
                return ProcessLockResult::Error;
            }
            state.processLockMode = LockMode::Shared;
        }
        return ProcessLockResult::Acquired;
    }

    // Byte-range locking keeps a single on-disk file per referenced table.
    const std::string path = address
        ? processLockPath(resourceNamespace, "foreign-key", std::string(address->relation))
        : processLockPath(resourceNamespace, kind, resource);
    if (path.empty()) return ProcessLockResult::Acquired;
    std::error_code ec;
    const auto databasePath = std::filesystem::path(path).parent_path().parent_path();
    if (!std::filesystem::is_directory(databasePath, ec) || ec) {
        return ProcessLockResult::Error;
    }
    ec.clear();
    std::filesystem::create_directories(std::filesystem::path(path).parent_path(), ec);
    if (ec) return ProcessLockResult::Error;
    const int fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) return ProcessLockResult::Error;
    const int operation = exclusive ? LOCK_EX : LOCK_SH;
    if (setProcessLock(fd, operation, offset) != 0) {
        const bool busy = errno == EAGAIN || errno == EACCES;
        ::close(fd);
        return busy ? ProcessLockResult::Busy : ProcessLockResult::Error;
    }
    state.processLockFd = fd;
    state.processLockMode = exclusive ? LockMode::Exclusive : LockMode::Shared;
    state.processLockNamespace = resourceNamespace;
    state.processLockKind = kind;
    state.processLockResource = resource;
    return ProcessLockResult::Acquired;
}

LockManager::ProcessLockResult LockManager::tryAcquireProcessLock(
    LockState& state, const std::string& table, LockMode mode) {
    return tryAcquireProcessLock(state, threadSettings().resourceNamespace,
                                 "table", table, mode);
}

void LockManager::releaseProcessLock(LockState& state) {
    // A prepared transaction owns the advisory lock even after its backend
    // thread has released the local mutex token. Only COMMIT/ROLLBACK
    // PREPARED may release it.
    if (!state.suspendedTransactions.empty()) return;
    if (state.processLockFd < 0) return;
    const auto address = foreignKeyLockAddress(
        state.processLockNamespace, state.processLockKind, state.processLockResource);
    (void)setProcessLock(state.processLockFd, LOCK_UN, address ? address->offset : 0);
    ::close(state.processLockFd);
    state.processLockFd = -1;
    state.tableModeMask = 0;
    state.processLockNamespace.clear();
    state.processLockKind.clear();
    state.processLockResource.clear();
}

bool LockManager::tryAcquireGapProcessLock(const std::string& table) {
    return tryAcquireGapProcessLock(threadSettings().resourceNamespace, table);
}

bool LockManager::tryAcquireGapProcessLock(const std::string& resourceNamespace,
                                           const std::string& table) {
    const std::string path = processLockPath(resourceNamespace, "gap", table);
    if (path.empty()) return true;
    const std::string key = resourceKeyForNamespace(resourceNamespace, table);
    if (preparedGapLocks_.find(key) != preparedGapLocks_.end()) return false;
    if (gapProcessLockFds_.find(key) != gapProcessLockFds_.end()) return true;
    std::error_code ec;
    const auto databasePath = std::filesystem::path(path).parent_path().parent_path();
    if (!std::filesystem::is_directory(databasePath, ec) || ec) return false;
    ec.clear();
    std::filesystem::create_directories(std::filesystem::path(path).parent_path(), ec);
    if (ec) return false;
    const int fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) return false;
    if (::flock(fd, LOCK_EX | LOCK_NB) != 0) {
        ::close(fd);
        return false;
    }
    gapProcessLockFds_[key] = fd;
    return true;
}

void LockManager::releaseGapProcessLock(const std::string& key) {
    if (preparedGapLocks_.find(key) != preparedGapLocks_.end()) return;
    auto it = gapProcessLockFds_.find(key);
    if (it == gapProcessLockFds_.end()) return;
    (void)::flock(it->second, LOCK_UN);
    ::close(it->second);
    gapProcessLockFds_.erase(it);
}

bool LockManager::isGapProcessLocked(const std::string& table) const {
    const std::string key = resourceKey(table);
    if (preparedGapLocks_.find(key) != preparedGapLocks_.end()) return true;
    if (gapProcessLockFds_.find(key) != gapProcessLockFds_.end()) return false;
    const std::string path = processLockPath(threadSettings().resourceNamespace,
                                             "gap", table);
    if (path.empty()) return false;
    const int fd = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
    if (fd < 0) return errno != ENOENT;
    const bool busy = ::flock(fd, LOCK_SH | LOCK_NB) != 0;
    if (!busy) (void)::flock(fd, LOCK_UN);
    ::close(fd);
    return busy;
}

// ========================================================================
// Wait-for graph helpers
// ========================================================================

void LockManager::recordWait(std::thread::id waiter, WaitResource resource,
                             const std::string& key, LockMode mode) {
    std::lock_guard<std::mutex> guard(waitMutex_);
    waitRequests_.insert_or_assign(waiter, WaitRequest{resource, key, mode});
}

void LockManager::removeWaitEdges(std::thread::id waiter) {
    std::lock_guard<std::mutex> guard(waitMutex_);
    waitRequests_.erase(waiter);
}

void LockManager::setLockTimeout(int ms) {
    threadSettings().lockTimeoutMs = ms > 0 ? ms : 0;
}

int LockManager::getLockTimeout() const {
    return threadSettings().lockTimeoutMs;
}

void LockManager::setDeadlockTimeout(int ms) {
    threadSettings().deadlockTimeoutMs = ms > 0 ? ms : 0;
}

namespace {
struct PublishedTimeoutDefaults {
    std::mutex mutex;
    std::array<int, timeoutNames.size()> values{0, 0, 1000};
    std::atomic<std::uint64_t> version{0};
};

PublishedTimeoutDefaults& timeoutDefaults() {
    static PublishedTimeoutDefaults defaults;
    return defaults;
}
} // namespace

void publishTimeoutDefaults(int statement, int lock, int deadlock) {
    auto& state = timeoutDefaults();
    std::lock_guard<std::mutex> guard(state.mutex);
    const std::array<int, timeoutNames.size()> next{statement, lock, deadlock};
    if (next == state.values) return;
    state.values = next;
    state.version.fetch_add(1, std::memory_order_release);
}

void SessionTimeouts::refreshDefaults(LockManager& locks) {
    auto& state = timeoutDefaults();
    // On ordinary requests the generation check avoids taking the mutex.
    if (defaultsVersion_ == state.version.load(std::memory_order_acquire)) return;
    {
        std::lock_guard<std::mutex> guard(state.mutex);
        instanceDefaults_ = state.values;
        defaultsVersion_ = state.version.load(std::memory_order_relaxed);
    }
    syncLocks(locks);
}

void SessionTimeouts::syncLocks(LockManager& locks) const {
    locks.setLockTimeout(get(TimeoutParameter::Lock));
    locks.setDeadlockTimeout(get(TimeoutParameter::Deadlock));
}

void SessionTimeouts::finish(bool commit, LockManager& locks) {
    const auto previous = settings_.get();
    settings_.finish(commit);
    if (previous != settings_.get()) syncLocks(locks);
}

void SessionTimeouts::rollback(const std::string& name, LockManager& locks) {
    settings_.rollback(name);
    syncLocks(locks);
}

void LockManager::setInterruptHandler(std::function<void()> handler) {
    threadSettings().interruptHandler = std::move(handler);
}

void LockManager::clearInterruptHandler() {
    threadSettings().interruptHandler = {};
}

static std::string tidToString(std::thread::id tid) {
    std::ostringstream oss;
    oss << tid;
    return oss.str();
}

static std::string nowIso8601() {
    auto now = std::chrono::system_clock::now();
    auto time_t_now = std::chrono::system_clock::to_time_t(now);
    std::tm tm;
    ::localtime_r(&time_t_now, &tm);
    char buf[32];
    std::strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", &tm);
    return std::string(buf);
}

// Read requests and owners at the same instant. A waiter that has not polled
// since an unlock can no longer depend on the previous owner of that resource.
LockManager::WaitGraph LockManager::currentWaitGraphLocked() const {
    WaitGraph graph;
    for (const auto& [waiter, request] : waitRequests_) {
        const auto& registry = request.resource == WaitResource::Table ? locks_ :
                               request.resource == WaitResource::Row ? rowLocks_ : pageLocks_;
        const auto entry = registry.find(request.key);
        if (entry == registry.end()) continue;
        const auto& state = entry->second;
        for (const auto& holder : state.holders) {
            if (holder == waiter) continue;
            LockMode held = state.exclusive ? LockMode::Exclusive : LockMode::Shared;
            if (request.resource == WaitResource::Table) {
                const auto mode = state.holderModes.find(holder);
                if (mode != state.holderModes.end()) held = mode->second;
            }
            if (!isCompatible(request.mode, held, false)) graph[waiter].insert(holder);
        }
    }
    return graph;
}

bool LockManager::hasCycle(std::thread::id start) {
    std::scoped_lock guard(globalMutex_, rowMutex_, pageMutex_, waitMutex_);
    const auto graph = currentWaitGraphLocked();
    std::vector<std::thread::id> pending{start};
    std::set<std::thread::id> visited{start};
    while (!pending.empty()) {
        const auto node = pending.back();
        pending.pop_back();
        const auto edges = graph.find(node);
        if (edges == graph.end()) continue;
        for (const auto& holder : edges->second) {
            if (holder == start) {
                std::string description = "cycle: " + tidToString(node) + " -> " + tidToString(start);
                for (const auto& [waiter, owners] : graph) {
                    description += "; " + tidToString(waiter) + " waits for ";
                    bool first = true;
                    for (const auto& owner : owners) {
                        if (!first) description += ",";
                        description += tidToString(owner);
                        first = false;
                    }
                }
                std::lock_guard<std::mutex> logGuard(deadlockMutex_);
                deadlockLog_.push_back({nowIso8601(), std::move(description)});
                if (deadlockLog_.size() > 100) deadlockLog_.erase(deadlockLog_.begin());
                waitRequests_.erase(start);
                return true;
            }
            if (visited.insert(holder).second) pending.push_back(holder);
        }
    }
    return false;
}

// ========================================================================
// Lock acquisition with deadlock detection
// ========================================================================

// ========================================================================
// Lock compatibility
// ========================================================================

static bool isCompatible(LockManager::LockMode requested, LockManager::LockMode held, bool sameThread) {
    return sameThread || pg_table_lock::compatible(pgMode(requested), pgMode(held));
}

const char* LockManager::modeName(LockMode mode) {
    switch (mode) {
        case LockManager::LockMode::Shared: return "shared";
        case LockManager::LockMode::Exclusive: return "exclusive";
        case LockManager::LockMode::IntentShared: return "IS";
        case LockManager::LockMode::IntentExclusive: return "IX";
        case LockManager::LockMode::Metadata: return "MDL";
        case LockManager::LockMode::RowShare: return "RowShareLock";
        case LockManager::LockMode::ShareUpdateExclusive: return "ShareUpdateExclusiveLock";
        case LockManager::LockMode::SqlShare: return "ShareLock";
        case LockManager::LockMode::ShareRowExclusive: return "ShareRowExclusiveLock";
        case LockManager::LockMode::SqlExclusive: return "ExclusiveLock";
    }
    return "";
}

bool LockManager::parseModeName(const std::string& name, LockMode& mode) {
    for (const auto candidate : {LockMode::Shared, LockMode::Exclusive, LockMode::IntentShared,
            LockMode::IntentExclusive, LockMode::Metadata, LockMode::RowShare,
            LockMode::ShareUpdateExclusive, LockMode::SqlShare, LockMode::ShareRowExclusive,
            LockMode::SqlExclusive}) {
        if (name == modeName(candidate)) {
            mode = candidate;
            return true;
        }
    }
    return false;
}

bool LockManager::lockTable(const std::string& table, LockMode mode, bool noWait) {
    return acquireTable(table, mode, noWait, 0);
}

bool LockManager::lockDataTable(const std::string& table, LockMode mode, bool inTransaction) {
    return acquireTable(table, mode, false, 0, inTransaction);
}

bool LockManager::acquireTable(const std::string& table, LockMode mode, bool noWait,
                               uint64_t completingXid, bool retain) {
    auto& settings = threadSettings();
    settings.lastTableLockDeadlock = false;
    const std::thread::id self = std::this_thread::get_id();
    const auto checkInterrupt = [&]() {
        if (!settings.interruptHandler) return;
        try {
            settings.interruptHandler();
        } catch (...) {
            removeWaitEdges(self);
            throw;
        }
    };

    const auto addStatementDepth = [retain](LockState::TableDepth& depth) {
        ++depth.count;
        if (retain && !depth.retained) {
            ++depth.count;
            depth.retained = true;
        }
    };

    auto releasePhysical = [](LockState& state, LockMode held) {
        switch (held) {
            case LockMode::RowShare: case LockMode::ShareUpdateExclusive: case LockMode::SqlShare: case LockMode::ShareRowExclusive: case LockMode::SqlExclusive: case LockMode::Shared:
                state.mtx.unlock_shared();
                --state.sharedCount;
                break;
            case LockMode::Exclusive:
                state.mtx.unlock();
                state.exclusive = false;
                break;
            case LockMode::IntentShared:
                state.mtx.unlock_shared();
                --state.intentSharedCount;
                break;
            case LockMode::IntentExclusive:
                state.mtx.unlock_shared();
                --state.intentExclusiveCount;
                break;
            case LockMode::Metadata:
                state.mtx.unlock();
                state.metadata = false;
                break;
        }
    };

    auto acquirePhysical = [&](LockState& state) {
        switch (mode) {
            case LockMode::RowShare: case LockMode::ShareUpdateExclusive: case LockMode::SqlShare: case LockMode::ShareRowExclusive: case LockMode::SqlExclusive: case LockMode::Shared:
                state.mtx.lock_shared();
                ++state.sharedCount;
                break;
            case LockMode::Exclusive:
                state.mtx.lock();
                state.exclusive = true;
                break;
            case LockMode::IntentShared:
                state.mtx.lock_shared();
                ++state.intentSharedCount;
                break;
            case LockMode::IntentExclusive:
                state.mtx.lock_shared();
                ++state.intentExclusiveCount;
                break;
            case LockMode::Metadata:
                state.mtx.lock();
                state.metadata = true;
                break;
        }
        removeWaitEdges(self);
    };

    auto inspect = [&](LockState& state) {
        // Replace, rather than accumulate, this waiter's outgoing edges. This
        // matters when a lock is released and a different transaction takes
        // its place before the next polling pass.
        removeWaitEdges(self);
        bool compatible = true;
        for (const auto& holder : state.holders) {
            if (holder == self) continue;
            const auto it = state.holderModes.find(holder);
            const LockMode held = it == state.holderModes.end()
                ? LockMode::Shared : it->second;
            if (!isCompatible(mode, held, false)) {
                compatible = false;
                if (!noWait) recordWait(self, WaitResource::Table, resourceKey(table), mode);
                break;
            }
        }
        return compatible;
    };

    const auto waitStart = std::chrono::steady_clock::now();
    const auto deadlockCheckAt = waitStart +
        std::chrono::milliseconds(std::max(0, settings.deadlockTimeoutMs));
    while (true) {
        checkInterrupt();
        bool cycle = false;
        {
            std::lock_guard<std::mutex> guard(globalMutex_);
            auto& state = locks_[resourceKey(table)];

            auto selfMode = state.holderModes.find(self);
            if (selfMode != state.holderModes.end()) {
                mode = combinedMode(selfMode->second, mode);
                if (selfMode->second == mode) {
                    addStatementDepth(state.holderCounts.at(self));
                    removeWaitEdges(self);
                    return true;
                }
            }

            if (inspect(state)) {
                const auto processResult = tryAcquireProcessLock(
                    state, settings.resourceNamespace, "table", table, mode, false, completingXid);
                if (processResult == ProcessLockResult::Acquired) {
                    if (selfMode != state.holderModes.end()) {
                        // Keep the old lock and its depth until the stronger
                        // process lock is granted. Both modes are installed
                        // under the same local registry mutex.
                        releasePhysical(state, selfMode->second);
                        selfMode->second = mode;
                        if (retain) addStatementDepth(state.holderCounts.at(self));
                    } else {
                        state.holders.push_back(self);
                        state.holderModes.emplace(self, mode);
                        addStatementDepth(state.holderCounts[self]);
                    }
                    acquirePhysical(state);
                    return true;
                }
                if (processResult == ProcessLockResult::Error) {
                    removeWaitEdges(self);
                    if (state.holders.empty()) releaseProcessLock(state);
                    return false;
                }
            }
            if (noWait) {
                removeWaitEdges(self);
                return false;
            }
            cycle = std::chrono::steady_clock::now() >= deadlockCheckAt;
        }
        if (cycle && hasCycle(self)) {
            settings.lastTableLockDeadlock = true;
            removeWaitEdges(self);
            std::lock_guard<std::mutex> guard(globalMutex_);
            auto it = locks_.find(resourceKey(table));
            if (it != locks_.end() && it->second.holders.empty()) {
                releaseProcessLock(it->second);
            }
            return false;
        }

        if (settings.lockTimeoutMs > 0) {
            const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - waitStart).count();
            if (elapsed >= settings.lockTimeoutMs) {
                removeWaitEdges(self);
                std::lock_guard<std::mutex> guard(globalMutex_);
                auto it = locks_.find(resourceKey(table));
                if (it != locks_.end() && it->second.holders.empty()) {
                    releaseProcessLock(it->second);
                }
                return false;
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

bool LockManager::lastTableLockWasDeadlock() const {
    return threadSettings().lastTableLockDeadlock;
}

bool LockManager::lockShared(const std::string& table) {
    return lockTable(table, LockMode::Shared);
}

bool LockManager::lockExclusive(const std::string& table) {
    return lockTable(table, LockMode::Exclusive);
}

bool LockManager::lockExclusiveNoWait(const std::string& table) {
    const auto self = std::this_thread::get_id();
    std::lock_guard<std::mutex> guard(globalMutex_);
    auto& state = locks_[resourceKey(table)];
    if (!state.holders.empty() || !state.suspendedTransactions.empty()) return false;
    std::unique_lock<std::shared_mutex> token(state.mtx, std::try_to_lock);
    if (!token.owns_lock()) return false;
    try {
        if (tryAcquireProcessLock(state, table, LockMode::Exclusive) != ProcessLockResult::Acquired) {
            releaseProcessLock(state);
            return false;
        }
        state.holders.push_back(self);
        state.holderModes.emplace(self, LockMode::Exclusive);
        state.holderCounts.emplace(self, LockState::TableDepth{1,false});
    } catch (...) {
        state.holders.clear();
        state.holderModes.erase(self);
        state.holderCounts.erase(self);
        releaseProcessLock(state);
        throw;
    }
    state.exclusive = true;
    (void) token.release();
    return true;
}

bool LockManager::lockIntentShared(const std::string& table) {
    return lockTable(table, LockMode::IntentShared);
}

bool LockManager::lockIntentExclusive(const std::string& table) {
    return lockTable(table, LockMode::IntentExclusive);
}

bool LockManager::lockIntentExclusiveForPrepared(
    const std::string& table, uint64_t txnId) {
    if (txnId == 0) return false;
    bool suspendedHere = false;
    {
        std::lock_guard<std::mutex> guard(globalMutex_);
        const auto state = locks_.find(resourceKey(table));
        suspendedHere = state != locks_.end() && state->second.suspendedTransactions.count(txnId) != 0;
    }
    return acquireTable(table, LockMode::IntentExclusive, suspendedHere, txnId);
}

bool LockManager::lockMetadata(const std::string& table) {
    return lockTable(table, LockMode::Metadata);
}

// ========================================================================
// Unlock
// ========================================================================

void LockManager::unlock(const std::string& table) {
    std::thread::id self = std::this_thread::get_id();
    std::lock_guard<std::mutex> guard(globalMutex_);
    removeWaitEdges(self);
    auto it = locks_.find(resourceKey(table));
    if (it == locks_.end()) return;
    auto& state = it->second;
    auto countIt = state.holderCounts.find(self);
    auto modeIt = state.holderModes.find(self);
    if (countIt == state.holderCounts.end() || modeIt == state.holderModes.end()) return;
    if (countIt->second.count == 1 && countIt->second.retained) return;
    if (countIt->second.count > 1) {
        --countIt->second.count;
        return;
    }
    const LockMode mode = modeIt->second;
    switch (mode) {
        case LockMode::RowShare: case LockMode::ShareUpdateExclusive: case LockMode::SqlShare: case LockMode::ShareRowExclusive: case LockMode::SqlExclusive: case LockMode::Shared:
            state.mtx.unlock_shared();
            --state.sharedCount;
            break;
        case LockMode::Exclusive:
            state.mtx.unlock();
            state.exclusive = false;
            break;
        case LockMode::IntentShared:
            state.mtx.unlock_shared();
            state.intentSharedCount--;
            break;
        case LockMode::IntentExclusive:
            state.mtx.unlock_shared();
            state.intentExclusiveCount--;
            break;
        case LockMode::Metadata:
            state.mtx.unlock();
            state.metadata = false;
            break;
    }
    state.holders.erase(std::remove(state.holders.begin(), state.holders.end(), self),
                        state.holders.end());
    state.holderModes.erase(modeIt);
    state.holderCounts.erase(countIt);
    releaseUnusedTableModes(state);
}

void LockManager::unlockAll() {
    std::thread::id self = std::this_thread::get_id();
    {
        std::lock_guard<std::mutex> guard(globalMutex_);
        removeWaitEdges(self);
        for (auto& kv : locks_) {
            auto& state = kv.second;
            auto modeIt = state.holderModes.find(self);
            if (modeIt != state.holderModes.end()) {
                switch (modeIt->second) {
                    case LockMode::RowShare: case LockMode::ShareUpdateExclusive: case LockMode::SqlShare: case LockMode::ShareRowExclusive: case LockMode::SqlExclusive: case LockMode::Shared:
                        state.mtx.unlock_shared();
                        state.sharedCount--;
                        break;
                    case LockMode::Exclusive:
                        state.mtx.unlock();
                        state.exclusive = false;
                        break;
                    case LockMode::IntentShared:
                        state.mtx.unlock_shared();
                        state.intentSharedCount--;
                        break;
                    case LockMode::IntentExclusive:
                        state.mtx.unlock_shared();
                        state.intentExclusiveCount--;
                        break;
                    case LockMode::Metadata:
                        state.mtx.unlock();
                        state.metadata = false;
                        break;
                }
                state.holderModes.erase(modeIt);
                state.holderCounts.erase(self);
                state.holders.erase(std::remove(state.holders.begin(), state.holders.end(), self),
                                    state.holders.end());
                releaseUnusedTableModes(state);
            }
        }
    }
    // Also release all row locks held by this thread
    {
        std::lock_guard<std::mutex> guard(rowMutex_);
        for (auto it = rowLocks_.begin(); it != rowLocks_.end(); ) {
            auto& state = it->second;
            auto hit = std::find(state.holders.begin(), state.holders.end(), self);
            if (hit == state.holders.end()) {
                ++it;
                continue;
            }
            state.holders.erase(hit);
            if (state.exclusive) {
                state.mtx.unlock();
                state.exclusive = false;
            } else {
                state.mtx.unlock_shared();
                --state.sharedCount;
            }
            if (state.holders.empty()) releaseProcessLock(state);
            if (state.sharedCount == 0 && !state.exclusive &&
                state.holders.empty() && state.suspendedTransactions.empty()) {
                it = rowLocks_.erase(it);
            } else {
                ++it;
            }
        }
    }
    // Also release all page locks held by this thread
    {
        std::lock_guard<std::mutex> guard(pageMutex_);
        for (auto it = pageLocks_.begin(); it != pageLocks_.end(); ) {
            auto& state = it->second;
            auto hit = std::find(state.holders.begin(), state.holders.end(), self);
            if (hit == state.holders.end()) {
                ++it;
                continue;
            }
            state.holders.erase(hit);
            if (state.exclusive) {
                state.mtx.unlock();
                state.exclusive = false;
            } else {
                state.mtx.unlock_shared();
                --state.sharedCount;
            }
            if (state.holders.empty()) releaseProcessLock(state);
            if (state.sharedCount == 0 && !state.exclusive &&
                state.holders.empty() && state.suspendedTransactions.empty()) {
                it = pageLocks_.erase(it);
            } else {
                ++it;
            }
        }
    }
    // Gap locks are part of the transaction's lock set as well. Keep this
    // idempotent for callers that explicitly invoke unlockAllGaps afterward.
    unlockAllGaps();
}

// ========================================================================
// Helpers
// ========================================================================

std::vector<std::string> LockManager::lockedTables() const {
    std::vector<std::string> result;
    std::lock_guard<std::mutex> guard(const_cast<std::mutex&>(globalMutex_));
    for (const auto& kv : locks_) {
        const auto& state = kv.second;
        if (state.exclusive || state.sharedCount > 0 ||
            state.intentSharedCount > 0 || state.intentExclusiveCount > 0 ||
            state.metadata) {
            result.push_back(kv.first);
        }
    }
    return result;
}

// ========================================================================
// Row-level locking
// ========================================================================

bool LockManager::rowLockShared(const std::string& table, int64_t rid) {
    return acquireRowLock(table, rid, LockMode::Shared, false);
}

bool LockManager::rowLockExclusive(const std::string& table, int64_t rid) {
    return acquireRowLock(table, rid, LockMode::Exclusive, false);
}

bool LockManager::rowLockSharedNoWait(const std::string& table, int64_t rid) {
    return acquireRowLock(table, rid, LockMode::Shared, true);
}

bool LockManager::rowLockExclusiveNoWait(const std::string& table, int64_t rid) {
    return acquireRowLock(table, rid, LockMode::Exclusive, true);
}

bool LockManager::lastRowLockWasDeadlock() const {
    return threadSettings().lastRowLockDeadlock;
}

bool LockManager::acquireRowLock(const std::string& table, int64_t rid, LockMode mode, bool noWait) {
    return acquireSimpleLock(SimpleLockResource::Row, threadSettings().resourceNamespace,
                             rowResourceKey(table, rid), mode, noWait);
}

bool LockManager::acquireSimpleLock(SimpleLockResource resource, const std::string& dbname,
                                    const std::string& key, LockMode mode, bool noWait,
                                    bool* newlyAcquired) {
    auto& settings = threadSettings();
    const bool page = resource == SimpleLockResource::Page;
    auto& registry = page ? pageLocks_ : rowLocks_;
    auto& mutex = page ? pageMutex_ : rowMutex_;
    const std::string kind = page ? "page" : "row";
    if (!page) settings.lastRowLockDeadlock = false;
    if (newlyAcquired) *newlyAcquired = false;
    const auto self = std::this_thread::get_id();
    const bool shared = mode == LockMode::Shared;
    const auto started = std::chrono::steady_clock::now();
    // Register the wait immediately so other sessions can see the cycle,
    // but let this session's timer decide when it may choose a victim.
    // Internal page locks retain their immediate cycle check.
    const auto deadlockDelay = std::chrono::milliseconds(page ? 0 : settings.deadlockTimeoutMs);
    const auto lockDelay = std::chrono::milliseconds(settings.lockTimeoutMs);

    for (;;) {
        if ((!noWait || page) && settings.interruptHandler) {
            try {
                settings.interruptHandler();
            } catch (...) {
                removeWaitEdges(self);
                throw;
            }
        }

        bool waitingOnHolder = false;
        {
            // All transitions happen under the registry mutex. A polling
            // waiter holds no reference or physical token outside it.
            std::lock_guard<std::mutex> guard(mutex);
            auto entry = registry.try_emplace(key).first;
            auto& state = entry->second;
            removeWaitEdges(self);
            // Page placement probes must take a fresh token. Existing
            // ownership is handled through the blocking page API.
            if (page && noWait && !state.holders.empty()) return false;
            const bool ownsLock = std::find(state.holders.begin(), state.holders.end(), self) !=
                state.holders.end();
            if (ownsLock && (shared || state.exclusive)) return true;

            const bool compatible = shared ? !state.exclusive :
                !state.exclusive && (state.holders.empty() || (ownsLock && state.holders.size() == 1));
            auto result = ProcessLockResult::Busy;
            if (compatible) {
                result = tryAcquireProcessLock(state, dbname, kind, key, mode);
                if (result == ProcessLockResult::Acquired) {
                    if (ownsLock) {
                        state.mtx.unlock_shared();
                        --state.sharedCount;
                    } else {
                        state.holders.push_back(self);
                    }
                    if (shared) {
                        state.mtx.lock_shared();
                        ++state.sharedCount;
                    } else {
                        state.mtx.lock();
                        state.exclusive = true;
                    }
                    if (newlyAcquired) *newlyAcquired = true;
                    return true;
                }
            }

            // Retain the shared token until both the process and local
            // promotions succeed. Competing local upgrades can now form a
            // detectable wait cycle rather than dropping each other's locks.
            if (!compatible && !noWait) {
                waitingOnHolder = true;
                recordWait(self, page ? WaitResource::Page : WaitResource::Row, key, mode);
            }
            if (state.holders.empty() && state.suspendedTransactions.empty()) {
                releaseProcessLock(state);
                registry.erase(entry);
            }
            if (noWait || result == ProcessLockResult::Error) return false;
        }

        const auto elapsed = std::chrono::steady_clock::now() - started;
        const bool timedOut = settings.lockTimeoutMs > 0 && elapsed >= lockDelay;
        // Both timers can expire between polls. Respect the earlier one.
        if (waitingOnHolder && elapsed >= deadlockDelay &&
            (!timedOut || deadlockDelay <= lockDelay) && hasCycle(self)) {
            if (!page) settings.lastRowLockDeadlock = true;
            return false;
        }
        if (timedOut) {
            removeWaitEdges(self);
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

LockManager::RowLockCheckpoint LockManager::captureRowLock(const std::string& table, int64_t rid) const {
    RowLockCheckpoint checkpoint;
    checkpoint.resource_ = rowResourceKey(table, rid);
    const auto self = std::this_thread::get_id();
    std::lock_guard<std::mutex> guard(const_cast<std::mutex&>(rowMutex_));
    const auto current = rowLocks_.find(checkpoint.resource_);
    if (current != rowLocks_.end() &&
        std::find(current->second.holders.begin(), current->second.holders.end(), self) != current->second.holders.end()) {
        checkpoint.mode_ = current->second.exclusive ? LockMode::Exclusive : LockMode::Shared;
    }
    return checkpoint;
}

bool LockManager::restoreRowLock(const RowLockCheckpoint& checkpoint) {
    if (checkpoint.resource_.empty()) return false;
    if (!checkpoint.mode_) {
        unlockRowResource(checkpoint.resource_);
        return true;
    }
    const auto self = std::this_thread::get_id();
    std::lock_guard<std::mutex> guard(rowMutex_);
    removeWaitEdges(self);
    const auto current = rowLocks_.find(checkpoint.resource_);
    if (current == rowLocks_.end()) return false;
    auto& state = current->second;
    if (std::find(state.holders.begin(), state.holders.end(), self) == state.holders.end()) return false;
    return restoreSimpleLockMode(state, *checkpoint.mode_);
}

void LockManager::rowUnlock(const std::string& table, int64_t rid) {
    unlockRowResource(rowResourceKey(table, rid));
}

void LockManager::unlockRowResource(const std::string& key) {
    const auto self = std::this_thread::get_id();
    std::lock_guard<std::mutex> guard(rowMutex_);
    removeWaitEdges(self);
    auto it = rowLocks_.find(key);
    if (it == rowLocks_.end()) return;
    auto& state = it->second;
    auto hit = std::find(state.holders.begin(), state.holders.end(), self);
    if (hit == state.holders.end()) return;
    state.holders.erase(hit);
    if (state.exclusive) {
        state.mtx.unlock();
        state.exclusive = false;
    } else {
        state.mtx.unlock_shared();
        --state.sharedCount;
    }
    if (state.holders.empty()) releaseProcessLock(state);
    // Clean up empty lock state
    if (state.sharedCount == 0 && !state.exclusive && state.holders.empty() &&
        state.suspendedTransactions.empty()) {
        rowLocks_.erase(it);
    }
}

void LockManager::rowUnlockAll(const std::string& table) {
    std::thread::id self = std::this_thread::get_id();
    std::lock_guard<std::mutex> guard(rowMutex_);
    removeWaitEdges(self);
    std::string prefix = resourceKey(table + ":");
    for (auto it = rowLocks_.begin(); it != rowLocks_.end(); ) {
        if (it->first.find(prefix) != 0) { ++it; continue; }
        auto& state = it->second;
        auto hit = std::find(state.holders.begin(), state.holders.end(), self);
        if (hit == state.holders.end()) { ++it; continue; }
        state.holders.erase(hit);
        if (state.exclusive) {
            state.mtx.unlock();
            state.exclusive = false;
        } else {
            state.mtx.unlock_shared();
            --state.sharedCount;
        }
        if (state.holders.empty()) releaseProcessLock(state);
        if (state.sharedCount == 0 && !state.exclusive && state.holders.empty() &&
            state.suspendedTransactions.empty()) {
            it = rowLocks_.erase(it);
        } else {
            ++it;
        }
    }
}

std::vector<int64_t> LockManager::lockedRows(const std::string& table) const {
    std::vector<int64_t> result;
    std::string prefix = resourceKey(table + ":");
    std::lock_guard<std::mutex> guard(const_cast<std::mutex&>(rowMutex_));
    for (const auto& kv : rowLocks_) {
        if (kv.first.find(prefix) != 0) continue;
        if (kv.second.exclusive || kv.second.sharedCount > 0) {
            // Extract rid from key
            size_t pos = kv.first.find(':');
            if (pos != std::string::npos) {
                try { result.push_back(std::stoll(kv.first.substr(pos + 1))); } catch (...) {}
            }
        }
    }
    return result;
}

// ========================================================================
// Gap locking
// ========================================================================

bool LockManager::lockGap(const std::string& table, const std::string& leftKey, const std::string& rightKey) {
    std::thread::id self = std::this_thread::get_id();
    std::lock_guard<std::mutex> guard(gapMutex_);
    const std::string key = resourceKey(table);
    if (!tryAcquireGapProcessLock(table)) return false;
    gapLocks_[key].push_back({leftKey, rightKey, self});
    return true;
}

bool LockManager::isGapLocked(const std::string& table, const std::string& key) const {
    std::lock_guard<std::mutex> guard(const_cast<std::mutex&>(gapMutex_));
    if (isGapProcessLocked(table)) return true;
    auto it = gapLocks_.find(resourceKey(table));
    if (it == gapLocks_.end()) return false;
    std::thread::id self = std::this_thread::get_id();
    for (const auto& gl : it->second) {
        if (gl.holder == self) continue; // skip own gap locks
        if (key > gl.leftKey && key < gl.rightKey) return true;
    }
    return false;
}

void LockManager::unlockGaps(const std::string& table) {
    std::thread::id self = std::this_thread::get_id();
    std::lock_guard<std::mutex> guard(gapMutex_);
    auto it = gapLocks_.find(resourceKey(table));
    if (it == gapLocks_.end()) return;
    auto& vec = it->second;
    vec.erase(std::remove_if(vec.begin(), vec.end(),
        [&self](const GapLock& gl) { return gl.holder == self; }), vec.end());
    if (vec.empty()) {
        releaseGapProcessLock(it->first);
        gapLocks_.erase(it);
    }
}

void LockManager::unlockAllGaps() {
    std::thread::id self = std::this_thread::get_id();
    std::lock_guard<std::mutex> guard(gapMutex_);
    for (auto it = gapLocks_.begin(); it != gapLocks_.end(); ) {
        auto& vec = it->second;
        vec.erase(std::remove_if(vec.begin(), vec.end(),
            [&self](const GapLock& gl) { return gl.holder == self; }), vec.end());
        if (vec.empty()) {
            releaseGapProcessLock(it->first);
            it = gapLocks_.erase(it);
        } else {
            ++it;
        }
    }
}

// ========================================================================
// Monitoring
// ========================================================================

void LockManager::logDeadlock(const std::string& description) {
    std::lock_guard<std::mutex> guard(deadlockMutex_);
    deadlockLog_.push_back({nowIso8601(), description});
    if (deadlockLog_.size() > 100) deadlockLog_.erase(deadlockLog_.begin());
}

std::vector<LockManager::DeadlockEntry> LockManager::getDeadlockLog() const {
    std::lock_guard<std::mutex> guard(deadlockMutex_);
    return deadlockLog_;
}

void LockManager::clearDeadlockLog() {
    std::lock_guard<std::mutex> guard(deadlockMutex_);
    deadlockLog_.clear();
}

std::vector<LockManager::LockWaitInfo> LockManager::getLockWaits() const {
    std::vector<LockWaitInfo> result;
    std::scoped_lock guard(globalMutex_, rowMutex_, pageMutex_, waitMutex_);
    for (const auto& kv : currentWaitGraphLocked()) {
        LockWaitInfo info;
        info.waiterTid = tidToString(kv.first);
        for (const auto& h : kv.second) {
            info.holderTids.push_back(tidToString(h));
        }
        result.push_back(info);
    }
    return result;
}

std::vector<LockManager::LockHoldInfo> LockManager::getLockHolds() const {
    std::vector<LockHoldInfo> result;
    {
        std::lock_guard<std::mutex> guard(globalMutex_);
        for (const auto& kv : locks_) {
            const auto& state = kv.second;
            for (const auto& holder : state.holders) {
                auto modeIt = state.holderModes.find(holder);
                std::string modeStr = modeName(
                    (modeIt != state.holderModes.end()) ? modeIt->second : LockMode::Shared);
                result.push_back({kv.first, tidToString(holder), modeStr});
            }
        }
    }
    {
        std::lock_guard<std::mutex> guard(rowMutex_);
        for (const auto& kv : rowLocks_) {
            const auto& state = kv.second;
            std::string modeStr = state.exclusive ? "exclusive" : "shared";
            for (const auto& holder : state.holders) {
                result.push_back({kv.first, tidToString(holder), modeStr});
            }
        }
    }
    {
        std::lock_guard<std::mutex> guard(pageMutex_);
        for (const auto& kv : pageLocks_) {
            const auto& state = kv.second;
            std::string modeStr = state.exclusive ? "exclusive" : "shared";
            for (const auto& holder : state.holders) {
                result.push_back({kv.first, tidToString(holder), modeStr});
            }
        }
    }
    return result;
}

bool LockManager::getPreparedLockInfos(
    std::vector<PreparedLockInfo>& result) const {
    result.clear();
    const std::thread::id self = std::this_thread::get_id();
    const auto& settings = threadSettings();
    if (settings.resourceNamespace.empty()) return false;

    const auto stripNamespace = [&](const std::string& key, std::string& resource) {
        const std::string prefix = settings.resourceNamespace + '\x1f';
        if (key.rfind(prefix, 0) != 0) return false;
        resource = key.substr(prefix.size());
        return !resource.empty();
    };

    {
        std::lock_guard<std::mutex> guard(const_cast<std::mutex&>(globalMutex_));
        for (const auto& [key, state] : locks_) {
            if (!state.holderModes.count(self)) continue;
            const std::string resource = state.processLockResource.empty()
                ? key : state.processLockResource;
            if (resource.empty()) return false;
            result.push_back({PreparedLockInfo::Kind::Table, settings.resourceNamespace,
                              resource, 0, 0, {}, {}, state.holderModes.at(self)});
        }
    }
    {
        std::lock_guard<std::mutex> guard(const_cast<std::mutex&>(rowMutex_));
        for (const auto& [key, state] : rowLocks_) {
            if (std::find(state.holders.begin(), state.holders.end(), self) == state.holders.end()) {
                continue;
            }
            std::string resource;
            if (!stripNamespace(state.processLockResource.empty() ? key : state.processLockResource,
                                resource)) return false;
            const size_t separator = resource.rfind(':');
            if (separator == std::string::npos || separator == 0 || separator + 1 == resource.size()) {
                return false;
            }
            int64_t rid = 0;
            try {
                size_t consumed = 0;
                rid = std::stoll(resource.substr(separator + 1), &consumed);
                if (consumed != resource.size() - separator - 1) return false;
            } catch (...) { return false; }
            result.push_back({PreparedLockInfo::Kind::Row, settings.resourceNamespace,
                              resource.substr(0, separator), rid, 0, {}, {},
                              state.exclusive ? LockMode::Exclusive : LockMode::Shared});
        }
    }
    {
        std::lock_guard<std::mutex> guard(const_cast<std::mutex&>(pageMutex_));
        const std::string prefix = "page:" + settings.resourceNamespace + ":";
        for (const auto& [key, state] : pageLocks_) {
            if (std::find(state.holders.begin(), state.holders.end(), self) == state.holders.end()) {
                continue;
            }
            const std::string resource = state.processLockResource.empty()
                ? key : state.processLockResource;
            if (resource.rfind(prefix, 0) != 0) return false;
            const size_t separator = resource.rfind(':');
            if (separator == std::string::npos || separator <= prefix.size() ||
                separator + 1 == resource.size()) return false;
            uint32_t pageId = 0;
            try {
                size_t consumed = 0;
                const auto parsed = std::stoull(resource.substr(separator + 1), &consumed);
                if (consumed != resource.size() - separator - 1 || parsed > UINT32_MAX) return false;
                pageId = static_cast<uint32_t>(parsed);
            } catch (...) { return false; }
            result.push_back({PreparedLockInfo::Kind::Page, settings.resourceNamespace,
                              resource.substr(prefix.size(), separator - prefix.size()), 0,
                              pageId, {}, {}, state.exclusive ? LockMode::Exclusive : LockMode::Shared});
        }
    }
    {
        std::lock_guard<std::mutex> guard(const_cast<std::mutex&>(gapMutex_));
        const std::string prefix = settings.resourceNamespace + '\x1f';
        for (const auto& [key, gaps] : gapLocks_) {
            for (const auto& gap : gaps) {
                if (gap.holder != self) continue;
                if (key.rfind(prefix, 0) != 0) return false;
                result.push_back({PreparedLockInfo::Kind::Gap, settings.resourceNamespace,
                                  key.substr(prefix.size()), 0, 0, gap.leftKey, gap.rightKey,
                                  LockMode::Exclusive});
            }
        }
    }
    return true;
}

LockManager::LockCheckpoint LockManager::captureCheckpoint() const {
    const std::thread::id self = std::this_thread::get_id();
    LockCheckpoint checkpoint;
    {
        std::lock_guard<std::mutex> guard(const_cast<std::mutex&>(globalMutex_));
        for (const auto& [key, state] : locks_) {
            const auto it = state.holderCounts.find(self);
            const auto mode = state.holderModes.find(self);
            if (it != state.holderCounts.end() && mode != state.holderModes.end()) {
                checkpoint.tableCounts[key] = it->second.count;
                if (it->second.retained) checkpoint.retainedTables.insert(key);
                checkpoint.tableModes[key] = mode->second;
            }
        }
    }
    {
        std::lock_guard<std::mutex> guard(const_cast<std::mutex&>(rowMutex_));
        for (const auto& [key, state] : rowLocks_) {
            if (std::find(state.holders.begin(), state.holders.end(), self) != state.holders.end()) {
                checkpoint.rowLocks.insert(key);
                checkpoint.rowModes[key] = state.exclusive ? LockMode::Exclusive : LockMode::Shared;
            }
        }
    }
    {
        std::lock_guard<std::mutex> guard(const_cast<std::mutex&>(pageMutex_));
        for (const auto& [key, state] : pageLocks_) {
            if (std::find(state.holders.begin(), state.holders.end(), self) != state.holders.end()) {
                checkpoint.pageLocks.insert(key);
                checkpoint.pageModes[key] = state.exclusive ? LockMode::Exclusive : LockMode::Shared;
            }
        }
    }
    {
        std::lock_guard<std::mutex> guard(const_cast<std::mutex&>(gapMutex_));
        for (const auto& [key, gaps] : gapLocks_) {
            size_t count = 0;
            for (const auto& gap : gaps) if (gap.holder == self) ++count;
            if (count > 0) checkpoint.gapCounts[key] = count;
        }
    }
    return checkpoint;
}

bool LockManager::restoreSimpleLockMode(LockState& state, LockMode target) {
    const bool exclusive = target == LockMode::Exclusive;
    if (state.exclusive == exclusive) return true;
    if (exclusive && state.holders.size() != 1) return false;
    const auto processResult = tryAcquireProcessLock(state, state.processLockNamespace,
        state.processLockKind, state.processLockResource, target);
    if (processResult != ProcessLockResult::Acquired) return false;
    if (exclusive) {
        state.mtx.unlock_shared();
        --state.sharedCount;
        state.mtx.lock();
    } else {
        state.mtx.unlock();
        state.mtx.lock_shared();
        ++state.sharedCount;
    }
    state.exclusive = exclusive;
    return true;
}

void LockManager::rollbackToCheckpoint(const LockCheckpoint& checkpoint) {
    const std::thread::id self = std::this_thread::get_id();
    removeWaitEdges(self);

    {
        std::lock_guard<std::mutex> guard(globalMutex_);
        for (auto& [key, state] : locks_) {
            const auto holder = state.holderCounts.find(self);
            if (holder == state.holderCounts.end()) continue;
            const auto saved = checkpoint.tableCounts.find(key);
            const size_t target = saved == checkpoint.tableCounts.end() ? 0 : saved->second;
            const auto modeIt = state.holderModes.find(self);
            if (modeIt == state.holderModes.end()) continue;
            const auto savedMode = checkpoint.tableModes.find(key);
            const LockMode targetMode = savedMode == checkpoint.tableModes.end()
                ? modeIt->second : savedMode->second;
            const bool retained = checkpoint.retainedTables.count(key) != 0;
            if (holder->second.count <= target && holder->second.retained == retained &&
                modeIt->second == targetMode) continue;
            if (target == 0) {
                switch (modeIt->second) {
                    case LockMode::RowShare: case LockMode::ShareUpdateExclusive: case LockMode::SqlShare: case LockMode::ShareRowExclusive: case LockMode::SqlExclusive: case LockMode::Shared:
                        state.mtx.unlock_shared();
                        --state.sharedCount;
                        break;
                    case LockMode::Exclusive:
                        state.mtx.unlock();
                        state.exclusive = false;
                        break;
                    case LockMode::IntentShared:
                        state.mtx.unlock_shared();
                        --state.intentSharedCount;
                        break;
                    case LockMode::IntentExclusive:
                        state.mtx.unlock_shared();
                        --state.intentExclusiveCount;
                        break;
                    case LockMode::Metadata:
                        state.mtx.unlock();
                        state.metadata = false;
                        break;
                }
                state.holders.erase(std::remove(state.holders.begin(), state.holders.end(), self),
                                    state.holders.end());
                state.holderModes.erase(self);
                state.holderCounts.erase(self);
                releaseUnusedTableModes(state);
            } else {
                // If a later operation upgraded the logical mode, restore the
                // savepoint's mode before retaining its original depth.
                if (modeIt->second != targetMode) {
                    if (!lockModeUsesSharedPhysicalToken(targetMode) && state.holders.size() != 1)
                        continue;
                    const auto processResult = tryAcquireProcessLock(
                        state, state.processLockNamespace, state.processLockKind,
                        state.processLockResource, targetMode);
                    if (processResult != ProcessLockResult::Acquired) continue;
                    const LockMode currentMode = modeIt->second;
                    switch (currentMode) {
                        case LockMode::RowShare: case LockMode::ShareUpdateExclusive: case LockMode::SqlShare: case LockMode::ShareRowExclusive: case LockMode::SqlExclusive: case LockMode::Shared: state.mtx.unlock_shared(); --state.sharedCount; break;
                        case LockMode::Exclusive: state.mtx.unlock(); state.exclusive = false; break;
                        case LockMode::IntentShared: state.mtx.unlock_shared(); --state.intentSharedCount; break;
                        case LockMode::IntentExclusive: state.mtx.unlock_shared(); --state.intentExclusiveCount; break;
                        case LockMode::Metadata: state.mtx.unlock(); state.metadata = false; break;
                    }
                    switch (targetMode) {
                        case LockMode::RowShare: case LockMode::ShareUpdateExclusive: case LockMode::SqlShare: case LockMode::ShareRowExclusive: case LockMode::SqlExclusive: case LockMode::Shared: state.mtx.lock_shared(); ++state.sharedCount; break;
                        case LockMode::Exclusive: state.mtx.lock(); state.exclusive = true; break;
                        case LockMode::IntentShared: state.mtx.lock_shared(); ++state.intentSharedCount; break;
                        case LockMode::IntentExclusive: state.mtx.lock_shared(); ++state.intentExclusiveCount; break;
                        case LockMode::Metadata: state.mtx.lock(); state.metadata = true; break;
                    }
                    modeIt->second = targetMode;
                }
                holder->second = LockState::TableDepth{target, retained};
            }
        }
    }

    {
        std::lock_guard<std::mutex> guard(rowMutex_);
        for (auto it = rowLocks_.begin(); it != rowLocks_.end(); ) {
            auto& state = it->second;
            const auto hit = std::find(state.holders.begin(), state.holders.end(), self);
            const auto saved = checkpoint.rowLocks.find(it->first);
            if (hit == state.holders.end()) {
                ++it;
                continue;
            }
            if (saved != checkpoint.rowLocks.end()) {
                (void)restoreSimpleLockMode(state, checkpoint.rowModes.at(it->first));
                ++it;
                continue;
            }
            state.holders.erase(hit);
            if (state.exclusive) {
                state.mtx.unlock();
                state.exclusive = false;
            } else {
                state.mtx.unlock_shared();
                --state.sharedCount;
            }
            if (state.holders.empty()) releaseProcessLock(state);
            if (state.sharedCount == 0 && !state.exclusive && state.holders.empty() &&
                state.suspendedTransactions.empty()) it = rowLocks_.erase(it);
            else ++it;
        }
    }

    {
        std::lock_guard<std::mutex> guard(pageMutex_);
        for (auto it = pageLocks_.begin(); it != pageLocks_.end(); ) {
            auto& state = it->second;
            const auto hit = std::find(state.holders.begin(), state.holders.end(), self);
            const auto saved = checkpoint.pageLocks.find(it->first);
            if (hit == state.holders.end()) {
                ++it;
                continue;
            }
            if (saved != checkpoint.pageLocks.end()) {
                (void)restoreSimpleLockMode(state, checkpoint.pageModes.at(it->first));
                ++it;
                continue;
            }
            state.holders.erase(hit);
            if (state.exclusive) {
                state.mtx.unlock();
                state.exclusive = false;
            } else {
                state.mtx.unlock_shared();
                --state.sharedCount;
            }
            if (state.holders.empty()) releaseProcessLock(state);
            if (state.sharedCount == 0 && !state.exclusive && state.holders.empty() &&
                state.suspendedTransactions.empty()) it = pageLocks_.erase(it);
            else ++it;
        }
    }

    {
        std::lock_guard<std::mutex> guard(gapMutex_);
        for (auto it = gapLocks_.begin(); it != gapLocks_.end(); ) {
            const size_t target = checkpoint.gapCounts.count(it->first)
                ? checkpoint.gapCounts.at(it->first) : 0;
            size_t kept = 0;
            auto& gaps = it->second;
            gaps.erase(std::remove_if(gaps.begin(), gaps.end(),
                [&self, target, &kept](const GapLock& gap) {
                    if (gap.holder != self) return false;
                    if (kept < target) {
                        ++kept;
                        return false;
                    }
                    return true;
                }), gaps.end());
            if (gaps.empty()) {
                releaseGapProcessLock(it->first);
                it = gapLocks_.erase(it);
            } else {
                ++it;
            }
        }
    }
}

// ========================================================================
// Page-level locking
// ========================================================================

static std::string makePageKey(const std::string& dbname, const std::string& table, uint32_t pageId) {
    return "page:" + dbname + ":" + table + ":" + std::to_string(pageId);
}

bool LockManager::pageLockShared(const std::string& dbname, const std::string& table,
                                 uint32_t pageId, bool* newlyAcquired) const {
    return const_cast<LockManager*>(this)->acquireSimpleLock(SimpleLockResource::Page,
        dbname, makePageKey(dbname, table, pageId), LockMode::Shared, false, newlyAcquired);
}

bool LockManager::pageLockExclusive(const std::string& dbname, const std::string& table,
                                    uint32_t pageId) const {
    return const_cast<LockManager*>(this)->acquireSimpleLock(SimpleLockResource::Page,
        dbname, makePageKey(dbname, table, pageId), LockMode::Exclusive, false);
}

bool LockManager::pageLockExclusiveNoWait(const std::string& dbname, const std::string& table,
                                          uint32_t pageId) const {
    return const_cast<LockManager*>(this)->acquireSimpleLock(SimpleLockResource::Page,
        dbname, makePageKey(dbname, table, pageId), LockMode::Exclusive, true);
}

void LockManager::pageUnlock(const std::string& dbname, const std::string& table, uint32_t pageId) const {
    std::thread::id self = std::this_thread::get_id();
    std::string key = makePageKey(dbname, table, pageId);
    std::lock_guard<std::mutex> guard(pageMutex_);
    const_cast<LockManager*>(this)->removeWaitEdges(self);
    auto it = pageLocks_.find(key);
    if (it == pageLocks_.end()) return;
    auto& state = const_cast<LockState&>(it->second);
    auto hit = std::find(state.holders.begin(), state.holders.end(), self);
    if (hit == state.holders.end()) return;
    state.holders.erase(hit);
    if (state.exclusive) {
        state.mtx.unlock();
        state.exclusive = false;
    } else {
        state.mtx.unlock_shared();
        --state.sharedCount;
    }
    if (state.holders.empty()) const_cast<LockManager*>(this)->releaseProcessLock(state);
    if (state.sharedCount == 0 && !state.exclusive && state.holders.empty() &&
        state.suspendedTransactions.empty()) {
        pageLocks_.erase(it);
    }
}

void LockManager::pageUnlockAll(const std::string& dbname, const std::string& table) const {
    std::thread::id self = std::this_thread::get_id();
    std::lock_guard<std::mutex> guard(pageMutex_);
    const_cast<LockManager*>(this)->removeWaitEdges(self);
    std::string prefix = "page:" + dbname + ":" + table + ":";
    for (auto it = pageLocks_.begin(); it != pageLocks_.end(); ) {
        if (it->first.find(prefix) != 0) { ++it; continue; }
        auto& state = const_cast<LockState&>(it->second);
        auto hit = std::find(state.holders.begin(), state.holders.end(), self);
        if (hit == state.holders.end()) { ++it; continue; }
        state.holders.erase(hit);
        if (state.exclusive) {
            state.mtx.unlock();
            state.exclusive = false;
        } else {
            state.mtx.unlock_shared();
            --state.sharedCount;
        }
        if (state.holders.empty()) const_cast<LockManager*>(this)->releaseProcessLock(state);
        if (state.sharedCount == 0 && !state.exclusive && state.holders.empty() &&
            state.suspendedTransactions.empty()) {
            it = pageLocks_.erase(it);
        } else {
            ++it;
        }
    }
}

void LockManager::pageUnlockAll() const {
    std::thread::id self = std::this_thread::get_id();
    std::lock_guard<std::mutex> guard(pageMutex_);
    const_cast<LockManager*>(this)->removeWaitEdges(self);
    for (auto it = pageLocks_.begin(); it != pageLocks_.end(); ) {
        auto& state = const_cast<LockState&>(it->second);
        auto hit = std::find(state.holders.begin(), state.holders.end(), self);
        if (hit == state.holders.end()) { ++it; continue; }
        state.holders.erase(hit);
        if (state.exclusive) {
            state.mtx.unlock();
            state.exclusive = false;
        } else {
            state.mtx.unlock_shared();
            --state.sharedCount;
        }
        if (state.holders.empty()) const_cast<LockManager*>(this)->releaseProcessLock(state);
        if (state.sharedCount == 0 && !state.exclusive && state.holders.empty() &&
            state.suspendedTransactions.empty()) {
            it = pageLocks_.erase(it);
        } else {
            ++it;
        }
    }
}

} // namespace dbms
