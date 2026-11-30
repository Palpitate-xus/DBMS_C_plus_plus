#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace dbms {

// Table-level lock manager with shared (read) / exclusive (write) / intention locks
// metadata locks, and deadlock detection via wait-for graph.
class LockManager {
public:
    enum class LockMode { Shared, Exclusive, IntentShared, IntentExclusive, Metadata,
                          RowShare, ShareUpdateExclusive, SqlShare, ShareRowExclusive, SqlExclusive };

    static const char* modeName(LockMode mode);
    static bool parseModeName(const std::string& name, LockMode& mode);

    ~LockManager();

    // StorageEngine backends in one process coordinate through one registry.
    // Standalone instances remain available for isolated low-level users.
    static LockManager& global();

    // Table, row and gap resources are database-scoped. An empty namespace
    // preserves the low-level API's historical unqualified resource behavior.
    void setResourceNamespace(const std::string& dbname) const;

    // Acquire shared lock. Returns true on success, false if deadlock detected.
    [[nodiscard]] bool lockShared(const std::string& table);
    // Acquire exclusive lock. Returns true on success, false if deadlock detected.
    [[nodiscard]] bool lockExclusive(const std::string& table);
    [[nodiscard]] bool lockTable(const std::string& table, LockMode mode, bool noWait = false);
    // The caller balances one statement token with unlock(). A transaction
    // keeps the same table mode until its savepoint or final decision.
    [[nodiscard]] bool lockDataTable(const std::string& table, LockMode mode, bool inTransaction);
    [[nodiscard]] bool lastTableLockWasDeadlock() const;
    // Acquire a new exclusive token once. Existing ownership is never upgraded.
    [[nodiscard]] bool lockExclusiveNoWait(const std::string& table);
    // Acquire intent shared lock (used before row-level shared locks).
    [[nodiscard]] bool lockIntentShared(const std::string& table);
    // Acquire intent exclusive lock (used before row-level exclusive locks).
    [[nodiscard]] bool lockIntentExclusive(const std::string& table);
    // Completion of a prepared transaction may need to mutate a relation
    // while that same xid owns a suspended table lock. Borrow a local IX
    // token without releasing the durable prepared ownership.
    [[nodiscard]] bool lockIntentExclusiveForPrepared(
        const std::string& table, uint64_t txnId);
    // Acquire metadata lock (used for DDL operations like ALTER TABLE / DROP TABLE).
    [[nodiscard]] bool lockMetadata(const std::string& table);

    // Release all locks held for a table
    void unlock(const std::string& table);

    // Release all locks (used on COMMIT/ROLLBACK)
    void unlockAll();

    // Set lock timeout (0 = no timeout)
    void setLockTimeout(int ms);
    int getLockTimeout() const;
    // Set deadlock detection timeout (0 = immediate check)
    void setDeadlockTimeout(int ms);
    // Called from cooperative wait loops. The handler may throw a typed
    // query-cancellation exception; it is backend/thread-local like timeout
    // and namespace settings.
    void setInterruptHandler(std::function<void()> handler);
    void clearInterruptHandler();

    // Get list of currently locked tables
    std::vector<std::string> lockedTables() const;

    // ========================================================================
    // Monitoring
    // ========================================================================
    struct DeadlockEntry {
        std::string timestamp;
        std::string description;
    };
    void logDeadlock(const std::string& description);
    std::vector<DeadlockEntry> getDeadlockLog() const;
    void clearDeadlockLog();

    struct LockWaitInfo {
        std::string resource;
        std::string waiterTid;
        std::vector<std::string> holderTids;
    };
    std::vector<LockWaitInfo> getLockWaits() const;

    struct LockHoldInfo {
        std::string resource;
        std::string holderTid;
        std::string mode; // "shared" | "exclusive" | "IS" | "IX" | "MDL"
    };
    std::vector<LockHoldInfo> getLockHolds() const;

    // Structured lock ownership persisted in a prepared transaction record.
    // Unlike LockHoldInfo, this representation does not expose internal
    // namespace separators or thread IDs and can be reconstructed by a new
    // process after the preparing backend exits.
    struct PreparedLockInfo {
        enum class Kind { Table, Row, Page, Gap };
        Kind kind = Kind::Table;
        std::string dbname;
        std::string table;
        int64_t rid = 0;
        uint32_t pageId = 0;
        std::string leftKey;
        std::string rightKey;
        LockMode mode = LockMode::Exclusive;
    };
    [[nodiscard]] bool getPreparedLockInfos(
        std::vector<PreparedLockInfo>& result) const;

    // Transaction savepoints need to release locks acquired after the
    // checkpoint. The keys are opaque to callers and must only be passed back
    // to the same LockManager instance from the same backend thread.
    struct LockCheckpoint {
        std::map<std::string, size_t> tableCounts;
        std::map<std::string, LockMode> tableModes;
        std::set<std::string> retainedTables;
        std::set<std::string> rowLocks;
        std::map<std::string, LockMode> rowModes;
        std::set<std::string> pageLocks;
        std::map<std::string, LockMode> pageModes;
        std::map<std::string, size_t> gapCounts;
    };
    LockCheckpoint captureCheckpoint() const;
    void rollbackToCheckpoint(const LockCheckpoint& checkpoint);

    // PREPARE TRANSACTION transfers the durable/advisory part of the lock
    // ownership out of the backend thread. The local mutex token is released
    // by the preparing thread, while the process lock remains held and is
    // tagged with the prepared transaction ID. Completion may then release
    // those locks from any backend thread without cross-thread mutex unlocks.
    [[nodiscard]] bool suspendCurrentLocksForPrepared(uint64_t txnId);
    [[nodiscard]] bool restorePreparedLocks(
        uint64_t txnId, const std::string& dbname,
        const std::vector<PreparedLockInfo>& locks);
    void releasePreparedLocks(uint64_t txnId);

    // ========================================================================
    // Row-level locking
    // ========================================================================
    [[nodiscard]] bool rowLockShared(const std::string& table, int64_t rid);
    [[nodiscard]] bool rowLockExclusive(const std::string& table, int64_t rid);
    // The blocking variants can fail for either a wait cycle or a timeout.
    // Read on the same backend thread immediately after a failed attempt.
    [[nodiscard]] bool lastRowLockWasDeadlock() const;
    // Non-blocking variants: return false immediately if lock cannot be acquired
    [[nodiscard]] bool rowLockSharedNoWait(const std::string& table, int64_t rid);
    [[nodiscard]] bool rowLockExclusiveNoWait(const std::string& table, int64_t rid);
    // A retry can undo one row-lock acquisition or mode change without
    // inspecting the transaction's other locks.
    class RowLockCheckpoint {
        friend class LockManager;
        std::string resource_;
        std::optional<LockMode> mode_;
    };
    RowLockCheckpoint captureRowLock(const std::string& table, int64_t rid) const;
    [[nodiscard]] bool restoreRowLock(const RowLockCheckpoint& checkpoint);
    void rowUnlock(const std::string& table, int64_t rid);
    void rowUnlockAll(const std::string& table);
    std::vector<int64_t> lockedRows(const std::string& table) const;

    // ========================================================================
    // Gap locking (precise in-process range check plus conservative
    // cross-process per-table coordination)
    // ========================================================================
    // Lock a gap (range) on a table. Returns true if acquired, false if blocked.
    [[nodiscard]] bool lockGap(const std::string& table, const std::string& leftKey, const std::string& rightKey);
    // Check if a key falls within any held gap lock
    bool isGapLocked(const std::string& table, const std::string& key) const;
    // Release all gap locks for a table held by current thread
    void unlockGaps(const std::string& table);
    // Release all gap locks held by current thread
    void unlockAllGaps();

    // ========================================================================
    // Page-level locking (used inside table-level locks for finer granularity;
    // coordinated across processes when dbname names an existing database)
    // Resource format: "page:dbname:tablename:pageId"
    // ========================================================================
    // A scoped caller releases the lock only if this call acquired it.
    [[nodiscard]] bool pageLockShared(const std::string& dbname, const std::string& table,
                                      uint32_t pageId, bool* newlyAcquired = nullptr) const;
    [[nodiscard]] bool pageLockExclusive(const std::string& dbname, const std::string& table, uint32_t pageId) const;
    // Acquires a new exclusive page lock without upgrading or waiting.
    [[nodiscard]] bool pageLockExclusiveNoWait(const std::string& dbname, const std::string& table,
                                               uint32_t pageId) const;
    void pageUnlock(const std::string& dbname, const std::string& table, uint32_t pageId) const;
    void pageUnlockAll(const std::string& dbname, const std::string& table) const;
    void pageUnlockAll() const;

private:
    enum class ProcessLockResult { Acquired, Busy, Error };

    struct ThreadSettings {
        std::string resourceNamespace;
        int lockTimeoutMs = 0;
        int deadlockTimeoutMs = 0;
        bool lastRowLockDeadlock = false;
        bool lastTableLockDeadlock = false;
        std::function<void()> interruptHandler;
    };

    struct LockState {
        std::shared_mutex mtx;
        int sharedCount = 0;
        bool exclusive = false;
        int intentSharedCount = 0;
        int intentExclusiveCount = 0;
        bool metadata = false;
        std::vector<std::thread::id> holders;  // threads currently holding this lock
        std::map<std::thread::id, LockMode> holderModes; // mode per holder
        // A thread may acquire the same logical table lock through nested
        // executor paths. Keep one underlying mutex token per thread and
        // balance nested calls with this count.
        struct TableDepth {
            size_t count = 0;
            bool retained = false;
        };
        std::map<std::thread::id, TableDepth> holderCounts;
        // One process-wide advisory lock protects all local holders of this
        // resource. It is acquired on first local ownership and released
        // after the last local token leaves the state.
        uint8_t tableModeMask = 0;
        int processLockFd = -1;
        LockMode processLockMode = LockMode::Shared;
        std::string processLockNamespace;
        std::string processLockKind;
        std::string processLockResource;
        std::map<uint64_t, LockMode> suspendedTransactions;
    };
    std::map<std::string, LockState> locks_;
    mutable std::mutex globalMutex_;

    // Row locks: key = "table:rid"
    std::map<std::string, LockState> rowLocks_;
    mutable std::mutex rowMutex_;

    // Page locks: key = "page:dbname:table:pageId"
    mutable std::map<std::string, LockState> pageLocks_;
    mutable std::mutex pageMutex_;

    // Gap locks: table -> list of (leftKey, rightKey, holder)
    struct GapLock {
        std::string leftKey;
        std::string rightKey;
        std::thread::id holder;
    };
    std::map<std::string, std::vector<GapLock>> gapLocks_;
    // Gap ranges are kept precise in-process. Across processes, one advisory
    // file per table conservatively protects the table's gap-lock registry;
    // this prevents phantom writes without pretending to implement a shared
    // persistent predicate-lock index.
    std::map<std::string, int> gapProcessLockFds_;
    std::map<std::string, std::map<uint64_t, LockMode>> preparedGapLocks_;
    mutable std::mutex gapMutex_;

    // Wait-for graph: thread A waits for thread B to release a lock
    enum class WaitResource { Table, Row, Page };
    struct WaitRequest {
        WaitResource resource;
        std::string key;
        LockMode mode;
    };
    using WaitGraph = std::map<std::thread::id, std::set<std::thread::id>>;
    std::map<std::thread::id, WaitRequest> waitRequests_;
    WaitGraph currentWaitGraphLocked() const;
    mutable std::mutex waitMutex_;

    // Deadlock log
    std::vector<DeadlockEntry> deadlockLog_;
    mutable std::mutex deadlockMutex_;

    // Resource state is shared by the process-wide manager, but namespace and
    // wait policy are backend/thread-local. The numeric instance id avoids
    // stale thread-local entries if a short-lived standalone manager address
    // is reused by a later object.
    inline static std::atomic<uint64_t> nextInstanceId_{1};
    const uint64_t instanceId_ = nextInstanceId_.fetch_add(1);
    inline static thread_local std::unordered_map<uint64_t, ThreadSettings>
        threadSettings_;

    bool acquireRowLock(const std::string& table, int64_t rid, LockMode mode, bool noWait);
    void unlockRowResource(const std::string& key);
    bool restoreSimpleLockMode(LockState& state, LockMode mode);
    enum class SimpleLockResource { Row, Page };
    bool acquireSimpleLock(SimpleLockResource resource, const std::string& dbname,
                           const std::string& key, LockMode mode, bool noWait,
                           bool* newlyAcquired = nullptr);

    std::string resourceKey(const std::string& resource) const;
    static std::string resourceKeyForNamespace(const std::string& resourceNamespace,
                                               const std::string& resource);
    std::string rowResourceKey(const std::string& table, int64_t rid) const;
    ThreadSettings& threadSettings() const;
    std::string processLockPath(const std::string& resourceNamespace,
                                const std::string& kind,
                                const std::string& resource) const;
    bool acquireTable(const std::string& table, LockMode mode, bool noWait, uint64_t completingXid, bool retain = false);
    ProcessLockResult tryAcquireProcessLock(LockState& state,
                                             const std::string& resourceNamespace,
                                             const std::string& kind,
                                             const std::string& resource,
                                             LockMode mode,
                                             bool restoringPrepared = false, uint64_t completingXid = 0);
    ProcessLockResult tryAcquireProcessLock(LockState& state,
                                             const std::string& table,
                                             LockMode mode);
    ProcessLockResult publishTableModes(LockState& state, const std::string& database,
                                        const std::string& resource, uint8_t mask);
    uint8_t tableModes(const LockState& state, std::thread::id exclude = {}) const;
    void releaseUnusedTableModes(LockState& state);
    void releaseProcessLock(LockState& state);
    bool tryAcquireGapProcessLock(const std::string& table);
    bool tryAcquireGapProcessLock(const std::string& resourceNamespace,
                                  const std::string& table);
    void releaseGapProcessLock(const std::string& resourceKey);
    bool isGapProcessLocked(const std::string& table) const;

    // Record that 'waiter' is waiting for 'holder'
    void recordWait(std::thread::id waiter, WaitResource resource, const std::string& key, LockMode mode);
    // Remove all outgoing wait edges from 'waiter'
    void removeWaitEdges(std::thread::id waiter);
    // Detect cycle in wait-for graph starting from 'start'
    bool hasCycle(std::thread::id start);
    // Build deadlock description from current wait-for graph
    std::string buildDeadlockDescription(std::thread::id start) const;
};

} // namespace dbms
