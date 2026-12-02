#pragma once

#include <cstdint>
#include <deque>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace dbms {

class StorageEngine;

// ============================================================================
// Logical decoding (P2-5)
//
// Write paths buffer logical changes per transaction (table, op, old/new
// row image); at commit the buffer is decoded and streamed into every
// logical replication slot whose publication includes the table.  Rollback
// discards the buffer, so subscribers only ever see committed changes —
// the same contract PostgreSQL's decode-at-commit gives.
//
// Output plugins: "dbms_pgoutput_preview" emits a project-specific compact
// stream (it deliberately does not claim PostgreSQL's reserved pgoutput
// identity); "dbms_test_decoding" emits a readable debugging format.
// ============================================================================

struct LogicalChange {
    enum class Op { Insert, Update, Delete, Truncate };
    Op op = Op::Insert;
    std::string table;
    // New storage captures use DBMS_TUPLE_V1 followed by a JSON array of
    // [declared-storage-type, nullable-text-value] cells in schema order.
    // Old opaque row images remain pass-through: their missing boundaries
    // and NULL information cannot be recovered after the fact.
    std::string oldRow;
    std::string newRow;
    uint64_t xid = 0;
    uint64_t commitLsn = 0;
};

// Decoded stream handed to output plugins.
struct LogicalChangeBatch {
    uint64_t xid = 0;
    uint64_t commitLsn = 0;
    std::vector<LogicalChange> changes;
};

class LogicalDecoder {
public:
    using Cell = std::pair<std::string, std::optional<std::string>>;
    // Lossless, printable row encoding; no SQL evaluation or type guessing.
    static std::string encodeRow(const std::vector<Cell>& cells);
    // Render a committed batch with the named output plugin.
    // Returns false for unknown plugins.
    static bool format(const std::string& plugin, const LogicalChangeBatch& batch,
                       std::string& out);

    // Plugin registry (fixed set; PG loads shared objects here).
    static std::vector<std::string> availablePlugins();
};

// A publication: the set of tables whose changes stream to subscribers.
struct Publication {
    std::string name;
    std::string owner;
    bool publishInsert = true;
    bool publishUpdate = true;
    bool publishDelete = true;
    bool publishTruncate = true;
    bool publishAllTables = false;  // FOR ALL TABLES
    std::vector<std::string> tables;
    // Managed SQL members retain their pg_class identity across rename/drop.
    // Entries without an identity use the original name-based representation.
    std::map<std::string, uint32_t> tableOids;
};

// An absent image removes a previously visible rule. Entries follow statement
// order; a savepoint retains the prefix it could see when it was taken.
using PublicationEdits = std::vector<std::pair<std::string, std::optional<std::string>>>;
enum class PublicationDecision { Pending, Commit, Abort, Error };

// Catalog of publications per database, persisted as
//   <db>/<name>.publication   (one JSON-ish line per table/flag)
class PublicationCatalog {
public:
    static PublicationCatalog& instance();
    explicit PublicationCatalog(StorageEngine& engine) : engine_(engine) {}

    // Bind pre-upgrade member names before editing the rule or its table.
    void bindLegacyMembers(const std::string& db, const std::vector<std::string>& rules,
                           const std::string& affectedTable = {}) const;

    bool stage(const std::string& database, uint64_t xid, const PublicationEdits& edits);
    bool compact(const std::string& database);
    std::optional<uint32_t> journalFingerprint(const std::string& database, uint64_t xid) const;
    bool create(const std::string& dbname, const Publication& pub, std::string& error);
    bool update(const std::string& dbname, const Publication& pub,
                std::string& error);
    bool rename(const std::string& dbname, const std::string& oldName,
                const std::string& newName, std::string& error);
    bool drop(const std::string& dbname, const std::string& name, std::string& error);
    bool dropMany(const std::string& dbname,
                  const std::vector<std::string>& names, bool ifExists,
                  std::vector<std::string>& missing, std::string& error);
    bool exists(const std::string& dbname, const std::string& name) const;
    std::vector<Publication> list(const std::string& dbname) const;
    // Retarget explicit publication membership when a relation is renamed.
    // All affected publication files are updated atomically as a batch.
    bool renameTable(const std::string& dbname, const std::string& oldName,
                     const std::string& newName, std::string& error);
    // Remove explicit membership for a relation that is being dropped.
    bool removeTable(const std::string& dbname, const std::string& tableName,
                     std::string& error);
    // Strict catalog scan.  A malformed or unreadable publication fails the
    // whole scan so callers never operate on a partial catalog snapshot.
    bool list(const std::string& dbname, std::vector<Publication>& publications,
              std::string& error) const;
    // Does this publication stream changes of (dbname, table)?
    bool publishes(const std::string& dbname, const std::string& table) const;
    // Operation-aware membership check used by DML capture.  A table can be
    // a publication member while a specific change kind is disabled.
    bool publishes(const std::string& dbname, const std::string& table,
                   LogicalChange::Op operation) const;

private:
    friend class StorageEngine;
    // For an INSERT batch in the managed cluster whose database metadata
    // fence and command are still current. Only a wholly empty catalog is
    // reusable. A negative membership result in a nonempty catalog isn't.
    bool publishesInsert(const std::string& dbname, const std::string& table,
                         std::optional<uint64_t>& emptyGeneration) const;
    StorageEngine& engine_;
    inline static std::mutex mutex_;
};

// In-memory change stream per logical slot (bounded; subscribers drain via
// peek/acknowledge which advances the slot's confirmed LSN).  The store never
// evicts unacknowledged data: append reports overflow so the owning slot can
// be invalidated instead of silently delivering a stream with a gap.
class LogicalChangeStore {
public:
    static LogicalChangeStore& instance();

    // Append a committed batch for a slot (called under the slot's lock).
    // Returns false without changing the stream when the retention limit has
    // been reached.
    bool append(const std::string& slotName, const LogicalChangeBatch& batch);

    // Read up to maxChanges changes from fromLsn (exclusive).  Returns the
    // next LSN to resume from.
    struct PeekResult {
        std::vector<LogicalChangeBatch> batches;
        uint64_t nextLsn = 0;
        bool hitEnd = true;
    };
    PeekResult peek(const std::string& slotName, uint64_t fromLsn,
                    size_t maxChanges) const;

    // Drop everything up to (and including) confirmedLsn.
    void acknowledge(const std::string& slotName, uint64_t confirmedLsn);

    // Remove every retained batch when the owning slot is dropped.  A later
    // slot reusing the name must not inherit the previous slot's stream.
    void discard(const std::string& slotName);

    // Bounded retention: at most kMaxRetained per slot.  Overflow must be
    // handled by invalidating the slot; unacknowledged entries are not evicted.
    static constexpr size_t kMaxRetained = 4096;

    size_t depth(const std::string& slotName) const;

private:
    LogicalChangeStore() = default;
    mutable std::mutex mutex_;
    struct Entry {
        uint64_t startLsn;  // LSN of the first change (batch key)
        uint64_t endLsn;
        LogicalChangeBatch batch;
    };
    std::map<std::string, std::deque<Entry>> streams_;
};

}  // namespace dbms
