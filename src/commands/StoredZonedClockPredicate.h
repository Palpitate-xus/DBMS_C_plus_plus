#pragma once

#include <functional>
#include <optional>
#include <string>

#include "commands/TableManage.h"

namespace dbms {

class Expr;
struct PreparedQuery;
struct SelectStmt;

// The complete scalar key is available only from the physical B-tree owner.
bool completeStoredZonedClockIndex(StorageEngine& engine, const std::string& database,
                                   const TableSchema& schema, const Column& key);

// Decode a literal or a literal cast to the builtin TIMETZ. Everything else
// stays with its original expression evaluator.
std::optional<std::string> constantStoredZonedClockInput(StorageEngine& engine,
    const std::string& database, const Expr* input);

void validateStoredZonedClockComparisonInput(const Column& column, const std::string& value);

struct StoredBtreeRange {
    enum class Key { ZonedClock, ObjectNumber, Clock, Timestamp, ZonedTimestamp, Date, IntegerPoint };
    std::string column;
    int64_t lower = INT64_MIN;
    int64_t upper = INT64_MAX;
    Key key = Key::ZonedClock;
    bool needsPredicateRecheck = false;
    std::string expressionIndex;
    std::string partialPredicate;
    std::string compositeIndex;

    static StoredBtreeRange fullDomain(std::string column, Key key);
    bool matches(const std::string& value) const;
};

inline std::optional<StoredBtreeRange::Key> storedBtreePageKey(Oid oid) {
    using Key = StoredBtreeRange::Key;
    switch (oid) {
        case 26: return Key::ObjectNumber;
        case 1082: return Key::Date;
        case 1083: return Key::Clock;
        case 1114: return Key::Timestamp;
        case 1184: return Key::ZonedTimestamp;
        case 1266: return Key::ZonedClock;
        default: return std::nullopt;
    }
}

bool completeStoredBtreeIndex(StorageEngine& engine, const std::string& database,
    const TableSchema& schema, const Column& column, StoredBtreeRange::Key key);

// Decode an immutable input using the physical order of this ordinary column.
std::optional<int64_t> storedBtreeCursorKey(StorageEngine& engine, const std::string& database,
    const Column& column, const Expr* input, const PreparedQuery& query);

std::optional<StoredBtreeRange> storedBtreeRange(StorageEngine& engine,
    const std::string& database, const TableSchema& schema, const Expr* predicate,
    size_t sourceOrdinal, bool includeFullDomain = false, const PreparedQuery* query = nullptr);

std::optional<StoredBtreeRange> storedPartialBtreeRange(StorageEngine& engine,
    const std::string& database, const TableSchema& schema, const Expr* predicate,
    size_t sourceOrdinal, const PreparedQuery& query);

std::optional<StoredBtreeRange> storedBtreeRange(StorageEngine& engine,
    const std::string& database, const TableSchema& schema,
    const std::vector<StorageEngine::Condition>& conditions);

// An engaged result covers the whole range for the current snapshot, even
// when it has no rows. An unavailable or expensive read uses the heap.
std::optional<std::vector<int64_t>> readStoredBtreeRange(StorageEngine& engine,
    const std::string& database, const TableSchema& schema, const StoredBtreeRange& range);

struct StoredBtreeOrder {
    static constexpr size_t maxRows = 512;
    size_t count;
    bool descending;
    bool nullsFirst;
    bool excludesNulls;
    bool withTies;
    // Every row with this leading key still needs the suffix predicate.
    std::optional<int64_t> cursorLeading = std::nullopt;
};

struct StoredBtreePage {
    struct Row {
        int64_t rid;
        std::string data;
        std::vector<bool> nulls;
    };
    std::vector<Row> rows;
    size_t indexNodes = 0;
    size_t heapRowsFetched = 0;
    size_t retainedTupleBytes = 0;
};

// A total predicate on fixed-width heap fields and the stored NULL bitmap.
// A disengaged result requests an intact fallback before any row is exposed.
using StoredBtreePageFilter = std::function<std::optional<bool>(const std::string&, const std::vector<bool>&)>;

std::optional<StoredBtreePage> readStoredBtreePage(StorageEngine& engine,
    const std::string& database, const TableSchema& schema, const StoredBtreeRange& range,
    const StoredBtreeOrder& order, size_t byteBudget, const StoredBtreePageFilter& filter,
    const std::vector<bool>& projectedColumns);

// Query admission and source construction use the same bound order and range.
bool mayUseStoredBtreePage(StorageEngine& engine, const std::string& database,
                               const PreparedQuery& query, const SelectStmt& select);

} // namespace dbms
