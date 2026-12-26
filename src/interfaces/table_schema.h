#pragma once

#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace dbms {

constexpr size_t MAX_COLUMNS = 1600;
// The schema stores a signed 32-bit count, independent of the width of a key.
constexpr size_t MAX_TABLE_FOREIGN_KEYS = std::numeric_limits<int32_t>::max();
// PostgreSQL stores at most NAMEDATALEN-1 bytes for identifiers.  The
// current format reserves the full 64-byte field (including the terminator)
// so logical names are never silently truncated at the old 15-byte limit.
constexpr size_t MAX_TABLE_NAME_LEN = 64;
constexpr size_t MAX_TYPE_NAME_LEN = 64;
constexpr size_t MAX_COL_NAME_LEN = 64;
constexpr size_t DATE_SIZE = 12;
constexpr size_t TIMESTAMP_SIZE = 8;
constexpr size_t TIMETZ_SIZE = sizeof(int64_t) + sizeof(int32_t);
constexpr int64_t INF = 0x8000000000000000LL;
inline constexpr char PRIMARY_KEY_CONSTRAINT_NAME_PARAM[] =
    "internal.primary_key_constraint_name";

struct Column {
    bool isNull = false;
    bool isPrimaryKey = false;
    bool isVariableLength = false;  // true for VARCHAR, false for fixed-length types
    bool isUnique = false;          // UNIQUE constraint
    bool isAutoIncrement = false;   // AUTO_INCREMENT / SERIAL
    char identityKind = 0;          // 0=serial/extension, 'a'=ALWAYS, 'd'=BY DEFAULT
    bool isUnsigned = false;        // UNSIGNED for numeric types
    bool isArray = false;           // true for array types (INT[], VARCHAR[])
    std::string dataType;
    std::string dataName;
    size_t dsize = 0;  // For VARCHAR: max length; for fixed: actual bytes
    std::string defaultValue;       // DEFAULT value
    // Old schema9/10 has no reliable provenance for its copied defaults.
    // Preserve those bytes as frozen; never infer origin from equal values.
    enum class DefaultOrigin : uint8_t { LegacyFrozen = 0, Column = 1, Domain = 2 };
    DefaultOrigin defaultOrigin = DefaultOrigin::LegacyFrozen;
    std::string checkExpr;          // CHECK constraint expression
    std::string checkConstraintName; // Name of the CHECK constraint
    bool deferrable = false;        // CHECK constraint is deferrable
    bool initiallyDeferred = false; // Deferrable constraint initially deferred
    std::string generatedExpr;      // GENERATED ALWAYS AS (expr)
    char generatedKind = 0;         // 0=none, 's'=STORED, 'v'=VIRTUAL
    std::string collation;          // COLLATE (e.g. "C", "POSIX", "en_US.utf8")
    // Runtime-only resolution of `collation`.  These fields are deliberately
    // not serialized: the schema retains the referenced collation name while
    // each load resolves its current database-local definition.
    std::string resolvedCollation;
    bool resolvedCollationUsesLocale = false;
    bool resolvedCollationIsBinary = true;
    std::vector<std::string> enumValues;  // ENUM('a','b','c') values
    std::string domainName;         // If type is a DOMAIN, the domain name
    // Actual persisted declaration modifier, independent of physical width.
    // Used by interval/numeric scalar and array-element assignment.
    int32_t typeMod = -1;
    // Physical temporal units are explicit. Old schema9/A/B/C and native
    // factories retain Legacy; never infer microseconds from an 8-byte slot.
    enum class StorageCodec : uint8_t { Legacy = 0, TemporalMicros = 1, ZonedClock = 2 };
    StorageCodec storageCodec = StorageCodec::Legacy;
    // Stable catalog identity for SQL identity sequences. Zero preserves the
    // legacy native/schema counter; never infer a sequence from its name.
    uint32_t identitySequenceOid = 0;
    bool hasStoredDomainCheck = false; // CHECK contains the domain expression copied at DDL time


    void print() const;
};

struct SequenceInfo {
    int64_t start = 1;
    int64_t increment = 1;
    int64_t minValue = 1;
    int64_t maxValue = std::numeric_limits<int64_t>::max();
    int64_t cache = 1;
    bool cycle = false;
    bool hasMinValue = false;   // user explicitly wrote MINVALUE
    bool hasMaxValue = false;   // user explicitly wrote MAXVALUE
    bool noMinValue = false;    // user wrote NO MINVALUE
    bool noMaxValue = false;    // user wrote NO MAXVALUE
    std::string ownedByTable;   // OWNED BY table.column
    std::string ownedByColumn;

    // Explicit-set flags (used by ALTER SEQUENCE to know what changed).
    bool startSpecified = false;   // START [WITH]: update recorded start
    int64_t restart = 1;
    bool restartSpecified = false; // RESTART: reset current position
    bool restartValueSpecified = false;
    bool incrementSpecified = false;
    bool cacheSpecified = false;
    bool cycleSpecified = false;  // true when CYCLE or NO CYCLE was written
    bool ownedBySpecified = false; // true when OWNED BY was written

    // Persisted sequence declaration, independent of its owner column.
    // Old declarations were int8 generators. The request flag is transient.
    uint32_t dataTypeOid = 20;
    bool dataTypeSpecified = false;
    bool hasStoredType = false; // V6; preserves an explicit int8 declaration on rewrites
    static bool validDataType(uint32_t oid) { return oid == 20 || oid == 21 || oid == 23; }
    static int64_t typeMinimum(uint32_t oid) {
        return oid == 21 ? std::numeric_limits<int16_t>::min() :
            oid == 23 ? std::numeric_limits<int32_t>::min() : std::numeric_limits<int64_t>::min();
    }
    static int64_t typeMaximum(uint32_t oid) {
        return oid == 21 ? std::numeric_limits<int16_t>::max() :
            oid == 23 ? std::numeric_limits<int32_t>::max() : std::numeric_limits<int64_t>::max();
    }

    // Compute PG-compatible defaults based on increment direction.
    void applyDefaults() {
        if (increment > 0) {
            if (!hasMinValue) minValue = 1;
            if (!hasMaxValue) maxValue = typeMaximum(dataTypeOid);
        } else if (increment < 0) {
            if (!hasMaxValue) maxValue = -1;
            if (!hasMinValue) minValue = dataTypeSpecified || dataTypeOid != 20
                ? typeMinimum(dataTypeOid) : -std::numeric_limits<int64_t>::max();
        }
    }
};

struct ForeignKey {
    std::vector<std::string> colNames;     // local columns (composite FK)
    std::vector<std::string> refCols;      // referenced columns
    std::string refTable;                  // referenced table
    std::string onDelete = "restrict";     // restrict | cascade | setnull
    std::string onUpdate = "restrict";     // restrict | cascade | setnull
    std::string name;                      // constraint name

    // Empty means all local columns. Explicit columns keep declaration order.
    std::vector<std::string> deleteSetColumns;
    bool matchFull = false;  // MATCH SIMPLE unless all-or-none NULLs were requested.

    // Back-compat helpers
    bool isSingleColumn() const { return colNames.size() <= 1; }
    std::string singleColName() const { return colNames.empty() ? "" : colNames[0]; }
    std::string singleRefCol() const { return refCols.empty() ? "" : refCols[0]; }
};

// CHECK constraints historically lived one-per-column in Column.  Keep those
// fields for storage/API compatibility and retain any additional independent
// constraints here so names and deferrability are not lost.
struct CheckConstraint {
    std::string name;
    std::string expression;
    bool deferrable = false;
    bool initiallyDeferred = false;
};

struct CompositeReadLayout {
    // Approved widths of untagged values. Slot layout 0 describes their
    // longest prefix. Later layouts are identified by a physical row tag.
    std::vector<uint16_t> compactWidths;
    std::vector<std::vector<uint16_t>> slotLayouts;
    std::string writeTag;
    // A pre-upgrade embedded value may have been written after this type
    // already evolved at the top level. Its untagged order is independent.
    std::optional<uint16_t> embeddedLegacyGeneration;
    // Children are in current live-field order, after mapping older slots.
    std::vector<std::shared_ptr<const CompositeReadLayout>> children;
    // Set only for an array node. Its non-NULL elements share one plan.
    std::shared_ptr<const CompositeReadLayout> arrayElement;
    size_t physicalOverhead = 0;
};

struct TableSchema {
    std::string tablename;
    std::string owner; // role that owns the relation; empty for engine-internal tables
    std::vector<Column> cols;
    std::vector<ForeignKey> fks;

    // Statement-local read/write shapes. The durable history belongs to
    // the type sidecar, not to any individual table's physical schema.
    using CompositeReadLayouts = std::map<size_t, CompositeReadLayout>;
    std::shared_ptr<const CompositeReadLayouts> compositeReadLayouts;

    size_t len() const { return cols.size(); }
    size_t fkLen() const { return fks.size(); }

    // Composite primary key column indices (empty = use single-column isPrimaryKey)
    std::vector<size_t> pkColIndices;
    // Composite UNIQUE constraints: each inner vector is column indices
    std::vector<std::vector<size_t>> uniqueConstraints;
    std::vector<std::string> uniqueConstraintNames; // names parallel to uniqueConstraints
    std::vector<CheckConstraint> additionalCheckConstraints;

    // Partitioning
    enum class PartitionType { None, Range, List, Hash };
    PartitionType partitionType = PartitionType::None;
    std::string partitionKey;  // column name for partitioning
    std::vector<std::pair<std::string, std::string>> rangePartitions;  // name -> upper bound
    // Lower bounds parallel rangePartitions; legacy schemas infer MINVALUE
    // for the first partition and the previous upper bound thereafter.
    std::vector<std::string> rangePartitionLowerBounds;
    std::vector<std::pair<std::string, std::vector<std::string>>> listPartitions;  // name -> values
    size_t hashPartitions = 0;  // number of hash partitions
    std::string defaultPartitionName; // DEFAULT partition for RANGE/LIST partitioning

    // Subpartitioning (two-level partitioning)
    PartitionType subPartitionType = PartitionType::None;
    std::string subPartitionKey;  // column name for sub-partitioning
    size_t subHashPartitions = 0; // number of hash sub-partitions

    bool isUnlogged = false;    // UNLOGGED table: no WAL, truncated on crash
    bool isTemporary = false;   // Internal create-time marker; never persisted
    bool rowLevelSecurity = false; // ENABLE ROW LEVEL SECURITY
    bool forceRowLevelSecurity = false; // FORCE ROW LEVEL SECURITY (applies to table owner too)
    std::map<std::string, std::string> storageParams; // WITH (fillfactor=70, autovacuum_enabled=off)

    // Storage format version: the current release accepts v2 only.
    uint32_t formatVersion = 2;

    // Tablespace: physical location for data files (default = "pg_default")
    std::string tablespace = "pg_default";

    // Durable physical relation generation, independent of SQL names and
    // preserved by a rename. Zero denotes a legacy name-only schema.
    uint64_t physicalRelationId = 0;

    void append(Column column);
    void appendFK(ForeignKey fk);
    void print() const;
    size_t rowSize() const;

    // PK helpers
    bool hasPrimaryKey() const;
    std::string buildPKValue(const std::string& rowBuffer) const;
    std::string buildPKValue(const std::map<std::string, std::string>& values) const;
    // Convert a logical column value using the same representation as
    // secondary index maintenance. Primary keys use buildPKValue instead.
    std::string columnIndexKey(const std::string& column,
                               const std::string& value) const;

    // Variable-length helpers
    bool hasVariableLength() const;
    size_t fixedDataSize() const;       // sum of dsize of all fixed-length columns
    size_t varColCount() const;         // number of variable-length columns
    size_t getVarColIndex(size_t colIdx) const;  // index among var columns
    size_t getFixedColOffset(size_t colIdx) const; // offset within fixed data region
};

} // namespace dbms
