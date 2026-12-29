#pragma once

#include <cstdint>
#include "replication/LogicalDecoder.h"
#include "utils/plpgsql.h"
#include "expression/DatumMetadataContext.h"
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <shared_mutex>
#include <thread>
#include <tuple>
#include <utility>

#include "DateType.h"
#include "commands/DatabaseMutex.h"
#include "commands/HeapScanCursor.h"
#include "StoredReferenceOutputRole.h"
#include "table_schema.h"
#include "dbms_defs.h"
#include "PageWrapper.h"
#include "LockManager.h"

// Forward declaration for session-local sequence-state threading.
struct Session;
struct SessionInterruptState;

namespace dbms {
struct ExpressionCollation;
struct ClassNameFilter;
struct ResolvedSequenceReference;
struct BoundStoredRecordArrayLookup;
struct QueryReturningOrigin;
class PreparedQueryExecution;
class LocalExpressionSyntax;

class CatalogService;
class ScopedMaintenanceProgress;
struct SavepointImageReceipt;
struct PreparedTransactionRecord;
namespace analyzed_statistics { struct Column; class ReadCache; }

// Storage/index classes appear only as unique_ptr members in this header;
// forward declarations keep ~100 dependent translation units from
// re-parsing their headers (full definitions live in TableManage.cpp).
class BPTree;
class BufferPool;
class PageAllocator;
class FreeSpaceMap;
class VisibilityMap;
class CommitLog;
class WALManager;
class HashIndex;
class BloomIndex;
class SPGiSTIndex;

// MVCC header size per row
constexpr size_t MVCC_TXID_SIZE = 8;      // uint64_t creatorTxnId
constexpr size_t MVCC_ROLLBACK_SIZE = 8;  // uint64_t rollbackPtr (0 = no older version)
constexpr size_t MVCC_HEADER_SIZE = MVCC_TXID_SIZE + MVCC_ROLLBACK_SIZE;

// Result code for data operations (alias for the unified DBStatus)
using OpResult = DBStatus;

// Backward-compatible constants for code that still uses OpResult::Xxx names
constexpr DBStatus OP_SUCCESS = DBStatus::OK;
constexpr DBStatus OP_TABLE_NOT_EXIST = DBStatus::TABLE_NOT_FOUND;
constexpr DBStatus OP_DATABASE_NOT_EXIST = DBStatus::DATABASE_NOT_FOUND;
constexpr DBStatus OP_TABLE_ALREADY_EXIST = DBStatus::TABLE_ALREADY_EXISTS;
constexpr DBStatus OP_INVALID_VALUE = DBStatus::INVALID_VALUE;
constexpr DBStatus OP_NULL_NOT_ALLOWED = DBStatus::NULL_NOT_ALLOWED;
constexpr DBStatus OP_SYNTAX_ERROR = DBStatus::SYNTAX_ERROR;
constexpr DBStatus OP_DUPLICATE_KEY = DBStatus::DUPLICATE_KEY;
constexpr DBStatus OP_LOCK_CONFLICT = DBStatus::LOCK_CONFLICT;
constexpr DBStatus OP_SERIALIZATION_FAILURE = DBStatus::SERIALIZATION_FAILURE;

std::string sqlstateForDBStatus(DBStatus res);

// Thread-local session pointer used by sequence builtins to update
// session-local currval state during DEFAULT expression evaluation.
void setCurrentSession(Session* s);
Session* currentSession();
void setCurrentQueryInterruptState(
    std::shared_ptr<SessionInterruptState> state);
std::shared_ptr<SessionInterruptState> currentQueryInterruptState();
bool queryInterruptPending();
void checkForQueryInterrupt();

class StorageEngine {
public:
    StorageEngine();
    ~StorageEngine();

    // The heap format is deliberately single-versioned.
    static size_t pageSizeForFormatVersion(uint32_t formatVersion) {
        return formatVersion == DATA_FILE_FORMAT_VERSION ? PgPage::PAGE_SIZE : 0;
    }

    // Database operations
    DBStatus createDatabase(const std::string& dbname, const std::string& charset = "utf8");
    std::string getDatabaseCharset(const std::string& dbname) const;
    DBStatus dropDatabase(const std::string& dbname);
    DBStatus renameDatabase(const std::string& oldName,
                            const std::string& newName);
    bool databaseExists(const std::string& dbname) const;
    std::vector<std::string> getDatabaseNames() const;

    // Table operations
    DBStatus createTable(const std::string& dbname, const TableSchema& tbl, std::string* error = nullptr);
    DBStatus createTable(const std::string& dbname, const TableSchema& tbl,
                         std::string* error, std::string* sqlState);
    DBStatus createTable(const std::string& dbname, const std::string& tablename, const TableSchema& tbl, std::string* error = nullptr);
    DBStatus dropTable(const std::string& dbname, const std::string& tablename);
    // Autocommit applies only to a standalone SQL statement with a durable
    // transaction before-image. Native maintenance uses immediate redo.
    enum class TruncateWalMode { Immediate, Autocommit };
    DBStatus truncateTable(const std::string& dbname, const std::string& tablename,
                           TruncateWalMode mode = TruncateWalMode::Immediate);
    enum class TruncateUndoResult { Unsupported, Ready, Error };
    TruncateUndoResult beginStandaloneTruncateUndo(const std::string& dbname,
                                                   const std::set<std::string>& tables);
    TruncateUndoResult beginStandaloneTruncateUndo(const std::string& dbname,
                                                   const std::string& table) {
        return beginStandaloneTruncateUndo(dbname, std::set<std::string>{table});
    }
    void bufferLogicalTruncate(const std::string& dbname,
                               const std::string& tablename);
    DBStatus alterTableAddColumn(const std::string& dbname, const std::string& tablename,
                                  const Column& col);
    DBStatus alterTableDropColumn(const std::string& dbname, const std::string& tablename,
                                   const std::string& colName);
    DBStatus alterTableRenameColumn(const std::string& dbname, const std::string& tablename,
                                     const std::string& oldName, const std::string& newName);
    DBStatus alterTableRenameTable(const std::string& dbname, const std::string& oldName,
                                  const std::string& newName,
                                  const std::function<void()>& prepareUndo = {});
    DBStatus alterTableOwner(const std::string& dbname, const std::string& tablename,
                             const std::string& owner);
    DBStatus alterTableRenameConstraint(const std::string& dbname, const std::string& tablename,
                                         const std::string& oldName, const std::string& newName);
    DBStatus alterTableTablespace(const std::string& dbname, const std::string& tablename,
                                   const std::string& tablespace);
    // Deterministic collision seam used by the tablespace publication test;
    // production callers use the three-argument overload above.
    DBStatus alterTableTablespace(const std::string& dbname, const std::string& tablename,
                                   const std::string& tablespace,
                                   const std::function<void(const std::filesystem::path&,
                                                            bool staged)>& beforeRenameForTesting);
    DBStatus alterTableSetDefault(const std::string& dbname, const std::string& tablename,
                                   const std::string& colName, const std::string& defaultValue);
    DBStatus alterTableDropDefault(const std::string& dbname, const std::string& tablename,
                                   const std::string& colName);
    DBStatus alterTableGenerationExpression(const std::string& dbname, const std::string& tablename,
                                            const std::string& columnName, const std::string& expression,
                                            bool scopedUndo = false);
    DBStatus alterTableIdentity(const std::string& dbname,
                                const std::string& tablename,
                                const std::string& colName,
                                const std::string& action,
                                char identityKind,
                                bool ifExists = false);
    DBStatus alterTableIdentity(const std::string& dbname,
                                const std::string& tablename,
                                const std::string& colName,
                                const std::string& action,
                                char identityKind, bool ifExists,
                                uint32_t identitySequenceOid);
    DBStatus alterTableSetNotNull(const std::string& dbname, const std::string& tablename,
                                   const std::string& colName);
    DBStatus alterTableDropNotNull(const std::string& dbname, const std::string& tablename,
                                    const std::string& colName);
    // ALTER COLUMN ... TYPE: rewrite the table under a new type for one column,
    // re-encoding each row's value. Pre-validates convertibility and aborts
    // (INVALID_VALUE) before touching any files if a value cannot be represented.
    DBStatus alterTableAlterColumnType(const std::string& dbname, const std::string& tablename,
                                        const std::string& colName, const Column& newCol,
                                        const std::vector<std::string>& typeMods = {});
    // ALTER TABLE ... SET LOGGED | SET UNLOGGED: flip the table's WAL persistence
    // flag (metadata; existing data is kept). logged=true -> LOGGED.
    DBStatus alterTableSetLogged(const std::string& dbname, const std::string& tablename,
                                  bool logged);
    DBStatus alterTableSetCluster(const std::string& dbname, const std::string& tablename,
                                  const std::string& indexName);
    DBStatus alterTableSetReplicaIdentity(const std::string& dbname,
                                          const std::string& tablename,
                                          const std::string& identity,
                                          const std::string& indexName = "");
    DBStatus alterTableSetConstraintDeferrability(const std::string& dbname,
                                                  const std::string& tablename,
                                                  const std::string& constraintName,
                                                  bool deferrable,
                                                  bool initiallyDeferred);
    // Original native overloads retain their DBStatus definition-error contract.
    DBStatus alterTableAddCheckConstraint(const std::string& dbname, const std::string& tablename,
                                           const std::string& name, const std::string& expr);
    // SQL requests this explicit phase overload for typed definition diagnostics.
    DBStatus alterTableAddCheckConstraint(const std::string& dbname, const std::string& tablename,
                                           const std::string& name, const std::string& expr,
                                           bool validateExisting);
    // SQL distinguishes existing NULLs, duplicate keys and invalid key definitions.
    // Keep the original DBStatus results for native callers.
    enum class KeyDiagnostics { Native, Sql };
    DBStatus alterTableAddUniqueConstraint(const std::string& dbname, const std::string& tablename,
                                            const std::string& name, const std::vector<std::string>& colNames,
                                            KeyDiagnostics diagnostics = KeyDiagnostics::Native);
    DBStatus alterTableAddPrimaryKey(const std::string& dbname, const std::string& tablename,
                                      const std::string& name, const std::vector<std::string>& colNames,
                                      KeyDiagnostics diagnostics = KeyDiagnostics::Native);
    DBStatus alterTableAddFKConstraint(const std::string& dbname, const std::string& tablename,
                                        const std::string& name, const std::vector<std::string>& localCols,
                                        const std::string& refTable, const std::vector<std::string>& refCols,
                                        const std::string& onDelete = "restrict", const std::string& onUpdate = "restrict");
    DBStatus alterTableAddFKConstraint(const std::string& dbname, const std::string& tablename,
                                        const std::string& name, const std::vector<std::string>& localCols,
                                        const std::string& refTable, const std::vector<std::string>& refCols,
                                        const std::string& onDelete, const std::string& onUpdate,
                                        bool validateExisting,
                                        const std::vector<std::string>& deleteSetColumns = {},
                                        bool matchFull = false);
    // Historical validation is distinct from enforcement on subsequent writes.
    DBStatus validateTableConstraint(const std::string& dbname, const std::string& tablename,
                                     const std::string& name);
    DBStatus alterTableDropConstraint(const std::string& dbname, const std::string& tablename,
                                       const std::string& name);
    DBStatus commentOnTable(const std::string& dbname, const std::string& tablename,
                             const std::string& comment);
    DBStatus commentOnColumn(const std::string& dbname, const std::string& tablename,
                              const std::string& colname, const std::string& comment);
    std::string getTableComment(const std::string& dbname, const std::string& tablename) const;
    std::string getColumnComment(const std::string& dbname, const std::string& tablename,
                                  const std::string& colname) const;
    // Sequence support
    DBStatus createSequence(const std::string& dbname, const std::string& seqname,
                            int64_t start = 1, int64_t increment = 1);
    DBStatus createSequence(const std::string& dbname, const std::string& seqname,
                            const dbms::SequenceInfo& info);
    DBStatus alterSequence(const std::string& dbname, const std::string& seqname,
                            bool hasRestart, int64_t restart,
                            bool hasIncrement, int64_t increment);
    DBStatus alterSequence(const std::string& dbname, const std::string& seqname,
                            const dbms::SequenceInfo& info);
    DBStatus renameSequence(const std::string& dbname, const std::string& oldName,
                            const std::string& newName);
    DBStatus dropSequence(const std::string& dbname, const std::string& seqname);
    DBStatus getSequenceInfo(const std::string& dbname,
                             const std::string& seqname,
                             dbms::SequenceInfo& info) const;
    int64_t nextval(const std::string& dbname, const std::string& seqname);
    std::string identitySequenceName(const std::string& dbname,
                                     uint32_t sequenceOid) const;
    // A SQL regclass may refer to an invisible schema or a missing OID.
    // Never reinterpret its display spelling through the session search path.
    int64_t nextvalByOid(const std::string& dbname, uint32_t oid);
    int64_t currvalByOid(const std::string& dbname, uint32_t oid);
    int64_t setvalByOid(const std::string& dbname, uint32_t oid, int64_t value, bool isCalled);
    int64_t nextIdentityValue(const std::string& dbname, uint32_t sequenceOid);
    std::optional<std::string> serialSequenceName(const std::string& dbname,
        const std::string& tableReference, const std::string& columnName) const;
    int64_t currval(const std::string& dbname, const std::string& seqname);
    int64_t lastval() const;
    int64_t setval(const std::string& dbname, const std::string& seqname, int64_t value, bool isCalled = true);
    bool sequenceExists(const std::string& dbname, const std::string& seqname) const;
    std::vector<std::string> getSequenceNames(const std::string& dbname) const;
    bool tableExists(const std::string& dbname, const std::string& tablename) const;
    std::vector<std::string> getTableNames(const std::string& dbname) const;
    TableSchema getTableSchema(const std::string& dbname, const std::string& tablename) const;

    // Storage parameters (WITH clause)
    std::map<std::string, std::string> getStorageParams(const std::string& dbname,
                                                        const std::string& tablename) const;
    DBStatus setStorageParams(const std::string& dbname,
                              const std::string& tablename,
                              const std::map<std::string, std::string>& params);
    DBStatus updateStorageParams(const std::string& dbname,
                                 const std::string& tablename,
                                 const std::map<std::string, std::string>& changes);

    // Collation support
    DBStatus createCollation(const std::string& dbname, const std::string& collationName,
                             const std::string& provider, const std::string& locale);
    DBStatus dropCollation(const std::string& dbname, const std::string& collationName);
    std::vector<std::string> getCollationNames(const std::string& dbname) const;

    // View support
    DBStatus createView(const std::string& dbname, const std::string& viewname, const std::string& sql);
    DBStatus renameView(const std::string& dbname, const std::string& oldName,
                        const std::string& newName, const std::function<void(bool)>& prepareUndo);
    // Returns false if the image exceeds the journal's size limit.
    enum class ViewChange { Rename, Move, RenameColumn };
    bool prepareViewChangeUndo(const std::string& dbname, const std::vector<std::string>& viewNames,
                               ViewChange change, bool changeTriggers = false);
    bool prepareColumnChangeUndo(const std::string& dbname, const std::string& tableName);
    DBStatus dropView(const std::string& dbname, const std::string& viewname);
    bool viewExists(const std::string& dbname, const std::string& viewname) const;
    std::string getViewSQL(const std::string& dbname, const std::string& viewname) const;
    std::vector<std::string> getViewNames(const std::string& dbname) const;
    // Get base table name for updatable views (empty if not updatable)
    std::string getViewBaseTable(const std::string& dbname, const std::string& viewname) const;
    // Get WITH CHECK OPTION for a view ("CASCADED", "LOCAL", or "")
    std::string getViewCheckOption(const std::string& dbname, const std::string& viewname) const;
    // Validate that a row (colValues) satisfies the view's WHERE clause
    bool validateViewCheckOption(const std::string& dbname, const std::string& viewname,
                                  const std::map<std::string, std::string>& colValues) const;

    // Materialized view (stores query results in a backing table)
    static std::string materializedViewPrefix(const std::string& viewname) { return "__mv_" + viewname; }
    struct MaterializedViewResolution {
        std::string schemaName;
        std::string relationName;
        // File-backed materialized views historically used the SQL spelling
        // (for example reporting.mv) as their storage key.  Keep that key
        // separate from the catalog identity and from the backing table.
        std::string storageName;
        std::string backingTable;
        bool populated = true;
    };
    std::optional<MaterializedViewResolution> resolveMaterializedView(
        const std::string& dbname, const std::string& schemaName,
        const std::string& relationName);
    bool isMaterializedView(const std::string& dbname, const std::string& viewname) const;
    std::string getMaterializedViewSQL(const std::string& dbname, const std::string& viewname) const;
    std::vector<std::string> getMaterializedViewNames(const std::string& dbname) const;
    DBStatus dropMaterializedView(const std::string& dbname, const std::string& viewname);

    // Stored procedures
    struct ProcParam {
        std::string name;
        std::string mode; // "IN", "OUT", "INOUT"
        std::string type;
    };
    DBStatus createProcedure(const std::string& dbname, const std::string& procname,
                             const std::vector<ProcParam>& params,
                             const std::vector<std::string>& statements,
                             bool replace = false, const std::string& schema = "public");
    DBStatus dropProcedure(const std::string& dbname, const std::string& procname,
                           const std::string& schema = "public");
    bool procedureExists(const std::string& dbname, const std::string& procname,
                         const std::string& schema = "public") const;
    std::vector<std::string> getProcedureStatements(const std::string& dbname,
                                                     const std::string& procname,
                                                     const std::string& schema = "public") const;
    std::vector<ProcParam> getProcedureParams(const std::string& dbname,
                                               const std::string& procname,
                                               const std::string& schema = "public") const;
    std::vector<std::string> getProcedureNames(const std::string& dbname,
                                               const std::string& schema = "public") const;

    // Complete native namespace operations. Unlike createTable(), these own
    // catalog identity/dependencies and statement-level physical rollback.
    DBStatus createSchema(const std::string& dbname, const std::string& schemaname);
    DBStatus dropSchema(const std::string& dbname, const std::string& schemaname, bool cascade);
    // Physical marker primitives for the namespace owner/DDL undo only.
    DBStatus createSchemaMarker(const std::string& dbname, const std::string& schemaname);
    DBStatus dropSchemaMarker(const std::string& dbname, const std::string& schemaname);
    DBStatus renameSchema(const std::string& dbname, const std::string& oldname,
                          const std::string& newname);
    bool schemaExists(const std::string& dbname, const std::string& schemaname) const;
    std::function<ExpressionCollation(const std::string&)> freezeExpressionCollations(
        const std::string& dbname) const;
    std::vector<std::string> getSchemaNames(const std::string& dbname) const;
    std::vector<std::string> getTablesInSchema(const std::string& dbname,
                                               const std::string& schemaname) const;
    // Sequence reset (for TRUNCATE RESTART IDENTITY)
    void resetSequence(const std::string& dbname, const std::string& tablename,
                       const std::string& colname, int64_t val = 1);
    // Schema relocation is unsupported until catalog and physical files can
    // be moved transactionally within the same database.
    DBStatus alterTableSetSchema(const std::string& dbname, const std::string& tablename,
                                 const std::string& targetSchema);

    // Domain support
    struct DomainInfo {
        std::string name;
        std::string baseType;
        std::string defaultValue;
        std::string checkExpr;
        std::string constraintName;
        // Logical declaration flags; the physical Column format is unchanged.
        bool hasDefault = false;
        bool notNull = false;
        // D3 stores the domain's own creation-time inherited default. An
        // absent resolved default is a barrier, not live parent fallback.
        // Legacy D2 records retain their historical ancestry behavior.
        bool defaultResolved = false;
    };
    struct DomainAncestry {
        std::string name;
        std::string baseType;
        std::string defaultValue;
        bool hasDefault = false;
        bool notNull = false;
        std::vector<DomainInfo> domains; // outermost -> innermost
    };
    DBStatus createDomain(const std::string& dbname, const DomainInfo& info);
    DBStatus alterDomain(const std::string& dbname, const std::string& name,
                         const DomainInfo& info);
    DBStatus dropDomain(const std::string& dbname, const std::string& name);
    DomainInfo getDomain(const std::string& dbname, const std::string& name) const;
    // Pure, bounded metadata lookup. No catalog allocation or query execution.
    DomainAncestry resolveDomainAncestry(const std::string& dbname,
                                        const std::string& name) const;
    // Apply constraints to an already converted whole array. The caller owns
    // the actual declaration and value. Runtime SQL errors propagate intact.
    void validateScalarDomainValue(const std::string& dbname,
                                   const DomainAncestry& ancestry, const ExprValue& value);
    void validateArrayDomainValue(const std::string& dbname,
                                  const DomainAncestry& ancestry,
                                  const ExprValue& value,
                                  const DatumMetadataContext& metadata);
    std::vector<std::string> getDomainNames(const std::string& dbname) const;

    // Composite types (ROW types)
    struct CompositeType {
        std::string name;
        std::vector<std::pair<std::string, std::string>> fields; // (fieldName, fieldType)
        // Empty together means an old physical-only record. Never recover
        // a namespace by splitting its decoded physical name on a dot.
        std::string schema;
        std::string localName;
        // Earlier untagged widths, each a prefix of the longest untagged layout.
        std::vector<uint16_t> previousWidths;
        // When a stored field is first removed, publish the untagged slot
        // order followed by the new layout. New values identify an immutable
        // layout by index. Positions are catalog attnums, never field names.
        std::vector<std::vector<uint16_t>> slotLayouts;
        std::optional<uint16_t> embeddedLegacyGeneration;
        // Arrays may first be used after ordinary nested rows have evolved.
        std::optional<uint16_t> arrayLegacyGeneration;
    };
    DBStatus createCompositeType(const std::string& dbname, const CompositeType& ct);
    DBStatus alterCompositeType(const std::string& dbname, const std::string& name,
                                const CompositeType& ct);
    DBStatus dropCompositeType(const std::string& dbname, const std::string& name);
    CompositeType getCompositeType(const std::string& dbname, const std::string& name) const;
    std::vector<std::string> getCompositeTypeNames(const std::string& dbname) const;
    bool isCompositeType(const std::string& dbname, const std::string& name) const;

    // Enum types
    struct EnumType {
        std::string name;
        std::vector<std::string> labels;
    };
    DBStatus createEnumType(const std::string& dbname, const EnumType& et);
    DBStatus dropEnumType(const std::string& dbname, const std::string& name);
    // Replace an existing enum type's label set (used by ALTER TYPE ... ADD/RENAME VALUE).
    DBStatus updateEnumType(const std::string& dbname, const EnumType& et);
    EnumType getEnumType(const std::string& dbname, const std::string& name) const;
    std::vector<std::string> getEnumTypeNames(const std::string& dbname) const;

    // Table inheritance: get all direct child table names for a parent table
    std::vector<std::string> getInheritedChildren(const std::string& dbname,
                                                   const std::string& parentName) const;

    // User-defined functions (simple expression-based)
    struct UDFInfo {
        std::string name;
        std::string paramName; // single-param compat
        std::string expression;
        std::vector<std::string> paramNames; // multi-param support
        std::vector<std::string> paramTypes; // multi-param support
        char provolatile = 'v'; // i=immutable, s=stable, v=volatile
        std::string language;   // "sql" (default) or "plpgsql"
        std::string returnType = "text"; // declared scalar result type
        bool strict = false;    // RETURNS NULL ON NULL INPUT
        uint32_t oid = 0;
        std::string schema;
        std::vector<uint32_t> paramTypeOids;
        uint32_t returnTypeOid = 0;
    };
    DBStatus createUDF(const std::string& dbname, const std::string& funcname,
                       const std::string& param, const std::string& expression,
                       char provolatile = 'v',
                       const std::string& language = "sql",
                       const std::string& returnType = "text",
                       const std::string& paramType = "",
                       bool strict = false,
                       bool replace = false,
                       const std::string& schema = "public",
                       uint32_t routineOid = 0);
    DBStatus createUDF(const std::string& dbname, const std::string& funcname,
                       const std::vector<std::string>& params,
                       const std::vector<std::string>& types,
                       const std::string& expression,
                       char provolatile = 'v',
                       const std::string& language = "sql",
                       const std::string& returnType = "text",
                       bool strict = false,
                       bool replace = false,
                       const std::string& schema = "public",
                       uint32_t routineOid = 0);
    DBStatus dropUDF(const std::string& dbname, const std::string& funcname,
                     const std::string& schema = "public");
    bool udfExists(const std::string& dbname, const std::string& funcname,
                    const std::string& schema = "public") const;
    UDFInfo getUDF(const std::string& dbname, const std::string& funcname,
                   const std::string& schema = "public") const;
    std::vector<UDFInfo> getUDFOverloads(const std::string& dbname,
        const std::string& funcname,const std::string& schema = "public") const;
    UDFInfo getUDFBySignature(const std::string& dbname,const std::string& funcname,
        const std::vector<uint32_t>& inputs,const std::string& schema = "public") const;
    DBStatus dropUDFBySignature(const std::string& dbname,const std::string& funcname,
        const std::vector<uint32_t>& inputs,const std::string& schema = "public");
    UDFInfo moveUDF(const std::string& dbname,const std::string& funcname,
        const std::vector<uint32_t>& inputs,const std::string& schema,
        const std::string& newName,const std::string& newSchema);
    bool callUDFDefinition(const std::string& dbname,const UDFInfo& function,
        const std::vector<std::string>& values,std::string& result,
        bool* returnIsNull = nullptr,const std::vector<bool>* nulls = nullptr,
        std::optional<ExprValue>* owningReturn = nullptr) const;
    // Invoke a stored UDF with literal argument values.  Dispatches to the
    // PL/pgSQL interpreter or the SQL-expression evaluator; used by trigger
    // EXECUTE FUNCTION actions and any other host-side call sites.
    // Returns true on success and sets returnValue.
    bool callUDF(const std::string& dbname, const std::string& funcname,
                 const std::vector<std::string>& argValues,
                 std::string& returnValue,
                 bool* returnIsNull = nullptr,
                 const std::vector<bool>* argNulls = nullptr,
                 const std::string& schema = "public") const;
    // Trigger context for EXECUTE FUNCTION actions: pre-bound interpreter
    // variables (NEW.col / OLD.col flattened to "new.col" style keys, plus
    // tg_name / tg_op / ... diagnostics).
    struct TriggerCtx {
        std::map<std::string, std::string> vars;
        // Transition tables: logical name -> column/value row maps, staged by
        // the engine for statement-level triggers and materialized as session
        // temp tables by the executor before the action runs.
        std::map<std::string, std::vector<std::map<std::string, std::string>>> transitionRows;
        std::map<std::string, TriggerTransitionRelationPtr> namedTransitionRows;
        std::set<std::string> nullVars;
        bool hasOld = false;
        bool hasNew = false;
        // Set only around a synchronous BEFORE ROW call that consumes its result.
        const TableSchema* beforeRowTable = nullptr;
        PlPgsqlTriggerResult* beforeRowResult = nullptr;
        bool empty() const { return vars.empty() && transitionRows.empty() && namedTransitionRows.empty() && nullVars.empty(); }
    };
    bool callUDFWithCtx(const std::string& dbname, const std::string& funcname,
                        const std::vector<std::string>& argValues,
                        const TriggerCtx& ctx,
                        std::string& returnValue,
                        bool* returnIsNull = nullptr,
                        const std::vector<bool>* argNulls = nullptr,
                        bool* routineExists = nullptr) const;
    // Installed before backend threads start. Stored-function SQL executes
    // through the embedding dispatcher's query boundary, with structured
    // values/NULLs rather than formatted CLI text. Native users without a
    // dispatcher retain the checked standalone SELECT subset.
    using PlPgsqlQueryExecutor = std::function<PlPgsqlQueryResult(
        const std::string& dbname, const std::string& sql,
        const PlPgsqlQueryOptions& options)>;
    void setPlpgsqlQueryExecutor(PlPgsqlQueryExecutor executor) {
        plpgsqlQueryExecutor_ = std::move(executor);
    }
    // Native embeddings may own ordinary scalar-query execution as well as
    // routine SPI. A physical prepared-cursor fallback must not replace that
    // explicitly installed host. Installation still precedes backend threads.
    bool hasPlpgsqlQueryExecutor() const noexcept {
        return static_cast<bool>(plpgsqlQueryExecutor_);
    }
    PlPgsqlQueryResult plpgsqlQuery(const std::string& dbname,
                                   const std::string& sql,
                                   const PlPgsqlQueryOptions& options = {}) const;
    PlPgsqlQueryResult plpgsqlQueryPrepared(const std::string& dbname,
        const std::string& sql, const std::vector<QueryBindingDatum>& bindings,
        const PlPgsqlQueryOptions& options = {}) const;
    // Metadata-only preparation shared by ordinary queries and routine SPI.
    // This never executes SQL, changes command IDs, or refreshes ReadView.
    // Pure copied-catalog declarations for an existing legacy expression owner.
    DatumMetadataContextPtr prepareDatumMetadataContext(const std::string& dbname,
        const std::string& physicalTable = "") const;
    PreparedQuery prepareBoundQuery(const std::string& dbname,
        const std::string& sql,
        const std::vector<QueryBindingDatum>& bindings = {},
        bool finalizeUnknownOutput = false,
        const std::function<std::optional<QueryRelationMetadata>(const std::string&)>&
            queryRelations = {}) const;
    PreparedQuery bindResultDescription(const std::string& dbname, const std::string& sql,
        ParseResult parsed, const std::vector<QueryBindingDatum>& bindings) const;
    PreparedAssignmentQuery prepareBoundAssignmentQuery(const std::string& dbname,
        const std::string& sql, const std::vector<QueryRelationMetadata>& outer,
        const QueryRowDescriptor& targets) const;
    // Describe only original RETURNING output declarations. This never
    // prepares mutation inputs, opens a row source or returns an executable
    // partial graph. Unsupported declaration scopes throw 0A000.
    QueryRowDescriptor prepareReturningDeclaration(const std::string& dbname,
        const std::string& sql, const std::vector<QueryBindingDatum>& bindings = {},
        std::vector<QueryReturningOrigin>* origins = nullptr) const;
    // Namespace validation only: no expression/type/input planning or execution.
    bool validateReturningNamespace(const std::string& dbname,const std::string& sql) const;
    // Pure provider ownership probe. It resolves routine identity only;
    // argument binding/errors remain at the whole-query analysis boundary.
    bool ownsPreparedSetReturningCall(const std::string& dbname,
        const FunctionCallExpr* function) const;
    // Execute a prepared ordinary child under the caller's statement/view,
    // not routine SPI. Cardinality, exact SQL NULL, and errors stay typed.
    ExprValue executeScalarSubquery(const std::string& dbname,
        const std::string& sql) const;
    ExprValue executeScalarSubquery(const std::string& dbname,
        const std::string& legacySql, std::shared_ptr<PreparedQuery> query,
        const Stmt* statement, const RowContext& row) const;
    std::vector<std::string> getUDFNames(const std::string& dbname) const;
    // Explicit canonical namespace; decoded routine names may contain dots.
    std::vector<std::string> getUDFNames(const std::string& dbname,
                                        const std::string& schema) const;

    // Table-valued functions (return a result set)
    DBStatus createTVF(const std::string& dbname, const std::string& funcname,
                       const std::string& param, const std::string& sql);
    DBStatus dropTVF(const std::string& dbname, const std::string& funcname);
    bool tvfExists(const std::string& dbname, const std::string& funcname) const;
    std::string getTVFSQL(const std::string& dbname, const std::string& funcname) const;
    std::string getTVFParam(const std::string& dbname, const std::string& funcname) const;
    std::vector<std::string> getTVFNames(const std::string& dbname) const;

    // Buffer pool stats (aggregated across all open tables and indexes)
    struct BufferPoolStats {
        size_t totalHits = 0;
        size_t totalMisses = 0;
        double hitRate = 0.0;
    };
    BufferPoolStats getBufferPoolStats() const;

    // Buffer cache entries (for pg_buffercache virtual table)
    struct BufferCacheEntry {
        std::string relname;  // table name or index name
        uint32_t pageId;
        bool dirty;
        int pinCount;
    };
    std::vector<BufferCacheEntry> getBufferCacheEntries() const;

    // Storage size helpers
    uint32_t tableNumPages(const std::string& dbname,
                           const std::string& tablename) const;

    // Background workers (walwriter / bgwriter / checkpointer)
    void setBackgroundIntervals(uint32_t loopDelayMs, uint32_t checkpointIntervalMs);
    void wakeBackgroundWorker();

    // Statistics
    struct ColumnStats {
        size_t cardinality = 0;
        // Number of NULL (empty-coded) values seen by ANALYZE; feeds
        // IS NULL / IS NOT NULL selectivity (pg null_frac * rows).
        size_t nullCount = 0;
        std::string minVal;
        std::string maxVal;
        // Equi-depth histogram: each bucket is (low, high) boundary
        std::vector<std::pair<std::string, std::string>> histogram;
        // Most Common Values: (value, frequency), top-N
        std::vector<std::pair<std::string, size_t>> mcv;
        // The table row estimate can be refreshed independently of this column.
        std::optional<size_t> analyzedRows;
    };
    struct TableStats {
        size_t rowCount = 0;
        std::map<std::string, ColumnStats> colStats;
        // Multi-column stats: key = "col1,col2", value = joint stats
        std::map<std::string, ColumnStats> multiColStats;
    };
    bool analyzeTable(const std::string& dbname, const std::string& tablename,
                      const std::vector<std::string>& columns = {});
    // pg_stats/pg_statistic rows (schemaname tablename attname null_frac
    // n_distinct most_common_vals most_common_freqs histogram_bounds) built
    // from persisted ANALYZE statistics.  Empty filter = no restriction.
    std::vector<std::string> getPgStatsRows(const std::string& onlyDb = "",
                                            const std::string& onlyTable = "",
                                            const std::string& onlyColumn = "") const;
    // Full owning pg_stats source for one actual database/catalog generation.
    std::vector<std::vector<ExprValue>> getAnalyzedStatisticsRows(const std::string& dbname) const;
    std::vector<std::vector<ExprValue>> getSequenceRelationRows(const std::string& dbname,
        const std::string& schema, const std::string& name, uint32_t expectedOid) const;
    std::vector<std::vector<ExprValue>> getPgSequences(const std::string& dbname,
        const ClassNameFilter& names) const;
    ExprValue sequenceLastValue(const std::string& dbname, const ExprValue& identity) const;
    // All eight declared pg_sequence values from actual catalog identities
    // and persisted native parameters in this database's read ownership.
    std::vector<std::vector<ExprValue>> getSequenceCatalogRows(
        const std::string& dbname, std::optional<uint32_t> sequenceOid = std::nullopt) const;
    std::vector<std::vector<ExprValue>> getInformationSchemaSequences(
        const std::string& dbname, const ClassNameFilter& names) const;
    // Optional planner evidence, with current logical/physical declaration
    // validation. Returned columns own their immutable decoded generation.
    std::shared_ptr<const analyzed_statistics::Column> getAnalyzedColumnStatistics(
        const std::string& dbname, const std::string& table, const std::string& column) const;
    // One immutable statistics generation per lookup. Results correspond
    // to the requested columns in order, with null for unavailable evidence.
    std::vector<std::shared_ptr<const analyzed_statistics::Column>> getAnalyzedColumnStatisticsBatch(
        const std::string& dbname, const std::string& table, const std::vector<std::string>& columns) const;
    // Canonicalize a tsvector literal (used by to_tsvector and insert paths).
    bool normalizeTsVectorText(const std::string& in, std::string& out) const;
    // ---- PL/pgSQL support (helpers for the plpgsql interpreter) ----
    // Execute one SQL statement through the DDL/DML executor bridge.
    // Returns (ok, rowsAffected) — ok=false on any execution error.
    std::pair<bool, size_t> plpgsqlExecSql(const std::string& dbname,
                                           const std::string& sql,
                                           Session* session);
    // Run "SELECT <list> ..." and bind the single result row's values to
    // intoVars (by position).  Returns 0 ok, 1 no row, 2 error.  Supports
    // scalar expressions and single-table FROM ... WHERE forms.
    int plpgsqlSelectInto(const std::string& dbname,
                          const std::string& selectList,
                          const std::string& fromClause,
                          const std::string& whereClause,
                          const std::vector<std::string>& intoVars,
                          std::map<std::string, std::string>& vars,
                          std::set<std::string>* nullVars = nullptr);
    bool analyzeMultiColumn(const std::string& dbname, const std::string& tablename,
                            const std::vector<std::string>& colnames);
    // Functional dependency degrees for CREATE STATISTICS (dependencies kind).
    // Returns map keyed "left=>right" → degree in [0,1] for every ordered pair of
    // the given columns. degree(a=>b) = (rows consistent with a determining b) /
    // rowCount, i.e. sum over a-groups of the most frequent b-count, divided by
    // total rows (PostgreSQL's pg_dependencies degree).
    std::map<std::string, double> computeFunctionalDependencies(
        const std::string& dbname, const std::string& tablename,
        const std::vector<std::string>& colnames) const;
    // ndistinct: distinct value counts per column and for the full column group
    // (pg_ndistinct flavor). Keys are single column names plus a comma-joined
    // group key for the whole set.
    std::map<std::string, int64_t> computeNDistinct(
        const std::string& dbname, const std::string& tablename,
        const std::vector<std::string>& colnames) const;
    // mcv: most-common combinations of the column group with their counts,
    // sorted by frequency descending, truncated to topN.
    std::vector<std::pair<std::string, int64_t>> computeMCVCombinations(
        const std::string& dbname, const std::string& tablename,
        const std::vector<std::string>& colnames, size_t topN) const;
    size_t getTableRowCount(const std::string& dbname, const std::string& tablename) const;
    // Distinguish missing ANALYZE evidence from a stored count of zero.
    bool tryGetTableRowCount(const std::string& dbname, const std::string& tablename,
                             size_t& rows) const;
    ColumnStats getColumnStats(const std::string& dbname, const std::string& tablename,
                                const std::string& colname) const;
    ColumnStats getMultiColumnStats(const std::string& dbname, const std::string& tablename,
                                     const std::string& colKey) const;

    // Data operations
    // SQL-facing mutation values keep NULL separate from both an empty
    // string and the ordinary four-character text "NULL".  A missing key
    // still means DEFAULT (INSERT) or leave unchanged (UPDATE).
    using SqlCell = std::optional<std::string>;
    using SqlRow = std::map<std::string, SqlCell>;
    // Optional actual generated values, produced at the original extraction
    // site. No map or value owner exists on the default-null output path.
    using OwningSqlRow = std::map<std::string, ExprValue>;
    struct OwningRowImage {
        OwningSqlRow oldRow;
        OwningSqlRow newRow;
    };
    using OwningRowImagePtr = std::shared_ptr<const OwningRowImage>;
    using OwningMutationRows = std::vector<OwningRowImagePtr>;
    struct UpdateRowImage {
        SqlRow oldRow;
        SqlRow newRow;
    };
    enum class IdentityOverride {
        None,
        System,
        User,
    };
    using SqlUpdateResolver = std::function<bool(
        const SqlRow&, SqlRow&)>;
    using SqlUpdateMatcher = std::function<bool(const SqlRow&)>;
    using SqlDeleteMatcher = std::function<bool(const SqlRow&)>;
    // Called with the stored NEW row after integrity checks and before AFTER
    // triggers. Throwing rejects the owning SQL statement.
    using SqlNewRowCheck = std::function<void(const SqlRow&)>;
    // A pure necessary predicate for an ordinary UPDATE's heap scan. The
    // typed matcher remains authoritative, including after a row-lock wait.
    struct IntegerHeapEqualityCandidate {
        size_t columnOrdinal = 0;
        std::string columnName;
        std::string declaredType;
        uint64_t physicalRelationId = 0;
        int64_t value = 0;
    };
    struct IntegerPrimaryKeyMutationRange {
        uint64_t physicalRelationId;
        size_t columnOrdinal;
        std::vector<std::pair<int64_t, int64_t>> intervals;
    };
    class MergeTargetLocks {
        friend class StorageEngine;
        std::string database_, relation_;
        uint64_t relationId_ = 0;
        uint64_t transactionId_ = 0;
        std::set<int64_t> rids_;
    };
    struct MergeTargetChange {
        int64_t original;
        std::optional<int64_t> successor;
        SqlRow row;
        bool modifiedByCurrentTransaction = false;
    };
    DBStatus lockMergeTargets(const std::string& dbname, const std::string& tablename,
        uint64_t relationId, const std::set<int64_t>& candidates,
        MergeTargetLocks& locked, std::vector<MergeTargetChange>& changes);
    class LockedInsertConflictRow {
        friend class StorageEngine;
        std::string database_, relation_;
        uint64_t relationId_ = 0;
        uint64_t transactionId_ = 0;
        int64_t rid_ = -1;
        SqlRow values_;
    public:
        const SqlRow& values() const { return values_; }
    };
    struct JoinedSourceKeyProbe {
        using Visitor = std::function<bool(size_t, const std::map<std::string, std::string>&)>;
        std::function<bool(const Visitor&)> visit;
        // Published only after checking every probe against the statement snapshot.
        std::map<int64_t, std::vector<size_t>> sourceOrdinals;
    };
    // An inherited UPDATE/DELETE has one statement owner and may write
    // several relations. Those writes can hand back owning AFTER ROW events
    // so they run at the end of the logical statement, not after each table.
    struct SqlInheritedTriggerQueue {
        struct Invocation {
            std::string action;
            TriggerCtx context;
            int64_t rowId = -1;
        };
        std::vector<Invocation> afterRows;
    };
    // The physical target occurrence remains distinct even when two tuples
    // have identical nullable values. Optional callbacks preserve the legacy
    // mutation path (RLS/FKs/triggers/locks/indexes) and are never inherited by
    // referential actions on other relations.
    struct SqlMutationCallbacks {
        std::function<bool(int64_t, const SqlRow&)> matches;
        std::function<bool(int64_t, const SqlRow&, SqlRow&)> resolve;
        std::function<void(int64_t, const SqlRow&, const SqlRow&)> observed;
        // A target-only UPDATE may deliver each completed row before
        // examining the next candidate. False ends the statement's row loop.
        std::function<bool(const SqlRow&, const SqlRow&, const OwningRowImagePtr&)> receiveUpdatedRow;
        std::function<bool(const SqlRow&, const OwningRowImagePtr&)> receiveDeletedRow;
        std::function<void(int64_t)> suppressedUpdate;
        size_t* suppressedDeletes = nullptr;
        // An actual typed assignment producer may retain already converted
        // array-domain values for this row alongside their physical text.
        std::function<bool(int64_t, const SqlRow&, SqlRow&, OwningSqlRow&)> resolveArrayDomains;
        // The matcher and callbacks can run on the current version of a row
        // after waiting. Cached source matches or old RIDs cannot opt in.
        bool recheckOnConcurrentUpdate = false;
        // Recheck a joined target against its original source matches and
        // transfer the qualifying match from the old RID to the locked RID.
        std::function<bool(int64_t, int64_t, const SqlRow&)> recheckJoinedTarget;
        // Necessary target-key comparisons for a joined mutation.
        std::vector<std::string> targetPrimaryKeyProbe;
        // On a proven miss, one visible target would still demand the whole
        // source. Only a reader that materializes on first demand can opt in.
        std::function<void()> materializeJoinedSource;
        // Visit complete target keys in the materialized source. Either
        // side may decline the probe and reuse those rows in the full join.
        JoinedSourceKeyProbe* joinedSourceKeyProbe = nullptr;
        std::optional<IntegerHeapEqualityCandidate> integerHeapEquality;
        SqlNewRowCheck checkNewRow;
        std::optional<IntegerPrimaryKeyMutationRange> integerPrimaryKeyRange;
        const MergeTargetLocks* mergeLocks = nullptr;
        const std::set<int64_t>* mergeTargetRids = nullptr;
        const LockedInsertConflictRow* insertConflictRow = nullptr;
        // A bound ordinary UPDATE supplies every column named by its
        // assignments, predicate and result. Its callbacks and result
        // consumer accept sparse rows and cannot inspect any other column.
        std::optional<std::set<std::string>> updateColumnDemand;
        SqlInheritedTriggerQueue* inheritedTriggerQueue = nullptr;
        // A standalone SQL UPDATE owns statement-level trigger timing.
        // Physical writes for cascades, MERGE and conflict handling do not.
        bool ownsUpdateStatementTriggers = false;
        // Bound, row-local WHERE condition. The statement owns the lookup
        // and its expressions until the synchronous write returns.
        const BoundStoredRecordArrayLookup* recordArrayLookup = nullptr;
    };

    using UpdateResolver = std::function<bool(
        const std::map<std::string, std::string>&,
        std::map<std::string, std::string>&)>;
    using UpdateMatcher = std::function<bool(
        const std::map<std::string, std::string>&)>;
    using DeleteMatcher = std::function<bool(
        const std::map<std::string, std::string>&)>;
    // Optional mutation row images use the same boundary convention as DML
    // input: physical SQL NULL is "NULL"; a stored empty string stays empty.
    DBStatus insert(const std::string& dbname, const std::string& tablename,
                    const std::map<std::string, std::string>& values,
                    std::vector<std::map<std::string, std::string>>* insertedRows = nullptr,
                    IdentityOverride identityOverride = IdentityOverride::None,
                    OwningMutationRows* owningRows = nullptr,
        bool deferVirtualInputs = false);
    struct CopyInputOrder;
    struct InsertTriggerStatement;
    // The rejected candidate in constraint order, never data from the
    // conflicting heap tuple. The SQL layer checks access before display.
    struct InsertKeyConflict {
        std::string constraint;
        std::vector<std::string> columns;
        std::vector<std::string> values;
    };

    // A statement can keep the target definition for successive rows while
    // it owns the database's shared metadata fence.
    class InsertBatchSchema {
        friend class StorageEngine;
        friend class DdlTransaction;
        const StorageEngine* engine_ = nullptr;
        uint64_t xid_ = 0;
        uint32_t commandId_ = 0;
        uint64_t revision_ = 0;
        TableSchema table_;
        std::optional<std::vector<std::string>> bloomColumns_;
        std::optional<uint64_t> emptyPublicationGeneration_;
        std::optional<uint64_t> emptySpecializedGeneration_;
        bool materializedPopulation_ = false;
        bool statementHandlesFailure_ = false;
        bool rowSuppressed_ = false;
        std::optional<InsertKeyConflict> keyConflict_;
        friend class CopyRowWriter;
        bool bufferCopy_ = false;
        size_t copyBytes_ = 0;
        std::vector<std::string> copyTuples_;
        std::shared_ptr<InsertTriggerStatement> triggerStatement_;

    public:
        explicit InsertBatchSchema(bool statementHandlesFailure = false)
            : statementHandlesFailure_(statementHandlesFailure) {}
        bool rowSuppressed() const { return rowSuppressed_; }
        const InsertKeyConflict* keyConflict() const {
            return keyConflict_ ? &*keyConflict_ : nullptr;
        }
    };
    // The logical INSERT calls these around its source and physical writes.
    // Embedded, replacement, and conflict-update writers retain their own path.
    bool beginInsertStatementTriggers(const std::string& database, const TableSchema&, InsertBatchSchema&,
                                      SqlInheritedTriggerQueue* mergeQueue = nullptr);
    void finishInsertStatementTriggers(InsertBatchSchema&, bool reachedEnd = true);
    struct InsertConflictTarget {
        uint64_t relationId = 0;
        std::vector<size_t> columns;
        std::string constraintName;
        bool skipped = false;
        bool lockForUpdate = false;
        std::optional<LockedInsertConflictRow> lockedUpdate;
        std::vector<std::string> partialPredicates;
    };
    // Optional conflictingRow is cleared on entry. On DUPLICATE_KEY it owns
    // the rejected candidate's normalized base/stored values, including real
    // defaults and identities; virtual columns keep their separate read owner.
    // It is never an inserted/RETURNING row and is only valid for that status.
    DBStatus insertRow(const std::string& dbname,
                       const std::string& tablename,
                       const SqlRow& values,
                       std::vector<SqlRow>* insertedRows = nullptr,
                       IdentityOverride identityOverride = IdentityOverride::None,
                    OwningMutationRows* owningRows = nullptr,
        bool deferVirtualInputs = false,
        SqlRow* conflictingRow = nullptr,
        const OwningSqlRow* arrayDomainInputs = nullptr,
        const CopyInputOrder* copyInput = nullptr,
        const SqlNewRowCheck* checkNewRow = nullptr,
        InsertBatchSchema* batchSchema = nullptr,
        InsertConflictTarget* conflictArbiter = nullptr);
    // INSERT INTO t DEFAULT VALUES — uses column defaults or NULL.
    DBStatus insertDefaultValues(const std::string& dbname,
                                 const std::string& tablename,
                                 const TableSchema& tbl,
                                 std::vector<std::map<std::string, std::string>>* insertedRows = nullptr,
                                 OwningMutationRows* owningRows = nullptr,
        bool deferVirtualInputs = false);
    DBStatus update(
        const std::string& dbname, const std::string& tablename,
        const std::map<std::string, std::string>& updates,
        const std::vector<std::string>& conditions,
        std::vector<std::map<std::string, std::string>>* updatedRows = nullptr,
        const UpdateResolver& updateResolver = {},
        const UpdateMatcher& updateMatcher = {});
    DBStatus update(
        const std::string& dbname, const std::string& tablename,
        const std::map<std::string, std::string>& updates,
        const std::vector<std::string>& conditions,
        std::vector<std::map<std::string, std::string>>* updatedRows,
        const UpdateResolver& updateResolver,
        const UpdateMatcher& updateMatcher,
        size_t* affectedRows);
    DBStatus update(
        const std::string& dbname, const std::string& tablename,
        const std::map<std::string, std::string>& updates,
        const std::vector<std::string>& conditions,
        std::vector<std::map<std::string, std::string>>* updatedRows,
        const UpdateResolver& updateResolver,
        const UpdateMatcher& updateMatcher,
        size_t* affectedRows,
        std::vector<UpdateRowImage>* rowImages,
        OwningMutationRows* owningRows = nullptr,
        bool deferVirtualInputs = false);
    DBStatus updateRows(
        const std::string& dbname, const std::string& tablename,
        const SqlRow& updates, const std::vector<std::string>& conditions,
        std::vector<SqlRow>* updatedRows = nullptr,
        const SqlUpdateResolver& updateResolver = {},
        const SqlUpdateMatcher& updateMatcher = {});
    DBStatus updateRows(
        const std::string& dbname, const std::string& tablename,
        const SqlRow& updates, const std::vector<std::string>& conditions,
        std::vector<SqlRow>* updatedRows,
        const SqlUpdateResolver& updateResolver,
        const SqlUpdateMatcher& updateMatcher,
        size_t* affectedRows);
    DBStatus updateRows(
        const std::string& dbname, const std::string& tablename,
        const SqlRow& updates, const std::vector<std::string>& conditions,
        std::vector<SqlRow>* updatedRows,
        const SqlUpdateResolver& updateResolver,
        const SqlUpdateMatcher& updateMatcher,
        size_t* affectedRows,
        std::vector<UpdateRowImage>* rowImages,
        const SqlMutationCallbacks* mutationCallbacks = nullptr,
        OwningMutationRows* owningRows = nullptr,
        bool deferVirtualInputs = false);
    DBStatus remove(
        const std::string& dbname, const std::string& tablename,
        const std::vector<std::string>& conditions,
        std::vector<std::map<std::string, std::string>>* deletedRows = nullptr,
        const DeleteMatcher& deleteMatcher = {});
    DBStatus remove(
        const std::string& dbname, const std::string& tablename,
        const std::vector<std::string>& conditions,
        std::vector<std::map<std::string, std::string>>* deletedRows,
        const DeleteMatcher& deleteMatcher,
        size_t* affectedRows);
    DBStatus removeRows(
        const std::string& dbname, const std::string& tablename,
        const std::vector<std::string>& conditions,
        std::vector<SqlRow>* deletedRows = nullptr,
        const SqlDeleteMatcher& deleteMatcher = {});
    DBStatus removeRows(
        const std::string& dbname, const std::string& tablename,
        const std::vector<std::string>& conditions,
        std::vector<SqlRow>* deletedRows,
        const SqlDeleteMatcher& deleteMatcher,
        size_t* affectedRows,
        const SqlMutationCallbacks* mutationCallbacks = nullptr,
        OwningMutationRows* owningRows = nullptr,
        bool deferVirtualInputs = false);
    struct OrderBySpec {
        std::string colName;
        bool ascending = true;
        // For ORDER BY expression support (e.g., ORDER BY length(name))
        std::string exprFunc = "";   // e.g., "length", "add", "sub"
        std::string exprArg = "";    // e.g., "name"
        std::string exprArg2 = "";   // second operand for arithmetic (e.g., "1" for age + 1)
        std::string expressionSql; // Parsed SQL for supported general scalar sort keys
        // Prepared source/routine/operand identity; never an evaluated value.
        std::string expressionIdentity;
        bool isExpression = false;
        bool nullsFirst = false;  // NULLS FIRST / NULLS LAST
        bool hasExplicitNullOrder = false;
        std::string collation = "";    // explicit override; empty uses SQL default
    };
    struct RowLockOptions {
        bool shared;
        std::optional<size_t> maxRows;
    };
    std::vector<std::string> query(const std::string& dbname, const std::string& tablename,
                                   const std::vector<std::string>& conditions,
                                   const std::set<std::string>& selectCols,
                                   const std::vector<OrderBySpec>& orderBy = {},
                                   bool forUpdate = false,
                                   bool noWait = false,
                                   bool skipLocked = false,
                                   int timezoneOffsetMinutes = 0,
                                   const std::vector<std::string>& distinctOnCols = {});
    // Transitional structured result for the plain-table query path.  The
    // formatted rows remain available to CLI/internal callers, while wire
    // callers can consume exact cells and a separate SQL NULL bitmap.
    std::vector<std::string> query(
        const std::string& dbname, const std::string& tablename,
        const std::vector<std::string>& conditions,
        const std::set<std::string>& selectCols,
        const std::vector<OrderBySpec>& orderBy,
        bool forUpdate, bool noWait, bool skipLocked,
        int timezoneOffsetMinutes,
        const std::vector<std::string>& distinctOnCols,
        std::vector<std::vector<std::string>>* structuredRows,
        std::vector<std::vector<bool>>* structuredNulls,
        std::vector<int64_t>* structuredRowIds = nullptr,
        // Data-only transport for a caller that reads virtual inputs lazily.
        // Width/real occurrence/presence are carried independently of NULLs.
        const GeneratedRelationPtr& generatedDeclaration = {},
        std::vector<std::vector<ExprValue>>* generatedInputs = nullptr,
        // Metadata only: raw stored-reference roles in output schema order.
        std::vector<StoredReferenceOutputRole>* storedOutputRoles = nullptr,
        // When provided, a row qualifies if any conjunction matches.
        const std::vector<std::vector<std::string>>& conditionAlternatives = {},
        const RowLockOptions& rowLock = {});

    // Scalar function expression for queryExpr
    struct SelectExpr {
        std::string displayName;
        bool isScalar = false;
        std::string funcName;
        std::vector<std::string> funcArgs;
        std::string colName;
        std::string sessionUser; // filled for current_user / session_user pseudo-functions
    };
    struct QueryExprExecutionOptions {
        // Result projection demand, after qualification and required sorts.
        // nullopt means unbounded; zero means no execution is demanded.
        std::optional<size_t> maxProjectionRows;
        // Volatile expressions which must remain above a physical-key Sort.
        // Other result expressions may be evaluated below Sort and their
        // errors must not disappear just because the receiver stops early.
        std::set<size_t> deferredSortProjections;
        // OR alternatives are matched/deduplicated before projection so a
        // receiver cap does not accidentally apply separately per branch.
        std::vector<std::vector<std::string>> conditionAlternatives;
        // Actual decoded visible range for aggregate argument preparation:
        // an explicit SQL alias, or an execution-owned inherited CTE alias.
        // Empty retains the physical relation's ordinary visible identity.
        std::string aggregateSourceAlias;
        // Optional observational output only; rows follow the exact existing
        // final sort/slice. Unknown placeholders mark unavailable producers.
        std::vector<std::vector<ExprValue>>* owningRows = nullptr;
        bool* owningRowsComplete = nullptr;
        // Column declarations from the original actual analysis/extractor.
        // No declaration is inferred from rendered cells or user values.
        std::vector<DatumTypePtr>* owningDeclarations = nullptr;
    };
    static QueryExprExecutionOptions defaultQueryExprOptions();
    std::vector<std::string> queryExpr(const std::string& dbname,
                                        const std::string& tablename,
                                        const std::vector<std::string>& conditions,
                                        const std::vector<SelectExpr>& exprs,
                                        const std::vector<OrderBySpec>& orderBy = {},
                                        const QueryExprExecutionOptions& options = defaultQueryExprOptions());
    // Structured counterpart for queryExpr.  It preserves exact scalar
    // cells and carries SQL NULL independently from the display value.
    std::vector<std::string> queryExpr(
        const std::string& dbname, const std::string& tablename,
        const std::vector<std::string>& conditions,
        const std::vector<SelectExpr>& exprs,
        const std::vector<OrderBySpec>& orderBy,
        std::vector<std::vector<std::string>>* structuredRows,
        std::vector<std::vector<bool>>* structuredNulls,
        std::vector<int64_t>* structuredRowIds = nullptr,
        const QueryExprExecutionOptions& options = defaultQueryExprOptions());

    // information_schema virtual tables
    std::vector<std::string> queryInformationSchema(
        const std::string& tablename,
        const std::vector<std::string>& conditions,
        const std::set<std::string>& selectCols,
        const std::vector<OrderBySpec>& orderBy) const;

    // pg_catalog virtual tables (PostgreSQL compatibility)
    std::vector<std::string> queryPgCatalog(
        const std::string& tablename,
        const std::vector<std::string>& conditions,
        const std::set<std::string>& selectCols,
        const std::vector<OrderBySpec>& orderBy) const;

    // Aggregate item with optional FILTER (WHERE ...) clause
    struct AggItem {
        std::string func;
        std::string arg;
        std::vector<std::string> filterConds; // FILTER (WHERE ...) conditions
        std::string orderBy; // inside-call ORDER BY key (string_agg/array_agg input ordering)
        // The SQL planner binds FILTER in the original statement's source scope.
        std::shared_ptr<PreparedQueryExecution> filterExecution{};
        size_t filterTarget = 0;
    };

    // Aggregate query: items = {("count","*"), ("max","score"), ...}
    std::vector<std::string> aggregate(const std::string& dbname, const std::string& tablename,
                                       const std::vector<std::string>& conditions,
                                       const std::vector<AggItem>& items);

    // Group aggregate: GROUP BY groupCol(s) with HAVING filter
    std::vector<std::string> groupAggregate(
        const std::string& dbname, const std::string& tablename,
        const std::vector<std::string>& conditions,
        const std::vector<AggItem>& items,
        const std::vector<std::string>& groupByCols,
        const std::vector<std::string>& havingConds);

    // Grouping Sets / ROLLUP / CUBE aggregate
    std::vector<std::string> groupAggregateSets(
        const std::string& dbname, const std::string& tablename,
        const std::vector<std::string>& conditions,
        const std::vector<AggItem>& items,
        const std::vector<std::string>& allGroupByCols,
        const std::vector<std::vector<std::string>>& groupingSets,
        const std::vector<std::string>& havingConds);

    // Sort result rows by expression (post-query ORDER BY expression)
    std::vector<std::string> sortByExpression(
        const std::string& dbname, const std::string& tablename,
        std::vector<std::string> rows,
        const std::vector<OrderBySpec>& exprSpecs) const;

    // Labels identify FROM occurrences independently of physical storage.
    // Empty labels preserve the legacy table-qualified native API.
    struct JoinRangeNames {
        std::string first;
        std::string second;
        bool encodeColumns;
        JoinRangeNames(std::string left = {}, std::string right = {}, bool encoded = false)
            : first(std::move(left)), second(std::move(right)), encodeColumns(encoded) {}
    };
    // Encoded keys are injective and contain no SQL delimiters, including
    // for delimited columns with spaces, quotes or dots.
    static std::string joinRangeColumnKey(const std::string& range,
                                          const std::string& column,
                                          bool encoded);

    // JOIN query: INNER JOIN two tables on leftCol = rightCol
    std::vector<std::string> join(const std::string& dbname,
                                   const std::string& leftTable,
                                   const std::string& rightTable,
                                   const std::string& leftCol,
                                   const std::string& rightCol,
                                   const std::vector<std::string>& conditions,
                                   const std::set<std::string>& selectCols,
                                   std::vector<std::vector<std::string>>* structuredRows = nullptr,
                                   std::vector<std::vector<bool>>* structuredNulls = nullptr,
                                   const std::vector<std::string>& onConditions = {},
                                   const JoinRangeNames& rangeNames = {},
                                   std::vector<StoredReferenceOutputRole>* storedOutputRoles = nullptr);

    // LEFT JOIN: preserve all left rows, fill NULL for non-matching right
    std::vector<std::string> leftJoin(const std::string& dbname,
                                       const std::string& leftTable,
                                       const std::string& rightTable,
                                       const std::string& leftCol,
                                       const std::string& rightCol,
                                       const std::vector<std::string>& conditions,
                                       const std::set<std::string>& selectCols,
                                       std::vector<std::vector<std::string>>* structuredRows = nullptr,
                                       std::vector<std::vector<bool>>* structuredNulls = nullptr,
                                       const std::vector<std::string>& onConditions = {},
                                       const JoinRangeNames& rangeNames = {},
                                       std::vector<StoredReferenceOutputRole>* storedOutputRoles = nullptr);

    // RIGHT JOIN: preserve all right rows, fill NULL for non-matching left
    std::vector<std::string> rightJoin(const std::string& dbname,
                                        const std::string& leftTable,
                                        const std::string& rightTable,
                                        const std::string& leftCol,
                                        const std::string& rightCol,
                                        const std::vector<std::string>& conditions,
                                        const std::set<std::string>& selectCols,
                                        std::vector<std::vector<std::string>>* structuredRows = nullptr,
                                        std::vector<std::vector<bool>>* structuredNulls = nullptr,
                                        const std::vector<std::string>& onConditions = {},
                                        const JoinRangeNames& rangeNames = {},
                                        std::vector<StoredReferenceOutputRole>* storedOutputRoles = nullptr);

    // FULL OUTER JOIN: union of LEFT and RIGHT JOIN
    std::vector<std::string> fullOuterJoin(const std::string& dbname,
                                            const std::string& leftTable,
                                            const std::string& rightTable,
                                            const std::string& leftCol,
                                            const std::string& rightCol,
                                            const std::vector<std::string>& conditions,
                                            const std::set<std::string>& selectCols,
                                            std::vector<std::vector<std::string>>* structuredRows = nullptr,
                                            std::vector<std::vector<bool>>* structuredNulls = nullptr,
                                            const std::vector<std::string>& onConditions = {},
                                            const JoinRangeNames& rangeNames = {},
                                            std::vector<StoredReferenceOutputRole>* storedOutputRoles = nullptr);

    // CROSS JOIN: cartesian product
    std::vector<std::string> crossJoin(const std::string& dbname,
                                        const std::string& leftTable,
                                        const std::string& rightTable,
                                        const std::vector<std::string>& conditions,
                                        const std::set<std::string>& selectCols,
                                        std::vector<std::vector<std::string>>* structuredRows = nullptr,
                                        std::vector<std::vector<bool>>* structuredNulls = nullptr,
                                        const JoinRangeNames& rangeNames = {},
                                        std::vector<StoredReferenceOutputRole>* storedOutputRoles = nullptr);

    // Transaction operations
    bool inTransaction() const { return transactionContext().inTransaction; }
    PublicationEdits* activePublicationEdits(const std::string& database) {
        auto& tx = transactionContext();
        return tx.inTransaction && tx.txnDB == database ? &tx.publicationEdits : nullptr;
    }
    PublicationDecision publicationDecision(const std::string& database, uint64_t xid) const;
    const std::string& transactionDatabase() const { return transactionContext().txnDB; }
    struct CatalogReadOwnership {
        bool mayReadCurrentFiles = false;
        std::shared_ptr<void> lifetime;
        uint64_t writeTransaction = 0;
    };
    // A non-blocking, actual-database read fence. Own transaction locks are
    // recognized directly, including BEGIN before its logical active flag.
    CatalogReadOwnership catalogReadOwnership(const std::string& dbname) const;
    // A statement-local plan can retain bound metadata while this backend
    // holds the database's shared lock and the catalog revision still matches.
    std::optional<uint64_t> sharedCatalogRevision(const std::string& dbname) const {
        const auto& context = transactionContext();
        if (!context.inTransaction || context.txnDB != dbname ||
            !context.databaseSharedLock || !context.databaseSharedLock->owns_lock()) return {};
        return context.catalogSchemaRevision;
    }
    // Catalog bootstrap already owns the database. Read the persisted schema
    // directly, without reentering CatalogService or populating schema caches.
    std::optional<TableSchema> readPersistedSchemaForCatalog(
        const std::string& dbname, const std::string& physicalName) const;
    bool isReadOnly() const { return transactionContext().readOnly; }
    bool setReadOnly(bool readOnly) {
        auto& context = transactionContext();
        // READ ONLY may tighten the transaction at any point. PostgreSQL only
        // permits the opposite transition before the first query or write.
        if (!readOnly && context.readOnly &&
            (hasUserSavepoint() || context.querySnapshotUsed || context.hasRead || context.hasWrite || !context.txnLog.empty() ||
             !context.ddlUndoActions.empty() ||
             !context.txnBackupPath.empty())) {
            return false;
        }
        context.readOnly = readOnly;
        return true;
    }
    void noteQuerySnapshot() const {
        if (!transactionContext().inTransaction) return;
        ensureTransactionSnapshot();
        transactionContext().querySnapshotUsed = true;
    }
    // TEMP namespace access survives subabort and prevents backend-independent
    // PREPARE, even when the access produced no tuple undo record.
    void noteTemporaryObjectAccess(const std::string& dbname) const;
    void noteTemporaryRelationAccess(const std::string& dbname,
                                     const std::string& tablename) const;
    // Unlike isolation/read-only, even an idempotent NOT DEFERRABLE is
    // forbidden after the first query snapshot or in a user subtransaction.
    bool canSetTransactionDeferrable() const {
        return !inTransaction() ||
            (!hasUserSavepoint() && !transactionContext().querySnapshotUsed);
    }
    // DDL transactions opt into a physical backup after acquiring the
    // database-level snapshot lock; ordinary row transactions do not create
    // a full-database backup.
    void preserveTransactionBackupOnRollback(bool preserve);
    // Abort any open transaction and discard backend-local state when a
    // protocol connection terminates.
    void endBackendSession();
    bool dropSessionTemporaryTable(const std::string& dbname, uint64_t sessionId,
                                   const std::string& logicalName);
    bool dropSessionTemporaryObjects(const std::string& dbname, uint64_t sessionId);
    bool dropSessionTemporaryObjects(const std::string& dbname, uint64_t sessionId,
                                     bool preserveNamespace);
    DBStatus beginTransaction(const std::string& dbname);
    // Start a transaction that will perform file-backed DDL and therefore
    // needs an exclusive database snapshot lock.
    DBStatus beginTransaction(const std::string& dbname, bool ddlSnapshot);
    // Only a caller with a whole-AST database-independent query proof may
    // defer physical database ownership. The normal BEGIN coordinator still
    // owns transaction characteristics, notifications and advisory resources.
    class DatabaseIndependentBeginScope {
    public:
        explicit DatabaseIndependentBeginScope(StorageEngine& engine);
        ~DatabaseIndependentBeginScope();
        DatabaseIndependentBeginScope(const DatabaseIndependentBeginScope&) = delete;
        DatabaseIndependentBeginScope& operator=(const DatabaseIndependentBeginScope&) = delete;
    private:
        StorageEngine& engine_;
        bool previous_;
    };
    bool databaseTransactionOwnershipDeferred() const;
    DBStatus ensureDatabaseTransactionOwnership(const std::string& dbname = {}) const;
    DBStatus commitTransaction();
    DBStatus rollbackTransaction();
    // SQL statements inside one transaction share a command ID.  Tuple
    // versions written by the current command stay outside that command's
    // MVCC snapshot, then become visible after the command counter advances.
    bool beginSqlCommand();
    bool finishSqlCommand();
    // Make a completed internal DDL action visible to later actions without
    // replacing the SQL statement's snapshot or ending its visibility scope.
    bool advanceSqlCommandCounter();
    // Validate immediate self-FK events only at the actual statement boundary,
    // not at internal command-counter advances (for example REPLACE).
    DBStatus validateImmediateForeignKeyChecks();
    void registerSqlCommandInternalRelation(const std::string& tablename);

    // Register an undo action for DDL performed inside an already-open
    // transaction. The action is replayed in reverse order by ROLLBACK and
    // discarded by COMMIT. DDLTransaction owns the action's captured state;
    // the engine only owns its lifetime within the current backend txn.
    void registerDdlUndo(std::function<bool()> action);

    // Create the transaction's physical snapshot after the transaction has
    // acquired its database lock. Ordinary row transactions do not need one.
    bool createTransactionBackup();
    bool beginCreateTableUndo(const std::string& dbname);
    void recordRoleMembershipUndo();
    std::function<bool()> prepareCommentUndo(const std::string& dbname, bool compatibilityFile);

    // A later file-rewriting DDL statement in the same outer transaction
    // needs its own statement image. The transaction image remains reserved
    // for full ROLLBACK; this auxiliary image is discarded on statement
    // success or restored on statement failure.
    bool createDdlStatementBackup(std::string& backupPath);
    bool restoreDdlStatementBackup(const std::string& backupPath);
    void discardDdlStatementBackup(const std::string& backupPath);

    // Restore/remove the current transaction's pre-change database snapshot.
    // DDL uses this because schema/file rewrites are not represented by the
    // row-level transaction undo log.
    bool restoreTransactionBackup(const std::string& dbname,
                                  bool retainUntilTerminalAbort = false);
    void discardTransactionBackup(const std::string& dbname);
    // Mark the current DDL snapshot as covering a physical/catalog mutation.
    void markTransactionBackupDirty();
    // DDL transactions restore their pre-change image inside
    // rollbackTransaction(), before row undo. Ordinary snapshot callers keep
    // the historical manual-restore lifecycle unless this is enabled.
    void restoreTransactionBackupBeforeRowUndo(bool enable);
    bool hasTransactionBackup() const;
    bool transactionBackupDirty() const;

    // Two-phase commit (PREPARE TRANSACTION / COMMIT PREPARED / ROLLBACK PREPARED)
    DBStatus prepareTransaction(const std::string& xid);
    DBStatus prepareTransaction(const std::string& xid, std::optional<uint64_t> advisoryOwner);
    DBStatus commitPrepared(const std::string& xid);
    DBStatus rollbackPrepared(const std::string& xid);
    DBStatus finishPreparedStatement(const std::string& xid, bool commit);
    std::vector<std::string> listPreparedTransactions() const;

    // Savepoint support
    DBStatus savepoint(const std::string& name);
    // Internal statement boundaries must not masquerade as user recovery
    // points. May rename a colliding name; callers must use the returned name.
    DBStatus createStatementSavepoint(std::string& name);
    std::optional<std::string> latestUserSavepoint() const;
    DBStatus rollbackToSavepoint(const std::string& name);
    DBStatus releaseSavepoint(const std::string& name);

    // WAL crash recovery. A malformed or unapplied WAL image fails closed so
    // callers cannot accidentally start against partially recovered data.
    bool recoverAllDatabases();

    // Checkpoint: flush all dirty pages and write checkpoint record. Returns
    // false unless relation pages, checkpoint WAL, metadata, and requested
    // archive status are all durable.
    bool checkpoint(const std::string& dbname);
    // WAL archive directory
    std::filesystem::path walArchiveDir(const std::string& dbname) const { return dbPath(dbname).string() + ".archive"; }
    bool archiveWal(const std::string& dbname);

    // Physical backup / restore
    using MaintenanceProgress = std::function<bool(uint64_t)>;
    bool physicalBackup(const std::string& dbname,
                        const std::string& backupPath,
                        const MaintenanceProgress& progress = {});
    bool physicalRestore(const std::string& dbname,
                         const std::string& backupPath,
                         const MaintenanceProgress& progress = {});
    // pg_switch_wal: close the current WAL segment of the database so the
    // archiver can ship it. Returns the next insertion LSN (0 on error).
    Lsn switchWal(const std::string& dbname);
    // PITR: physical restore + WAL roll-forward from the archive directory
    // up to (and including) commits at/before targetEpoch. Segments of the
    // database's timeline newer than the backup are copied back into pg_wal
    // first; recovery then replays with commits after the target treated as
    // uncommitted (their before-images undo them).
    bool pitrRestore(const std::string& dbname, const std::string& backupPath,
                     const std::string& archiveDir, uint64_t targetEpoch,
                     const MaintenanceProgress& progress = {});
    // Recovery target used by recoverAllDatabases: commits whose WAL
    // timestamp is newer than this are rolled back (0 = no limit).
    void setRecoveryTargetEpoch(uint64_t epoch) { recoveryTargetEpoch_ = epoch; }
    uint64_t recoveryTargetEpoch() const { return recoveryTargetEpoch_; }


    // VACUUM: reclaim space from deleted rows
    size_t vacuum(const std::string& dbname, const std::string& tablename,
                  bool concurrent = false, int workers = 1,
                  bool processToast = true);
    // VACUUM FULL: rewrite table entirely, reclaiming all dead space
    size_t vacuumFull(const std::string& dbname, const std::string& tablename,
                      bool* succeeded = nullptr, bool processMain = true);

    // Auto-VACUUM: per-table dead tuple tracking and automatic triggering
    void maybeAutoVacuum(const std::string& dbname, const std::string& tablename);
    size_t getDeadTupleCount(const std::string& dbname, const std::string& tablename) const;
    void resetDeadTupleCount(const std::string& dbname, const std::string& tablename);

    // Auto-ANALYZE: per-table modification tracking and automatic triggering
    void recordModification(const std::string& dbname, const std::string& tablename, size_t delta = 1);
    void maybeAutoAnalyze(const std::string& dbname, const std::string& tablename);

    // Index metadata (partial + expression index support)
    struct IndexMetadata {
        std::string name;           // column name or expression
        bool isExpression = false;  // true for expression index (e.g. UPPER(col))
        bool isUnique = false;      // standalone CREATE UNIQUE INDEX
        bool descending = false;
        std::vector<std::string> includeCols;
        std::string whereCondition; // partial index WHERE clause
        std::string exprFunc;       // "UPPER" or "LOWER" for expression indexes
    };
    std::vector<IndexMetadata> getIndexMetadata(const std::string& dbname,
                                                 const std::string& tablename) const;

    // Secondary index (single-column B+ tree)
    DBStatus createIndex(const std::string& dbname, const std::string& tablename,
                         const std::string& colname, bool ascending = true,
                         const std::vector<std::string>& includeCols = {},
                         const std::string& whereCondition = "",
                         const std::string& expression = "",
                         bool concurrently = false,
                         bool unique = false);
    DBStatus dropIndex(const std::string& dbname, const std::string& tablename,
                       const std::string& colname);
    // Dispatch a physical index drop to the right access-method routine.
    // The same method string ("", "btree", "composite", "hash", "gin",
    // "gist", "brin", "spgist", "fulltext") is used by every DDL path
    // (executor drop, cascade replay, transaction undo) so new methods are
    // added in exactly one place.
    DBStatus dropIndexByAccessMethod(const std::string& dbname,
                                     const std::string& tablename,
                                     const std::string& key,
                                     const std::string& accessMethod);
    std::vector<std::string> getIndexedColumns(const std::string& dbname,
                                                const std::string& tablename) const;
    bool isDescendingIndex(const std::string& dbname, const std::string& tablename,
                           const std::string& colname) const;
    std::vector<std::string> getIndexIncludeColumns(const std::string& dbname,
                                                     const std::string& tablename,
                                                     const std::string& colname) const;

    // SQL index names are separate from the physical key used by the current
    // access-method files.  Keep that mapping durable so DROP INDEX can use
    // PostgreSQL's standard name-only syntax for single-column indexes.
    struct NamedIndexInfo {
        std::string name;
        std::string accessMethod; // btree, hash, composite, gin, gist, brin, spgist, ...
        std::string key;          // column, expression, or composite name
        std::string ordering;     // optional B-tree indoption digits, one per key
    };
    bool registerIndexName(const std::string& dbname, const std::string& tablename,
                           const std::string& indexName,
                           const std::string& accessMethod,
                           const std::string& key,
                           const std::string& ordering = {});
    std::optional<NamedIndexInfo> getNamedIndex(const std::string& dbname,
                                                 const std::string& tablename,
                                                 const std::string& indexName) const;
    bool unregisterIndexName(const std::string& dbname, const std::string& tablename,
                             const std::string& indexName);

    // Hash index (single-column, O(1) equality lookup)
    DBStatus createHashIndex(const std::string& dbname, const std::string& tablename,
                              const std::string& colname, bool concurrently = false);
    DBStatus dropHashIndex(const std::string& dbname, const std::string& tablename,
                            const std::string& colname);
    std::vector<std::string> getHashIndexedColumns(const std::string& dbname,
                                                    const std::string& tablename) const;
    // Bloom index (single-column equality probe; bloom filter + exact side
    // map so probes never return false negatives)
    DBStatus createBloomIndex(const std::string& dbname, const std::string& tablename,
                               const std::string& colname);
    DBStatus dropBloomIndex(const std::string& dbname, const std::string& tablename,
                             const std::string& colname);
    std::vector<std::string> getBloomIndexedColumns(const std::string& dbname,
                                                     const std::string& tablename) const;
    class BloomIndex* getBloomIndex(const std::string& dbname, const std::string& tablename,
                                    const std::string& colname) const;
    class HashIndex* getHashIndex(const std::string& dbname, const std::string& tablename,
                                   const std::string& colname) const;

    // Composite index (multi-column)
    struct CompositeIndexInfo {
        std::string name;
        std::vector<std::string> columns;
        std::string whereCondition; // partial index WHERE clause
        bool isUnique = false;      // standalone CREATE UNIQUE INDEX
        std::vector<std::string> includeCols;
    };
    DBStatus createCompositeIndex(const std::string& dbname, const std::string& tablename,
                                  const std::vector<std::string>& colnames,
                                  const std::string& indexName,
                                  const std::vector<std::string>& includeCols = {},
                                  const std::string& whereCondition = "",
                                  bool concurrently = false,
                                  bool unique = false);
    DBStatus dropCompositeIndex(const std::string& dbname, const std::string& tablename,
                                const std::string& indexName);
    std::vector<CompositeIndexInfo> getCompositeIndexes(const std::string& dbname,
                                                         const std::string& tablename) const;

    // Reindex: rebuild all indexes for a table
    DBStatus reindex(const std::string& dbname, const std::string& tablename,
                     size_t* rebuiltCount = nullptr);
    // Rebuild the bound catalog index only. "primary" selects the heap's
    // built-in primary tree rather than a name-map entry.
    DBStatus reindexIndex(const std::string& dbname, const std::string& tablename,
                          const NamedIndexInfo& target);
    // A standalone rebuild may use the physical swap as its durability
    // boundary if it does not evaluate SQL expressions. The binder runs
    // under the same database ownership as the rebuild. No value means the
    // caller should use the regular transactional path.
    struct ReindexBinding {
        std::string table;
        NamedIndexInfo target;
        uint32_t tableOid = 0;
        uint32_t indexOid = 0;
    };
    std::optional<DBStatus> tryStandaloneReindex(
        const std::string& dbname,
        const std::function<ReindexBinding()>& bind);
    BPTree* getCompositeIndexTree(const std::string& dbname, const std::string& tablename,
                                  const std::string& indexName) const;
    // Build composite key from row buffer
    static std::string buildCompositeKey(const std::string& rowBuffer, const TableSchema& tbl,
                                          const std::vector<std::string>& colNames);
    std::string buildCompositeKey(const std::string& rowBuffer, const TableSchema& tbl,
                                  const std::vector<std::string>& colNames,
                                  const std::string& dbname);

    // Full-text index (simplified inverted index)
    DBStatus createFullTextIndex(const std::string& dbname, const std::string& tablename,
                                  const std::string& colname);
    DBStatus dropFullTextIndex(const std::string& dbname, const std::string& tablename,
                                const std::string& colname);
    bool hasFullTextIndex(const std::string& dbname, const std::string& tablename,
                          const std::string& colname) const;
    std::vector<int64_t> fullTextSearch(const std::string& dbname, const std::string& tablename,
                                        const std::string& colname, const std::string& word) const;
    std::vector<std::string> getFullTextIndexedColumns(const std::string& dbname,
                                                        const std::string& tablename) const;

    // GIN index (Generalized Inverted Index): supports text/json/array multi-key queries
    DBStatus createGinIndex(const std::string& dbname, const std::string& tablename,
                             const std::string& colname);
    DBStatus dropGinIndex(const std::string& dbname, const std::string& tablename,
                           const std::string& colname);
    bool hasGinIndex(const std::string& dbname, const std::string& tablename,
                      const std::string& colname) const;
    std::vector<int64_t> ginSearch(const std::string& dbname, const std::string& tablename,
                                    const std::string& colname, const std::string& key) const;
    std::vector<std::string> getGinIndexedColumns(const std::string& dbname,
                                                   const std::string& tablename) const;

    // GiST index (Generalized Search Tree): simplified spatial/range index
    DBStatus createGiSTIndex(const std::string& dbname, const std::string& tablename,
                              const std::string& colname);
    DBStatus dropGiSTIndex(const std::string& dbname, const std::string& tablename,
                            const std::string& colname);
    bool hasGiSTIndex(const std::string& dbname, const std::string& tablename,
                       const std::string& colname) const;
    // A present zero-byte value is a finite bound, distinct from no bound.
    // These probes only read a proven complete current index: nullopt asks
    // the original query owner to keep its visible heap source and recheck.
    struct GiSTBound {
        std::string value;
        bool inclusive = true;
    };
    struct GiSTBounds {
        std::optional<GiSTBound> low;
        std::optional<GiSTBound> high;
    };
    std::optional<std::vector<int64_t>> tryGiSTSearchOverlap(
        const std::string& dbname, const std::string& tablename,
        const std::string& colname, const GiSTBounds& bounds) const;
    std::optional<std::vector<int64_t>> tryGiSTSearchContainedBy(
        const std::string& dbname, const std::string& tablename,
        const std::string& colname, const GiSTBounds& bounds) const;
    // LIKE's necessary byte prefix has a different ordering contract from
    // locale-sensitive SQL comparisons. Bounds are derived here, never
    // supplied as an arbitrary scalar range with a collation override.
    std::optional<std::vector<int64_t>> tryGiSTSearchLikePrefix(
        const std::string& dbname, const std::string& tablename,
        const std::string& colname, const std::string& prefix) const;
    // Search rows whose indexed value OVERLAPS with query range [low,high]
    std::vector<int64_t> giSTSearchOverlap(const std::string& dbname, const std::string& tablename,
                                            const std::string& colname,
                                            const std::string& low, const std::string& high) const;
    // Search rows whose indexed value is CONTAINED BY query range [low,high]
    std::vector<int64_t> giSTSearchContainedBy(const std::string& dbname, const std::string& tablename,
                                                const std::string& colname,
                                                const std::string& low, const std::string& high) const;
    std::vector<std::string> getGiSTIndexedColumns(const std::string& dbname,
                                                    const std::string& tablename) const;

    // BRIN index (Block Range Index): per-block min/max summary for range queries
    DBStatus createBrinIndex(const std::string& dbname, const std::string& tablename,
                              const std::string& colname, size_t pagesPerRange = 64);
    DBStatus dropBrinIndex(const std::string& dbname, const std::string& tablename,
                            const std::string& colname);
    bool hasBrinIndex(const std::string& dbname, const std::string& tablename,
                       const std::string& colname) const;
    // Returns page ranges (start,end) that MAY contain rows matching the condition
    std::vector<std::pair<uint32_t, uint32_t>> brinSearchRange(
        const std::string& dbname, const std::string& tablename, const std::string& colname,
        const std::string& op, const std::string& value) const;
    // nullopt means untrusted/legacy/stale/unsupported: SQL must use its heap
    // source. An engaged empty vector is a verified empty candidate set.
    std::optional<std::vector<std::pair<uint32_t, uint32_t>>> tryBrinPageRanges(
        const std::string& dbname, const std::string& tablename,
        const std::string& colname, const std::string& op,
        const std::string& value, bool requireCurrentSnapshot = true) const;
    std::vector<std::string> getBrinIndexedColumns(const std::string& dbname,
                                                    const std::string& tablename) const;

    // SP-GiST index (Space-Partitioned GiST): quadtree for POINT type
    DBStatus createSPGiSTIndex(const std::string& dbname, const std::string& tablename,
                                const std::string& colname);
    DBStatus dropSPGiSTIndex(const std::string& dbname, const std::string& tablename,
                              const std::string& colname);
    bool hasSPGiSTIndex(const std::string& dbname, const std::string& tablename,
                         const std::string& colname) const;
    std::vector<int64_t> spGiSTSearch(const std::string& dbname, const std::string& tablename,
                                       const std::string& colname,
                                       const std::string& op,
                                       const std::string& value) const;
    std::vector<std::string> getSPGiSTIndexedColumns(const std::string& dbname,
                                                      const std::string& tablename) const;

    // Condition parsing (public for execution plan use)
    struct Condition {
        struct ColumnComparison {
            enum class Kind { Unbound, SignedInteger, Text };
            std::string rightColumn;
            std::string operation;
            Kind kind = Kind::Unbound;
            size_t leftIndex = 0;
            size_t rightIndex = 0;
        };
        struct LiteralComparison {
            using IntegerRange = std::pair<int64_t, int64_t>;
            size_t column;
            std::string operation;
            std::variant<std::string, int64_t, IntegerRange> value;
        };
        std::string op;  // "<", ">", "=", "<=", ">=", "!=", "like"
        std::string colName;
        std::string value;
        // Native compact read API values are decoded data, even when a
        // scalar function is the left operand. SQL expressions stay untagged.
        bool decodedLiteralRhs = false;
        // Pattern operands are data plus NULL/type metadata, not rendered SQL
        // rows. nullopt selects the default escape; an empty escape disables it.
        bool patternIsNull = false;
        std::optional<std::string> patternEscape;
        bool patternEscapeIsNull = false;
        std::string patternType;
        std::string patternEscapeType;
        std::string patternEscapeColumn;
        // Only an already evaluated/coerced REGTYPE input may fill this.
        // It is a datum OID, never the column declaration's type OID.
        std::optional<uint32_t> referenceInputOid;
        // The SQL expression remains a residual predicate. Only the execution
        // owner binds its column positions against the schema it reads.
        std::optional<ColumnComparison> columnComparison;
        // Populated against the storage declaration for this execution.
        std::shared_ptr<const std::vector<LiteralComparison>> literalComparisons;
    };
    enum class PredicateTruth { False, True, Unknown };
    // Compare two already decoded values using the column's PostgreSQL-like
    // type semantics.  This is shared by quantified subqueries so NULL and
    // empty strings are not conflated by the legacy condition format.
    static PredicateTruth compareValues(const Column& col,
                                        const std::string& left,
                                        bool leftIsNull,
                                        const std::string& right,
                                        bool rightIsNull,
                                        const std::string& op);
    // Collision-free grouping identity, distinct from a representative's
    // display spelling. SQL NULL has a separate tag from an empty value.
    static std::string groupingValueKey(const Column& col,
                                        const std::string& value,
                                        bool valueIsNull);
    static std::vector<Condition> parseConditions(const std::vector<std::string>& cstr);
    static void bindStoredComparison(Condition& cond, const TableSchema& tbl);
    static bool evalConditionOnRow(const Condition& cond, const std::string& rowBuffer, const TableSchema& tbl);
    // Execution-local pristine syntax only; original public entry stays uncached.
    static bool evalConditionOnRowWithSyntax(const Condition& cond,
        const std::string& rowBuffer, const TableSchema& tbl,
        LocalExpressionSyntax* syntax,const DatumMetadataContext* generatedMetadata=nullptr);
    // Materialized executor rows must carry their own NULL bitmap: the
    // originating scan's RID binding is no longer active after buffering.
    static bool evalConditionOnRow(const Condition& cond,
                                   const std::string& rowBuffer,
                                   const TableSchema& tbl,
                                   const std::vector<bool>& nulls);
    static int64_t parseInt(const std::string& s);
    static bool stringToBuffer(const std::string& src, char* dst, size_t len);
    // extractColumnValue with optional dbname for TOAST resolution
    static std::string extractColumnValueStatic(const std::string& rowBuffer,
                                                 const TableSchema& tbl, size_t colIdx,
                                                 bool projectComposite = true);
    std::string extractColumnValue(const std::string& rowBuffer,
                                   const TableSchema& tbl, size_t colIdx,
                                   const std::string& dbname = "",
                                   bool computeVirtual = false);
    std::string extractColumnValue(const std::string& rowBuffer,
                                   const TableSchema& tbl, size_t colIdx,
                                   const std::string& dbname,
                                   bool computeVirtual,
                                   bool* valueIsNull);
    // The optional value is the exact evaluated VIRTUAL datum, not a decode
    // of the returned display. Persisted columns leave it disengaged.
    std::string extractColumnValue(const std::string& rowBuffer,
                                   const TableSchema& tbl, size_t colIdx,
                                   const std::string& dbname, bool computeVirtual,
                                   bool* valueIsNull,
                                   std::optional<ExprValue>* owningValue,
                                   GeneratedRelationPtr declaredSource = {});

    // RID encode/decode (public for external use)
    static int64_t encodeRid(uint32_t pageId, uint16_t slotId);
    bool isColumnNullByRid(const std::string& dbname, const std::string& tablename,
                           int64_t rid, size_t colIdx) const;
    static void decodeRid(int64_t rid, uint32_t& pageId, uint16_t& slotId);

    // Stored-NULL row binding: scan-style consumers (TableScanOp) bind
    // the current row so extractColumnValue[Static] consult the heap
    // null bitmap for the row being projected. unbind clears it.
    static void bindNullRow(const StorageEngine* eng, const std::string& db,
                            const std::string& table, int64_t rid, size_t natts);
    static void unbindNullRow();
    struct NullRowBindingState {
        const StorageEngine* engine = nullptr;
        std::string database, table;
        int64_t rid = -1;
        size_t natts = 0;
    };
    static NullRowBindingState captureNullRowBinding();
    static void restoreNullRowBinding(NullRowBindingState&& state) noexcept;

    // MVCC ReadView
    struct ReadView {
        ReadView()
            : creatorTxnId(0), upLimitId(0), lowLimitId(0),
              currentCommandId(0), commandIdVisibility(false),
              commitLog(nullptr) {}
        uint64_t creatorTxnId;
        uint64_t upLimitId;
        uint64_t lowLimitId;
        uint32_t currentCommandId;
        bool commandIdVisibility;
        std::map<uint32_t, std::pair<uint32_t, uint32_t>> comboCommandIds;
        std::set<uint64_t> activeTxnIds;
        std::set<uint64_t> subTxnIds;        // subtransaction IDs in progress
        const CommitLog* commitLog; // for CLOG lookups
        bool isVisible(uint64_t rowTxnId) const;
        // PostgreSQL-style visibility using full HeapTupleHeader row buffer
        bool isVisible(const char* rowBuffer, size_t len, uint32_t formatVersion) const;
    };

    // Row iteration (public for execution plan use). Returns false when the
    // relation or any page cannot be opened/read; callers must not treat a
    // failed scan as an empty relation.
    // targetPartitions: empty = all partitions; only effective for partitioned tables
    // registerSiread: register relation/tuple/page SSI coverage automatically;
    // predicate-aware callers may disable it and register only matched rows.
    // indexMaintenanceView: visit the physical tuple versions that should be
    // represented by eagerly maintained indexes, including active INSERTs and
    // excluding versions removed by active UPDATE/DELETE operations.
    bool forEachRow(const std::string& dbname, const std::string& tablename,
                    const std::function<void(uint32_t pageId, uint16_t slotId, const char* data, size_t len)>& callback,
                    const ReadView* readView = nullptr,
                    const std::vector<std::string>& targetPartitions = {},
                    bool registerSiread = true,
                    bool indexMaintenanceView = false,
                    ScopedMaintenanceProgress* progress = nullptr) const;
    // Copy the physical bitmap belonging to this scan callback's payload.
    static bool captureCurrentScanNullBitmap(const TableSchema& schema,
                                             const char* payload, size_t length,
                                             std::vector<bool>& nulls);
    bool currentScanRowWasWrittenByCommand(const TableSchema& schema,
                                           const char* payload, size_t length) const;
    // Caller holds the relation's shared lock for the complete cursor lifetime.
    // Captures one MVCC view and heap extent, buffers at most one raw page,
    // and releases page locks/pins before returning any owned row. Partitioned
    // and RLS scans retain forEachRow/forEachVisibleRow until separately lowered.
    std::unique_ptr<HeapScanCursor> beginHeapScan(
        const std::string& dbname, const std::string& tablename,
        const TableSchema& schema) const;
    std::unique_ptr<HeapScanCursor> beginHeapScan(
        const std::string& dbname, const std::string& tablename,
        const TableSchema& schema,
        const std::vector<std::pair<uint32_t, uint32_t>>* inclusivePageRanges,
        const HeapSample* sample = nullptr) const;
    // Relation-aware scan that applies the current session's RLS SELECT/command
    // policies before invoking the callback. Returns false when a policy cannot
    // be parsed or evaluated; callers must treat that as a statement error or
    // a safe fallback, never as an unrestricted scan.
    bool forEachVisibleRow(const std::string& dbname, const std::string& tablename,
                           const std::string& command,
                           const std::function<void(uint32_t pageId, uint16_t slotId,
                                                    const char* data, size_t len)>& callback,
                           const ReadView* readView = nullptr,
                           const std::vector<std::string>& targetPartitions = {}) const;
    // Scan a non-partitioned heap page range through the engine's shared
    // read-only allocator. Returns false on allocator/page I/O failure. This
    // is used by the parallel executor; the caller must only use it outside
    // an active transaction so backend-local SSI state cannot be mutated from
    // worker threads.
    bool forEachRowPageRange(const std::string& dbname, const std::string& tablename,
                             uint32_t firstPage, uint32_t endPage,
                             const std::function<void(uint32_t pageId, uint16_t slotId,
                                                      const char* data, size_t len)>& callback,
                             const ReadView* readView = nullptr) const;
    bool readRowByRid(PageAllocator* pa, int64_t rid, std::string& rowBuffer, const TableSchema& tbl) const;
    bool readRowByRid(PageAllocator* pa, int64_t rid,
                      std::string& rowBuffer, const TableSchema& tbl,
                      std::vector<bool>* nullColumns) const;
    bool readVisibleRowByRid(const std::string& dbname, PageAllocator* pa, int64_t rid,
                             std::string& rowBuffer, const TableSchema& tbl,
                             const ReadView* readView = nullptr,
                             bool* readFailed = nullptr) const;
    bool readCurrentRowByRid(const std::string& dbname,
                             const std::string& tablename,
                             int64_t startRid, const TableSchema& tbl,
                             int64_t& currentRid, std::string& rowBuffer,
                             bool& readFailed) const;
    // Direct index fetch with the same page-lock and MVCC boundary as a heap
    // scan. The executor uses this instead of scanning all heap rows per RID.
    bool readIndexedRowByRid(const std::string& dbname, const std::string& tablename,
                             int64_t rid, std::string& rowBuffer,
                             const TableSchema& tbl,
                             const ReadView* readView = nullptr,
                             bool* readFailed = nullptr) const;

    bool readIndexedRowByRid(const std::string& dbname, const std::string& tablename,
                             int64_t rid, std::string& rowBuffer, const TableSchema& tbl,
                             const ReadView* readView, bool* readFailed, bool* writtenByCommand) const;

    // Own the complete ordered prefix before exposing any row. An unavailable
    // prefix uses the caller's ordinary heap scan and sort.
    // A mutation may supply its active command snapshot while holding the
    // relation's write intent lock. That path must request the complete range.
    std::optional<OrderedPrimaryKeyReadPage> tryReadOrderedIntegerPrimaryKey(
        const std::string& dbname, const std::string& tablename,
        const TableSchema& expectedSchema, size_t keyColumn, bool descending,
        size_t count, size_t byteBudget, std::optional<int64_t> lower = {},
        std::optional<int64_t> upper = {},
        const std::vector<OrderedPrimaryKeyNullTest>& nullTests = {}, bool completeRange = false,
        const std::vector<std::pair<int64_t, int64_t>>& disjointRanges = {},
        const std::vector<bool>& projectedColumns = {}, const ReadView* mutationView = nullptr);

    // Disjoint, increasing intervals on signed indexes. The exact-key
    // list remains the fallback for decimal indexes. A nonzero demand
    // requests whole peer groups through the last qualifying page row.
    struct IntegerSecondaryScan {
        const std::vector<std::pair<int64_t, int64_t>>& intervals;
        size_t demand;
        bool descending, truncated;
        std::function<std::optional<bool>(const HeapScanRow&)> qualifies;
        size_t keysRead = 0, nodesVisited = 0;
        bool numeric = false;
    };

    // Without a page, return every current-snapshot match in physical order.
    // An inconclusive read discards the whole buffer and uses the heap.
    std::optional<std::vector<HeapScanRow>> tryReadIntegerSecondaryKeys(
        const std::string& dbname, const std::string& tablename, const TableSchema& expectedSchema,
        size_t keyColumn, const std::vector<int64_t>& keys, size_t byteBudget,
        const std::vector<bool>& projectedColumns = {}, IntegerSecondaryScan* scan = nullptr);

    using MergeIndexResult = std::variant<std::monostate, HeapScanRow, std::vector<HeapScanRow>>;
    using MergeIndexProbe = std::function<MergeIndexResult(int64_t)>;
    // An inconclusive lookup uses the caller's heap scan on the same
    // command snapshot. A vector contains the complete group, possibly empty.
    // Each probe covers a single physical table, even when it has descendants.
    // The caller holds a relation lock that excludes DDL for the probe's lifetime.
    MergeIndexProbe beginMergePrimaryKeyProbe(
        const std::string& dbname, const TableSchema& expectedSchema, size_t keyColumn);
    MergeIndexProbe beginMergeSecondaryKeyProbe(
        const std::string& dbname, const TableSchema& expectedSchema, size_t keyColumn, size_t byteBudget);

    // Schema helpers (public for execution plan use)
    static std::string extractPKValue(const std::string& rowBuffer, const TableSchema& tbl);
    std::string extractPKValue(const std::string& rowBuffer, const TableSchema& tbl,
                               const std::string& dbname);

    // Index access (public for execution plan)
    BPTree* getPKIndex(const std::string& dbname, const std::string& tablename) const;
    BPTree* getSecondaryIndex(const std::string& dbname, const std::string& tablename,
                              const std::string& colname) const;
    PageAllocator* getPageAllocator(const std::string& dbname, const std::string& tablename) const;
    FreeSpaceMap* getFSM(const std::string& dbname, const std::string& tablename) const;
    VisibilityMap* getVM(const std::string& dbname, const std::string& tablename) const;

    // Table-level permissions
    enum class TablePrivilege { Select, Insert, Update, Delete, All, Usage, Execute, Truncate };
    // Named table grants only. The legacy database-wide wildcard is not
    // authority to clear an arbitrary table.
    std::set<std::string> tableTruncateGrants(const std::string& dbname,
        const std::set<std::string>& roles) const;
    // Storage foreign-key definitions under the TRUNCATE metadata fence.
    // Do not hydrate unrelated types, domains or composite layouts.
    std::vector<std::pair<std::string, std::string>> truncateForeignKeyReferences(
        const std::string& dbname, const std::vector<std::string>& names,
        const std::set<std::string>& targets) const;
    // Keep column names in statement order for validation, even when a
    // whole-table grant in the same statement covers the same privilege.
    using ColumnPrivileges = std::vector<std::pair<TablePrivilege, std::string>>;
    void applyTablePrivileges(const std::string& dbname,
        const std::vector<std::string>& tables, const std::vector<std::string>& grantees,
        const std::set<TablePrivilege>& privileges, const std::string& actor, bool administrator,
        bool isGrant, bool grantOption, bool cascade,
        const ColumnPrivileges& columns = {});
    void grant(const std::string& dbname, const std::string& tablename,
               const std::string& username, TablePrivilege priv,
               const std::vector<std::string>& columns = {},
               bool withGrantOption = false,
               const std::string& grantedBy = "");
    bool revoke(const std::string& dbname, const std::string& tablename,
                const std::string& username, TablePrivilege priv,
                const std::vector<std::string>& columns = {},
                bool cascade = false,
                bool grantOptionOnly = false);
    enum class PrivilegeScope { None, Columns, Table };
    PrivilegeScope privilegeScope(const std::string& dbname, const std::string& tablename,
                                  const std::string& username, TablePrivilege priv) const;
    bool hasPermission(const std::string& dbname, const std::string& tablename,
                       const std::string& username, TablePrivilege priv) const;
    bool hasGrantOption(const std::string& dbname, const std::string& tablename,
                        const std::string& username, TablePrivilege priv) const;
    // Column-level permission check: returns true if user has privilege on ALL given columns
    bool hasColumnPermission(const std::string& dbname, const std::string& tablename,
                             const std::string& username, TablePrivilege priv,
                             const std::vector<std::string>& columns) const;
    std::vector<std::string> getUserPermissions(const std::string& dbname,
                                                 const std::string& tablename,
                                                 const std::string& username) const;

    // Row-Level Security (RLS)
    struct RowPolicy {
        std::string name;
        std::string cmd;           // ALL, SELECT, INSERT, UPDATE, DELETE
        bool permissive = true;    // false for AS RESTRICTIVE
        std::string usingExpr;     // USING expression (for SELECT/UPDATE/DELETE)
        std::string withCheckExpr; // WITH CHECK expression (for INSERT/UPDATE)
        std::vector<std::string> roles; // empty = PUBLIC
    };
    DBStatus createPolicy(const std::string& dbname, const std::string& tablename,
                          const RowPolicy& policy);
    DBStatus alterPolicy(const std::string& dbname, const std::string& tablename,
                         const std::string& policyName, const RowPolicy& policy);
    DBStatus dropPolicy(const std::string& dbname, const std::string& tablename,
                        const std::string& policyName);
    std::vector<RowPolicy> getPolicies(const std::string& dbname, const std::string& tablename) const;
    std::vector<RowPolicy> getApplicablePolicies(const std::string& dbname, const std::string& tablename,
                                                  const std::string& cmd,
                                                  const std::string& username) const;
    DBStatus enableRowLevelSecurity(const std::string& dbname, const std::string& tablename,
                                     bool force = false);
    DBStatus disableRowLevelSecurity(const std::string& dbname, const std::string& tablename);
    DBStatus alterTableRowLevelSecurity(
        const std::string& dbname, const std::string& tablename,
        std::optional<bool> enabled, std::optional<bool> forced);

    // RLS current user (thread-local, for transparent policy application inside engine)
    static void setRLSUser(const std::string& user) { rlsCurrentUser_ = user; }
    static std::string getRLSUser() { return rlsCurrentUser_; }
    static void setMoneyLocale(const std::string& locale) {
        moneyLocale_ = locale.empty() ? "C" : locale;
    }
    static std::string getMoneyLocale() { return moneyLocale_; }
    // Whether the current session must apply row policies for this relation.
    // Query planning uses this to prevent an access method from bypassing the
    // relation-aware SELECT policy boundary.
    bool rlsAppliesTo(const std::string& dbname, const std::string& tablename) const;

    // Partition pruning: given conditions, return partition names to scan
    // (empty = all partitions, only applicable for partitioned tables)
    std::vector<std::string> getTargetPartitions(const TableSchema& tbl,
                                                  const std::vector<Condition>& conds) const;

    // Possible matching values for an ordinary signed integral partition key.
    // Intervals are inclusive, in value order and disjoint.
    struct IntegerPartitionFilter {
        std::vector<std::pair<int64_t, int64_t>> intervals;
        bool matchesNull = false;
        static std::optional<IntegerPartitionFilter> comparison(std::string_view op, int64_t value);
        void intersect(const IntegerPartitionFilter& other);
        void unite(const IntegerPartitionFilter& other);
    };
    static std::optional<std::pair<int64_t, int64_t>> integerPartitionDomain(const TableSchema& table);
    // nullopt means the original scan is required. An engaged empty result
    // proves no partition can match, including the default partition.
    static std::optional<std::vector<std::string>> pruneIntegerPartitions(
        const TableSchema& table, const IntegerPartitionFilter& filter);

    // Declarative partition management (ATTACH/DETACH PARTITION)
    DBStatus attachPartition(const std::string& dbname, const std::string& tablename,
                              const std::string& partitionName,
                              const std::string& partitionSpec);
    DBStatus detachPartition(const std::string& dbname, const std::string& tablename,
                              const std::string& partitionName);

    // Lock manager access
    bool lockDataRelation(const std::string& database, const std::string& table,
                          LockManager::LockMode mode = LockManager::LockMode::Shared) const {
        const auto& context = transactionContext();
        lockManager_.setResourceNamespace(database);
        return lockManager_.lockDataTable(table, mode, context.inTransaction && context.txnDB == database);
    }

    LockManager& getLockManager() { return lockManager_; }
    const LockManager& getLockManager() const { return lockManager_; }

    // Trigger support
    struct Trigger {
        std::string name;
        std::string timing;   // "before" or "after"
        std::string event;    // "insert", "update", "delete"
        std::string tableName;
        std::string action;   // SQL action (e.g., "insert into audit_log values (...)")
        std::string whenCondition; // WHEN (condition) — empty = no condition
        bool forEachRow = true;  // true = FOR EACH ROW, false = FOR EACH STATEMENT
        bool enabled = true;     // true = ENABLED, false = DISABLED
        // Transition tables (REFERENCING clause): "new <name>" / "old <name>".
        std::vector<std::string> transitions;
    };
    DBStatus createTrigger(const std::string& dbname, const Trigger& trg);
    DBStatus dropTrigger(const std::string& dbname, const std::string& trgName,
                         const std::string& tableName = {});
    DBStatus enableTrigger(const std::string& dbname, const std::string& trgName,
                           const std::string& tableName = {});
    DBStatus disableTrigger(const std::string& dbname, const std::string& trgName,
                            const std::string& tableName = {});
    std::vector<Trigger> getTriggers(const std::string& dbname, const std::string& tablename,
                                      const std::string& timing, const std::string& event) const;
    bool tryGetTriggers(const std::string& dbname, const std::string& tablename,
                        const std::string& timing, const std::string& event,
                        std::vector<Trigger>& result) const;
    // Per-firing EXECUTE FUNCTION context (NEW/OLD/TG_* values) that fire
    // sites stage before invoking triggerExecutor_; consumed and cleared by
    // the executor for UDF-dispatched actions.
    void setExecFunctionCtx(TriggerCtx ctx) const { getExecFunctionCtxMut() = std::move(ctx); }
    const TriggerCtx& getExecFunctionCtx() const { return getExecFunctionCtxMut(); }
    TriggerCtx& getExecFunctionCtxMut() const;
    void clearExecFunctionCtx() const { getExecFunctionCtxMut() = TriggerCtx{}; }
    std::vector<Trigger> getAllTriggers(const std::string& dbname) const;
    bool tryGetAllTriggers(const std::string& dbname,
                           std::vector<Trigger>& result) const;

    // Trigger executor callback follows the SQL dispatcher convention:
    // true means the action reported an error, false means success.
    using TriggerExecutor = std::function<bool(const std::string& actionSql)>;
    void setTriggerExecutor(TriggerExecutor executor) { triggerExecutor_ = executor; }
    bool executeTriggerAction(const std::string& actionSql) const {
        if (triggerExecutor_) return triggerExecutor_(actionSql);
        return false;
    }
    bool hasTriggerExecutor() const { return bool(triggerExecutor_); }
    bool executeStatementTrigger(const Trigger& trigger,
        std::map<std::string, TriggerTransitionRelationPtr> transitions = {}) const;
    std::shared_ptr<TriggerTransitionRelation> makeTriggerTransitionRelation(
        const std::string& database, const TableSchema& table) const;
    // WHEN condition evaluator: condition string + NEW/OLD values -> true/false
    using WhenConditionEvaluator = std::function<bool(
        const std::string& condition,
        const std::map<std::string, std::string>& newValues,
        const std::map<std::string, std::string>& oldValues)>;
    void setWhenConditionEvaluator(WhenConditionEvaluator evaluator) { whenEvaluator_ = evaluator; }
    bool evaluateWhenCondition(const std::string& condition,
                               const std::map<std::string, std::string>& newValues,
                               const std::map<std::string, std::string>& oldValues) const {
        if (whenEvaluator_) return whenEvaluator_(condition, newValues, oldValues);
        return true; // no evaluator = always true
    }

    // Exclusion constraint support
    struct ExclusionConstraint {
        std::string name;
        std::string tableName;
        std::string accessMethod;                    // btree, gist, etc.
        std::vector<std::pair<std::string, std::string>> elements; // {column/expr, operator}
        std::string wherePredicate;                  // optional WHERE predicate
    };
    DBStatus createExclusionConstraint(const std::string& dbname, const ExclusionConstraint& ec);
    DBStatus dropExclusionConstraint(const std::string& dbname, const std::string& name);
    std::vector<ExclusionConstraint> getExclusionConstraints(const std::string& dbname,
                                                              const std::string& tablename) const;

    // Deferred constraint support (SET CONSTRAINTS / DEFERRABLE)
    // Change transaction-local constraint modes. Switching to IMMEDIATE
    // retroactively validates matching queued events and returns the precise
    // violation without changing either the queue or mode on failure.
    DBStatus setConstraintMode(const std::vector<std::string>& names,
                               bool deferred);
    bool isConstraintDeferred(const std::string& name, bool defaultDeferred = false) const;

    // Current transaction ID (0 = not in a transaction)
    uint64_t currentTxnId() const { return transactionContext().currentTxnId; }
    uint32_t currentCommandId() const {
        return transactionContext().currentCommandId;
    }
    // Current-version indexes are complete only for an unmodified current
    // snapshot without overlapping owners. Recheck the allocation fence
    // after probing an index; a changed fence requires the heap path.
    std::optional<uint64_t> indexReadSnapshotFence(const std::string& dbname) const;
    const ReadView* getCurrentReadView() const {
        // Physical consumers may copy this view. Never export a deferred
        // null-CLOG view into the legacy snapshot-only visibility fallback.
        requireDatabaseTransactionOwnership();
        const auto& tx = transactionContext();
        return tx.inTransaction ? &tx.readView : nullptr;
    }

    // Snapshot export/import (for cross-backend snapshot sharing)
    std::string exportSnapshot() const;
    bool importSnapshot(const std::string& bytes);

    // Transaction isolation levels (unified with dbms::IsolationLevel in dbms_defs.h)
    bool setIsolationLevel(IsolationLevel level) {
        auto& context = transactionContext();
        // An idempotent request is legal even after snapshot use or within
        // a user subtransaction. Do not invalidate its existing read view.
        if (context.inTransaction && level == context.txnIsolationLevel) {
            return true;
        }
        if (context.inTransaction &&
            (hasUserSavepoint() || context.querySnapshotUsed || context.hasRead || context.hasWrite || !context.txnLog.empty() ||
             !context.ddlUndoActions.empty() ||
             !context.txnBackupPath.empty())) {
            return false;
        }
        context.txnIsolationLevel = level;
        context.snapshotAcquired = false;
        return true;
    }
    IsolationLevel getIsolationLevel() const { return transactionContext().txnIsolationLevel; }
    void refreshReadView() const;

public:
    std::filesystem::path dbPath(const std::string& dbname) const;

    // CommitLog access (lazy init)
    CommitLog* getCommitLog(const std::string& dbname) const;

    // DDL / catalog WAL record (Phase 4 Wave 0.4 skeleton)
    Lsn walCatalogChange(const std::string& dbname, uint8_t info,
                         const std::string& objType, const std::string& objName);

    // Test/debug access to per-database WAL manager.
    WALManager* getWAL(const std::string& dbname) const;

    // Catalog service: per-database CatalogManager cache (Phase 2 wiring).
    CatalogService& catalogService();
    const CatalogService& catalogService() const;

private:
    bool ownsMergeTargets(const std::string& dbname, const TableSchema& table,
        const SqlMutationCallbacks& callbacks) const;
    friend class TableScanOp;
    bool rlsAppliesTo(const TableSchema& schema) const;
    std::unique_ptr<HeapScanCursor> beginHeapScanUsingSchema(
        const std::string& dbname, const std::string& tablename,
        const TableSchema& schema,
        const std::vector<std::pair<uint32_t, uint32_t>>* inclusivePageRanges,
        bool scanPartitions, const std::vector<std::string>* partitions = nullptr,
        const HeapSample* sample = nullptr) const;
    // A scan with an existing relation lock can reuse the schema obtained
    // under that lock for visibility, policy and leaf path resolution.
    using PartitionScanStart = std::function<void(
        uint32_t fork, const std::string& heapName, const std::shared_ptr<PageAllocator>&)>;
    bool forEachRowUsingSchema(
        const std::string& dbname, const std::string& tablename,
        const std::function<void(uint32_t, uint16_t, const char*, size_t)>& callback,
        const ReadView* readView, const std::vector<std::string>& targetPartitions,
        bool registerSiread, bool indexMaintenanceView, ScopedMaintenanceProgress* progress,
        const TableSchema* lockedSchema, const PartitionScanStart* startPartition = nullptr,
        const HeapSample* sample = nullptr) const;
    bool forEachVisibleRowUsingSchema(
        const std::string& dbname, const std::string& tablename, const std::string& command,
        const std::function<void(uint32_t, uint16_t, const char*, size_t)>& callback,
        const ReadView* readView, const std::vector<std::string>& targetPartitions,
        const TableSchema* lockedSchema, const HeapSample* sample = nullptr) const;
    std::optional<std::string> expandToastRow(
        const std::string& dbname, const std::string& tablename,
        const std::string& rowBuffer, const TableSchema& schema, bool* ok,
        const std::vector<bool>& projectedColumns = {});
    int64_t nextvalResolved(const std::string& dbname, const ResolvedSequenceReference& resolved);
    int64_t currvalResolved(const std::string& dbname, const ResolvedSequenceReference& resolved);
    int64_t setvalResolved(const std::string& dbname, const ResolvedSequenceReference& resolved,
                           int64_t value, bool isCalled);
    std::filesystem::path schemaPath(const std::string& dbname, const std::string& tablename) const;
    std::filesystem::path paramsPath(const std::string& dbname, const std::string& tablename) const;
    // Physical relation files live in the database directory for pg_default,
    // and in <tablespace-location>/<database> for user tablespaces. Catalog
    // and table metadata files always remain in dbPath(dbname).
    std::filesystem::path relationDir(const std::string& dbname, const std::string& tablename) const;
    std::filesystem::path relationDir(const std::string& dbname, const TableSchema& table) const;
    std::filesystem::path dataPath(const std::string& dbname, const std::string& tablename) const;
    std::filesystem::path partitionDataPath(const std::string& dbname, const std::string& tablename,
                                            const std::string& partitionName) const;
    std::filesystem::path partitionDataPath(const std::string& dbname, const std::string& tablename,
                                            const std::string& partitionName,
                                            const std::string& subPartitionName) const;
    std::string getPartitionName(const TableSchema& tbl, const std::string& keyVal) const;
    std::string getSubPartitionName(const TableSchema& tbl, const std::string& keyVal) const;
    std::filesystem::path tableListPath(const std::string& dbname) const;
    std::filesystem::path walPath(const std::string& dbname) const;
    std::filesystem::path checkpointPath(const std::string& dbname) const;
    std::filesystem::path fsmPath(const std::string& dbname, const std::string& tablename) const;
    std::filesystem::path vmPath(const std::string& dbname, const std::string& tablename) const;
    bool cleanupStaleSessionTemporaryFiles();

public:
    std::filesystem::path viewPath(const std::string& dbname, const std::string& viewname) const;
    std::filesystem::path viewsDir(const std::string& dbname) const;
    std::filesystem::path statsPath(const std::string& dbname) const;
    std::filesystem::path permPath(const std::string& dbname) const;
    std::filesystem::path rlsPath(const std::string& dbname, const std::string& tablename) const;
    std::filesystem::path seqPath(const std::string& dbname, const std::string& tablename) const;
    std::filesystem::path seclabelPath(const std::string& dbname) const;

    // Security Labels
    DBStatus setSecurityLabel(const std::string& dbname, const std::string& objType,
                              const std::string& objName, const std::string& label);
    std::string getSecurityLabel(const std::string& dbname, const std::string& objType,
                                 const std::string& objName) const;
    std::vector<std::tuple<std::string, std::string, std::string>> getAllSecurityLabels(
        const std::string& dbname) const;

    // Default Privileges
    void addDefaultPrivilege(const std::string& dbname, const std::string& owner,
                             const std::string& schema, const std::string& objType,
                             const std::string& privilege, const std::string& grantee);
    void removeDefaultPrivilege(const std::string& dbname, const std::string& owner,
                                const std::string& schema, const std::string& objType,
                                const std::string& privilege, const std::string& grantee);
    void applyDefaultPrivileges(const std::string& dbname, const std::string& schema,
                                const std::string& objType, const std::string& objName,
                                const std::string& owner) const;
    std::vector<std::tuple<std::string, std::string, std::string, std::string, std::string>>
    getDefaultPrivileges(const std::string& dbname) const;

    // TOAST (The Oversized-Attribute Storage Technique) for large values
    static constexpr size_t TOAST_THRESHOLD_BASE = 1000; // bytes for 4KB pages
    static constexpr size_t TOAST_CHUNK_SIZE = 2048;     // chunk size for proper TOAST relation
    static constexpr const char* TOAST_PREFIX = "__TOAST__";
    // Dynamic threshold: larger pages can hold larger inline values
    static size_t toastThreshold(uint32_t formatVersion) {
        size_t ps = pageSizeForFormatVersion(formatVersion);
        return std::max(TOAST_THRESHOLD_BASE, ps / 4);
    }
    std::filesystem::path toastDir(const std::string& dbname, const std::string& tablename) const;
    std::filesystem::path toastMetaPath(const std::string& dbname, const std::string& tablename) const;
    std::filesystem::path toastDataPath(const std::string& dbname, const std::string& tablename) const;
    std::filesystem::path toastIndexPath(const std::string& dbname, const std::string& tablename) const;
    uint64_t allocToastId(const std::string& dbname, const std::string& tablename);
    bool writeToast(const std::string& dbname, const std::string& tablename, uint64_t toastId, const std::string& data);
    std::string readToast(const std::string& dbname, const std::string& tablename, uint64_t toastId);
    bool readToast(const std::string& dbname, const std::string& tablename,
                   uint64_t toastId, size_t maxSize, std::string& data);
    void deleteToast(const std::string& dbname, const std::string& tablename, uint64_t toastId);
    void deleteRowToast(const std::string& dbname, const std::string& tablename, int64_t rid);
    void deleteToastForRow(const std::string& dbname, const std::string& tablename,
                           const std::string& rowBuffer);
    void deleteToastForRowExcept(const std::string& dbname, const std::string& tablename,
                                 const std::string& rowBuffer,
                                 const std::string& preservedRowBuffer);
    // Parse toast ID from marker string __TOAST__<id>
    static bool parseToastMarker(const std::string& val, uint64_t& toastId);

    // Prepare values for insert/update: create TOAST entries for large var-len values
    bool prepareToastValues(const std::string& dbname, const std::string& tablename,
                            const TableSchema& tbl, std::map<std::string, std::string>& values);

    // VACUUM orphaned TOAST files: remove toast entries no longer referenced by any row
    size_t vacuumToast(const std::string& dbname, const std::string& tablename,
                       bool* succeeded = nullptr, bool reportProgress = true);

    // Resolve TOAST markers in a row buffer back to their actual values.
    std::string resolveToastValues(const std::string& dbname, const std::string& tablename,
                                   const std::string& rowBuffer, const TableSchema& tbl);
    std::string resolveToastValues(const std::string& dbname, const std::string& tablename,
                                   const std::string& rowBuffer, const TableSchema& tbl,
                                   bool* ok);
    std::string resolveToastValues(const std::string& dbname, const std::string& tablename,
                                   std::string&& rowBuffer, const TableSchema& tbl,
                                   bool* ok);

    // ========================================================================
    // Tablespace management
    // ========================================================================
    // Resolve the physical directory for a tablespace.
    // "pg_default" returns dbPath(dbname); others read from dbname/pg_tblspc/<name>.path
    std::filesystem::path tablespaceDir(const std::string& dbname, const std::string& tablespaceName) const;
    // Create a new tablespace pointing to an absolute directory
    DBStatus createTablespace(const std::string& dbname, const std::string& tsName, const std::string& physicalPath);
    // Drop a user-defined tablespace (must be empty)
    DBStatus dropTablespace(const std::string& dbname, const std::string& tsName);
    // List all tablespaces
    std::vector<std::string> listTablespaces(const std::string& dbname) const;

private:

    size_t vacuumToastLocked(const std::string& dbname, const std::string& tablename,
                             bool* succeeded, const ReadView* rewriteView = nullptr,
                             const std::filesystem::path& staging = {});

    enum class GiSTOrderingRole { SqlScalar, BinaryLikePrefix };
    std::optional<std::vector<int64_t>> tryGiSTCandidates(
        const std::string& dbname, const std::string& tablename,
        const std::string& colname, const GiSTBounds& bounds,
        bool contained, GiSTOrderingRole ordering = GiSTOrderingRole::SqlScalar) const;

    enum class IndexRebuildSource { Heap, EmptyHeap };
    enum class IndexFileWrite { Create, Refresh };
    DBStatus writeFullTextIndex(const std::string& dbname, const std::string& tablename,
                               const std::string& colname, IndexFileWrite mode);
    DBStatus writeGinIndex(const std::string& dbname, const std::string& tablename,
                               const std::string& colname, IndexFileWrite mode);
    DBStatus writeGiSTIndex(const std::string& dbname, const std::string& tablename,
                               const std::string& colname, IndexFileWrite mode);
    DBStatus writeSPGiSTIndex(const std::string& dbname, const std::string& tablename,
                               const std::string& colname, IndexFileWrite mode);
    DBStatus writeBrinIndex(const std::string& dbname, const std::string& tablename,
                               const std::string& colname, size_t pagesPerRange, IndexFileWrite mode);
    struct StandaloneReindexBuild;
    DBStatus reindexSelected(const std::string& dbname, const std::string& tablename,
                             const NamedIndexInfo* target, size_t* rebuiltCount,
                             StandaloneReindexBuild* standalone = nullptr);
    DBStatus rebuildTableIndexes(const std::string& dbname,
                                 const TableSchema& table,
                                 const std::filesystem::path& relationRoot,
                                 IndexRebuildSource source,
                                 size_t* rebuiltCount = nullptr,
                                 const NamedIndexInfo* target = nullptr,
                                 StandaloneReindexBuild* standalone = nullptr);

    // Build existing auxiliary AM definitions into private replacement files.
    // The reserving REINDEX owner controls publication and cache invalidation.
    DBStatus stageReindexAuxiliaryIndexes(
        const std::string& dbname, const TableSchema& table,
        const std::filesystem::path& relationRoot, IndexRebuildSource source,
        const std::function<std::optional<std::filesystem::path>(
            const std::filesystem::path&, const std::string&, const std::string&)>& reserve,
        const NamedIndexInfo* target);

    const ReadView* prepareRowScanView(
        const std::string& dbname, const std::string& tablename,
        const ReadView* supplied, bool indexMaintenanceView,
        ReadView& autocommitView, ReadView& commandInternalView) const;
    void noteScanSiread(const std::string& dbname, const std::string& tablename,
                        std::optional<int64_t> rid = std::nullopt) const;

    // Auto-increment sequence helpers
    int64_t readNextSeq(const std::string& dbname, const std::string& tablename, const std::string& colname);
    void writeNextSeq(const std::string& dbname, const std::string& tablename, const std::string& colname, int64_t val);
    void removeSeq(const std::string& dbname, const std::string& tablename);

    void writeSchema(std::ostream& out, const TableSchema& tbl);
    TableSchema readSchema(std::istream& in, const std::string& tablename) const;

    // Page-based heap storage
    // Protects file-backed cache maps from the background writer/checkpointer
    // and database lifecycle operations. A recursive mutex is intentional:
    // cache-owning DDL paths call other cache helpers while holding it.
    mutable std::recursive_mutex cacheMutex_;
    mutable std::unique_ptr<analyzed_statistics::ReadCache> analyzedStatisticsReadCache_;
    mutable std::map<std::string, std::shared_ptr<PageAllocator>> pageAllocators_;
    std::shared_ptr<PageAllocator> acquireSharedHeap(
        const std::string& dbname, const std::filesystem::path& path,
        size_t rowSize, size_t pageSize, uint32_t formatVersion,
        const std::string& physicalCacheKey = "") const;
    void closeAllPageAllocators();
    // Flush every loaded cache for the database. heapPages=false skips the
    // bulk heap/TOAST page flushes; COMMIT instead writes its main-heap pages
    // transaction-by-transaction and explicitly publishes touched TOAST
    // heaps before the terminal WAL record. Index files keep their flush +
    // WAL-image bookkeeping in all modes.
    bool flushDatabaseCaches(const std::string& dbname, bool heapPages = true);
    // Transaction boundaries must not write or clear buffers owned by an
    // unrelated active transaction. Flush only exact relation-cache keys for
    // the supplied tables while their IX tokens are held.
    bool flushTableCaches(const std::string& dbname,
                          const std::set<std::string>& tablenames,
                          bool heapPages = true);
    bool flushSelectedCaches(const std::string& dbname,
                             const std::set<std::string>* tablenames,
                             bool heapPages);
    bool savepointCachesQuiescent(const std::string& dbname) const;
    std::shared_ptr<SavepointImageReceipt> sealSavepointImage(const std::string& backup);
    bool savepointImageUnchanged(const std::string& backup,
                                 const std::shared_ptr<SavepointImageReceipt>& receipt);
    void closeDatabaseCaches(const std::string& dbname);
    bool refreshPreparedTableCaches(const std::string& dbname,
                                    const std::string& tablename);
    void pruneMissingDatabaseCaches();
    bool rebuildIndexesAfterRecovery(const std::string& dbname,
                                     bool preservePreparedState);
    bool rebuildSpecializedIndexes(const std::string& dbname,
                                   const std::string& tablename,
                                   bool clearDirtyState = true);
    bool rebuildAllSpecializedIndexes(const std::string& dbname);
    bool markSpecializedIndexesBeforeMutation(
        const std::string& dbname, const std::string& tablename,
        std::optional<uint64_t>* emptyGeneration = nullptr);
    bool maintainSpecializedIndexesAfterMutation(
        const std::string& dbname, const std::string& tablename);
    bool specializedIndexesNeedHeapFallback(
        const std::string& dbname, const std::string& tablename) const;
    bool resetTableStorage(const std::string& dbname,
                           const std::string& tablename);
    bool resetTableStorage(const std::string& dbname, const TableSchema& table,
                           const std::filesystem::path& relationRoot,
                           const std::vector<std::filesystem::path>& storageFiles);
    void evictTableResetCaches(const std::string& dbname, const TableSchema& table,
                               const std::filesystem::path& relationRoot);
    struct TruncateUndoContext;
    bool restoreStandaloneTruncate(const TruncateUndoContext& undo);
    bool recoverStandaloneTruncate(const std::string& dbname,
                                   const std::set<uint64_t>& committed,
                                   const std::set<uint64_t>& aborted,
                                   const std::set<std::pair<std::string, uint64_t>>& prepared,
                                   bool targetedRecovery);
    void finishStandaloneTruncate(bool committed);
    // Maintain the durable empty init forks used to reset UNLOGGED heaps
    // after an unclean server stop.  A normal shutdown keeps the main forks.
    bool ensureUnloggedInitForks(const std::string& dbname,
                                 const std::string& tablename);

    // Free Space Map + Visibility Map (fork files)
    mutable std::map<std::string, std::unique_ptr<FreeSpaceMap>> fsmCache_;
    mutable std::map<std::string, std::unique_ptr<VisibilityMap>> vmCache_;
    void closeAllFSM();
    void closeAllVM();

    // CommitLog (pg_xact)
    mutable std::unordered_map<std::string, std::unique_ptr<CommitLog>> commitLogs_;
    void closeAllCommitLogs();

    // WAL manager per database
    mutable std::unordered_map<std::string, std::shared_ptr<WALManager>> walManagers_;
    void closeAllWALs();

    // Catalog service (Phase 2 wiring): per-database CatalogManager cache.
    std::unique_ptr<CatalogService> catalogService_;

    // Per-database checkpoint LSN. Pages with pd_lsn <= this value trigger
    // a full-page write on their next modification.
    std::atomic<uint64_t> recoveryTargetEpoch_{0};
    mutable std::map<std::string, Lsn> lastCheckpointLsns_;
    // Index WAL-image epoch: bumped on every checkpoint.  An index file's
    // whole-file WAL image pair (before/after) is written at most once per
    // epoch per file — the physical flush at commit already puts the entries
    // on disk, so repeating the image every commit only duplicated megabytes
    // into the WAL (measured: ~120KB WAL per 40-byte INSERT). Recovery
    // validates legacy images but rebuilds abandoned index state from heap;
    // an epoch baseline must never overwrite a later committed physical file.
    mutable uint64_t indexImageEpoch_ = 1;
    mutable std::map<std::string, uint64_t> indexImageWrittenEpoch_;

    // Helpers to emit WAL records for heap operations.
    Lsn walPageImage(const std::string& dbname, const std::string& tablename,
                     uint32_t pageId, const char* pageBuf, size_t pageSize,
                     bool beforeImage, uint32_t forkNum = 0);
    Lsn walXactCommit(const std::string& dbname, uint64_t xid);
    Lsn walXactAbort(const std::string& dbname, uint64_t xid);
    Lsn walXactPrepare(const std::string& dbname, uint64_t xid);
    Lsn walCheckpoint(const std::string& dbname, uint64_t nextXid);
    Lsn walSmgrTruncate(const std::string& dbname,
                        const TableSchema& table, uint64_t xid);
    Lsn walIndexFileImage(const std::string& dbname,
                          const std::filesystem::path& indexPath,
                          const std::vector<char>& image,
                          bool beforeImage);

    // Mark a page as dirty and update its pd_lsn after a WAL record was written.
    void markPageDirtyAndLsn(PageAllocator* pa, uint32_t pageId, Lsn lsn, uint32_t formatVersion);

    // Redo a single WAL record.
    bool redoPageImage(const std::string& dbname, const TableSchema& table,
                       uint32_t pageId, const char* pageData, size_t pageLen,
                       Lsn recordLsn, bool beforeImage, uint32_t forkNum,
                       bool undoUncommitted);
    bool redoXactCommit(uint64_t xid);
    bool redoXactAbort(uint64_t xid);
    bool redoIndexFileImage(const std::filesystem::path& indexPath,
                            const char* image, size_t imageLen);

    // B+ Tree primary key index
    std::filesystem::path indexPath(const std::string& dbname, const std::string& tablename) const;
    std::filesystem::path fullTextIndexPath(const std::string& dbname,
                                             const std::string& tablename,
                                             const std::string& colname) const;
    std::filesystem::path ginIndexPath(const std::string& dbname,
                                       const std::string& tablename,
                                       const std::string& colname) const;
    std::filesystem::path giSTIndexPath(const std::string& dbname,
                                        const std::string& tablename,
                                        const std::string& colname) const;
    std::filesystem::path spGiSTIndexPath(const std::string& dbname,
                                           const std::string& tablename,
                                           const std::string& colname) const;
    std::filesystem::path brinIndexPath(const std::string& dbname,
                                         const std::string& tablename,
                                         const std::string& colname) const;
    mutable std::map<std::string, std::shared_ptr<BPTree>> pkIndexCache_;
    enum class IndexKeyFormat { Ordinary, Date, SignedSecondary };
    static IndexKeyFormat secondaryKeyFormat(const TableSchema& table, const IndexMetadata& index);
    static bool openNewIndex(BPTree& tree, IndexKeyFormat format);
    BPTree* loadBtreeIndex(
        std::map<std::string, std::shared_ptr<BPTree>>& cache,
        const std::string& key, const std::filesystem::path& path,
        bool createIfMissing, IndexKeyFormat format = IndexKeyFormat::Ordinary) const;
    void closeAllIndexes();

    // TOAST relation + index caches
    mutable std::map<std::string, std::shared_ptr<PageAllocator>> toastPageAllocators_;
    mutable std::map<std::string, std::shared_ptr<BPTree>> toastIndexes_;
    PageAllocator* getToastPageAllocator(const std::string& dbname, const std::string& tablename) const;
    BPTree* getToastIndex(const std::string& dbname, const std::string& tablename) const;
    void closeAllToast();

    // Secondary index helpers
    std::filesystem::path secondaryIndexPath(const std::string& dbname,
                                              const std::string& tablename,
                                              const std::string& colname) const;
    std::filesystem::path secondaryIndexMetaPath(const std::string& dbname,
                                                  const std::string& tablename) const;
    mutable std::map<std::string, std::shared_ptr<BPTree>> secondaryIndexCache_;

    // Parsed .secidx lines, cached per table so per-row DML does not re-read
    // and re-parse the metadata file on every indexed-column lookup.
    // Invalidated by every code path that rewrites the file.
    std::vector<std::string> readSecidxLines(const std::string& dbname,
                                             const std::string& tablename) const;
    void invalidateSecidxCache(const std::string& dbname,
                               const std::string& tablename);
    mutable std::map<std::string, std::vector<std::string>> secidxLinesCache_;

    // Same treatment for .hashidx lines (per-row UPDATE used to re-open the
    // file once per matching row).
    std::vector<std::string> readHashidxLines(const std::string& dbname,
                                              const std::string& tablename) const;
    void invalidateHashidxCache(const std::string& dbname,
                                const std::string& tablename);
    std::filesystem::path bloomIndexPath(const std::string& dbname,
                                         const std::string& tablename,
                                         const std::string& colname) const;
    std::filesystem::path bloomIndexMetaPath(const std::string& dbname,
                                             const std::string& tablename) const;
    mutable std::map<std::string, std::vector<std::string>> hashidxLinesCache_;

    // Exclusion constraints, cached per database (same invalidation rules).
    mutable std::map<std::string, std::vector<ExclusionConstraint>> exclusionCache_;
    void invalidateExclusionCache(const std::string& dbname);

    // Auto-increment counters, cached per table. The per-row
    // readNextSeq/writeNextSeq pair used to rewrite the whole <table>.seq
    // file twice per inserted row; the file is now rewritten once per
    // transaction (sequences are non-transactional, matching PostgreSQL).
    mutable std::mutex seqCacheMutex_;
    struct SeqFileState {
        std::map<std::string, int64_t> values;  // colname -> next value
        bool dirty = false;
        bool loaded = false;
    };
    mutable std::map<std::string, SeqFileState> seqFileCache_;
    void flushDeferredSequences();

    // Parsed table schemas, cached per table. getTableSchema used to open
    // and re-parse the .sch file on every call (several per DML row);
    // callers still receive a copy, but the file I/O and parse disappear.
    // The schema file's mtime+nsize are re-stat'ed on every read: another
    // StorageEngine instance in this process (tests, replication) can
    // rewrite the file without touching our invalidation paths.
    mutable std::mutex schemaCacheMutex_;
    struct CachedSchema {
        std::shared_ptr<const TableSchema> schema;
        int64_t mtimeSec = -1;
        int64_t mtimeNsec = -1;
        uintmax_t size = 0;
        bool collationMetadataExists = false;
        int64_t collationMtimeSec = -1;
        int64_t collationMtimeNsec = -1;
        uintmax_t collationSize = 0;
    };
    mutable std::map<std::string, CachedSchema> schemaCache_;
    std::shared_ptr<const TableSchema> getCachedSchema(const std::string& dbname,
                                                       const std::string& tablename) const;
    void invalidateCachedSchema(const std::string& dbname, const std::string& tablename);

    // Hash index helpers
    std::filesystem::path hashIndexPath(const std::string& dbname,
                                         const std::string& tablename,
                                         const std::string& colname) const;
    std::filesystem::path hashIndexMetaPath(const std::string& dbname,
                                             const std::string& tablename) const;
    mutable std::map<std::string, std::unique_ptr<HashIndex>> hashIndexCache_;
    mutable std::map<std::string, std::unique_ptr<class BloomIndex>> bloomIndexCache_;
    HashIndex* getHashIndexForBuild(const std::string& dbname,
                                    const std::string& tablename,
                                    const std::string& colname) const;
    BloomIndex* getBloomIndexForBuild(const std::string& dbname,
                                      const std::string& tablename,
                                      const std::string& colname) const;

    // SP-GiST index cache
    mutable std::mutex spGiSTMutex_;
    mutable std::map<std::string, std::unique_ptr<SPGiSTIndex>> spGiSTCache_;

    // Trigger helpers
    std::filesystem::path triggerPath(const std::string& dbname) const;
    bool loadTriggers(const std::string& dbname,
                      std::vector<Trigger>& triggers) const;
    DBStatus persistTriggers(const std::string& dbname,
                             const std::vector<Trigger>& triggers) const;
    TriggerExecutor triggerExecutor_;
    PlPgsqlQueryExecutor plpgsqlQueryExecutor_;
    PlPgsqlQueryResult plpgsqlQueryNative(const std::string& dbname,
                                         const std::string& sql,
                                         const PlPgsqlQueryOptions& options) const;
    WhenConditionEvaluator whenEvaluator_;

    // Exclusion constraint helpers
    std::filesystem::path exclusionPath(const std::string& dbname) const;
    void writeExclusion(std::ostream& out, const ExclusionConstraint& ec) const;
    ExclusionConstraint readExclusion(std::istream& in) const;
    bool checkExclusionConflict(const std::string& dbname, const std::string& tablename,
                                const ExclusionConstraint& ec, const std::string& newRowBuffer,
                                int64_t excludeRid = -1,
                                bool* scanFailed = nullptr) const;

    // Deferred constraint helpers. kind "check" evaluates the column CHECK
    // expression of colIdx against the row's final version; "unique"
    // re-checks the final value in uniqueCol; "fk" verifies the final local
    // key values exist in refTable. Captured payload fields are retained for
    // diagnostics and compatibility with older single-column queue producers.
    struct DeferredCheck {
        enum class Kind { Check, Unique, ForeignKey, Exclude, ForeignKeyNoAction };
        Kind kind = Kind::Check;
        std::string dbname;
        std::string tablename;
        int64_t rid = -1;
        std::string constraintName;
        size_t colIdx = 0;
        // Additional table CHECK constraints are not tied to a Column slot.
        // Capture their expression so a deferred re-check can survive until
        // the transaction boundary.
        std::string checkExpr;
        // Unique payload
        std::string uniqueCol;
        std::string payloadValue;
        int64_t exceptRid = -1;
        // FK payload
        std::string refTable;
        std::string refCol;
        // Exclude payload: the constraint's element list re-checked at
        // commit time against the row's current version (HOT redirects
        // are followed), so no row image needs capturing here.
        std::vector<std::pair<std::string, std::string>> excludeElements;
        std::string excludeWhere;
        // Composite FK payload. The singular fields above remain populated
        // by older single-column call sites.
        std::vector<std::string> fkPayloadValues;
        std::vector<std::string> fkLocalCols;
        std::vector<std::string> fkRefCols;

        bool isForeignKey() const {
            return kind == Kind::ForeignKey || kind == Kind::ForeignKeyNoAction;
        }
    };
    DBStatus validateDeferredChecks(const std::vector<DeferredCheck>& checks,
        const std::function<bool(const DeferredCheck&)>& selected = {}) const;
    DBStatus deferredCheckStatus(const DeferredCheck& check) const;
    bool runDeferredCheck(const DeferredCheck& dc, DBStatus& failure) const;
    void fillCurrentReadView(ReadView& view) const;
    ReadView foreignKeyReadView() const;
    bool runDeferredParentForeignKeyChecks(const DeferredCheck* first, const DeferredCheck* last) const;
    void queueDeferredParentForeignKeyCheck(const std::string& database,
        const std::string& referencingTable, const ForeignKey& key,
        std::vector<std::string> oldKey);

public:
    // True when the named constraint on this table is currently deferred:
    // metadata (deferrable + initially_deferred in storageParams) combined
    // with SET CONSTRAINTS state for this transaction.
    bool isConstraintCurrentlyDeferred(const std::string& dbname,
                                       const std::string& tablename,
                                       const std::string& constraintName) const;
    // EXISTS(subquery) support: does any row of the table satisfy
    // the parsed conditions?  Delegates to filterRows.
    bool anyRowMatches(const std::string& dbname, const std::string& tablename,
                       const std::vector<Condition>& conds, bool* scanFailed = nullptr,
                       bool* indexReadFailed = nullptr);

private:
    // Copy a physical generation after the caller has acquired the database
    // transaction lock and flushed all durable state.
    friend class DdlTransaction;
    void lockDatabaseForDdl();
    bool recordCreateTableUndo(const std::string& dbname, const TableSchema& table);
    enum class UndoScope { Catalog, Comments, Privileges, Memberships };
    bool ensureCreateUndoImage(const std::string& dbname, UndoScope scope = UndoScope::Catalog);
    bool recoverCreateTableUndo(const std::string& dbname,
                                const std::set<uint64_t>& committed,
                                const std::set<uint64_t>& aborted,
                                const std::set<uint64_t>* excludedByTarget);

    bool physicalBackupLocked(const std::string& dbname,
                              const std::string& backupPath,
                              const MaintenanceProgress& progress = {},
                              bool includeUnloggedMain = false);
    // Restore a physical generation after the caller has acquired the
    // database transaction lock and discarded database-owned caches.
    struct PhysicalRestoreAdmission;
    bool physicalRestoreLocked(const std::string& dbname,
                               const std::string& backupPath,
                               const MaintenanceProgress& progress = {},
                               PhysicalRestoreAdmission* admission = nullptr);

    // Evaluate a single row against conditions, returning matching row indices
    std::set<int64_t> filterRows(const std::string& dbname, const std::string& tablename,
                                 const std::vector<Condition>& conds,
                                 bool* usedIndex = nullptr,
                                 bool* scanFailed = nullptr,
                                 bool* indexReadFailed = nullptr);

    // Referential actions already know the physical rows selected while the
    // referenced relation is locked. Keep that identity inside the storage
    // layer: matching again by column values could update/delete unrelated
    // duplicate rows, while bypassing the normal DML path would omit WAL,
    // indexes, TOAST, triggers and transaction undo.
    struct ReferentialActionContext {
        std::set<std::string> activeDeletes;
        std::set<std::string> activeUpdates;
    };
    struct PartitionReplacement {
        const TableSchema& table;
        const SqlRow& previous;
        const std::string& partition;
        const std::string& subPartition;
        ItemPointer destination{};
        uint32_t fork = 0;
    };
    DBStatus placeInsertPage(const std::string& database, const TableSchema& table,
        PageAllocator& allocator, uint32_t fork, const std::string* tuples, size_t count,
        uint32_t& pageId, uint16_t* slots, size_t& inserted);
    DBStatus flushCopyTuples(InsertBatchSchema& batch);
    DBStatus insertInternal(
        const std::string& dbname, const std::string& tablename,
        const std::map<std::string, std::string>& values,
        const std::set<std::string>& nullColumns,
        std::vector<SqlRow>* insertedRows,
        IdentityOverride identityOverride,
        OwningMutationRows* owningRows = nullptr,
        bool deferVirtualInputs = false,
        SqlRow* conflictingRow = nullptr,
        const OwningSqlRow* arrayDomainInputs = nullptr,
        PartitionReplacement* replacement = nullptr,
        const CopyInputOrder* copyInput = nullptr,
        const SqlNewRowCheck* checkNewRow = nullptr,
        InsertBatchSchema* batchSchema = nullptr,
        const std::string* changedGeneration = nullptr,
        InsertConflictTarget* conflictArbiter = nullptr);
    DBStatus rewriteWithSchema(const std::string& dbname, const std::string& tablename,
                               const TableSchema& table, const std::vector<SqlRow>& rows,
                               const std::string* changedGeneration = nullptr);
    DBStatus removeInternal(
        const std::string& dbname, const std::string& tablename,
        const std::vector<std::string>& conditions,
        std::vector<SqlRow>* deletedRows,
        const SqlDeleteMatcher& deleteMatcher,
        const std::set<int64_t>* exactRids,
        ReferentialActionContext& referentialContext,
        size_t* affectedRows = nullptr,
        const SqlMutationCallbacks* mutationCallbacks = nullptr,
        OwningMutationRows* owningRows = nullptr,
        bool deferVirtualInputs = false);
    struct PartitionUpdate {
        const SqlRow& values;
        const SqlUpdateResolver& resolve;
        std::vector<SqlRow>* updatedRows;
        std::vector<UpdateRowImage>* rowImages;
    };
    DBStatus mutatePartitionRows(
        const std::string& dbname, const TableSchema& table,
        const std::vector<std::string>& conditions, std::vector<SqlRow>* deletedRows,
        const SqlUpdateMatcher& matcher, bool mayRecheck, size_t* affectedRows,
        const PartitionUpdate* update = nullptr);
    DBStatus updateInternal(
        const std::string& dbname, const std::string& tablename,
        const std::map<std::string, std::string>& updates,
        const std::set<std::string>& updateNullColumns,
        const std::vector<std::string>& conditions,
        std::vector<SqlRow>* updatedRows,
        const SqlUpdateResolver& updateResolver,
        const SqlUpdateMatcher& updateMatcher,
        const std::set<int64_t>* exactRids,
        ReferentialActionContext& referentialContext,
        size_t* affectedRows = nullptr,
        std::vector<UpdateRowImage>* rowImages = nullptr,
        const SqlMutationCallbacks* mutationCallbacks = nullptr,
        OwningMutationRows* owningRows = nullptr,
        bool deferVirtualInputs = false);


private:
    // Lock ownership is process-wide so independently constructed embedded
    // backends coordinate exactly like protocol workers. The resource
    // namespace is set from the database operation before table/row/gap locks.
    LockManager& lockManager_;
    // Only teardown may flush already-owned state while a failed rollback
    // quarantines the database from live backends. No terminal ABORT is added.
    std::atomic<bool> shuttingDown_{false};

    // Auto-VACUUM: per-table dead tuple tracking
    mutable std::mutex deadTupleMutex_;
    mutable std::map<std::pair<std::string, std::string>, size_t> deadTupleCounts_;
    // Auto-vacuum requests surfaced by statement threads.  The DML paths
    // used to run vacuum() synchronously when the dead-tuple threshold
    // was crossed, which stalled every concurrent statement on the same
    // table behind a full-table vacuum (the ~30s periodic world-stop:
    // four soak workers crossed the threshold together ~8s into the run).
    // Now the statement path only enqueues the (db, table) pair here and
    // the 200ms background loop performs the vacuum off the query path.
    std::mutex autoVacuumMutex_;
    std::map<std::pair<std::string, std::string>, bool> autoVacuumPending_;

    // Auto-ANALYZE: per-table modification tracking
    mutable std::mutex modifyMutex_;
    mutable std::map<std::pair<std::string, std::string>, size_t> modifyCounts_;

    // Transaction state
    // Transaction execution state is backend/session-local. StorageEngine is
    // shared by all protocol workers, so each worker gets a context keyed by
    // its thread and StorageEngine instance. Global lock/SSI structures below
    // still coordinate concurrent backends.
    struct TxnLogEntry {
        enum class Op { Insert, Update, Delete } op;
        std::string tableName;
        int64_t rowIdx;
        std::string rowData;     // Physical payload, or a full old tuple for partition DELETE
        std::string newRowData;  // UPDATE NEW image
        // UPDATE stores the new tuple in rowIdx and keeps the superseded
        // physical version at previousRowIdx until vacuum.  Older log entries
        // (and INSERT/DELETE) leave this at -1.
        int64_t previousRowIdx = -1;
        // Only Bloom-bearing transactional mutations allocate this owner.
        // These are genuine physical row NULL flags, not decoded text bytes.
        struct BloomNullSnapshot {
            std::vector<bool> row;
            std::vector<bool> next;
        };
        std::shared_ptr<const BloomNullSnapshot> bloomNulls;
        uint32_t heapFork = 0;
        uint64_t partitionRelation = 0;
        bool countsForAnalyze = true;
    };
    struct TxnHeapPage {
        std::string tableName;
        uint32_t pageId;
        uint32_t heapFork = 0;
        uint64_t partitionRelation = 0;
        bool operator<(const TxnHeapPage& other) const {
            return std::tie(tableName, pageId, heapFork, partitionRelation) <
                   std::tie(other.tableName, other.pageId, other.heapFork, other.partitionRelation);
        }
    };
    void logTxnInsert(const std::string& tableName, int64_t rowIdx,
                      const std::string& rowData,
                      const std::vector<bool>* rowNulls, uint32_t heapFork,
                      uint64_t partitionRelation, bool countsForAnalyze);
    bool hasPartitionHeapWrites(const std::string& dbname, const std::string& table = "") const;
    std::shared_ptr<PageAllocator> transactionPartitionHeap(
        const std::string& dbname, const std::string& table, uint32_t fork,
        uint64_t relation);
    bool undoPartitionMutation(const TxnLogEntry& entry);
    void logTxnUpdate(const std::string& tableName, int64_t rowIdx,
                      const std::string& oldRowData,
                      const std::vector<bool>* oldNulls = nullptr,
                      const std::vector<bool>* newNulls = nullptr);
    void logTxnDelete(const std::string& tableName, int64_t rowIdx,
                      const std::string& oldRowData,
                      const std::vector<bool>* rowNulls = nullptr,
                      uint32_t heapFork = 0, uint64_t partitionRelation = 0);
    bool undoVersionedUpdate(const TxnLogEntry& entry);
    bool restoreDeletedRowIndexes(
        const std::string& dbname, const std::string& tablename,
        const TableSchema& tbl, const std::string& rowData, int64_t rid,
        std::set<BloomIndex*>& bloomUndoIndexes,
        const std::vector<bool>* bloomNulls = nullptr);
    bool undoDeletedRow(
        const TxnLogEntry& entry,
        std::set<BloomIndex*>& bloomUndoIndexes);
    struct SsiIndexPredicate;
    struct SsiIndexKey;
    bool recordSsiIndexPredicate(const std::string& dbname, const std::string& tablename,
                                 const Condition& condition, const TableSchema& tbl);
    void recordSsiIndexKeys(const std::string& dbname, const std::string& tablename,
                            const std::string& rowData, const TableSchema& tbl);
    static bool ssiIndexPredicateMatches(const SsiIndexPredicate& predicate,
                                         const SsiIndexKey& key);

    // Savepoint support

    // Catalog snapshot: consistent schema/table list view within a transaction
    struct CatalogSnapshot {
        std::map<std::pair<std::string, std::string>, TableSchema> schemas;
        std::map<std::string, std::vector<std::string>> tableNames;
    };
    void captureCatalogSnapshot();
    void clearCatalogSnapshot();
    void invalidateCatalogSchema(const std::string& dbname, const std::string& tablename);
    // Atomically persist a schema file and invalidate every cached copy only
    // after publication succeeds.
    bool writeSchemaFile(const std::string& dbname,
                         const std::string& tablename,
                         const TableSchema& tbl);
    void invalidateCatalogTableList(const std::string& dbname);

    // SSI (Serializable Snapshot Isolation) read/write sets
    // Relation-qualified row identities.  A (page, slot) pair is only unique
    // within one table; omitting the relation causes false SSI conflicts
    // between unrelated tables.

    // Global active transaction tracking (for ReadView)
    static std::mutex& globalTxnMutex();
    static std::set<uint64_t>& activeTransactions();
    static std::map<uint64_t, std::string>& activeTransactionDatabases();
    struct SsiIndexPredicate {
        std::string dbname;
        std::string tablename;
        std::string indexName;
        std::string op;
        std::string value;
        bool operator<(const SsiIndexPredicate& other) const {
            return std::tie(dbname, tablename, indexName, op, value) <
                   std::tie(other.dbname, other.tablename, other.indexName,
                            other.op, other.value);
        }
    };
    struct SsiIndexKey {
        std::string dbname;
        std::string tablename;
        std::string indexName;
        std::string value;
        bool operator<(const SsiIndexKey& other) const {
            return std::tie(dbname, tablename, indexName, value) <
                   std::tie(other.dbname, other.tablename, other.indexName,
                            other.value);
        }
    };
    // All global transaction bookkeeping must outlive every StorageEngine,
    // including a global engine destroyed with an abandoned transaction.
    // The two mutexes continue to protect their original independent sets.
    struct TransactionRegistry {
        std::mutex txnMutex;
        std::set<uint64_t> active;
        std::map<uint64_t, std::string> databases;
        std::mutex ssiMutex;
        // Relation-qualified row IDs; relation and page sets provide coarser
        // SIREAD coverage when a more precise predicate is unavailable.
        std::map<uint64_t, std::set<std::string>> ssiReadSets;
        std::map<uint64_t, std::set<std::string>> ssiWriteSets;
        std::map<uint64_t, std::set<std::string>> ssiReadRelations;
        std::map<uint64_t, std::set<std::string>> ssiWriteRelations;
        std::map<uint64_t, std::set<std::string>> ssiReadPages;
        std::map<uint64_t, std::set<std::string>> ssiWritePages;
        std::map<uint64_t, std::set<SsiIndexPredicate>> ssiReadIndexPredicates;
        std::map<uint64_t, std::set<SsiIndexKey>> ssiWriteIndexKeys;
        std::map<uint64_t, std::set<uint64_t>> ssiOutEdges;
        std::map<uint64_t, std::set<uint64_t>> ssiInEdges;
    };
    static TransactionRegistry& transactionRegistry();

    // Row-Level Security: per-thread current user (for transparent RLS application)
    inline static thread_local std::string rlsCurrentUser_;
    inline static thread_local std::string moneyLocale_ = "C";

private:
    DBStatus publishConstraintSchema(const std::string& dbname, const std::string& tablename,
        const TableSchema& before, const TableSchema& after,
        const std::string& name, bool validated);
    DBStatus publishConstraintValidation(const std::string& dbname, const std::string& tablename,
        const std::string& name, bool validated);
    template<class Builder>
    decltype(auto) withQueryBindingMetadata(const std::string& dbname,
        const std::string& sql,bool finalizeUnknownOutput,
        const std::function<std::optional<QueryRelationMetadata>(const std::string&)>& queryRelations,
        Builder&& builder) const;
    void startBackgroundWorker();
    void stopBackgroundWorker();
    void backgroundWorkerLoop();
    void backgroundWalFlush();
    void backgroundBufferFlush();
    void backgroundCheckpoint(uint32_t intervalMs);
    void backgroundAutoVacuum();
    void backgroundArchiveWAL();

    std::thread backgroundThread_;
    std::atomic<bool> backgroundStop_{false};
    std::mutex backgroundMutex_;
    std::condition_variable backgroundCv_;
    uint32_t backgroundLoopDelayMs_ = 200;
    uint32_t backgroundCheckpointIntervalMs_ = 300000; // 5 minutes
    std::chrono::steady_clock::time_point lastBackgroundCheckpoint_;

    DBStatus finishPrepared(const std::string& xid, bool commit, bool sqlStatement = false);
    DBStatus finishPreparedRecord(const std::string& xid, bool commit, bool sqlStatement);
    DBStatus commitPreparedRecord(const std::filesystem::path& path,
                                  const PreparedTransactionRecord& record);
    DBStatus rollbackPreparedRecord(const std::filesystem::path& path,
                                    const PreparedTransactionRecord& record);

    bool readVisibleRowByRid(const std::string& dbname, PageAllocator* pa, int64_t rid,
                             std::string& rowBuffer, const TableSchema& tbl, const ReadView* readView,
                             bool* readFailed, bool* writtenByCommand) const;

    struct TransactionContext {
        std::map<std::string, bool> constraintMode; // name -> deferred?
        std::map<uint64_t, std::vector<DeferredCheck>> deferredChecks;
        bool inTransaction = false;
        // An incomplete physical rollback is still a live transaction graph.
        // Only its explicit rollback retry may access the affected database.
        bool rollbackPending = false;
        bool rollbackRunning = false;
        Lsn rollbackAbortLsn = INVALID_LSN;
        bool deferDatabaseBeginRequested = false;
        bool databaseOwnershipDeferred = false;
        bool promotingDatabaseOwnership = false;
        bool readOnly = false;
        bool preserveBackupOnRollback = false;
        std::string txnDB;
        // Pinned under physical BEGIN/promotion ownership and retained until
        // terminal WAL I/O completes, independently of the public name cache.
        std::shared_ptr<WALManager> transactionWalOwner;
        // Zero is a valid empty-WAL position. Invalidate the receipt whenever
        // physical ownership is replaced; a different generation cannot prove
        // that this reserved xid has never been used by a persistent change.
        std::optional<Lsn> transactionWalStart;
        bool commitPublicationRequired = false;
        PublicationEdits publicationEdits;
        bool publicationJournalAttempted = false;
        bool snapshotImported = false;
        bool snapshotAcquired = false;
        // Like PostgreSQL's FirstSnapshotSet: once used, a user subabort
        // cannot make transaction characteristics configurable again.
        bool querySnapshotUsed = false;
        bool accessedTemporaryObjects = false;
        bool hasRead = false;
        bool hasWrite = false;
        std::string txnBackupPath;
        bool transactionBackupDirty = false;
        std::shared_ptr<TruncateUndoContext> truncateUndo;
        bool scopedDdlCommitUncertain = false;
        bool hasScopedMetadataUndo = false;
        std::shared_ptr<void> createTableUndoFence;
        bool createTableUndoCleanupFailed = false;
        bool restoreBackupBeforeRowUndo = false;
        size_t txnLogSizeAtBackup = 0;
        size_t ddlUndoSizeAtBackup = 0;
        uint64_t currentTxnId = 0;
        uint32_t currentCommandId = 0;
        uint32_t nextComboCommandId = 1;
        std::set<std::string> commandInternalRelations;
        // Only negative domain lookups on schemas already in catalogSnapshot.
        // A new command or a change of catalog ownership ends their validity.
        std::set<std::string> commandTablesWithoutDomains;
        ReadView readView;
        IsolationLevel txnIsolationLevel = IsolationLevel::REPEATABLE_READ;
        std::vector<TxnLogEntry> txnLog;
        // Full-text/GIN/GiST/SP-GiST/BRIN are file-rewrite access methods.
        // Defer their rebuild to the transaction boundary so concurrent
        // snapshots never overwrite one another's sidecar state.
        std::set<std::string> specializedIndexTables;
        std::vector<std::function<bool()>> ddlUndoActions;
        struct SavepointState {
            std::string name;
            size_t txnLogSize = 0;
            size_t ddlUndoSize = 0;
            size_t logicalChangeSize = 0;
            size_t publicationEditSize = 0;
            // SET CONSTRAINTS IMMEDIATE can drain events that predate this
            // savepoint. Keep the common path O(1), but lazily snapshot the
            // prefix if a later mode switch is about to remove those events.
            size_t deferredCheckSize = 0;
            std::optional<std::vector<DeferredCheck>> deferredCheckSnapshot;
            std::map<std::string, bool> constraintMode;
            std::string ddlBackupPath;
            LockManager::LockCheckpoint lockCheckpoint;
            bool tempNamespaceCreated = false;
            std::set<std::string> tempTables;
            std::map<std::string, std::string> tempTableOnCommit;
            std::set<std::string> tempTablesCreatedInTransaction;
            bool internalStatement = false;
            bool readOnly = false;
            // Proof of the actual physical and catalog image at this point,
            // rather than an epoch/hasWrite assumption. Opaque and backend-local.
            std::shared_ptr<SavepointImageReceipt> imageReceipt;
        };
        std::vector<SavepointState> savepoints;
        bool tempNamespaceAtTransactionStart = false;
        std::set<std::string> tempTablesAtTransactionStart;
        std::map<std::string, std::string>
            tempTableOnCommitAtTransactionStart;
        std::set<std::string> tempTablesCreatedAtTransactionStart;
        bool containsSavepoint(const std::string& name) const {
            for (const auto& savepoint : savepoints) {
                if (savepoint.name == name) return true;
            }
            return false;
        }
        std::vector<uint64_t> txnSubTxnIds;       // current transaction's subtransaction IDs
        std::optional<CatalogSnapshot> catalogSnapshot;
        uint64_t catalogSchemaRevision = 0;
        uint64_t commandCatalogRevision = 0;
        bool holdsCommandCatalog(const std::string& database) const {
            return inTransaction && txnDB == database && readView.commandIdVisibility &&
                databaseSharedLock && databaseSharedLock->owns_lock() &&
                commandCatalogRevision == catalogSchemaRevision;
        }
        std::map<std::pair<std::string, size_t>, std::shared_ptr<const UDFInfo>> triggerRoutines;
        struct PreparedRoutineRead {
            std::shared_ptr<PreparedQuery> query;
            const Session* session = nullptr;
            std::string searchPath, username, role, timeZone;
            int timeZoneOffset = 0;
            std::vector<QueryBindingDatum> declarations;
        };
        std::map<std::string, std::shared_ptr<PreparedRoutineRead>, std::less<>> routineReads;
        std::set<std::string> txnReadRids;        // relation-qualified RIDs
        std::set<std::string> txnWrittenRids;     // relation-qualified RIDs
        std::set<std::string> txnReadRelations;  // coarse SIREAD relation coverage
        std::set<std::string> txnWrittenRelations;
        std::set<std::string> txnReadPages;       // relation-qualified page SIREAD
        std::set<std::string> txnWrittenPages;
        // Physical heap pages that this transaction must consider for
        // transaction-scoped writeback, independent of SSI bookkeeping.
        std::set<TxnHeapPage> txnHeapWritebackPages;
        std::set<SsiIndexPredicate> txnReadIndexPredicates;
        std::set<SsiIndexKey> txnWrittenIndexKeys;
        // Pages whose pre-image has already been logged in this transaction.
        // Recovery's undo pass replays before-images newest-to-oldest and
        // terminates at the earliest image, so only the first one per page is
        // required to restore the pre-transaction state; duplicates are pure
        // WAL amplification for multi-write transactions. The owning xid is
        // tracked so a new transaction automatically discards the stale set.
        std::map<std::string, std::pair<uint64_t, Lsn>>
            txnLoggedBeforePages;
        // Logical decoding buffer (P2-5): row changes captured by the DML
        // write paths, streamed into logical replication slots at commit
        // and discarded on rollback.
        struct LogicalChangeBuf {
            std::string table;
            int op = 0;  // 0=insert 1=update 2=delete 3=truncate
            std::string oldRow;
            std::string newRow;
        };
        std::vector<LogicalChangeBuf> txnLogicalChanges;
        // Sequence values are backend-local but deliberately not part of
        // transaction/savepoint snapshots.  This fallback state is used by
        // storage-level callers that do not have a protocol Session bound.
        std::map<std::string, int64_t> sequenceLastValues;
        std::string lastvalDb;
        std::string lastvalSeq;
        int64_t lastvalValue = 0;
        bool lastvalDefined = false;
        std::shared_ptr<DatabaseMutex> databaseTxnMutex;
        std::unique_ptr<std::shared_lock<DatabaseMutex>> databaseSharedLock;
        std::unique_ptr<std::unique_lock<DatabaseMutex>> databaseExclusiveLock;
        // Only the contiguous prefix of fully indexed ordinary INSERTs is
        // eligible for a negative partial-unique lookup in this transaction.
        std::optional<size_t> indexedInsertLogEnd = 0;
        TriggerCtx triggerContext;
        void clearMutationLog() {
            txnLog.clear();
            indexedInsertLogEnd = 0;
        }
    };

    mutable std::mutex transactionContextsMutex_;
    mutable std::map<std::thread::id, std::unique_ptr<TransactionContext>> transactionContexts_;
    TransactionContext& transactionContext() const;
    DBStatus createSavepoint(const std::string& name, bool internalStatement);
    DBStatus finishDatabaseIndependentTransaction();
    void requireDatabaseTransactionOwnership(const std::string& dbname = {}) const;
    bool hasUserSavepoint() const;
    void ensureTransactionSnapshot() const;
    bool markTupleDeletedByCurrentCommand(
        char* rowBuffer, size_t len, uint32_t formatVersion);
    mutable std::mutex catalogSnapshotMutex_;
};

// Column type constructors
Column makeIntColumn(const std::string& name, bool isNull, int scale, bool isPK = false, bool isUnsigned = false);
Column makeStringColumn(const std::string& name, bool isNull, size_t length, bool isPK = false);
Column makeDateColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeVarCharColumn(const std::string& name, bool isNull, size_t maxLen, bool isPK = false);
Column makeNCharColumn(const std::string& name, bool isNull, size_t length, bool isPK = false);
Column makeNVarCharColumn(const std::string& name, bool isNull, size_t maxLen, bool isPK = false);
Column makeTimestampColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeTimestamptzColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeTextColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeBlobColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeBinaryColumn(const std::string& name, bool isNull, size_t length, bool isPK = false);
Column makeVarBinaryColumn(const std::string& name, bool isNull, size_t length, bool isPK = false);
Column makeJsonColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeJsonbColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeXmlColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeFloatColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeDoubleColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeMoneyColumn(const std::string& name, bool isNull, bool isPK = false);
Column makePointColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeINetColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeCidrColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeDecimalColumn(const std::string& name, bool isNull, int precision, int scale, bool isPK = false);
Column makePgLsnColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeBooleanColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeUuidColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeTimeColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeTimetzColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeDateTimeColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeIntervalColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeInt4RangeColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeInt8RangeColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeNumRangeColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeTsRangeColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeTstzRangeColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeDateRangeColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeTsVectorColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeTsQueryColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeLineColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeLsegColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeBoxColumn(const std::string& name, bool isNull, bool isPK = false);
Column makePathColumn(const std::string& name, bool isNull, bool isPK = false);
Column makePolygonColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeCircleColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeMacAddrColumn(const std::string& name, bool isNull, bool isPK = false);
Column makeMacAddr8Column(const std::string& name, bool isNull, bool isPK = false);
Column makeBitColumn(const std::string& name, bool isNull, size_t length, bool isPK = false);
Column makeVarBitColumn(const std::string& name, bool isNull, size_t length, bool isPK = false);
Column makeJsonPathColumn(const std::string& name, bool isNull, bool isPK = false);

} // namespace dbms
