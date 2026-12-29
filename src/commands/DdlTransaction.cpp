// ============================================================================
// DDL Transaction Skeleton — Phase 4 Wave 0.4
// ============================================================================

#include "commands/DdlTransaction.h"
#include "common/DbError.h"
#include "process/AdvisoryLockManager.h"
#include "common/NotificationManager.h"
#include "catalog/CatalogService.h"
#include "catalog/systables.h"
#include <algorithm>
#include <iostream>

extern dbms::StorageEngine g_engine;

namespace dbms {

namespace {

uint8_t walInfoForOp(DdlTransaction::RecordedOp::Op op) {
    switch (op) {
        case DdlTransaction::RecordedOp::Op::Create: return XLOG_CATALOG_CREATE;
        case DdlTransaction::RecordedOp::Op::Drop:   return XLOG_CATALOG_DROP;
        case DdlTransaction::RecordedOp::Op::Update: return XLOG_CATALOG_UPDATE;
    }
    return XLOG_CATALOG_UPDATE;
}

bool undoIndexCreate(StorageEngine& engine, const std::string& db,
                     const DdlTransaction::RecordedOp& op) {
    if (db.empty() || op.extra.empty() || op.name.empty()) return false;

    // Current-format index creation always publishes the durable SQL-name
    // mapping before recording the DDL undo. Resolve the physical access
    // method from that mapping instead of assuming every index is a B-tree
    // keyed by its SQL name.
    const auto named = engine.getNamedIndex(db, op.extra, op.name);
    if (!named) return false;

    DBStatus status = engine.dropIndexByAccessMethod(db, op.extra, named->key,
                                                     named->accessMethod);
    if (status != DBStatus::OK ||
        !engine.unregisterIndexName(db, op.extra, op.name)) {
        return false;
    }

    // CREATE INDEX also publishes a pg_class/pg_depend entry. Remove it in
    // the same undo action when a snapshot was not used by an older caller.
    auto& catalog = engine.catalogService().get(db);
    const auto tableName = CatalogService::logicalName(op.extra);
    const std::string schema = tableName.schema.empty() ? "public" : tableName.schema;
    const auto relation = catalog.resolveRelationSnapshot(op.name, {schema});
    if (!relation || relation->relkind != 'i') return true;
    const Oid indexOid = relation->oid;
    std::string error;
    return catalog.dropObject(PgClassOid_Class, indexOid,
                              CatalogManager::DropBehavior::Cascade, &error);
}

bool undoTableCreate(StorageEngine& engine, const std::string& db,
                     const DdlTransaction::RecordedOp& op) {
    const DBStatus storageStatus = engine.dropTable(db, op.name);
    if (storageStatus != DBStatus::OK &&
        storageStatus != DBStatus::TABLE_NOT_FOUND) {
        return false;
    }

    auto& catalog = engine.catalogService().get(db);
    const auto name = CatalogService::logicalName(op.name);
    const std::string logicalName = name.schema.empty()
        ? name.name : name.schema + "." + name.name;
    const auto relation =
        catalog.resolveRelationSnapshot(logicalName, {"public"});
    if (!relation) return true;
    if (relation->relkind != 'r') return false;

    const Oid relationOid = relation->oid;
    std::string error;
    if (!catalog.dropObject(
            PgClassOid_Class, relationOid,
            CatalogManager::DropBehavior::Cascade, &error)) {
        return false;
    }
    // A dirty physical snapshot is about to replace the entire database
    // directory and evict this CatalogManager. Do not retry the failing
    // catalog publication that caused the statement rollback; the snapshot
    // is the authoritative durable undo in this path.
    if (engine.hasTransactionBackup() &&
        engine.transactionBackupDirty()) {
        return true;
    }
    return catalog.persistAll();
}

} // anonymous namespace

DdlTransaction::DdlTransaction(Session& session)
    : session_(&session), database_(session.currentDB), engine_(g_engine) {}

DdlTransaction::DdlTransaction(StorageEngine& engine, const std::string& database,
                               Session* sqlSession)
    : session_(sqlSession), database_(database), engine_(engine) {}

DdlTransaction::~DdlTransaction() {
    if (active_ && !committed_) {
        try { rollback(); }
        catch (const std::exception& error) {
            std::cerr << "DDL rollback secondary error: " << error.what() << std::endl;
        } catch (...) {
            std::cerr << "DDL rollback secondary error: unknown exception" << std::endl;
        }
    }
    // A statement trigger can acquire a transaction lock during implicit DDL.
    // Explicit transactions retain their locks until the outer commit/abort.
    if (startedByUs_ && session_ && session_->advisoryOwnerId)
        advisoryLockManager().releaseTransaction(session_->advisoryOwnerId);
}

bool DdlTransaction::enableSnapshotRollback() {
    snapshotRollbackEnabled_ = true;
    if (!active_) return true;
    if (!engine_.inTransaction()) return false;

    if (active_) {
        const bool hadBackup = engine_.hasTransactionBackup();
        engine_.preserveTransactionBackupOnRollback(true);
        engine_.restoreTransactionBackupBeforeRowUndo(true);
        const bool created = engine_.createTransactionBackup();
        if (created && !hadBackup) snapshotCreatedByThis_ = true;
        return created;
    }
    return true;
}

void DdlTransaction::markSnapshotDirty() {
    snapshotDirty_ = true;
    engine_.markTransactionBackupDirty();
}

bool DdlTransaction::prepareSnapshot() {
    if (!active_ || !snapshotRollbackEnabled_ || !engine_.inTransaction()) return false;
    // An outer transaction's first image is reserved for full rollback.
    // A later statement can restore its own image without undoing earlier DDL.
    if (!startedByUs_ && engine_.transactionBackupDirty())
        return !statementBackupPath_.empty() ||
               engine_.createDdlStatementBackup(statementBackupPath_);
    return enableSnapshotRollback();
}

bool DdlTransaction::begin(SnapshotTiming timing) {
    const bool deferSnapshot = timing == SnapshotTiming::BeforeChange;
    if (deferSnapshot && (!snapshotRollbackEnabled_ || database_.empty())) return false;
    if (engine_.inTransaction()) {
        if (engine_.transactionDatabase() != database_) return false;
        active_ = true;
        startedByUs_ = false;
        try {
            if (deferSnapshot) {
                const auto status = engine_.ensureDatabaseTransactionOwnership(database_);
                if (status != DBStatus::OK)
                    throw DbError(sqlstateForDBStatus(status),
                                  "could not acquire database transaction ownership");
                engine_.lockDatabaseForDdl();
            } else if (snapshotRollbackEnabled_ && !prepareSnapshot()) {
                throw DbError("58030", "could not create DDL rollback snapshot");
            }
        } catch (const DbError&) {
            // The caller owns the surrounding SQL transaction, including
            // recovery from a lock timeout or a failed snapshot.
            active_ = false;
            throw;
        }
        return true;
    }
    if (database_.empty()) {
        // CREATE/DROP DATABASE 等跨库命令在没有 currentDB 时也能执行，
        // 这里先激活事务状态，实际操作自行使用合适的 dbname。
        active_ = true;
        startedByUs_ = false;
        return true;
    }
    DBStatus st = engine_.beginTransaction(database_, snapshotRollbackEnabled_);
    if (st == DBStatus::LOCK_CONFLICT) {
        throw DbError("55P03", "could not obtain database transaction lock");
    }
    if (st == DBStatus::IO_ERROR)
        throw DbError(sqlstateForDBStatus(st), "could not start DDL transaction");
    active_ = (st == DBStatus::OK);
    startedByUs_ = active_;
    if (startedByUs_ && !deferSnapshot) {
        engine_.preserveTransactionBackupOnRollback(snapshotRollbackEnabled_);
        if (snapshotRollbackEnabled_) {
            snapshotCreatedByThis_ = true;
            engine_.restoreTransactionBackupBeforeRowUndo(true);
        }
        if (snapshotRollbackEnabled_ && !engine_.createTransactionBackup()) {
            const auto status = engine_.rollbackTransaction();
            active_ = false;
            startedByUs_ = false;
            if (status != DBStatus::OK)
                throw DbError(sqlstateForDBStatus(status), "could not roll back failed DDL snapshot");
            throw DbError("58030", "could not create DDL rollback snapshot");
        }
    }
    return active_;
}

bool DdlTransaction::prepareMaterializedViewPopulation() {
    if (!active_ || !snapshotRollbackEnabled_ || !engine_.inTransaction()) return false;
    if (!startedByUs_ && engine_.transactionBackupDirty()) {
        // Earlier DDL already owns the transaction image. Capture a statement
        // preimage with its row and catalog undo positions before changing the heap.
        std::string name = "__dbms_materialized_view_population";
        if (engine_.createStatementSavepoint(name) != DBStatus::OK) return false;
        populationSavepoint_ = std::move(name);
    } else {
        // A prior no-op can leave an unused image from before later DML.
        // Capture the current state so those writes survive this command's failure.
        if (engine_.hasTransactionBackup()) engine_.discardTransactionBackup(database_);
        if (!prepareSnapshot()) return false;
    }
    populationTransaction_ = engine_.currentTxnId();
    populationSchema_.materializedPopulation_ = true;
    const auto& context = engine_.transactionContext();
    if (!context.readView.commandIdVisibility &&
        (context.txnIsolationLevel == IsolationLevel::READ_COMMITTED ||
         context.txnIsolationLevel == IsolationLevel::READ_UNCOMMITTED))
        engine_.refreshReadView();
    return true;
}

void DdlTransaction::recordCreate(DdlObjectKind kind, const std::string& name,
                                  const std::string& extra,
                                  std::optional<std::vector<uint32_t>> inputTypes) {
    RecordedOp op{RecordedOp::Op::Create, kind, name, extra,std::move(inputTypes)};
    ops_.push_back(op);
    writeWal(op);
}

void DdlTransaction::recordDrop(DdlObjectKind kind, const std::string& name,
                                const std::string& extra) {
    RecordedOp op{RecordedOp::Op::Drop, kind, name, extra};
    ops_.push_back(op);
    writeWal(op);
}

void DdlTransaction::recordUpdate(DdlObjectKind kind, const std::string& name,
                                  const std::string& extra) {
    RecordedOp op{RecordedOp::Op::Update, kind, name, extra};
    ops_.push_back(op);
    writeWal(op);
}

bool DdlTransaction::commit() {
    if (!active_) return committed_;

    if (!populationSavepoint_.empty() &&
        engine_.releaseSavepoint(populationSavepoint_) != DBStatus::OK) {
        rollback();
        return false;
    }

    if (startedByUs_ && engine_.inTransaction()) {
        // Make the engine own CREATE undo before commit can encounter a
        // failure and initiate rollback. A failed rollback must not depend
        // on this statement wrapper surviving stack unwinding.
        const std::string db = database_;
        for (const auto& op : ops_) {
            if (op.op != RecordedOp::Op::Create) continue;
            const std::string undoDb = db.empty() ? op.extra : db;
            engine_.registerDdlUndo([engine = &engine_, undoDb, op]() {
                return DdlTransaction::undoCreate(*engine, undoDb, op);
            });
        }
        ops_.clear();
        auto& notifications = notificationManager();
        if (session_ && notifications.inTransaction(session_->pid) &&
            !notifications.prepareCommitTransaction(session_->pid)) {
            std::cerr << "ERROR: too many notifications in the NOTIFY queue "
                         "(SQLSTATE 54000)" << std::endl;
            rollback();
            return false;
        }
        const DBStatus status = engine_.commitTransaction();
        if (status != DBStatus::OK) {
            std::cerr << "DDL transaction commit failed (SQLSTATE "
                      << sqlstateForDBStatus(status) << ")" << std::endl;
            // StorageEngine rolls back row-level changes for deferred-check
            // and SSI failures.  The wrapper still owns physical DDL changes
            // and must restore its statement snapshot before reporting the
            // failure to the executor.
            rollback();
            return false;
        }
    }

    if (startedByUs_) {
        engine_.discardTransactionBackup(database_);
    } else if (engine_.inTransaction()) {
        // A DDL wrapper is statement-scoped, while the engine transaction may
        // span many statements. Preserve CREATE undo actions in that outer
        // transaction so COMMIT/ROLLBACK and SAVEPOINT see the complete DDL
        // history instead of only the last statement.
        const std::string db = database_;
        for (const auto& op : ops_) {
            if (op.op != RecordedOp::Op::Create) continue;
            const std::string undoDb = db.empty() ? op.extra : db;
            engine_.registerDdlUndo([engine = &engine_, undoDb, op]() {
                return DdlTransaction::undoCreate(*engine, undoDb, op);
            });
        }
    }
    if (!statementBackupPath_.empty()) {
        engine_.discardDdlStatementBackup(statementBackupPath_);
        statementBackupPath_.clear();
    }
    ops_.clear();
    committed_ = true;
    active_ = false;
    return true;
}

void DdlTransaction::rollback() {
    if (!active_) return;
    if (!populationSavepoint_.empty() && engine_.inTransaction()) {
        auto status = snapshotDirty_ ? engine_.rollbackToSavepoint(populationSavepoint_)
                                     : DBStatus::OK;
        if (status == DBStatus::OK) status = engine_.releaseSavepoint(populationSavepoint_);
        if (status != DBStatus::OK && engine_.inTransaction() &&
            engine_.rollbackTransaction() != DBStatus::OK) return;
        ops_.clear();
        active_ = false;
        return;
    }
    if (startedByUs_ && engine_.inTransaction()) {
        const std::string db = database_;
        for (const auto& op : ops_) {
            if (op.op != RecordedOp::Op::Create) continue;
            const std::string undoDb = db.empty() ? op.extra : db;
            engine_.registerDdlUndo([engine = &engine_, undoDb, op]() {
                return DdlTransaction::undoCreate(*engine, undoDb, op);
            });
        }
        ops_.clear();
        const DBStatus status = engine_.rollbackTransaction();
        if (status != DBStatus::OK) {
            std::cerr << "DDL rollback incomplete (SQLSTATE "
                      << sqlstateForDBStatus(status)
                      << "); retaining engine transaction and recovery image" << std::endl;
            return;
        }
        engine_.discardTransactionBackup(database_);
        committed_ = false;
        active_ = false;
        return;
    }
    // 按后进先出顺序撤销 CREATE 操作。
    for (auto it = ops_.rbegin(); it != ops_.rend(); ++it) {
        if (it->op == RecordedOp::Op::Create) {
            if (!undoCreate(*it)) {
                std::cerr << "DDL rollback warning: failed to undo creation of "
                          << kindString(it->kind) << " " << it->name << std::endl;
            }
        }
    }
    if (startedByUs_) {
        // rollbackTransaction restores row-level state, but the DDL wrapper
        // owns the physical snapshot created in begin(). Leaving it behind
        // makes the next process startup mistake an already-rolled-back
        // statement for an in-progress DDL and restore stale files.
        engine_.discardTransactionBackup(database_);
    } else if (!startedByUs_ && engine_.inTransaction() &&
               !statementBackupPath_.empty()) {
        if (snapshotDirty_) {
            if (!engine_.restoreDdlStatementBackup(
                    statementBackupPath_)) {
                std::cerr << "DDL rollback warning: failed to restore "
                             "statement snapshot for "
                          << database_ << std::endl;
                // A failed statement restore cannot safely admit later
                // writes. Fall back to full transaction rollback; if that
                // fails too, its graph/locks/images remain owned for retry.
                if (engine_.rollbackTransaction() != DBStatus::OK) return;
            }
        } else {
            engine_.discardDdlStatementBackup(statementBackupPath_);
        }
        statementBackupPath_.clear();
    } else if (!startedByUs_ && engine_.inTransaction() &&
               snapshotRollbackEnabled_ && snapshotDirty_ &&
               !database_.empty()) {
        if (!engine_.restoreTransactionBackup(database_)) {
            std::cerr << "DDL rollback warning: failed to restore database snapshot for "
                      << database_ << std::endl;
            if (engine_.rollbackTransaction() != DBStatus::OK) return;
        }
    } else if (!startedByUs_ && engine_.inTransaction() &&
               snapshotRollbackEnabled_ && !snapshotDirty_) {
        if (snapshotCreatedByThis_) {
            engine_.discardTransactionBackup(database_);
        }
    }
    ops_.clear();
    committed_ = false;
    active_ = false;
}

std::string DdlTransaction::kindString(DdlObjectKind kind) const {
    switch (kind) {
        case DdlObjectKind::Database:   return "database";
        case DdlObjectKind::Schema:     return "schema";
        case DdlObjectKind::Table:      return "table";
        case DdlObjectKind::Index:      return "index";
        case DdlObjectKind::Sequence:   return "sequence";
        case DdlObjectKind::Domain:     return "domain";
        case DdlObjectKind::Type:       return "type";
        case DdlObjectKind::View:       return "view";
        case DdlObjectKind::MaterializedView: return "materialized_view";
        case DdlObjectKind::Function:   return "function";
        case DdlObjectKind::Procedure:  return "procedure";
        case DdlObjectKind::Trigger:    return "trigger";
        case DdlObjectKind::Policy:     return "policy";
        case DdlObjectKind::Collation:  return "collation";
    }
    return "object";
}

bool DdlTransaction::undoCreate(const RecordedOp& op) {
    const std::string db = database_.empty() ? op.extra : database_;
    return undoCreate(engine_, db, op);
}

bool DdlTransaction::undoCreate(StorageEngine& engine, const std::string& db,
                                const RecordedOp& op) {
    if (db.empty() && op.kind != DdlObjectKind::Database) return false;

    switch (op.kind) {
        case DdlObjectKind::Database:
            engine.dropDatabase(op.name);
            break;
        case DdlObjectKind::Schema: {
            const DBStatus marker = engine.dropSchemaMarker(db, op.name);
            if (marker != DBStatus::OK && marker != DBStatus::TABLE_NOT_FOUND)
                return false;
            auto& catalog = engine.catalogService().get(db);
            const auto* nameSpace = catalog.findNamespaceByName(op.name);
            if (!nameSpace) return true;
            const Oid oid = nameSpace->oid;
            std::string error;
            if (!catalog.dropObject(PgClassOid_Namespace, oid,
                    CatalogManager::DropBehavior::Cascade, &error)) return false;
            // A dirty physical image replaces this catalog during rollback.
            return (engine.hasTransactionBackup() && engine.transactionBackupDirty()) ||
                catalog.persistAll();
        }
        case DdlObjectKind::Table:
            return undoTableCreate(engine, db, op);
        case DdlObjectKind::Index:
            return undoIndexCreate(engine, db, op);
        case DdlObjectKind::Sequence:
            engine.dropSequence(db, op.name);
            break;
        case DdlObjectKind::Domain:
            engine.dropDomain(db, op.name);
            break;
        case DdlObjectKind::Type:
            engine.dropCompositeType(db, op.name);
            break;
        case DdlObjectKind::View:
            return engine.dropView(db, op.name) == DBStatus::OK;
        case DdlObjectKind::MaterializedView:
            return engine.dropMaterializedView(db, op.name) == DBStatus::OK;
        case DdlObjectKind::Function: {
            const auto schema=op.extra.empty()?"public":op.extra;
            if(op.inputTypes) {
                const auto routine=engine.getUDFBySignature(db,op.name,*op.inputTypes,schema);
                if(routine.expression.empty())return true;
                if(engine.dropUDFBySignature(db,op.name,*op.inputTypes,schema)!=DBStatus::OK)return false;
                if(routine.oid)engine.catalogService().get(db).dropProc(routine.oid);
                return true;
            }
            const bool hadUdf = engine.udfExists(db, op.name,schema);
            const bool hadTvf = op.extra.empty() && engine.tvfExists(db, op.name);
            if (!hadUdf && !hadTvf) return false;
            bool removed = false;
            if (hadUdf) removed = engine.dropUDF(db, op.name,schema) == DBStatus::OK || removed;
            if (hadTvf) removed = engine.dropTVF(db, op.name) == DBStatus::OK || removed;
            return removed;
        }
        case DdlObjectKind::Procedure:
            return engine.dropProcedure(db, op.name,op.extra.empty()?"public":op.extra) == DBStatus::OK;
        case DdlObjectKind::Trigger:
            return engine.dropTrigger(db, op.name, op.extra) == DBStatus::OK;
        case DdlObjectKind::Policy:
            if (op.extra.empty()) return false;
            return engine.dropPolicy(db, op.extra, op.name) == DBStatus::OK;
        case DdlObjectKind::Collation:
            return engine.dropCollation(db, op.name) == DBStatus::OK;
        default:
            return false;
    }
    return true;
}

void DdlTransaction::writeWal(const RecordedOp& op) {
    const std::string& db = database_.empty() ? op.extra : database_;
    if (db.empty()) return;
    engine_.walCatalogChange(db, walInfoForOp(op.op), kindString(op.kind), op.name);
}

} // namespace dbms
