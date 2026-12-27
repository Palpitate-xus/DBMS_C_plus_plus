#pragma once

#include "oid.h"
#include "systables.h"
#include <memory>
#include <functional>
#include <map>
#include <vector>
#include <unordered_map>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>

namespace dbms {

struct CatalogPersistenceState;
struct CatalogImageSet;

// ============================================================================
// Catalog 管理器
//
// 职责：
//   1. 管理所有系统表（pg_namespace, pg_class, pg_attribute, pg_type,
//      pg_proc, pg_depend）的内存缓存
//   2. 提供按 OID / 名称的查询索引
//   3. 维护 OID 分配器
//   4. 持久化/加载系统表数据
//   5. 提供依赖追踪接口（CASCADE / RESTRICT 基础）
//
// Pointer-returning inspection APIs require external serialization across the
// whole pointer use. Any mutation/reload invalidates their returned pointers.
// Runtime/concurrent callers must use the copy-returning get*/Snapshot APIs.
// Their values remain valid independently of later catalog mutation/destruction.
// 当前简化假设：
//   - 持久化格式：每表一个 CSV 文件
//   - 后续 Phase 3/4 迁移到真正的 HeapTuple/页面格式
// ============================================================================

class CatalogManager {
public:
    // dbPath: 数据库数据目录（如 data/base/mydb/）
    explicit CatalogManager(const std::string& dbPath);
    // Service-owned generations publish through their checked database
    // owner, never from an arbitrary last lease's destructor.
    CatalogManager(const std::string& dbPath, bool persistOnDestruction);
    ~CatalogManager();
    struct MetadataSnapshot {
        std::vector<PgNamespaceRow> namespaces;
        std::vector<PgClassRow> relations;
        std::vector<PgAttributeRow> attributes;
        std::vector<PgTypeRow> types;
        std::vector<PgProcRow> routines;
        std::vector<PgEnumRow> enumLabels;
        bool systemAttributesMaterialized = false;
        std::vector<PgAttrdefRow> defaults;
        std::vector<PgDependRow> dependencies;
        bool defaultObjectsIncluded = false;
    };
    // A catalog scan captures either the attribute defaults or the dependency
    // edges in a single catalog generation.
    enum class DefaultCatalogKind { Attrdef, Depend };
    struct DefaultCatalogSnapshot {
        MetadataSnapshot declaration;
        std::vector<PgAttrdefRow> defaults;
        std::vector<PgDependRow> dependencies;
        DefaultCatalogKind kind = DefaultCatalogKind::Attrdef;
        bool loaded = false;
    };
    // One immutable, owned set of declarations. Defaults and dependency
    // edges require the separate complete metadataSnapshot() API.
    // These positions are local to one immutable declaration set. Retain
    // every match in source order, including equal names across schemas.
    struct DeclarationSnapshot final : MetadataSnapshot {
        explicit DeclarationSnapshot(MetadataSnapshot rows) : MetadataSnapshot(std::move(rows)) {}
        const std::vector<size_t>& relationPositions(Oid oid) const;
        const std::vector<size_t>& relationPositions(std::string_view name) const;
    private:
        void indexRelations() const;
        mutable std::once_flag indexed_;
        mutable std::unordered_map<Oid, std::vector<size_t>> byOid_;
        mutable std::unordered_map<std::string_view, std::vector<size_t>> byName_;
    };
    using Declarations = std::shared_ptr<const DeclarationSnapshot>;
    Declarations declarationSnapshot() const;
    // A single-lock copy: callers never retain catalog-owned row pointers.
    MetadataSnapshot metadataSnapshot(bool includeDefaultObjects = true) const;
    // Cold metadata reads do not bootstrap, allocate OIDs, migrate files,
    // create directories or persist on destruction.
    static MetadataSnapshot readMetadataSnapshot(const std::string& dbPath,
                                                 bool includeDefaultObjects = true);
    DefaultCatalogSnapshot defaultCatalogSnapshot(DefaultCatalogKind kind, bool includeExpressions = false) const;
    static DefaultCatalogSnapshot readDefaultCatalogSnapshot(const std::string& dbPath,
        DefaultCatalogKind kind, bool includeExpressions = false);
    // Narrow, single-lock logical identity copy for schema-cache reads.
    std::map<std::string, std::string> domainColumns(const std::string& schema,
                                                    const std::string& relation) const;
    static std::map<std::string, std::string> readDomainColumns(
        const std::string& dbPath, const std::string& schema, const std::string& relation);

    // 禁止拷贝
    CatalogManager(const CatalogManager&) = delete;
    CatalogManager& operator=(const CatalogManager&) = delete;

    // =====================================================================
    // pg_namespace
    // =====================================================================
    Oid createNamespace(const std::string& nspname, Oid owner);
    const PgNamespaceRow* findNamespace(Oid oid) const;
    const PgNamespaceRow* findNamespaceByName(const std::string& name) const;
    std::optional<PgNamespaceRow> getNamespace(Oid oid) const;
    std::optional<PgNamespaceRow> getNamespaceByName(const std::string& name) const;
    static std::optional<PgNamespaceRow> readNamespace(const std::string& path, Oid oid);
    static std::optional<PgNamespaceRow> readNamespace(const std::string& path, const std::string& name);
    // Copy the OID lookup index, preserving the selected row in older images
    // where more than one physical row can carry the same OID.
    using NamespaceIdentityNames = std::unordered_map<Oid, std::string>;
    NamespaceIdentityNames namespaceIdentityNames() const;
    static NamespaceIdentityNames readNamespaceIdentityNames(const std::string& path);
    bool dropNamespace(Oid oid);
    bool renameNamespace(Oid oid, const std::string& name);
    std::vector<PgNamespaceRow> listNamespaces() const;
    static uint64_t namespaceRevision();
    static void invalidateNamespaceReads();

    // =====================================================================
    // 名称解析（search_path）
    // =====================================================================
    struct QualifiedName {
        std::string schema; // 为空表示未限定
        std::string name;
    };

    // 解析 schema.name 或 name；返回是否成功
    static bool parseQualifiedName(const std::string& input, QualifiedName& out,
                                   bool foldUnquoted = false);

    // 将 "public, pg_catalog" 风格的 search_path 拆分为列表
    static std::vector<std::string> parseSearchPath(const std::string& searchPathStr);

    // 按 search_path 解析关系名（表/视图/索引/序列等）
    // name 可为 "rel" 或 "schema.rel"；searchPath 为空时仅尝试 public schema
    const PgClassRow* resolveRelation(const std::string& name,
                                      const std::vector<std::string>& searchPath) const;

    // 按 search_path 解析列：table.col 或 schema.table.col
    const PgAttributeRow* resolveAttribute(const std::string& tableName,
                                           const std::string& colName,
                                           const std::vector<std::string>& searchPath) const;
    std::optional<PgClassRow> resolveRelationSnapshot(
        const std::string& name, const std::vector<std::string>& searchPath) const;
    struct RelationReference {
        Oid oid;
        std::string name;
        std::optional<std::string> schema;
    };
    // Resolve input and determine how to display the result in one generation.
    // An engaged OID takes precedence over the parsed name.
    std::optional<RelationReference> relationReference(std::optional<Oid> oid,
        const QualifiedName& name, const std::vector<std::string>& searchPath,
        const std::string& requiredSchema = {}) const;
    static std::optional<RelationReference> readRelationReference(const std::string& path,
        std::optional<Oid> oid, const QualifiedName& name, const std::vector<std::string>& searchPath,
        const std::string& requiredSchema = {});
    std::optional<PgAttributeRow> resolveAttributeSnapshot(
        const std::string& tableName, const std::string& colName,
        const std::vector<std::string>& searchPath) const;

    // =====================================================================
    // 临时 schema（会话隔离）
    // =====================================================================
    Oid createTempNamespace(uint64_t sessionId);
    bool dropTempNamespace(uint64_t sessionId);
    const PgNamespaceRow* findTempNamespace(uint64_t sessionId) const;
    std::optional<PgNamespaceRow> getTempNamespace(uint64_t sessionId) const;
    void dropAllTempNamespaces(); // 服务器关闭时清理所有临时 schema

    // =====================================================================
    // pg_class
    // =====================================================================
    Oid createClass(const PgClassRow& row);
    // SQL tables own a row type and its automatically named array.
    Oid createTableClass(const PgClassRow& row);
    void ensureToastRelation(Oid owner);
    const PgClassRow* findClass(Oid oid) const;
    const PgClassRow* findClassByName(const std::string& name, Oid nspOid) const;
    std::optional<PgClassRow> getClass(Oid oid) const;
    std::optional<PgClassRow> getClassByName(const std::string& name, Oid nspOid) const;
    std::optional<bool> relationIsVisible(Oid oid, const std::vector<std::string>& searchPath) const;
    static std::optional<bool> readRelationVisibility(
        const std::string& path, Oid oid, const std::vector<std::string>& searchPath);
    struct RegisteredIndex {
        PgClassRow index;
        PgClassRow table;
        std::string schema;
        bool tableVisible;
        bool primary = false;
    };
    std::optional<RegisteredIndex> registeredIndex(Oid oid, const std::vector<std::string>& searchPath) const;
    static std::optional<RegisteredIndex> readRegisteredIndex(
        const std::string& path, Oid oid, const std::vector<std::string>& searchPath);
    std::vector<RegisteredIndex> registeredIndexes(std::optional<Oid> owner, std::optional<Oid> index) const;
    static std::vector<RegisteredIndex> readRegisteredIndexes(
        const std::string& path, std::optional<Oid> owner, std::optional<Oid> index);
    bool updateClass(Oid oid, const PgClassRow& row);
    // Rename a relation while preserving its OID and dependency records.
    // PostgreSQL object identity is OID-based; a name change must not create
    // a new pg_class row or sever existing dependencies.
    bool renameClass(Oid oid, const std::string& newName);
    bool dropClass(Oid oid);
    std::vector<PgClassRow> listClasses() const;

    // =====================================================================
    // pg_attribute
    // =====================================================================
    void addAttribute(const PgAttributeRow& row);
    // Existing native callers enumerate declared user fields. SQL pg_attribute
    // and explicit system metadata readers retain the complete stored image.
    std::vector<PgAttributeRow> findAttributes(Oid relOid) const;
    std::vector<PgAttributeRow> findAttributesIncludingSystem(Oid relOid) const;
    std::vector<PgAttributeRow> findUserAttributes(Oid relOid) const;
    bool bootstrapSystemAttributes(bool requireExisting = false);
    std::vector<PgAttributeRow> findAttributesByNum(Oid relOid) const; // 按 attnum 排序
    const PgAttributeRow* findAttribute(Oid relOid, const std::string& attname) const;
    std::optional<PgAttributeRow> getAttribute(Oid relOid, const std::string& attname) const;
    bool renameAttribute(Oid relOid, const std::string& oldName,
                         const std::string& newName);
    // Atomically replace a relation's user-column slots and keep
    // pg_class.relnatts aligned with the replacement set.
    bool replaceAttributes(Oid relOid,
                           const std::vector<PgAttributeRow>& attributes);
    // Retain the dropped pg_attribute slot and remove only objects owned by
    // that column. Other columns keep their catalog identities.
    bool dropColumnMetadata(Oid relOid, int32_t number);
    bool dropAttributes(Oid relOid);

    // =====================================================================
    // pg_type
    // =====================================================================
    Oid createType(const PgTypeRow& row);
    const PgTypeRow* findType(Oid oid) const;
    const PgTypeRow* findTypeByName(const std::string& name, Oid nspOid) const;
    std::optional<PgTypeRow> getType(Oid oid) const;
    std::optional<PgTypeRow> getTypeByName(const std::string& name, Oid nspOid) const;
    bool updateType(Oid oid, const PgTypeRow& row);
    bool dropType(Oid oid);
    std::vector<PgTypeRow> listTypes() const;

    // =====================================================================
    // pg_enum
    // =====================================================================
    // Synchronize ordered labels while retaining OIDs for unchanged labels
    // and for a one-position RENAME VALUE operation.
    bool replaceEnumLabels(Oid typeOid,
                           const std::vector<std::string>& labels);
    std::vector<PgEnumRow> findEnumLabels(Oid typeOid) const;
    std::vector<PgEnumRow> listEnumLabels() const;

    // =====================================================================
    // pg_proc
    // =====================================================================
    Oid createProc(const PgProcRow& row);
    bool updateProc(const PgProcRow& row);
    const PgProcRow* findProc(Oid oid) const;
    std::vector<const PgProcRow*> findProcsByName(const std::string& name, Oid nspOid) const;
    std::optional<PgProcRow> getProc(Oid oid) const;
    std::vector<PgProcRow> getProcsByName(const std::string& name, Oid nspOid) const;
    bool dropProc(Oid oid);

    // =====================================================================
    // pg_depend
    // =====================================================================
    void addDepend(const PgDependRow& row);
    std::vector<PgDependRow> findDepends(Oid classid, Oid objid, int32_t objsubid = 0) const;
    std::vector<PgDependRow> findRefs(Oid refclassid, Oid refobjid, int32_t refobjsubid = 0) const;
    bool removeDepend(Oid classid, Oid objid, int32_t objsubid,
                      Oid refclassid, Oid refobjid, int32_t refobjsubid);

    // 级联/限制删除检查：返回依赖此对象的所有记录
    std::vector<PgDependRow> findAllDependents(Oid refclassid, Oid refobjid) const;

    // pg_attrdef: setting an explicit default creates a new object identity.
    // Synchronization of an unchanged stored expression may retain its OID.
    Oid storeAttrdef(const PgAttrdefRow& row,
                    const std::vector<std::pair<Oid, Oid>>& references,
                    bool replaceIdentity = true, bool deferOidWrites = false);
    std::optional<PgAttrdefRow> getAttrdef(Oid oid) const;
    std::optional<PgAttrdefRow> getAttrdefForColumn(Oid relation, int16_t column) const;
    std::vector<PgAttrdefRow> findAttrdefs(Oid relation) const;
    bool dropAttrdef(Oid oid, bool deferOidWrites = false);

    // Foreign key definitions and flags live in the owning table. This
    // catalog gives each definition a durable identity across renames.
    struct ForeignKeyIdentity {
        Oid oid;
        Oid referenced;
    };
    using ForeignKeyIdentities = std::map<std::pair<Oid, std::string>, ForeignKeyIdentity>;
    using ForeignKeyReferences = std::map<std::string, Oid>;
    void reconcileForeignKeyIdentities(Oid relation, const ForeignKeyReferences& references,
        const std::optional<std::pair<std::string, std::string>>& rename = {});

    struct PrimaryKeyIdentity {
        Oid oid;
        Oid index;
    };
    using PrimaryKeyIdentities = std::map<Oid, PrimaryKeyIdentity>;
    // Inline UNIQUE flags have no stored name. Bind the generated name to
    // the durable attribute number so column and table renames preserve it.
    struct UniqueKeyIdentity {
        Oid oid;
        int16_t inlineAttribute; // zero for definitions in uniqueConstraints
    };
    using UniqueKeyIdentities = std::map<std::pair<Oid, std::string>, UniqueKeyIdentity>;
    void reconcileUniqueKeyIdentities(Oid relation, const std::map<std::string, int16_t>& definitions,
        const std::optional<std::pair<std::string, std::string>>& rename = {});
    struct ConstraintIdentities {
        ForeignKeyIdentities foreign;
        PrimaryKeyIdentities primary;
        UniqueKeyIdentities unique;
        std::map<Oid, Oid> referencedPrimaryIndexes;
    };
    void ensurePrimaryKeyIdentity(Oid relation, Oid index);
    void initializePrimaryKeyIdentities();
    ConstraintIdentities constraintIdentities(std::optional<Oid> relation, std::optional<Oid> referenced,
        std::optional<Oid> constraint) const;
    static ConstraintIdentities readConstraintIdentities(const std::string& path, std::optional<Oid> relation,
        std::optional<Oid> referenced, std::optional<Oid> constraint);

    // =====================================================================
    // 持久化
    // =====================================================================
    bool persistAll();
    enum class PersistResult { Published, RefreshRequired, Failed, Busy };
    // Service-owned rows can stay leased after a peer publishes new files.
    // Publish this model or tell the service to load a separate replacement.
    PersistResult persistCurrent();
    // On a checked catalog generation, publish namespace rows only.
    // Other pending rows remain owned by their original caller.
    bool persistNamespaces();
    bool persistDescriptions();
    bool persistViewRelations(bool changedDependencies);
    bool persistViewAttributes();
    bool hasCompleteColumnDefinitionCatalog() const;
    bool persistColumnDefinitions();
    void loadAll();
    enum class PublicationState { Current, CleanPeerChange, Conflict };
    // Pure serialized-model/generation check. This does not reload rows or
    // publish files; even raw row edits participate in the dirty comparison.
    PublicationState publicationState() const;
    bool hasUnpublishedChanges() const;

    // =====================================================================
    // 依赖追踪：CASCADE / RESTRICT 删除计划
    // =====================================================================
    enum class DropBehavior { Restrict, Cascade };

    struct DropPlan {
        std::vector<std::pair<Oid, Oid>> objectsToDrop; // (classid, objid) 按依赖顺序
        std::string error;
        bool ok() const { return error.empty(); }
    };

    // 生成删除计划（不实际执行删除）
    DropPlan planDrop(Oid classid, Oid objid, DropBehavior behavior) const;
    DropPlan planDrop(const std::vector<std::pair<Oid, Oid>>& roots, DropBehavior behavior) const;

    // 执行 CASCADE / RESTRICT 删除（按 classid + objid）
    bool dropObject(Oid classid, Oid objid, DropBehavior behavior,
                    std::string* error = nullptr);

    // Apply a previously validated plan without recalculating dependencies.
    // DDL callers use this after physical storage removal succeeds.
    bool applyDropPlan(const DropPlan& plan, std::string* error = nullptr);

    // =====================================================================
    // pg_authid / pg_auth_members — 角色与用户
    // =====================================================================
    Oid createAuthId(const PgAuthIdRow& row);
    const PgAuthIdRow* findAuthId(Oid oid) const;
    const PgAuthIdRow* findAuthIdByName(const std::string& name) const;
    // Copy-returning variants for concurrent runtime callers. Pointer-returning
    // APIs are retained for catalog inspection but must not outlive the lock.
    std::optional<PgAuthIdRow> getAuthId(Oid oid) const;
    std::optional<PgAuthIdRow> getAuthIdByName(const std::string& name) const;
    bool updateAuthId(Oid oid, const PgAuthIdRow& row);
    bool dropAuthId(Oid oid);
    std::vector<PgAuthIdRow> listAuthIds() const;
    std::vector<PgAuthIdRow> publicRoleSnapshot(std::optional<Oid> role) const;
    static std::vector<PgAuthIdRow> readPublicRoleSnapshot(const std::string& path, std::optional<Oid> role);

    void addAuthMember(const PgAuthMembersRow& row);
    std::vector<PgAuthMembersRow> authMembersSnapshot() const;
    // One replacement under the cluster catalog writer, with fresh OIDs
    // allocated only after validation of the entire membership statement.
    void replaceAuthMembers(std::vector<PgAuthMembersRow> rows);
    bool persistAuthMembers();
    bool updateAuthMember(Oid oid, const PgAuthMembersRow& row);
    std::vector<PgAuthMembersRow> findAuthMembers(Oid roleid) const;
    std::vector<PgAuthMembersRow> findAuthMemberships(Oid member) const;
    // Actor first, followed by inherited roles in breadth-first order. Read
    // one generation of the role graph and return names, not credentials.
    std::vector<std::string> inheritedPrivilegeRoleNames(const std::string& actor) const;
    bool removeAuthMember(Oid roleid, Oid member);

    // =====================================================================
    // pg_description — COMMENT ON
    // =====================================================================
    void setDescription(Oid objoid, Oid classoid, int32_t objsubid,
                        const std::string& description);
    std::string getDescription(Oid objoid, Oid classoid, int32_t objsubid) const;
    bool removeDescription(Oid objoid, Oid classoid, int32_t objsubid);
    std::optional<std::string> description(Oid object, int32_t subobject,
        std::optional<std::string_view> catalogName) const;
    static std::optional<std::string> readDescription(const std::string& path, Oid object,
        int32_t subobject, std::optional<std::string_view> catalogName);
    std::vector<PgDescriptionRow> descriptionSnapshot(std::optional<Oid> object) const;
    static std::vector<PgDescriptionRow> readDescriptionSnapshot(const std::string& path,
        std::optional<Oid> object);
    // A half-open range of object numbers. The exclusive end can be one
    // past the maximum OID. A visitor runs with the model locked and must
    // use only the supplied keys. With no visitor, return the range size.
    using DescriptionKeyVisitor = std::function<void(Oid, Oid, int32_t)>;
    size_t scanDescriptionKeys(uint64_t first, uint64_t end, const DescriptionKeyVisitor& visit) const;
    static size_t readDescriptionKeys(const std::string& path, uint64_t first, uint64_t end,
                                      const DescriptionKeyVisitor& visit);

    // 按对象类型 + 名称设置注释（支持 SCHEMA / TYPE / FUNCTION / PROCEDURE）
    bool setComment(const std::string& objType,
                    const std::string& qualifiedName,
                    const std::string& comment,
                    const std::vector<std::string>& searchPath = {});

    // =====================================================================
    // Bootstrap: 初始化标准 schema / 类型
    // =====================================================================
    void bootstrapSystemTypes();
    // Mutable startup only: upgrade recognized legacy physical properties;
    // a published generation validates and never rewrites changed metadata.
    bool bootstrapBuiltinTypeProperties(bool requireCurrent = false);
    bool bootstrapSystemCatalogCollations(bool requireCurrent = false);
    struct PhysicalArrayAttribute {
        Oid relation = INVALID_OID;
        int16_t number = 0;
        std::string name;
        Oid elementType = INVALID_OID;
        bool useDefaultCollation = true;
    };
    // Witnesses come from real persisted schemas, not inferred catalog flags.
    // Stage the complete field/dependency image before changing either vector.
    bool bootstrapPhysicalArrayAttributes(
        const std::vector<PhysicalArrayAttribute>& fields,
        bool requireCurrent = false);
    // The immutable physical rows used by real catalog initialization.
    // Standalone/cold lookup shares these definitions without filesystem I/O,
    // catalog allocation, namespace creation or aliases inventing types.
    static const std::vector<PgTypeRow>& builtinTypeRows();
    static const std::vector<PgNamespaceRow>& builtinNamespaceRows();
    void bootstrapSystemNamespaces();

    // 获取下一个可用 OID（用于外部手动分配）
    Oid allocateOid();
    bool finishOidBootstrap();

private:
    struct ReadOnlyTag {};
    CatalogManager(const std::string& dbPath, ReadOnlyTag);
    std::string dbPath_;
    bool persistOnDestruction_ = true;
    bool systemAttributesMaterialized_ = false;
    std::unique_ptr<OidGenerator> oidGen_;
    mutable std::mutex mutex_;
    // Serialized baselines and receipts, not setter-only dirty flags. The
    // opaque state also serializes publishers sharing one catalog directory.
    std::unique_ptr<CatalogPersistenceState> persistence_;

    // 内存存储
    std::vector<PgNamespaceRow> namespaces_;
    std::vector<PgClassRow>     classes_;
    std::vector<PgAttributeRow>  attributes_;
    std::vector<PgTypeRow>       types_;
    std::vector<PgEnumRow>       enums_;
    std::vector<PgProcRow>       procs_;
    std::vector<PgDependRow>     depends_;
    std::vector<PgAttrdefRow>    attrdefs_;
    ForeignKeyIdentities        foreignKeys_;
    PrimaryKeyIdentities        primaryKeys_;
    UniqueKeyIdentities         uniqueKeys_;
    std::vector<PgAuthIdRow>     authIds_;
    std::vector<PgAuthMembersRow> authMembers_;
    std::vector<PgDescriptionRow> descriptions_;
    using DescriptionOrder = std::vector<std::pair<Oid, size_t>>;
    // The ordinal preserves file order within one object number, including
    // imported rows with the same number in more than one object catalog.
    mutable std::optional<DescriptionOrder> descriptionOrder_;

    // OID 索引: oid -> vector 下标
    std::unordered_map<Oid, size_t> nsByOid_;
    std::unordered_map<Oid, size_t> classByOid_;
    std::unordered_map<Oid, size_t> typeByOid_;
    std::unordered_map<Oid, size_t> procByOid_;
    std::unordered_map<Oid, size_t> authIdByOid_;
    std::unordered_map<Oid, size_t> authMemberByOid_;

    // 名称索引
    std::unordered_map<std::string, Oid> nsByName_;   // nspname -> oid
    std::unordered_map<std::string, Oid> authIdByName_; // rolname -> oid
    std::unordered_map<std::string, size_t> classByName_; // nspOid+relname -> idx

    // 辅助函数
    std::string catalogFilePath(const std::string& tablename) const;
    enum class WriteScope { All, Memberships, Namespaces, Descriptions, Relations, RelationsAndDependencies, Attributes, ColumnDefinitions };
    CatalogImageSet serializeAllLocked(WriteScope scope = WriteScope::All) const;
    PersistResult persistAllImpl(bool reloadInPlace, WriteScope scope = WriteScope::All);
    void loadAllLocked();
    void rebuildIndexes();
    static std::string classNameKey(Oid nspOid, const std::string& relname);

    // 在已持有 mutex_ 的情况下使用，避免公共接口死锁
    const PgNamespaceRow* findNamespaceUnlocked(Oid oid) const;
    const PgClassRow* resolveRelationUnlocked(
        const std::string& name, const std::vector<std::string>& searchPath) const;
    const PgClassRow* visibleRelationUnlocked(
        const std::string& name, const std::vector<std::string>& searchPath) const;
    const PgClassRow* relationInSchemaUnlocked(
        const std::string& name, const std::string& schema) const;
    const PgClassRow*     findClassUnlocked(Oid oid) const;
    const PgTypeRow*      findTypeUnlocked(Oid oid) const;
    const PgProcRow*      findProcUnlocked(Oid oid) const;
    const PgAuthIdRow*    findAuthIdUnlocked(Oid oid) const;

    std::vector<PgDependRow> findDependsUnlocked(Oid classid, Oid objid, int32_t objsubid = 0) const;
    bool dropAttrdefUnlocked(Oid oid, bool deferOidWrites = false);
    void ensurePrimaryKeyIdentityUnlocked(Oid relation, Oid index);
    std::vector<PgDependRow> findRefsUnlocked(Oid refclassid, Oid refobjid, int32_t refobjsubid = 0) const;
    std::vector<PgDependRow> findAllDependentsUnlocked(Oid refclassid, Oid refobjid) const;

    bool dropAttributesUnlocked(Oid relOid);
    Oid createClassUnlocked(const PgClassRow& row);
    void attachToastRelationUnlocked(Oid owner);
    void validateToastRelationsUnlocked() const;
    void attachTableTypeUnlocked(PgClassRow& relation);
    void renameTableTypeUnlocked(const PgClassRow& relation, const std::string& newName);
    bool dropClassUnlocked(Oid oid);
    bool dropNamespaceUnlocked(Oid oid);
    bool dropProcUnlocked(Oid oid);
    bool dropTypeUnlocked(Oid oid);

    void removeDependRecordsUnlocked(Oid classid, Oid objid);
    DropPlan planDropUnlocked(Oid classid, Oid objid, DropBehavior behavior) const;
    DropPlan planDropUnlocked(const std::vector<std::pair<Oid, Oid>>& roots, DropBehavior behavior) const;
    bool executeDropPlanUnlocked(const DropPlan& plan);

    const PgTypeRow* findTypeByNameUnlocked(const std::string& name, Oid nspOid) const;
    const PgProcRow* findProcByNameUnlocked(const std::string& name, Oid nspOid) const;
    void setDescriptionUnlocked(Oid objoid, Oid classoid, int32_t objsubid,
                                const std::string& description);
    const DescriptionOrder& descriptionOrderUnlocked() const;
    std::pair<DescriptionOrder::const_iterator, DescriptionOrder::const_iterator>
        descriptionRangeUnlocked(uint64_t first, uint64_t end) const;
};

} // namespace dbms
