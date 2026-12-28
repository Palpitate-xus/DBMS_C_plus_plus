#include "catalog/IndexOperatorClass.h"
#include "catalog/DatumMetadataFactory.h"
#include "expression/CompoundValueOps.h"
#include "catalog/SystemAttributeDeclaration.h"
#include "catalog/BuiltinTypeProperties.h"
#include "catalog/SystemCatalogCollation.h"
#include "catalog/PgDefaultCatalog.h"
#include "catalog/CatalogService.h"
#include "catalog/PgStatsCatalog.h"
#include "catalog/PgClassCatalog.h"
#include "catalog/PgSequenceCatalog.h"
#include "catalog/SystemCatalogDeclaration.h"
#include "commands/CreatedDatabaseCatalog.h"
#include "process/StatsPersistence.h"
#include "commands/TableManage.h"
#include "commands/SequenceStorageName.h"
#include "utils/Session.h"
#include "common/DatabaseMetadataWrite.h"
#include "catalog/PgInheritanceCatalog.h"
#include "catalog/PgAccessMethodCatalog.h"
#include "catalog/PgCastCatalog.h"
#include "catalog/PgCollationCatalog.h"
#include "catalog/PgForeignKeyCatalog.h"
#include "catalog/KeyName.h"
#include "catalog/PgRolesCatalog.h"
#include "catalog/PgPublicationTables.h"
#include "catalog/PgSequences.h"
#include "catalog/InformationSchema.h"
#include "catalog/InformationSchemaAttributes.h"
#include "common/SqlArrayText.h"
#include "replication/LogicalDecoder.h"
#include "catalog/PgIndexCatalog.h"
#include "catalog/description_catalog.h"
#include "catalog/ExplicitIndexAttributes.h"
#include "catalog/PgIndexPredicate.h"
#include "catalog/DatumMetadataFactory.h"
#include "catalog/RelationSearchPath.h"
#include "expression/regclass_input.h"
#include "expression/expr_helper.h"
#include "expression/TimestampTruncationIndex.h"
#include "common/DbError.h"
#include "common/TemporalStorageCodec.h"
#include "common/QueryHostProvider.h"
#include "access/IndexFileUtil.h"
#include <charconv>
#include <filesystem>
#include <fstream>
#include <limits>
#include <stdexcept>
#include <type_traits>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>

namespace dbms {

namespace fs = std::filesystem;

CatalogService::CatalogService(const StorageEngine& engine) : engine_(engine) {}

// The owning engine publishes explicitly while its ownership context is
// alive. Retired generations must never republish from destructor order.
CatalogService::~CatalogService() = default;

static fs::path catalogDirForDb(const StorageEngine& engine, const std::string& dbname) {
    return engine.dbPath(dbname) / "pg_catalog";
}

static void migrateLegacyPublicDottedSequences(
    const StorageEngine& engine, const std::string& dbname,
    const CatalogManager& catalog) {
    const fs::path directory = engine.dbPath(dbname);
    for (const auto& relation : catalog.listClasses()) {
        if (relation.relkind != 'S' ||
            relation.relname.find('.') == std::string::npos) {
            continue;
        }
        const auto nameSpace =
            catalog.getNamespace(relation.relnamespace);
        if (!nameSpace || nameSpace->nspname != "public") continue;

        const std::string encoded =
            sequenceStorageName("public", relation.relname);
        const fs::path upgradedPath = directory / (encoded + ".seqv2");
        if (fs::exists(upgradedPath)) continue;

        // The old sequencePath helper also stripped a leading "public."
        // from the joined key, even when it was part of a quoted relation
        // name rather than a namespace qualifier.
        const std::string legacyStorageName =
            relation.relname.rfind("public.", 0) == 0
                ? relation.relname.substr(7) : relation.relname;
        const fs::path legacyPath =
            directory / (legacyStorageName + ".seq");
        std::error_code error;
        const fs::file_status legacyStatus =
            fs::symlink_status(legacyPath, error);
        if (error) {
            throw std::runtime_error(
                "cannot inspect legacy sequence file " +
                legacyPath.string() + ": " + error.message());
        }
        if (!fs::exists(legacyStatus)) continue;
        if (!fs::is_regular_file(legacyStatus)) {
            throw std::runtime_error(
                "legacy sequence path is not a regular file: " +
                legacyPath.string());
        }

        // An old catalog should never contain both relations: they used the
        // same file and the second CREATE was rejected. If it does, do not
        // guess which sequence owns the bytes.
        const size_t dot = relation.relname.find('.');
        const auto conflictingNamespace =
            catalog.getNamespaceByName(relation.relname.substr(0, dot));
        const auto conflictingRelation = conflictingNamespace
            ? catalog.getClassByName(relation.relname.substr(dot + 1),
                                      conflictingNamespace->oid)
            : std::nullopt;
        // A non-public table uses <schema>__<table>.seq, not the joined
        // sequence key. A public table does use <table>.seq for identity
        // counters, so keep that case fail-closed when names overlap.
        if (conflictingRelation &&
            (conflictingRelation->relkind == 'S' ||
             (conflictingNamespace->nspname == "public" &&
              (conflictingRelation->relkind == 'r' ||
               conflictingRelation->relkind == 'p')))) {
            throw std::runtime_error(
                "ambiguous legacy sequence file ownership: " +
                legacyPath.string());
        }

        fs::rename(legacyPath, upgradedPath, error);
        if (error) {
            throw std::runtime_error(
                "cannot migrate legacy sequence file " +
                legacyPath.string() + ": " + error.message());
        }
        const int dirFd = ::open(directory.c_str(),
                                 O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        const bool durable = dirFd >= 0 && ::fsync(dirFd) == 0;
        if (dirFd >= 0) ::close(dirFd);
        if (!durable) {
            std::error_code rollbackError;
            fs::rename(upgradedPath, legacyPath, rollbackError);
            throw std::runtime_error(
                "cannot durably migrate legacy sequence file " +
                legacyPath.string());
        }
    }
}

namespace {
constexpr char explicitIndexAttributesVersion[] = "DBMS_EXPLICIT_INDEX_ATTRIBUTES1\n";

void initializeExplicitIndexAttributes(const StorageEngine& engine, const std::string& database,
                                       CatalogManager& catalog);

constexpr char physicalArrayVersion[] = "DBMS_PHYSICAL_BUILTIN_ARRAY_ATTRIBUTES1\n";
bool physicalArraysPublished(const fs::path& directory) {
    const auto path = directory / ".physical_builtin_array_attributes_version";
    std::error_code error;
    const auto status = fs::symlink_status(path, error);
    if (error == std::errc::no_such_file_or_directory ||
        (!error && !fs::exists(status))) return false;
    if (error) throw DbError("58030", "cannot inspect physical array version");
    if (!fs::is_regular_file(status))
        throw DbError("XX001", "invalid physical array version");
    std::ifstream input(path, std::ios::binary);
    if (!input) throw DbError("58030", "cannot read physical array version");
    const std::string bytes((std::istreambuf_iterator<char>(input)), {});
    if (input.bad() || bytes != physicalArrayVersion)
        throw DbError("XX001", "invalid physical array version");
    return true;
}

std::vector<CatalogManager::PhysicalArrayAttribute> physicalArrayAttributes(
    const StorageEngine& engine, const std::string& database,
    const CatalogManager& catalog) {
    std::vector<CatalogManager::PhysicalArrayAttribute> fields;
    for (const auto& relation : catalog.listClasses()) {
        if (relation.relnamespace == 11 ||
            (relation.relkind != 'r' && relation.relkind != 'p')) continue;
        const auto nameSpace = catalog.getNamespace(relation.relnamespace);
        if (!nameSpace) throw DbError("XX001", "physical table has no namespace");
        const auto physicalName = nameSpace->nspname == "public" ? relation.relname
            : nameSpace->nspname + "__" + relation.relname;
        const auto schema = engine.readPersistedSchemaForCatalog(database, physicalName);
        // A catalog-only declaration is not evidence of physical array storage.
        if (!schema) continue;
        for (size_t i = 0; i < schema->len(); ++i) {
            const auto& column = schema->cols[i];
            if (!column.isArray || !column.domainName.empty() || !column.enumValues.empty())
                continue;
            // Older physical schemas can omit the declared domain identity.
            // Its real catalog owner takes precedence over a base codec name.
            const auto attribute = catalog.getAttribute(relation.oid, column.dataName);
            const auto logicalType = attribute ? catalog.getType(attribute->atttypid) : std::nullopt;
            if (logicalType && logicalType->typnamespace != 11) continue;
            std::string elementName = column.dataType;
            while (elementName.size() >= 2 &&
                   elementName.compare(elementName.size() - 2, 2, "[]") == 0)
                elementName.resize(elementName.size() - 2);
            // Match the existing DDL owner for legacy physical codec spellings.
            const Oid element = elementName == "float" && column.dsize == sizeof(float) ? 700
                : elementName == "double" && column.dsize == sizeof(double) ? 701
                : elementName == "blob" ? 17 : mapBuiltinTypeNameToOid(elementName);
            if (!element) continue; // User-defined type identity has its own owner.
            if (!attribute || attribute->attnum <= 0)
                throw DbError("XX001", "missing physical array attribute");
            fields.push_back({relation.oid, attribute->attnum, column.dataName, element, column.collation.empty()});
        }
    }
    return fields;
}

struct CatalogDatabaseIdentity { uint64_t device = 0; uint64_t inode = 0; };

bool catalogVersionPublished(const fs::path& path, std::string_view version) {
    std::error_code error;
    const auto status = fs::symlink_status(path, error);
    if (error == std::errc::no_such_file_or_directory ||
        (!error && !fs::exists(status))) return false;
    if (error) throw DbError("58030", "cannot inspect catalog version: " + path.filename().string());
    if (!fs::is_regular_file(status) ||
        fs::file_size(path) != version.size())
        throw DbError("XX001", "invalid catalog version: " + path.filename().string());
    std::ifstream input(path, std::ios::binary);
    if (!input) throw DbError("58030", "cannot read catalog version: " + path.filename().string());
    const std::string bytes((std::istreambuf_iterator<char>(input)), {});
    if (input.bad() || bytes != version)
        throw DbError("XX001", "invalid catalog version: " + path.filename().string());
    return true;
}

void bootstrapDescriptionCatalog(CatalogManager& catalog, bool requireExisting) {
    using namespace description_catalog;
    const bool created = default_catalog::bootstrapOne(catalog, relationOid, name, fields, requireExisting);
    auto relation = catalog.getClass(relationOid).value();
    if (created) {
        relation.relam = access_method_catalog::heapOid;
        if (!catalog.updateClass(relationOid, relation))
            throw DbError("XX001", "could not register description catalog relation");
    } else if (relation.relam != access_method_catalog::heapOid) {
        throw DbError("XX001", "invalid description catalog access method");
    }
}

void initializeColumnCollations(const StorageEngine& engine, const std::string& database,
                                CatalogManager& catalog) {
    std::unordered_map<std::string, Oid> physicalOwners;
    for (const auto& relation : catalog.listClasses()) {
        if (relation.relnamespace == 11 || (relation.relkind != 'r' && relation.relkind != 'p')) continue;
        const auto schema = catalog.getNamespace(relation.relnamespace);
        if (!schema || schema->nspname.rfind("pg_temp_", 0) == 0) continue;
        const std::string physical = schema->nspname == "public" ? relation.relname
            : schema->nspname + "__" + relation.relname;
        const auto [it, unique] = physicalOwners.emplace(physical, relation.oid);
        if (!unique) it->second = INVALID_OID;
    }
    for (const auto& [physical, owner] : physicalOwners) {
        if (!owner) continue;
        const auto schema = engine.readPersistedSchemaForCatalog(database, physical);
        if (!schema) continue;
        auto attributes = catalog.findAttributesByNum(owner);
        bool changed = false;
        size_t physicalColumn = 0;
        for (auto& attribute : attributes) {
            if (attribute.attisdropped) continue;
            if (physicalColumn == schema->len()) break;
            const auto& column = schema->cols[physicalColumn++];
            if (column.dataName != attribute.attname) continue;
            const auto oid = collation_catalog::builtinOid(column.collation);
            if (!oid || oid == attribute.attcollation) continue;
            const auto type = catalog.getType(attribute.atttypid);
            if (!type || !type->typcollation) continue;
            attribute.attcollation = oid;
            changed = true;
        }
        if (changed && !catalog.replaceAttributes(owner, attributes))
            throw DbError("XX001", "could not publish column collation identities");
    }
}

void initializeRelationAccessMethods(const StorageEngine& engine, const std::string& database,
                                     CatalogManager& catalog) {
    const auto snapshot = catalog.metadataSnapshot();
    std::unordered_map<Oid, const PgClassRow*> relations;
    std::unordered_map<Oid, std::string_view> schemas;
    std::unordered_map<Oid, Oid> indexParents;
    for (const auto& relation : snapshot.relations) relations.emplace(relation.oid, &relation);
    for (const auto& schema : snapshot.namespaces) schemas.emplace(schema.oid, schema.nspname);
    for (const auto& edge : snapshot.dependencies) {
        if (edge.classid != PgClassOid_Class || edge.refclassid != PgClassOid_Class ||
            edge.objsubid || edge.refobjsubid || edge.deptype != 'a') continue;
        const auto [position, inserted] = indexParents.emplace(edge.objid, edge.refobjid);
        if (!inserted && position->second != edge.refobjid) position->second = INVALID_OID;
    }
    const auto physicalNames = [&](const PgClassRow& relation) {
        std::vector<std::string> names;
        const auto found = schemas.find(relation.relnamespace);
        if (found == schemas.end()) return names;
        const auto schema = found->second;
        if (schema == "public") {
            names = {relation.relname, "public__" + relation.relname};
        } else if (schema.substr(0, 8) == "pg_temp_") {
            names.push_back("__tmp_" + std::string(schema.substr(8)) + "_" + relation.relname);
        } else {
            names.push_back(std::string(schema) + "__" + relation.relname);
        }
        if (relation.relkind == 'm')
            for (auto& name : names) name = StorageEngine::materializedViewPrefix(name);
        return names;
    };
    struct StoredRelation {
        std::string name;
        bool usesHeap = false;
    };
    std::unordered_map<Oid, StoredRelation> storedRelations;
    const auto storedRelation = [&](const PgClassRow& relation) -> const StoredRelation& {
        auto [entry, inserted] = storedRelations.try_emplace(relation.oid);
        if (inserted) {
            for (const auto& name : physicalNames(relation)) {
                const auto schema = engine.readPersistedSchemaForCatalog(database, name);
                if (!schema) continue;
                entry->second = {name, schema->partitionType == TableSchema::PartitionType::None};
                break;
            }
        }
        return entry->second;
    };
    for (auto relation : snapshot.relations) {
        if (relation.relam) continue;
        if (relation.relkind == 'm' || (relation.relkind == 'r' && relation.relnamespace == 11)) {
            relation.relam = access_method_catalog::heapOid;
        } else if (relation.relkind == 'r') {
            if (storedRelation(relation).usesHeap) relation.relam = access_method_catalog::heapOid;
        } else if (relation.relkind == 'i') {
            const auto parent = indexParents.find(relation.oid);
            if (parent == indexParents.end()) continue;
            const auto table = relations.find(parent->second);
            if (table == relations.end()) continue;
            const auto& name = storedRelation(*table->second).name;
            if (!name.empty()) {
                const auto index = engine.getNamedIndex(database, name, relation.relname);
                if (index)
                    relation.relam = access_method_catalog::indexOid(index->accessMethod);
            }
        }
        if (relation.relam && !catalog.updateClass(relation.oid, relation))
            throw DbError("XX001", "relation disappeared during access method catalog upgrade");
    }
}

bool databaseIdentity(const std::filesystem::path& path, CatalogDatabaseIdentity& identity,
                      bool reservedCatalogOnly = false) {
    struct stat data{};
    if (::stat(path.c_str(), &data) != 0 || !S_ISDIR(data.st_mode)) return false;
    struct stat marker{};
    if (::lstat((path / ".dbms_physical_backup").c_str(), &marker) == 0 || errno != ENOENT)
        return false;
    if (!reservedCatalogOnly) {
        struct stat list{};
        if (::lstat((path / "tlist.lst").c_str(), &list) != 0 || !S_ISREG(list.st_mode))
            return false;
    }
    identity = {static_cast<uint64_t>(data.st_dev), static_cast<uint64_t>(data.st_ino)};
    return true;
}

std::shared_ptr<CatalogManager> loadOwnedCatalog(
    const StorageEngine& engine, const std::string& database) {
    const auto directory = catalogDirForDb(engine, database);
    if (!upgradeExistingDescriptionDeclaration(directory.parent_path()))
        throw DbError("58030", "could not upgrade description catalog for " + database);
    // Allocated system view/row-type OIDs must be published by one actual
    // startup/DDL owner before another engine can initialize the same image.
    // Read-only metadata snapshots never enter this mutable bootstrap path.
    fs::create_directories(directory);
    StatsFileLock bootstrap(directory/".system_view_bootstrap");
    if(!bootstrap.ok())throw DbError("58030","could not lock system view initialization");
    struct stat namespaceFile{};
    const bool newNamespaceCatalog =
        ::lstat((directory / "pg_namespace.cat").c_str(), &namespaceFile) != 0;
    if (newNamespaceCatalog && errno != ENOENT)
        throw DbError("58030", "cannot inspect namespace catalog bootstrap state");
    auto catalog = std::make_shared<CatalogManager>(directory.string(), false);
    catalog->bootstrapSystemNamespaces();
    const bool publishedTypeProperties=builtin_type_properties::published(directory);
    if(publishedTypeProperties)(void)catalog->bootstrapBuiltinTypeProperties(true);
    catalog->bootstrapSystemTypes();
    const bool initializedTypeProperties=!publishedTypeProperties && catalog->bootstrapBuiltinTypeProperties(false);
    const bool publishedCatalogCollations=system_catalog_collation::published(directory);
    const bool initializedCatalogCollations=catalog->bootstrapSystemCatalogCollations(publishedCatalogCollations);
    const auto systemMarker=directory/".owned_system_catalog_version";
    constexpr char systemVersion[]="DBMS_SYSTEM_CATALOG_DECLS1\n";
    struct stat systemStatus{};
    const bool publishedSystemCatalog=::lstat(systemMarker.c_str(),&systemStatus)==0;
    if(!publishedSystemCatalog && errno!=ENOENT)throw DbError("58030","cannot inspect system catalog version");
    if(publishedSystemCatalog) {
        if(!S_ISREG(systemStatus.st_mode) || systemStatus.st_size!=sizeof(systemVersion)-1)
            throw DbError("XX001","invalid system catalog version");
        std::ifstream input(systemMarker,std::ios::binary);
        if(!input)throw DbError("58030","cannot read system catalog version");
        const std::string bytes((std::istreambuf_iterator<char>(input)),std::istreambuf_iterator<char>());
        if(input.bad() || bytes!=systemVersion || !catalog->getClass(PgClassOid_Class))
            throw DbError("XX001","invalid published system catalog declaration");
    }
    const bool initializedClassCatalog=class_catalog::bootstrapRelation(*catalog);
    const bool initializedOwnedCatalogs=system_catalog::bootstrapRelations(*catalog,publishedSystemCatalog);
    const auto inheritanceMarker = directory / ".inheritance_catalog_version";
    std::error_code inheritanceError;
    const auto inheritanceStatus = fs::symlink_status(inheritanceMarker, inheritanceError);
    const bool publishedInheritance = fs::exists(inheritanceStatus);
    if (inheritanceError && inheritanceError != std::errc::no_such_file_or_directory)
        throw DbError("58030", "could not inspect inheritance catalog version");
    if (publishedInheritance) {
        if (!fs::is_regular_file(inheritanceStatus))
            throw DbError("XX001", "invalid inheritance catalog version");
        std::ifstream input(inheritanceMarker, std::ios::binary);
        if (!input) throw DbError("58030", "could not read inheritance catalog version");
        const std::string bytes((std::istreambuf_iterator<char>(input)), {});
        if (input.bad() || bytes != inheritance_catalog::version)
            throw DbError("XX001", "invalid inheritance catalog version");
    }
    const bool initializedInheritance = default_catalog::bootstrapOne(*catalog,
        inheritance_catalog::relationOid, inheritance_catalog::name, inheritance_catalog::fields, publishedInheritance);
    const auto accessMethodMarker = directory / ".access_method_catalog_version";
    const bool publishedAccessMethods = catalogVersionPublished(accessMethodMarker, access_method_catalog::version);
    const bool initializedAccessMethods = default_catalog::bootstrapOne(*catalog,
        access_method_catalog::relationOid, access_method_catalog::name, access_method_catalog::fields,
        publishedAccessMethods);
    const auto castMarker = directory / ".cast_catalog_version";
    const bool publishedCasts = catalogVersionPublished(castMarker, cast_catalog::version);
    if (default_catalog::bootstrapOne(*catalog, cast_catalog::relationOid, cast_catalog::name,
                                      cast_catalog::fields, publishedCasts)) {
        auto declaration = catalog->getClass(cast_catalog::relationOid).value();
        declaration.relam = access_method_catalog::heapOid;
        if (!catalog->updateClass(declaration.oid, declaration))
            throw DbError("XX001", "could not publish cast catalog relation");
    }
    const auto collationMarker = directory / ".collation_catalog_version";
    const bool publishedCollations = catalogVersionPublished(collationMarker, collation_catalog::version);
    const bool initializedCollations = default_catalog::bootstrapOne(*catalog,
        collation_catalog::relationOid, collation_catalog::name, collation_catalog::fields, publishedCollations);
    if (initializedCollations) {
        auto declaration = catalog->getClass(collation_catalog::relationOid).value();
        declaration.relam = access_method_catalog::heapOid;
        if (!catalog->updateClass(declaration.oid, declaration))
            throw DbError("XX001", "could not publish collation catalog relation");
    }
    const auto indexMarker = directory / ".index_catalog_version";
    const bool publishedIndexes = catalogVersionPublished(indexMarker, index_catalog::version);
    auto int2vector = catalog->getType(22);
    if (!int2vector && !publishedIndexes) {
        PgTypeRow type;
        type.oid = 22;
        type.typname = "int2vector";
        type.typnamespace = 11;
        type.typlen = -1;
        type.typcategory = 'A';
        type.typalign = 'i';
        type.typelem = 21;
        if (catalog->createType(type) != 22)
            throw DbError("XX001", "could not register the index vector declaration");
        int2vector = catalog->getType(22);
    }
    if (!int2vector || int2vector->typname != "int2vector" || int2vector->typnamespace != 11 ||
        int2vector->typlen != -1 || int2vector->typelem != 21)
        throw DbError("XX001", "invalid index vector declaration");
    const bool initializedIndexes = default_catalog::bootstrapOne(*catalog,
        index_catalog::relationOid, index_catalog::name, index_catalog::fields, publishedIndexes);
    if (initializedIndexes) {
        auto declaration = catalog->getClass(index_catalog::relationOid).value();
        declaration.relam = access_method_catalog::heapOid;
        if (!catalog->updateClass(declaration.oid, declaration))
            throw DbError("XX001", "could not publish index catalog relation");
    }
    const bool publishedDefaultCatalog = default_catalog::published(directory);
    const bool initializedDefaultCatalog = default_catalog::bootstrap(*catalog, publishedDefaultCatalog);
    const auto descriptionMarker = directory / description_catalog::versionFile;
    const bool publishedDescriptions = catalogVersionPublished(descriptionMarker, description_catalog::version);
    bootstrapDescriptionCatalog(*catalog, publishedDescriptions);
    const auto foreignKeyMarker = directory / ".foreign_key_catalog_version";
    const bool publishedForeignKeys = catalogVersionPublished(foreignKeyMarker, foreign_key_catalog::version);
    const bool initializedForeignKeys = default_catalog::bootstrapOne(*catalog,
        foreign_key_catalog::relationOid, foreign_key_catalog::name, foreign_key_catalog::fields, publishedForeignKeys);
    if (publishedForeignKeys && !fs::is_regular_file(directory / "pg_constraint.cat"))
        throw DbError("58030", "published foreign key identity file is missing");
    const auto uniqueKeyMarker = directory / ".unique_key_catalog_version";
    const bool publishedUniqueKeys = catalogVersionPublished(uniqueKeyMarker, foreign_key_catalog::uniqueKeyVersion);
    if (!publishedForeignKeys || !publishedUniqueKeys) {
        for (const auto& relation : catalog->listClasses()) {
            if (relation.relkind != 'r' || relation.relnamespace == 11 || relation.relpersistence == 't') continue;
            const auto space = catalog->getNamespace(relation.relnamespace);
            if (!space) continue;
            const auto physical = space->nspname == "public" ? relation.relname : space->nspname + "__" + relation.relname;
            foreign_key_catalog::synchronize(engine, database, *catalog, relation, physical);
        }
    }
    const auto sequenceMarker=directory/".sequence_catalog_version";
    constexpr char sequenceVersion[]="DBMS_PG_SEQUENCE_CATALOG1\n";
    struct stat markerStatus{};
    const bool publishedSequenceCatalog=::lstat(sequenceMarker.c_str(),&markerStatus)==0;
    if(!publishedSequenceCatalog && errno!=ENOENT)
        throw DbError("58030","cannot inspect sequence catalog version");
    if(publishedSequenceCatalog) {
        if(!S_ISREG(markerStatus.st_mode) || markerStatus.st_size!=sizeof(sequenceVersion)-1)
            throw DbError("XX001","invalid sequence catalog version");
        std::ifstream input(sequenceMarker,std::ios::binary);
        if(!input)throw DbError("58030","cannot read sequence catalog version");
        const std::string bytes((std::istreambuf_iterator<char>(input)),std::istreambuf_iterator<char>());
        if(input.bad() || bytes!=sequenceVersion)
            throw DbError("XX001","invalid sequence catalog version");
    }
    const bool initializedSequenceCatalog=sequence_catalog::bootstrapRelation(*catalog,publishedSequenceCatalog);
    const bool initializedStatisticsView=analyzed_statistics::bootstrapView(*catalog);
    const bool initializedRoles=roles_catalog::bootstrap(*catalog);
    const bool initializedPublicationTables = publication_tables::bootstrap(*catalog);
    const bool initializedInformationSchema = information_schema::bootstrap(*catalog);
    const bool initializedSequenceView = sequence_view::bootstrap(*catalog);
    const bool publishedSystemAttributes=system_attributes::published(directory);
    const bool initializedSystemAttributes=catalog->bootstrapSystemAttributes(publishedSystemAttributes);
    (void)catalog->bootstrapSystemCatalogCollations(true);
    const bool publishedPhysicalArrays = physicalArraysPublished(directory);
    const bool initializedPhysicalArrays = catalog->bootstrapPhysicalArrayAttributes(
        physicalArrayAttributes(engine, database, *catalog), publishedPhysicalArrays);
    if (!publishedAccessMethods) initializeRelationAccessMethods(engine, database, *catalog);
    if (!publishedCollations) initializeColumnCollations(engine, database, *catalog);
    const auto primaryIndexMarker = directory / ".primary_index_catalog_version";
    const bool publishedPrimaryIndexes = catalogVersionPublished(primaryIndexMarker, index_catalog::primaryVersion);
    if (!publishedPrimaryIndexes) {
        for (const auto& relation : catalog->listClasses()) {
            if (relation.relkind != 'r' || !relation.relhasindex || relation.relnamespace == 11 ||
                relation.relpersistence == 't' || relation.relispartition) continue;
            const auto space = catalog->getNamespace(relation.relnamespace);
            if (!space) continue;
            const auto physical = space->nspname == "public" ? relation.relname : space->nspname + "__" + relation.relname;
            index_catalog::synchronizePrimary(engine, database, *catalog, relation, physical, true);
        }
    }
    const auto primaryKeyMarker = directory / ".primary_key_catalog_version";
    const bool publishedPrimaryKeys = catalogVersionPublished(primaryKeyMarker, foreign_key_catalog::primaryKeyVersion);
    if (!publishedPrimaryKeys) catalog->initializePrimaryKeyIdentities();
    const auto explicitIndexAttributesMarker = directory / ".explicit_index_attributes_version";
    const bool publishedExplicitIndexAttributes =
        catalogVersionPublished(explicitIndexAttributesMarker, explicitIndexAttributesVersion);
    if (!publishedExplicitIndexAttributes) initializeExplicitIndexAttributes(engine, database, *catalog);
    // Some legitimate server cluster scaffolds already have tlist.lst and
    // auth metadata, but no namespace catalog. A newly bootstrapped logical
    // public namespace must have the same checked physical marker as CREATE
    // DATABASE. Never repair a loaded DROP PUBLIC image, nor promote the
    // historical directory-only reserved auth catalog into a database.
    if (newNamespaceCatalog && engine.databaseExists(database) &&
        catalog->getNamespaceByName("public")) {
        const auto marker = engine.dbPath(database) / ".schema_public";
        std::error_code error;
        const auto status = fs::symlink_status(marker, error);
        if (error && error != std::errc::no_such_file_or_directory)
            throw DbError("58030", "cannot inspect public namespace bootstrap marker");
        if (fs::exists(status)) {
            if (!fs::is_regular_file(status))
                throw DbError("58030", "public namespace bootstrap marker is not a regular file");
        } else {
            const auto result = index_file::writeAtomicallyNoReplace(marker, "");
            if (result != index_file::WriteResult::OK &&
                !(result == index_file::WriteResult::ALREADY_EXISTS &&
                  engine.schemaExists(database, "public")))
                throw DbError("58030", "cannot publish public namespace bootstrap marker");
        }
    }
    migrateLegacyPublicDottedSequences(engine, database, *catalog);
    // Preserve init-time identities and legacy object numbers. Once all
    // built-in declarations exist, ordinary allocations use the normal range.
    const bool upgradedTableTypes = catalog->finishOidBootstrap();
    if((upgradedTableTypes || initializedClassCatalog || initializedOwnedCatalogs || initializedInheritance || initializedSequenceCatalog || initializedStatisticsView || initializedRoles || initializedPublicationTables || initializedInformationSchema || initializedSequenceView || initializedSystemAttributes || initializedTypeProperties || initializedCatalogCollations || initializedPhysicalArrays || initializedDefaultCatalog || !publishedDefaultCatalog || !publishedTypeProperties || !publishedCatalogCollations || !publishedPhysicalArrays || initializedAccessMethods || !publishedAccessMethods || !publishedCasts || !publishedCollations || !publishedForeignKeys || !publishedUniqueKeys || initializedForeignKeys || initializedIndexes || !publishedIndexes || !publishedPrimaryIndexes || !publishedPrimaryKeys || !publishedExplicitIndexAttributes || !publishedDescriptions) && !catalog->persistAll())
        throw DbError("58030","could not publish initialized system view identities");
    if (!publishedExplicitIndexAttributes && index_file::writeAtomicallyNoReplace(
            explicitIndexAttributesMarker, explicitIndexAttributesVersion) != index_file::WriteResult::OK)
        throw DbError("58030", "could not publish explicit index attribute catalog version");
    if (!publishedUniqueKeys && index_file::writeAtomicallyNoReplace(uniqueKeyMarker,
            foreign_key_catalog::uniqueKeyVersion) != index_file::WriteResult::OK)
        throw DbError("58030", "could not publish unique key catalog version");
    if (!publishedPrimaryKeys && index_file::writeAtomicallyNoReplace(primaryKeyMarker,
            foreign_key_catalog::primaryKeyVersion) != index_file::WriteResult::OK)
        throw DbError("58030", "could not publish primary key catalog version");
    if (!publishedPrimaryIndexes && index_file::writeAtomicallyNoReplace(primaryIndexMarker,
            index_catalog::primaryVersion) != index_file::WriteResult::OK)
        throw DbError("58030", "could not publish primary index catalog version");
    if (!publishedIndexes && index_file::writeAtomicallyNoReplace(indexMarker,
            index_catalog::version) != index_file::WriteResult::OK)
        throw DbError("58030", "could not publish index catalog version");
    if (!publishedForeignKeys && index_file::writeAtomicallyNoReplace(foreignKeyMarker,
            foreign_key_catalog::version) != index_file::WriteResult::OK)
        throw DbError("58030", "could not publish foreign key catalog version");
    if (!publishedCasts && index_file::writeAtomicallyNoReplace(castMarker,
            cast_catalog::version) != index_file::WriteResult::OK)
        throw DbError("58030", "could not publish cast catalog version");
    if (!publishedCollations && index_file::writeAtomicallyNoReplace(collationMarker,
            collation_catalog::version) != index_file::WriteResult::OK)
        throw DbError("58030", "could not publish collation catalog version");
    if (!publishedAccessMethods && index_file::writeAtomicallyNoReplace(accessMethodMarker,
            access_method_catalog::version) != index_file::WriteResult::OK)
        throw DbError("58030", "could not publish access method catalog version");
    if (!publishedInheritance && index_file::writeAtomicallyNoReplace(inheritanceMarker,
            inheritance_catalog::version) != index_file::WriteResult::OK)
        throw DbError("58030", "could not publish inheritance catalog version");
    if(!publishedSequenceCatalog &&
       index_file::writeAtomicallyNoReplace(sequenceMarker,sequenceVersion)!=index_file::WriteResult::OK)
        throw DbError("58030","could not publish sequence catalog version");
    if(!publishedSystemCatalog &&
       index_file::writeAtomicallyNoReplace(systemMarker,systemVersion)!=index_file::WriteResult::OK)
        throw DbError("58030","could not publish system catalog version");
    if(!publishedSystemAttributes && index_file::writeAtomicallyNoReplace(directory/".system_attribute_version",
       system_attributes::version)!=index_file::WriteResult::OK)
        throw DbError("58030","could not publish system attribute version");
    if(!publishedTypeProperties && index_file::writeAtomicallyNoReplace(directory/".builtin_type_properties_version",
       builtin_type_properties::version)!=index_file::WriteResult::OK)
        throw DbError("58030","could not publish builtin type property version");
    if(!publishedCatalogCollations && index_file::writeAtomicallyNoReplace(directory/".system_catalog_collation_version",
       system_catalog_collation::version)!=index_file::WriteResult::OK)
        throw DbError("58030","could not publish system catalog collation version");
    if (!publishedPhysicalArrays && index_file::writeAtomicallyNoReplace(
            directory / ".physical_builtin_array_attributes_version", physicalArrayVersion)
            != index_file::WriteResult::OK)
        throw DbError("58030", "could not publish physical array version");
    if (!publishedDefaultCatalog && index_file::writeAtomicallyNoReplace(
            directory / ".attribute_default_catalog_version", default_catalog::version)
            != index_file::WriteResult::OK)
        throw DbError("58030", "could not publish attribute default catalog version");
    if (!publishedDescriptions && index_file::writeAtomicallyNoReplace(
            descriptionMarker, description_catalog::version) != index_file::WriteResult::OK)
        throw DbError("58030", "could not publish description catalog version");
    return catalog;
}
}

bool description_catalog::needsStagedUpgrade(const fs::path& catalogDirectory) {
    return !catalogVersionPublished(catalogDirectory / versionFile, version) &&
        catalogVersionPublished(catalogDirectory / ".owned_system_catalog_version", "DBMS_SYSTEM_CATALOG_DECLS1\n");
}

bool description_catalog::upgradeStagedDeclaration(const fs::path& catalogDirectory) {
    const auto marker = catalogDirectory / versionFile;
    if (!needsStagedUpgrade(catalogDirectory)) return true;
    CatalogManager catalog(catalogDirectory.string(), false);
    bootstrapDescriptionCatalog(catalog, false);
    return catalog.persistAll() &&
        index_file::writeAtomicallyNoReplace(marker, version) == index_file::WriteResult::OK;
}

bool initializeCreatedDatabaseCatalog(const StorageEngine& engine,const std::string& database) {
    // The database creator owns the exclusive name lock. Acquiring a normal
    // catalog read lease here would conflict with that same creation owner.
    // Publish the initialized private catalog before CREATE reports success;
    // keep the mutable service cache empty for subsequent metadata-only reads.
    if(fs::exists(catalogDirForDb(engine,database)))return false;
    const auto catalog=loadOwnedCatalog(engine,database);
    return catalog->persistAll();
}

CatalogManager& CatalogService::get(const std::string& dbname) {
    return *acquireImpl(dbname, Checkout::Borrow);
}

std::shared_ptr<CatalogManager> CatalogService::acquire(const std::string& dbname) {
    return acquireImpl(dbname, Checkout::Lease);
}

std::shared_ptr<const CatalogManager> CatalogService::acquireReadOnly(const std::string& dbname) {
    return acquireImpl(dbname, Checkout::ReadOnly);
}

std::shared_ptr<CatalogManager> CatalogService::acquireImpl(
    const std::string& dbname, Checkout mode) {
    // Actual database ownership precedes the service/model mutex. A durable
    // file publication during a foreign parent transaction is not COMMIT.
    const auto ownership = engine_.catalogReadOwnership(dbname);
    CatalogDatabaseIdentity physical;
    if (!databaseIdentity(engine_.dbPath(dbname), physical, dbname == "info"))
        throw DbError("3D000", "catalog database does not exist");
    std::lock_guard<std::mutex> lock(mutex_);
    const auto selectOwnedGeneration = [&](CachedCatalog& cached) {
        // An ACL or sequence lookup changes no catalog rows. Keep the
        // current generation as the committed one until the first mutable
        // checkout. Never discard an active writer's private generation.
        if (!ownership.writeTransaction ||
            (mode == Checkout::ReadOnly && cached.writeTransaction != ownership.writeTransaction)) {
            cached.committed.reset();
            cached.writeTransaction = 0;
        } else if (cached.writeTransaction != ownership.writeTransaction) {
            // BEGIN persisted the pre-transaction model before taking its
            // physical image. Fork before this writer can mutate it: readers
            // on the same engine need that committed model, not the writer's
            // already-published but uncommitted catalog files.
            if (cached.manager->hasUnpublishedChanges())
                throw DbError("58030", "catalog write checkout has unpublished metadata");
            auto writable = loadOwnedCatalog(engine_, dbname);
            cached.committed = cached.manager;
            cached.manager = std::move(writable);
            cached.writeTransaction = ownership.writeTransaction;
        }
        return cached.manager;
    };
    const auto found = cache_.find(dbname);
    const bool sameGeneration = found != cache_.end() &&
        found->second.databaseDevice == physical.device &&
        found->second.databaseInode == physical.inode;
    if (sameGeneration) {
        if (!ownership.mayReadCurrentFiles)
            return found->second.committed ? found->second.committed : found->second.manager;
        const auto state = found->second.manager
            ? found->second.manager->publicationState()
            : CatalogManager::PublicationState::CleanPeerChange;
        if (state == CatalogManager::PublicationState::Current)
            return selectOwnedGeneration(found->second);
        if (state == CatalogManager::PublicationState::Conflict)
            throw DbError("58030", "catalog refresh conflicts with unpublished or missing metadata");
    }
    if (!ownership.mayReadCurrentFiles)
        throw DbError("55P03", "cold catalog read conflicts with an active DDL owner");
    auto replacement = loadOwnedCatalog(engine_, dbname);
    // A cold mutable bootstrap has no preceding cached model for BEGIN to
    // publish. Establish its builtin image under the actual writer before
    // checking out a separate mutable generation.
    if (ownership.writeTransaction && replacement->hasUnpublishedChanges() &&
        !replacement->persistAll())
        throw DbError("58030", "cannot publish initial catalog generation");
    // Copy-on-refresh preserves existing owned generations and their rows.
    if (mode == Checkout::Borrow || found != cache_.end()) {
        std::shared_ptr<CatalogManager> committed;
        if (found != cache_.end() && ownership.writeTransaction &&
            found->second.writeTransaction == ownership.writeTransaction)
            committed = found->second.committed;
        auto& cached = cache_[dbname];
        cached = {replacement, physical.device, physical.inode, committed,
                  committed ? ownership.writeTransaction : 0};
        if (ownership.writeTransaction)
            return selectOwnedGeneration(cached);
    }
    return replacement;
}

void CatalogService::evict(const std::string& dbname) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto found = cache_.find(dbname);
    // Restore/eviction may replace namespace rows without a catalog DDL call.
    CatalogManager::invalidateNamespaceReads();
    if (found != cache_.end() && found->second.committed &&
        engine_.inTransaction() &&
        found->second.writeTransaction == engine_.currentTxnId()) {
        // SAVEPOINT/statement restore evicts the writer's physical image,
        // not the parent's committed generation seen by other backends.
        found->second.manager.reset();
        CatalogDatabaseIdentity physical;
        if (databaseIdentity(engine_.dbPath(dbname), physical, dbname == "info")) {
            found->second.databaseDevice = physical.device;
            found->second.databaseInode = physical.inode;
        }
        return;
    }
    cache_.erase(dbname);
}

bool CatalogService::persistAll(const std::string& database) {
    return persistCatalogs(database) == CatalogManager::PersistResult::Published;
}

CatalogManager::PersistResult CatalogService::persistCatalogs(const std::string& database) {
    using Result = CatalogManager::PersistResult;
    std::vector<std::pair<std::string, CachedCatalog>> models;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& entry : cache_)
            if(database.empty() || engine_.dbPath(entry.first).lexically_normal()==
                                   engine_.dbPath(database).lexically_normal())models.push_back(entry);
    }
    auto status = Result::Published;
    const auto record = [&](Result result) {
        if (result == Result::Failed || status == Result::Published) status = result;
    };
    for (const auto& entry : models) {
        // Embedded callers and tests may remove a database directory outside
        // DROP DATABASE. Never let an orphaned catalog cache make an
        // unrelated checkpoint or transaction fail, and never recreate the
        // removed database from stale in-memory metadata.
        if (!engine_.databaseExists(entry.first) && entry.first != "info") {
            std::lock_guard<std::mutex> lock(mutex_);
            const auto current = cache_.find(entry.first);
            if (current != cache_.end() && current->second.manager == entry.second.manager)
                cache_.erase(current);
            continue;
        }
        const auto ownership = engine_.catalogReadOwnership(entry.first);
        CatalogDatabaseIdentity physical;
        if (!databaseIdentity(engine_.dbPath(entry.first), physical, entry.first == "info")) {
            std::lock_guard<std::mutex> lock(mutex_);
            const auto current = cache_.find(entry.first);
            if (current != cache_.end() && current->second.manager == entry.second.manager)
                cache_.erase(current);
            continue;
        }
        if (physical.device != entry.second.databaseDevice || physical.inode != entry.second.databaseInode) {
            std::lock_guard<std::mutex> lock(mutex_);
            const auto current = cache_.find(entry.first);
            if (current != cache_.end() && current->second.manager == entry.second.manager)
                cache_.erase(current);
            continue;
        }
        if (!ownership.mayReadCurrentFiles) {
            if (entry.second.manager && entry.second.manager->hasUnpublishedChanges()) record(Result::Failed);
            continue;
        }
        if (entry.second.manager) {
            const auto result = entry.second.manager->persistCurrent();
            if (result != Result::RefreshRequired) {
                record(result);
                continue;
            }
        }

        // A clean peer refresh must keep every acquired generation stable.
        // Publish a private replacement, then make it available to readers.
        const DatabaseMetadataWrite writer(engine_.dbPath(entry.first));
        if (!writer.acquired()) {
            record(writer.contended() ? Result::Busy : Result::Failed);
            continue;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        const auto current = cache_.find(entry.first);
        if (current == cache_.end()) continue;
        auto& cached = current->second;
        if (cached.databaseDevice != physical.device || cached.databaseInode != physical.inode) {
            record(Result::Failed);
            continue;
        }
        CatalogDatabaseIdentity refreshed;
        if (!databaseIdentity(engine_.dbPath(entry.first), refreshed, entry.first == "info") ||
            refreshed.device != physical.device || refreshed.inode != physical.inode) {
            record(Result::Failed);
            continue;
        }
        // Another publisher may have changed the file set before this
        // refresh acquired the metadata owner. Revalidate on this rare path.
        if (cached.manager) {
            const auto result = cached.manager->persistCurrent();
            if (result != Result::RefreshRequired) {
                record(result);
                continue;
            }
        }
        auto replacement = loadOwnedCatalog(engine_, entry.first);
        if (replacement->persistCurrent() != Result::Published ||
            (cached.manager && cached.manager->hasUnpublishedChanges())) {
            record(Result::Failed);
            continue;
        }
        const auto committed = cached.writeTransaction == ownership.writeTransaction
            ? cached.committed : std::shared_ptr<CatalogManager>{};
        cached = {std::move(replacement), physical.device, physical.inode, committed,
                  committed ? ownership.writeTransaction : 0};
    }
    return status;
}

bool CatalogService::has(const std::string& dbname) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return cache_.find(dbname) != cache_.end();
}

CatalogService::ReadCatalog CatalogService::readCatalog(const std::string& dbname) const {
    const auto ownership = engine_.catalogReadOwnership(dbname);
    return readCatalog(dbname, ownership.mayReadCurrentFiles);
}

CatalogService::ReadCatalog CatalogService::readCatalog(const std::string& dbname, bool mayReadCurrentFiles) const {
    CatalogDatabaseIdentity physical;
    if (!databaseIdentity(engine_.dbPath(dbname), physical, dbname == "info")) return {};
    std::shared_ptr<CatalogManager> model;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto found = cache_.find(dbname);
        if (found != cache_.end() && found->second.databaseDevice == physical.device &&
            found->second.databaseInode == physical.inode)
            model = !mayReadCurrentFiles && found->second.committed
                ? found->second.committed : found->second.manager;
    }
    if (model) {
        if (!mayReadCurrentFiles) return {std::move(model), {}};
        const auto state = model->publicationState();
        if (state == CatalogManager::PublicationState::Current) return {std::move(model), {}};
        if (state == CatalogManager::PublicationState::Conflict)
            throw DbError("58030", "catalog read conflicts with unpublished or missing metadata");
    }
    if (!mayReadCurrentFiles)
        throw DbError("55P03", "cold catalog read conflicts with an active DDL owner");
    // Copying committed metadata remains pure: no bootstrap/OID allocation,
    // cache insertion, legacy migration or destructor publication.
    return {{}, catalogDirForDb(engine_, dbname).string()};
}

CatalogManager::Declarations CatalogService::declarationSnapshot(const std::string& dbname) const {
    // Always recheck directory identity, transaction ownership and peer
    // publication before consulting the selected manager's immutable rows.
    const auto catalog = readCatalog(dbname);
    if (catalog.manager) return catalog.manager->declarationSnapshot();
    if (catalog.path.empty())
        return std::make_shared<const CatalogManager::DeclarationSnapshot>(CatalogManager::MetadataSnapshot{});
    return std::make_shared<const CatalogManager::DeclarationSnapshot>(
        CatalogManager::readMetadataSnapshot(catalog.path, false));
}

CatalogManager::MetadataSnapshot CatalogService::metadataSnapshot(const std::string& dbname,
                                                                  bool includeDefaultObjects) const {
    const auto catalog = readCatalog(dbname);
    if (catalog.manager) return catalog.manager->metadataSnapshot(includeDefaultObjects);
    if (catalog.path.empty()) return {};
    return CatalogManager::readMetadataSnapshot(catalog.path, includeDefaultObjects);
}

std::optional<PgNamespaceRow> CatalogService::namespaceIdentity(const std::string& dbname, Oid oid) const {
    if (dbname.empty() || !oid) return {};
    const auto catalog = readCatalog(dbname);
    if (catalog.manager) return catalog.manager->getNamespace(oid);
    if (catalog.path.empty()) return {};
    return CatalogManager::readNamespace(catalog.path, oid);
}

std::optional<PgNamespaceRow> CatalogService::namespaceIdentity(const std::string& dbname, const std::string& name) const {
    if (dbname.empty() || name.empty()) return {};
    const auto catalog = readCatalog(dbname);
    if (catalog.manager) return catalog.manager->getNamespaceByName(name);
    if (catalog.path.empty()) return {};
    return CatalogManager::readNamespace(catalog.path, name);
}

CatalogManager::NamespaceIdentityNames CatalogService::namespaceIdentityNames(const std::string& dbname) const {
    if (dbname.empty()) return {};
    const auto catalog = readCatalog(dbname);
    if (catalog.manager) return catalog.manager->namespaceIdentityNames();
    if (catalog.path.empty()) return {};
    return CatalogManager::readNamespaceIdentityNames(catalog.path);
}

std::optional<std::string> CatalogService::description(const std::string& dbname, Oid object,
    int32_t subobject, std::optional<std::string_view> catalogName) const {
    if (dbname.empty() || !object) return std::nullopt;
    const auto catalog = readCatalog(dbname);
    if (catalog.manager) return catalog.manager->description(object, subobject, catalogName);
    if (catalog.path.empty()) return std::nullopt;
    return CatalogManager::readDescription(catalog.path, object, subobject, catalogName);
}

std::vector<PgDescriptionRow> CatalogService::descriptionSnapshot(const std::string& dbname,
    std::optional<Oid> object) const {
    const auto catalog = readCatalog(dbname);
    if (catalog.manager) return catalog.manager->descriptionSnapshot(object);
    if (catalog.path.empty()) return {};
    return CatalogManager::readDescriptionSnapshot(catalog.path, object);
}

size_t CatalogService::scanDescriptionKeys(const std::string& dbname, uint64_t first, uint64_t end,
                                           const CatalogManager::DescriptionKeyVisitor& visit) const {
    const auto ownership = engine_.catalogReadOwnership(dbname);
    const auto catalog = readCatalog(dbname, ownership.mayReadCurrentFiles);
    if (catalog.manager) return catalog.manager->scanDescriptionKeys(first, end, visit);
    if (catalog.path.empty()) return 0;
    return CatalogManager::readDescriptionKeys(catalog.path, first, end, visit);
}

std::pair<Oid, std::string> CatalogService::resolveRegclass(const std::string& database,
    std::optional<Oid> oid, const std::string& input, const Session* session, bool textInput) const {
    const auto ownership = database.empty() ? StorageEngine::CatalogReadOwnership{}
                                            : engine_.catalogReadOwnership(database);
    const auto catalog = database.empty() ? ReadCatalog{} : readCatalog(database, ownership.mayReadCurrentFiles);
    CatalogManager::QualifiedName name;
    std::string requiredSchema;
    const auto namespacePath = freezeDeclaredTypeNamespace(session);
    if (!oid) {
        name = regclass_detail::parseName(input, database);
        if (textInput) requiredSchema = name.schema;
        if (name.schema == "pg_temp") {
            if (namespacePath.temporarySchema.empty()) {
                if (textInput) throw DbError("3F000", "schema \"pg_temp\" does not exist");
                throw DbError("42P01", "relation \"" + input + "\" does not exist");
            }
            name.schema = namespacePath.temporarySchema;
        }
    }
    if (!catalog.manager && catalog.path.empty() && !requiredSchema.empty())
        throw DbError("3F000", "schema \"" + requiredSchema + "\" does not exist");
    const auto relation = catalog.manager ? catalog.manager->relationReference(oid, name, namespacePath.schemas, requiredSchema)
        : catalog.path.empty() ? std::nullopt
        : CatalogManager::readRelationReference(catalog.path, oid, name, namespacePath.schemas, requiredSchema);
    if (relation && relation->oid) {
        auto display = SQLParser::quoteIdentifier(relation->name);
        if (relation->schema) display = SQLParser::quoteIdentifier(*relation->schema) + "." + display;
        return {relation->oid, std::move(display)};
    }
    if (oid || relation) {
        const Oid id = oid.value_or(INVALID_OID);
        return {id, id ? std::to_string(id) : "-"};
    }
    throw DbError("42P01", "relation \"" + input + "\" does not exist");
}

CatalogManager::ConstraintIdentities CatalogService::constraintIdentities(const std::string& database,
    std::optional<Oid> owner, std::optional<Oid> referenced, std::optional<Oid> constraint) const {
    const auto catalog = readCatalog(database);
    if (catalog.manager) return catalog.manager->constraintIdentities(owner, referenced, constraint);
    if (catalog.path.empty()) return {};
    return CatalogManager::readConstraintIdentities(catalog.path, owner, referenced, constraint);
}

std::vector<PgAuthIdRow> CatalogService::publicRoleSnapshot(std::optional<Oid> role) const {
    const auto ownership = engine_.catalogReadOwnership("info");
    const auto catalog = readCatalog("info", ownership.mayReadCurrentFiles);
    if (catalog.manager) return catalog.manager->publicRoleSnapshot(role);
    if (catalog.path.empty()) return {};
    return CatalogManager::readPublicRoleSnapshot(catalog.path, role);
}

std::optional<bool> CatalogService::relationIsVisible(
    const std::string& dbname, Oid oid, const std::vector<std::string>& searchPath) const {
    const auto catalog = readCatalog(dbname);
    if (catalog.manager) return catalog.manager->relationIsVisible(oid, searchPath);
    if (catalog.path.empty()) return std::nullopt;
    return CatalogManager::readRelationVisibility(catalog.path, oid, searchPath);
}

namespace {
struct CaseIndexExpression {
    std::string function, column;

    const PgAttributeRow& source(const std::vector<PgAttributeRow>& fields) const {
        const auto found = std::find_if(fields.begin(), fields.end(), [&](const auto& field) {
            return field.attnum > 0 && !field.attisdropped && field.attname == column;
        });
        if (found == fields.end()) throw DbError("XX001", "case conversion index column is missing");
        if (found->atttypid != 25 && found->atttypid != 1043)
            throw DbError("0A000", "case conversion index requires a text or varchar column");
        return *found;
    }

    std::string sql(const PgAttributeRow& input, bool pretty, bool qualify) const {
        auto arg = SQLParser::quoteIdentifier(input.attname);
        if (input.atttypid == 1043) arg = pretty ? arg + "::text" : "(" + arg + ")::text";
        return (qualify ? "pg_catalog." : "") + function + "(" + arg + ")";
    }

    std::string node(const std::vector<PgAttributeRow>& fields) const {
        const auto& input = source(fields);
        const auto coll = std::to_string(input.attcollation);
        ColumnRefExpr reference;
        reference.column = column;
        auto arg = index_predicate::encode(&reference, fields).text;
        if (input.atttypid == 1043)
            arg = "{RELABELTYPE :arg " + arg + " :resulttype 25 :resulttypmod -1 :resultcollid " +
                  coll + " :relabelformat 2 :location -1}";
        return "({FUNCEXPR :funcid " + std::string(function == "lower" ? "870" : "871") +
            " :funcresulttype 25 :funcretset false :funcvariadic false :funcformat 0 :funccollid " +
            coll + " :inputcollid " + coll + " :args (" + arg + ") :location -1})";
    }
};

bool qualifyIndexFunction(const Session* session) {
    const auto path = effectiveRelationSearchPath(session);
    const auto temporary = activeTemporarySchema(session);
    const auto first = std::find_if(path.begin(), path.end(), [&](const auto& schema) {
        return schema != temporary && schema.rfind("pg_temp_", 0) != 0;
    });
    return first != path.end() && *first != "pg_catalog";
}

struct RegisteredIndexLayout {
    std::string physicalTable, method, predicate;
    std::vector<std::string> keys, includes;
    std::optional<timestamp_truncation::IndexExpression> truncation;
    std::optional<CaseIndexExpression> conversion;
    std::string ordering;
    bool unique = false, expression = false, partitioned = false;

    int option(size_t i) const { return ordering.empty() ? 0 : ordering[i] - '0'; }
};

std::string truncationIndexSql(const timestamp_truncation::IndexExpression& expression, bool qualify) {
    const auto literal = [](const std::string& input) {
        std::string result = input.find('\\') == std::string::npos ? "'" : "E'";
        for (char ch : input) {
            if (ch == '\'' || ch == '\\') result.push_back(ch);
            result.push_back(ch);
        }
        return result + "'::text";
    };
    std::string result = qualify ? "pg_catalog.date_trunc(" : "date_trunc(";
    result += literal(expression.field) + ", " + SQLParser::quoteIdentifier(expression.column);
    if (expression.zone) result += ", " + literal(*expression.zone);
    return result + ')';
}

std::string truncationIndexNode(const timestamp_truncation::IndexExpression& expression,
                                const std::vector<PgAttributeRow>& fields) {
    ColumnRefExpr column;
    column.column = expression.column;
    const auto arg = index_predicate::encode(&column, fields);
    const auto text = [](const std::string& input) {
        return pg_const_node::encode({25, -1, 100, -1, false, pg_const_node::varlena(input)});
    };
    const auto builtin = expression.zone ? "1284" : "2020";
    auto args = text(expression.field) + ' ' + arg.text;
    if (expression.zone) args += ' ' + text(*expression.zone);
    return "({FUNCEXPR :funcid " + std::string(builtin) + " :funcresulttype " + std::to_string(arg.type) +
        " :funcretset false :funcvariadic false :funcformat 0 :funccollid 0 :inputcollid 100 :args (" +
        args + ") :location -1})";
}

std::vector<std::string> primaryKeyColumns(const TableSchema& table) {
    std::vector<std::string> result;
    if (table.pkColIndices.empty()) {
        for (const auto& field : table.cols)
            if (field.isPrimaryKey) result.push_back(field.dataName);
    } else {
        for (const auto ordinal : table.pkColIndices) result.push_back(table.cols.at(ordinal).dataName);
    }
    return result;
}

RegisteredIndexLayout readIndexLayout(const StorageEngine& engine, const std::string& database,
                                      const CatalogManager::RegisteredIndex& index,
                                      bool allowMissingIncludes = false) {
    RegisteredIndexLayout result;
    if (index.table.relkind == 't') {
        result.method = "btree";
        result.unique = true;
        result.keys = {"chunk_id", "chunk_seq"};
        return result;
    }
    auto& physical = result.physicalTable;
    physical = index.table.relname;
    if (index.schema.compare(0, 8, "pg_temp_") == 0) {
        physical = "__tmp_" + index.schema.substr(8) + "_" + physical;
    } else if (index.schema != "public") {
        physical = index.schema + "__" + physical;
    }
    if (index.table.relkind == 'm') physical = StorageEngine::materializedViewPrefix(physical);
    auto table = engine.readPersistedSchemaForCatalog(database, physical);
    if (!table && index.schema == "public" && index.table.relkind != 'm') {
        physical = "public__" + physical;
        table = engine.readPersistedSchemaForCatalog(database, physical);
    }
    if (!table) throw DbError("XX001", "index owner definition is missing");
    result.partitioned = table->partitionType != TableSchema::PartitionType::None;
    if (index.primary) {
        result.method = "btree";
        result.unique = true;
        result.keys = primaryKeyColumns(*table);
        if (index.index.relam != access_method_catalog::btreeOid || result.keys.empty() ||
            result.keys.size() != static_cast<size_t>(index.index.relnatts))
            throw DbError("XX001", "primary index identity differs from its stored key");
        return result;
    }
    const auto named = engine.getNamedIndex(database, physical, index.index.relname);
    if (!named || index.index.relam == INVALID_OID || access_method_catalog::indexOid(named->accessMethod) != index.index.relam)
        throw DbError("XX001", "index access method does not match its catalog identity");

    result.method = named->accessMethod;
    result.ordering = named->ordering;
    if (result.method == "btree") {
        const auto definitions = engine.getIndexMetadata(database, physical);
        const auto definition = std::find_if(definitions.begin(), definitions.end(),
            [&](const auto& entry) { return entry.name == named->key; });
        if (definition == definitions.end()) throw DbError("XX001", "B-tree definition is missing");
        result.expression = definition->isExpression;
        if (result.expression)
            result.truncation = timestamp_truncation::IndexExpression::read(definition->name);
        result.keys.push_back(definition->name);
        result.includes = definition->includeCols;
        result.unique = definition->isUnique;
        if (result.ordering.empty() && definition->descending) result.ordering = "3";
        if (result.expression && !result.truncation) {
            const auto& text = definition->name;
            const auto open = text.find('(');
            const auto close = text.rfind(')');
            if (open != text.npos && close != text.npos && open < close) {
                const auto function = SQLParser::toLower(SQLParser::trim(text.substr(0, open)));
                if (function == "lower" || function == "upper")
                    result.conversion = CaseIndexExpression{function, SQLParser::trim(text.substr(open + 1, close - open - 1))};
            }
        }
        result.predicate = definition->whereCondition;
    } else if (result.method == "composite") {
        const auto definitions = engine.getCompositeIndexes(database, physical);
        const auto definition = std::find_if(definitions.begin(), definitions.end(),
            [&](const auto& entry) { return entry.name == named->key; });
        if (definition == definitions.end()) throw DbError("XX001", "composite B-tree definition is missing");
        result.method = "btree";
        result.keys = definition->columns;
        result.includes = definition->includeCols;
        result.unique = definition->isUnique;
        result.predicate = definition->whereCondition;
    } else {
        if (result.method == "hash") {
            const auto columns = engine.getHashIndexedColumns(database, physical);
            if (std::find(columns.begin(), columns.end(), named->key) == columns.end())
                throw DbError("XX001", "hash index definition is missing");
        }
        result.keys.push_back(named->key);
    }
    const auto count = result.keys.size() + result.includes.size();
    const auto declared = static_cast<size_t>(index.index.relnatts);
    // Older catalogs counted only key columns in pg_class.
    if (!result.ordering.empty() && result.ordering.size() != result.keys.size())
        throw DbError("XX001", "index ordering does not match its key count");
    if (result.keys.empty() || (declared != result.keys.size() && declared != count) ||
        count > static_cast<size_t>(std::numeric_limits<int16_t>::max()))
        throw DbError("XX001", "index columns do not match its catalog identity");
    const auto validateColumns = [&](const auto& names) {
        for (const auto& name : names)
            if (std::none_of(table->cols.begin(), table->cols.end(),
                    [&](const auto& candidate) { return candidate.dataName == name; }))
                throw DbError("XX001", "index column is missing from its owning table");
    };
    if (!result.expression) validateColumns(result.keys);
    if (result.truncation && std::none_of(table->cols.begin(), table->cols.end(),
            [&](const auto& column) { return result.truncation->matches(column); }))
        throw DbError("XX001", "date_trunc index input column has changed");
    if (!allowMissingIncludes) validateColumns(result.includes);
    return result;
}

struct IndexVectors {
    std::string key, collation, opclass, option;

    static void append(std::string& result, int64_t value) {
        if (!result.empty()) result += ' ';
        result += std::to_string(value);
    }

    template<typename Lookup>
    void load(const RegisteredIndexLayout& layout, const std::vector<PgAttributeRow>& fields,
              uint32_t requested, Lookup lookup) {
        using index_catalog::fieldBit;
        const auto column = [&](const std::string& name) -> const PgAttributeRow& {
            const auto it = std::find_if(fields.begin(), fields.end(), [&](const auto& attr) {
                return attr.attnum > 0 && !attr.attisdropped && attr.attname == name;
            });
            if (it == fields.end()) throw DbError("XX001", "index column has no live catalog attribute");
            return *it;
        };
        for (size_t i = 0; i < layout.keys.size(); ++i) {
            const auto& name = layout.keys[i];
            const auto* input = layout.expression ? nullptr : &column(name);
            if (requested & fieldBit(16)) append(key, input ? input->attnum : 0);
            if (requested & fieldBit(19)) append(option, layout.option(i));
            if (!(requested & (fieldBit(17) | fieldBit(18)))) continue;
            if (layout.truncation) input = &column(layout.truncation->column);
            if (layout.conversion) input = &layout.conversion->source(fields);
            if (!input) throw DbError("0A000", "index expression has no declared result type");
            if (requested & fieldBit(17)) append(collation, input->attcollation);
            if (!(requested & fieldBit(18))) continue;

            // PostgreSQL selects the default class for the domain's base
            // type. Polymorphic operator classes have a common input OID.
            auto type = lookup(layout.conversion ? 25 : input->atttypid);
            size_t depth = 0;
            while (type && type->typtype == 'd') {
                if (++depth > 64) throw DbError("XX001", "invalid index key domain ancestry");
                type = lookup(type->typbasetype);
            }
            if (!type) throw DbError("XX001", "index key type is missing");
            Oid oid = type->oid;
            if (input->attndims > 0 || type->typcategory == 'A') oid = 2277;
            else if (type->typtype == 'e') oid = 3500;
            else if (type->typtype == 'r') oid = 3831;
            else if (type->typtype == 'm') oid = 4537;
            else if (type->typtype == 'c') oid = 2249;
            append(opclass, index_catalog::defaultOperatorClass(layout.method, oid));
        }
        // INCLUDE columns have a table attribute number but no operators.
        if (requested & fieldBit(16))
            for (const auto& name : layout.includes) append(key, column(name).attnum);
    }
};

bool supportsExplicitAttributes(const CatalogManager::RegisteredIndex& index) {
    return !index.primary && index.table.relkind == 'r' && !index.table.relispartition &&
        (index.index.relam == access_method_catalog::btreeOid ||
         index.index.relam == access_method_catalog::indexOid("hash"));
}

PgAttributeRow makeIndexAttribute(const PgAttributeRow& column, const std::string& name,
                                  Oid index, int16_t ordinal, bool included) {
    PgAttributeRow field;
    field.attrelid = index;
    field.attname = name;
    field.attnum = ordinal;
    field.atttypid = column.atttypid;
    field.attlen = column.attlen;
    field.atttypmod = column.atttypmod;
    field.attndims = column.attndims;
    field.attbyval = column.attbyval;
    field.attalign = column.attalign;
    field.attstorage = column.attstorage;
    field.attcollation = included ? INVALID_OID : column.attcollation;
    return field;
}

std::vector<PgAttributeRow> explicitIndexAttributes(const CatalogManager& catalog,
    const CatalogManager::RegisteredIndex& index, const RegisteredIndexLayout& layout,
    bool legacy = false) {
    std::vector<PgAttributeRow> attributes;
    if (layout.partitioned || (layout.expression && !layout.truncation && !layout.conversion)) return attributes;
    attributes.reserve(layout.keys.size() + layout.includes.size());
    std::set<std::string> names;
    const auto append = [&](const std::vector<std::string>& columns, bool included) {
        for (const auto& name : columns) {
            const auto source = catalog.getAttribute(index.table.oid, name);
            if (!source || source->attnum <= 0 || source->attisdropped) {
                if (legacy && included) return false;
                throw DbError("XX001", "index column is missing from its owning catalog relation");
            }
            auto label = name;
            for (size_t suffix = 1; !names.insert(label).second; ++suffix) {
                const auto digits = std::to_string(suffix);
                size_t keep = std::min(name.size(), MAX_COL_NAME_LEN - 1 - digits.size());
                while (keep < name.size() && (static_cast<unsigned char>(name[keep]) & 0xc0) == 0x80) --keep;
                label = name.substr(0, keep) + digits;
            }
            auto field = makeIndexAttribute(*source, label, index.index.oid,
                static_cast<int16_t>(attributes.size() + 1), included);
            if (layout.method == "hash" && field.atttypid != 23) {
                // PostgreSQL exposes Hash's stored int4 key, with the input collation.
                field.atttypid = 23;
                field.attlen = 4;
                field.atttypmod = -1;
                field.attndims = 0;
                field.attbyval = true;
                field.attalign = 'i';
                field.attstorage = 'p';
            }
            attributes.push_back(std::move(field));
        }
        return true;
    };
    if (layout.conversion) {
        const auto source = catalog.getAttribute(index.table.oid, layout.conversion->column);
        if (!source || source->attisdropped || (source->atttypid != 25 && source->atttypid != 1043))
            return {};
        auto field = makeIndexAttribute(*source, layout.conversion->function, index.index.oid, 1, false);
        field.atttypid = 25;
        field.atttypmod = -1;
        names.insert(field.attname);
        attributes.push_back(std::move(field));
    } else if (layout.truncation) {
        const auto source = catalog.getAttribute(index.table.oid, layout.truncation->column);
        if (!source || source->attnum <= 0 || source->attisdropped)
            throw DbError("XX001", "date_trunc index input column is missing");
        auto field = makeIndexAttribute(*source, "date_trunc", index.index.oid, 1, false);
        field.atttypmod = -1;
        names.insert(field.attname);
        attributes.push_back(std::move(field));
    } else {
        append(layout.keys, false);
    }
    if (!append(layout.includes, true)) attributes.clear();
    return attributes;
}

void initializeExplicitIndexAttributes(const StorageEngine& engine, const std::string& database,
                                       CatalogManager& catalog) {
    for (const auto& index : catalog.registeredIndexes({}, {})) {
        if (!supportsExplicitAttributes(index) || index.table.relpersistence == 't') continue;
        const auto layout = readIndexLayout(engine, database, index, true);
        const auto attributes = explicitIndexAttributes(catalog, index, layout, true);
        if (attributes.empty() || !catalog.findUserAttributes(index.index.oid).empty()) continue;
        if (!catalog.replaceAttributes(index.index.oid, attributes))
            throw DbError("XX001", "could not register legacy index columns");
    }
}

bool usesIndexColumn(const RegisteredIndexLayout& layout, const std::string& column) {
    if (layout.partitioned || (layout.expression && !layout.truncation && !layout.conversion)) return false;
    if (layout.truncation && layout.truncation->column == column) return true;
    if (layout.conversion && layout.conversion->column == column) return true;
    if (std::find(layout.keys.begin(), layout.keys.end(), column) != layout.keys.end() ||
        std::find(layout.includes.begin(), layout.includes.end(), column) != layout.includes.end()) return true;
    const auto referenced = ExprHelper::referencesColumn(layout.predicate, column);
    if (!referenced) throw DbError("XX001", "cannot read index condition dependencies");
    return *referenced;
}

void addExpressionIndexDependency(CatalogManager& catalog, const RegisteredIndexLayout& layout,
                                   Oid index, Oid owner) {
    if (!layout.truncation && !layout.conversion) return;
    const auto column = catalog.getAttribute(owner, layout.truncation ? layout.truncation->column : layout.conversion->column);
    if (!column || column->attnum <= 0 || column->attisdropped)
        throw DbError("XX001", "expression index dependency is missing");
    PgDependRow edge;
    edge.classid = edge.refclassid = PgClassOid_Class;
    edge.objid = index;
    edge.refobjid = owner;
    edge.refobjsubid = column->attnum;
    edge.deptype = 'a';
    catalog.addDepend(edge);
}
} // namespace

void index_catalog::registerExplicitAttributes(const StorageEngine& engine, const std::string& database,
    CatalogManager& catalog, Oid oid) {
    const auto index = catalog.registeredIndex(oid, {});
    if (!index) throw DbError("XX001", "new index has no catalog entry");
    if (!supportsExplicitAttributes(*index)) return;
    const auto layout = readIndexLayout(engine, database, *index);
    const auto attributes = explicitIndexAttributes(catalog, *index, layout);
    if (!attributes.empty() && !catalog.replaceAttributes(oid, attributes))
        throw DbError("XX001", "could not register index columns");
    addExpressionIndexDependency(catalog, layout, oid, index->table.oid);
}

void index_catalog::rebuildExplicitColumnIndexes(const StorageEngine& engine, const std::string& database,
    CatalogManager& catalog, Oid owner, const std::string& column) {
    for (const auto& index : catalog.registeredIndexes(owner, {})) {
        if (!supportsExplicitAttributes(index)) continue;
        const auto layout = readIndexLayout(engine, database, index);
        if (!usesIndexColumn(layout, column)) continue;
        auto attributes = explicitIndexAttributes(catalog, index, layout);
        auto replacement = index.index;
        if (!catalog.dropClass(replacement.oid)) throw DbError("XX001", "rebuilt index identity disappeared");
        replacement.oid = INVALID_OID;
        const Oid oid = catalog.createClass(replacement);
        PgDependRow edge;
        edge.classid = edge.refclassid = PgClassOid_Class;
        edge.objid = oid;
        edge.refobjid = owner;
        edge.deptype = 'a';
        catalog.addDepend(edge);
        addExpressionIndexDependency(catalog, layout, oid, owner);
        for (auto& field : attributes) field.attrelid = oid;
        if (!catalog.replaceAttributes(oid, attributes)) throw DbError("XX001", "could not register rebuilt index columns");
    }
}

bool index_catalog::dropExplicitColumnIndexes(StorageEngine& engine, const std::string& database,
    CatalogManager& catalog, Oid owner, const std::string& column) {
    bool dropped = false;
    for (const auto& index : catalog.registeredIndexes(owner, {})) {
        if (!supportsExplicitAttributes(index)) continue;
        const auto layout = readIndexLayout(engine, database, index, true);
        if (!usesIndexColumn(layout, column)) continue;
        const auto named = engine.getNamedIndex(database, layout.physicalTable, index.index.relname);
        if (!named) throw DbError("XX001", "index name disappeared");
        const auto status = engine.dropIndexByAccessMethod(database, layout.physicalTable,
            named->key, named->accessMethod);
        if (status != DBStatus::OK ||
            !engine.unregisterIndexName(database, layout.physicalTable, index.index.relname))
            throw DbError("58030", "could not remove index for dropped column");
        std::string error;
        if (!catalog.dropObject(PgClassOid_Class, index.index.oid, CatalogManager::DropBehavior::Restrict, &error))
            throw DbError("2BP01", error);
        dropped = true;
    }
    return dropped;
}

std::vector<PgAttributeRow> CatalogService::relationAttributes(const ReadCatalog& catalog, Oid relation) {
    if (catalog.manager) return catalog.manager->findUserAttributes(relation);
    if (catalog.path.empty()) return {};
    auto fields = CatalogManager::readMetadataSnapshot(catalog.path, false).attributes;
    fields.erase(std::remove_if(fields.begin(), fields.end(), [&](const auto& attr) {
        return attr.attrelid != relation || attr.attnum <= 0;
    }), fields.end());
    return fields;
}

std::optional<std::string> CatalogService::indexPredicateExpression(const std::string& database, Oid relation,
    std::string_view node, bool pretty) const {
    const auto fields = relation ? relationAttributes(readCatalog(database), relation) : std::vector<PgAttributeRow>{};
    if (relation && fields.empty() && !relationIsVisible(database, relation, {})) return std::nullopt;
    constexpr std::string_view lower = "({FUNCEXPR :funcid 870 ";
    constexpr std::string_view upper = "({FUNCEXPR :funcid 871 ";
    const bool isLower = node.substr(0, lower.size()) == lower;
    if (isLower || node.substr(0, upper.size()) == upper) {
        // Locate the candidate input, then require a byte-for-byte match
        // against its canonical node, including collation and varchar relabel.
        constexpr std::string_view marker = "{VAR :varno 1 :varattno ";
        const auto pos = node.find(marker);
        int16_t number{};
        if (pos == node.npos || std::from_chars(node.data() + pos + marker.size(),
                node.data() + node.size(), number).ec != std::errc{})
            throw DbError("XX001", "invalid case conversion index expression");
        for (const auto& field : fields) {
            if (number <= 0 || field.attnum != number || field.attisdropped) continue;
            const CaseIndexExpression expression{isLower ? "lower" : "upper", field.attname};
            if (expression.node(fields) == node)
                return expression.sql(field, pretty, qualifyIndexFunction(currentSession()));
            break;
        }
        throw DbError("22023", "index expression does not match the relation");
    }
    return index_predicate::Reader(node, fields, pretty).expression();
}

void index_catalog::synchronizePrimary(const StorageEngine& engine, const std::string& database,
    CatalogManager& catalog, const PgClassRow& owner, const std::string& physical, bool legacy) {
    if (owner.relkind != 'r' || owner.relispartition || owner.relpersistence == 't') return;
    auto path = physical;
    auto table = engine.readPersistedSchemaForCatalog(database, path);
    if (!table) {
        const auto space = catalog.getNamespace(owner.relnamespace);
        if (space && space->nspname == "public" && path == owner.relname) {
            path = "public__" + path;
            table = engine.readPersistedSchemaForCatalog(database, path);
        }
    }
    if (!table) {
        if (legacy) return;
        throw DbError("XX001", "primary index owner definition is missing");
    }
    if (table->partitionType != TableSchema::PartitionType::None) return;
    const auto keys = primaryKeyColumns(*table);

    Oid oid = INVALID_OID;
    for (const auto& candidate : catalog.registeredIndexes(owner.oid, std::nullopt)) {
        if (!candidate.primary) continue;
        if (oid) throw DbError("XX001", "table has multiple primary index identities");
        oid = candidate.index.oid;
    }
    if (keys.empty()) {
        if (oid && !catalog.dropClass(oid)) throw DbError("XX001", "primary index identity disappeared");
        return;
    }

    const auto params = engine.getStorageParams(database, path);
    const auto stored = params.find(PRIMARY_KEY_CONSTRAINT_NAME_PARAM);
    const std::string name = stored != params.end() && !stored->second.empty()
        ? stored->second : path + "_pkey";
    const auto conflict = catalog.getClassByName(name, owner.relnamespace);
    if (conflict && conflict->oid != oid) {
        // An older release allowed a constraint label to overlap an unrelated
        // relation. Keep that table usable until its constraint is renamed.
        if (legacy && !oid) return;
        throw DbError("42P07", "relation \"" + name + "\" already exists");
    }
    std::vector<PgAttributeRow> attributes;
    attributes.reserve(keys.size());
    for (const auto& key : keys) {
        const auto column = catalog.getAttribute(owner.oid, key);
        if (!column || column->attnum <= 0 || column->attisdropped)
            throw DbError("XX001", "primary index column is missing from its owning table");
        attributes.push_back(makeIndexAttribute(*column, key, INVALID_OID,
            static_cast<int16_t>(attributes.size() + 1), false));
    }
    PgClassRow index;
    index.relname = name;
    index.relnamespace = owner.relnamespace;
    index.relowner = owner.relowner;
    index.relkind = 'i';
    index.relam = access_method_catalog::btreeOid;
    index.relpersistence = owner.relpersistence;
    index.relnatts = static_cast<int16_t>(keys.size());
    if (oid) {
        const auto previous = catalog.findUserAttributes(oid);
        const bool sameKeyTypes = previous.size() == attributes.size() &&
            std::equal(previous.begin(), previous.end(), attributes.begin(), [](const auto& before, const auto& after) {
                return before.attnum == after.attnum && before.atttypid == after.atttypid &&
                    before.atttypmod == after.atttypmod && before.attcollation == after.attcollation;
            });
        if (!sameKeyTypes) {
            // A rebuilt key gets a new identity. Renames keep the old key
            // types and retain the existing index identity.
            if (!catalog.dropClass(oid)) throw DbError("XX001", "rebuilt primary index identity disappeared");
            oid = INVALID_OID;
        }
    }
    if (oid) {
        if (!catalog.updateClass(oid, index)) throw DbError("XX001", "primary index identity disappeared");
    } else {
        oid = catalog.createClass(index);
        PgDependRow edge;
        edge.classid = edge.refclassid = PgClassOid_Class;
        edge.objid = oid;
        edge.refobjid = owner.oid;
        edge.deptype = 'i';
        catalog.addDepend(edge);
    }
    for (auto& field : attributes) field.attrelid = oid;
    if (!catalog.replaceAttributes(oid, attributes)) throw DbError("XX001", "could not register primary index columns");
    catalog.ensurePrimaryKeyIdentity(owner.oid, oid);
}

std::optional<std::string> CatalogService::indexDefinition(const std::string& database, Oid oid,
    int32_t column, bool pretty, const Session* session) const {
    const auto ownership = engine_.catalogReadOwnership(database);
    const auto catalog = readCatalog(database, ownership.mayReadCurrentFiles);
    const auto searchPath = pretty ? effectiveRelationSearchPath(session) : std::vector<std::string>{};
    const auto index = catalog.manager ? catalog.manager->registeredIndex(oid, searchPath) :
        catalog.path.empty() ? std::nullopt : CatalogManager::readRegisteredIndex(catalog.path, oid, searchPath);
    if (!index) return std::nullopt;
    if (!ownership.mayReadCurrentFiles)
        throw DbError("55P03", "index definition conflicts with active DDL");
    if ((index->table.relkind != 'r' && index->table.relkind != 't') || index->table.relispartition)
        throw DbError("0A000", "index definitions require an ordinary table");
    const auto layout = readIndexLayout(engine_, database, *index);
    if (layout.partitioned) throw DbError("0A000", "partitioned index definitions are not supported");
    if (layout.expression && !layout.truncation && !layout.conversion)
        throw DbError("0A000", "expression index definition is not supported");
    if (layout.method != "btree" && layout.method != "hash")
        throw DbError("0A000", "index definition for this access method is not supported");
    const auto& keys = layout.keys;
    const auto& includes = layout.includes;
    std::string expression;
    if (layout.expression) {
        const bool qualify = qualifyIndexFunction(session);
        if (layout.truncation) expression = truncationIndexSql(*layout.truncation, qualify);
        else {
            const auto fields = relationAttributes(catalog, index->table.oid);
            const auto& input = layout.conversion->source(fields);
            expression = layout.conversion->sql(input, pretty, qualify);
        }
    }

    if (column != 0) {
        if (column < 0 || static_cast<size_t>(column) > keys.size() + includes.size()) return std::string{};
        const size_t ordinal = static_cast<size_t>(column - 1);
        if (!ordinal && layout.expression) return expression;
        return SQLParser::quoteIdentifier(ordinal < keys.size() ? keys[ordinal] : includes[ordinal - keys.size()]);
    }
    std::string sql = layout.unique ? "CREATE UNIQUE INDEX " : "CREATE INDEX ";
    sql += SQLParser::quoteIdentifier(index->index.relname) + " ON ";
    if (!index->tableVisible) sql += SQLParser::quoteIdentifier(index->schema) + '.';
    sql += SQLParser::quoteIdentifier(index->table.relname) + " USING " + layout.method + " (";
    const auto append = [&](const auto& names, bool key) {
        for (size_t i = 0; i < names.size(); ++i) {
            if (i) sql += ", ";
            sql += key && layout.expression ? expression : SQLParser::quoteIdentifier(names[i]);
            if (!key) continue;
            switch (layout.option(i)) {
                case 1: sql += " DESC NULLS LAST"; break;
                case 2: sql += " NULLS FIRST"; break;
                case 3: sql += " DESC"; break;
            }
        }
    };
    append(keys, true);
    sql += ')';
    if (!includes.empty()) {
        sql += " INCLUDE (";
        append(includes, false);
        sql += ')';
    }
    if (!layout.predicate.empty()) {
        const auto fields = relationAttributes(catalog, index->table.oid);
        const auto node = index_predicate::compile(layout.predicate, fields);
        if (!node.empty()) sql += " WHERE " + index_predicate::Reader(node, fields, pretty).expression();
    }
    return sql;
}

std::vector<std::vector<ExprValue>> CatalogService::indexRows(const std::string& database,
    std::optional<Oid> owner, std::optional<Oid> index, bool includeExpressions, uint32_t requestedFields) const {
    const auto ownership = engine_.catalogReadOwnership(database);
    const auto catalog = readCatalog(database, ownership.mayReadCurrentFiles);
    if (!catalog.manager && catalog.path.empty()) return {};
    const auto entries = catalog.manager ? catalog.manager->registeredIndexes(owner, index) :
        CatalogManager::readRegisteredIndexes(catalog.path, owner, index);
    if (!entries.empty() && !ownership.mayReadCurrentFiles)
        throw DbError("55P03", "index catalog conflicts with active DDL");
    std::vector<std::vector<ExprValue>> rows;
    rows.reserve(entries.size());
    std::map<Oid, std::vector<PgAttributeRow>> attributes;
    std::optional<CatalogManager::MetadataSnapshot> snapshot;
    const auto coldMetadata = [&]() -> const auto& {
        if (!snapshot) snapshot.emplace(CatalogManager::readMetadataSnapshot(catalog.path, false));
        return *snapshot;
    };
    const auto type = [&](Oid oid) -> std::optional<PgTypeRow> {
        if (catalog.manager) return catalog.manager->getType(oid);
        for (const auto& row : coldMetadata().types) if (row.oid == oid) return row;
        return std::nullopt;
    };
    std::map<std::string, std::map<std::string, std::string>> parameters;
    const auto flag = [](bool value) { return ExprValue("boolean", value ? "t" : "f"); };
    for (const auto& entry : entries) {
        checkForQueryInterrupt();
        const auto layout = readIndexLayout(engine_, database, entry);
        const auto namesIndex = [&](const char* key) {
            if (entry.table.relkind == 't' || !(requestedFields & index_catalog::parameterFields)) return false;
            auto [params, first] = parameters.try_emplace(layout.physicalTable);
            if (first) params->second = engine_.getStorageParams(database, layout.physicalTable);
            const auto found = params->second.find(key);
            return found != params->second.end() && found->second == entry.index.relname;
        };
        std::string predicate, expression;
        IndexVectors vectors;
        const bool needExpressions = includeExpressions && (!layout.predicate.empty() || layout.expression);
        const bool needVectors = requestedFields & index_catalog::vectorFields;
        if (needExpressions || needVectors) {
            const auto [position, first] = attributes.try_emplace(entry.table.oid);
            auto& fields = position->second;
            if (first) {
                if (catalog.manager) fields = catalog.manager->findUserAttributes(entry.table.oid);
                else for (const auto& field : coldMetadata().attributes)
                    if (field.attrelid == entry.table.oid && field.attnum > 0) fields.push_back(field);
            }
            if (needExpressions && !layout.predicate.empty())
                predicate = index_predicate::compile(layout.predicate, fields);
            if (needExpressions && layout.truncation) expression = truncationIndexNode(*layout.truncation, fields);
            if (needExpressions && layout.conversion) expression = layout.conversion->node(fields);
            if (needVectors) vectors.load(layout, fields, requestedFields, type);
        }
        const bool predicateIsNull = predicate.empty();
        const bool expressionIsNull = expression.empty();
        // Explicit indexes are registered only after the build completes.
        // Their catalog identity is removed when the DDL drops the index.
        rows.push_back({ExprValue("oid", std::to_string(entry.index.oid)), ExprValue("oid", std::to_string(entry.table.oid)),
            ExprValue("smallint", std::to_string(layout.keys.size() + layout.includes.size())),
            ExprValue("smallint", std::to_string(layout.keys.size())), flag(layout.unique), flag(false),
            flag(entry.primary), flag(false), flag(true), flag(namesIndex("cluster_on")), flag(true), flag(false), flag(true),
            flag(true), flag(entry.table.relreplident == 'i' && namesIndex("replica_identity_index")),
            ExprValue("int2vector", std::move(vectors.key)), ExprValue("oidvector", std::move(vectors.collation)),
            ExprValue("oidvector", std::move(vectors.opclass)), ExprValue("int2vector", std::move(vectors.option)),
            ExprValue("pg_node_tree", std::move(expression), expressionIsNull),
            ExprValue("pg_node_tree", std::move(predicate), predicateIsNull)});
    }
    return rows;
}

std::vector<PgNamespaceRow> CatalogService::namespaceSnapshot(const std::string& dbname) const {
    const auto ownership = engine_.catalogReadOwnership(dbname);
    CatalogDatabaseIdentity physical;
    if (!databaseIdentity(engine_.dbPath(dbname), physical, dbname == "info")) return {};
    std::shared_ptr<CatalogManager> model;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto found = cache_.find(dbname);
        if (found != cache_.end() && found->second.databaseDevice == physical.device &&
            found->second.databaseInode == physical.inode)
            model = !ownership.mayReadCurrentFiles && found->second.committed
                ? found->second.committed : found->second.manager;
    }
    if (model) {
        if (!ownership.mayReadCurrentFiles) return model->listNamespaces();
        const auto state = model->publicationState();
        if (state == CatalogManager::PublicationState::Current) return model->listNamespaces();
        if (state == CatalogManager::PublicationState::Conflict)
            throw DbError("58030", "catalog read conflicts with unpublished or missing metadata");
    }
    if (!ownership.mayReadCurrentFiles)
        throw DbError("55P03", "cold catalog read conflicts with an active DDL owner");
    // Cold and peer reads still load the complete catalog. Preserve validation
    // of unrelated catalog files and avoid bootstrap, migration or publication.
    return CatalogManager::readMetadataSnapshot(catalogDirForDb(engine_, dbname).string()).namespaces;
}

CatalogManager::DefaultCatalogSnapshot CatalogService::defaultCatalogSnapshot(
    const std::string& dbname, CatalogManager::DefaultCatalogKind kind, bool includeExpressions) const {
    const auto catalog = readCatalog(dbname);
    if (catalog.manager) return catalog.manager->defaultCatalogSnapshot(kind, includeExpressions);
    if (catalog.path.empty()) return {};
    return CatalogManager::readDefaultCatalogSnapshot(catalog.path, kind, includeExpressions);
}

std::map<std::string, std::string> CatalogService::domainColumns(
    const std::string& dbname, const std::string& physicalTable) const {
    const auto logical = logicalName(physicalTable);
    const auto schema = logical.schema.empty() ? "public" : logical.schema;
    const auto ownership = engine_.catalogReadOwnership(dbname);
    CatalogDatabaseIdentity physical;
    if (!databaseIdentity(engine_.dbPath(dbname), physical, dbname == "info")) return {};
    std::shared_ptr<CatalogManager> model;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto found = cache_.find(dbname);
        if (found != cache_.end() && found->second.databaseDevice == physical.device &&
            found->second.databaseInode == physical.inode)
            model = !ownership.mayReadCurrentFiles && found->second.committed
                ? found->second.committed : found->second.manager;
    }
    if (model) {
        if (!ownership.mayReadCurrentFiles) return model->domainColumns(schema, logical.name);
        const auto state = model->publicationState();
        if (state == CatalogManager::PublicationState::Current) return model->domainColumns(schema, logical.name);
        if (state == CatalogManager::PublicationState::Conflict)
            throw DbError("58030", "domain catalog read conflicts with unpublished or missing metadata");
    }
    if (!ownership.mayReadCurrentFiles)
        throw DbError("55P03", "cold domain catalog read conflicts with an active DDL owner");
    return CatalogManager::readDomainColumns(catalogDirForDb(engine_, dbname).string(), schema, logical.name);
}

CatalogManager::QualifiedName CatalogService::logicalName(const std::string& physical) {
    CatalogManager::QualifiedName qn;
    qn.schema.clear();
    qn.name = physical;

    if (const Session* session = currentSession()) {
        const std::string prefix = tempTablePrefix(*session, "");
        if (physical.rfind(prefix, 0) == 0) {
            const std::string name = physical.substr(prefix.size());
            if (session->tempTables.count(name) || session->transientTempTables.count(name)) {
                qn.schema = sessionTempSchemaName(*session);
                qn.name = name;
                return qn;
            }
        }
    }

    size_t pos = physical.find("__");
    if (pos != std::string::npos && pos > 0 && pos + 2 < physical.size()) {
        qn.schema = physical.substr(0, pos);
        qn.name = physical.substr(pos + 2);
    }
    return qn;
}

namespace foreign_key_catalog {

void synchronize(const StorageEngine& engine, const std::string& database,
    CatalogManager& catalog, const PgClassRow& owner, const std::string& physical,
    const std::optional<std::pair<std::string, std::string>>& rename) {
    if (owner.relkind != 'r' || owner.relpersistence == 't' || owner.relispartition) return;
    const auto publicSpace = catalog.getNamespaceByName("public");
    auto table = engine.readPersistedSchemaForCatalog(database, physical);
    if (!table && publicSpace && owner.relnamespace == publicSpace->oid)
        table = engine.readPersistedSchemaForCatalog(database, "public__" + physical);
    if (!table || table->partitionType != TableSchema::PartitionType::None) return;
    CatalogManager::ForeignKeyReferences references;
    for (const auto& fk : table->fks) {
        const auto logical = CatalogService::logicalName(fk.refTable);
        const auto space = catalog.getNamespaceByName(logical.schema.empty() ? "public" : logical.schema);
        const auto qualified = space ? catalog.getClassByName(logical.name, space->oid) : std::nullopt;
        const auto plain = publicSpace ? catalog.getClassByName(fk.refTable, publicSpace->oid) : std::nullopt;
        if (qualified && plain && qualified->oid != plain->oid)
            throw DbError("XX001", "ambiguous foreign key target storage identity");
        const auto& target = qualified ? qualified : plain;
        if (fk.name.empty() || !target || target->relkind != 'r' || target->relispartition || target->relpersistence == 't') continue;
        if (!references.emplace(fk.name, target->oid).second)
            throw DbError("XX001", "duplicate stored foreign key name");
    }
    catalog.reconcileForeignKeyIdentities(owner.oid, references, rename);

    std::map<std::string, int16_t> definitions;
    for (const auto& name : table->uniqueConstraintNames) {
        // Older schemas can contain anonymous table keys without a name.
        if (!name.empty() && !definitions.emplace(name, 0).second)
            throw DbError("XX001", "duplicate stored unique constraint name");
    }
    if (std::any_of(table->cols.begin(), table->cols.end(), [](const auto& c) { return c.isUnique; })) {
        std::map<int16_t, std::string> existing;
        const auto keys = catalog.constraintIdentities(owner.oid, INVALID_OID, {});
        for (const auto& [key, identity] : keys.unique)
            if (identity.inlineAttribute) existing.emplace(identity.inlineAttribute, key.second);
        for (const auto& column : table->cols) {
            if (!column.isUnique) continue;
            const auto field = catalog.getAttribute(owner.oid, column.dataName);
            if (!field || field->attisdropped || field->attnum <= 0)
                throw DbError("XX001", "unique column has no catalog attribute");
            const auto found = existing.find(field->attnum);
            if (found != existing.end()) {
                if (!definitions.emplace(found->second, field->attnum).second)
                    throw DbError("42710", "unique constraint name already exists");
                continue;
            }
            size_t suffix = 0;
            std::string name;
            do {
                name = generatedKeyName(owner.relname, {column.dataName}, "_key", suffix++);
            } while (references.count(name) || definitions.count(name));
            definitions.emplace(std::move(name), field->attnum);
        }
    }
    catalog.reconcileUniqueKeyIdentities(owner.oid, definitions, rename);
}

ReferentialAction referentialAction(std::string_view stored) {
    if (stored == "noaction") return {'a', nullptr};
    if (stored == "restrict" || stored.empty()) return {'r', "RESTRICT"};
    if (stored == "cascade") return {'c', "CASCADE"};
    if (stored == "setnull") return {'n', "SET NULL"};
    if (stored == "setdefault") return {'d', "SET DEFAULT"};
    throw DbError("XX001", "invalid stored foreign key action");
}

namespace {

// PostgreSQL 18.6 pg_opclass / pg_amop, default B-tree strategy 3.
// Resolve domains before looking up the operator. Arrays, records and
// enums use polymorphic operators, independent of the database's OIDs.
Oid equalityInput(const DatumType& type) {
    if (type.kind == DatumKind::Array) return 2277;
    if (type.kind == DatumKind::Record) return 2249;
    if (type.enumType) return 3500;
    switch (type.codecOid) {
        case 1043: return 25; // varchar uses text_ops
        case 650: return 869; // cidr uses inet_ops
        case 24: case 2205: case 2206: case 4089: case 4096: return 26;
        case 3904: case 3906: case 3908: case 3910: case 3912: case 3926: return 3831;
        default: return type.codecOid;
    }
}

Oid equalityOperator(Oid left, Oid right) {
    for (const auto& op : index_predicate::operators)
        if (op.left == left && op.right == right) return op.ids[0].op;
    struct Entry { Oid left, right, op; };
    static constexpr Entry operators[] = {
        {17,17,1955}, {18,18,92}, {19,19,93}, {19,25,254}, {25,19,260}, {25,25,98},
        {26,26,607}, {27,27,387}, {30,30,649},
        {700,700,620}, {700,701,1120}, {701,700,1130}, {701,701,670},
        {774,774,3362}, {790,790,900}, {829,829,1220}, {869,869,1201}, {1042,1042,1054},
        {1082,1082,1093}, {1082,1114,2347}, {1082,1184,2360}, {1083,1083,1108},
        {1114,1082,2373}, {1114,1114,2060}, {1114,1184,2536},
        {1184,1082,2386}, {1184,1114,2542}, {1184,1184,1320}, {1186,1186,1330},
        {1266,1266,1550}, {1560,1560,1784}, {1562,1562,1804}, {1700,1700,1752},
        {2249,2249,2988}, {2277,2277,1070}, {2950,2950,2972}, {3220,3220,3222},
        {3500,3500,3516}, {3614,3614,3629}, {3615,3615,3676}, {3802,3802,3240},
        {3831,3831,3882}, {4537,4537,2860}, {5069,5069,5068},
    };
    for (const auto& op : operators)
        if (op.left == left && op.right == right) return op.op;
    return INVALID_OID;
}

struct ComparisonTypes {
    std::vector<Oid> child, parent;
};

struct ComparisonOperators {
    std::vector<Oid> parentChild, parentParent, childChild;
};

ComparisonOperators comparisonOperators(DatumMetadataFactory& factory, const ComparisonTypes& types) {
    ComparisonOperators result;
    for (size_t i = 0; i < types.parent.size(); ++i) {
        const auto parent = factory.type(types.parent[i]);
        const auto child = factory.type(types.child[i]);
        if (!parent || !child || !parent->codecOid || !child->codecOid)
            throw DbError("XX001", "foreign key column type is missing");
        const auto input = equalityInput(*parent);
        const auto pp = equalityOperator(input, input);
        if (!pp) return {}; // No PostgreSQL operator for a local extension.
        // The right operand is the child's actual base type. For example,
        // name = varchar uses name equality, while name = text has its own
        // operator. With no cross-type operator PostgreSQL coerces both
        // operands to the parent index input, including for FK = FK.
        const auto right = parent->codecOid == child->codecOid ? input : child->codecOid;
        const auto pf = equalityOperator(input, right);
        const auto ff = pf ? equalityOperator(right, right) : pp;
        result.parentChild.push_back(pf ? pf : pp);
        result.parentParent.push_back(pp);
        result.childChild.push_back(ff);
    }
    return result;
}

struct StoredDefinition {
    const ForeignKey& key;
    Oid ownerNamespace;
    std::vector<int16_t> localColumns;
    std::vector<int16_t> referencedColumns;
    std::vector<int16_t> deleteSetColumns;
    bool deferrable;
    bool initiallyDeferred;
    bool validated;
};

struct KeyDefinition {
    std::string name;
    Oid ownerNamespace;
    std::vector<std::string> columns;
    std::vector<int16_t> numbers;
    bool deferrable;
    bool initiallyDeferred;
};

// Validate the owning table against the same catalog generation before
// projecting its fields or reconstructing SQL. The caller holds the read fence.
class DefinitionReader {
public:
    DefinitionReader(const StorageEngine& engine, const std::string& database,
                     const CatalogManager::ConstraintIdentities& keys)
        : engine_(engine), database_(database), metadata_(engine.catalogService().declarationSnapshot(database)),
          multipleKeys_(keys.foreign.size() + keys.unique.size() > 1) {
        // Keep the current immutable declaration generation alive. Only
        // group attributes belonging to the selected tables and indexes.
        for (const auto& [owner, identity] : keys.primary) {
            attributes_.try_emplace(owner);
            attributes_.try_emplace(identity.index);
        }
        for (const auto& entry : keys.unique) attributes_.try_emplace(entry.first.first);
        for (const auto& [key, identity] : keys.foreign) {
            attributes_.try_emplace(key.first);
            attributes_.try_emplace(identity.referenced);
        }
        for (const auto& entry : keys.referencedPrimaryIndexes) attributes_.try_emplace(entry.second);
        for (const auto& space : metadata_->namespaces) namespaces_.emplace(space.oid, space.nspname);
        for (const auto& field : metadata_->attributes) {
            if (field.attnum <= 0 || field.attisdropped) continue;
            const auto found = attributes_.find(field.attrelid);
            if (found == attributes_.end()) continue;
            found->second.ordered.push_back(&field);
            if (multipleKeys_) found->second.byName.emplace(field.attname, &field);
        }
    }

    const CatalogManager::MetadataSnapshot& metadata() const { return *metadata_; }

    StoredDefinition read(const CatalogManager::ForeignKeyIdentities::value_type& entry,
                          ComparisonTypes* types = nullptr) {
        checkForQueryInterrupt();
        const auto& [owner, name] = entry.first;
        const auto& child = relation(owner);
        const auto& parent = relation(entry.second.referenced);
        readOwner(child);
        const auto* fk = findForeignKey(name);
        if (!fk) throw DbError("XX001", "foreign key identity has no stored definition");
        const auto target = physical(parent);
        if ((fk->refTable != target && (namespaces_.at(parent.relnamespace) != "public" || fk->refTable != "public__" + target)) ||
            fk->colNames.empty() || fk->colNames.size() != fk->refCols.size())
            throw DbError("XX001", "foreign key identity differs from its stored definition");
        return {*fk, child.relnamespace, columnNumbers(owner, fk->colNames, types ? &types->child : nullptr),
            columnNumbers(parent.oid, fk->refCols, types ? &types->parent : nullptr),
            columnNumbers(owner, fk->deleteSetColumns),
            flag(name, "deferrable"),
            flag(name, "initially_deferred"), flag(name, "validated", !flag(name, "not_valid"))};
    }

    KeyDefinition readPrimary(Oid owner, Oid index) {
        checkForQueryInterrupt();
        const auto& table = relation(owner);
        const auto& backing = relation(index);
        readOwner(table);
        auto columns = primaryIndexColumns(index);
        if (columns != primaryKeyColumns(*table_))
            throw DbError("XX001", "primary key constraint columns differ from the owning table");
        auto numbers = columnNumbers(owner, columns);
        return {backing.relname, table.relnamespace, std::move(columns), std::move(numbers),
            flag(backing.relname, "deferrable"), flag(backing.relname, "initially_deferred")};
    }

    KeyDefinition readUnique(const CatalogManager::UniqueKeyIdentities::value_type& entry) {
        checkForQueryInterrupt();
        const auto& [owner, name] = entry.first;
        const auto& table = relation(owner);
        readOwner(table);
        if (uniqueKeys_.empty() && inlineKeys_.empty()) {
            for (size_t i = 0; i < table_->uniqueConstraintNames.size(); ++i) {
                const auto& stored = table_->uniqueConstraintNames[i];
                if (!stored.empty()) uniqueKeys_.emplace(stored, i);
            }
            for (const auto& column : table_->cols) {
                if (!column.isUnique) continue;
                const auto* field = attributes_.at(owner).find(column.dataName);
                if (field) inlineKeys_.emplace(field->attnum, &field->attname);
            }
        }
        if (const auto number = entry.second.inlineAttribute) {
            const auto field = inlineKeys_.find(number);
            if (field == inlineKeys_.end()) throw DbError("XX001", "unique key column differs from the owning table");
            return {name, table.relnamespace, {*field->second}, {number}, false, false};
        }
        const auto key = uniqueKeys_.find(name);
        if (key == uniqueKeys_.end() || key->second >= table_->uniqueConstraints.size())
            throw DbError("XX001", "unique key identity has no stored definition");
        std::vector<std::string> columns;
        for (const auto index : table_->uniqueConstraints[key->second]) {
            if (index >= table_->cols.size()) throw DbError("XX001", "invalid unique constraint column");
            columns.push_back(table_->cols[index].dataName);
        }
        if (columns.empty()) throw DbError("XX001", "unique constraint has no columns");
        auto numbers = columnNumbers(owner, columns);
        return {name, table.relnamespace, std::move(columns), std::move(numbers),
            flag(name, "deferrable"), flag(name, "initially_deferred")};
    }

    bool referencesPrimaryIndex(Oid index, const std::vector<std::string>& referencedColumns) const {
        const auto key = primaryIndexColumns(index);
        return key.size() == referencedColumns.size() &&
            std::is_permutation(key.begin(), key.end(), referencedColumns.begin());
    }

private:
    const StorageEngine& engine_;
    const std::string& database_;
    const CatalogManager::Declarations metadata_;
    std::map<Oid, std::string_view> namespaces_;
    // For a list, index names once instead of scanning all columns and
    // constraints for each row. A single-OID lookup needs no name indexes.
    const bool multipleKeys_;
    struct Fields {
        std::vector<const PgAttributeRow*> ordered;
        std::unordered_map<std::string_view, const PgAttributeRow*> byName;

        const PgAttributeRow* find(std::string_view name) const {
            if (!byName.empty()) {
                const auto it = byName.find(name);
                return it == byName.end() ? nullptr : it->second;
            }
            for (const auto* field : ordered)
                if (field->attname == name) return field;
            return nullptr;
        }
    };
    std::unordered_map<Oid, Fields> attributes_;
    Oid current_ = INVALID_OID;
    std::optional<TableSchema> table_;
    std::unordered_map<std::string_view, const ForeignKey*> foreignKeys_;
    std::unordered_map<std::string_view, size_t> uniqueKeys_;
    std::unordered_map<int16_t, const std::string*> inlineKeys_;
    std::map<std::string, std::string> params_;

    const PgClassRow& relation(Oid oid) const {
        const auto& positions = metadata_->relationPositions(oid);
        if (positions.size() != 1) throw DbError("XX001", "missing or ambiguous constraint catalog relation");
        return metadata_->relations[positions.front()];
    }

    std::string physical(const PgClassRow& row) const {
        const auto space = namespaces_.find(row.relnamespace);
        if (space == namespaces_.end()) throw DbError("XX001", "constraint catalog relation has no namespace");
        return space->second == "public" ? row.relname : std::string(space->second) + "__" + row.relname;
    }

    void readOwner(const PgClassRow& owner) {
        if (current_ == owner.oid) return;
        foreignKeys_.clear(); // keys and values borrow the current table
        uniqueKeys_.clear();
        inlineKeys_.clear();
        auto storage = physical(owner);
        table_ = engine_.readPersistedSchemaForCatalog(database_, storage);
        if (!table_ && namespaces_.at(owner.relnamespace) == "public") {
            storage = "public__" + storage;
            table_ = engine_.readPersistedSchemaForCatalog(database_, storage);
        }
        if (!table_) throw DbError("XX001", "constraint catalog owner has no stored schema");
        params_ = engine_.getStorageParams(database_, storage);
        current_ = owner.oid;
    }

    const ForeignKey* findForeignKey(std::string_view name) {
        if (!multipleKeys_) {
            for (const auto& fk : table_->fks)
                if (fk.name == name) return &fk;
            return nullptr;
        }
        if (foreignKeys_.empty()) {
            foreignKeys_.reserve(table_->fks.size());
            for (const auto& fk : table_->fks) foreignKeys_.emplace(fk.name, &fk);
        }
        const auto it = foreignKeys_.find(name);
        return it == foreignKeys_.end() ? nullptr : it->second;
    }

    bool flag(const std::string& name, const char* suffix, bool missing = false) const {
        const auto setting = params_.find("constraint." + name + '.' + suffix);
        return setting == params_.end() ? missing : setting->second == "1";
    }

    std::vector<std::string> primaryIndexColumns(Oid index) const {
        const auto& backing = relation(index);
        const auto fields = attributes_.find(index);
        if (backing.relkind != 'i' || backing.relnatts <= 0 || fields == attributes_.end() ||
            fields->second.ordered.size() != static_cast<size_t>(backing.relnatts))
            throw DbError("XX001", "invalid primary index columns");
        std::vector<std::string> columns(fields->second.ordered.size());
        for (const auto* field : fields->second.ordered) {
            const size_t position = field->attnum - 1;
            if (position >= columns.size() || !columns[position].empty() || field->attname.empty())
                throw DbError("XX001", "invalid primary index column order");
            columns[position] = field->attname;
        }
        return columns;
    }

    std::vector<int16_t> columnNumbers(Oid relation, const std::vector<std::string>& columns,
                                       std::vector<Oid>* types = nullptr) const {
        const auto found = attributes_.find(relation);
        if (found == attributes_.end()) throw DbError("XX001", "constraint catalog fields are missing");
        const auto& fields = found->second;
        std::vector<int16_t> numbers;
        numbers.reserve(columns.size());
        for (const auto& name : columns) {
            const auto* field = fields.find(name);
            if (!field) throw DbError("XX001", "constraint catalog field is missing");
            numbers.push_back(field->attnum);
            if (types) types->push_back(field->atttypid);
        }
        return numbers;
    }
};

std::string quotedColumns(const std::vector<std::string>& columns) {
    std::string sql;
    for (const auto& name : columns) {
        if (!sql.empty()) sql += ", ";
        sql += SQLParser::quoteIdentifier(name);
    }
    return sql;
}

} // namespace

std::vector<std::vector<ExprValue>> rows(const StorageEngine& engine, const std::string& database,
    std::optional<Oid> ownerFilter, std::optional<Oid> referencedFilter, std::optional<Oid> constraintFilter) {
    const auto fence = engine.catalogReadOwnership(database);
    if (!fence.mayReadCurrentFiles)
        throw DbError("55P03", "constraint catalog read conflicts with an active database writer");
    const auto keys = engine.catalogService().constraintIdentities(database, ownerFilter, referencedFilter, constraintFilter);
    if (keys.foreign.empty() && keys.primary.empty() && keys.unique.empty()) return {};
    DefinitionReader reader(engine, database, keys);
    DatumMetadataFactory factory(reader.metadata());
    const auto keyType = factory.type(1005);
    const auto opType = factory.type(1028);
    if (!opType || opType->kind != DatumKind::Array || !opType->arrayElement ||
        opType->arrayElement->actualOid != 26)
        throw DbError("XX001", "constraint operators have no oid array type");
    if (!keyType || keyType->kind != DatumKind::Array || !keyType->arrayElement ||
        keyType->arrayElement->actualOid != 21)
        throw DbError("XX001", "constraint column numbers have no smallint array type");
    const auto array = [&](const auto& columns) {
        constexpr bool operators = std::is_same_v<typename std::decay_t<decltype(columns)>::value_type, Oid>;
        const char* type = operators ? "oid[]" : "smallint[]";
        if (columns.empty()) return ExprValue(type, "", true);
        std::string text = "{";
        auto value = std::make_shared<CompoundDatum>();
        value->type = operators ? opType : keyType;
        value->dimensions.push_back({static_cast<int32_t>(columns.size()), 1});
        value->arrayElements.emplace();
        value->arrayElements->reserve(columns.size());
        value->arrayNullBitmap = false;
        for (const auto number : columns) {
            if (text.size() > 1) text += ',';
            const auto element = std::to_string(number);
            text += element;
            value->arrayElements->emplace_back(operators ? "oid" : "smallint", element);
        }
        ExprValue result(type, text + '}');
        result.compound = std::move(value);
        return result;
    };
    const auto oid = [](Oid value) { return ExprValue("oid", std::to_string(value)); };
    const auto boolean = [](bool value) { return ExprValue("boolean", value ? "t" : "f"); };
    const auto code = [](char value) { return ExprValue("\"char\"", std::string(1, value)); };
    std::vector<std::vector<ExprValue>> result;
    result.reserve(keys.foreign.size() + keys.primary.size() + keys.unique.size());
    const auto appendKey = [&](Oid owner, Oid id, char kind, ExprValue index, const KeyDefinition& row) {
        result.push_back({oid(id), ExprValue("name", row.name), oid(row.ownerNamespace), code(kind),
            boolean(row.deferrable), boolean(row.initiallyDeferred), boolean(true), boolean(true),
            oid(owner), oid(0), std::move(index), oid(0), oid(0), code(' '), code(' '), code(' '),
            boolean(true), ExprValue("smallint", "0"), boolean(true), boolean(false), array(row.numbers),
            ExprValue("smallint[]", "", true), ExprValue("oid[]", "", true), ExprValue("oid[]", "", true),
            ExprValue("oid[]", "", true), ExprValue("smallint[]", "", true)});
    };
    for (const auto& [owner, identity] : keys.primary)
        appendKey(owner, identity.oid, 'p', oid(identity.index), reader.readPrimary(owner, identity.index));
    // No separate pg_class identity exists for the implicit unique index yet.
    for (const auto& entry : keys.unique)
        appendKey(entry.first.first, entry.second.oid, 'u', ExprValue("oid", "", true), reader.readUnique(entry));
    for (const auto& entry : keys.foreign) {
        const auto& [owner, name] = entry.first;
        const auto& identity = entry.second;
        ComparisonTypes types;
        const auto row = reader.read(entry, &types);
        const auto ops = comparisonOperators(factory, types);
        auto supporting = ExprValue("oid", "", true);
        const auto index = keys.referencedPrimaryIndexes.find(identity.referenced);
        if (index != keys.referencedPrimaryIndexes.end() && reader.referencesPrimaryIndex(index->second, row.key.refCols))
            supporting = oid(index->second);
        result.push_back({oid(identity.oid), ExprValue("name", name), oid(row.ownerNamespace), code('f'),
            boolean(row.deferrable), boolean(row.initiallyDeferred), boolean(true), boolean(row.validated),
            oid(owner), oid(0), std::move(supporting), oid(0), oid(identity.referenced),
            code(referentialAction(row.key.onUpdate).code), code(referentialAction(row.key.onDelete).code),
            code(row.key.matchFull ? 'f' : 's'),
            boolean(true), ExprValue("smallint", "0"), boolean(true), boolean(false), array(row.localColumns), array(row.referencedColumns),
            array(ops.parentChild), array(ops.parentParent), array(ops.childChild), array(row.deleteSetColumns)});
    }
    return result;
}

std::optional<std::string> definition(const StorageEngine& engine, const std::string& database,
    Oid constraint, const Session* session) {
    if (!constraint) return {};
    const auto fence = engine.catalogReadOwnership(database);
    if (!fence.mayReadCurrentFiles)
        throw DbError("55P03", "constraint definition read conflicts with an active database writer");
    const auto keys = engine.catalogService().constraintIdentities(database, {}, {}, constraint);
    if (keys.foreign.empty() && keys.primary.empty() && keys.unique.empty()) return {};
    DefinitionReader reader(engine, database, keys);
    if (!keys.primary.empty() || !keys.unique.empty()) {
        const auto primary = keys.primary.begin();
        const auto row = primary != keys.primary.end()
            ? reader.readPrimary(primary->first, primary->second.index) : reader.readUnique(*keys.unique.begin());
        auto sql = (keys.primary.empty() ? "UNIQUE (" : "PRIMARY KEY (") + quotedColumns(row.columns) + ')';
        if (row.deferrable) sql += " DEFERRABLE";
        if (row.initiallyDeferred) sql += " INITIALLY DEFERRED";
        return sql;
    }
    const auto& entry = *keys.foreign.begin();
    const auto row = reader.read(entry);
    auto sql = "FOREIGN KEY (" + quotedColumns(row.key.colNames) + ") REFERENCES " +
        regclass_detail::output(entry.second.referenced, reader.metadata(), session) + '(' + quotedColumns(row.key.refCols) + ')';
    if (row.key.matchFull) sql += " MATCH FULL";
    if (const auto update = referentialAction(row.key.onUpdate).sql) sql += std::string(" ON UPDATE ") + update;
    if (const auto deletion = referentialAction(row.key.onDelete).sql) sql += std::string(" ON DELETE ") + deletion;
    if (!row.key.deleteSetColumns.empty()) sql += " (" + quotedColumns(row.key.deleteSetColumns) + ')';
    if (row.deferrable) sql += " DEFERRABLE";
    if (row.initiallyDeferred) sql += " INITIALLY DEFERRED";
    if (!row.validated) sql += " NOT VALID";
    return sql;
}

} // namespace foreign_key_catalog

namespace {

template<size_t N>
QueryRowDescriptor systemViewDescriptor(const CatalogManager::MetadataSnapshot& catalog,
        const std::string& name, const std::array<system_catalog::Field, N>& fields,
                         Oid namespaceOid = 11, const std::array<int32_t, N>* modifiers = nullptr) {
    const auto view = std::find_if(catalog.relations.begin(), catalog.relations.end(), [&](const auto& row) {
        return row.relnamespace == namespaceOid && row.relname == name;
    });
    if (view == catalog.relations.end() || view->relkind != 'v' || view->relnatts != static_cast<int16_t>(fields.size()))
        throw DbError("XX001", "missing " + name + " view declaration");
    const auto rowType = std::find_if(catalog.types.begin(), catalog.types.end(), [&](const auto& type) {
        return type.oid == view->reltype && type.typrelid == view->oid && type.typnamespace == namespaceOid &&
            type.typname == name && type.typtype == 'c';
    });
    if (rowType == catalog.types.end()) throw DbError("XX001", "invalid " + name + " row type");
    const auto arrayType = std::find_if(catalog.types.begin(), catalog.types.end(), [&](const auto& type) {
        return type.oid == rowType->typarray && type.typelem == rowType->oid && type.typnamespace == namespaceOid;
    });
    if (arrayType == catalog.types.end()) throw DbError("XX001", "invalid " + name + " array type");
    std::array<const PgAttributeRow*, N> attrs{};
    for (const auto& attr : catalog.attributes) {
        if (attr.attrelid != view->oid || attr.attnum <= 0) continue;
        const size_t index = attr.attnum - 1;
        if (index >= attrs.size() || attrs[index]) throw DbError("XX001", "conflicting " + name + " field identity");
        attrs[index] = &attr;
    }
    std::vector<std::string> names;
    for (size_t i = 0; i < fields.size(); ++i) {
        const auto& field = fields[i];
        const auto* attr = attrs[i];
        if (!attr || attr->attname != field.name || attr->atttypid != field.type || attr->attlen != field.size ||
            attr->attnotnull || attr->attisdropped || attr->atttypmod != (modifiers ? (*modifiers)[i] : -1))
            throw DbError("XX001", "conflicting " + name + " field declaration");
        names.emplace_back(field.name);
    }
    auto result = system_catalog::ownedDescriptor(fields, names);
    for (auto& column : result) {
        column.physicalRelationOid = view->oid;
        if (modifiers) column.typeMod = (*modifiers)[column.physicalAttributeNumber - 1];
        if (column.typeOid == 1009) column.type = "text[]";
        if (column.typeOid == 1003) column.type = "name[]";
    }
    return result;
}

template<size_t N>
bool bootstrapSystemView(CatalogManager& catalog, const std::string& name,
                         const std::array<system_catalog::Field, N>& fields,
                         Oid namespaceOid = 11, const std::array<int32_t, N>* modifiers = nullptr) {
    const auto space = catalog.getNamespace(namespaceOid);
    if (!space || (namespaceOid == 11 && space->nspname != "pg_catalog")) throw DbError("XX001", "missing " + name + " namespace");
    if (catalog.getClassByName(name, space->oid)) {
        (void)systemViewDescriptor(catalog.metadataSnapshot(false), name, fields, namespaceOid, modifiers);
        return false;
    }
    if (catalog.getTypeByName(name, space->oid) || catalog.getTypeByName("_" + name, space->oid))
        throw DbError("XX001", "" + name + " type identity conflicts with a stored type");
    PgClassRow view;
    view.oid = catalog.allocateOid();
    view.relname = name;
    view.relnamespace = space->oid;
    view.relowner = space->nspowner;
    view.relkind = 'v';
    view.relnatts = fields.size();
    view.reltype = catalog.allocateOid();
    PgTypeRow row;
    row.oid = view.reltype;
    row.typname = name;
    row.typnamespace = space->oid;
    row.typowner = space->nspowner;
    row.typtype = 'c';
    row.typcategory = 'C';
    row.typalign = 'd';
    row.typstorage = 'x';
    row.typrelid = view.oid;
    row.typarray = catalog.allocateOid();
    PgTypeRow array = row;
    array.oid = row.typarray;
    array.typname = "_" + name;
    array.typtype = 'b';
    array.typcategory = 'A';
    array.typrelid = INVALID_OID;
    array.typarray = INVALID_OID;
    array.typelem = row.oid;
    std::vector<PgAttributeRow> attrs;
    for (size_t i = 0; i < fields.size(); ++i) {
        const auto& field = fields[i];
        const auto type = catalog.getType(field.type);
        if (!type || type->typnamespace != 11 || type->typlen != field.size)
            throw DbError("XX001", "missing " + name + " field type");
        PgAttributeRow attr;
        attr.attrelid = view.oid;
        attr.attnum = i + 1;
        attr.attname = field.name;
        attr.atttypid = type->oid;
        if (modifiers) attr.atttypmod = (*modifiers)[i];
        attr.attlen = type->typlen;
        attr.attbyval = type->typbyval;
        attr.attalign = type->typalign;
        attr.attstorage = type->typstorage;
        attr.attcollation = field.type == 25 ? 100 : type->typcollation ? 950 : 0;
        attrs.push_back(std::move(attr));
    }
    if (catalog.createClass(view) != view.oid || catalog.createType(row) != row.oid ||
        catalog.createType(array) != array.oid || !catalog.replaceAttributes(view.oid, attrs))
        throw DbError("XX001", "could not initialize " + name + " view");
    catalog.addDepend({PgClassOid_Type, row.oid, 0, PgClassOid_Class, view.oid, 0, 'i'});
    catalog.addDepend({PgClassOid_Type, array.oid, 0, PgClassOid_Type, row.oid, 0, 'i'});
    return true;
}

} // namespace

namespace information_schema {

namespace {
constexpr std::array<system_catalog::Field, 12> sequenceFields{{
    {"sequence_catalog",19,64,true}, {"sequence_schema",19,64,true}, {"sequence_name",19,64,true},
    {"data_type",1043,-1,true}, {"numeric_precision",23,4,true}, {"numeric_precision_radix",23,4,true},
    {"numeric_scale",23,4,true}, {"start_value",1043,-1,true}, {"minimum_value",1043,-1,true},
    {"maximum_value",1043,-1,true}, {"increment",1043,-1,true}, {"cycle_option",1043,-1,true}
}};
constexpr std::array<int32_t, sequenceFields.size()> sequenceModifiers{{
    -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, 7
}};
} // namespace

bool bootstrap(CatalogManager& catalog) {
    const auto existing = catalog.getNamespaceByName(schema);
    const auto oid = existing ? existing->oid : catalog.createNamespace(schema, 10);
    const bool createdAttributes = bootstrapSystemView(catalog, attributes, information_attributes::fields,
                                                        oid, &information_attributes::modifiers);
    const bool createdSequences = bootstrapSystemView(catalog, sequences, sequenceFields, oid, &sequenceModifiers);
    return createdAttributes || createdSequences;
}

QueryRowDescriptor descriptor(const CatalogManager::MetadataSnapshot& metadata, std::string_view name) {
    const auto space = std::find_if(metadata.namespaces.begin(), metadata.namespaces.end(),
        [](const auto& entry) { return entry.nspname == schema; });
    if (space == metadata.namespaces.end()) throw DbError("XX001", "missing information_schema namespace");
    if (name == sequences)
        return systemViewDescriptor(metadata, sequences, sequenceFields, space->oid, &sequenceModifiers);
    if (name == attributes)
        return systemViewDescriptor(metadata, attributes, information_attributes::fields,
                                    space->oid, &information_attributes::modifiers);
    throw DbError("42P01", "unknown information_schema view");
}

} // namespace information_schema

namespace sequence_view {

QueryRowDescriptor descriptor(const CatalogManager::MetadataSnapshot& catalog) {
    return systemViewDescriptor(catalog, name, fields);
}

bool bootstrap(CatalogManager& catalog) {
    return bootstrapSystemView(catalog, name, fields);
}

} // namespace sequence_view

namespace publication_tables {

QueryRowDescriptor descriptor(const CatalogManager::MetadataSnapshot& catalog) {
    return systemViewDescriptor(catalog, name, fields);
}

bool bootstrap(CatalogManager& catalog) {
    return bootstrapSystemView(catalog, name, fields);
}

} // namespace publication_tables

namespace roles_catalog {

QueryRowDescriptor descriptor(const CatalogManager::MetadataSnapshot& catalog) {
    return systemViewDescriptor(catalog, name, fields);
}

bool bootstrap(CatalogManager& catalog) {
    return bootstrapSystemView(catalog, name, fields);
}

std::vector<std::vector<ExprValue>> rows(const StorageEngine& engine, bool readExpiry, std::optional<Oid> roleOid) {
    const auto roles = engine.catalogService().publicRoleSnapshot(roleOid);
    const auto* session = currentSession();
    const auto flag = [](bool value) { return ExprValue("boolean", value ? "t" : "f"); };
    const auto expiry = [&](std::string value) {
        if (!readExpiry || value.empty()) return ExprValue("timestamptz", "", true);
        if (value.size() == 10) value += " 00:00:00";
        if (value.size() > 10 && value[10] == 'T') value[10] = ' ';
        value = SQLParser::toLower(value);
        const auto micros = temporal_storage_detail::parseTimestampMicros(value);
        if (!micros) throw DbError("22007", "invalid stored role expiration timestamp");
        auto formatted = temporal_storage_detail::formatTimestampMicrosWithOffset(
            *micros, session ? session->timezoneOffsetMinutes : 0);
        if (formatted.empty()) throw DbError("22008", "role expiration is outside the supported timestamp range");
        return ExprValue("timestamptz", std::move(formatted));
    };
    std::vector<std::vector<ExprValue>> result;
    result.reserve(roles.size());
    for (const auto& role : roles) {
        checkForQueryInterrupt();
        result.push_back({ExprValue("name", role.rolname), flag(role.rolsuper), flag(role.rolinherit),
            flag(role.rolcreaterole), flag(role.rolcreatedb), flag(role.rolcanlogin), flag(role.rolreplication),
            ExprValue("integer", std::to_string(role.rolconnlimit)), ExprValue("text", "********"),
            expiry(role.rolvaliduntil), flag(role.rolbypassrls), ExprValue("text[]", "", true),
            ExprValue("oid", std::to_string(role.oid))});
    }
    return result;
}

} // namespace roles_catalog

namespace {

std::optional<Oid> partitionInputOid(const ExprValue& input) {
    if (input.objectOid) return *input.objectOid;
    const auto type = ExprHelper::canonicalResultTypeName(input.typeName);
    if (type == "oid") return regtype_detail::numericOid(input.value);
    if (type == "smallint" || type == "integer" || type == "bigint") {
        int64_t number = 0;
        const auto* end = input.value.data() + input.value.size();
        const auto parsed = std::from_chars(input.value.data(), end, number);
        if (parsed.ec != std::errc{} || parsed.ptr != end ||
            (type == "bigint" && (number < 0 || number > std::numeric_limits<Oid>::max())))
            throw DbError("22003", "OID out of range");
        return static_cast<Oid>(number);
    }
    return regclass_detail::literalOid(input.value);
}

bool namesPartition(const TableSchema& parent, const std::string& name) {
    switch (parent.partitionType) {
    case TableSchema::PartitionType::Range:
        return name == parent.defaultPartitionName ||
            std::any_of(parent.rangePartitions.begin(), parent.rangePartitions.end(),
                        [&](const auto& bound) { return bound.first == name; });
    case TableSchema::PartitionType::List:
        return name == parent.defaultPartitionName ||
            std::any_of(parent.listPartitions.begin(), parent.listPartitions.end(),
                        [&](const auto& bound) { return bound.first == name; });
    case TableSchema::PartitionType::Hash: {
        if (name.size() < 2 || name.front() != 'p' || (name.size() > 2 && name[1] == '0')) return false;
        size_t slot = 0;
        const auto* end = name.data() + name.size();
        const auto parsed = std::from_chars(name.data() + 1, end, slot);
        return parsed.ec == std::errc{} && parsed.ptr == end && slot < parent.hashPartitions;
    }
    default:
        return false;
    }
}

bool canOwnPartition(const PgClassRow& row) {
    // Old catalog rows use relkind 'r' for roots and do not assign the heap AM.
    return row.relkind == 'p' || (row.relkind == 'r' && !row.relam && row.relnamespace != 11);
}

} // namespace

std::vector<ExprValue> readPartitionAncestors(const StorageEngine& engine,
    const std::string& database, const Session* session, const ExprValue& input) {
    if (input.isNull) return {};
    const auto numeric = partitionInputOid(input);
    if (numeric && *numeric == INVALID_OID) return {};
    const auto fence = engine.catalogReadOwnership(database);
    if (!fence.mayReadCurrentFiles)
        throw DbError("55P03", "partition ancestry read conflicts with an active database writer");
    const auto catalog = engine.catalogService().readCatalog(database, fence.mayReadCurrentFiles);
    if (!catalog.manager && catalog.path.empty()) return {};
    if (numeric && catalog.manager) {
        // Clients such as psql already know the OID. An ordinary relation
        // needs neither a copied catalog snapshot nor a table schema read.
        const auto relation = catalog.manager->getClass(*numeric);
        if (!relation || (!relation->relispartition && !canOwnPartition(*relation))) return {};
    }
    const auto metadata = catalog.manager ? catalog.manager->metadataSnapshot(false)
        : CatalogManager::readMetadataSnapshot(catalog.path, false);
    const auto oid = numeric ? *numeric : regclass_detail::inputOid(input.value, metadata, session, database);
    const auto relation = std::find_if(metadata.relations.begin(), metadata.relations.end(),
        [&](const auto& row) { return row.oid == oid; });
    if (relation == metadata.relations.end() ||
        (!relation->relispartition && !canOwnPartition(*relation))) return {};

    const auto physicalName = [&](const PgClassRow& row) {
        const auto space = std::find_if(metadata.namespaces.begin(), metadata.namespaces.end(),
            [&](const auto& ns) { return ns.oid == row.relnamespace; });
        if (space == metadata.namespaces.end()) throw DbError("XX001", "partition relation has no namespace");
        if (space->nspname == "public") return row.relname;
        if (space->nspname.rfind("pg_temp_", 0) == 0)
            return "__tmp_" + space->nspname.substr(8) + "_" + row.relname;
        return space->nspname + "__" + row.relname;
    };
    const auto partitionSchema = [&](const PgClassRow& row) {
        const auto name = physicalName(row);
        auto stored = engine.readPersistedSchemaForCatalog(database, name);
        if (!stored && row.relname == name) {
            CatalogManager::QualifiedName alternate{"public", "public__" + name};
            if (!regclass_detail::lookup(alternate, metadata, session))
                stored = engine.readPersistedSchemaForCatalog(database, alternate.name);
        }
        return stored;
    };
    if (!relation->relispartition) {
        const auto stored = partitionSchema(*relation);
        if (!stored || stored->partitionType == TableSchema::PartitionType::None) {
            if (relation->relkind == 'p') throw DbError("XX001", "partitioned table has no stored partition definition");
            return {};
        }
    }

    std::vector<ExprValue> result;
    std::set<Oid> seen;
    for (auto current = &*relation; ; ) {
        if (!seen.insert(current->oid).second) throw DbError("XX001", "cycle in partition ancestry");
        auto& value = result.emplace_back("regclass", regclass_detail::output(current->oid, metadata, session));
        value.objectOid = current->oid;
        if (!current->relispartition) return result;
        if (current->relkind != 'r' && current->relkind != 'p')
            throw DbError("0A000", "ancestry for this kind of partition is not supported");

        // Legacy SQL could register a child before independent relation
        // attachment was disabled. Only an explicit catalog flag together
        // with a unique stored parent bound proves that relationship.
        const auto name = physicalName(*current);
        const PgClassRow* parent = nullptr;
        for (const auto& candidate : metadata.relations) {
            checkForQueryInterrupt();
            if (!canOwnPartition(candidate)) continue;
            const auto stored = partitionSchema(candidate);
            if (!stored || !namesPartition(*stored, name)) continue;
            if (parent) throw DbError("XX001", "partition has more than one stored parent");
            parent = &candidate;
        }
        if (!parent) throw DbError("XX001", "partition has no stored parent");
        current = parent;
    }
}


std::vector<std::vector<ExprValue>> publication_tables::rows(
        StorageEngine& engine, const std::string& database) {
    const auto ownership = engine.catalogReadOwnership(database);
    if (!ownership.mayReadCurrentFiles)
        throw DbError("55P03", "publication membership read conflicts with an active database writer");
    std::vector<Publication> publications;
    std::string error;
    if (!PublicationCatalog(engine).list(database, publications, error))
        throw DbError("58030", "cannot read publications: " + error);
    std::set<std::string> requested;
    bool allTables = false;
    for (const auto& pub : publications) {
        allTables = allTables || pub.publishAllTables;
        requested.insert(pub.tables.begin(), pub.tables.end());
    }
    if (!allTables && requested.empty()) return {};

    const auto catalog = engine.catalogService().metadataSnapshot(database, false);
    std::unordered_map<Oid, std::string> namespaces;
    for (const auto& space : catalog.namespaces) namespaces.emplace(space.oid, space.nspname);
    std::set<std::string> publicNames;
    for (const auto& relation : catalog.relations) {
        const auto space = namespaces.find(relation.relnamespace);
        if (space != namespaces.end() && space->second == "public") publicNames.insert(relation.relname);
    }

    struct Table {
        const PgClassRow* relation;
        const std::string* schema;
        TableSchema definition;
        std::vector<const Table*> children;
    };
    std::map<std::string, Table> tables;
    for (const auto& relation : catalog.relations) {
        if ((relation.relkind != 'r' && relation.relkind != 'p') || relation.relpersistence != 'p') continue;
        const auto space = namespaces.find(relation.relnamespace);
        if (space == namespaces.end()) throw DbError("XX001", "publication table has no namespace");
        const auto& schema = space->second;
        if (schema == "pg_catalog" || schema == "information_schema" || schema == "pg_toast") continue;
        std::string physical = schema == "public" ? relation.relname : schema + "__" + relation.relname;
        if (!allTables && !relation.relispartition && !requested.count(physical) &&
            !(schema == "public" && requested.count("public__" + physical))) continue;
        auto definition = engine.readPersistedSchemaForCatalog(database, physical);
        if (!definition && schema == "public") {
            const auto legacy = "public__" + relation.relname;
            if (!publicNames.count(legacy)) {
                definition = engine.readPersistedSchemaForCatalog(database, legacy);
                if (definition) physical = legacy;
            }
        }
        if (!definition) throw DbError("XX001", "publication table has no stored definition: " + physical);
        if (definition->isTemporary || definition->isUnlogged) continue;
        if (!tables.emplace(physical, Table{&relation, &schema, std::move(*definition), {}}).second)
            throw DbError("XX001", "ambiguous publication table storage name: " + physical);
    }
    const auto addChild = [&](Table& parent, const std::string& name) {
        if (name.empty()) return;
        const auto found = tables.find(name);
        if (found != tables.end() && found->second.relation->relispartition)
            parent.children.push_back(&found->second);
    };
    for (auto& entry : tables) {
        auto& parent = entry.second;
        const auto& def = parent.definition;
        for (const auto& bound : def.rangePartitions) addChild(parent, bound.first);
        for (const auto& bound : def.listPartitions) addChild(parent, bound.first);
        addChild(parent, def.defaultPartitionName);
        if (def.partitionType == TableSchema::PartitionType::Hash) {
            for (const auto& child : tables)
                if (child.second.relation->relispartition && namesPartition(def, child.first))
                    parent.children.push_back(&child.second);
        }
    }

    std::unordered_map<Oid, std::map<int16_t, std::string>> attributes;
    for (const auto& field : catalog.attributes) {
        if (field.attnum > 0 && !field.attisdropped && !field.attgenerated)
            attributes[field.attrelid].emplace(field.attnum, field.attname);
    }
    DatumMetadataFactory types(catalog);
    const auto namesType = types.type(1003);
    if (!namesType || !namesType->arrayElement || namesType->arrayElement->actualOid != 19)
        throw DbError("XX001", "invalid publication column name array type");
    std::unordered_map<Oid, ExprValue> columnLists;
    const auto columnsFor = [&](Oid relation) -> const ExprValue& {
        auto [entry, inserted] = columnLists.try_emplace(relation, "name[]", "", true);
        const auto fields = attributes.find(relation);
        if (inserted && fields != attributes.end()) {
            std::vector<ExprValue> elements;
            elements.reserve(fields->second.size());
            for (const auto& field : fields->second) elements.emplace_back("name", field.second);
            std::vector<DatumArrayDimension> dimensions{{static_cast<int32_t>(elements.size()), 1}};
            auto& names = entry->second;
            names = ExprValue("name[]", compound_value_detail::render(elements, dimensions));
            compound_value_detail::attach(names, std::move(elements), std::move(dimensions), namesType);
        }
        return entry->second;
    };
    std::vector<std::vector<ExprValue>> result;
    for (const auto& pub : publications) {
        checkForQueryInterrupt();
        std::vector<const Table*> pending;
        if (pub.publishAllTables) {
            for (const auto& entry : tables) pending.push_back(&entry.second);
        } else {
            for (const auto& member : pub.tables) {
                const auto found = tables.find(member);
                if (found != tables.end()) pending.push_back(&found->second);
            }
        }
        std::set<Oid> visited;
        while (!pending.empty()) {
            const auto& table = *pending.back();
            pending.pop_back();
            if (!visited.insert(table.relation->oid).second) continue;
            if (table.definition.partitionType != TableSchema::PartitionType::None) {
                pending.insert(pending.end(), table.children.begin(), table.children.end());
                continue;
            }
            result.push_back({ExprValue("name",pub.name), ExprValue("name",*table.schema),
                ExprValue("name",table.relation->relname), columnsFor(table.relation->oid), ExprValue("text","",true)});
        }
    }
    return result;
}

} // namespace dbms
