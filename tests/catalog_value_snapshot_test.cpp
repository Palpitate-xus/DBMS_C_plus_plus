#include "catalog/catalog.h"
#include "catalog/CatalogService.h"
#include "commands/TableManage.h"
#include "test_utils.h"

#include <atomic>
#include <cassert>
#include <filesystem>
#include <iostream>
#include <thread>
#include <unistd.h>

extern dbms::StorageEngine g_engine;
using namespace dbms;
namespace fs = std::filesystem;

static void independentRows(const fs::path& path) {
    std::optional<PgNamespaceRow> namespaceCopy;
    std::optional<PgClassRow> classCopy;
    std::optional<PgAttributeRow> attributeCopy;
    std::optional<PgTypeRow> typeCopy;
    std::optional<PgProcRow> procCopy;
    std::vector<PgProcRow> overloadCopies;
    Oid relation = INVALID_OID;
    {
        CatalogManager catalog(path.string());
        const Oid ns = catalog.createNamespace("public", 10);
        PgClassRow row;
        row.relname = "stable";
        row.relnamespace = ns;
        row.relpages = 17;
        relation = catalog.createClass(row);
        PgAttributeRow attribute;
        attribute.attrelid = relation;
        attribute.attname = "id";
        attribute.attnum = 1;
        attribute.atttypid = 23;
        catalog.addAttribute(attribute);
        PgTypeRow type;
        type.typname = "owned";
        type.typnamespace = ns;
        const Oid typeOid = catalog.createType(type);
        PgProcRow proc;
        proc.proname = "overloaded";
        proc.pronamespace = ns;
        proc.prosrc = "original";
        const Oid procOid = catalog.createProc(proc);
        proc.pronargs = 1;
        catalog.createProc(proc);

        namespaceCopy = catalog.getNamespace(ns);
        assert(namespaceCopy && catalog.getNamespaceByName("public")->oid == ns);
        classCopy = catalog.getClass(relation);
        attributeCopy = catalog.getAttribute(relation, "id");
        typeCopy = catalog.getType(typeOid);
        procCopy = catalog.getProc(procOid);
        overloadCopies = catalog.getProcsByName("overloaded", ns);
        assert(classCopy && attributeCopy && typeCopy && procCopy);
        assert(catalog.getClassByName("stable", ns)->oid == relation);
        assert(catalog.getTypeByName("owned", ns)->oid == typeOid);
        assert(catalog.resolveRelationSnapshot("public.stable", {})->oid == relation);
        assert(catalog.resolveRelationSnapshot("stable", {"public"})->oid == relation);
        assert(catalog.resolveAttributeSnapshot("stable", "id", {"public"})->attrelid == relation);
        assert(!catalog.getNamespace(999999) && !catalog.getNamespaceByName("missing"));
        assert(!catalog.getClass(999999) && !catalog.getClassByName("missing", ns));
        assert(!catalog.getAttribute(relation, "missing"));
        assert(!catalog.getType(999999) && !catalog.getTypeByName("missing", ns));
        assert(!catalog.getProc(999999) && catalog.getProcsByName("missing", ns).empty());
        assert(!catalog.resolveRelationSnapshot("missing", {"public"}));
        assert(!catalog.resolveAttributeSnapshot("stable", "missing", {"public"}));
        const Oid temporary = catalog.createTempNamespace(1234);
        assert(catalog.getTempNamespace(1234)->oid == temporary);
        assert(!catalog.getTempNamespace(5678));

        // Force normal vector growth for every row family after copies escape.
        for (int i = 0; i < 600; ++i) {
            catalog.createNamespace("ns" + std::to_string(i), 10);
            row.relname = "r" + std::to_string(i);
            catalog.createClass(row);
            attribute.attname = "a" + std::to_string(i);
            catalog.addAttribute(attribute);
            type.typname = "t" + std::to_string(i);
            catalog.createType(type);
            proc.proname = "p" + std::to_string(i);
            catalog.createProc(proc);
        }
        row = *classCopy;
        row.relpages = 99;
        assert(catalog.updateClass(relation, row));
        assert(catalog.renameAttribute(relation, "id", "renamed"));
        assert(catalog.persistAll());
        catalog.loadAll();
        assert(catalog.getClass(relation)->relpages == 99);
        assert(catalog.getAttribute(relation, "renamed"));
        assert(classCopy->relpages == 17 && attributeCopy->attname == "id");

        // Concurrent ordinary updates/readers: a value copy cannot combine
        // fields from different fully locked updateClass operations.
        std::atomic<bool> start{false};
        std::thread writer([&] {
            while (!start.load()) std::this_thread::yield();
            for (int i = 0; i < 2000; ++i) {
                PgClassRow replacement = *classCopy;
                replacement.relpages = i;
                replacement.relallvisible = i;
                assert(catalog.updateClass(relation, replacement));
            }
        });
        start.store(true);
        for (int i = 0; i < 2000; ++i) {
            const auto copy = catalog.getClass(relation);
            assert(copy && copy->oid == relation && copy->relname == "stable");
            assert((copy->relpages == 99 && copy->relallvisible == 0) ||
                   copy->relpages == copy->relallvisible);
            const auto column = catalog.resolveAttributeSnapshot("stable", "renamed", {"public"});
            assert(column && column->attrelid == relation && column->attname == "renamed");
        }
        writer.join();
        assert(classCopy->relpages == 17 && attributeCopy->attname == "id");
    }
    // Copies do not depend on the catalog object surviving.
    assert(namespaceCopy->nspname == "public");
    assert(classCopy->oid == relation && classCopy->relpages == 17);
    assert(attributeCopy->attname == "id" && attributeCopy->atttypid == 23);
    assert(typeCopy->typname == "owned");
    assert(procCopy->prosrc == "original");
    assert(overloadCopies.size() == 2 && overloadCopies[0].prosrc == "original" &&
           overloadCopies[1].pronargs == 1);
}

static void interleavedAttributes(const fs::path& path) {
    CatalogManager catalog(path.string(), false);
    PgClassRow table;
    table.relnamespace = catalog.createNamespace("public", 10);
    table.relname = "first_table";
    const auto first = catalog.createClass(table);
    table.relname = "second_table";
    const auto second = catalog.createClass(table);
    PgTypeRow domain;
    domain.typnamespace = table.relnamespace;
    domain.typtype = 'd';
    domain.typbasetype = 23;
    domain.typname = "positive_id";
    const auto type = catalog.createType(domain);

    const auto field = [](Oid relation, int16_t number, std::string name, Oid type) {
        PgAttributeRow row;
        row.attrelid = relation;
        row.attname = std::move(name);
        row.attnum = number;
        row.atttypid = type;
        return row;
    };
    for (int16_t i = 1; i <= 160; ++i) {
        catalog.addAttribute(field(first, i, "f" + std::to_string(i), i == 13 ? type : 23));
        catalog.addAttribute(field(second, i, "f" + std::to_string(i), 23));
    }
    const auto verify = [&] {
        for (int i = 0; i < 8; ++i) {
            const auto columns = catalog.findAttributesIncludingSystem(first);
            assert(columns.size() == 160 && columns[12].attnum == 13 && columns.back().attnum == 160);
            assert(catalog.getAttribute(first, "f13")->atttypid == type);
            assert(catalog.resolveAttributeSnapshot("second_table", "f13", {"public"})->atttypid == 23);
            assert(!catalog.getAttribute(first, "unused"));
            assert(catalog.domainColumns("public", "first_table").at("f13") == "\"public\".\"positive_id\"");
            assert(catalog.domainColumns("public", "second_table").empty());
        }
    };
    verify();
    assert(catalog.persistAll());
    catalog.loadAll();
    verify();
    assert(catalog.renameAttribute(first, "f13", "new_id"));
    assert(!catalog.getAttribute(first, "f13") && catalog.getAttribute(first, "new_id")->atttypid == type);
    assert(catalog.replaceAttributes(first, {field(first, 2, "v", 23), field(first, 1, "key", type)}));
    for (int i = 0; i < 8; ++i) {
        const auto rows = catalog.findAttributes(first);
        assert(rows.size() == 2 && rows[0].attname == "v" && rows[1].attname == "key");
        assert(catalog.findAttributesByNum(first).front().attname == "key");
        assert(catalog.findAttributes(second).size() == 160);
    }
    catalog.addAttribute(field(second, 161, "extra", 23));
    assert(catalog.getAttribute(second, "extra")->attnum == 161);
    // Grow past the index threshold again after replacing the first table.
    for (int16_t i = 162; i <= 330; ++i)
        catalog.addAttribute(field(second, i, "f" + std::to_string(i), 23));
    for (int i = 0; i < 8; ++i) assert(catalog.getAttribute(first, "key"));
    auto* borrowed = const_cast<PgAttributeRow*>(catalog.findAttribute(first, "key"));
    assert(borrowed && borrowed->atttypid == type);
    borrowed->attrelid = second;
    assert(!catalog.getAttribute(first, "key"));
    assert(catalog.getAttribute(second, "key"));
    assert(catalog.domainColumns("public", "second_table").count("key"));
    borrowed->attrelid = first;
    assert(catalog.persistAll());
    catalog.loadAll();
    for (int i = 0; i < 8; ++i) assert(catalog.getAttribute(second, "f330"));
    assert(catalog.dropAttributes(first));
    assert(catalog.findAttributes(first).empty());
    assert(catalog.getAttribute(second, "f330")->attnum == 330);
}

int main() {
    char pattern[] = "/tmp/dbms-catalog-value-copy-XXXXXX";
    char* created = ::mkdtemp(pattern);
    assert(created);
    const fs::path root(created);
    independentRows(root / "native");
    interleavedAttributes(root / "interleaved");

    const std::string db = testDbPath("catalog_value_snapshot");
    assert(g_engine.createDatabase(db) == DBStatus::OK);
    auto& catalog = g_engine.catalogService().get(db);
    const auto ns = catalog.getNamespaceByName("public");
    assert(ns);
    PgClassRow row;
    row.relname = "evicted_copy";
    row.relnamespace = ns->oid;
    row.relpages = 37;
    const Oid oid = catalog.createClass(row);
    PgAttributeRow attribute;
    attribute.attrelid = oid;
    attribute.attname = "evicted_attribute";
    attribute.attnum = 1;
    catalog.addAttribute(attribute);
    PgTypeRow type;
    type.typname = "evicted_type";
    type.typnamespace = ns->oid;
    const Oid typeOid = catalog.createType(type);
    PgProcRow proc;
    proc.proname = "evicted_proc";
    proc.pronamespace = ns->oid;
    proc.prosrc = "copy survives cache eviction";
    const Oid procOid = catalog.createProc(proc);
    assert(catalog.persistAll());
    const auto copy = catalog.getClass(oid);
    const auto attributeCopy = catalog.getAttribute(oid, "evicted_attribute");
    const auto typeCopy = catalog.getType(typeOid);
    const auto procCopy = catalog.getProc(procOid);
    assert(copy && copy->relpages == 37);
    g_engine.catalogService().evict(db);
    auto& reloaded = g_engine.catalogService().get(db);
    row = *reloaded.getClass(oid);
    row.relpages = 81;
    assert(reloaded.updateClass(oid, row) && reloaded.persistAll());
    assert(copy->relpages == 37 && copy->relname == "evicted_copy");
    g_engine.catalogService().evict(db);
    assert(copy->oid == oid && ns->nspname == "public");
    assert(attributeCopy && attributeCopy->attname == "evicted_attribute");
    assert(typeCopy && typeCopy->typname == "evicted_type");
    assert(procCopy && procCopy->prosrc == "copy survives cache eviction");
    assert(g_engine.dropDatabase(db) == DBStatus::OK);
    fs::remove_all(root);
    std::cout << "[CATALOG VALUE SNAPSHOT] growth/reload/destruction/evict/concurrent copies OK\n";
    return 0;
}
