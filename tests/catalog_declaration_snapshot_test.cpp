#include "catalog/catalog.h"
#include "common/DbError.h"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <filesystem>
#include <fstream>
#include <thread>
#include <unistd.h>

using namespace dbms;
namespace fs = std::filesystem;

static void checkRelationLookup(const fs::path& root) {
    CatalogManager catalog(root.string(), false);
    PgClassRow row;
    row.relname = "books";
    row.relnamespace = catalog.createNamespace("east", 1);
    const auto east = catalog.createClass(row);
    row.relnamespace = catalog.createNamespace("west", 1);
    const auto west = catalog.createClass(row);
    const auto before = catalog.declarationSnapshot();
    std::atomic<unsigned> ready{0};
    std::vector<std::thread> readers;
    for (unsigned i = 0; i < 8; ++i) {
        readers.emplace_back([&, i] {
            ++ready;
            while (ready < 8) std::this_thread::yield();
            const auto& positions = before->relationPositions(i % 2 ? west : east);
            assert(positions.size() == 1 && positions.front() == i % 2);
            assert((before->relationPositions("books") == std::vector<size_t>{0, 1}));
            assert(before->relationPositions("BOOKS").empty());
            assert(before->relationPositions(INVALID_OID).empty());
        });
    }
    for (auto& reader : readers) reader.join();
    assert(catalog.renameClass(east, "archive"));
    const auto renamed = catalog.declarationSnapshot();
    assert(renamed->relationPositions("books") == std::vector<size_t>{1});
    assert(renamed->relationPositions("archive") == std::vector<size_t>{0});
    assert(catalog.dropClass(east));
    const auto removed = catalog.declarationSnapshot();
    assert(removed->relationPositions(east).empty());
    assert(removed->relationPositions(west) == std::vector<size_t>{0});
    assert(removed->relationPositions("books") == std::vector<size_t>{0});
    assert((before->relationPositions("books") == std::vector<size_t>{0, 1}));
}

static CatalogManager::Declarations exercise(const fs::path& root) {
    CatalogManager catalog(root.string(), false);
    const auto empty = catalog.declarationSnapshot();
    const Oid space = catalog.createNamespace("books", 1);
    auto before = catalog.declarationSnapshot();
    assert(empty->namespaces.empty() && before->namespaces.front().nspname == "books");
    assert(before == catalog.declarationSnapshot());
    assert(catalog.renameNamespace(space, "library"));
    assert(catalog.declarationSnapshot()->namespaces.front().nspname == "library");

    PgClassRow table;
    table.relnamespace = space;
    table.relname = "volumes";
    const Oid rel = catalog.createClass(table);
    before = catalog.declarationSnapshot();
    assert(catalog.renameClass(rel, "shelf"));
    // A successful save clears the disk dirty flag before the next reader.
    assert(catalog.persistAll());
    assert(before->relations.front().relname == "volumes");
    assert(catalog.declarationSnapshot()->relations.front().relname == "shelf");

    PgAttributeRow first;
    first.attrelid = rel;
    first.attname = "id";
    first.attnum = 1;
    first.atttypid = 23;
    assert(catalog.replaceAttributes(rel, {first}));
    before = catalog.declarationSnapshot();
    first.attname = "number";
    assert(catalog.replaceAttributes(rel, {first}));
    assert(before->attributes.front().attname == "id");
    assert(catalog.declarationSnapshot()->attributes.front().attname == "number");

    PgTypeRow type;
    type.typname = "edition";
    type.typnamespace = space;
    type.typtype = 'e';
    type.oid = catalog.createType(type);
    assert(catalog.replaceEnumLabels(type.oid, {"old", "new"}));
    before = catalog.declarationSnapshot();
    assert(catalog.replaceEnumLabels(type.oid, {"first", "new"}));
    auto after = catalog.declarationSnapshot();
    assert(before->enumLabels.front().enumlabel == "old");
    assert(after->enumLabels.front().enumlabel == "first");
    assert(before->enumLabels.front().oid == after->enumLabels.front().oid);
    type = catalog.getType(type.oid).value();
    type.typname = "version";
    assert(catalog.updateType(type.oid, type));
    after = catalog.declarationSnapshot();
    assert(std::any_of(after->types.begin(), after->types.end(), [&](const auto& row) {
        return row.oid == type.oid && row.typname == "version";
    }));

    PgProcRow proc;
    proc.proname = "answer";
    proc.pronamespace = space;
    proc.prosrc = "SELECT 1";
    proc.oid = catalog.createProc(proc);
    before = catalog.declarationSnapshot();
    proc.prosrc = "SELECT 2";
    assert(catalog.updateProc(proc));
    assert(before->routines.front().prosrc == "SELECT 1");
    after = catalog.declarationSnapshot();
    assert(after->routines.front().prosrc == "SELECT 2");
    assert(!after->defaultObjectsIncluded && after->defaults.empty() && after->dependencies.empty());
    auto copy = catalog.metadataSnapshot();
    assert(copy.defaultObjectsIncluded);
    copy.routines.clear();
    assert(after == catalog.declarationSnapshot() && !after->routines.empty());

    // A legacy inspection pointer can be reused across two reads.
    auto* borrowed = const_cast<PgNamespaceRow*>(catalog.findNamespaceByName("library"));
    assert(borrowed);
    for (Oid owner : {11, 12}) {
        borrowed->nspowner = owner;
        assert(catalog.declarationSnapshot()->namespaces.front().nspowner == owner);
    }
    assert(after->namespaces.front().nspowner == 1);
    assert(catalog.persistAll());
    catalog.loadAll();
    before = catalog.declarationSnapshot();
    assert(before == catalog.declarationSnapshot());
    const auto file = root / "pg_class.cat";
    fs::rename(file, root / "saved");
    std::ofstream(file) << rel << ',';
    try {
        catalog.loadAll();
        assert(false);
    } catch (const DbError& error) {
        assert(error.sqlState() == "XX001");
    }
    assert(catalog.declarationSnapshot() == before);
    fs::rename(root / "saved", file);
    CatalogManager peer(root.string(), false);
    assert(peer.renameClass(rel, "stack") && peer.persistAll());
    catalog.loadAll();
    assert(before->relations.front().relname == "shelf");
    assert(catalog.declarationSnapshot()->relations.front().relname == "stack");

    // relnatts and the column rows must come from a single replacement.
    auto second = first;
    second.attname = "page";
    second.attnum = 2;
    std::atomic<bool> started{false}, done{false};
    std::thread reader([&] {
        do {
            const auto rows = catalog.declarationSnapshot();
            assert(rows->relations.front().relnatts == static_cast<int>(rows->attributes.size()));
            started = true;
        } while (!done);
    });
    while (!started) std::this_thread::yield();
    for (int i = 0; i < 500; ++i) {
        assert(catalog.replaceAttributes(rel, {first, second}));
        assert(catalog.replaceAttributes(rel, {first}));
    }
    done = true;
    reader.join();
    return catalog.declarationSnapshot();
}

int main() {
    char path[] = "/tmp/dbms-declarations-XXXXXX";
    assert(::mkdtemp(path));
    const auto lookup = fs::path(path) / "lookup";
    fs::create_directory(lookup);
    checkRelationLookup(lookup);
    const auto retained = exercise(path);
    fs::remove_all(path);
    assert(retained->attributes.front().attname == "number");
}
