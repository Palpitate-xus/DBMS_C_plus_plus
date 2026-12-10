// Catalog persistence must report I/O failures and leave the previous target
// file intact when an atomic replacement cannot be completed.

#include "catalog/catalog.h"
#include "common/DatabaseMetadataWrite.h"
#include <cassert>
#include <filesystem>
#include <iostream>

using namespace dbms;

int main() {
    const std::filesystem::path catalogDir = "catalog_persistence_failure_dir";
    std::filesystem::remove_all(catalogDir);

    CatalogManager catalog(catalogDir.string());
    assert(catalog.createNamespace("public", 1) != 0);
    assert(catalog.persistAll());

    const auto namespacePath = catalogDir / "pg_namespace.cat";
    const auto counterPath = catalogDir / ".oid_counter";
    const auto counterTime = std::filesystem::last_write_time(counterPath);
    const auto namespaceTime = std::filesystem::last_write_time(namespacePath);
    {
        using Result = CatalogManager::PersistResult;
        const DatabaseMetadataWrite replacing(".", "unrelated.idx");
        assert(replacing.acquired());
        assert(catalog.persistCurrent() == Result::Published);
        assert(std::filesystem::last_write_time(counterPath) == counterTime);
        assert(std::filesystem::last_write_time(namespacePath) == namespaceTime);
        assert(catalog.allocateOid() % 100 != 0);
        assert(catalog.persistCurrent() == Result::Busy);
        assert(std::filesystem::last_write_time(counterPath) == counterTime);
    }
    assert(catalog.persistAll()); // Only the structural writer advances the counter.
    {
        using Result = CatalogManager::PersistResult;
        const DatabaseMetadataWrite replacing(".", "unrelated.idx");
        assert(replacing.acquired());
        assert(catalog.createNamespace("not_published", 1) != 0);
        assert(catalog.persistCurrent() == Result::Busy);
        assert(std::filesystem::last_write_time(namespacePath) == namespaceTime);
    }
    assert(catalog.persistAll());
    std::filesystem::remove(namespacePath);
    std::filesystem::create_directory(namespacePath);
    assert(!catalog.persistAll());
    assert(std::filesystem::is_directory(namespacePath));

    std::filesystem::remove_all(catalogDir);
    std::cout << "[CATALOG PERSISTENCE] failure propagation OK\n";
    return 0;
}
