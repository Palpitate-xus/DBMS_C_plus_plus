#pragma once

#include "catalog/CatalogService.h"
#include "commands/TableManage.h"

namespace dbms {

// These namespaces also contain generated catalog views. Only route a
// user table to storage if both its file and its catalog identity match.
// A similarly spelled public table is not a relation in this namespace.
inline std::string storedCatalogTable(StorageEngine& engine, const std::string& database,
                                      const std::string& schema, const std::string& name) {
    const std::string physical = schema + "__" + name;
    if (!engine.tableExists(database, physical)) return {};
    const auto catalog = engine.catalogService().acquire(database);
    const auto space = catalog->getNamespaceByName(schema);
    if (!space) return {};
    const auto relation = catalog->getClassByName(name, space->oid);
    return relation && (relation->relkind == 'r' || relation->relkind == 'p')
        ? physical : std::string{};
}

} // namespace dbms
