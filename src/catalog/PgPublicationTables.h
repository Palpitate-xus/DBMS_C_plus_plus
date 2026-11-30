#pragma once

#include "catalog/SystemCatalogRows.h"

namespace dbms {
class StorageEngine;
}

namespace dbms::publication_tables {

inline constexpr char name[] = "pg_publication_tables";
inline constexpr std::array<system_catalog::Field, 5> fields{{
    {"pubname", 19, 64, true}, {"schemaname", 19, 64, true},
    {"tablename", 19, 64, true}, {"attnames", 1003, -1, true}, {"rowfilter", 25, -1, true}
}};

bool bootstrap(CatalogManager& catalog);
QueryRowDescriptor descriptor(const CatalogManager::MetadataSnapshot& catalog);
std::vector<std::vector<ExprValue>> rows(StorageEngine& engine, const std::string& database);

} // namespace dbms::publication_tables
