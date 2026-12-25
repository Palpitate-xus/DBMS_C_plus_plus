#pragma once

#include "catalog/catalog.h"
#include "parser/query_binding.h"
#include <string_view>

namespace dbms::information_schema {

inline constexpr char schema[] = "information_schema";
inline constexpr char attributes[] = "attributes";
inline constexpr char sequences[] = "sequences";

inline bool compiledView(std::string_view name) {
    return name == attributes || name == sequences;
}

inline bool matches(const CatalogManager& catalog, const PgClassRow& relation) {
    if (relation.relkind != 'v' || !compiledView(relation.relname)) return false;
    const auto space = catalog.getNamespace(relation.relnamespace);
    return space && space->nspname == schema;
}

bool bootstrap(CatalogManager& catalog);
QueryRowDescriptor descriptor(const CatalogManager::MetadataSnapshot& metadata, std::string_view name);

} // namespace dbms::information_schema
