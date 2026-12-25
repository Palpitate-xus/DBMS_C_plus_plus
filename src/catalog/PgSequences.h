#pragma once

#include "catalog/SystemCatalogRows.h"

namespace dbms::sequence_view {

inline constexpr char name[] = "pg_sequences";
inline constexpr std::array<system_catalog::Field, 11> fields{{
    {"schemaname", 19, 64, true}, {"sequencename", 19, 64, true}, {"sequenceowner", 19, 64, true},
    {"data_type", 2206, 4, true}, {"start_value", 20, 8, true}, {"min_value", 20, 8, true},
    {"max_value", 20, 8, true}, {"increment_by", 20, 8, true}, {"cycle", 16, 1, true},
    {"cache_size", 20, 8, true}, {"last_value", 20, 8, true}
}};

bool bootstrap(CatalogManager& catalog);
QueryRowDescriptor descriptor(const CatalogManager::MetadataSnapshot& catalog);

} // namespace dbms::sequence_view
