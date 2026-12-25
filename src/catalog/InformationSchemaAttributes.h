#pragma once

#include "catalog/CatalogClassScan.h"

namespace dbms::information_attributes {

inline constexpr char schema[] = "information_schema";
inline constexpr char name[] = "attributes";

inline bool matches(const CatalogManager& catalog, const PgClassRow& relation) {
    if (relation.relkind != 'v' || relation.relname != name) return false;
    const auto space = catalog.getNamespace(relation.relnamespace);
    return space && space->nspname == schema;
}

// Use the native wire types of sql_identifier, cardinal_number,
// character_data and yes_or_no. The two yes/no fields are varchar(3).
inline constexpr std::array<system_catalog::Field, 31> fields{{
    {"udt_catalog",19,64,true}, {"udt_schema",19,64,true}, {"udt_name",19,64,true},
    {"attribute_name",19,64,true}, {"ordinal_position",23,4,true}, {"attribute_default",1043,-1,true},
    {"is_nullable",1043,-1,true}, {"data_type",1043,-1,true}, {"character_maximum_length",23,4,true},
    {"character_octet_length",23,4,true}, {"character_set_catalog",19,64,true},
    {"character_set_schema",19,64,true}, {"character_set_name",19,64,true},
    {"collation_catalog",19,64,true}, {"collation_schema",19,64,true}, {"collation_name",19,64,true},
    {"numeric_precision",23,4,true}, {"numeric_precision_radix",23,4,true}, {"numeric_scale",23,4,true},
    {"datetime_precision",23,4,true}, {"interval_type",1043,-1,true}, {"interval_precision",23,4,true},
    {"attribute_udt_catalog",19,64,true}, {"attribute_udt_schema",19,64,true},
    {"attribute_udt_name",19,64,true}, {"scope_catalog",19,64,true}, {"scope_schema",19,64,true},
    {"scope_name",19,64,true}, {"maximum_cardinality",23,4,true}, {"dtd_identifier",19,64,true},
    {"is_derived_reference_attribute",1043,-1,true}
}};

inline constexpr auto modifiers = [] {
    std::array<int32_t, fields.size()> result{};
    for (auto& mod : result) mod = -1;
    result[6] = result[30] = 7;
    return result;
}();

bool bootstrap(CatalogManager& catalog);
QueryRowDescriptor descriptor(const CatalogManager::MetadataSnapshot& metadata);
std::vector<std::vector<ExprValue>> rows(const CatalogManager::DeclarationSnapshot& metadata,
                                         const std::string& database, const ClassNameFilter& filter);

} // namespace dbms::information_attributes
