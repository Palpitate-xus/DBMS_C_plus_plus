#pragma once

#include "catalog/catalog.h"

#include <map>
#include <string>

namespace dbms {

// Column-level UNIQUE declarations store only a flag in the table file.
// Their SQL names follow the catalog attribute across table/column renames.
inline std::map<std::string, std::string> inlineUniqueNames(
    const CatalogManager& catalog, const std::string& schema, const std::string& table) {
    std::map<std::string, std::string> names;
    const auto space = catalog.getNamespaceByName(schema);
    if (!space) return names;
    const auto owner = catalog.getClassByName(table, space->oid);
    if (!owner) return names;
    const auto keys = catalog.constraintIdentities(owner->oid, INVALID_OID, {});
    std::map<int16_t, std::string> byNumber;
    for (const auto& [key, identity] : keys.unique)
        if (identity.inlineAttribute) byNumber.emplace(identity.inlineAttribute, key.second);
    if (byNumber.empty()) return names;
    for (const auto& field : catalog.findUserAttributes(owner->oid)) {
        const auto key = byNumber.find(field.attnum);
        if (key != byNumber.end() && !field.attisdropped) names.emplace(field.attname, key->second);
    }
    return names;
}

} // namespace dbms
