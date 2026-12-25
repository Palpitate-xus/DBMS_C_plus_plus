#pragma once

#include "interfaces/table_schema.h"
#include "common/DatumType.h"

namespace dbms {
class StorageEngine;
struct ExprValue;
}

namespace dbms::stored_domain {

// The physical column is an array in both cases. The persisted declaration
// is a qualified domain name for D AS int[], and a qualified name followed
// by [] for an array of D AS int. A quoted name ending in [] ends in '"'.
inline bool hasDomainElements(const Column& column) {
    const auto& name = column.domainName;
    return column.isArray && name.size() > 2 && name.compare(name.size() - 2, 2, "[]") == 0;
}

inline std::string name(const Column& column) {
    return hasDomainElements(column)
        ? column.domainName.substr(0, column.domainName.size() - 2) : column.domainName;
}

inline bool inheritsDefault(const Column& column) {
    return !column.domainName.empty() && !hasDomainElements(column);
}

// Reuse integer input conversion and CHECK syntax for one literal. Other
// declarations continue through the general expression converter.
bool convertIntegerLiteral(StorageEngine&, const std::string& database,
                           const Column&, const DatumTypePtr&, ExprValue&);

} // namespace dbms::stored_domain
