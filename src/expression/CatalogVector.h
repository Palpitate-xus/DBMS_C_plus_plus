#pragma once

#include <string_view>

namespace dbms::catalog_vector {

// PostgreSQL exposes subscripts on these catalog types as subscripts
// on the underlying ordinary array. Both vectors start at position zero.
inline const char* arrayType(std::string_view type) {
    if (type == "int2vector") return "smallint[]";
    if (type == "oidvector") return "oid[]";
    return nullptr;
}

} // namespace dbms::catalog_vector
