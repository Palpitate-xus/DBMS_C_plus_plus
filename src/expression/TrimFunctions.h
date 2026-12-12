#pragma once

#include <string_view>

namespace dbms {

// Route these names to the overload resolver without choosing a signature.
inline bool isTrimScalarName(std::string_view name) {
    return name == "btrim" || name == "ltrim" || name == "rtrim";
}

} // namespace dbms
