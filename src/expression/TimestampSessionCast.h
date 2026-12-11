#pragma once

#include <string_view>

namespace dbms {

// The inputs are canonical SQL type names. An UNKNOWN literal is resolved
// by SQL input analysis and is distinct from a cast of a typed string.
inline bool timestampCastUsesSessionSettings(std::string_view source,
                                             std::string_view target) {
    const auto stringType = [](std::string_view type) {
        return type == "text" || type == "character varying" || type == "character";
    };
    const auto timestamp = [](std::string_view type) {
        return type == "timestamp" || type == "timestamptz";
    };
    return (target == "timestamptz" && (source == "date" || source == "timestamp")) ||
        (source == "timestamptz" && (target == "date" || target == "timestamp")) ||
        (timestamp(target) && stringType(source)) ||
        (timestamp(source) && stringType(target));
}

} // namespace dbms
