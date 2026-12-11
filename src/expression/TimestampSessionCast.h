#pragma once

#include <string_view>

namespace dbms {

inline bool isZonedTimestampType(std::string_view type) {
    return type == "timestamptz" || type == "timestamp with time zone";
}

inline bool isLocalTimestampType(std::string_view type) {
    return type == "timestamp" || type == "timestamp without time zone" || type == "date";
}

inline bool timestampComparisonUsesSessionSettings(std::string_view left, std::string_view right) {
    return (isZonedTimestampType(left) && (isLocalTimestampType(right) || right == "unknown")) ||
           (isZonedTimestampType(right) && (isLocalTimestampType(left) || left == "unknown"));
}

inline bool isTimestampComparisonOperator(std::string_view op) {
    return op == "=" || op == "<>" || op == "!=" || op == "<" || op == "<=" || op == ">" || op == ">=" ||
        op == "IS DISTINCT FROM" || op == "IS NOT DISTINCT FROM" ||
        op == "is distinct from" || op == "is not distinct from";
}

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
