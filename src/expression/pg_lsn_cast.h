#pragma once

#include "common/DbError.h"

#include <string>
#include <string_view>

namespace dbms::pg_lsn_cast_detail {

inline bool position(std::string_view type) {
    return type == "pg_lsn" || type == "pg_catalog.pg_lsn";
}

inline bool positionArray(std::string_view type) {
    return type == "pg_lsn[]" || type == "pg_catalog.pg_lsn[]";
}

inline bool stringType(std::string_view type) {
    return type == "text" || type == "name" ||
           type == "varchar" || type == "character varying" ||
           type == "bpchar" || type == "char" || type == "character";
}

inline void validate(const std::string& source, const std::string& target) {
    const bool sourcePositions = positionArray(source);
    const bool targetPositions = positionArray(target);
    if (sourcePositions || targetPositions) {
        const auto stringArray = [](std::string_view type) {
            return type.size() > 2 && type.substr(type.size() - 2) == "[]" &&
                stringType(type.substr(0, type.size() - 2));
        };
        const bool allowed = (sourcePositions && targetPositions) ||
            (sourcePositions && (stringType(target) || stringArray(target))) ||
            (targetPositions && (source.empty() || source == "unknown" ||
                                  stringType(source) || stringArray(source)));
        if (!allowed) throw DbError("42846", "cannot cast type " + source + " to " + target);
        return;
    }
    // There is no registered scalar cast for pg_lsn. PostgreSQL allows
    // explicit string I/O casts, including NAME but excluding internal "char".
    if (position(source) ? !position(target) && !stringType(target)
                         : position(target) && !source.empty() &&
                           source != "unknown" && !stringType(source)) {
        throw DbError("42846", "cannot cast type " + source + " to " + target);
    }
}

} // namespace dbms::pg_lsn_cast_detail
