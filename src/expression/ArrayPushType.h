#pragma once

#include "expression/common_type.h"

namespace dbms::array_push_type_detail {

inline bool combinesArrays(const std::string& name) {
    return name == "array_cat" || name == "array_append" || name == "array_prepend";
}

// anycompatiblearray arguments contribute their element type, even for
// an empty array or a typed NULL. Preserve SQL argument order for ties.
inline std::string commonElement(const std::string& name, std::string left, std::string right) {
    const auto operand = [](std::string type, bool array) {
        type = common_type_detail::canonical(type);
        if (type == "unknown" || type == "null") return std::string("unknown");
        if (array) {
            if (!common_type_detail::array(type))
                throw DbError("42883", "array function requires an array argument");
            type.resize(type.size()-2);
        }
        return type;
    };
    left = operand(std::move(left), name != "array_prepend");
    right = operand(std::move(right), name != "array_append");
    if (common_type_detail::array(left) || common_type_detail::array(right)) {
        if (left == "unknown" || right == "unknown")
            throw DbError("42704", "could not find array type for data type " +
                (left == "unknown" ? right : left));
        throw DbError("42883", "array argument cannot be used as an array element");
    }
    try {
        return selectCommonType({left,right},"anycompatible");
    } catch (const DbError& error) {
        if (error.sqlState() == "42804" || error.sqlState() == "42846")
            throw DbError("42883", "array function arguments have no common element type");
        throw;
    }
}

// These are unconstrained resolved codec declarations, not explicit SQL
// CHAR(1)/BIT(1) casts. Preserve their original bytes and variable bit width.
inline std::string implicitDeclaration(const std::string& type) {
    bool array=common_type_detail::array(type);
    auto scalar=array?type.substr(0,type.size()-2):type;
    if(scalar=="bpchar")scalar="pg_catalog.bpchar";
    else if(scalar=="bit")scalar="pg_catalog.\"bit\"";
    return scalar+(array?"[]":"");
}

} // namespace dbms::array_push_type_detail
