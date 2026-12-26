#pragma once

#include "interfaces/table_schema.h"

namespace dbms {

inline std::string generatedKeyName(const std::string& table, const std::vector<std::string>& columns,
                                    std::string ending, size_t suffix = 0) {
    std::string names;
    for (const auto& column : columns) {
        if (!names.empty()) names += '_';
        names += column;
    }
    if (suffix) ending += std::to_string(suffix);
    // Keep the distinguishing suffix and clip the longer component first.
    size_t left = table.size(), right = names.size();
    while (left + 1 + right + ending.size() >= MAX_TABLE_NAME_LEN) {
        if (left > right) --left;
        else --right;
    }
    const auto prefix = [](const std::string& value, size_t count) {
        while (count && count < value.size() && (value[count] & 0xc0) == 0x80) --count;
        return value.substr(0, count);
    };
    return prefix(table, left) + "_" + prefix(names, right) + ending;
}

} // namespace dbms
