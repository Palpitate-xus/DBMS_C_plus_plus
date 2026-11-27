#pragma once

#include "common/DbError.h"

#include <charconv>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace dbms::pg_lsn {

inline constexpr uint32_t oid = 3220;

inline std::optional<uint64_t> parse(std::string_view text) {
    const size_t slash = text.find('/');
    if (slash == std::string_view::npos || slash == 0 || slash > 8 ||
        text.size() - slash <= 1 || text.size() - slash > 9) return std::nullopt;
    const char* begin = text.data();
    const char* separator = begin + slash;
    const char* end = begin + text.size();
    uint32_t high = 0;
    uint32_t low = 0;
    const auto first = std::from_chars(begin, separator, high, 16);
    const auto second = std::from_chars(separator + 1, end, low, 16);
    if (first.ec != std::errc{} || first.ptr != separator ||
        second.ec != std::errc{} || second.ptr != end) return std::nullopt;
    return (uint64_t{high} << 32) | low;
}

inline uint64_t require(std::string_view text) {
    const auto result = parse(text);
    if (!result)
        throw DbError("22P02", "invalid input syntax for type pg_lsn: \"" + std::string(text) + "\"");
    return *result;
}

inline std::string format(uint64_t position) {
    char text[17];
    auto end = std::to_chars(text, text + 8, static_cast<uint32_t>(position >> 32), 16).ptr;
    *end++ = '/';
    end = std::to_chars(end, text + sizeof(text), static_cast<uint32_t>(position), 16).ptr;
    for (char* byte = text; byte != end; ++byte) {
        if (*byte >= 'a' && *byte <= 'f') *byte -= 'a' - 'A';
    }
    return std::string(text, end);
}

inline std::string difference(uint64_t first, uint64_t second) {
    return first >= second ? std::to_string(first - second)
                           : "-" + std::to_string(second - first);
}

}  // namespace dbms::pg_lsn
