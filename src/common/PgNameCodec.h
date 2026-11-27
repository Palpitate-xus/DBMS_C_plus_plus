#pragma once

#include <cstddef>
#include <string_view>

namespace dbms::pg_name {

inline constexpr size_t maxBytes = 63;

// SQL and protocol inputs are UTF-8. If the first byte outside the limit
// belongs to a multibyte character, retain only the complete preceding ones.
inline std::string_view clip(std::string_view value) {
    if (value.size() <= maxBytes) return value;
    size_t end = maxBytes;
    while (end > 0 && (static_cast<unsigned char>(value[end]) & 0xc0) == 0x80)
        --end;
    return value.substr(0, end);
}

} // namespace dbms::pg_name
