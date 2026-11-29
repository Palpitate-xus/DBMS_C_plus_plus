#pragma once

#include <cstdint>
#include <string_view>

namespace dbms {

// PostgreSQL text excludes the zero byte even in a valid UTF-8 stream.
inline bool validUtf8(std::string_view value) {
    for (size_t offset = 0; offset < value.size();) {
        const uint8_t lead = static_cast<uint8_t>(value[offset]);
        if (lead < 0x80) {
            if (lead == 0) return false;
            ++offset;
            continue;
        }
        size_t length = 0;
        uint32_t codepoint = 0;
        if ((lead & 0xe0) == 0xc0) {
            length = 2;
            codepoint = lead & 0x1f;
        } else if ((lead & 0xf0) == 0xe0) {
            length = 3;
            codepoint = lead & 0x0f;
        } else if ((lead & 0xf8) == 0xf0) {
            length = 4;
            codepoint = lead & 0x07;
        } else {
            return false;
        }
        if (offset + length > value.size()) return false;
        for (size_t index = 1; index < length; ++index) {
            const uint8_t next = static_cast<uint8_t>(value[offset + index]);
            if ((next & 0xc0) != 0x80) return false;
            codepoint = (codepoint << 6) | (next & 0x3f);
        }
        if ((length == 2 && codepoint < 0x80) ||
            (length == 3 && codepoint < 0x800) ||
            (length == 4 && codepoint < 0x10000) ||
            codepoint > 0x10ffff ||
            (codepoint >= 0xd800 && codepoint <= 0xdfff)) {
            return false;
        }
        offset += length;
    }
    return true;
}

} // namespace dbms
