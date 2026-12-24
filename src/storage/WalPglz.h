#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace dbms::wal_pglz {

// PGLZ groups eight items behind one control byte, least significant bit first.
// A match carries a 12-bit distance and a length of 3..273. We only search
// the latest occurrence in each hash bucket to bound work on the write path.
inline size_t compress(const char* source, size_t size, char* dest, size_t capacity) {
    if (size > UINT16_MAX) return 0;
    uint16_t recent[4096]{};
    const auto* input = reinterpret_cast<const unsigned char*>(source);
    size_t pos = 0, out = 0;
    while (pos < size) {
        // For bounded page writes, abandon poorly compressible input early.
        // A few repeated header fields alone rarely pay for scanning the page.
        if (capacity < size && pos >= 1024 && out + pos / 32 >= pos) return 0;
        if (out >= capacity) return 0;
        const size_t control = out++;
        unsigned flags = 0;
        for (unsigned bit = 1; bit < 256 && pos < size; bit <<= 1) {
            size_t distance = 0, length = 0;
            const size_t limit = std::min<size_t>(273, size - pos);
            if (limit >= 3) {
                const unsigned key = (input[pos] * 251u + input[pos + 1]) * 251u + input[pos + 2];
                auto& slot = recent[key & 4095];
                if (slot) {
                    distance = pos + 1 - slot;
                    if (distance < 4096) {
                        const auto* a = input + pos;
                        const auto* b = a - distance;
                        while (length + 8 <= limit && std::memcmp(a + length, b + length, 8) == 0)
                            length += 8;
                        while (length < limit && a[length] == b[length]) ++length;
                    }
                }
                slot = static_cast<uint16_t>(pos + 1);
            }
            if (length < 3) {
                if (out >= capacity) return 0;
                dest[out++] = source[pos++];
                continue;
            }
            if (capacity - out < (length >= 18 ? 3u : 2u)) return 0;
            flags |= bit;
            dest[out++] = static_cast<char>(((distance >> 4) & 0xf0) | std::min<size_t>(length - 3, 15));
            dest[out++] = static_cast<char>(distance);
            if (length >= 18) dest[out++] = static_cast<char>(length - 18);
            pos += length;
        }
        dest[control] = static_cast<char>(flags);
    }
    return out;
}

inline bool decompress(const char* source, size_t size, char* dest, size_t expected) {
    const auto* input = reinterpret_cast<const unsigned char*>(source);
    size_t pos = 0, out = 0;
    while (pos < size) {
        const unsigned flags = input[pos++];
        if (pos == size) return false;
        for (unsigned bit = 1; bit < 256 && pos < size; bit <<= 1) {
            if (out == expected) return false;
            if (!(flags & bit)) {
                dest[out++] = source[pos++];
                continue;
            }
            if (size - pos < 2) return false;
            size_t length = (input[pos] & 15u) + 3;
            const size_t distance = ((input[pos] & 0xf0u) << 4) | input[pos + 1];
            pos += 2;
            if (length == 18) {
                if (pos == size) return false;
                length += input[pos++];
            }
            if (!distance || distance > out || length > expected - out) return false;
            // Overlapping matches repeat the bytes just produced.
            size_t available = distance;
            while (length) {
                const auto count = std::min(available, length);
                std::memcpy(dest + out, dest + out - available, count);
                out += count;
                available += count;
                length -= count;
            }
        }
    }
    return out == expected;
}

} // namespace dbms::wal_pglz
