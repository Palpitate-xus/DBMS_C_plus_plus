#pragma once

#include <cstddef>
#include <string>
#include <string_view>

namespace dbms {

inline constexpr std::size_t kMaxSupportedBitStringLength = 8388608;

// A type input value may start with b or x. Decode before checking the
// declared length. Only an explicit cast may pad or truncate the result.
inline bool decodeBitStringInput(std::string_view input, std::string& bits) {
    const bool hexadecimal = !input.empty() && (input.front() == 'x' || input.front() == 'X');
    const bool prefixed = hexadecimal || (!input.empty() && (input.front() == 'b' || input.front() == 'B'));
    const auto body = input.substr(prefixed ? 1 : 0);
    bits.clear();
    if (!hexadecimal) {
        if (body.size() > kMaxSupportedBitStringLength) return false;
        for (char bit : body) {
            if (bit != '0' && bit != '1') return false;
        }
        bits = body;
        return true;
    }
    if (body.size() > kMaxSupportedBitStringLength / 4) return false;
    bits.reserve(body.size() * 4);
    for (char digit : body) {
        unsigned value = 0;
        if (digit >= '0' && digit <= '9') value = digit - '0';
        else if (digit >= 'a' && digit <= 'f') value = digit - 'a' + 10;
        else if (digit >= 'A' && digit <= 'F') value = digit - 'A' + 10;
        else return false;
        for (int shift = 3; shift >= 0; --shift) {
            bits.push_back((value & (1U << shift)) ? '1' : '0');
        }
    }
    return true;
}

}  // namespace dbms
