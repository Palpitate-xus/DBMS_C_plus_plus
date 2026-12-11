#pragma once

#include "common/DbError.h"
#include "types/numeric.h"

#include <cstdint>
#include <limits>
#include <string>

namespace dbms::integer_reduction_detail {

enum class Kind { Buffered, Count, Sum, Mean, Minimum, Maximum, Bits, All, Any };

// int64 inputs times at most INT64_MAX rows fit in a signed 128-bit sum.
// Never round integer inputs through a binary floating-point carrier.
struct State {
    __int128 value = 0;
    int64_t count = 0;
    void increment() {
        if (count == std::numeric_limits<int64_t>::max())
            throw DbError("22003", "aggregate count out of range");
        ++count;
    }
};

inline std::string decimal(__int128 n) {
    if (n >= INT64_MIN && n <= INT64_MAX) return std::to_string(static_cast<int64_t>(n));
    const bool negative = n < 0;
    auto magnitude = negative ? static_cast<unsigned __int128>(-(n + 1)) + 1
                              : static_cast<unsigned __int128>(n);
    char digits[41];
    auto* position = digits + sizeof(digits);
    do {
        *--position = static_cast<char>('0' + magnitude % 10);
        magnitude /= 10;
    } while (magnitude);
    if (negative) *--position = '-';
    return std::string(position, digits + sizeof(digits));
}

inline std::string exactSum(const State& state, bool bigint) {
    if (bigint && (state.value < INT64_MIN || state.value > INT64_MAX))
        throw DbError("22003", "bigint sum out of range");
    return decimal(state.value);
}

inline std::string average(const State& state) {
    if (!state.count) throw DbError("XX000", "empty integer mean has no numeric value");
    const auto numerator = state.value < INT64_MIN || state.value > INT64_MAX
        ? Numeric(decimal(state.value)) : Numeric(static_cast<int64_t>(state.value));
    return (numerator / Numeric(state.count)).toString();
}

} // namespace dbms::integer_reduction_detail
