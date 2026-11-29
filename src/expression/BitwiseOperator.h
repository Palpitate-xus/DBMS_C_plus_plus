#pragma once

#include "common/DbError.h"

#include <algorithm>
#include <cstdint>
#include <optional>
#include <string_view>

namespace dbms::bitwise {

inline bool shift(std::string_view op) { return op == "<<" || op == ">>"; }
inline bool binary(std::string_view op) {
    return op == "&" || op == "|" || op == "#" || shift(op);
}

inline const char* aggregateOperator(std::string_view name) {
    if (name == "bit_and") return "&";
    if (name == "bit_or") return "|";
    if (name == "bit_xor") return "#";
    return nullptr;
}

inline unsigned width(std::string_view type) {
    if (type == "integer" || type == "int4" || type == "int") return 32;
    if (type == "smallint" || type == "int2") return 16;
    if (type == "bigint" || type == "int8") return 64;
    return 0;
}

inline const char* integerName(unsigned bits) {
    return bits == 16 ? "smallint" : bits == 64 ? "bigint" : "integer";
}

inline bool bitString(std::string_view type) {
    return type == "bit" || type == "bit varying" || type == "varbit";
}

struct Signature {
    const char* left;
    const char* right;
    unsigned integerBits; // zero for the BIT overload
};

// Call with canonical, domain-unwrapped names. Network and geometric
// operators sharing these spellings continue through their own resolution.
inline std::optional<Signature> resolve(std::string_view op, std::string_view left,
                                         std::string_view right) {
    const bool lu = left == "unknown", ru = right == "unknown";
    const unsigned lw = width(left), rw = width(right);
    const bool lb = bitString(left), rb = bitString(right);
    if ((lu && ru) || (shift(op) && lu && rw == 16))
        throw DbError("42725", "bitwise operator is not unique for the given arguments");
    if (!lw && !rw && !lb && !rb) return std::nullopt;
    if (shift(op)) {
        if ((rw == 16 || rw == 32 || ru) && (lw || lb || (lu && rw == 32))) {
            const unsigned bits = lu ? rw : lw;
            return Signature{lb ? "bit" : integerName(bits), "integer", bits};
        }
    } else {
        if ((lw || lu) && (rw || ru)) {
            const unsigned bits = std::max(lw, rw);
            return Signature{integerName(bits), integerName(bits), bits};
        }
        if ((lb || lu) && (rb || ru)) return Signature{"bit", "bit", 0};
    }
    throw DbError("42883", "operator does not exist: " + std::string(left) + " " +
                  std::string(op) + " " + std::string(right));
}

inline int64_t signedResult(uint64_t value, unsigned bits) {
    const uint64_t mask = UINT64_MAX >> (64 - bits);
    value &= mask;
    if (value & (uint64_t{1} << (bits - 1))) return -1 - static_cast<int64_t>(~value & mask);
    return static_cast<int64_t>(value);
}

inline int64_t apply(std::string_view op, int64_t left, int64_t right, unsigned bits) {
    const uint64_t a = static_cast<uint64_t>(left), b = static_cast<uint64_t>(right);
    uint64_t value;
    if (op == "&") value = a & b;
    else if (op == "|") value = a | b;
    else if (op == "#") value = a ^ b;
    else {
        // Match the observed PG x86-64 shift, including int2 promotion to
        // int before shifting. Unsigned operations avoid C++ signed overflow
        // and invalid shift counts. Sign-fill a negative arithmetic right shift.
        const unsigned count = static_cast<unsigned>(b) & (bits == 64 ? 63u : 31u);
        if (op == "<<") value = a << count;
        else value = left < 0 ? ~(~a >> count) : a >> count;
    }
    return signedResult(value, bits);
}

} // namespace dbms::bitwise
