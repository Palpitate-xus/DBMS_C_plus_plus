#pragma once

#include "common/DbError.h"

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace dbms::integer_arithmetic {

inline bool isBinaryOperator(std::string_view op) {
    return op.size() == 1 && std::string_view("+-*/%").find(op.front()) != std::string_view::npos;
}

inline bool fits(__int128 value, size_t bytes) {
    if (bytes == 2) return value >= INT16_MIN && value <= INT16_MAX;
    if (bytes == 4) return value >= INT32_MIN && value <= INT32_MAX;
    return value >= INT64_MIN && value <= INT64_MAX;
}

[[noreturn]] inline void outOfRange(size_t bytes) {
    throw DbError("22003", bytes == 2 ? "smallint out of range" :
        bytes == 4 ? "integer out of range" : "bigint out of range");
}

inline int64_t evaluate(char op, int64_t left, int64_t right, size_t bytes) {
    __int128 result = left;
    switch (op) {
    case '+': result += right; break;
    case '-': result -= right; break;
    case '*': result *= right; break;
    case '/':
        if (right == 0) throw DbError("22012", "division by zero");
        if (left == INT64_MIN && right == -1) outOfRange(bytes);
        result = left / right;
        break;
    case '%':
        if (right == 0) throw DbError("22012", "division by zero");
        return right == -1 ? 0 : left % right;
    }
    if (!fits(result, bytes)) outOfRange(bytes);
    return static_cast<int64_t>(result);
}

} // namespace dbms::integer_arithmetic
