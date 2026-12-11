#pragma once

#include "types/numeric.h"

#include <charconv>
#include <optional>
#include <string_view>

namespace dbms {

// Exact equality spelling for a builtin numeric or signed integer field.
inline std::optional<std::string> canonicalIndexNumber(std::string_view text, uint32_t oid) {
    if (text.empty()) return {};
    if (oid == 1700) {
        // Ordinary short decimals cannot exceed the numeric precision or
        // scale limits. Normalize them without a decimal-digit allocation.
        if (text.size() <= 32) {
            const bool negative = text.front() == '-';
            const size_t start = (negative || text.front() == '+') ? 1 : 0;
            auto point = start;
            while (point < text.size() && text[point] >= '0' && text[point] <= '9') ++point;
            auto end = point;
            if (end < text.size() && text[end] == '.') {
                ++end;
                while (end < text.size() && text[end] >= '0' && text[end] <= '9') ++end;
            }
            if (end == text.size() && (point > start || end > point + 1)) {
                auto first = start;
                while (first < point && text[first] == '0') ++first;
                auto last = end;
                while (last > point && text[last - 1] == '0') --last;
                if (last == point + 1) --last; // no fractional digits remain
                const bool nonzero = first < point || last > point;
                std::string canonical;
                if (negative && nonzero) canonical.push_back('-');
                if (first == point) canonical.push_back('0');
                else canonical.append(text.substr(first, point - first));
                if (last > point) canonical.append(text.substr(point, last - point));
                return canonical;
            }
        }
        try {
            // Keep the real parser's exponent, range and special-value
            // rules. Display scale is not part of numeric equality.
            auto canonical = Numeric::fromString(std::string(text)).toString();
            if (canonical.find('.') != std::string::npos) {
                while (canonical.back() == '0') canonical.pop_back();
                if (canonical.back() == '.') canonical.pop_back();
            }
            return canonical;
        } catch (const std::invalid_argument&) {
            return {}; // The real comparator owns the error/fallback policy.
        }
    }
    int64_t result = 0;
    const auto last = text.data() + text.size();
    const auto parsed = std::from_chars(text.data(), last, result);
    if (parsed.ptr != last || parsed.ec != std::errc{}) return {};
    return std::to_string(result);
}

} // namespace dbms
