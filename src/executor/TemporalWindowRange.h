#pragma once

#include <cstdint>
#include <string_view>

namespace dbms {
struct ExprValue;

namespace window_temporal_detail {

inline bool acceptsInterval(std::string_view type) {
    return type == "date" || type == "timestamp" || type == "timestamp without time zone" ||
        type == "time" || type == "time without time zone";
}

// Timestamp and date keys share one epoch. A time-of-day uses microseconds
// from midnight instead and is only compared to another clock key.
struct Key {
    int64_t micros = 0;
    int infinity = 0;
    int compare(const Key& other) const {
        if (infinity != other.infinity) return (infinity > other.infinity) - (infinity < other.infinity);
        return (micros > other.micros) - (micros < other.micros);
    }
};

Key decode(const ExprValue& value);
Key boundary(const ExprValue& base, const ExprValue& distance, bool subtract);

} // namespace window_temporal_detail
} // namespace dbms
