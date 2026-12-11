#pragma once

#include <cstdint>
#include <string_view>

namespace dbms {
struct ExprValue;

namespace window_temporal_detail {

inline bool acceptsInterval(std::string_view type) {
    return type == "date" || type == "timestamp" || type == "timestamp without time zone" ||
        type == "time" || type == "time without time zone" ||
        type == "timestamptz" || type == "timestamp with time zone" || type == "timetz" || type == "time with time zone";
}

// Timestamp and date keys share one epoch. A time-of-day uses microseconds
// from midnight instead and is only compared to another clock key.
struct Key {
    int64_t micros = 0;
    int infinity = 0;
    int32_t secondsWest = 0;
    int compare(const Key& other) const {
        if (infinity != other.infinity) return (infinity > other.infinity) - (infinity < other.infinity);
        if (micros != other.micros) return (micros > other.micros) - (micros < other.micros);
        return (secondsWest > other.secondsWest) - (secondsWest < other.secondsWest);
    }
};

Key decode(const ExprValue& value);
Key boundary(const ExprValue& base, const ExprValue& distance, bool subtract);

} // namespace window_temporal_detail
} // namespace dbms
