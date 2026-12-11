#pragma once

#include "common/TemporalStorageCodec.h"

#include <cctype>
#include <optional>
#include <string>
#include <unordered_map>

namespace dbms::timestamp_truncation {

using temporal_storage_detail::MicrosPerDay;
using temporal_storage_detail::MicrosPerSecond;
using temporal_storage_detail::postgresEpochSeconds;

enum class Unit { Microsecond, Millisecond, Second, Minute, Hour, Day, Week,
                  Month, Quarter, Year, Decade, Century, Millennium, Unsupported };

int64_t zoneOffsetSeconds(const std::string* zone, int64_t micros, bool local);
int64_t truncateMicros(int64_t micros, Unit unit, const std::string* zone, int64_t offset);

inline std::string normalizeField(const std::string& input) {
    auto field = input.substr(0, 63);
    for (char& ch : field) ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
    return field;
}

inline std::optional<Unit> findUnit(const std::string& field) {
    static const std::unordered_map<std::string, Unit> units = {
        {"microsecon", Unit::Microsecond}, {"us", Unit::Microsecond},
        {"usec", Unit::Microsecond}, {"usecs", Unit::Microsecond}, {"useconds", Unit::Microsecond},
        {"millisecon", Unit::Millisecond}, {"ms", Unit::Millisecond},
        {"msec", Unit::Millisecond}, {"msecs", Unit::Millisecond}, {"mseconds", Unit::Millisecond},
        {"s", Unit::Second}, {"sec", Unit::Second}, {"secs", Unit::Second},
        {"second", Unit::Second}, {"seconds", Unit::Second},
        {"m", Unit::Minute}, {"min", Unit::Minute}, {"mins", Unit::Minute},
        {"minute", Unit::Minute}, {"minutes", Unit::Minute},
        {"h", Unit::Hour}, {"hr", Unit::Hour}, {"hrs", Unit::Hour},
        {"hour", Unit::Hour}, {"hours", Unit::Hour},
        {"d", Unit::Day}, {"day", Unit::Day}, {"days", Unit::Day},
        {"w", Unit::Week}, {"week", Unit::Week}, {"weeks", Unit::Week},
        {"mon", Unit::Month}, {"mons", Unit::Month}, {"month", Unit::Month}, {"months", Unit::Month},
        {"qtr", Unit::Quarter}, {"quarter", Unit::Quarter},
        {"y", Unit::Year}, {"yr", Unit::Year}, {"yrs", Unit::Year},
        {"year", Unit::Year}, {"years", Unit::Year},
        {"dec", Unit::Decade}, {"decs", Unit::Decade}, {"decade", Unit::Decade}, {"decades", Unit::Decade},
        {"c", Unit::Century}, {"cent", Unit::Century}, {"century", Unit::Century}, {"centuries", Unit::Century},
        {"mil", Unit::Millennium}, {"mils", Unit::Millennium},
        {"millennia", Unit::Millennium}, {"millennium", Unit::Millennium},
        {"timezone", Unit::Unsupported}, {"timezone_h", Unit::Unsupported}, {"timezone_m", Unit::Unsupported},
    };
    const auto found = units.find(field.substr(0, 10));
    if (found == units.end()) return std::nullopt;
    return found->second;
}

inline int64_t floorTo(int64_t value, int64_t width) {
    const auto remainder = value % width;
    return value - (remainder < 0 ? remainder + width : remainder);
}

inline int64_t timeWidth(Unit unit) {
    constexpr int64_t widths[] = {1, 1000, MicrosPerSecond, 60 * MicrosPerSecond,
                                  3600 * MicrosPerSecond, MicrosPerDay, 7 * MicrosPerDay};
    return widths[static_cast<int>(unit)];
}

inline Date localDate(int64_t micros) {
    return DISCONV(postgresEpochSeconds() / 86400 + floorTo(micros, MicrosPerDay) / MicrosPerDay);
}

inline int64_t localMidnight(const Date& date) {
    return date.convert() * MicrosPerDay - postgresEpochSeconds() * MicrosPerSecond;
}

// These helpers work on finite wall-clock microseconds. Session or named
// zone resolution happens before and after this calendar calculation.
inline std::optional<int64_t> boundary(int64_t micros, Unit unit) {
    if (unit < Unit::Week) return floorTo(micros, timeWidth(unit));
    if (unit == Unit::Week) {
        // The timestamp epoch was a Saturday, five days after Monday.
        return floorTo(micros + 5 * MicrosPerDay, timeWidth(unit)) - 5 * MicrosPerDay;
    }
    auto date = localDate(micros);
    if (!date.year) return std::nullopt;
    if (unit >= Unit::Year) date.month = 1;
    if (unit == Unit::Quarter) date.month = (date.month - 1) / 3 * 3 + 1;
    if (unit == Unit::Decade) date.year = date.year / 10 * 10;
    if (unit == Unit::Century) date.year = (date.year - 1) / 100 * 100 + 1;
    if (unit == Unit::Millennium) date.year = (date.year - 1) / 1000 * 1000 + 1;
    if (!date.year) return std::nullopt;
    date.day = 1;
    return localMidnight(date);
}

inline int64_t nextBoundary(int64_t boundaryMicros, Unit unit) {
    if (unit <= Unit::Week) return boundaryMicros + timeWidth(unit);
    constexpr int monthWidths[] = {1, 3, 12, 120, 1200, 12000};
    const auto date = localDate(boundaryMicros);
    const auto months = date.month - 1 + monthWidths[static_cast<int>(unit) - static_cast<int>(Unit::Month)];
    return localMidnight(Date(date.year + months / 12, months % 12 + 1, 1));
}

} // namespace dbms::timestamp_truncation
