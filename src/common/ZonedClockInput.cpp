#include "common/ZonedClockInput.h"
#include "common/TimeZoneRules.h"
#include "common/DbError.h"
#include "utils/Session.h"

#include <charconv>
#include <ctime>

namespace dbms::temporal_storage_detail {
namespace {

bool letter(char ch) {
    return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z');
}

bool equalsFolded(std::string_view token, std::string_view upper) {
    if (token.size() != upper.size()) return false;
    for (size_t i = 0; i < upper.size(); ++i) {
        const auto ch = token[i];
        if ((ch >= 'a' && ch <= 'z' ? ch - 'a' + 'A' : ch) != upper[i]) return false;
    }
    return true;
}

// Abbreviations denote fixed displacements, even when a date is present.
// Do not interpret them as regions with ICU's seasonal rules.
std::optional<int> abbreviationEast(std::string_view token) {
    static constexpr struct { std::string_view name; int minutes; } offsets[] = {
        {"UTC",0}, {"GMT",0}, {"ZULU",0},
        {"AST",-240}, {"ADT",-180}, {"NST",-210}, {"NDT",-150},
        {"EST",-300}, {"EDT",-240}, {"CST",-360}, {"CDT",-300},
        {"MST",-420}, {"MDT",-360}, {"PST",-480}, {"PDT",-420},
        {"AKST",-540}, {"AKDT",-480}, {"HST",-600},
        {"WET",0}, {"CET",60}, {"CEST",120}, {"EET",120}, {"EEST",180},
        {"BST",60}, {"IST",120}, {"HKT",480}, {"JST",540}, {"KST",540},
        {"ACST",570}, {"ACDT",630}, {"AEST",600}, {"AEDT",660},
        {"NZST",720}, {"NZDT",780}
    };
    if (token.size() < 3 || token.size() > 4) return {};
    for (const auto& item : offsets)
        if (equalsFolded(token, item.name)) return item.minutes * 60;
    return {};
}

// POSIX fixed zones are written as a name and a count of hours west.
// Unlike a bare ISO suffix, digits without a colon are all hours.
std::optional<int> posixEast(std::string_view name) {
    size_t end = 0;
    while (end < name.size() && letter(name[end])) ++end;
    if (!end || end == name.size()) return {};
    name.remove_prefix(end);
    const int sign = name.front() == '-' ? 1 : -1;
    if (name.front() == '+' || name.front() == '-') name.remove_prefix(1);
    int value = 0;
    constexpr unsigned limits[] = {167, 59, 60};
    constexpr int units[] = {3600, 60, 1};
    for (size_t i = 0; i < 3; ++i) {
        const size_t colon = name.find(':');
        const auto component = name.substr(0, colon);
        if (component.empty()) return {};
        unsigned field;
        const auto last = component.data() + component.size();
        const auto parsed = std::from_chars(component.data(), last, field);
        if (parsed.ec != std::errc{} || parsed.ptr != last || field > limits[i])
            return {};
        value += static_cast<int>(field) * units[i];
        if (colon == std::string_view::npos) return sign * value;
        name.remove_prefix(colon + 1);
    }
    return {};
}

// Find today's date in the session's zone before applying the input clock.
// A UTC date would select the wrong rules near midnight on a transition day.
int64_t sessionMidnight(const std::string& zone, int fallback) {
    static const int64_t epoch = Date(1970, 1, 1).convert() * 86400;
    const int64_t now = epoch + std::time(nullptr);
    const int64_t local = now + ianaCalendarOffsetSeconds(zone, now, false).value_or(fallback);
    return local - local % 86400;
}

} // namespace

std::optional<ZonedClock> parseZonedClockInput(std::string_view text, const Session* session,
                                              const char** sqlState) {
    const auto fail = [sqlState](const char* state) -> std::optional<ZonedClock> {
        if (sqlState) *sqlState = state;
        return {};
    };
    text = trimZonedClockInput(text);
    if (text.empty()) return fail("22007");
    std::optional<int64_t> midnight;
    if (text.size() > 10 && text[4] == '-' && text[7] == '-' &&
        (text[10] == ' ' || text[10] == '\t')) {
        int year, month, day;
        if (!parseTemporalUnsigned(text.substr(0,4), 4, year) ||
            !parseTemporalUnsigned(text.substr(5,2), 2, month) ||
            !parseTemporalUnsigned(text.substr(8,2), 2, day)) return fail("22007");
        const Date date(year, month, day);
        if (!date.year) return fail("22008");
        midnight = date.convert() * 86400;
        text = trimZonedClockInput(text.substr(11));
        if (text.empty()) return fail("22007");
    }

    // Numeric offsets and UTC aliases are also the common stored forms.
    const char* state = "22007";
    if (auto clock = parseZonedClock(text, &state)) return clock;
    const auto pos = text.find_first_not_of("0123456789:.");
    auto name = pos == std::string_view::npos ? std::string_view{} :
        trimZonedClockInput(text.substr(pos));
    if (pos == 0 && !letter(text.front())) return fail(state);

    // Compound alphabetic fields are possible zone names even when the
    // clock itself is missing. PostgreSQL diagnoses an unknown zone first.
    const auto zoneToken = [](std::string_view word) {
        return word.find_first_of("-/+.0123456789") != std::string_view::npos;
    };
    if (pos == 0) {
        const auto word = name.substr(0, name.find_first_of(" \t\r\n"));
        if (zoneToken(word) && !posixEast(word) && !resolveIanaTimezoneName(std::string(word)))
            return fail("22023");
        return fail("22007");
    }

    auto wall = std::string(text.substr(0, pos));
    const auto marker = [](std::string_view token) {
        return equalsFolded(token, "AM") || equalsFolded(token, "PM");
    };
    const auto firstWord = name.substr(0, name.find_first_of(" \t\r\n"));
    const auto lastSpace = name.find_last_of(" \t\r\n");
    std::string_view meridian;
    if (marker(firstWord)) {
        meridian = firstWord;
        name = trimZonedClockInput(name.substr(firstWord.size()));
    } else if (lastSpace != std::string_view::npos && marker(name.substr(lastSpace + 1))) {
        meridian = name.substr(lastSpace + 1);
        name = trimZonedClockInput(name.substr(0, lastSpace));
    }
    if (!meridian.empty()) {
        const bool pm = equalsFolded(meridian, "PM");
        const auto colon = wall.find(':');
        int hour;
        if (colon == std::string::npos || !parseTemporalUnsigned(wall.substr(0, colon), 2, hour))
            return fail("22007");
        if (hour > 12) return fail("22008");
        wall.replace(0, colon, std::to_string(hour % 12 + (pm ? 12 : 0)));
        if (!name.empty() && (name.front() == '+' || name.front() == '-'))
            return parseZonedClock(wall.append(name), sqlState);
    }
    if (!name.empty() && !letter(name.front())) return fail(state);
    wall.push_back('Z');
    auto clock = parseZonedClock(wall, &state);
    if (!clock) return fail(state);

    int east = 0;
    if (name.empty()) {
        if (!session) return clock;
        east = session->timezoneOffsetMinutes * 60;
        if (!fixedCalendarZone(session->timeZone)) {
            const int64_t start = midnight ? *midnight : sessionMidnight(session->timeZone, east);
            east = localCalendarOffsetSeconds(session->timeZone, east,
                                              start + clock->localMicros / MicrosPerSecond);
        }
    } else if (const auto fixed = abbreviationEast(name)) {
        east = *fixed;
    } else if (const auto posix = posixEast(name)) {
        east = *posix;
    } else {
        if (!zoneToken(name) || name.find_first_of(" \t\r\n") != std::string_view::npos)
            return fail("22007");
        const std::string zone(name);
        const auto offset = ianaCalendarOffsetSeconds(zone,
            midnight.value_or(postgresEpochSeconds()) + clock->localMicros / MicrosPerSecond, true);
        if (!offset) return fail("22023");
        if (!midnight) {
#ifdef HAS_ICU
            const auto* rules = dynamic_cast<const icu::BasicTimeZone*>(timezone_rule_detail::cached(zone));
            UErrorCode status = U_ZERO_ERROR;
            if (!rules || rules->countTransitionRules(status) != 0 || U_FAILURE(status)) return fail("22007");
#else
            return fail("22007");
#endif
        }
        east = *offset;
    }
    if (east <= -ZonedClockOffsetLimit || east >= ZonedClockOffsetLimit) return fail("22009");
    clock->secondsWest = -east;
    return clock;
}

std::string zonedClockComparisonInput(const std::string& text, const Session* session) {
    const char* state = nullptr;
    const auto clock = parseZonedClockInput(text, session, &state);
    if (!clock)
        throw DbError(state, "invalid input syntax for type time with time zone: \"" + text + "\"");
    return formatZonedClock(*clock);
}

} // namespace dbms::temporal_storage_detail
