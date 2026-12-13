#pragma once

#include "common/TimeZoneRules.h"
#include "utils/Session.h"

#include <cctype>
#include <string>

namespace dbms {

inline std::string renderSessionTimestamptzText(
    const std::string& value, const Session& session) {
    if (value == "infinity" || value == "-infinity") return value;
    const size_t timeStart = value.find(' ');
    if (timeStart == std::string::npos) return value;
    std::string whole = value, fraction;
    const size_t dot = whole.find('.', timeStart + 1);
    if (dot != std::string::npos) {
        size_t end = dot + 1;
        while (end < whole.size() &&
               std::isdigit(static_cast<unsigned char>(whole[end]))) ++end;
        if (end == dot + 1) return value;
        fraction = whole.substr(dot, end - dot);
        whole.erase(dot, end - dot);
        while (!fraction.empty() && fraction.back() == '0') fraction.pop_back();
        if (fraction == ".") fraction.clear();
    }
    // A zone-less internal TIMESTAMPTZ row image denotes UTC, not the
    // session's local input timezone. Explicit offsets remain authoritative.
    const int64_t utcSeconds = parseTimestampToSeconds(whole);
    if (utcSeconds == 0 || isInfiniteTimestamp(utcSeconds)) return value;
    int offset = session.timezoneOffsetMinutes;
    if (const auto named = dbms::ianaTimezoneOffsetMinutes(session.timeZone, utcSeconds))
        offset = *named;
    std::string rendered = formatTimestampWithTz(utcSeconds, offset);
    // Do not turn a binary-compatible boundary datum into an unsupported
    // civil date merely because presentation crosses the formatter's range.
    if (rendered.empty() || parseTimestampToSeconds(rendered) != utcSeconds)
        return value;
    if (!fraction.empty()) {
        const size_t renderedTime = rendered.find(' ');
        const size_t sign = renderedTime == std::string::npos
            ? std::string::npos : rendered.find_first_of("+-", renderedTime + 1);
        if (sign == std::string::npos) return value;
        rendered.insert(sign, fraction);
    }
    return rendered;
}

} // namespace dbms
