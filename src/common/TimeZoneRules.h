#pragma once

#include "DateType.h"

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#ifdef HAS_ICU
#include <unicode/basictz.h>
#include <unicode/strenum.h>
#include <unicode/timezone.h>
#include <unicode/tzrule.h>
#include <unicode/tztrans.h>
#include <unicode/unistr.h>
#endif

namespace dbms {

// PostgreSQL accepts timezone IDs case-insensitively but preserves the
// database's spelling (including aliases such as US/Eastern) in SHOW.
inline std::optional<std::string> resolveIanaTimezoneName(
    const std::string& zone) {
#ifdef HAS_ICU
    if (zone.empty()) return std::nullopt;
    const icu::UnicodeString id = icu::UnicodeString::fromUTF8(zone);
    icu::UnicodeString canonical;
    UBool systemZone = false;
    UErrorCode status = U_ZERO_ERROR;
    icu::TimeZone::getCanonicalID(id, canonical, systemZone, status);
    if (U_SUCCESS(status) && systemZone) return zone;

    status = U_ZERO_ERROR;
    std::unique_ptr<icu::StringEnumeration> names(
        icu::TimeZone::createEnumeration(status));
    if (U_FAILURE(status) || !names) return std::nullopt;
    while (const icu::UnicodeString* candidate = names->snext(status)) {
        if (id.caseCompare(*candidate, 0) != 0) continue;
        canonical.remove();
        systemZone = false;
        UErrorCode candidateStatus = U_ZERO_ERROR;
        icu::TimeZone::getCanonicalID(
            *candidate, canonical, systemZone, candidateStatus);
        if (U_SUCCESS(candidateStatus) && systemZone) {
            std::string spelling;
            candidate->toUTF8String(spelling);
            return spelling;
        }
    }
    return std::nullopt;
#else
    (void)zone;
    return std::nullopt;
#endif
}

#ifdef HAS_ICU
namespace timezone_rule_detail {
inline const icu::TimeZone* cached(const std::string& zone) {
    if (zone.empty()) return nullptr;
    // A session repeats the same zone for many rows. Cache one ICU rule object
    // per thread instead of enumerating IDs and allocating it for every cell.
    thread_local std::string cachedZone;
    thread_local std::unique_ptr<icu::TimeZone> cachedRules;
    if (cachedZone != zone) {
        cachedZone = zone;
        cachedRules.reset();
        if (const auto resolved = resolveIanaTimezoneName(zone)) {
            cachedRules.reset(icu::TimeZone::createTimeZone(
                icu::UnicodeString::fromUTF8(*resolved)));
        }
    }
    return cachedRules.get();
}

// DateType timestamps count seconds from the civil year-one epoch; ICU UDate
// counts milliseconds from 1970-01-01. Keep this conversion in one place.
inline UDate milliseconds(int64_t timestampSeconds) {
    static const auto unixEpoch = Date(1970, 1, 1).convert() * 86400LL;
    return (static_cast<UDate>(timestampSeconds) - unixEpoch) * 1000.0;
}
} // namespace timezone_rule_detail
#endif

inline std::optional<int> ianaTimezoneOffsetMinutes(
    const std::string& zone, int64_t timestampSeconds, bool localTime = false) {
#ifdef HAS_ICU
    if (isInfiniteTimestamp(timestampSeconds)) return std::nullopt;
    const auto* rules = timezone_rule_detail::cached(zone);
    if (!rules) return std::nullopt;
    int32_t rawOffset = 0, dstOffset = 0;
    UErrorCode status = U_ZERO_ERROR;
    rules->getOffset(timezone_rule_detail::milliseconds(timestampSeconds), localTime, rawOffset, dstOffset, status);
    if (U_FAILURE(status)) return std::nullopt;
    // The storage/output format currently has minute precision. Historical
    // second-resolution zone offsets remain a separate TYPE-06 limitation.
    return (rawOffset + dstOffset) / 60000;
#else
    (void)zone;
    (void)timestampSeconds;
    (void)localTime;
    return std::nullopt;
#endif
}

// The calendar window's local time can fall inside an offset transition.
// PostgreSQL uses the old offset in a gap and the new offset in an overlap,
// even if both offsets are standard time. Preserve historical seconds here.
inline std::optional<int> ianaCalendarOffsetSeconds(
    const std::string& zone, int64_t timestampSeconds, bool localClock) {
#ifdef HAS_ICU
    if (isInfiniteTimestamp(timestampSeconds)) return std::nullopt;
    const auto* rules = timezone_rule_detail::cached(zone);
    if (!rules) return std::nullopt;
    const auto millis = timezone_rule_detail::milliseconds(timestampSeconds);
    int32_t raw = 0, dst = 0;
    UErrorCode status = U_ZERO_ERROR;
    if (const auto* basic = localClock ? dynamic_cast<const icu::BasicTimeZone*>(rules) : nullptr) {
#if U_ICU_VERSION_MAJOR_NUM >= 69
        basic->getOffsetFromLocal(millis, UCAL_TZ_LOCAL_FORMER, UCAL_TZ_LOCAL_LATTER, raw, dst, status);
        if (U_FAILURE(status)) return std::nullopt;
        return (raw + dst) / 1000;
#else
        constexpr UDate day = 86400000;
        icu::TimeZoneTransition transition;
        for (UDate cursor = millis - day;
             basic->getNextTransition(cursor, false, transition) && transition.getTime() <= millis + day;
             cursor = transition.getTime()) {
            const auto* from = transition.getFrom();
            const auto* to = transition.getTo();
            const int before = from->getRawOffset() + from->getDSTSavings();
            const int after = to->getRawOffset() + to->getDSTSavings();
            const auto left = transition.getTime() + before, right = transition.getTime() + after;
            if (millis >= std::min(left, right) && millis < std::max(left, right))
                return (before < after ? before : after) / 1000;
        }
#endif
    }
    rules->getOffset(millis, localClock, raw, dst, status);
    if (U_FAILURE(status)) return std::nullopt;
    return (raw + dst) / 1000;
#else
    (void)zone;
    (void)timestampSeconds;
    (void)localClock;
    return std::nullopt;
#endif
}

inline bool fixedCalendarZone(const std::string& zone) {
    return zone.empty() || zone == "UTC" || zone == "GMT" ||
        zone.front() == '<' || zone.front() == '+' || zone.front() == '-';
}

inline int localCalendarOffsetSeconds(const std::string& zone, int32_t fallback, int64_t seconds) {
    if (fixedCalendarZone(zone)) return fallback;
    return ianaCalendarOffsetSeconds(zone, seconds, true).value_or(fallback);
}

// Bound all local keys that can compare equal to one absolute instant.
// Around a forward jump the mapping is not monotone: one instant can
// correspond to both a skipped wall clock and an actual wall clock.
inline std::optional<std::pair<int, int>> calendarComparisonOffsets(
        const std::string& zone, int32_t fallback, int64_t utcSeconds) {
    if (fixedCalendarZone(zone)) return std::make_pair(fallback, fallback);
#ifdef HAS_ICU
    const auto* rules = dynamic_cast<const icu::BasicTimeZone*>(timezone_rule_detail::cached(zone));
    if (!rules) return {};
    UErrorCode status = U_ZERO_ERROR;
    int32_t count = rules->countTransitionRules(status);
    if (U_FAILURE(status) || count < 0) return {};
    std::vector<const icu::TimeZoneRule*> changes(count);
    const icu::InitialTimeZoneRule* initial = nullptr;
    rules->getTimeZoneRules(initial, changes.data(), count, status);
    if (U_FAILURE(status) || !initial) return {};
    int minimum = fallback, maximum = fallback;
    const auto includeOffset = [&](const icu::TimeZoneRule& rule) {
        const int offset = (int64_t{rule.getRawOffset()} + rule.getDSTSavings()) / 1000;
        minimum = std::min(minimum, offset);
        maximum = std::max(maximum, offset);
    };
    includeOffset(*initial);
    for (int32_t i = 0; i < count; ++i) includeOffset(*changes[i]);
    if (minimum == maximum) return std::make_pair(minimum, maximum);
    const auto instant = timezone_rule_detail::milliseconds(utcSeconds);
    // A candidate uses an offset between minimum and maximum. Every possible
    // interpretation of such a candidate lies within this window in UTC.
    const auto margin = (maximum - minimum + 1LL) * 1000.0;
    icu::TimeZoneTransition change;
    if (!rules->getNextTransition(instant - margin, true, change) || change.getTime() > instant + margin) {
        if (const auto offset = ianaCalendarOffsetSeconds(zone, utcSeconds, false))
            return std::make_pair(*offset, *offset);
    }
    return std::make_pair(minimum, maximum);
#else
    (void)utcSeconds;
    return {};
#endif
}

} // namespace dbms
