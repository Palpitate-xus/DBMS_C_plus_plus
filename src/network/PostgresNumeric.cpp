#include "PostgresNumeric.h"

#include "types/numeric.h"

#include <algorithm>
#include <string_view>

namespace dbms {

namespace {

constexpr uint16_t kNumericPositive = 0x0000;
constexpr uint16_t kNumericNegative = 0x4000;
constexpr uint16_t kNumericNaN = 0xC000;
constexpr uint16_t kNumericPositiveInfinity = 0xD000;
constexpr uint16_t kNumericNegativeInfinity = 0xF000;
constexpr uint16_t kWireMaxScale = 0x3FFF;
constexpr size_t kNumericHeaderSize = 8;
constexpr int kDigitsPerGroup = 4;
constexpr int kDecimalPlace[] = {1000, 100, 10, 1};

uint16_t readUInt16(const std::vector<uint8_t>& raw, size_t offset) {
    return static_cast<uint16_t>((static_cast<uint16_t>(raw[offset]) << 8) |
                                 static_cast<uint16_t>(raw[offset + 1]));
}

void writeUInt16(std::vector<uint8_t>& raw, size_t offset, uint16_t value) {
    raw[offset] = static_cast<uint8_t>(value >> 8);
    raw[offset + 1] = static_cast<uint8_t>(value);
}

void writeHeader(std::vector<uint8_t>& raw, uint16_t groups, int weight,
                 uint16_t sign, uint16_t scale) {
    writeUInt16(raw, 0, groups);
    writeUInt16(raw, 2, static_cast<uint16_t>(weight));
    writeUInt16(raw, 4, sign);
    writeUInt16(raw, 6, scale);
}

bool isNumericSign(uint16_t sign) {
    return sign == kNumericPositive || sign == kNumericNegative ||
           sign == kNumericNaN || sign == kNumericPositiveInfinity ||
           sign == kNumericNegativeInfinity;
}

int leadingGroupZeros(int group) {
    if (group >= 1000) return 0;
    if (group >= 100) return 1;
    return group >= 10 ? 2 : 3;
}

} // namespace

bool decodePostgresNumeric(const std::vector<uint8_t>& raw, std::string& text) {
    text.clear();
    if (raw.size() < kNumericHeaderSize) return false;

    const int groupCount = readUInt16(raw, 0);
    const auto weight = static_cast<int16_t>(readUInt16(raw, 2));
    const uint16_t sign = readUInt16(raw, 4);
    const int scale = readUInt16(raw, 6);
    if (!isNumericSign(sign) || scale > kWireMaxScale ||
        raw.size() != kNumericHeaderSize + static_cast<size_t>(groupCount) * 2)
        return false;

    const bool finite = sign == kNumericPositive || sign == kNumericNegative;
    if (finite && scale > Numeric::kMaxPrecision) return false;

    // These are digit offsets measured from the start of the first wire group.
    // A negative point describes fractional zeros preceding any supplied digit.
    const int point = (weight + 1) * kDigitsPerGroup;
    const int end = point + scale;
    int first = -1;
    for (int i = 0; i < groupCount; ++i) {
        const int group = readUInt16(raw, kNumericHeaderSize + i * 2);
        if (group >= 10000) return false;
        if (finite && first < 0 && group != 0) {
            const int digit = i * kDigitsPerGroup + leadingGroupZeros(group);
            if (digit < end) first = digit;
        }
    }

    if (!finite) {
        text = sign == kNumericNaN ? "NaN" :
            sign == kNumericNegativeInfinity ? "-Infinity" : "Infinity";
        return true;
    }

    // The implicit integer zero and leading fractional zeros do not count
    // toward precision. Groups beyond the display scale are truncated.
    if (first >= 0 && end - first > Numeric::kMaxPrecision) return false;
    const bool negative = sign == kNumericNegative && first >= 0;
    const int integerDigits = first < 0 ? 1 : std::max(1, point - first);
    const int fractionalOffset = negative + integerDigits + 1;
    text.assign(negative + integerDigits + (scale == 0 ? 0 : scale + 1), '0');
    if (negative) text[0] = '-';
    if (scale != 0) text[fractionalOffset - 1] = '.';
    if (first < 0) return true;

    // The decimal point always falls between wire groups, so each group
    // maps to a contiguous part of the result.
    const int suppliedEnd = std::min(end, groupCount * kDigitsPerGroup);
    for (int start = first - first % kDigitsPerGroup; start < suppliedEnd;
         start += kDigitsPerGroup) {
        const int group = readUInt16(raw, kNumericHeaderSize + (start / kDigitsPerGroup) * 2);
        const int offset = start < point ? negative + start - first
                                        : fractionalOffset + start - point;
        const int begin = std::max(0, first - start);
        const int limit = std::min(kDigitsPerGroup, suppliedEnd - start);
        const char digits[] = {
            static_cast<char>('0' + group / 1000),
            static_cast<char>('0' + group / 100 % 10),
            static_cast<char>('0' + group / 10 % 10),
            static_cast<char>('0' + group % 10)
        };
        std::copy(digits + begin, digits + limit, text.data() + (offset + begin));
    }
    return true;
}

bool encodePostgresNumeric(const std::string& value, std::vector<uint8_t>& raw) {
    raw.clear();
    // An unconstrained integer result (for example factorial) can be
    // wider than a NUMERIC(p,s) declaration. A signed 16-bit group
    // weight represents at most 32768 integer groups on the wire.
    constexpr size_t maxIntegerDigits = 32768 * kDigitsPerGroup;
    const size_t sign = !value.empty() && value.front() == '-' ? 1 : 0;
    std::string storage;
    std::string_view canonical = value;
    const bool wideInteger = value.size() - sign > Numeric::kMaxPrecision &&
        value.size() - sign <= maxIntegerDigits && value[sign] != '0' &&
        value.find_first_not_of("0123456789", sign) == std::string::npos;
    if (!wideInteger) {
        try {
            storage = Numeric(value).toString();
            canonical = storage;
        } catch (const std::invalid_argument&) {
            return false;
        }
    }

    if (canonical == "NaN" || canonical == "Infinity" || canonical == "-Infinity") {
        const bool nan = canonical == "NaN";
        const uint16_t sign = nan ? kNumericNaN :
            canonical.front() == '-' ? kNumericNegativeInfinity : kNumericPositiveInfinity;
        raw.resize(kNumericHeaderSize);
        // PostgreSQL's special header exposes a scale of 32 for infinities.
        writeHeader(raw, 0, 0, sign, nan ? 0 : 32);
        return true;
    }

    const bool negative = canonical.front() == '-';
    const auto body = std::string_view(canonical).substr(negative);
    const size_t point = body.find('.');
    const auto integer = body.substr(0, point);
    const auto fraction = point == std::string_view::npos ? std::string_view{} : body.substr(point + 1);
    const size_t integerGroups = (integer.size() + kDigitsPerGroup - 1) / kDigitsPerGroup;
    const size_t fractionalGroups = (fraction.size() + kDigitsPerGroup - 1) / kDigitsPerGroup;
    raw.resize(kNumericHeaderSize + (integerGroups + fractionalGroups) * 2);
    int weight = static_cast<int>(integerGroups) - 1;
    size_t writeOffset = kNumericHeaderSize;
    size_t lastNonZero = writeOffset;
    const auto appendGroup = [&](int group) {
        if (writeOffset == kNumericHeaderSize && group == 0) {
            --weight;
            return;
        }
        writeUInt16(raw, writeOffset, static_cast<uint16_t>(group));
        writeOffset += 2;
        if (group != 0) lastNonZero = writeOffset;
    };

    int group = 0;
    int digits = static_cast<int>(integerGroups * kDigitsPerGroup - integer.size());
    for (const auto part : {integer, fraction}) {
        for (const char digit : part) {
            group = group * 10 + digit - '0';
            if (++digits == kDigitsPerGroup) {
                appendGroup(group);
                group = 0;
                digits = 0;
            }
        }
    }
    if (digits != 0) appendGroup(group * kDecimalPlace[digits - 1]);

    raw.resize(lastNonZero);
    const auto count = static_cast<uint16_t>((lastNonZero - kNumericHeaderSize) / 2);
    writeHeader(raw, count, count == 0 ? 0 : weight,
                negative ? kNumericNegative : kNumericPositive, static_cast<uint16_t>(fraction.size()));
    return true;
}

} // namespace dbms
