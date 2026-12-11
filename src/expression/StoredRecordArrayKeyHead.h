#pragma once

#include "commands/TableManage.h"
#include "common/SqlRecordText.h"
#include "expression/CompoundValueOps.h"
#include "types/numeric.h"

#include <charconv>

namespace dbms::record_array_key_head {

// A necessary equality component, not a uniqueness key on its own. The
// bytes do not depend on how the first numeric field was printed. A tie
// still needs the full comparator (remaining fields, shape and bounds).
enum class State : uint8_t { EmptyArray, NullRecord, NullField, Number };
struct Key {
    State state;
    std::string number;

    bool operator==(const Key& rhs) const {
        return state == rhs.state && number == rhs.number;
    }
};

inline bool supported(const DatumType& record) {
    if (record.kind != DatumKind::Record || record.recordFields.empty()) return false;
    // loadStoredRecord only checks the record grammar for these scalar
    // fields. In particular do not skip decoding nested ARRAYs, RECORDs,
    // or object references, which can fail before any field is compared.
    for (const auto& field : record.recordFields) {
        if (field.actualOid != field.codecOid || field.kind != DatumKind::Scalar || field.enumType) return false;
        switch (field.codecOid) {
            case 16: case 20: case 21: case 23: case 25:
            case 1042: case 1043: case 1700: break;
            default: return false;
        }
    }
    const auto oid = record.recordFields.front().codecOid;
    return oid == 1700 || oid == 20 || oid == 21 || oid == 23;
}

inline std::optional<Key> number(std::string_view text, uint32_t oid) {
    if (oid == 1700) {
        // Ordinary short decimals cannot exceed the numeric precision or
        // scale limits. Normalize them without a decimal-digit allocation.
        if (!text.empty() && text.size() <= 32) {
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
                return Key{State::Number, std::move(canonical)};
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
            return Key{State::Number, std::move(canonical)};
        } catch (const std::invalid_argument&) {
            return {}; // The real comparator owns the error/fallback policy.
        }
    }
    int64_t result = 0;
    const auto last = text.data() + text.size();
    const auto parsed = std::from_chars(text.data(), last, result);
    if (parsed.ptr != last || parsed.ec != std::errc{}) return {};
    return Key{State::Number, std::to_string(result)};
}

inline std::optional<Key> fromDecoded(const ExprValue& value, const DatumType& record) {
    if (value.isNull || !value.collation.empty() || !supported(record)) return {};
    const auto* items = compound_value_detail::owningElements(value);
    if (!items) return {};
    if (items->empty()) return Key{State::EmptyArray, {}};
    const auto& first = items->front();
    if (first.isNull) return Key{State::NullRecord, {}};
    if (!first.recordFields || first.recordFields->size() != record.recordFields.size()) return {};
    const auto& field = first.recordFields->front();
    if (field.isNull) return Key{State::NullField, {}};
    return number(field.value, record.recordFields.front().codecOid);
}

inline std::optional<Key> fromStorage(const std::string& value, const DatumType& record) {
    // The owner has validated the declaration with supported(). Parse the
    // entire array and all record delimiters before trusting a difference.
    // Avoid creating compound datums and copies of fields not compared.
    const auto array = sql_array_text::parseFlat(value);
    std::optional<Key> head = Key{State::EmptyArray, {}};
    for (size_t i = 0; i < array.elements.size(); ++i) {
        if ((i & 127U) == 0) checkForQueryInterrupt();
        const auto& item = array.elements[i];
        if (item.isNull()) {
            if (i == 0) head = Key{State::NullRecord, {}};
            continue;
        }
        // A span already reflects SQL array quoting. Decode only when
        // escapes require it. Keep owned bytes alive through the scan.
        const auto decoded = item.escaped ? item.decode() : std::nullopt;
        auto text = decoded ? std::string_view(*decoded) : item.bytes;
        if (!text.empty() && text.back() == sql_record_text::escapedStorageTag) text.remove_suffix(1);
        if (!sql_record_text::scan(text, record.recordFields.size(),
                [&](size_t ordinal, std::optional<std::string> field) {
                    if (i || ordinal) return;
                    head = field ? number(*field, record.recordFields.front().codecOid)
                                 : std::optional<Key>{Key{State::NullField, {}}};
                })) return {};
    }
    return head;
}

} // namespace dbms::record_array_key_head
