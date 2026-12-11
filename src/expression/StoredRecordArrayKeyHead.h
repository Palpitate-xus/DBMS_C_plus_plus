#pragma once

#include "commands/TableManage.h"
#include "common/SqlRecordText.h"
#include "expression/CompoundValueOps.h"
#include "common/CanonicalIndexNumber.h"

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
    if (auto canonical = canonicalIndexNumber(text, oid)) return Key{State::Number, std::move(*canonical)};
    return {};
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
