#pragma once

#include "access/BPTreeFormat.h"
#include "common/BooleanCodec.h"
#include "common/CanonicalIndexNumber.h"
#include "common/SqlArrayText.h"
#include "common/SqlRecordText.h"
#include "common/sha256.h"

namespace dbms::record_array_index_key {

// These codes belong to the persistent index format. Do not renumber or
// change the equality spelling of an existing code in place.
enum class Field : uint8_t { Integer = 1, Numeric = 2, Boolean = 3, Text = 4, BlankPadded = 5 };
using Spec = std::vector<uint8_t>;
inline constexpr size_t maxFields = 1600;

inline bool valid(const Spec& spec) {
    return !spec.empty() && spec.size() <= maxFields &&
        std::all_of(spec.begin(), spec.end(), [](uint8_t field) {
            return field >= static_cast<uint8_t>(Field::Integer) &&
                   field <= static_cast<uint8_t>(Field::BlankPadded);
        });
}

inline std::string undecodable() {
    return std::string(bptree_format::kKeySize, '\0');
}

// A compact candidate key, never an equality proof. The zero bucket
// contains all values without a provable encoding, not just malformed
// numbers. A complete probe must inspect it as well.
inline std::optional<std::string> encode(const Spec& spec, const std::string& value) {
    sql_array_text::FlatArray array;
    try {
        array = sql_array_text::parseFlat(value);
    } catch (const DbError& error) {
        if (error.sqlState() == "22P02" || error.sqlState() == "2202E" ||
            error.sqlState() == "54000") return {};
        throw;
    }
    SHA256 hash;
    const auto push32 = [&](uint32_t n) {
        char encoded[4];
        for (size_t i = 0; i < sizeof(encoded); ++i) {
            encoded[i] = static_cast<char>(n & 0xff);
            n >>= 8;
        }
        hash.append(encoded, sizeof(encoded));
    };
    const auto put = [&](std::string_view bytes) {
        push32(static_cast<uint32_t>(bytes.size()));
        hash.append(bytes.data(), bytes.size());
    };
    const auto tag = [&](bool present) {
        const char byte = present ? 1 : 0;
        hash.append(&byte, 1);
    };
    push32(static_cast<uint32_t>(array.dimensions.size()));
    for (const auto& dim : array.dimensions) {
        push32(static_cast<uint32_t>(dim.length));
        push32(static_cast<uint32_t>(dim.lower));
    }
    for (const auto& item : array.elements) {
        tag(!item.isNull());
        if (item.isNull()) continue;
        const auto decoded = item.escaped ? item.decode() : std::nullopt;
        auto input = decoded ? std::string_view(*decoded) : item.bytes;
        if (!input.empty() && input.back() == sql_record_text::escapedStorageTag)
            input.remove_suffix(1);
        bool complete = true;
        if (!sql_record_text::scan(input, spec.size(),
            [&](size_t pos, std::optional<std::string> value) {
                if (!complete) return;
                tag(value.has_value());
                if (!value) return;
                switch (static_cast<Field>(spec[pos])) {
                    case Field::Numeric:
                    case Field::Integer: {
                        const auto canonical = canonicalIndexNumber(*value,
                            spec[pos] == static_cast<uint8_t>(Field::Numeric) ? 1700 : 20);
                        if (!canonical) complete = false;
                        else put(*canonical);
                        break;
                    }
                    case Field::Boolean: {
                        const auto boolean = parsePostgresBoolean(std::move(*value));
                        if (!boolean) complete = false;
                        else tag(*boolean);
                        break;
                    }
                    case Field::BlankPadded:
                        while (!value->empty() && value->back() == ' ') value->pop_back();
                        [[fallthrough]];
                    case Field::Text:
                        put(*value);
                        break;
                }
            }) || !complete) return {};
    }
    const auto digest = hash.finishBytes();
    std::string key(1, '\x01');
    key.append(reinterpret_cast<const char*>(digest.data()), bptree_format::kKeySize - 1);
    return key;
}

} // namespace dbms::record_array_index_key
