#pragma once

#include "expression/TimestampTruncation.h"
#include "interfaces/table_schema.h"

#include <string_view>

namespace dbms::timestamp_truncation {

// The secondary-index owner uses this identity in both a metadata line and
// a filename. Escape delimiters and path separators before persisting it.
struct IndexExpression {
    std::string field;
    std::string column;
    std::optional<std::string> zone;
    std::string indexName;

    static constexpr std::string_view prefix = "DATE_TRUNC_V1(";

    static bool unescaped(unsigned char ch) {
        return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
               (ch >= '0' && ch <= '9') || ch == '_' || ch == '-';
    }

    static std::string escape(std::string_view value) {
        constexpr char hex[] = "0123456789abcdef";
        std::string result;
        for (unsigned char ch : value) {
            if (unescaped(ch)) result.push_back(ch);
            else {
                result.push_back('%');
                result.push_back(hex[ch >> 4]);
                result.push_back(hex[ch & 15]);
            }
        }
        return result;
    }

    static std::optional<std::string> unescape(std::string_view value) {
        const auto nibble = [](unsigned char ch) -> int {
            if (ch >= '0' && ch <= '9') return ch - '0';
            if (ch >= 'a' && ch <= 'f') return ch - 'a' + 10;
            return -1;
        };
        std::string result;
        for (size_t pos = 0; pos < value.size(); ++pos) {
            const unsigned char ch = value[pos];
            if (unescaped(ch)) {
                result.push_back(ch);
                continue;
            }
            if (ch != '%' || value.size() - pos < 3) return {};
            const auto hi = nibble(value[pos + 1]);
            const auto lo = nibble(value[pos + 2]);
            if (hi < 0 || lo < 0 || (hi == 0 && lo == 0)) return {};
            result.push_back(static_cast<char>(hi * 16 + lo));
            pos += 2;
        }
        return result;
    }

    std::string key() const {
        return std::string(prefix) + escape(field) + ',' + escape(column) + ',' +
               (zone ? escape(*zone) : std::string{}) + ',' + escape(indexName) + ')';
    }

    static std::optional<IndexExpression> read(std::string_view key) {
        if (key.substr(0, prefix.size()) != prefix || key.back() != ')') return {};
        key.remove_prefix(prefix.size());
        key.remove_suffix(1);
        std::string parts[4];
        for (size_t part = 0; part < 4; ++part) {
            const auto end = key.find(',');
            if ((part == 3) != (end == std::string_view::npos)) return {};
            const auto decoded = unescape(key.substr(0, end));
            if (!decoded) return {};
            parts[part] = *decoded;
            if (end != std::string_view::npos) key.remove_prefix(end + 1);
        }
        if (parts[0].empty() || parts[1].empty() || parts[3].empty()) return {};
        const auto unit = findUnit(normalizeField(parts[0]));
        if (!unit || *unit == Unit::Unsupported) return {};
        return IndexExpression{std::move(parts[0]), std::move(parts[1]),
            parts[2].empty() ? std::nullopt : std::optional<std::string>(std::move(parts[2])),
            std::move(parts[3])};
    }

    bool matches(const Column& source) const {
        return source.dataName == column && !source.isArray && !source.isVariableLength &&
            source.generatedKind != 'v' && source.domainName.empty() &&
            source.storageCodec == Column::StorageCodec::TemporalMicros &&
            source.dsize == sizeof(int64_t) &&
            (zone ? source.dataType == "timestamptz"
                  : source.dataType == "timestamp" || source.dataType == "datetime");
    }
};

} // namespace dbms::timestamp_truncation
