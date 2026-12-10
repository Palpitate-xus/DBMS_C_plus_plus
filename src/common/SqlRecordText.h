#pragma once

#include <cctype>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace dbms::sql_record_text {

using Fields = std::vector<std::optional<std::string>>;

inline bool whitespace(char ch) {
    return std::isspace(static_cast<unsigned char>(ch));
}

// Visit fields in input order. A SQL converter can report a field's input
// error before syntax later in the record is inspected. Physical readers
// below simply collect the bytes without performing SQL conversions.
template<class FieldVisitor>
bool scan(std::string_view text, size_t width, FieldVisitor&& fieldVisitor, bool legacyBackslashes = false) {
    size_t pos = 0;
    while (pos < text.size() && whitespace(text[pos])) ++pos;
    if (pos == text.size() || text[pos++] != '(') return false;
    for (size_t i = 0; i < width; ++i) {
        if (pos == text.size()) return false;
        if (text[pos] == ',' || text[pos] == ')') fieldVisitor(i, std::nullopt);
        else {
            std::string field;
            bool quoted = false;
            while (pos < text.size()) {
                const char ch = text[pos];
                if (!quoted && (ch == ',' || ch == ')')) break;
                ++pos;
                if (ch == '\\' && !legacyBackslashes) {
                    if (pos == text.size()) return false;
                    field += text[pos++];
                } else if (ch == '"') {
                    if (quoted && pos < text.size() && text[pos] == '"') {
                        field += '"'; ++pos;
                    } else quoted = !quoted;
                } else field += ch;
            }
            if (quoted || pos == text.size()) return false;
            fieldVisitor(i, std::move(field));
        }
        if (i + 1 < width && (pos == text.size() || text[pos++] != ',')) return false;
    }
    if (pos == text.size() || text[pos++] != ')') return false;
    while (pos < text.size() && whitespace(text[pos])) ++pos;
    return pos == text.size();
}

inline std::optional<Fields> parse(std::string_view text, size_t width, bool legacyBackslashes = false) {
    Fields fields;
    fields.reserve(width);
    if (!scan(text, width, [&](size_t, std::optional<std::string> field) {
            fields.push_back(std::move(field));
        }, legacyBackslashes)) return {};
    return fields;
}

inline void appendField(std::string& out, std::string_view field) {
    bool quote = field.empty();
    for (const char ch : field)
        if (ch == ',' || ch == '(' || ch == ')' || ch == '"' || ch == '\\' || whitespace(ch)) {
            quote = true; break;
        }
    if (!quote) { out += field; return; }
    out += '"';
    for (const char ch : field) {
        if (ch == '"' || ch == '\\') out += ch;
        out += ch;
    }
    out += '"';
}

inline std::string render(const Fields& fields) {
    std::string result = "(";
    for (size_t i = 0; i < fields.size(); ++i) {
        if (i) result += ',';
        if (fields[i]) appendField(result, *fields[i]);
    }
    result += ')';
    return result;
}

// Old heap records emitted backslashes literally within quoted fields. A
// trailing tab, outside the SQL record, distinguishes a new payload with
// proper doubled escaping without changing the heap page or tuple format.
inline constexpr char escapedStorageTag = '\t';

} // namespace dbms::sql_record_text
