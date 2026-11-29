#pragma once

#include "common/SqlTrivia.h"

#include <algorithm>
#include <cctype>
#include <string>
#include <vector>

namespace dbms {

inline bool sqlIdentifierContinuation(unsigned char c) {
    return std::isalnum(c) || c == '_' || c == '$' || c >= 0x80;
}

inline bool sqlEscapeStringAt(const std::string& sql, size_t quote) {
    return sql[quote] == '\'' && quote > 0 &&
           (sql[quote - 1] == 'E' || sql[quote - 1] == 'e') &&
           (quote == 1 || !sqlIdentifierContinuation(static_cast<unsigned char>(sql[quote - 2])));
}

// A continued literal must cross a CR or LF. A line comment is whitespace
// here, but a block comment starts a separate token in PostgreSQL's scanner.
inline size_t nextSqlStringSegment(const std::string& sql, size_t at) {
    bool newline = false;
    while (at < sql.size()) {
        const char c = sql[at];
        if (std::isspace(static_cast<unsigned char>(c))) {
            newline = newline || c == '\r' || c == '\n';
            ++at;
        } else if (c == '-' && at + 1 < sql.size() && sql[at + 1] == '-') {
            at = sql.find_first_of("\r\n", at + 2);
            if (at == std::string::npos) break;
        } else {
            if (newline && c == '\'') return at;
            break;
        }
    }
    return std::string::npos;
}

// Visit each complete quoted segment, retaining its delimiters and original
// byte offsets. The E prefix governs escapes in every subsequent segment.
template<class Visit>
inline size_t visitSqlQuotedToken(const std::string& sql, size_t start, bool escaped, Visit visit) {
    const char quote = sql[start];
    size_t at = start + 1;
    while (at < sql.size()) {
        if (!escaped) {
            at = sql.find(quote, at);
            if (at == std::string::npos) break;
        }
        const char c = sql[at++];
        if (escaped && c == '\\' && at < sql.size()) {
            ++at;
        } else if (c == quote) {
            if (at < sql.size() && sql[at] == quote) {
                ++at;
                continue;
            }
            visit(start, at);
            const auto next = quote == '\'' ? nextSqlStringSegment(sql, at) : std::string::npos;
            if (next == std::string::npos) return at;
            start = next;
            at = start + 1;
        }
    }
    return std::string::npos;
}

inline size_t sqlQuotedTokenEnd(const std::string& sql, size_t start) {
    const auto end = visitSqlQuotedToken(sql, start, sqlEscapeStringAt(sql, start),
                                         [](size_t, size_t) {});
    return end == std::string::npos ? sql.size() : end;
}

// Mark quoted/comment bytes without changing the SQL, datum, or byte offsets.
// This is a lexical boundary adapter, not a replacement for grammar analysis.
inline std::vector<bool> sqlProtectedBytes(const std::string& sql) {
    std::vector<bool> protectedBytes(sql.size(), false);
    for (size_t i = 0; i < sql.size();) {
        const size_t begin = i;
        if (sql.compare(i, 2, "--") == 0 || sql.compare(i, 2, "/*") == 0) {
            const size_t after = skipLeadingSqlTrivia(sql, i);
            i = after == std::string::npos ? sql.size() : after;
        } else if (sql[i] == '\'' || sql[i] == '"') {
            i = sqlQuotedTokenEnd(sql, i);
        } else if (sql[i] == '$' &&
                   (i == 0 || !sqlIdentifierContinuation(static_cast<unsigned char>(sql[i - 1])))) {
            size_t end = i + 1;
            if (end < sql.size() &&
                (std::isalpha(static_cast<unsigned char>(sql[end])) || sql[end] == '_')) {
                while (end < sql.size() &&
                       (std::isalnum(static_cast<unsigned char>(sql[end])) || sql[end] == '_')) ++end;
            }
            if (end >= sql.size() || sql[end] != '$') {
                ++i;
                continue;
            }
            const std::string delimiter = sql.substr(i, end - i + 1);
            const size_t close = sql.find(delimiter, end + 1);
            i = close == std::string::npos ? sql.size() : close + delimiter.size();
        } else {
            ++i;
            continue;
        }
        std::fill(protectedBytes.begin() + begin, protectedBytes.begin() + i, true);
    }
    return protectedBytes;
}

inline size_t findTopLevelSqlKeyword(const std::string& sql, const std::string& keyword) {
    if (keyword.empty()) return std::string::npos;
    const auto protectedBytes = sqlProtectedBytes(sql);
    size_t depth = 0;
    for (size_t i = 0; i < sql.size(); ++i) {
        if (protectedBytes[i]) continue;
        if (sql[i] == '(' || sql[i] == '[') { ++depth; continue; }
        if (sql[i] == ')' || sql[i] == ']') { if (depth) --depth; continue; }
        if (depth || keyword.size() > sql.size() - i) continue;
        if (i && sqlIdentifierContinuation(static_cast<unsigned char>(sql[i - 1]))) continue;
        const size_t after = i + keyword.size();
        if (after < sql.size() && sqlIdentifierContinuation(static_cast<unsigned char>(sql[after]))) continue;
        bool equal = true;
        for (size_t j = 0; j < keyword.size(); ++j) {
            if (protectedBytes[i + j] ||
                std::tolower(static_cast<unsigned char>(sql[i + j])) !=
                std::tolower(static_cast<unsigned char>(keyword[j]))) {
                equal = false;
                break;
            }
        }
        if (equal) return i;
    }
    return std::string::npos;
}

} // namespace dbms
