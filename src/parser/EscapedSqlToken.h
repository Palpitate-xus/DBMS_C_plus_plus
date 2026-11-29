#pragma once

#include <string>

namespace dbms {

// Called at the start of a token. The caller establishes the identifier boundary.
inline bool sqlUnicodeQuoteAt(const std::string& sql, size_t start) {
    return (sql[start] == 'U' || sql[start] == 'u') && start + 2 < sql.size() &&
           sql[start + 1] == '&' && (sql[start + 2] == '\'' || sql[start + 2] == '"');
}

// Read an E or U& token, including continuation lines and an optional UESCAPE.
// Append a standard SQL quoted token and return the first unconsumed byte.
// Malformed input raises DbError with the PostgreSQL SQLSTATE.
size_t readEscapedSqlToken(const std::string& sql, size_t start, std::string& out);

} // namespace dbms
