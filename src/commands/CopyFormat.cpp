#include "commands/CopyFormat.h"
#include "commands/CopyBinary.h"
#include "commands/CopyNetwork.h"
#include "commands/StoredRowNull.h"
#include "commands/ViewWriteShape.h"
#include "executor/IntegerPredicate.h"
#include "utils/permissions.h"
#include "catalog/systables.h"
#include "common/BooleanCodec.h"
#include "common/UniqueViolation.h"
#include "common/GeometryValue.h"
#include "common/SessionTimestamp.h"
#include "expression/prepared_query_execution.h"
#include "expression/LocalExpressionSyntax.h"
#include "common/IntegerTextCodec.h"
#include "common/SqlSyntax.h"
#include "common/SqlTrivia.h"
#include "expression/StoredRegtypeValue.h"
#include "parser/parser.h"
#include "utils/Session.h"

#include <cstring>

namespace dbms {
namespace {

std::string lowerAscii(std::string value) {
    std::transform(value.begin(), value.end(), value.begin(), [](unsigned char ch) {
        return static_cast<char>(std::tolower(ch));
    });
    return value;
}

struct CopyToken {
    enum class Kind {
        End,
        Word,
        String,
        LeftParen,
        RightParen,
        Comma,
        Dot,
        Equal,
        Sign,
        Star,
        Semicolon,
        Invalid,
    } kind = Kind::End;
    std::string text;
    bool quoted = false;
};

class CopySqlScanner {
public:
    explicit CopySqlScanner(const std::string& sql) : sql_(sql) {}

    CopyToken next() {
        if (held_) {
            CopyToken token = std::move(*held_);
            held_.reset();
            return token;
        }
        if (!skipSpaceAndComments()) {
            return {CopyToken::Kind::Invalid,
                    "unterminated comment in COPY statement", false};
        }
        if (offset_ == sql_.size()) return {};
        const char ch = sql_[offset_++];
        switch (ch) {
            case '(': return {CopyToken::Kind::LeftParen, "(", false};
            case ')': return {CopyToken::Kind::RightParen, ")", false};
            case ',': return {CopyToken::Kind::Comma, ",", false};
            case '.': return {CopyToken::Kind::Dot, ".", false};
            case '=': return {CopyToken::Kind::Equal, "=", false};
            case '+': case '-': return {CopyToken::Kind::Sign, std::string(1, ch), false};
            case '*': return {CopyToken::Kind::Star, "*", false};
            case ';': return {CopyToken::Kind::Semicolon, ";", false};
            case '"': return quotedToken('"', CopyToken::Kind::Word);
            case '\'': return quotedToken('\'', CopyToken::Kind::String);
            default: break;
        }
        if ((ch == 'E' || ch == 'e') && offset_ < sql_.size() && sql_[offset_] == '\'') {
            const size_t begin = offset_ - 1;
            ++offset_;
            const auto literal = quotedToken('\'', CopyToken::Kind::String, true);
            if (literal.kind == CopyToken::Kind::Invalid) return literal;
            const auto tokens = SQLParser::tokenize(sql_.substr(begin, offset_ - begin));
            if (tokens.size() == 1 && !tokens[0].empty() && tokens[0].front() == '\'') {
                CopySqlScanner normalized(tokens[0]);
                return normalized.next();
            }
            return {CopyToken::Kind::Invalid, "invalid COPY escape string", false};
        }
        if (std::isalnum(static_cast<unsigned char>(ch)) || ch == '_' ||
            ch == '$') {
            const size_t begin = offset_ - 1;
            while (offset_ < sql_.size()) {
                const unsigned char current =
                    static_cast<unsigned char>(sql_[offset_]);
                if (!std::isalnum(current) && current != '_' &&
                    current != '$') {
                    break;
                }
                ++offset_;
            }
            std::string text = sql_.substr(begin, offset_ - begin);
            std::transform(text.begin(), text.end(), text.begin(),
                           [](unsigned char value) {
                               return static_cast<char>(std::tolower(value));
                           });
            return {CopyToken::Kind::Word, std::move(text), false};
        }
        return {CopyToken::Kind::Invalid,
                std::string("unexpected character '") + ch +
                    "' in COPY statement",
                false};
    }

    CopyToken peek() {
        CopyToken token = next();
        held_ = token;
        return token;
    }

    // Leave literals and comments intact for the expression parser. The
    // condition must not escape the surrounding WHERE or add a statement.
    std::optional<std::string> readCondition() {
        const auto start = skipLeadingSqlTrivia(sql_, offset_);
        if (start >= sql_.size()) return std::nullopt;
        const auto protectedBytes = sqlProtectedBytes(sql_);
        size_t depth = 0;
        for (size_t i = start; i < sql_.size(); ++i) {
            if (protectedBytes[i]) continue;
            if (sql_[i] == '(') ++depth;
            if (sql_[i] == ')') {
                if (!depth) return std::nullopt;
                --depth;
            }
            if (sql_[i] == ';') {
                if (depth || i == start || skipLeadingSqlTrivia(sql_, i + 1) != sql_.size())
                    return std::nullopt;
                return sql_.substr(start, i - start);
            }
        }
        if (depth) return std::nullopt;
        return sql_.substr(start);
    }

    // The opening parenthesis has already been consumed. Let the ordinary
    // query lexer protect literals, quoted identifiers, and comments.
    std::optional<std::string> readQuery() {
        const auto protectedBytes = sqlProtectedBytes(sql_);
        size_t depth = 1;
        for (size_t i = offset_; i < sql_.size(); ++i) {
            if (protectedBytes[i]) continue;
            if (sql_[i] == ';') return std::nullopt;
            if (sql_[i] == '(') ++depth;
            if (sql_[i] == ')' && --depth == 0) {
                auto query = sql_.substr(offset_, i - offset_);
                offset_ = i + 1;
                return query;
            }
        }
        return std::nullopt;
    }

private:
    bool skipSpaceAndComments() {
        while (offset_ < sql_.size()) {
            if (std::isspace(static_cast<unsigned char>(sql_[offset_]))) {
                ++offset_;
                continue;
            }
            if (offset_ + 1 < sql_.size() &&
                sql_[offset_] == '-' && sql_[offset_ + 1] == '-') {
                offset_ += 2;
                while (offset_ < sql_.size() && sql_[offset_] != '\n' &&
                       sql_[offset_] != '\r') {
                    ++offset_;
                }
                continue;
            }
            if (offset_ + 1 < sql_.size() &&
                sql_[offset_] == '/' && sql_[offset_ + 1] == '*') {
                offset_ += 2;
                size_t depth = 1;
                while (offset_ < sql_.size() && depth != 0) {
                    if (offset_ + 1 < sql_.size() &&
                        sql_[offset_] == '/' && sql_[offset_ + 1] == '*') {
                        ++depth;
                        offset_ += 2;
                    } else if (offset_ + 1 < sql_.size() &&
                               sql_[offset_] == '*' &&
                               sql_[offset_ + 1] == '/') {
                        --depth;
                        offset_ += 2;
                    } else {
                        ++offset_;
                    }
                }
                if (depth != 0) return false;
                continue;
            }
            break;
        }
        return true;
    }

    CopyToken quotedToken(char quote, CopyToken::Kind kind, bool escaped = false) {
        std::string text;
        while (offset_ < sql_.size()) {
            const char ch = sql_[offset_++];
            if (escaped && ch == '\\' && offset_ < sql_.size()) {
                ++offset_;
                continue;
            }
            if (ch != quote) {
                text.push_back(ch);
                continue;
            }
            if (offset_ < sql_.size() && sql_[offset_] == quote) {
                text.push_back(quote);
                ++offset_;
                continue;
            }
            return {kind, std::move(text), true};
        }
        return {CopyToken::Kind::Invalid,
                quote == '\'' ? "unterminated COPY string literal"
                               : "unterminated quoted COPY identifier",
                false};
    }

    const std::string& sql_;
    size_t offset_ = 0;
    std::optional<CopyToken> held_;
};

bool copyKeyword(const CopyToken& token, const std::string& keyword) {
    return token.kind == CopyToken::Kind::Word && !token.quoted &&
           token.text == keyword;
}

} // namespace

void copyError(CopyPlan& plan, std::string sqlState,
               std::string message) {
    plan.sqlState = std::move(sqlState);
    plan.error = std::move(message);
}

void copyUnsupported(CopyPlan& plan, const std::string& feature) {
    copyError(plan, "0A000",
              "COPY " + feature + " is not supported");
}

namespace {

bool parseCopyOptionValue(CopySqlScanner& scanner, CopyToken& value,
                          CopyPlan& plan, bool allowSign) {
    if (scanner.peek().kind == CopyToken::Kind::Equal) (void)scanner.next();
    value = scanner.next();
    if (allowSign && value.kind == CopyToken::Kind::Sign) {
        const auto sign = std::move(value.text);
        value = scanner.next();
        if (value.kind != CopyToken::Kind::Word || value.quoted) {
            copyError(plan, "42601", "COPY REJECT_LIMIT requires a number after the sign");
            return false;
        }
        value.text.insert(0, sign);
    }
    if (value.kind == CopyToken::Kind::Word ||
        value.kind == CopyToken::Kind::String) {
        return true;
    }
    copyError(plan, "42601", "COPY option requires a value");
    return false;
}

bool parseCopyColumns(CopySqlScanner& scanner, std::vector<std::string>& columns, CopyPlan& plan) {
    while (true) {
        auto column = scanner.next();
        if (column.kind != CopyToken::Kind::Word) break;
        columns.push_back(std::move(column.text));
        const auto separator = scanner.next().kind;
        if (separator == CopyToken::Kind::RightParen) return true;
        if (separator != CopyToken::Kind::Comma) break;
    }
    copyError(plan, "42601", "malformed COPY column list");
    return false;
}

bool parseCopyTable(CopySqlScanner& scanner, CopyToken token, CopyPlan& plan) {
    if (copyKeyword(token, "only")) token = scanner.next();
    if (token.kind != CopyToken::Kind::Word) {
        copyError(plan, "42601", "COPY requires a relation name");
        return false;
    }
    plan.relation = token.quoted ? SQLParser::quoteIdentifier(token.text) : token.text;
    if (scanner.peek().kind == CopyToken::Kind::Dot) {
        (void)scanner.next();
        const CopyToken table = scanner.next();
        if (table.kind != CopyToken::Kind::Word) {
            copyError(plan, "42601", "malformed qualified relation name in COPY");
            return false;
        }
        plan.relation += "." + (table.quoted ? SQLParser::quoteIdentifier(table.text) : table.text);
        if (scanner.peek().kind == CopyToken::Kind::Dot) {
            copyUnsupported(plan, "three-part relation names");
            return false;
        }
    }

    if (scanner.peek().kind == CopyToken::Kind::LeftParen) {
        (void)scanner.next();
        return parseCopyColumns(scanner, plan.requestedColumns, plan);
    }
    return true;
}


} // namespace

CopyPlan parseCopyPlan(const std::string& sql) {
    CopyPlan plan;
    CopySqlScanner scanner(sql);
    CopyToken token = scanner.next();
    if (!copyKeyword(token, "copy")) return plan;
    plan.matched = true;

    token = scanner.next();
    if (copyKeyword(token, "binary")) {
        plan.binary = true;
        token = scanner.next();
    }
    if (token.kind == CopyToken::Kind::LeftParen) {
        plan.querySql = scanner.readQuery();
        if (!plan.querySql || skipLeadingSqlTrivia(*plan.querySql) >= plan.querySql->size()) {
            copyError(plan, "42601", "COPY requires a single parenthesized query");
            return plan;
        }
    } else if (!parseCopyTable(scanner, std::move(token), plan)) {
        return plan;
    }

    token = scanner.next();
    if (copyKeyword(token, "freeze")) {
        copyUnsupported(plan, "FREEZE");
        return plan;
    }
    const bool from = copyKeyword(token, "from");
    const bool to = copyKeyword(token, "to");
    if (!from && !to) {
        copyError(plan, "42601", "COPY requires FROM or TO");
        return plan;
    }
    if (plan.querySql && !to) {
        copyError(plan, "42601", "COPY with a query requires TO");
        return plan;
    }
    token = scanner.next();
    if (copyKeyword(token, "program")) {
        copyUnsupported(plan, "PROGRAM");
        return plan;
    }
    if (token.kind == CopyToken::Kind::String) {
        plan.filename = std::move(token.text);
        plan.direction = from ? CopyDirection::From : CopyDirection::To;
    } else if (from && copyKeyword(token, "stdin")) {
        plan.direction = CopyDirection::From;
    } else if (to && copyKeyword(token, "stdout")) {
        plan.direction = CopyDirection::To;
    } else if (copyKeyword(token, "stdin") || copyKeyword(token, "stdout")) {
        copyError(plan, "42601", "COPY direction does not match STDIN/STDOUT");
        return plan;
    } else {
        copyError(plan, "42601", "COPY requires a file, PROGRAM, STDIN, or STDOUT");
        return plan;
    }
    plan.wire = !plan.filename;

    token = scanner.next();
    if (token.kind == CopyToken::Kind::End ||
        token.kind == CopyToken::Kind::Semicolon) {
        if (token.kind == CopyToken::Kind::Semicolon &&
            scanner.next().kind != CopyToken::Kind::End) {
            copyError(plan, "42601", "trailing input after COPY statement");
        }
        // Bare file COPY predates PostgreSQL-style format options.
        if (plan.filename && !plan.querySql && !plan.binary && plan.requestedColumns.empty()) {
            plan.legacyFile = true;
            plan.csv = true;
            plan.header = to;
            plan.delimiter = ',';
            plan.nullMarker = "NULL";
        }
        return plan;
    }
    const auto readWhere = [&] {
        if (!copyKeyword(token, "where")) return false;
        if (to) copyError(plan, "42601", "WHERE clause not allowed with COPY TO");
        else if (!(plan.whereSql = scanner.readCondition()))
            copyError(plan, "42601", "invalid COPY FROM WHERE condition");
        return true;
    };
    if (readWhere()) return plan;
    if (copyKeyword(token, "with")) token = scanner.next();
    if (copyKeyword(token, "binary")) {
        plan.binary = true;
        token = scanner.next();
        if (readWhere()) return plan;
        if (token.kind == CopyToken::Kind::Semicolon) token = scanner.next();
        if (token.kind != CopyToken::Kind::End) copyUnsupported(plan, "legacy binary options");
        return plan;
    }
    if (copyKeyword(token, "csv")) {
        if (plan.binary) {
            copyError(plan, "42601", "conflicting COPY formats");
            return plan;
        }
        plan.csv = true;
        plan.delimiter = ',';
        plan.nullMarker.clear();
        token = scanner.next();
        if (copyKeyword(token, "header")) {
            plan.header = true;
            token = scanner.next();
        }
        if (readWhere()) return plan;
        if (token.kind == CopyToken::Kind::Semicolon) token = scanner.next();
        if (token.kind != CopyToken::Kind::End) copyUnsupported(plan, "legacy option syntax");
        return plan;
    }
    if (token.kind != CopyToken::Kind::LeftParen) {
        copyUnsupported(plan, "legacy option syntax");
        return plan;
    }

    std::set<std::string> seenOptions;
    if (plan.binary) seenOptions.insert("format");
    while (true) {
        token = scanner.next();
        if (token.kind == CopyToken::Kind::RightParen) break;
        if (token.kind != CopyToken::Kind::Word || token.quoted) {
            copyError(plan, "42601", "malformed COPY option list");
            return plan;
        }
        const std::string option = token.text;
        if (!seenOptions.insert(option).second) {
            copyError(plan, "42601", "COPY option \"" + option +
                                      "\" specified more than once");
            return plan;
        }
        const bool force = option == "force_quote" || option == "force_not_null" || option == "force_null";
        if (option == "binary" || option == "csv" || option == "freeze" ||
            option == "oids" || (option.rfind("force_", 0) == 0 && !force) ||
            (from && option == "force_quote")) {
            copyUnsupported(plan, option);
            return plan;
        }

        CopyToken value;
        if (force) {
            auto& flags = option == "force_quote" ? plan.forceQuote :
                option == "force_null" ? plan.forceNull : plan.forceNotNull;
            const auto list = scanner.next();
            if (list.kind == CopyToken::Kind::Star) flags.all = true;
            else if (list.kind != CopyToken::Kind::LeftParen) {
                copyError(plan, "42601", "COPY " + option + " requires a column list or *");
                return plan;
            } else if (!parseCopyColumns(scanner, flags.names, plan)) return plan;
        } else if (option == "header" && (scanner.peek().kind == CopyToken::Kind::Comma ||
                                          scanner.peek().kind == CopyToken::Kind::RightParen)) {
            plan.header = true;
        } else if (!parseCopyOptionValue(scanner, value, plan, option == "reject_limit")) return plan;
        else if (option == "header") {
            if (lowerAscii(value.text) == "match") {
                if (to) {
                    copyError(plan, "0A000", "COPY TO does not support HEADER MATCH");
                    return plan;
                }
                plan.header = plan.matchHeader = true;
            } else {
                const auto header = parsePostgresBoolean(value.text);
                if (!header) {
                    copyError(plan, "22023", "COPY HEADER requires a boolean value or MATCH");
                    return plan;
                }
                plan.header = *header;
            }
        } else if (option == "format") {
            std::string format = lowerAscii(value.text);
            if (format == "csv") plan.csv = true;
            else if (format == "binary") plan.binary = true;
            else if (format != "text") {
                copyUnsupported(plan, "FORMAT " + value.text);
                return plan;
            }
        } else if (option == "delimiter" || option == "quote" || option == "escape") {
            if (value.text.size() != 1 || value.text[0] == '\0' ||
                static_cast<unsigned char>(value.text[0]) >= 0x80) {
                copyError(plan, "0A000", "COPY " + option + " must be one byte");
                return plan;
            }
            if (option == "delimiter" && (value.text[0] == '\n' || value.text[0] == '\r')) {
                copyError(plan, "22023", "COPY delimiter cannot be a newline or carriage return");
                return plan;
            }
            if (option == "delimiter") plan.delimiter = value.text[0];
            else if (option == "quote") plan.quote = value.text[0];
            else plan.escape = value.text[0];
        } else if (option == "null") {
            if (value.text.size() > 1024 ||
                value.text.find('\0') != std::string::npos ||
                value.text.find('\r') != std::string::npos ||
                value.text.find('\n') != std::string::npos) {
                copyError(plan, "22023", "invalid COPY null marker");
                return plan;
            }
            plan.nullMarker = value.text;
        } else if (option == "default") {
            if (to) {
                copyError(plan, "0A000", "COPY DEFAULT requires COPY FROM");
                return plan;
            }
            if (!validUtf8(value.text)) {
                copyError(plan, "22021", "invalid UTF8 in COPY default marker");
                return plan;
            }
            if (value.text.find_first_of("\r\n") != std::string::npos) {
                copyError(plan, "22023", "invalid COPY default marker");
                return plan;
            }
            plan.defaultMarker = std::move(value.text);
        } else if (option == "on_error") {
            const auto action = lowerAscii(value.text);
            if (to || (action != "ignore" && action != "stop")) {
                copyError(plan, "22023", to ? "COPY ON_ERROR cannot be used with COPY TO" :
                    "COPY ON_ERROR requires STOP or IGNORE");
                return plan;
            }
            plan.ignoreConversionErrors = action == "ignore";
        } else if (option == "reject_limit") {
            if (to) {
                copyError(plan, "22023", "COPY REJECT_LIMIT cannot be used with COPY TO");
                return plan;
            }
            const auto limit = parsePostgresIntegerText(value.text, 64);
            if (limit.error == IntegerTextError::OutOfRange) {
                copyError(plan, "22003", "COPY REJECT_LIMIT is out of range for bigint");
                return plan;
            }
            if (limit.error == IntegerTextError::InvalidSyntax) {
                copyError(plan, "22P02", "COPY REJECT_LIMIT requires a positive bigint");
                return plan;
            }
            if (limit.value <= 0) {
                copyError(plan, "22023", "COPY REJECT_LIMIT must be greater than zero");
                return plan;
            }
            plan.rejectLimit = static_cast<uint64_t>(limit.value);
        } else if (option == "log_verbosity") {
            const auto verbosity = lowerAscii(value.text);
            if (verbosity == "verbose") plan.verbosity = CopyVerbosity::Verbose;
            else if (verbosity == "silent") plan.verbosity = CopyVerbosity::Silent;
            else if (verbosity != "default") {
                copyError(plan, "22023", "COPY LOG_VERBOSITY requires DEFAULT, VERBOSE or SILENT");
                return plan;
            }
        } else if (option == "encoding") {
            selectCopyEncoding(plan, value.text);
            if (!plan.error.empty()) return plan;
        } else {
            copyUnsupported(plan, "option " + option);
            return plan;
        }

        token = scanner.next();
        if (token.kind == CopyToken::Kind::RightParen) break;
        if (token.kind != CopyToken::Kind::Comma) {
            copyError(plan, "42601", "malformed COPY option list");
            return plan;
        }
    }
    if (plan.binary) {
        plan.encoding = nullptr; // Binary fields retain their native send/receive representation.
        if (seenOptions.count("delimiter") || seenOptions.count("null") ||
            seenOptions.count("default") || plan.ignoreConversionErrors) {
            copyError(plan, "42601", "incompatible option for binary COPY");
            return plan;
        }
        if (plan.header) {
            copyUnsupported(plan, "HEADER in binary mode");
            return plan;
        }
    }
    if (plan.rejectLimit != 0 && !plan.ignoreConversionErrors) {
        copyError(plan, "22023", "COPY REJECT_LIMIT requires ON_ERROR IGNORE");
        return plan;
    }
    if (plan.csv) {
        if (!seenOptions.count("delimiter")) plan.delimiter = ',';
        if (!seenOptions.count("null")) plan.nullMarker.clear();
        if (!seenOptions.count("escape")) plan.escape = plan.quote;
        if (plan.delimiter == plan.quote || plan.nullMarker.find(plan.quote) != std::string::npos) {
            copyError(plan, "22023", "CSV quote character conflicts with the delimiter or null marker");
            return plan;
        }
        if (to && (seenOptions.count("force_null") || seenOptions.count("force_not_null"))) {
            copyError(plan, "22023", "COPY FORCE_NULL and FORCE_NOT_NULL require COPY FROM");
            return plan;
        }
    } else if (seenOptions.count("quote") || seenOptions.count("escape") ||
               seenOptions.count("force_quote") || seenOptions.count("force_null") ||
               seenOptions.count("force_not_null")) {
        copyError(plan, "0A000", "COPY option requires CSV format");
        return plan;
    } else if (std::string_view("\\.abcdefghijklmnopqrstuvwxyz0123456789").find(
                   plan.delimiter) != std::string_view::npos) {
        copyError(plan, "22023", "invalid COPY text delimiter");
        return plan;
    }
    if (plan.nullMarker.find(plan.delimiter) != std::string::npos) {
        copyError(plan, "22023", "COPY null marker cannot contain the delimiter");
        return plan;
    }
    if (plan.defaultMarker &&
        (*plan.defaultMarker == plan.nullMarker || plan.defaultMarker->find(plan.delimiter) != std::string::npos ||
         (plan.csv && plan.defaultMarker->find(plan.quote) != std::string::npos))) {
        copyError(plan, "0A000", "COPY default marker conflicts with NULL, DELIMITER or QUOTE");
        return plan;
    }
    token = scanner.next();
    if (readWhere()) return plan;
    if (token.kind == CopyToken::Kind::Semicolon) token = scanner.next();
    if (token.kind != CopyToken::Kind::End) {
        copyError(plan, "42601", "trailing input after COPY options");
    }
    return plan;
}

void bindCopyPredicate(CopyPlan& plan, StorageEngine& engine, const Session& session,
                       const TableSchema& table, bool temporary) {
    if (!plan.whereSql) return;
    if (table.partitionType != TableSchema::PartitionType::None)
        throw DbError("0A000", "COPY FROM WHERE on partitioned tables is not supported");

    // Bind against the actual target, never a row read back from the table.
    // A child query would need a separate execution source, which COPY forbids.
    const auto query = std::make_shared<PreparedQuery>(engine.prepareBoundQuery(session.currentDB,
        "SELECT 1 FROM " + plan.relation + " WHERE (" + *plan.whereSql + "\n)"));
    auto* select = dynamic_cast<SelectStmt*>(query->ast.get());
    if (!select || !select->whereClause || !select->fromClause)
        throw DbError("42601", "invalid COPY FROM WHERE condition");
    if (query->statementOutputs.size() != 1 || query->sourceRanges.size() != 1)
        throw DbError("0A000", "cannot use subquery in COPY FROM WHERE condition");
    const auto& source = query->sourceRanges.front();
    if (source.owner != select || source.source != select->fromClause.get() ||
        source.viewQuery || source.cteStatement || source.columns.size() != table.len())
        throw DbError("0A000", "COPY FROM WHERE requires a physical table");

    auto* condition = select->whereClause.get();
    std::set<size_t> used;
    const QueryColumnBinding* key = nullptr;
    view_write::visitExpression(condition, [&](const Expr& expr) {
        if (const auto* column = dynamic_cast<const ColumnRefExpr*>(&expr)) {
            if (!column->binding || column->binding->sourceOrdinal != source.ordinal ||
                column->binding->columnOrdinal >= table.len())
                throw DbError("0A000", "COPY FROM WHERE requires an input column");
            const size_t index = column->binding->columnOrdinal;
            if (source.columns[index].name != table.cols[index].dataName)
                throw DbError("40001", "COPY target changed during WHERE analysis");
            if (!table.cols[index].generatedExpr.empty())
                throw DbError("42P10", "generated columns are not supported in COPY FROM WHERE conditions");
            used.insert(index);
            key = &*column->binding;
        } else if (const auto* call = dynamic_cast<const FunctionCallExpr*>(&expr)) {
            if (call->hasOver)
                throw DbError("42P20", "window functions are not allowed in COPY FROM WHERE conditions");
            if (!aggregate_type_detail::builtinName(call).empty())
                throw DbError("42803", "aggregate functions are not allowed in COPY FROM WHERE conditions");
            if (call->setReturning)
                throw DbError("0A000", "set-returning functions are not allowed in COPY FROM WHERE conditions");
        }
    });
    std::vector<std::string> columns;
    for (const auto index : used) columns.push_back(table.cols[index].dataName);
    if (!columns.empty() && !temporary && !sessionIsAdmin(session) &&
        !engine.hasColumnPermission(session.currentDB, plan.physicalTable, effectiveSessionRole(session),
                                    StorageEngine::TablePrivilege::Select, columns))
        throw DbError("42501", "permission denied for table " + plan.relation);

    auto execution = std::make_shared<PreparedQueryExecution>(query, &engine, session.currentDB);
    execution->planExpressionConstants(condition);
    execution->prepareExpression(condition);
    auto evaluate = [execution, condition, ordinal = source.ordinal, used]
        (const auto& values, const auto& nulls) {
        const auto& descriptor = execution->sourceRange(ordinal).columns;
        auto row = execution->context();
        std::vector<ExprValue> cells(descriptor.size());
        for (auto& cell : cells) cell.isNull = true;
        for (const size_t index : used) {
            const auto& name = descriptor[index].name;
            const auto value = values.find(name);
            if (value != values.end() && !nulls.count(name)) {
                cells[index].value = value->second;
                cells[index].isNull = false;
            }
        }
        execution->setSourceRow(row, ordinal, std::move(cells));
        const auto result = execution->evaluate(condition, row);
        return !result.isNull && result.asBool();
    };

    // Resolve a single integer filter once, avoiding a row context and a
    // full-width vector of expression values for every input record.
    if (used.size() == 1 && key) {
        const auto& column = table.cols[key->columnOrdinal];
        if (!column.isArray && !column.isUnsigned && column.domainName.empty() &&
            column.enumValues.empty()) {
            if (auto filter = boundIntegerPredicate(condition, *key, query.get())) {
                plan.integerRangePredicate = true;
                plan.predicate = [name = column.dataName, ranges = std::move(*filter),
                                  fallback = std::move(evaluate)](const auto& values, const auto& nulls) {
                    const auto value = values.find(name);
                    if (value == values.end() || nulls.count(name)) return ranges.matchesNull;
                    const auto parsed = parsePostgresIntegerText(value->second, 64);
                    if (parsed.error != IntegerTextError::None) return fallback(values, nulls);
                    return matchesIntegerIntervals(ranges, parsed.value);
                };
                return;
            }
        }
    }
    plan.integerRangePredicate = false;
    plan.predicate = std::move(evaluate);
}

bool selectCopyColumns(CopyPlan& plan, const TableSchema& table) {
    std::set<size_t> selected;
    if (plan.requestedColumns.empty()) {
        for (size_t index = 0; index < table.len(); ++index) {
            if (plan.direction == CopyDirection::From &&
                !table.cols[index].generatedExpr.empty()) {
                continue;
            }
            plan.columnIndexes.push_back(index);
        }
    } else {
        for (const auto& requested : plan.requestedColumns) {
            size_t found = table.len();
            for (size_t index = 0; index < table.len(); ++index) {
                if (table.cols[index].dataName == requested) {
                    found = index;
                    break;
                }
            }
            if (found == table.len()) {
                copyError(plan, "42703",
                          "column \"" + requested + "\" does not exist");
                return false;
            }
            if (!selected.insert(found).second) {
                copyError(plan, "42701",
                          "column \"" + requested + "\" specified more than once");
                return false;
            }
            if (plan.direction == CopyDirection::From &&
                !table.cols[found].generatedExpr.empty()) {
                copyError(plan, "428C9",
                          "cannot copy into generated column \"" + requested + "\"");
                return false;
            }
            plan.columnIndexes.push_back(found);
        }
    }
    if (plan.columnIndexes.empty()) {
        copyUnsupported(plan, "relations without writable/output columns");
        return false;
    }
    if (plan.columnIndexes.size() >
        static_cast<size_t>(std::numeric_limits<uint16_t>::max())) {
        copyError(plan, "54000", "too many columns for COPY protocol response");
        return false;
    }

    if (!plan.binary && plan.direction == CopyDirection::To) {
        plan.columnTypeOids.reserve(plan.columnIndexes.size());
        for (const auto index : plan.columnIndexes) {
            const auto& column = table.cols[index];
            // Scalar display rules must not be applied to an entire array.
            plan.columnTypeOids.push_back(column.isArray ? 0 : mapBuiltinTypeNameToOid(column.dataType));
        }
        bindNetworkOffsets(plan, table);
    }
    return true;
}

bool bindCopyFlags(CopyPlan& plan, const std::function<bool(const std::string&)>& columnExists) {
    const auto bindFlags = [&](CopyColumnFlags& flags, const std::string& option) {
        if (flags.names.empty()) return true;
        flags.selected.resize(plan.columnNames.size());
        for (const auto& column : flags.names) {
            const auto selected = std::find(plan.columnNames.begin(), plan.columnNames.end(), column);
            if (selected == plan.columnNames.end()) {
                const bool exists = columnExists(column);
                copyError(plan, exists ? "42P10" : "42703", "COPY " + option + " column \"" + column + "\" is not selected");
                return false;
            }
            const auto index = static_cast<size_t>(selected - plan.columnNames.begin());
            if (flags.selected[index]) {
                copyError(plan, "42701", "COPY " + option + " column \"" + column + "\" specified more than once");
                return false;
            }
            flags.selected[index] = true;
        }
        return true;
    };
    return bindFlags(plan.forceQuote, "FORCE_QUOTE") &&
           bindFlags(plan.forceNotNull, "FORCE_NOT_NULL") && bindFlags(plan.forceNull, "FORCE_NULL");
}

bool bindCopyQueryColumns(CopyPlan& plan, const PreparedQueryCursor& cursor) {
    plan.columnTypeOids.reserve(cursor.descriptor().size());
    for (const auto& column : cursor.descriptor()) {
        // Use the bound domain's base codec even for empty results. Keep
        // the original declaration on the cursor for expression evaluation.
        const auto& type = column.typeMetadata;
        if (plan.binary && type && type->actualOid == column.typeOid &&
            bindBinaryDomainElements(plan, type)) continue;
        const bool domain = type && type->actualOid == column.typeOid &&
                            type->codecOid && type->codecOid != type->actualOid;
        plan.columnTypeOids.push_back(domain ? type->codecOid : column.typeOid);
    }
    if (plan.binary) return validateBinaryCopyTypes(plan);
    if (!plan.header && plan.forceQuote.names.empty()) return true;
    for (const auto& column : cursor.descriptor()) plan.columnNames.push_back(column.name);
    // A query has only its output columns. There are no unselected table
    // columns against which to resolve a FORCE_QUOTE name.
    return bindCopyFlags(plan, [](const std::string&) { return false; });
}

static void appendCopyColumn(std::string& output, const Session& session, const CopyPlan& plan,
                             size_t index, const std::string& value, bool isNull) {
    if (plan.binary) {
        appendBinaryCopyField(output, plan, index, value, isNull);
        return;
    }
    if (index) output.push_back(plan.delimiter);
    const auto append = [&](const std::string& text) {
        appendCopyOutputField(output, text, isNull, plan, plan.columnTypeOids.size() == 1,
                              plan.forceQuote.contains(index));
    };
    if (!isNull) {
        const auto oid = plan.columnTypeOids[index];
        if (oid == 1184) return append(renderSessionTimestamptzText(value, session));
        if (const char* geometry = geometryTypeNameForOid(oid)) {
            std::string rendered;
            if (!normalizeGeometryText(value, geometry, rendered, true))
                throw DbError("XX000", "COPY produced an invalid geometry value");
            return append(rendered);
        }
    }
    append(value);
}

void formatCopyQueryRow(std::string& output, const Session& session, const CopyPlan& plan,
                        const std::vector<ExprValue>& row) {
    if (row.size() != plan.columnTypeOids.size())
        throw DbError("XX000", "COPY query row width mismatch");
    output.clear();
    for (size_t i = 0; i < row.size(); ++i)
        appendCopyColumn(output, session, plan, i, row[i].value, row[i].isNull);
}

static std::string decodeCopyTextField(std::string_view raw) {
    if (raw.find('\\') == std::string_view::npos) return std::string(raw);
    std::string value;
    value.reserve(raw.size());
    const auto hexDigit = [](char ch) -> int {
        if (ch >= '0' && ch <= '9') return ch - '0';
        if (ch >= 'a' && ch <= 'f') return ch - 'a' + 10;
        if (ch >= 'A' && ch <= 'F') return ch - 'A' + 10;
        return -1;
    };
    for (size_t offset = 0; offset < raw.size(); ++offset) {
        if (raw[offset] != '\\') {
            value.push_back(raw[offset]);
            continue;
        }
        // PostgreSQL discards a trailing backslash at end of input.
        if (++offset == raw.size()) break;
        const char escaped = raw[offset];
        switch (escaped) {
            case 'b': value.push_back('\b'); break;
            case 'f': value.push_back('\f'); break;
            case 'n': value.push_back('\n'); break;
            case 'r': value.push_back('\r'); break;
            case 't': value.push_back('\t'); break;
            case 'v': value.push_back('\v'); break;
            case 'x': {
                int result = 0;
                size_t digits = 0;
                while (digits < 2 && offset + 1 < raw.size()) {
                    const int digit = hexDigit(raw[offset + 1]);
                    if (digit < 0) break;
                    result = result * 16 + digit;
                    ++offset;
                    ++digits;
                }
                value.push_back(digits == 0 ? 'x' : static_cast<char>(result));
                break;
            }
            default:
                if (escaped >= '0' && escaped <= '7') {
                    int result = escaped - '0';
                    size_t digits = 1;
                    while (digits < 3 && offset + 1 < raw.size() &&
                           raw[offset + 1] >= '0' && raw[offset + 1] <= '7') {
                        result = result * 8 + (raw[++offset] - '0');
                        ++digits;
                    }
                    value.push_back(static_cast<char>(result & 0xff));
                } else {
                    value.push_back(escaped);
                }
        }
    }
    if (!validUtf8(value))
        throw DbError("22021", "invalid byte sequence for encoding UTF8 in COPY data");
    return value;
}

bool hasCopyDefaultMarker(const CopyFields& fields) {
    return std::any_of(fields.begin(), fields.end(), [](const auto& field) {
        return field.useDefault;
    });
}

void CopyTextInput::decode(std::string_view record, const Insert& insert) {
    // Backslash octal and hex escapes stand for bytes in the server
    // encoding. Convert the physical line first, before expanding them.
    if (!plan_.encoding && !validUtf8(record))
        throw DbError("22021", "invalid byte sequence for encoding UTF8 in COPY data");
    const bool header = ++lineNumber_ == 1 && plan_.header;
    if (header && !plan_.matchHeader) return;

    const size_t expected = plan_.columnIndexes.size();
    fields_.clear();
    const char* start = record.data();
    const char* end = start + record.size();
    for (const char* p = start;; ++p) {
        if (p != end && *p == '\\') {
            if (p + 1 != end) ++p;
            continue;
        }
        if (p != end && *p != plan_.delimiter) continue;
        if (fields_.size() == expected)
            throw DbError("22P04", "extra data after last expected COPY column");
        const std::string_view raw(start, p - start);
        // Markers compare against the bytes before backslash decoding.
        if (raw == plan_.nullMarker) fields_.push_back({std::nullopt});
        else if (plan_.defaultMarker && raw == *plan_.defaultMarker)
            fields_.push_back({std::nullopt, true});
        else fields_.push_back({decodeCopyTextField(raw)});
        if (p == end) break;
        start = p + 1;
    }
    if (header) {
        if (fields_.size() != expected ||
            !std::equal(fields_.begin(), fields_.end(), plan_.columnNames.begin(),
                [](const auto& field, const auto& name) { return field.value == name; }))
            throw DbError("22P04", "COPY header does not match selected column names");
        return;
    }
    // Let ordered conversions report errors in earlier fields first.
    if (fields_.size() < expected && !plan_.ignoreConversionErrors &&
        !(plan_.defaultMarker && hasCopyDefaultMarker(fields_)))
        throw DbError("22P04", "missing data for expected COPY column");
    insert(fields_, lineNumber_);
}

void CopyTextInput::endLine(std::string_view tail, Eol style, const Insert& insert) {
    if (style != Eol::Unknown) {
        if (eol_ != Eol::Unknown && style != eol_)
            throw DbError("22P04", "inconsistent line endings in COPY data");
        eol_ = style;
    }
    if (tail.size() > kMaxCopyRecordBytes - pending_.size())
        throw DbError("54000", "COPY input row exceeds 16 MiB limit");
    if (!pending_.empty()) {
        if (!tail.empty()) pending_.append(tail);
        tail = pending_;
    }
    if (marker_) {
        if (style == Eol::Unknown || tail != "\\.")
            throw DbError("22P04", "end-of-copy marker is not alone on its line");
        done_ = true;
    } else {
        decode(tail, insert);
    }
    pending_.clear();
}

void CopyTextInput::consume(const std::vector<uint8_t>& bytes, const Insert& insert) {
    if (done_ || bytes.empty()) return;
    std::string_view input(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    if (!plan_.encoding) return consumeDecoded(input, insert);
    while (!done_ && !input.empty()) {
        // A standalone CR can terminate the end marker before the next
        // character. Do not try to transcode bytes past that marker.
        if (pendingCr_ && marker_ && input.front() != '\n') {
            pendingCr_ = false;
            endLine("", Eol::Cr, insert);
            return;
        }
        const auto decoded = decoder_.next(plan_.encoding, input);
        if (!decoded.empty()) consumeDecoded(decoded, insert);
    }
}

void CopyTextInput::consumeDecoded(std::string_view bytes, const Insert& insert) {
    const char* start = bytes.data();
    const char* end = start + bytes.size();
    if (pendingCr_) {
        pendingCr_ = false;
        const bool lf = *start == '\n';
        endLine("", lf ? Eol::CrLf : Eol::Cr, insert);
        if (done_) return;
        if (lf) ++start;
    }
    for (const char* p = start; p != end; ++p) {
        if (escaped_) {
            escaped_ = false;
            if (*p == '.') marker_ = true;
            continue;
        }
        if (*p == '\\') {
            escaped_ = true;
            continue;
        }
        if (*p != '\r' && *p != '\n') continue;
        const std::string_view tail(start, p - start);
        Eol style = Eol::Lf;
        if (*p == '\r') {
            if (p + 1 == end) {
                pendingCr_ = true;
                --end;
                break;
            }
            style = Eol::Cr;
            if (p[1] == '\n') {
                style = Eol::CrLf;
                ++p;
            }
        }
        endLine(tail, style, insert);
        if (done_) return;
        start = p + 1;
    }
    const size_t remaining = end - start;
    if (remaining > kMaxCopyRecordBytes - pending_.size())
        throw DbError("54000", "COPY input row exceeds 16 MiB limit");
    if (remaining) pending_.append(start, remaining);
}

void CopyTextInput::finish(const Insert& insert) {
    if (!done_) decoder_.finish();
    if (pendingCr_) endLine("", Eol::Cr, insert);
    else if (!pending_.empty()) endLine("", Eol::Unknown, insert);
    if (lineNumber_ == 0 && plan_.matchHeader)
        throw DbError("22P04", "missing COPY header");
}

void appendCopyTextField(std::string& encoded, const std::string& value, char delimiter) {
    const char* cursor = value.c_str();
    const char* const end = cursor + value.size();
    // Scan the common unescaped spans in bulk. strcspn also stops on an
    // embedded NUL, which must still pass through the escape switch.
    const char special[] = {'\b', '\f', '\n', '\r', '\t', '\v', '\\', delimiter, 0};
    while (cursor != end) {
        const auto length = std::strcspn(cursor, special);
        if (length) {
            encoded.append(cursor, length);
            cursor += length;
            if (cursor == end) return;
        }
        // With dense escapes, avoid calling strcspn for every byte.
        const char* stop = cursor + 1;
        if (length < 16) stop = end - cursor > 32 ? cursor + 32 : end;
        do {
            char byte = *cursor++;
            switch (byte) {
                case '\b': byte = 'b'; break;
                case '\f': byte = 'f'; break;
                case '\n': byte = 'n'; break;
                case '\r': byte = 'r'; break;
                case '\t': byte = 't'; break;
                case '\v': byte = 'v'; break;
                case '\\': break;
                case 0: encoded += "\\000"; continue;
                default:
                    if (byte != delimiter) {
                        encoded.push_back(byte);
                        continue;
                    }
            }
            encoded.push_back('\\');
            encoded.push_back(byte);
        } while (cursor != stop);
    }
}

static void appendNonNullCopyField(std::string& output, const std::string& value,
        const CopyPlan& plan, bool singleColumn, bool forceQuote) {
    if (!plan.csv) {
        appendCopyTextField(output, value, plan.delimiter);
        return;
    }
    const char special[] = {plan.delimiter, plan.quote, '\r', '\n', 0};
    const bool blankLegacyRow = plan.legacyFile && singleColumn &&
        value.find_first_not_of(" \t") == std::string::npos;
    if (!forceQuote && !blankLegacyRow &&
        !(singleColumn && value == "\\.")) {
        const auto pos = std::strcspn(value.c_str(), special);
        if (pos == value.size() || (value[pos] == 0 &&
                value.find_first_of(special, pos + 1) == std::string::npos)) {
            output += value;
            return;
        }
    }
    output.push_back(plan.quote);
    const char escaped[] = {plan.quote, plan.escape};
    size_t start = 0;
    for (;;) {
        const size_t pos = plan.escape == plan.quote ? value.find(plan.quote, start)
            : value.find_first_of(escaped, start, sizeof(escaped));
        output.append(value, start, pos - start);
        if (pos == std::string::npos) break;
        output.push_back(plan.escape);
        output.push_back(value[pos]);
        start = pos + 1;
    }
    output.push_back(plan.quote);
}

void appendCopyOutputField(std::string& output, const std::string& value,
        bool isNull, const CopyPlan& plan, bool singleColumn, bool forceQuote) {
    if (isNull) {
        if (plan.encoding) output += copyFromUtf8(*plan.encoding, plan.nullMarker);
        else output += plan.nullMarker;
        return;
    }
    // CSV compares with the server-side marker before transcoding.
    const bool quote = forceQuote || (plan.csv && value == plan.nullMarker);
    if (!plan.encoding) return appendNonNullCopyField(output, value, plan, singleColumn, quote);
    // Escape before conversion so a GBK trailing byte such as 0x5c is
    // never doubled as if it were an independent backslash.
    std::string escaped, scratch;
    const auto& field = copyEscapeInput(*plan.encoding, value, scratch);
    appendNonNullCopyField(escaped, field, plan, singleColumn, quote);
    output += copyFromUtf8(*plan.encoding, escaped);
}

std::string copyInputPreview(const std::string& value) {
    constexpr size_t maxBytes = 100;
    if (value.size() <= maxBytes) return value;
    size_t end = maxBytes;
    while ((static_cast<unsigned char>(value[end]) & 0xc0) == 0x80) --end;
    return value.substr(0, end) + "...";
}

CopyRowWriter::CopyRowWriter(StorageEngine& storage, const std::string& db,
                             const CopyPlan& options, const TableSchema& schema)
    : engine(storage), database(db), plan(options), table(schema) {
    if (plan.whereSql && !plan.predicate)
        throw DbError("XX000", "COPY FROM WHERE condition was not bound");
    copyColumns.reserve(plan.columnIndexes.size());
    for (const size_t index : plan.columnIndexes) {
        const Column& column = table.cols[index];
        hasNumericInput |= column.dataType == "numeric";
        const uint32_t oid = column.isArray ? 0 : mapBuiltinTypeNameToOid(column.dataType);
        const unsigned bits = oid == 21 ? 16 : oid == 23 ? 32 : oid == 20 ? 64 : 0;
        copyColumns.push_back({index, bits});
    }
    if (std::any_of(table.cols.begin(), table.cols.end(),
            [](const auto& column) { return !column.domainName.empty(); }))
        domainSyntax = std::make_shared<LocalExpressionSyntax>();
}

void CopyRowWriter::beginStatement() {
    // File COPY may already be inside execute()'s command. Wire COPY
    // needs one snapshot for all frames, including an empty stream.
    const auto* view = engine.getCurrentReadView();
    if (view && !view->commandIdVisibility) {
        if (!engine.beginSqlCommand())
            throw DbError("XX000", "could not start COPY command");
        ownsCommand = true;
    }
    if (table.partitionType == TableSchema::PartitionType::None) {
        engine.beginInsertStatementTriggers(database, table, batchSchema);
        // Predicates can run SQL that depends on previous rows.
        batchSchema.bufferCopy_ = !plan.legacyFile && (!plan.predicate || plan.integerRangePredicate);
    }
}

void CopyRowWriter::finishStatement() {
    engine.finishInsertStatementTriggers(batchSchema);
    if (!ownsCommand) return;
    ownsCommand = false;
    if (!engine.finishSqlCommand())
        throw DbError("XX000", "could not finish COPY command");
    const auto status = engine.validateImmediateForeignKeyChecks();
    if (status != DBStatus::OK)
        throw DbError(sqlstateForDBStatus(status), "COPY constraint validation failed");
}

void CopyRowWriter::abortStatement() {
    // The caller rolls back the savepoint. Never fire queued AFTER
    // triggers or finish the caller's command while unwinding.
    if (ownsCommand) {
        ownsCommand = false;
        engine.finishSqlCommand();
    }
}

void CopyRowWriter::insert(CopyFields& fields, uint64_t lineNumber, CopyRowCount& result,
                           const std::function<void(const std::string&)>& notice,
                           std::exception_ptr fieldError) {
    if (fieldError && (!domainSyntax || fields.empty() || fields.size() >= copyColumns.size() ||
                       !plan.binary || plan.legacyFile))
        std::rethrow_exception(fieldError);
    const bool orderedInput = !plan.legacyFile && (plan.predicate || domainSyntax || hasNumericInput || plan.ignoreConversionErrors ||
        (plan.defaultMarker && hasCopyDefaultMarker(fields)));
    StorageEngine::SqlRow values;
    for (size_t field = 0; field < fields.size(); ++field) {
        const Column& column = table.cols[copyColumns[field].index];
        if (fields[field].useDefault) {
            if (column.defaultValue.empty() && !column.isAutoIncrement)
                throw DbError("22P04", "COPY default marker used for column \"" + column.dataName +
                    "\" without a default value");
            // An omitted key uses the same expression and conversion as
            // INSERT. A present key with no value still means SQL NULL.
            continue;
        }
        auto value = std::move(fields[field].value);
        const unsigned bits = copyColumns[field].integerBits;
        if (!plan.binary && !plan.legacyFile && !orderedInput && value && bits != 0) {
            const auto parsed = parsePostgresIntegerText(*value, bits);
            if (parsed.error == IntegerTextError::InvalidSyntax) {
                throw DbError("22P02", "invalid input syntax for type " +
                    column.dataType + ": \"" + *value + "\"");
            }
            if (parsed.error == IntegerTextError::OutOfRange) {
                throw DbError("22003", "value out of range for type " +
                    column.dataType + ": \"" + *value + "\"");
            }
            *value = std::to_string(parsed.value);
        }
        values[column.dataName] = std::move(value);
    }
    // COPY FROM accepts explicit identity values, including for ALWAYS.
    // Omitted keys still invoke the target column's generator.
    std::optional<size_t> rejectedField;
    const StorageEngine::CopyInputOrder order{copyColumns, fields.size(),
        plan.ignoreConversionErrors ? &rejectedField : nullptr,
        domainSyntax ? &copyTableChecks : nullptr, fieldError, domainSyntax.get(),
        plan.predicate ? &plan.predicate : nullptr};
    const auto sendRejectedNotice = [&] {
        if (!rejectedField || plan.verbosity != CopyVerbosity::Verbose) return;
        const auto& column = table.cols[copyColumns[*rejectedField].index].dataName;
        const auto& value = values.at(column);
        notice("skipping row due to data type incompatibility at line " +
                std::to_string(lineNumber) + " for column \"" + column + "\": " +
                (value ? "\"" + copyInputPreview(*value) + "\"" : "null input"));
    };
    DBStatus status;
    try {
        status = engine.insertRow(
            database, plan.physicalTable, values, nullptr,
            plan.legacyFile ? StorageEngine::IdentityOverride::None : StorageEngine::IdentityOverride::System,
            nullptr, false, nullptr, nullptr, orderedInput ? &order : nullptr, nullptr, &batchSchema);
    } catch (...) {
        sendRejectedNotice();
        throw;
    }
    sendRejectedNotice();
    if (status == DBStatus::DUPLICATE_KEY) {
        if (const auto* key = batchSchema.keyConflict())
            ScopedUniqueViolationErrors::recordNamed(database, table, key->constraint, key->columns, key->values);
    }
    if (status != DBStatus::OK) {
        throw DbError(sqlstateForDBStatus(status),
            "COPY FROM failed while inserting row " + std::to_string(result.rows + 1));
    }
    if (rejectedField) {
        ++result.rejectedRows;
        if (plan.rejectLimit != 0 && result.rejectedRows > plan.rejectLimit) {
            throw DbError("22P02", "skipped more than REJECT_LIMIT (" +
                std::to_string(plan.rejectLimit) + ") rows due to data type incompatibility");
        }
        return;
    }
    if (!batchSchema.rowSuppressed()) ++result.rows;
}

void formatCopyTableRow(std::string& output, StorageEngine& engine, Session& session,
                        const CopyPlan& plan, const TableSchema& table, uint32_t pageId,
                        uint16_t slotId, const char* data, size_t length) {
    // Reuse the scanned tuple instead of fetching its page for every field.
    std::vector<bool> nulls;
    std::optional<detail::ScopedStoredRowNullBitmap> bitmap;
    struct RestoreBinding {
        std::optional<StorageEngine::NullRowBindingState> previous;
        ~RestoreBinding() {
            if (previous) StorageEngine::restoreNullRowBinding(std::move(*previous));
        }
    } fallback;
    if (StorageEngine::captureCurrentScanNullBitmap(table, data, length, nulls)) {
        bitmap.emplace(table, nulls);
    } else {
        fallback.previous.emplace(StorageEngine::captureNullRowBinding());
        StorageEngine::bindNullRow(&engine, session.currentDB, plan.physicalTable,
                                   StorageEngine::encodeRid(pageId, slotId), table.len());
    }
    const bool direct = bitmap && !plan.networkOffsets.empty();
    std::optional<std::string> row;
    output.clear();
    for (size_t selected = 0;
         selected < plan.columnIndexes.size(); ++selected) {
        const size_t column = plan.columnIndexes[selected];
        if (direct && plan.networkOffsets[selected]) {
            const bool isNull = nulls.at(column);
            if (plan.binary) {
                appendStoredNetworkField(output, plan, selected, {data, length}, isNull);
            } else {
                const auto value = isNull ? std::string{} : storedNetworkText(plan, selected, {data, length});
                appendCopyColumn(output, session, plan, selected, value, isNull);
            }
            continue;
        }
        if (!row) row.emplace(data, length);
        bool isNull = false;
        std::string value = engine.extractColumnValue(
            *row, table, column, session.currentDB, true, &isNull);
        if(!isNull && table.cols[column].generatedKind!='v' &&
           dbms::stored_regtype_detail::columnType(table.cols[column].dataType)) {
            const auto catalog=dbms::regtype_detail::metadata(engine,session.currentDB);
            value=dbms::stored_regtype_detail::output(value,table.cols[column].isArray,catalog,&session,table.cols[column].dataType);
        }
        appendCopyColumn(output, session, plan, selected, value, isNull);
    }
}

} // namespace dbms
