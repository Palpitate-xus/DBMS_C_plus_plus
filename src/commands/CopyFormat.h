#pragma once

#include "commands/CopyEncoding.h"
#include "commands/CopyInputOrder.h"
#include "common/DbError.h"
#include "common/Utf8.h"

#include <algorithm>
#include <functional>
#include <iosfwd>
#include <string_view>

struct Session;

namespace dbms {

inline constexpr size_t kMaxCopyRecordBytes = 16 * 1024 * 1024;

enum class CopyDirection { None, From, To };

struct CopyColumnFlags {
    bool all = false;
    std::vector<std::string> names;
    std::vector<bool> selected;

    bool contains(size_t index) const {
        return all || (!selected.empty() && selected[index]);
    }
};

enum class CopyVerbosity { Default, Verbose, Silent };

struct CopyPlan {
    bool matched = false;
    bool wire = false;
    std::optional<std::string> filename;
    bool legacyFile = false;
    CopyDirection direction = CopyDirection::None;
    std::optional<std::string> querySql;
    std::optional<std::string> whereSql;
    StorageEngine::CopyInputOrder::Predicate predicate;
    bool integerRangePredicate = false;
    std::string relation;
    std::string physicalTable;
    bool systemPgType = false;
    std::vector<std::string> requestedColumns;
    std::vector<size_t> columnIndexes;
    bool csv = false;
    bool binary = false;
    const CopyEncoding* encoding = nullptr; // Immutable built-in page, shared by aliases.
    std::vector<uint32_t> columnTypeOids;
    // Binary COPY uses builtin codecs. An array of domains additionally
    // transmits the actual domain OID in the array header.
    std::vector<uint32_t> domainElementOids;
    uint32_t domainElementOid(size_t index) const {
        return index < domainElementOids.size() ? domainElementOids[index] : 0;
    }
    // Physical offsets in COPY column order. Only ordinary stored address
    // columns with the current fixed-width layout can use these directly.
    std::vector<std::optional<size_t>> networkOffsets;
    bool header = false;
    bool matchHeader = false;
    CopyColumnFlags forceQuote;
    CopyColumnFlags forceNotNull;
    CopyColumnFlags forceNull;
    std::vector<std::string> columnNames;
    char delimiter = '\t';
    char quote = '"';
    char escape = '"';
    std::string nullMarker = "\\N";
    std::optional<std::string> defaultMarker;
    bool ignoreConversionErrors = false;
    uint64_t rejectLimit = 0;
    CopyVerbosity verbosity = CopyVerbosity::Default;
    std::string sqlState;
    std::string error;
};

struct CopyInputField {
    std::optional<std::string> value;
    bool useDefault = false;
};
using CopyFields = std::vector<CopyInputField>;

class PreparedQueryCursor;
struct ExprValue;

CopyPlan parseCopyPlan(const std::string& sql);
void bindCopyPredicate(CopyPlan&, StorageEngine&, const Session&, const TableSchema&, bool temporary);
bool bindCopyQueryColumns(CopyPlan&, const PreparedQueryCursor&);
void formatCopyQueryRow(std::string&, const Session&, const CopyPlan&,
                        const std::vector<ExprValue>&);
void copyError(CopyPlan&, std::string sqlState, std::string message);
void copyUnsupported(CopyPlan&, const std::string& feature);
bool selectCopyColumns(CopyPlan&, const TableSchema&);
bool bindCopyFlags(CopyPlan&, const std::function<bool(const std::string&)>& columnExists);
bool hasCopyDefaultMarker(const CopyFields&);
void appendCopyOutputField(std::string& output, const std::string& value, bool isNull,
                           const CopyPlan&, bool singleColumn, bool forceQuote = false);
void formatCopyTableRow(std::string& output, StorageEngine&, Session&, const CopyPlan&,
                        const TableSchema&, uint32_t pageId, uint16_t slotId,
                        const char* data, size_t length);

struct CopyRowCount {
    size_t rows = 0;
    uint64_t rejectedRows = 0;
};

// The caller owns the transaction and rolls back the statement on any error.
// Only conversion rejects explicitly marked by the storage engine may continue.
class CopyRowWriter {
public:
    CopyRowWriter(StorageEngine&, const std::string& database, const CopyPlan&, const TableSchema&);
    ~CopyRowWriter() { abortStatement(); }
    CopyRowWriter(const CopyRowWriter&) = delete;
    CopyRowWriter& operator=(const CopyRowWriter&) = delete;
    void beginStatement();
    void finishStatement();
    void abortStatement();
    void insert(CopyFields&, uint64_t lineNumber, CopyRowCount&,
                const std::function<void(const std::string&)>& notice,
                std::exception_ptr fieldError = {});
private:
    StorageEngine& engine;
    const std::string& database;
    const CopyPlan& plan;
    const TableSchema& table;
    std::vector<StorageEngine::CopyInputOrder::Field> copyColumns;
    bool hasNumericInput = false;
    std::shared_ptr<LocalExpressionSyntax> domainSyntax;
    std::map<size_t, std::string> copyTableChecks;
    bool ownsCommand = false;
    StorageEngine::InsertBatchSchema batchSchema{true};
};

// A physical newline can be escaped, and both escapes and CRLF pairs
// can span buffers. Only unfinished records need an owned copy.
class CopyTextInput {
public:
    using Insert = std::function<void(CopyFields&, uint64_t)>;
    explicit CopyTextInput(const CopyPlan& plan) : plan_(plan) {
        fields_.reserve(plan.columnIndexes.size());
    }
    void consume(const std::vector<uint8_t>& bytes, const Insert& insert);
    void finish(const Insert& insert);
    bool done() const { return done_; }

private:
    enum class Eol { Unknown, Lf, Cr, CrLf };
    void endLine(std::string_view tail, Eol style, const Insert& insert);
    void decode(std::string_view record, const Insert& insert);
    void consumeDecoded(std::string_view bytes, const Insert& insert);

    const CopyPlan& plan_;
    CopyInputDecoder decoder_;
    CopyFields fields_;
    std::string pending_;
    uint64_t lineNumber_ = 0;
    Eol eol_ = Eol::Unknown;
    bool pendingCr_ = false;
    bool escaped_ = false;
    bool marker_ = false;
    bool done_ = false;
};

// Decode CSV records independently of CopyData boundaries. A pending quote,
// escape or carriage return may need the first byte of the next payload.
class CopyCsvInput {
public:
    explicit CopyCsvInput(const CopyPlan& plan) : plan_(plan), header_(plan.header) {
        fields_.reserve(plan.columnIndexes.size());
    }

    template<class Bytes, class Insert>
    void consume(const Bytes& bytes, Insert&& insert) {
        if (bytes.empty()) return;
        static_assert(sizeof(*bytes.data()) == 1, "CSV requires a contiguous byte buffer");
        std::string_view input(reinterpret_cast<const char*>(bytes.data()), bytes.size());
        if (!plan_.encoding) return consumeDecoded(input, insert);
        while (!input.empty()) {
            const auto decoded = decoder_.next(plan_.encoding, input);
            if (!decoded.empty()) consumeDecoded(decoded, insert);
        }
    }

private:
    template<class Insert>
    void consumeDecoded(std::string_view bytes, Insert& insert) {
        const auto* next = bytes.data();
        const auto* end = next + bytes.size();
        while (next != end) {
            const char ch = *next++;
            if (pendingCr_) {
                pendingCr_ = false;
                endLine(ch == '\n' ? Eol::CrLf : Eol::Cr, insert);
                if (ch == '\n') continue;
            }
            if (pendingEscape_) {
                pendingEscape_ = false;
                if (ch == plan_.quote || ch == plan_.escape) {
                    countBytes(1);
                    field_.push_back(ch);
                    continue;
                }
                settleEscape();
            }
            if (!inQuote_ && ch == '\n') {
                endLine(Eol::Lf, insert);
                continue;
            }
            if (!inQuote_ && ch == '\r') {
                pendingCr_ = true;
                continue;
            }

            if (plan_.verbosity == CopyVerbosity::Verbose && inQuote_ &&
                ch == (eol_ == Eol::Lf ? '\n' : '\r')) {
                ++lineNumber_;
            }
            countBytes(1);
            if (inQuote_ && ch == plan_.escape) {
                pendingEscape_ = true;
            } else if (ch == plan_.quote) {
                inQuote_ = !inQuote_;
                quoted_ = true;
            } else if (!inQuote_ && ch == plan_.delimiter) {
                endField();
            } else {
                // The parser sees UTF8, so ASCII syntax always starts a new
                // character. Stop even if a field continues in the next buffer.
                const char* start = next - 1;
                const char special = inQuote_ ? plan_.escape : plan_.delimiter;
                while (next != end && *next != special && *next != plan_.quote &&
                       *next != '\r' && *next != '\n') ++next;
                const size_t length = static_cast<size_t>(next - start);
                countBytes(length - 1);
                field_.append(start, length);
            }
        }
    }

public:
    template<class Insert>
    void finish(Insert&& insert) {
        decoder_.finish();
        if (pendingCr_) {
            endLine(Eol::Cr, insert);
        } else {
            if (pendingEscape_) settleEscape();
            if (inQuote_ && (!header_ || plan_.matchHeader))
                throw DbError("22P04", "unterminated CSV quoted field");
            if (recordBytes_ != 0 || (header_ && plan_.matchHeader)) endRecord(insert);
        }
    }

private:
    enum class Eol { Unknown, Lf, Cr, CrLf };

    void countBytes(size_t count) {
        if (count > kMaxCopyRecordBytes - recordBytes_)
            throw DbError("54000", "COPY input row exceeds 16 MiB limit");
        recordBytes_ += count;
    }

    void settleEscape() {
        if (plan_.escape == plan_.quote) inQuote_ = false;
        else field_.push_back(plan_.escape);
    }

    void endField() {
        if (!plan_.encoding && !validUtf8(field_))
            throw DbError("22021", "invalid byte sequence for encoding UTF8 in CSV data");
        if (!header_ || plan_.matchHeader) {
            const size_t index = fields_.size();
            if (index == plan_.columnIndexes.size())
                throw DbError("22P04", "extra data after last expected CSV column");
            const bool isNull = field_ == plan_.nullMarker &&
                (quoted_ ? (!header_ && plan_.forceNull.contains(index))
                         : (header_ || !plan_.forceNotNull.contains(index)));
            if (isNull) fields_.push_back({std::nullopt});
            else if (!header_ && !quoted_ && plan_.defaultMarker && field_ == *plan_.defaultMarker)
                fields_.push_back({std::nullopt, true});
            else fields_.push_back({std::move(field_)});
        }
        field_.clear();
        quoted_ = false;
    }

    template<class Insert>
    void endLine(Eol eol, Insert& insert) {
        if (eol_ != Eol::Unknown && eol_ != eol)
            throw DbError("22P04", "inconsistent line endings in CSV data");
        eol_ = eol;
        endRecord(insert);
    }

    template<class Insert>
    void endRecord(Insert& insert) {
        // The original file reader ignored blank physical lines.
        if (plan_.legacyFile && !quoted_ && fields_.empty() &&
            field_.find_first_not_of(" \t") == std::string::npos) {
            field_.clear();
            recordBytes_ = 0;
            return;
        }
        endField();
        if (!header_ || plan_.matchHeader) {
            if (fields_.size() != plan_.columnIndexes.size() &&
                (header_ || (!plan_.ignoreConversionErrors &&
                    (!plan_.defaultMarker || !hasCopyDefaultMarker(fields_))))) {
                throw DbError("22P04", "missing data for expected CSV column");
            }
        }
        if (header_ && plan_.matchHeader &&
            !std::equal(fields_.begin(), fields_.end(), plan_.columnNames.begin(),
                [](const auto& field, const auto& column) { return field.value == column; }))
            throw DbError("22P04", "CSV header does not match selected column names");
        ++lineNumber_;
        if (!header_) insert(fields_, lineNumber_);
        header_ = false;
        fields_.clear();
        recordBytes_ = 0;
    }

    const CopyPlan& plan_;
    CopyInputDecoder decoder_;
    bool header_;
    bool inQuote_ = false;
    bool quoted_ = false;
    bool pendingEscape_ = false;
    bool pendingCr_ = false;
    size_t recordBytes_ = 0;
    uint64_t lineNumber_ = 0;
    Eol eol_ = Eol::Unknown;
    CopyFields fields_;
    std::string field_;
};

} // namespace dbms
