#include "commands/CopyFile.h"
#include "commands/CopyBinary.h"

#include "expression/prepared_query_execution.h"
#include "process/OutputCapture.h"
#include "utils/Session.h"

#include <istream>
#include <ostream>

namespace dbms {

void bindCopyFileColumns(CopyPlan& plan, const TableSchema& table, StorageEngine& engine, const std::string& database) {
    if (!selectCopyColumns(plan, table)) throw DbError(plan.sqlState, plan.error);
    if (plan.binary && !bindBinaryCopyTable(plan, table, engine, database))
        throw DbError(plan.sqlState, plan.error);
    for (const auto index : plan.columnIndexes)
        plan.columnNames.push_back(table.cols[index].dataName);
    const auto exists = [&](const std::string& name) {
        for (size_t i = 0; i < table.len(); ++i)
            if (table.cols[i].dataName == name) return true;
        return false;
    };
    if (!bindCopyFlags(plan, exists)) throw DbError(plan.sqlState, plan.error);
}

CopyRowCount importCopyFile(std::istream& input, StorageEngine& engine, Session& session,
                            const CopyPlan& plan, const TableSchema& table) {
    CopyRowCount count;
    CopyRowWriter writer(engine, session.currentDB, plan, table);
    const auto insert = [&](CopyFields& fields, uint64_t line) {
        checkForQueryInterrupt();
        writer.insert(fields, line, count, emitNotice);
    };

    // An input block can end inside a UTF-8 character, a quoted newline,
    // a doubled quote, a text escape or a CRLF pair.
    std::vector<uint8_t> bytes(64 * 1024);
    std::optional<CopyCsvInput> csv;
    std::optional<CopyTextInput> text;
    std::optional<CopyBinaryInput> binary;
    if (plan.binary) binary.emplace(plan, &writer);
    else if (plan.csv) csv.emplace(plan);
    else text.emplace(plan);
    writer.beginStatement();
    while (input) {
        checkForQueryInterrupt();
        input.read(reinterpret_cast<char*>(bytes.data()), bytes.size());
        if (input.bad() || (input.fail() && !input.eof()))
            throw DbError("58030", "could not read COPY input file");
        const size_t size = static_cast<size_t>(input.gcount());
        if (!size) break;
        bytes.resize(size);
        if (binary) binary->consume(bytes, insert);
        else if (csv) csv->consume(bytes, insert);
        else {
            text->consume(bytes, insert);
            if (text->done()) break;
        }
    }
    if (binary) binary->finish();
    else if (csv) csv->finish(insert);
    else text->finish(insert);
    writer.finishStatement();
    return count;
}

template<class Produce>
static size_t writeCopyFile(std::ostream& output, const CopyPlan& plan, Produce produce) {
    validateCopyOutputEncoding(plan);
    std::string record;
    const auto writeRecord = [&] {
        if (record.size() > kMaxCopyRecordBytes)
            throw DbError("54000", "COPY output row exceeds 16 MiB limit");
        if (!plan.binary) record.push_back('\n');
        if (!output.write(record.data(), record.size()))
            throw DbError("58030", "could not write COPY output file");
    };
    if (plan.binary) {
        record = binaryCopyHeader;
        writeRecord();
    } else if (plan.header) {
        for (size_t i = 0; i < plan.columnNames.size(); ++i) {
            if (i) record.push_back(plan.delimiter);
            appendCopyOutputField(record, plan.columnNames[i], false, plan,
                                  plan.columnNames.size() == 1);
        }
        writeRecord();
    }
    const size_t rows = produce(record, writeRecord);
    if (plan.binary) {
        record = binaryCopyTrailer;
        writeRecord();
    }
    return rows;
}

size_t exportCopyQueryFile(std::ostream& output, Session& session,
                           const CopyPlan& plan, PreparedQueryCursor& cursor) {
    return writeCopyFile(output, plan, [&](std::string& record, const auto& writeRecord) {
        size_t rows = 0;
        std::vector<ExprValue> row;
        while (cursor.next(row)) {
            checkForQueryInterrupt();
            formatCopyQueryRow(record, session, plan, row);
            writeRecord();
            ++rows;
        }
        cursor.close();
        return rows;
    });
}

size_t exportCopyFile(std::ostream& output, StorageEngine& engine, Session& session,
                      const CopyPlan& plan, const TableSchema& table) {
    return writeCopyFile(output, plan, [&](std::string& record, const auto& writeRecord) {
        size_t rows = 0;
        const bool scanned = engine.forEachRow(session.currentDB, plan.physicalTable,
            [&](uint32_t pageId, uint16_t slotId, const char* data, size_t length) {
                checkForQueryInterrupt();
                formatCopyTableRow(record, engine, session, plan, table, pageId, slotId, data, length);
                writeRecord();
                ++rows;
            });
        if (!scanned) throw DbError("58030", "COPY TO failed while exporting rows");
        return rows;
    });
}

} // namespace dbms
