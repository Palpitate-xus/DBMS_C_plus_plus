#include "commands/CopyFile.h"

#include "process/OutputCapture.h"
#include "utils/Session.h"

#include <istream>
#include <ostream>

namespace dbms {

void bindCopyFileColumns(CopyPlan& plan, const TableSchema& table) {
    if (!selectCopyColumns(plan, table)) throw DbError(plan.sqlState, plan.error);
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
    // a doubled quote or a CRLF pair. Only the decoder ends a CSV record.
    std::vector<uint8_t> bytes(64 * 1024);
    CopyCsvInput csv(plan);
    CopyFields fields;
    std::string record;
    uint64_t line = 0;
    const auto insertText = [&] {
        std::string error;
        if (!decodeCopyTextRecord(std::move(record), plan, fields, error))
            throw DbError("22P04", std::move(error));
        record.clear();
        insert(fields, ++line);
    };
    while (input) {
        checkForQueryInterrupt();
        input.read(reinterpret_cast<char*>(bytes.data()), bytes.size());
        if (input.bad() || (input.fail() && !input.eof()))
            throw DbError("58030", "could not read COPY input file");
        const size_t size = static_cast<size_t>(input.gcount());
        if (!size) break;
        if (plan.csv) {
            bytes.resize(size);
            csv.consume(bytes, insert);
        } else {
            for (size_t i = 0; i < size; ++i) {
                if (bytes[i] == '\n') insertText();
                else {
                    if (record.size() == kMaxCopyRecordBytes)
                        throw DbError("54000", "COPY input row exceeds 16 MiB limit");
                    record.push_back(static_cast<char>(bytes[i]));
                }
            }
        }
    }
    if (plan.csv) csv.finish(insert);
    else if (!record.empty()) insertText();
    return count;
}

size_t exportCopyFile(std::ostream& output, StorageEngine& engine, Session& session,
                      const CopyPlan& plan, const TableSchema& table) {
    std::string record;
    const auto writeRecord = [&] {
        if (record.size() > kMaxCopyRecordBytes)
            throw DbError("54000", "COPY output row exceeds 16 MiB limit");
        record.push_back('\n');
        if (!output.write(record.data(), record.size()))
            throw DbError("58030", "could not write COPY output file");
    };
    if (plan.header) {
        for (size_t i = 0; i < plan.columnNames.size(); ++i) {
            if (i) record.push_back(plan.delimiter);
            appendCopyOutputField(record, plan.columnNames[i], false, plan,
                                  plan.columnNames.size() == 1);
        }
        writeRecord();
    }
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
}

} // namespace dbms
