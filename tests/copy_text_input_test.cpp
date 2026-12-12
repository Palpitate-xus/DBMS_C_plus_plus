#include "commands/CopyFormat.h"

#include <iostream>

int main() {
    using namespace dbms;
    CopyPlan plan;
    plan.header = plan.matchHeader = true;
    plan.columnIndexes = {0};
    plan.columnNames = {"name"};
    plan.defaultMarker = "auto";
    size_t checks = 0;
    const auto check = [&](bool ok) {
        if (!ok) throw std::runtime_error("COPY text check failed at " + std::to_string(checks));
        ++checks;
    };

    // Check every pair of cut positions, including empty buffers, a split
    // escaped newline, an empty field, and input after the end marker.
    const std::string data = "na\\155e\r\n\xc3\xa9\\\nz\r\n\r\n\\N\r\nauto\r\n\\.\r\nignored";
    for (size_t first = 0; first <= data.size(); ++first) {
        for (size_t second = first; second <= data.size(); ++second) {
            CopyTextInput input(plan);
            size_t rows = 0;
            const auto insert = [&](CopyFields& fields, uint64_t line) {
                check(line == rows + 2 && fields.size() == 1);
                auto& field = fields[0];
                check(field.useDefault == (rows == 3));
                if (rows == 0) check(field.value == "\xc3\xa9\nz");
                else if (rows == 1) check(field.value == "");
                else check(!field.value);
                ++rows;
            };
            auto a = data.begin() + first, b = data.begin() + second;
            input.consume({data.begin(), a}, insert);
            input.consume({a, b}, insert);
            input.consume({b, data.end()}, insert);
            input.finish(insert);
            check(rows == 4 && input.done());
        }
    }

    plan.header = plan.matchHeader = false;
    for (bool split : {false, true}) {
        for (size_t extra : {0, 1}) {
            std::vector<uint8_t> bytes(kMaxCopyRecordBytes + extra, 'a');
            if (!split) bytes.push_back('\r');
            CopyTextInput input(plan);
            size_t rows = 0;
            const auto insert = [&](CopyFields& fields, uint64_t line) {
                check(line == 1 && fields.at(0).value->size() == kMaxCopyRecordBytes);
                ++rows;
            };
            try {
                if (split) {
                    auto middle = bytes.begin() + bytes.size() / 2;
                    input.consume({bytes.begin(), middle}, insert);
                    input.consume({middle, bytes.end()}, insert);
                } else {
                    bytes.push_back('\n');
                    input.consume(bytes, insert);
                }
                input.finish(insert);
                check(extra == 0 && rows == 1);
            } catch (const DbError& error) {
                check(extra == 1 && rows == 0 && error.sqlState() == "54000");
            }
        }
    }
    std::cout << "COPY text input passed " << checks << " checks\n";
}
