#include "commands/CopyBinary.h"

#include <iostream>

int main() {
    using namespace dbms;
    size_t checks = 0;
    const auto check = [&](bool ok) {
        if (!ok) throw std::runtime_error("binary COPY check failed at " + std::to_string(checks));
        ++checks;
    };
    CopyPlan plan;
    plan.binary = true;
    plan.binaryTypes = {20, 25, 17};
    std::string bytes(binaryCopyHeader);
    bytes.back() = 3;
    bytes += "ext";
    const auto word = [&](uint32_t v) {
        for (int n = 24; n >= 0; n -= 8) bytes.push_back(static_cast<char>((v >> n) & 255));
    };
    bytes.append("\0\3", 2);
    word(8);
    word(0x80000000);
    word(0);
    word(0);
    word(2);
    bytes.append("\0\377", 2);
    bytes.append("\0\3", 2);
    word(UINT32_MAX);
    word(3);
    bytes.append("\xe4\xba\xac", 3);
    word(0);
    bytes += binaryCopyTrailer;
    for (size_t i = 0; i <= bytes.size(); ++i) {
        for (size_t j = i; j <= bytes.size(); ++j) {
            CopyBinaryInput input(plan);
            size_t rows = 0;
            const auto insert = [&](CopyFields& fields, uint64_t line) {
                check(fields.size() == 3 && ++rows == line);
                if (line == 1) {
                    check(fields[0].value == "-9223372036854775808");
                    check(fields[1].value == "");
                    check(fields[2].value == "\\x00ff");
                } else {
                    check(!fields[0].value);
                    check(fields[1].value == "\xe4\xba\xac");
                    check(fields[2].value == "\\x");
                }
            };
            auto a = bytes.begin() + i, b = bytes.begin() + j;
            input.consume({bytes.begin(), a}, insert);
            input.consume({a, b}, insert);
            input.consume({b, bytes.end()}, insert);
            input.finish();
            check(rows == 2);
        }
    }
    const auto reject = [&](const std::string& raw, const std::string& expected) {
        CopyBinaryInput input(plan);
        try {
            for (const unsigned char byte : raw)
                input.consume({byte}, [&](CopyFields&, uint64_t) { check(false); });
            input.finish();
            check(false);
        } catch (const DbError& error) {
            check(error.sqlState() == expected);
        }
    };
    // Neither of these lengths may allocate space based on untrusted input.
    bytes = binaryCopyHeader.substr(0, 15);
    word(INT32_MAX);
    reject(bytes, "22P04");
    bytes = binaryCopyHeader;
    bytes.append("\0\3", 2);
    word(INT32_MAX);
    reject(bytes, "54000");
    bytes.resize(binaryCopyHeader.size() + 2);
    word(8);
    word(0);
    word(0);
    word(kMaxCopyRecordBytes - 8);
    reject(bytes, "54000");
    std::cout << "Binary COPY passed " << checks << " checks\n";
}
