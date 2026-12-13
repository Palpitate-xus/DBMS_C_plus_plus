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
    plan.columnTypeOids = {20, 25, 17};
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
    plan.columnTypeOids = {1007};
    const auto array = [&](std::initializer_list<uint32_t> words) {
        bytes = binaryCopyHeader;
        bytes.append("\0\1", 2);
        word(4 * words.size());
        for (const auto value : words) word(value);
        bytes += binaryCopyTrailer;
    };
    // Never reserve space based on a claimed element count or byte length.
    array({1, 0, 23, 134217727, 1});
    reject(bytes, "08P01");
    array({1, 0, 23, 134217728, 1});
    reject(bytes, "54000");
    array({1, 0, 23, 1, INT32_MAX, 4, 0});
    reject(bytes, "54000");
    array({1, 0, 23, 1, 1, INT32_MAX});
    reject(bytes, "22P03");
    array({1, 0, 23, 1, 1, 0});
    reject(bytes, "08P01");
    array({0, 0, 9999});
    reject(bytes, "42804");
    array({2, 1, 10000, 1, 0x80000000, 2, 0, 4, 0x80000000, UINT32_MAX});
    CopyBinaryInput input(plan);
    size_t rows = 0;
    for (const unsigned char byte : bytes)
        input.consume({byte}, [&](CopyFields& fields, uint64_t line) {
            check(fields.size() == 1 && ++rows == line);
            check(fields[0].value == "[-2147483648:-2147483648][0:1]={{-2147483648,NULL}}");
        });
    input.finish();
    check(rows == 1);
    // Each of these two numeric arrays would fit separately. Combined they
    // exceed the decoded budget even though their wire data is only 204 KiB.
    plan.columnTypeOids = {1231, 1231};
    bytes = binaryCopyHeader;
    bytes.append("\0\2", 2);
    for (int col = 0; col < 2; ++col) {
        word(20 + 8500 * 12);
        word(1);
        word(0);
        word(1700);
        word(8500);
        word(1);
        for (int i = 0; i < 8500; ++i) {
            word(8);
            word(0);
            word(1000);
        }
    }
    bytes += binaryCopyTrailer;
    reject(bytes, "54000");
    std::cout << "Binary COPY passed " << checks << " checks\n";
}
