#include "commands/CopyFormat.h"

#include <iostream>
#include <random>

int main() {
    using namespace dbms;
    CopyPlan plan;
    plan.delimiter = '|';
    size_t checks = 0;
    const auto expect = [&](const std::string& input, const std::string& expected,
                            bool force = false, bool null = false) {
        // Every call appends to the preceding columns in a reused row.
        std::string actual = "prefix|";
        appendCopyOutputField(actual, input, null, plan, true, force);
        if (actual != "prefix|" + expected)
            throw std::runtime_error("COPY field mismatch at " + std::to_string(checks));
        ++checks;
    };

    // Check every transition around a short scalar run and a long plain span.
    const std::string specials("\b\f\n\r\t\v\\|\0", 9);
    const std::string escapes[] = {"\\b", "\\f", "\\n", "\\r", "\\t", "\\v", "\\\\", "\\|", "\\000"};
    std::mt19937 random(186);
    for (size_t size : {0, 1, 7, 8, 15, 16, 17, 31, 32, 33, 63, 64, 65, 8192}) {
        for (size_t i = 0; i < specials.size(); ++i) {
            std::string plain(size, 'x');
            expect(plain + specials[i] + plain, plain + escapes[i] + plain);
        }
        for (unsigned period : {1, 2, 7, 16, 32, 257}) {
            std::string input, expected;
            for (size_t j = 0; j < size; ++j) {
                if (random() % period == 0) {
                    const auto i = random() % specials.size();
                    input += specials[i];
                    expected += escapes[i];
                } else {
                    input += "京";
                    expected += "京";
                }
            }
            expect(input, expected);
        }
    }
    expect("", "\\N", false, true);
    plan.csv = true;
    plan.nullMarker = "nil";
    plan.escape = '!';
    expect("nil", "\"nil\"");
    expect("", "nil", false, true);
    expect("\\.", "\"\\.\"");
    expect("!", "!");
    expect("!", "\"!!\"", true);
    expect("a|b!\"c", "\"a|b!!!\"c\"");
    for (size_t size = 0; size <= 65; ++size) {
        std::string prefix(size, 'x');
        expect(prefix, prefix);
        for (char ch : std::string("\n\r|"))
            expect(prefix + ch, "\"" + prefix + ch + "\"");
        expect(prefix + '\0' + "z", prefix + '\0' + "z");
        expect(prefix + '\0' + "\"", "\"" + prefix + '\0' + "!\"\"");
    }
    std::cout << "COPY output passed " << checks << " checks\n";
}
