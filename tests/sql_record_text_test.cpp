#include "common/SqlRecordText.h"

#include <iostream>
#include <stdexcept>

using dbms::sql_record_text::Fields;
using dbms::sql_record_text::parse;
using dbms::sql_record_text::render;
using dbms::sql_record_text::scan;

int main() {
    size_t controls = 0;
    const auto check = [&](bool success, const char* label) {
        if (!success) throw std::runtime_error(label);
        ++controls;
    };
    const Fields samples{std::nullopt, std::string{}, "NULL", "with spaces ", "\tab,c\t",
                          "a\"b", "x\\", "x\\\\", "café 汉", "(2,\"nested value\")", "123"};
    for (const auto& x : samples) for (const auto& y : samples) {
        const Fields fields{x, y};
        check(parse(render(fields), 2) == fields, "escaped record did not round-trip");
    }
    check(parse("()", 0) == Fields{}, "zero-field record");
    check(parse("()", 1) == Fields{std::nullopt}, "NULL sole field");
    check(parse("(\"\")", 1) == Fields{std::string{}}, "empty sole field");
    check(parse(" (1, hand written )\t", 2) == Fields{"1", " hand written "}, "unquoted field spaces");
    check(parse("(1,\"old\\x\\\\\")", 2, true) == Fields{"1", "old\\x\\\\"},
          "old literal backslashes are not new escape sequences");
    check(parse("(1,\"new\\\\x\\\\\\\\\")", 2) == Fields{"1", "new\\x\\\\"},
          "new doubled backslashes decode to their original lengths");
    for (const auto* invalid : {"(1)", "(1,2,3)", "(1,2)surplus", "(1,\"abc)", "(1,2\\)", "1,2)"})
        check(!parse(invalid, 2), "invalid delimiters or field count were accepted");
    Fields visited;
    const auto collect = [&](size_t i, std::optional<std::string> field) {
        if (i != visited.size()) throw std::runtime_error("field input order");
        visited.push_back(std::move(field));
    };
    check(!scan("(32)", 2, collect) && visited == Fields{"32"},
          "earlier fields must be visible before a missing-field error");
    visited.clear();
    check(!scan("(32,\"unfinished)", 2, collect) && visited == Fields{"32"},
          "an unfinished field must not reach its input converter");
    visited.clear();
    check(scan("(a\\,b,)", 2, collect) && visited == Fields{"a,b", std::nullopt},
          "unquoted escape and absent field reach the converter distinctly");
    std::cout << "SQL_RECORD_TEXT_COMPLETE " << controls << '\n';
}
