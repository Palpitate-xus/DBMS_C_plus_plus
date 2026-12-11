#include "common/SqlArrayText.h"

#include <iostream>
#include <stdexcept>

using dbms::DbError;
using dbms::sql_array_text::parse;
using dbms::sql_array_text::subscript;

int main() {
    size_t controls = 0;
    const auto expect = [&](const std::string& input, const std::vector<int32_t>& indexes,
                            size_t offset, std::optional<std::string> value) {
        const auto found = subscript(input,indexes);
        if (!found || found->offset != offset || found->value != value)
            throw std::runtime_error("wrong element of " + input);
        ++controls;
    };
    const auto noMatch = [&](const std::string& input, const std::vector<int32_t>& indexes) {
        if (subscript(input,indexes)) throw std::runtime_error("unexpected match in " + input);
        ++controls;
    };
    const auto error = [&](const std::string& input, const std::vector<int32_t>& indexes, const char* state) {
        const auto check = [&](auto&& decode) {
            try { decode(); }
            catch (const DbError& actual) {
                if (actual.sqlState() == state) { ++controls; return; }
                throw;
            }
            throw std::runtime_error("invalid array accepted: " + input);
        };
        check([&] { (void)parse(input); });
        check([&] { (void)subscript(input,indexes); });
    };

    const std::string tokens = R"array({ null, "NULL", "",\NULL,"comma, brace} and \"quote\"", c\,d ,\ ,"café\\漢", spaced words  })array";
    expect(tokens,{1},0,std::nullopt);
    expect(tokens,{2},1,"NULL");
    expect(tokens,{3},2,"");
    expect(tokens,{4},3,"NULL");
    expect(tokens,{5},4,"comma, brace} and \"quote\"");
    expect(tokens,{6},5,"c,d");
    expect(tokens,{7},6," ");
    expect(tokens,{8},7,"café\\漢");
    expect(tokens,{9},8,"spaced words");
    const auto materialized = parse(tokens);
    if (materialized.dimensions.size()!=1 || materialized.dimensions[0].length!=9 ||
        materialized.body != R"array({NULL,"NULL","","NULL","comma, brace} and \"quote\"","c,d"," ","café\\漢","spaced words"})array")
        throw std::runtime_error("full parsing changed canonical array text");
    ++controls;

    const std::string matrix = " [-2:-1][+03:+04] = {{a,NULL},{c,d}} ";
    expect(matrix,{-2,3},0,"a");
    expect(matrix,{-2,4},1,std::nullopt);
    expect(matrix,{-1,3},2,"c");
    expect(matrix,{-1,4},3,"d");
    noMatch(matrix,{-3,4});
    noMatch(matrix,{-2,5});
    noMatch(matrix,{-2});
    noMatch(matrix,{-1,4,1});
    noMatch(matrix,{});
    noMatch("{}",{1});
    noMatch("{{},{}}",{2,1});
    expect("[-2147483648:-2147483648]={edge}",{-2147483647-1},0,"edge");
    noMatch("[-2147483648:-2147483648]={edge}",{2147483647});
    expect("{{{{{{a,b}}}}}}",{1,1,1,1,1,2},1,"b");

    // Do not return the early match if the later fields are malformed.
    error("{a,\"unterminated}",{1},"22P02");
    error("{a,b,}",{1},"22P02");
    error("{a,,b}",{1},"22P02");
    error("{a,\"b\"suffix}",{1},"22P02");
    error("{{a,b},{c}}",{1,1},"22P02");
    error("{{a,b},c}",{1,1},"22P02");
    error(std::string("{a,\\\0b}",7),{1},"22P02");
    error(std::string("{{a,b},{c,\\\0d}}",15),{1,1},"22P02");
    error("[0:3]={a,b}",{0},"22P02");
    error("[0:1]={a,b}trailing",{99},"22P02");
    error("[4:3]={}",{4},"2202E");
    error("[2147483647:2147483647]={a}",{2147483647},"54000");
    error("[-2147483648:0]={a}",{0},"54000");
    error("{{{{{{{a}}}}}}}",{1,1,1,1,1,1},"54000");
    std::cout << "Array subscript parser checks passed: " << controls << '\n';
}
