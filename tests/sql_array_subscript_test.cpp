#include "common/SqlArrayText.h"

#include <iostream>
#include <stdexcept>

using dbms::DbError;
using dbms::sql_array_text::mapElements;
using dbms::sql_array_text::parse;
using dbms::sql_array_text::parseFlat;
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
        check([&] { (void)mapElements(input, [](std::string&) {}); });
        check([&] { (void)parseFlat(input); });
    };
    const auto flatExpected = [&](const std::string& input, const std::vector<dbms::sql_array_text::Dimension>& shape,
                                  const std::vector<std::optional<std::string>>& expected) {
        const auto decoded = parseFlat(input);
        const auto hasNull = std::any_of(expected.begin(), expected.end(), [](const auto& item) { return !item; });
        if (decoded.dimensions != shape || decoded.hasNull != hasNull || decoded.elements.size() != expected.size())
            throw std::runtime_error("wrong flat shape of " + input);
        for (size_t i = 0; i < expected.size(); ++i)
            if (decoded.elements[i].isNull() != !expected[i] || decoded.elements[i].decode() != expected[i])
                throw std::runtime_error("wrong flat element of " + input);
        ++controls;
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
    flatExpected(tokens, {{1,9}}, {std::nullopt,"NULL","","NULL","comma, brace} and \"quote\"",
                                  "c,d"," ","café\\漢","spaced words"});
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
    flatExpected(matrix, {{-2,2},{3,2}}, {"a",std::nullopt,"c","d"});
    flatExpected("{}", {}, {});
    flatExpected("{{},{}}", {}, {});
    flatExpected("{{{{{{a,b}}}}}}", {{1,1},{1,1},{1,1},{1,1},{1,1},{1,2}}, {"a","b"});
    if (mapElements(matrix, [](std::string& element) { element += ','; }) !=
        R"array([-2:-1][3:4]={{"a,",NULL},{"c,","d,"}})array")
        throw std::runtime_error("element mapping lost dimensions or NULL");
    if (mapElements(R"array({NULL,"NULL",""})array", [](std::string& element) { element += 'x'; }) != "{NULL,NULLx,x}")
        throw std::runtime_error("element mapping confused SQL NULL and literal text");
    if (mapElements("{{},{}}", [](std::string&) { throw std::runtime_error("unexpected empty-array member"); }) != "{}")
        throw std::runtime_error("element mapping changed the empty array");
    controls += 3;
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
