// PostgreSQL E'...' escape string parsing and quote_literal round trips.

#include "expression/expr_helper.h"
#include "parser/parser.h"

#include <cassert>
#include <iostream>
#include <string>

using namespace dbms;

static std::string evaluate(const std::string& expression) {
    const ExprEvalResult result = ExprHelper::evalString(expression, {});
    assert(result.ok && !result.isNull);
    return result.value;
}

int main() {
    assert(evaluate(R"(E'a\\b')") == "a\\b");
    assert(evaluate(R"(e'line\nnext')") == "line\nnext");
    assert(evaluate(R"(E'it\'s')") == "it's");
    assert(evaluate(R"(E'\x41\101')") == "AA");
    assert(evaluate(R"('a\\b')") == "a\\\\b");

    assert(evaluate(R"(E'\uD83D\uDE00')") == "😀");
    assert(evaluate(R"(U&'!96ea!+01f600' UESCAPE '!')") == "雪😀");
    assert(evaluate("E'\\xE2'\n'\\x82\\xAC'") == "€");
    const auto identifier = SQLParser::tokenize(R"(U&"order!0022id" UESCAPE '!')");
    assert(identifier == std::vector<std::string>{R"("order""id")"});

    for (const auto& [literal, state] : std::vector<std::pair<std::string, std::string>>{
             {R"(E'\u12')", "22025"}, {R"(E'\x00')", "22021"},
             {R"(U&'\D800')", "42601"}}) {
        const auto parsed = SQLParser{}.parse("SELECT " + literal);
        assert(!parsed.error.empty() && parsed.sqlState == state);
    }

    const std::string quoted = evaluate(R"(quote_literal(E'a\\b'))");
    assert(quoted == R"(E'a\\b')");
    assert(evaluate(quoted) == "a\\b");

    std::cout << "[ESCAPE STRING] all passed" << std::endl;
    return 0;
}
