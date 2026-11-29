#include "expression/BitwiseOperator.h"
#include "expression/ExprEvaluator.h"
#include "parser/parser.h"

#include <cassert>
#include <iostream>
#include <limits>

using namespace dbms;

int main() {
    TypeRegistry::instance().bootstrap();
    SQLParser parser;
    ExprEvaluator evaluator;
    const auto evaluate = [&](const std::string& expression) {
        const auto query = parser.parse("SELECT " + expression);
        assert(query.isValid());
        const auto* select = dynamic_cast<const SelectStmt*>(query.stmt.get());
        assert(select && select->selectList.size() == 1);
        return evaluator.eval(select->selectList.front().expr.get(), RowContext{});
    };
    assert(evaluate("~ 1 + 2").value == "-4");
    assert(evaluate("3 & 5").value == "1");
    assert(evaluate("3::smallint # 1::bigint").typeName == "bigint");
    assert(evaluate("NULL::smallint | 1::bigint").isNull);
    assert(evaluate("32767::smallint << 1").value == "-2");
    assert(evaluate("(-3)::bigint >> 1").value == "-2");
    assert(evaluate("(-9223372036854775808)::bigint # (-1)::bigint").value == "9223372036854775807");

    // These counts match the reference server on x86-64. Implement them in
    // unsigned arithmetic so the engine never executes an invalid C++ shift.
    assert(bitwise::apply("<<", 1, 32, 16) == 1);
    assert(bitwise::apply("<<", 1, 16, 16) == 0);
    assert(bitwise::apply("<<", 1, -1, 64) == std::numeric_limits<int64_t>::min());
    for (auto bits : {16u, 32u, 64u}) {
        assert(bitwise::apply(">>", -3, 64, bits) == -3);
        assert(bitwise::apply(">>", -3, -1, bits) == -1);
    }
    std::cout << "[integer bitwise operators] passed\n";
}
