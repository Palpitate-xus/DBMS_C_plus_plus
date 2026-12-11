#include "executor/PreparedIntegerReduction.h"

#include <cassert>
#include <iostream>

using namespace dbms;
using namespace dbms::integer_reduction_detail;

int main() {
    const __int128 top = (static_cast<__int128>(1) << 126) - 1;
    assert(decimal(top * 2 + 1) == "170141183460469231731687303715884105727");
    assert(decimal(-top * 2 - 2) == "-170141183460469231731687303715884105728");
    assert(decimal(INT64_MIN) == "-9223372036854775808");
    assert(decimal(static_cast<__int128>(INT64_MAX) + 1) == "9223372036854775808");

    State positive{static_cast<__int128>(INT64_MAX) * INT64_MAX, INT64_MAX};
    assert(average(positive) == "9223372036854775807");
    State negative{static_cast<__int128>(INT64_MIN) * INT64_MAX, INT64_MAX};
    assert(average(negative) == "-9223372036854775808");
    assert(average({-2, 4}) == "-0.50000000000000000000");
    assert(average({-1, 3}) == "-0.33333333333333333333");
    assert(exactSum({static_cast<__int128>(INT64_MAX) + INT64_MAX, 2}, false) ==
        "18446744073709551614");
    assert(exactSum({INT64_MIN, 1}, true) == "-9223372036854775808");

    try { positive.increment(); assert(false); }
    catch (const DbError& error) { assert(error.sqlState() == "22003"); }
    try { (void)exactSum(negative, true); assert(false); }
    catch (const DbError& error) { assert(error.sqlState() == "22003"); }

    std::cout << "exact integer reductions preserve full signed range, count and mean\n";
}
