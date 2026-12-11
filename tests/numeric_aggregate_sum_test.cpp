#include "types/NumericAggregateSum.h"

#include <cassert>
#include <cstdint>
#include <iostream>
#include <limits>
#include <random>

using dbms::Numeric;
using dbms::NumericAggregateSum;

int main() {
    // Addends move the accumulator's bin range in both directions. Preserve
    // the last zero's display scale even when it doesn't occupy a bin.
    NumericAggregateSum aligned;
    aligned.add(Numeric("-0.00000000000000000001"));
    aligned.add(Numeric("999999999999999999.99999999999999999999"));
    aligned.add(Numeric("0.00000000000000000002"));
    aligned.add(Numeric("0.0000000000000000000000"));
    assert(aligned.sum().toString() == "1000000000000000000.0000000000000000000000");
    NumericAggregateSum right;
    right.add(Numeric("1000000000"));
    right.add(Numeric("-0.000000001"));
    right.add(Numeric("-0.000000000000000001"));
    assert(right.sum().toString() == "999999999.999999998999999999");
    NumericAggregateSum negative;
    negative.add(Numeric("-1000000000"));
    negative.add(Numeric("0.000000001"));
    negative.add(Numeric("0.000000000000000001"));
    assert(negative.sum().toString() == "-999999999.999999998999999999");

    const std::string huge(1000, '8');
    NumericAggregateSum wide;
    for (int i = 0; i < 4; ++i) wide.add(Numeric(huge));
    assert(wide.average().toString() == huge);
    bool range = false;
    try { (void)wide.sum(); } catch (const dbms::NumericRangeError&) { range = true; }
    assert(range);
    for (int i = 0; i < 4; ++i) wide.add(Numeric("-" + huge));
    wide.add(Numeric("0.0000000000"));
    assert(wide.sum().toString() == "0.0000000000");
    assert(wide.average().toString() == "0.00000000000000000000");

    NumericAggregateSum infinities;
    infinities.add(Numeric("-Infinity"));
    infinities.add(Numeric("0.12345"));
    assert(infinities.average().toString() == "-Infinity");
    infinities.add(Numeric("Infinity"));
    assert(infinities.sum().isNaN());
    NumericAggregateSum nan;
    nan.add(Numeric("NaN"));
    nan.add(Numeric("Infinity"));
    assert(nan.average().isNaN());

    std::mt19937 random(89801);
    for (int trial = 0; trial < 45; ++trial) {
        NumericAggregateSum sum;
        Numeric expected(0);
        for (int i = 0; i < 400; ++i) {
            const auto mantissa = static_cast<int64_t>(random()) - 2147483648LL;
            const int power = static_cast<int>(random() % 100) - 60;
            const Numeric value(std::to_string(mantissa) + "e" + std::to_string(power));
            const auto prior = sum.allocatedBytes();
            sum.add(value);
            assert(sum.allocatedBytes() >= prior && sum.allocatedBytes() < 4096);
            expected += value;
        }
        assert(sum.sum().toString() == expected.toString());
        assert(sum.average().toString() == (expected / Numeric(400)).toString());
    }
    assert(Numeric("1.00") == Numeric("1") && Numeric("-0.0") == Numeric("0"));
    assert(Numeric("0.00999") < Numeric("0.01") && Numeric("0.00101") > Numeric("0.001"));
    assert(Numeric("0") > Numeric("-0.000000001") && Numeric("-1.00001") < Numeric("-1.00"));
    assert((Numeric("0") + Numeric("-0.01")).toString() == "-0.01");
    assert((Numeric("-0.01") + Numeric("0")).toString() == "-0.01");
    assert(Numeric("Infinity") < Numeric("NaN") && Numeric("-Infinity") < Numeric("-9999"));
    std::cout << "exact numeric aggregate tests passed\n";
}
