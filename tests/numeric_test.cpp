#include "types/numeric.h"
#include <cassert>
#include <iostream>
#include <limits>
#include <string>
#include <utility>
#include <vector>

using dbms::Numeric;

static void test_basic_io() {
    assert(Numeric(0).toString() == "0");
    assert(Numeric(123).toString() == "123");
    assert(Numeric(-456).toString() == "-456");
    assert(Numeric(std::numeric_limits<int64_t>::min()).toString() ==
           "-9223372036854775808");
    assert(Numeric("123.45").toString() == "123.45");
    assert(Numeric("-0.0012300").toString() == "-0.0012300");
    assert(Numeric(".5").toString() == "0.5");
    assert(Numeric("00042.00").toString() == "42.00");
    assert(Numeric("1e3").toString() == "1000");
    assert(Numeric("1.25e3").toString() == "1250");
    assert(Numeric("1.2300e2").toString() == "123.00");
    assert(Numeric("-4.2E-3").toString() == "-0.0042");
    assert(Numeric(".5e+2").toString() == "50");
    assert(Numeric("5.e1").toString() == "50");
    assert((-Numeric(0)).toString() == "0");
    assert((-Numeric("0.000")).toString() == "0.000");
    assert(Numeric("NaN").toString() == "NaN");
    assert(Numeric("NAN").toString() == "NaN");
    assert(Numeric("Infinity").toString() == "Infinity");
    assert(Numeric("+INFINITY").toString() == "Infinity");
    assert(Numeric("-Infinity").toString() == "-Infinity");
    assert(Numeric("  1.25\t").toString() == "1.25");

    const std::vector<std::string> invalid = {
        "", "   ", "+", "-", ".", "1 2", "1 . 2", "e1", "1e",
        "1e+", "1e2e3"};
    for (const auto& input : invalid) {
        bool rejected = false;
        try {
            (void)Numeric(input);
        } catch (const std::invalid_argument&) {
            rejected = true;
        }
        assert(rejected);
    }
    bool exponentRangeRejected = false;
    try {
        (void)Numeric("1e999999999999999999999");
    } catch (const std::invalid_argument&) {
        exponentRangeRejected = true;
    }
    assert(exponentRangeRejected);
    std::cout << "[NUMERIC] basic I/O OK" << std::endl;
}

static void test_addition() {
    assert((Numeric("1.23") + Numeric("2.77")).toString() == "4.00");
    assert((Numeric("0.1") + Numeric("0.2")).toString() == "0.3");
    assert((Numeric("999.99") + Numeric("0.01")).toString() == "1000.00");
    assert((Numeric("-5") + Numeric("3")).toString() == "-2");
    assert((Numeric("-5") + Numeric("5")).toString() == "0");
    assert((Numeric("123.456") + Numeric("0")).toString() == "123.456");
    std::cout << "[NUMERIC] addition OK" << std::endl;
}

static void test_subtraction() {
    assert((Numeric("5") - Numeric("3")).toString() == "2");
    assert((Numeric("1.0") - Numeric("0.9")).toString() == "0.1");
    assert((Numeric("0.001") - Numeric("0.0001")).toString() == "0.0009");
    assert((Numeric("-3") - Numeric("-7")).toString() == "4");
    std::cout << "[NUMERIC] subtraction OK" << std::endl;
}

static void test_multiplication() {
    assert((Numeric("2") * Numeric("3")).toString() == "6");
    assert((Numeric("1.5") * Numeric("2.5")).toString() == "3.75");
    assert((Numeric("0.1") * Numeric("0.02")).toString() == "0.002");
    assert((Numeric("-1.1") * Numeric("1.1")).toString() == "-1.21");
    std::cout << "[NUMERIC] multiplication OK" << std::endl;
}

static void test_division() {
    // Expectations verified byte-identical against PostgreSQL 17
    // select_div_scale behavior (tests/compat/cases/numeric_division.sql
    // plus systematic docker probes): quotients >= 1 carry 16 fractional
    // digits unless the wide result is exact AND the leading-digit
    // quotient estimate is 1 (7.0/7 -> 20 digits); sub-unit quotients
    // carry 20.
    assert((Numeric("10") / Numeric("4")).toString() == "2.5000000000000000");
    assert((Numeric("1") / Numeric("3")).toString() == "0.33333333333333333333");
    assert((Numeric("22") / Numeric("7")).toString() == "3.1428571428571429");
    assert((Numeric("-15") / Numeric("3")).toString() == "-5.0000000000000000");
    assert((Numeric("7.0") / Numeric("7")).toString() == "1.00000000000000000000");
    assert((Numeric("7") / Numeric("1")).toString() == "7.0000000000000000");
    assert((Numeric("2") / Numeric("Infinity")).toString() == "0");
    assert((Numeric("0") / Numeric("Infinity")).toString() == "0");
    assert((Numeric("Infinity") / Numeric("2")).toString() == "Infinity");
    assert((Numeric("Infinity") / Numeric("Infinity")).toString() == "NaN");
    std::cout << "[NUMERIC] division OK" << std::endl;
}

static void test_comparison() {
    assert(Numeric("1.0") == Numeric("1"));
    assert(Numeric("1.0") != Numeric("1.1"));
    assert(Numeric("0.3") > Numeric("0.299"));
    assert(Numeric("-1") < Numeric("1"));
    assert(Numeric("-2") < Numeric("-1"));
    assert(Numeric("0") >= Numeric("-0.001"));
    std::cout << "[NUMERIC] comparison OK" << std::endl;
}

static void test_scale_precision() {
    assert(Numeric("123.456").withScale(2).toString() == "123.46");
    assert(Numeric("123.454").withScale(2).toString() == "123.45");
    assert(Numeric("123.456").withScale(5).toString() == "123.45600");
    assert(Numeric("123.456").withPrecision(4).toString() == "123.5");
    assert(Numeric("0.00123").withPrecision(2).toString() == "0.0012");
    assert(Numeric("149").withScale(-2).toString() == "100");
    assert(Numeric("150").withScale(-2).toString() == "200");
    assert(Numeric("-150").withScale(-2).toString() == "-200");

    const Numeric maximum(std::string(Numeric::kMaxPrecision, '9'));
    bool additionRejected = false;
    try {
        (void)(maximum + Numeric(1));
    } catch (const std::invalid_argument&) {
        additionRejected = true;
    }
    assert(additionRejected);

    bool multiplicationRejected = false;
    try {
        (void)(maximum * Numeric(9));
    } catch (const std::invalid_argument&) {
        multiplicationRejected = true;
    }
    assert(multiplicationRejected);
    std::cout << "[NUMERIC] scale/precision OK" << std::endl;
}

static void test_nan_inf() {
    Numeric nan = Numeric::nan();
    Numeric inf = Numeric::infinity();
    Numeric ninf = Numeric::infinity(-1);
    assert(nan.isNaN());
    assert(inf.isInfinite());
    assert((inf + Numeric("1")).isInfinite());
    assert((inf + ninf).isNaN());
    assert((Numeric("1") / Numeric("0")).isInfinite());
    assert((Numeric("0") / Numeric("0")).isNaN());
    assert((Numeric("1") * Numeric("0")).toString() == "0");
    std::cout << "[NUMERIC] NaN/Inf OK" << std::endl;
}

static void test_input_spellings() {
    for (const auto& [input, expected] : {
             std::pair{"0x_1f", "31"}, std::pair{"0O7_5", "61"},
             std::pair{" -0B_1_0_1 ", "-5"}, std::pair{"-0x0", "0"},
             std::pair{"0x1_0000000000000000", "18446744073709551616"},
             std::pair{"1_2.0_0e+0_1", "120.0"}, std::pair{".1_2e-0_2", "0.0012"},
             std::pair{"0_0.0_0", "0.00"}}) {
        assert(Numeric(input).toString() == expected);
    }
    for (const auto* invalid : {"0x", "0x_", "0b_2", "0o1_", "0x1_g", "0x1.0", "0x__a",
                                "1__2", "_1", "1_.2", "1._2", "1e_2", "1e+_2"}) {
        bool rejected = false;
        try { (void)Numeric(invalid); }
        catch (const std::invalid_argument&) { rejected = true; }
        assert(rejected);
    }
    bool limited = false;
    try { (void)Numeric("0x" + std::string(Numeric::kMaxPrecision, 'F')); }
    catch (const dbms::NumericRangeError&) { limited = true; }
    assert(limited);
    std::cout << "[NUMERIC] input spellings OK\n";
}

int main() {
    test_basic_io();
    test_addition();
    test_subtraction();
    test_multiplication();
    test_division();
    test_comparison();
    test_scale_precision();
    test_nan_inf();
    test_input_spellings();
    std::cout << "[NUMERIC] all passed" << std::endl;
    return 0;
}
