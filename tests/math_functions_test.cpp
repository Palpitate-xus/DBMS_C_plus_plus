// ============================================================================
// Math function library test — Phase 4 Wave 4.19b
// Exercises the expanded set of PostgreSQL math functions in ExprEvaluator:
// pow/ceiling, log (1- and 2-arg), log10, trunc(x,n), degrees/radians, cot,
// hyperbolic (sinh/cosh/tanh/asinh/acosh/atanh), gcd/lcm, div, factorial,
// width_bucket.
// ============================================================================

#include "expression/ExprEvaluator.h"
#include "parser/ast.h"
#include <cassert>
#include <cmath>
#include <iostream>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

static dbms::ExprValue callFn(dbms::ExprEvaluator& eval, const std::string& name,
                              const std::vector<dbms::ExprValue>& args) {
    dbms::FunctionCallExpr call;
    call.funcName = name;
    for (const auto& a : args) {
        auto lit = std::make_unique<dbms::LiteralExpr>();
        lit->value = a.isNull ? "null" : a.value;
        lit->typeName = a.isNull ? "null" : a.typeName;
        call.args.push_back(std::move(lit));
    }
    dbms::RowContext ctx;
    return eval.eval(&call, ctx);
}

static dbms::ExprValue D(double v) { return dbms::ExprValue("double precision", std::to_string(v), false); }
static dbms::ExprValue I(int64_t v) {
    // Do not annotate an int8 datum as int4: input validation must reject
    // that before the function, hiding the intended function-boundary check.
    const bool wide=v<std::numeric_limits<int32_t>::min() || v>std::numeric_limits<int32_t>::max();
    return dbms::ExprValue(wide?"bigint":"integer",std::to_string(v),false);
}
static dbms::ExprValue N(const std::string& v) { return dbms::ExprValue("numeric", v, false); }

static bool approx(const dbms::ExprValue& r, double want) {
    return !r.isNull && std::fabs(std::stod(r.value) - want) < 1e-6;
}

// Looser tolerance for cases where the literal layer rounds the input (e.g. pi
// passed through std::to_string keeps only 6 decimals, which scales up under
// degrees()/cot()).
static bool approxT(const dbms::ExprValue& r, double want, double tol) {
    return !r.isNull && std::fabs(std::stod(r.value) - want) < tol;
}

__attribute__((noinline)) static void overwriteConstructorStack() {
    volatile unsigned char bytes[32768];
    for (size_t i = 0; i < sizeof(bytes); ++i)
        bytes[i] = static_cast<unsigned char>(i);
}

static void test_callback_lifetimes() {
    dbms::ExprEvaluator eval;
    overwriteConstructorStack();

    assert(approx(callFn(eval, "sin", {D(0.5)}), std::sin(0.5)));
    auto justified = callFn(
        eval, "justify_hours",
        {dbms::ExprValue("interval", "25:00:00", false)});
    assert(!justified.isNull && justified.value == "1 day 01:00:00");
    std::cout << "[MATHFN] callback lifetimes OK" << std::endl;
}

static void test_pow_log() {
    dbms::ExprEvaluator eval;
    assert(approx(callFn(eval, "pow", {D(2), D(10)}), 1024.0));
    const auto exactPower = callFn(eval, "power", {N("2"), N("3")});
    assert(exactPower.typeName == "numeric" &&
           exactPower.value == "8.0000000000000000");
    const auto mixedPower = callFn(eval, "power", {N("2"), I(3)});
    assert(mixedPower.typeName == "numeric" &&
           mixedPower.value == "8.0000000000000000");
    const auto floatingPower = callFn(eval, "power", {I(2), I(3)});
    assert(floatingPower.typeName == "double precision" &&
           floatingPower.value == "8");
    assert(callFn(eval, "power", {N("NaN"), N("0")}).value ==
           "1.0000000000000000");
    assert(callFn(eval, "power", {N("NaN"), N("2")}).value == "NaN");
    assert(callFn(eval, "power", {N("-Infinity"), N("3")}).value ==
           "-Infinity");
    const auto largeExponential = callFn(eval, "exp", {D(200)});
    assert(!largeExponential.isNull &&
           std::fabs(std::log(std::stold(largeExponential.value)) - 200.0L) <
               1e-12L);
    bool exponentialOverflowRejected = false;
    try {
        (void)callFn(eval, "exp", {D(12000)});
    } catch (const std::runtime_error& error) {
        exponentialOverflowRejected =
            std::string(error.what()).find("SQLSTATE 22003") !=
            std::string::npos;
    }
    assert(exponentialOverflowRejected);
    const auto largePower = callFn(eval, "power", {D(10), D(100.5)});
    assert(!largePower.isNull &&
           std::fabs(std::log10(std::stold(largePower.value)) - 100.5L) <
               1e-12L);
    try {
        (void)callFn(eval, "power", {I(2), I(std::numeric_limits<int64_t>::min())});
        assert(false && "float8 underflow must be reported");
    } catch (const dbms::DbError& error) {
        assert(error.sqlState() == "22003");
    }
    const dbms::ExprValue largePowerBase(
        "numeric", "12345678901234567890", false);
    assert(callFn(eval, "pow", {largePowerBase, I(2)}).value ==
           callFn(eval, "power", {largePowerBase, I(2)}).value);
    bool overflowRejected = false;
    try {
        (void)callFn(
            eval, "power",
            {I(2), I(std::numeric_limits<int64_t>::max())});
    } catch (const std::runtime_error& error) {
        overflowRejected =
            std::string(error.what()).find("SQLSTATE 22003") !=
            std::string::npos;
    }
    assert(overflowRejected);
    bool aliasOverflowRejected = false;
    try {
        (void)callFn(
            eval, "pow", {I(2), I(std::numeric_limits<int64_t>::max())});
    } catch (const std::runtime_error& error) {
        aliasOverflowRejected =
            std::string(error.what()).find("SQLSTATE 22003") !=
            std::string::npos;
    }
    assert(aliasOverflowRejected);
    for (const char* function : {"power", "pow"}) {
        for (const auto& arguments :
             {std::vector<dbms::ExprValue>{I(-1), D(0.5)},
              std::vector<dbms::ExprValue>{I(0), I(-1)}}) {
            bool domainRejected = false;
            try {
                (void)callFn(eval, function, arguments);
            } catch (const std::runtime_error& error) {
                domainRejected =
                    std::string(error.what()).find("SQLSTATE 2201F") !=
                    std::string::npos;
            }
            assert(domainRejected);
        }
    }
    assert(approx(callFn(eval, "log", {D(100)}), 2.0));            // base-10
    assert(approx(callFn(eval, "log", {N("2"), N("8")}), 3.0));        // base-2 of 8
    assert(approx(callFn(eval, "log10", {D(1000)}), 3.0));
    assert(approx(callFn(eval, "ln", {D(1)}), 0.0));
    assert(callFn(eval, "exp", {N("NaN")}).value == "NaN");
    assert(callFn(eval, "exp", {N("Infinity")}).value == "Infinity");
    assert(callFn(eval, "exp", {N("-Infinity")}).value == "0");
    assert(callFn(eval, "ln", {N("NaN")}).value == "NaN");
    assert(callFn(eval, "ln", {N("Infinity")}).value == "Infinity");
    assert(callFn(eval, "log", {N("NaN")}).value == "NaN");
    assert(callFn(eval, "log10", {N("Infinity")}).value == "Infinity");
    assert(callFn(eval, "sqrt", {N("NaN")}).value == "NaN");
    assert(callFn(eval, "sqrt", {N("Infinity")}).value == "Infinity");
    assert(callFn(eval, "log", {N("10"), N("Infinity")}).value ==
           "Infinity");
    assert(callFn(eval, "log", {N("Infinity"), N("10")}).value == "0");
    assert(callFn(eval, "log", {N("NaN"), N("10")}).value == "NaN");
    assert(callFn(eval, "log", {N("10"), N("NaN")}).value == "NaN");
    auto expectInvalidLog = [&](const std::string& function,
                                const std::vector<dbms::ExprValue>& args) {
        bool rejected = false;
        try {
            (void)callFn(eval, function, args);
        } catch (const std::runtime_error& error) {
            rejected = std::string(error.what()).find("SQLSTATE 2201E") !=
                       std::string::npos;
        }
        assert(rejected);
    };
    expectInvalidLog("ln", {D(0)});
    expectInvalidLog("log10", {D(-1)});
    expectInvalidLog("log", {N("2"), N("0")});
    try {
        (void)callFn(eval, "log", {N("1"), N("10")});
        assert(false && "logarithm with base one must fail");
    } catch (const std::runtime_error& error) {
        assert(std::string(error.what()).find("SQLSTATE 22012") != std::string::npos);
    }
    try {
        (void)callFn(eval, "log", {D(2), D(8)});
        assert(false && "no two-argument float8 logarithm");
    } catch (const dbms::DbError& error) {
        assert(error.sqlState() == "42883");
    }
    std::cout << "[MATHFN] pow/log OK" << std::endl;
}

static void test_trunc_round() {
    dbms::ExprEvaluator eval;
    const dbms::ExprValue nullScale("integer", "", true);
    assert(callFn(eval, "round", {D(1.25), nullScale}).isNull);
    assert(callFn(eval, "trunc", {D(1.25), nullScale}).isNull);
    assert(approx(callFn(eval, "trunc", {D(42.789)}), 42.0));
    assert(approx(callFn(eval, "trunc", {D(2.71828), I(2)}), 2.71));
    const auto roundedFloat = callFn(eval, "round", {D(1.5)});
    assert(roundedFloat.typeName == "double precision" &&
           roundedFloat.value == "2");
    const auto roundedInteger = callFn(eval, "round", {I(2)});
    assert(roundedInteger.typeName == "double precision" &&
           roundedInteger.value == "2");
    const auto truncatedInteger = callFn(eval, "trunc", {I(2)});
    assert(truncatedInteger.typeName == "double precision" &&
           truncatedInteger.value == "2");
    const auto roundedInfinity = callFn(
        eval, "round",
        {dbms::ExprValue("double precision", "Infinity", false)});
    assert(roundedInfinity.typeName == "double precision" &&
           roundedInfinity.value == "Infinity");
    const auto roundedNan = callFn(
        eval, "round", {dbms::ExprValue("double precision", "NaN", false)});
    assert(roundedNan.typeName == "double precision" &&
           roundedNan.value == "NaN");
    const auto largeFloatTrunc = callFn(
        eval, "trunc",
        {dbms::ExprValue("double precision", "1e20", false)});
    assert(largeFloatTrunc.typeName == "double precision");
    assert(largeFloatTrunc.value == "1e+20");
    const auto infiniteFloatTrunc = callFn(
        eval, "trunc",
        {dbms::ExprValue("double precision", "Infinity", false)});
    assert(infiniteFloatTrunc.typeName == "double precision");
    assert(infiniteFloatTrunc.value == "Infinity");
    const dbms::ExprValue largeFractionalNumeric(
        "numeric", "123456789012345678901234567890.987", false);
    assert(callFn(eval, "trunc", {largeFractionalNumeric}).value ==
           "123456789012345678901234567890");
    assert(callFn(eval, "trunc", {largeFractionalNumeric, I(-2)}).value ==
           "123456789012345678901234567800");
    assert(callFn(eval, "trunc", {largeFractionalNumeric, I(-40)}).value ==
           "0");
    const dbms::ExprValue oversizedScale(
        "bigint", "2147483648", false);
    for (const std::string function : {"round", "trunc"}) {
        bool rejected = false;
        try {
            (void)callFn(eval, function, {D(1.25), oversizedScale});
        } catch (const std::runtime_error& error) {
            rejected = std::string(error.what()).find("SQLSTATE 22003") !=
                       std::string::npos;
        }
        assert(rejected);
        assert(approx(callFn(eval, function,
                             {D(1.25), I(std::numeric_limits<int>::max())}),
                      1.25));
        assert(callFn(eval, function,
                      {D(1.25), I(std::numeric_limits<int>::min())})
                   .value == "0");
    }
    assert(approx(callFn(eval, "ceiling", {D(4.2)}), 5.0));
    const auto numericCeil = callFn(eval, "ceil", {N("1.2")});
    assert(numericCeil.typeName == "numeric" && numericCeil.value == "2");
    const auto numericFloor = callFn(eval, "floor", {N("-1.2")});
    assert(numericFloor.typeName == "numeric" && numericFloor.value == "-2");
    assert(callFn(eval, "ceiling", {N("-1.2")}).value == "-1");
    assert(callFn(eval, "ceil", {N("Infinity")}).value == "Infinity");
    assert(callFn(eval, "floor", {N("-Infinity")}).value == "-Infinity");
    assert(callFn(eval, "ceiling", {N("NaN")}).value == "NaN");
    const auto floatingInfinity = callFn(
        eval, "ceil", {dbms::ExprValue("double precision", "Infinity", false)});
    assert(floatingInfinity.typeName == "double precision" &&
           floatingInfinity.value == "Infinity");
    const dbms::ExprValue largeNumeric(
        "numeric", "123456789012345678901234567890", false);
    assert(callFn(eval, "ceil",
                  {N("123456789012345678901234567890.1")})
               .value == "123456789012345678901234567891");
    assert(callFn(eval, "round", {largeNumeric, I(-2)}).value ==
           "123456789012345678901234567900");
    assert(callFn(eval, "round",
                  {dbms::ExprValue("numeric", "149", false), I(-19)})
               .value == "0");
    bool negativeSquareRootRejected = false;
    try {
        (void)callFn(eval, "sqrt", {D(-1)});
    } catch (const std::runtime_error& error) {
        negativeSquareRootRejected =
            std::string(error.what()).find("SQLSTATE 2201F") !=
            std::string::npos;
    }
    assert(negativeSquareRootRejected);
    std::cout << "[MATHFN] trunc/ceiling OK" << std::endl;
}

static void test_angles() {
    dbms::ExprEvaluator eval;
    double pi = std::atan(1.0) * 4.0;
    assert(approxT(callFn(eval, "degrees", {D(pi)}), 180.0, 1e-3));
    assert(approxT(callFn(eval, "radians", {D(180)}), pi, 1e-3));
    assert(approxT(callFn(eval, "cot", {D(pi / 4.0)}), 1.0, 1e-3));
    const dbms::ExprValue infinity(
        "double precision", "Infinity", false);
    const dbms::ExprValue nan("double precision", "NaN", false);
    for (const std::string function : {"sin", "cos", "tan", "cot"}) {
        bool rejected = false;
        try {
            (void)callFn(eval, function, {infinity});
        } catch (const std::runtime_error& error) {
            rejected = std::string(error.what()).find("SQLSTATE 22003") !=
                       std::string::npos;
        }
        assert(rejected);
        assert(callFn(eval, function, {nan}).value == "NaN");
    }
    std::cout << "[MATHFN] degrees/radians/cot OK" << std::endl;
}

static void test_hyperbolic() {
    dbms::ExprEvaluator eval;
    assert(approx(callFn(eval, "sinh", {D(0)}), 0.0));
    assert(approx(callFn(eval, "cosh", {D(0)}), 1.0));
    assert(approx(callFn(eval, "tanh", {D(0)}), 0.0));
    assert(approx(callFn(eval, "asinh", {D(0)}), 0.0));
    assert(approx(callFn(eval, "acosh", {D(1)}), 0.0));
    assert(approx(callFn(eval, "atanh", {D(0)}), 0.0));
    auto expectOutOfRange = [&](const std::string& function, double value) {
        bool rejected = false;
        try {
            (void)callFn(eval, function, {D(value)});
        } catch (const std::runtime_error& error) {
            rejected = std::string(error.what()).find("SQLSTATE 22003") !=
                       std::string::npos;
        }
        assert(rejected);
    };
    expectOutOfRange("asin", 2.0);
    expectOutOfRange("acos", -2.0);
    expectOutOfRange("acosh", 0.5);
    expectOutOfRange("atanh", 2.0);
    assert(callFn(eval, "atanh", {D(1)}).value == "Infinity");
    assert(callFn(eval, "atanh", {D(-1)}).value == "-Infinity");
    std::cout << "[MATHFN] hyperbolic OK" << std::endl;
}

static void test_int_math() {
    dbms::ExprEvaluator eval;
    assert(callFn(eval, "abs", {N("-Infinity")}).value == "Infinity");
    assert(callFn(eval, "abs", {N("Infinity")}).value == "Infinity");
    assert(callFn(eval, "abs", {N("NaN")}).value == "NaN");
    const auto absoluteDouble = callFn(eval, "abs", {D(-1.5)});
    assert(absoluteDouble.typeName == "double precision" &&
           absoluteDouble.value == "1.5");
    const auto absoluteReal = callFn(
        eval, "abs", {dbms::ExprValue("real", "-1.5", false)});
    assert(absoluteReal.typeName == "real" && absoluteReal.value == "1.5");
    const auto absoluteFloatInfinity = callFn(
        eval, "abs",
        {dbms::ExprValue("double precision", "-Infinity", false)});
    assert(absoluteFloatInfinity.typeName == "double precision" &&
           absoluteFloatInfinity.value == "Infinity");
    const auto absoluteFloatNan = callFn(
        eval, "abs", {dbms::ExprValue("real", "NaN", false)});
    assert(absoluteFloatNan.typeName == "real" &&
           absoluteFloatNan.value == "NaN");
    const auto numericNan = callFn(
        eval, "sign", {dbms::ExprValue("numeric", "NaN", false)});
    assert(numericNan.typeName == "numeric" && numericNan.value == "NaN");
    const auto numericInfinity = callFn(
        eval, "sign", {dbms::ExprValue("numeric", "Infinity", false)});
    assert(numericInfinity.typeName == "numeric" &&
           numericInfinity.value == "1");
    const auto floatNan = callFn(
        eval, "sign",
        {dbms::ExprValue("double precision", "NaN", false)});
    assert(floatNan.typeName == "double precision" && floatNan.value == "0");
    const auto integerSign = callFn(eval, "sign", {I(-7)});
    assert(integerSign.typeName == "double precision" &&
           integerSign.value == "-1");
    const auto integerGcd = callFn(eval, "gcd", {I(54), I(24)});
    assert(integerGcd.typeName == "integer" && integerGcd.value == "6");
    assert(callFn(eval, "gcd", {I(-12), I(18)}).value == "6");
    const auto integerLcm = callFn(eval, "lcm", {I(4), I(6)});
    assert(integerLcm.typeName == "integer" && integerLcm.value == "12");
    const auto mixedGcd = callFn(
        eval, "gcd",
        {I(54), dbms::ExprValue("bigint", "24", false)});
    assert(mixedGcd.typeName == "bigint" && mixedGcd.value == "6");
    const auto bigintLcm = callFn(
        eval, "lcm",
        {dbms::ExprValue("bigint", "4", false),
         dbms::ExprValue("bigint", "6", false)});
    assert(bigintLcm.typeName == "bigint" && bigintLcm.value == "12");
    const auto numericGcd = callFn(eval, "gcd", {N("10.50"), N("3.0")});
    assert(numericGcd.typeName == "numeric" &&
           numericGcd.value == "1.50");
    const auto numericLcm = callFn(eval, "lcm", {N("10.50"), N("3.0")});
    assert(numericLcm.typeName == "numeric" &&
           numericLcm.value == "21.00");
    assert(callFn(eval, "gcd", {N("0.0012"), N("0.0008")}).value ==
           "0.0004");
    assert(callFn(eval, "lcm", {N("0.0012"), N("0.0008")}).value ==
           "0.0024");
    assert(callFn(eval, "gcd", {N("0.00"), N("0.0")}).value == "0.00");
    assert(callFn(eval, "lcm", {N("0.00"), N("1.20")}).value ==
           "0.00");
    assert(callFn(eval, "gcd",
                  {N("12345678901234567890.12"), N("0.04")}).value ==
           "0.04");
    assert(callFn(eval, "gcd", {N("Infinity"), N("3")}).value ==
           "NaN");
    assert(callFn(eval, "lcm", {N("NaN"), N("3")}).value == "NaN");
    assert(callFn(eval, "lcm", {I(0), I(5)}).value == "0");
    assert(callFn(eval, "gcd",
                  {I(std::numeric_limits<int64_t>::min()), I(2)}).value ==
           "2");

    auto expectOutOfRange = [&](const std::string& function,
                                const std::vector<dbms::ExprValue>& args) {
        bool rejected = false;
        try {
            (void)callFn(eval, function, args);
        } catch (const std::runtime_error& error) {
            rejected = std::string(error.what()).find("SQLSTATE 22003") !=
                       std::string::npos;
        }
        assert(rejected);
    };
    auto expectDivisionByZero = [&](const std::string& function,
                                    const std::vector<dbms::ExprValue>& args) {
        bool rejected = false;
        try {
            (void)callFn(eval, function, args);
        } catch (const std::runtime_error& error) {
            rejected = std::string(error.what()).find("SQLSTATE 22012") !=
                       std::string::npos;
        }
        assert(rejected);
    };
    expectOutOfRange(
        "abs", {I(std::numeric_limits<int64_t>::min())});
    expectOutOfRange(
        "gcd", {I(std::numeric_limits<int64_t>::min()), I(0)});
    expectOutOfRange(
        "lcm", {I(std::numeric_limits<int64_t>::max()), I(2)});

    assert(callFn(eval, "div", {I(9), I(4)}).value == "2");
    assert(callFn(eval, "div",
                  {dbms::ExprValue(
                       "numeric", "100000000000000000000000", false),
                   I(3)}).value == "33333333333333333333333");
    assert(callFn(eval, "div",
                  {dbms::ExprValue("numeric", "-10.5", false),
                   I(3)}).value == "-3");
    assert(callFn(eval, "div",
                  {I(std::numeric_limits<int64_t>::min()), I(-1)}).value ==
           "9223372036854775808");
    assert(callFn(eval, "div", {N("2"), N("Infinity")}).value == "0");
    assert(callFn(eval, "div", {N("0"), N("Infinity")}).value == "0");
    assert(callFn(eval, "div", {N("Infinity"), N("Infinity")}).value ==
           "NaN");
    expectDivisionByZero("div", {I(9), I(0)});
    expectDivisionByZero("mod", {I(9), I(0)});
    expectDivisionByZero(
        "mod", {dbms::ExprValue("numeric", "9.0", false),
                dbms::ExprValue("numeric", "0.0", false)});
    assert(callFn(
               eval, "mod",
               {dbms::ExprValue(
                    "numeric", "100000000000000000000001", false),
                I(3)})
               .value == "2");
    assert(callFn(
               eval, "mod",
               {dbms::ExprValue("numeric", "10.50", false),
                dbms::ExprValue("numeric", "3.0", false)})
               .value == "1.50");
    assert(callFn(eval, "mod", {N("2.00"), N("Infinity")}).value ==
           "2.00");
    assert(callFn(eval, "mod", {N("Infinity"), N("2")}).value == "NaN");
    assert(callFn(eval, "mod", {N("Infinity"), N("Infinity")}).value ==
           "NaN");
    assert(callFn(eval, "mod", {N("NaN"), N("0")}).value == "NaN");
    assert(callFn(eval, "mod",
                  {I(std::numeric_limits<int64_t>::min()), I(-1)})
               .value == "0");
    assert(callFn(eval, "factorial", {I(5)}).value == "120");
    assert(callFn(eval, "factorial", {I(0)}).value == "1");
    assert(callFn(eval, "factorial", {I(21)}).value ==
           "51090942171709440000");
    expectOutOfRange("factorial", {I(-1)});
    // 450! exceeds a declared NUMERIC(1000) but fits an unconstrained
    // result. The signature test independently compares every digit.
    const auto wide = callFn(eval, "factorial", {I(450)});
    assert(!wide.isNull && wide.typeName == "numeric" && wide.value.size() == 1001);
    assert(wide.value.substr(0, 24) == "173336873311263265934471");
    assert(wide.value.find_last_not_of('0') == 889);
    expectOutOfRange("factorial", {I(32178)});
    std::cout << "[MATHFN] gcd/lcm/div/factorial OK" << std::endl;
}

static void test_width_bucket() {
    dbms::ExprEvaluator eval;
    auto expectInvalidArgument = [&](const std::vector<dbms::ExprValue>& args) {
        bool rejected = false;
        try {
            (void)callFn(eval, "width_bucket", args);
        } catch (const std::runtime_error& error) {
            rejected = std::string(error.what()).find("SQLSTATE 2201G") !=
                       std::string::npos;
        }
        assert(rejected);
    };
    // PG doc example: width_bucket(5.35, 0.024, 10.06, 5) = 3
    assert(callFn(eval, "width_bucket", {D(5.35), D(0.024), D(10.06), I(5)}).value == "3");
    assert(callFn(eval, "width_bucket", {D(-1), D(0), D(10), I(5)}).value == "0");     // below low
    assert(callFn(eval, "width_bucket", {D(20), D(0), D(10), I(5)}).value == "6");     // above high -> count+1
    assert(callFn(eval, "width_bucket", {D(0), D(0), D(10), I(5)}).value == "1");      // at low edge
    expectInvalidArgument({D(5), D(0), D(10), I(0)});
    expectInvalidArgument({D(5), D(1), D(1), I(4)});
    expectInvalidArgument({D(std::numeric_limits<double>::quiet_NaN()),
                           D(0), D(10), I(4)});
    expectInvalidArgument({D(5),
                           D(-std::numeric_limits<double>::infinity()),
                           D(std::numeric_limits<double>::infinity()), I(4)});
    assert(callFn(eval, "width_bucket",
                  {D(std::numeric_limits<double>::infinity()), D(0), D(10),
                   I(4)}).value == "5");
    // The int8 count has no SQL overload; int4 result overflow is tested
    // separately by width_bucket_boundaries_test.
    bool signatureRejected = false;
    try {
        (void)callFn(
            eval, "width_bucket",
            {D(20), D(0), D(10),
             I(std::numeric_limits<int64_t>::max())});
    } catch (const std::runtime_error& error) {
        signatureRejected =
            std::string(error.what()).find("SQLSTATE 42883") !=
            std::string::npos;
    }
    assert(signatureRejected);
    std::cout << "[MATHFN] width_bucket OK" << std::endl;
}

int main() {
    test_callback_lifetimes();
    test_pow_log();
    test_trunc_round();
    test_angles();
    test_hyperbolic();
    test_int_math();
    test_width_bucket();
    std::cout << "[MATHFN] all passed" << std::endl;
    return 0;
}
