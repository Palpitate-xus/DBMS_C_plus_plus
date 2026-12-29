#pragma once

#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <vector>

namespace dbms {

// An implementation range limit, distinct from malformed input.  Deriving
// from invalid_argument preserves existing native callers' exception contract.
class NumericRangeError : public std::invalid_argument {
public:
    using std::invalid_argument::invalid_argument;
};

// Lightweight arbitrary-precision decimal (numeric/decimal) with NaN and
// signed Infinity support.  Digits are stored in sign-magnitude form as a
// sequence of decimal digits; `scale` is the number of digits after the
// decimal point.  Values are kept normalized (no leading/trailing zeros).
class Numeric {
    friend class NumericAggregateSum;
public:
    enum class RoundingMode { HalfUp };

    Numeric() : Numeric(int64_t{0}) {}
    explicit Numeric(int64_t v);
    explicit Numeric(const std::string& s);

    static Numeric fromString(const std::string& s);
    static Numeric nan();
    static Numeric infinity(int sign = 1);

    bool isNaN() const { return nan_; }
    bool isInfinite() const { return inf_; }
    bool isFinite() const { return !nan_ && !inf_; }
    int sign() const;

    int precision() const { return precision_; }
    int scale() const { return scale_; }
    size_t allocatedDigitBytes() const noexcept { return digits_.capacity() * sizeof(uint8_t); }

    std::string toString() const;

    Numeric operator-() const;
    Numeric operator+(const Numeric& rhs) const;
    Numeric operator-(const Numeric& rhs) const;
    Numeric operator*(const Numeric& rhs) const;
    Numeric operator/(const Numeric& rhs) const;

    // Exact integer quotient, truncated toward zero, without a rounded
    // fractional intermediate. Special values match operator/.
    Numeric truncDivide(const Numeric& rhs) const;

    // Exact remainder with the dividend's sign and common fractional scale.
    // Native finite division by zero raises std::domain_error.
    Numeric exactRemainder(const Numeric& rhs) const;

    Numeric& operator+=(const Numeric& rhs) { *this = *this + rhs; return *this; }
    Numeric& operator-=(const Numeric& rhs) { *this = *this - rhs; return *this; }
    Numeric& operator*=(const Numeric& rhs) { *this = *this * rhs; return *this; }
    Numeric& operator/=(const Numeric& rhs) { *this = *this / rhs; return *this; }

    bool operator==(const Numeric& rhs) const;
    bool operator!=(const Numeric& rhs) const { return !(*this == rhs); }
    bool operator<(const Numeric& rhs) const  { return compare(rhs) < 0; }
    bool operator<=(const Numeric& rhs) const { return compare(rhs) <= 0; }
    bool operator>(const Numeric& rhs) const  { return compare(rhs) > 0; }
    bool operator>=(const Numeric& rhs) const { return compare(rhs) >= 0; }

    // Round/truncate to the requested number of fractional digits.
    Numeric withScale(int newScale, RoundingMode mode = RoundingMode::HalfUp) const;

    // Clamp the total number of significant digits to `maxPrecision`.
    Numeric withPrecision(int maxPrecision, RoundingMode mode = RoundingMode::HalfUp) const;

    // Decimal square root, rounded with PostgreSQL-style display scale.
    // Negative finite values and -Infinity raise domain_error.
    Numeric squareRoot() const;
    // Statistical aggregates round the root at the variance's division scale.
    Numeric squareRootAtScale(int resultScale) const;

    // PostgreSQL-style decimal exponential; may throw NumericRangeError.
    Numeric exponential() const;
    Numeric naturalLogarithm() const;
    Numeric logarithm(const Numeric& base) const;

    static constexpr int kMaxPrecision = 1000;
    // Decimal text storage leaves room for sign, decimal point, and a small
    // formatting margin while retaining the 1000-digit precision cap.
    static constexpr int kMaxTextLength = kMaxPrecision + 24;

private:
    bool nan_ = false;
    bool inf_ = false;
    int sign_ = 1;                       // +1 or -1 for finite values and infinities; unused for NaN
    std::vector<uint8_t> digits_;        // most significant digit first
    int scale_ = 0;                      // digits after decimal point
    int precision_ = 0;                  // significant digits

    Numeric(bool nan, bool inf, int sign)
        : nan_(nan), inf_(inf), sign_(sign) {}

    void normalize();
    int compare(const Numeric& rhs) const;

    static Numeric addMagnitudes(const Numeric& a, const Numeric& b);
    static Numeric subMagnitudes(const Numeric& a, const Numeric& b);
    static int compareMagnitudes(const Numeric& a, const Numeric& b);
    static Numeric multiplyMagnitudes(const Numeric& a, const Numeric& b);
    static Numeric divideMagnitudes(const Numeric& a, const Numeric& b, int resultScale);
};

} // namespace dbms
