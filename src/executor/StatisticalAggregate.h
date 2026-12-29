#pragma once

#include "common/DbError.h"
#include "expression/ExprEvaluator.h"
#include "expression/float8_output.inc"
#include "types/numeric.h"

#include <cmath>
#include <limits>
#include <string>

namespace dbms {

// Inputs have already passed FILTER, DISTINCT and the argument's type coercion.
// Integer and decimal inputs must not lose low digits by promotion to float8.
class StatisticalAggregate {
public:
    explicit StatisticalAggregate(const std::string& inputType)
        : real_(inputType == "real"), floating_(real_ || inputType == "double precision") {}

    void add(const ExprValue& input) {
        if (input.isNull) return;
        if (count_ == std::numeric_limits<int64_t>::max())
            throw DbError("22003", "statistical aggregate count out of range");
        ++count_;
        if (floating_) {
            const double raw = input.asDouble();
            const double x = real_ ? static_cast<double>(static_cast<float>(raw)) : raw;
            // Youngs-Cramer recurrence. Preserve the arithmetic order and
            // precision of PostgreSQL's float4/float8 transition.
            const double previous = floatSum_;
            floatSum_ += x;
            if (count_ == 1) {
                if (!std::isfinite(x)) deviation_ = std::numeric_limits<double>::quiet_NaN();
                return;
            }
            const double n = static_cast<double>(count_);
            const double delta = n * x - floatSum_;
            deviation_ += delta * delta / (n * (n - 1));
            if (std::isinf(deviation_) || std::isinf(floatSum_)) {
                if (std::isfinite(previous) && std::isfinite(x))
                    throw DbError("22003", "floating-point overflow in statistical aggregate");
                deviation_ = std::numeric_limits<double>::quiet_NaN();
            }
            return;
        }

        try {
            Numeric x(input.value);
            if (!x.isFinite()) nonFinite_ = true;
            if (nonFinite_) return;
            // Variance is invariant under translation. Center before
            // squaring to keep adjacent very large numbers representable.
            if (count_ == 1) origin_ = x;
            const Numeric offset = x - origin_;
            sum_ += offset;
            squares_ += offset * offset;
        } catch (const NumericRangeError&) {
            throw DbError("22003", "numeric statistical aggregate out of range");
        }
    }

    ExprValue finish(const std::string& name) const {
        const bool sample = name != "var_pop" && name != "stddev_pop";
        const bool root = name == "stddev" || name == "stddev_pop" || name == "stddev_samp";
        if (count_ <= (sample ? 1 : 0))
            return ExprValue(floating_ ? "double precision" : "numeric", "", true);
        const int64_t divisor = count_ - (sample ? 1 : 0);
        if (floating_) {
            const double variance = deviation_ / static_cast<double>(divisor);
            return ExprValue("double precision",
                float8_output_detail::format(root ? std::sqrt(variance) : variance));
        }
        if (nonFinite_) return ExprValue("numeric", "NaN");
        try {
            const Numeric n(count_);
            const auto numerator = n * squares_ - sum_ * sum_;
            if (!numerator.sign()) return ExprValue("numeric", "0");
            const Numeric variance = numerator / (n * Numeric(divisor));
            return ExprValue("numeric", (root ? variance.squareRootAtScale(variance.scale()) : variance).toString());
        } catch (const NumericRangeError&) {
            throw DbError("22003", "numeric statistical aggregate out of range");
        }
    }

private:
    const bool real_, floating_;
    bool nonFinite_ = false;
    int64_t count_ = 0;
    double floatSum_ = 0, deviation_ = 0;
    Numeric origin_, sum_, squares_;
};

} // namespace dbms
