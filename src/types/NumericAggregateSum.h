#pragma once

#include "types/numeric.h"

#include <algorithm>
#include <limits>
#include <utility>

namespace dbms {

// Exact decimal sum and count. Accumulate positive and negative magnitudes
// separately so inputs of opposite sign need no subtraction or allocations.
// Only the result, not a transient sum, is subject to Numeric's precision cap.
class NumericAggregateSum {
    static constexpr int width = 9;
    static constexpr uint64_t base = UINT64_C(1000000000);
    static constexpr unsigned carryInterval = 1U << 30;
    struct Bin { uint64_t positive = 0, negative = 0; };

    std::vector<Bin> bins_;  // little-endian; the first bin has power first_ * width
    int first_ = 0, scale_ = 0;
    int64_t count_ = 0;
    unsigned uncarried_ = 0;
    bool nan_ = false, positiveInfinity_ = false, negativeInfinity_ = false;

    static int binFor(int exponent) {
        return exponent >= 0 ? exponent / width : (exponent - (width - 1)) / width;
    }

    void fit(int first, int last) {
        if (bins_.empty()) first_ = first;
        if (first < first_) {
            bins_.insert(bins_.begin(), static_cast<size_t>(first_ - first), Bin{});
            first_ = first;
        }
        const auto size = static_cast<size_t>(last - first_ + 1);
        if (size > bins_.size()) bins_.resize(size);
    }

    static void carry(std::vector<Bin>& bins) {
        Bin next;
        for (auto& bin : bins) {
            bin.positive += next.positive;
            bin.negative += next.negative;
            next = {bin.positive / base, bin.negative / base};
            bin.positive %= base;
            bin.negative %= base;
        }
        while (next.positive || next.negative) {
            bins.push_back({next.positive % base, next.negative % base});
            next = {next.positive / base, next.negative / base};
        }
    }

    Numeric total() const {
        if (nan_ || (positiveInfinity_ && negativeInfinity_)) return Numeric::nan();
        if (positiveInfinity_ || negativeInfinity_) return Numeric::infinity(positiveInfinity_ ? 1 : -1);

        Numeric result(0);
        result.scale_ = scale_;
        auto bins = bins_;
        carry(bins);
        size_t used = bins.size();
        while (used && bins[used - 1].positive == bins[used - 1].negative) --used;
        if (!used) return result;
        const bool negative = bins[used - 1].positive < bins[used - 1].negative;
        uint64_t borrow = 0;
        for (size_t i = 0; i < used; ++i) {
            auto& bin = bins[i];
            if (negative) std::swap(bin.positive, bin.negative);
            const auto subtrahend = bin.negative + borrow;
            borrow = bin.positive < subtrahend;
            bin.positive = (borrow ? base : 0) + bin.positive - subtrahend;
        }

        const int storedScale = -first_ * width;
        result.digits_.assign(used * width, uint8_t{0});
        auto position = result.digits_.rbegin();
        for (size_t i = 0; i < used; ++i) {
            auto digits = bins[i].positive;
            for (int place = 0; place < width; ++place) {
                *position++ = static_cast<uint8_t>(digits % 10);
                digits /= 10;
            }
        }
        // Consume the zero padding in the last fractional bin, or restore
        // an input zero's scale when it didn't occupy any bins.
        if (storedScale > scale_) result.digits_.resize(result.digits_.size() - (storedScale - scale_));
        else if (storedScale < scale_) result.digits_.insert(result.digits_.end(), scale_ - storedScale, 0);
        const auto significant = std::find_if(result.digits_.begin(), result.digits_.end(),
            [](uint8_t digit) { return digit != 0; });
        result.digits_.erase(result.digits_.begin(), significant);
        result.sign_ = negative ? -1 : 1;
        result.precision_ = static_cast<int>(result.digits_.size());
        return result;
    }

public:
    void add(const Numeric& value) {
        if (count_ == std::numeric_limits<int64_t>::max())
            throw NumericRangeError("numeric aggregate count out of range");
        ++count_;
        if (value.isNaN()) { nan_ = true; return; }
        if (value.isInfinite()) {
            (value.sign_ < 0 ? negativeInfinity_ : positiveInfinity_) = true;
            return;
        }
        // Later inputs are still parsed by the caller, but finite values can
        // no longer affect the result once any non-finite value is present.
        if (nan_ || positiveInfinity_ || negativeInfinity_) return;
        if (value.scale_ > Numeric::kMaxPrecision || value.precision_ > Numeric::kMaxPrecision)
            throw NumericRangeError("numeric aggregate input out of range");
        scale_ = std::max(scale_, value.scale_);
        if (!value.sign()) return;

        const int exponent = -value.scale_;
        const int first = binFor(exponent);
        fit(first, binFor(exponent + static_cast<int>(value.digits_.size()) - 1));
        if (uncarried_ == carryInterval) { carry(bins_); uncarried_ = 0; }
        ++uncarried_;
        size_t bin = static_cast<size_t>(first - first_);
        int place = exponent - first * width;
        uint64_t factor = 1, chunk = 0;
        for (int i = 0; i < place; ++i) factor *= 10;
        auto addChunk = [&]() {
            auto& cell = bins_[bin++];
            (value.sign_ < 0 ? cell.negative : cell.positive) += chunk;
        };
        for (auto it = value.digits_.rbegin(); it != value.digits_.rend(); ++it) {
            chunk += *it * factor;
            if (++place == width) { addChunk(); place = 0; factor = 1; chunk = 0; }
            else factor *= 10;
        }
        if (place) addChunk();
    }

    size_t allocatedBytes() const noexcept { return bins_.capacity() * sizeof(Bin); }
    Numeric sum() const {
        auto result = total();
        result.normalize();
        return result;
    }
    Numeric average() const {
        if (count_ == 0) throw std::domain_error("empty numeric average");
        return total() / Numeric(count_);
    }
};

} // namespace dbms
