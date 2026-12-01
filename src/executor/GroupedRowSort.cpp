#include "executor/GroupedRowSort.h"
#include <algorithm>
#include <utility>

namespace dbms {

GroupedRowSort::GroupedRowSort(OpPtr child, Compare compare, size_t bound)
    : child_(std::move(child)), compare_(std::move(compare)), bound_(bound) {}

bool GroupedRowSort::open() {
    OpenInstrument instrument(this);
    clearError();
    rows_.clear();
    position_ = 0;
    childOpen_ = true;
    if (!child_->open()) return propagateChildError(child_.get(), "could not open grouped rows");

    const auto compare = [&](const Row& left, const Row& right) {
        checkForQueryInterrupt();
        return compare_(left.values, left.nulls, right.values, right.nulls);
    };
    const auto earlier = [&](const Row& left, const Row& right) {
        const int order = compare(left, right);
        return order ? order < 0 : left.inputOrdinal < right.inputOrdinal;
    };
    bool heap = false;
    size_t ordinal = 0;
    Row row;
    while (child_->next(row.display)) {
        checkForQueryInterrupt();
        if (!child_->lastStructuredRow(row.values, row.nulls))
            throw DbError("XX000", "group sort requires value and NULL columns");
        row.inputOrdinal = ordinal++;
        if (!bound_ || rows_.size() < bound_) {
            rows_.push_back(std::move(row));
            continue;
        }
        if (!heap) {
            std::make_heap(rows_.begin(), rows_.end(), earlier);
            heap = true;
        }
        if (earlier(row, rows_.front())) {
            std::pop_heap(rows_.begin(), rows_.end(), earlier);
            std::swap(row, rows_.back());
            std::push_heap(rows_.begin(), rows_.end(), earlier);
        }
    }
    if (child_->hasError()) return propagateChildError(child_.get(), "could not read grouped rows");
    if (heap) std::sort_heap(rows_.begin(), rows_.end(), earlier);
    else std::stable_sort(rows_.begin(), rows_.end(),
        [&](const Row& left, const Row& right) { return compare(left, right) < 0; });
    return true;
}

bool GroupedRowSort::next(std::string& out) {
    NextInstrument instrument(this);
    if (position_ == rows_.size()) return false;
    out = std::move(rows_[position_++].display);
    instrument.emitted = true;
    return true;
}

bool GroupedRowSort::lastStructuredRow(std::vector<std::string>& cells, std::vector<bool>& nulls) const {
    if (!position_) return false;
    cells = rows_[position_ - 1].values;
    nulls = rows_[position_ - 1].nulls;
    return true;
}

void GroupedRowSort::close() {
    rows_.clear();
    position_ = 0;
    if (std::exchange(childOpen_, false)) child_->close();
}

std::map<std::string, std::string> GroupedRowSort::preparedPlanAttributes() const {
    if (!bound_) return {};
    return {{"sortBound", std::to_string(bound_)}};
}

} // namespace dbms
