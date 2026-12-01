#pragma once

#include "executor/ExecutionPlan.h"

namespace dbms {

// The input carries typed cells and a NULL bitmap. Compare returns a negative
// value for an earlier row and zero for equal keys. A zero bound allows all rows.
class GroupedRowSort final : public Operator {
public:
    using Compare = std::function<int(const std::vector<std::string>&, const std::vector<bool>&,
                                      const std::vector<std::string>&, const std::vector<bool>&)>;

    GroupedRowSort(OpPtr child, Compare compare, size_t bound);
    bool open() override;
    bool next(std::string& out) override;
    bool supportsStructuredRows() const override { return true; }
    bool lastStructuredRow(std::vector<std::string>& cells, std::vector<bool>& nulls) const override;
    void close() override;
    std::string preparedPlanNodeName() const override { return "Sort"; }
    std::vector<Operator*> preparedPlanChildren() const override { return {child_.get()}; }
    std::map<std::string, std::string> preparedPlanAttributes() const override;

private:
    struct Row {
        std::string display;
        std::vector<std::string> values;
        std::vector<bool> nulls;
        size_t inputOrdinal = 0;
    };

    OpPtr child_;
    Compare compare_;
    size_t bound_;
    std::vector<Row> rows_;
    size_t position_ = 0;
    bool childOpen_ = false;
};

} // namespace dbms
