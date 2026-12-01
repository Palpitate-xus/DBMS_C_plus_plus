#pragma once

#include "executor/ExecutionPlan.h"

namespace dbms {

// Compare evaluates the already computed sort cells. Zero means equal keys;
// an input ordinal is kept separately so ties survive the merge unchanged.
class GroupedRowSort final : public Operator {
public:
    using Compare = std::function<int(const std::vector<std::string>&, const std::vector<bool>&,
                                      const std::vector<std::string>&, const std::vector<bool>&)>;

    GroupedRowSort(OpPtr child, Compare compare, size_t bound);
    ~GroupedRowSort() override;
    bool open() override;
    bool next(std::string& out) override;
    bool supportsStructuredRows() const override { return true; }
    bool lastStructuredRow(std::vector<std::string>& cells, std::vector<bool>& nulls) const override;
    void close() override;
    std::string preparedPlanNodeName() const override { return "Sort"; }
    std::vector<Operator*> preparedPlanChildren() const override { return {child_.get()}; }
    std::map<std::string, std::string> preparedPlanAttributes() const override;

private:
    struct State;
    OpPtr child_;
    Compare compare_;
    const size_t bound_;
    std::unique_ptr<State> state_;
    bool childOpen_ = false;
    std::optional<bool> spilled_;
};

} // namespace dbms
