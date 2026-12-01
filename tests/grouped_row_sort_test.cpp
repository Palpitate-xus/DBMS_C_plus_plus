#include "executor/GroupedRowSort.h"
#include <algorithm>
#include <cassert>
#include <iostream>
#include <numeric>
#include <random>

using namespace dbms;
namespace {

class Input final : public Operator {
public:
    explicit Input(const std::vector<unsigned>& keys, bool fail = false) : keys_(keys), fail_(fail) {}
    bool open() override { position = 0; return true; }
    bool next(std::string& display) override {
        if (position == keys_.size()) {
            if (fail_) setError("late group read failed");
            return false;
        }
        display = "row " + std::to_string(position++);
        return true;
    }
    bool lastStructuredRow(std::vector<std::string>& values, std::vector<bool>& nulls) const override {
        auto i = position - 1;
        values = {std::to_string(keys_[i]), std::to_string(i)};
        nulls = {keys_[i] == 0, false};
        return true;
    }
    void close() override { ++closes; }
    size_t position = 0, closes = 0;
private:
    const std::vector<unsigned>& keys_;
    bool fail_;
};

int compare(const std::vector<std::string>& av, const std::vector<bool>& an,
            const std::vector<std::string>& bv, const std::vector<bool>& bn) {
    if (an[0] != bn[0]) return an[0] ? 1 : -1;
    if (an[0]) return 0;
    const int a = std::stoi(av[0]), b = std::stoi(bv[0]);
    return (b > a) - (a > b);
}

} // namespace

int main() {
    std::vector<unsigned> keys(8192);
    for (size_t i = 0; i < keys.size(); ++i) keys[i] = i % 13;
    std::mt19937 generator(37);
    std::shuffle(keys.begin(), keys.end(), generator);
    std::vector<size_t> ordered(keys.size());
    std::iota(ordered.begin(), ordered.end(), 0);
    std::stable_sort(ordered.begin(), ordered.end(),
        [&](size_t a, size_t b) { return keys[a] > keys[b]; });
    for (const size_t bound : {0, 1, 17, 300, 2048, 8191, 8192, 9000}) {
        auto child = std::make_unique<Input>(keys);
        auto* input = child.get();
        GroupedRowSort sort(std::move(child), compare, bound);
        const size_t expected = bound ? std::min(bound, keys.size()) : keys.size();
        for (unsigned execution = 1; execution <= 2; ++execution) {
            std::vector<std::string> values;
            std::vector<bool> nulls;
            std::string display;
            assert(sort.open());
            assert(!sort.lastStructuredRow(values, nulls));
            assert(input->position == keys.size());
            for (size_t i = 0; i < expected; ++i) {
                assert(sort.next(display) && sort.lastStructuredRow(values, nulls));
                const auto index = ordered[i];
                assert(values[1] == std::to_string(index));
                assert(display == "row " + std::to_string(index));
                assert(nulls[0] == (keys[index] == 0));
            }
            assert(!sort.next(display));
            sort.close();
            sort.close();
            assert(input->closes == execution);
        }
    }
    GroupedRowSort failure(std::make_unique<Input>(keys, true), compare, 3);
    assert(!failure.open() && failure.hasError());
    assert(failure.errorMessage().find("late group read failed") != std::string::npos);
    failure.close();
    std::cout << "[GROUPED ROW SORT] stable prefix, NULL bitmap, reopen and late error passed\n";
}
