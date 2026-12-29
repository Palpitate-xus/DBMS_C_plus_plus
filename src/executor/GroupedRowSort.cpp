#include "executor/GroupedRowSort.h"

#include "common/Config.h"
#include "executor/BoundedSortRuns.h"

extern dbms::Config g_config;

namespace dbms {
namespace {

struct GroupRow {
    std::string display;
    std::vector<std::string> values;
    std::vector<bool> nulls;
    uint64_t ordinal = 0;
};

struct GroupRowCodec {
    size_t width;

    size_t bytes(const GroupRow& row) const {
        constexpr auto max = std::numeric_limits<size_t>::max();
        size_t used = sizeof(GroupRow);
        const auto add = [&](size_t next) { used += std::min(next, max - used); };
        add(row.display.capacity());
        add(row.values.capacity() > max / sizeof(std::string) ? max
            : row.values.capacity() * sizeof(std::string));
        for (const auto& value : row.values) add(value.capacity());
        add(row.nulls.capacity() / 8 + (row.nulls.capacity() % 8 != 0));
        return used;
    }

    void write(sort_detail::Writer& writer, const GroupRow& row) const {
        writer.scalar(row.ordinal);
        writeText(writer, row.display);
        for (size_t i = 0; i < width; ++i) {
            writer.scalar(uint8_t(row.nulls[i]));
            writeText(writer, row.values[i]);
        }
    }

    GroupRow read(sort_detail::Reader& reader) const {
        GroupRow row;
        row.ordinal = reader.scalar<uint64_t>();
        row.display = readText(reader);
        if (width > reader.remaining() / (sizeof(uint8_t) + sizeof(uint64_t)) ||
            width > row.values.max_size() || width > row.nulls.max_size())
            throw DbError("58030", "invalid grouped sort temporary row width");
        row.values.reserve(width);
        row.nulls.reserve(width);
        for (size_t i = 0; i < width; ++i) {
            const auto flag = reader.scalar<uint8_t>();
            if (flag > 1) throw DbError("58030", "invalid grouped sort temporary NULL flag");
            row.values.push_back(readText(reader));
            row.nulls.push_back(flag != 0);
        }
        return row;
    }

private:
    static void writeText(sort_detail::Writer& writer, const std::string& value) {
        writer.scalar(uint64_t(value.size()));
        writer.append(value.data(), value.size());
    }
    static std::string readText(sort_detail::Reader& reader) {
        const auto length = reader.scalar<uint64_t>();
        if (length > reader.remaining() || length > std::string{}.max_size())
            throw DbError("58030", "invalid grouped sort temporary value length");
        return reader.string(static_cast<size_t>(length));
    }
};

struct GroupRowLess {
    const GroupedRowSort::Compare& compare;

    bool operator()(const GroupRow& left, const GroupRow& right) const {
        const int order = compare(left.values, left.nulls, right.values, right.nulls);
        return order ? order < 0 : left.ordinal < right.ordinal;
    }
};

size_t groupedSortBudgetBytes() {
    const auto* session = currentSession();
    const auto defaultValue = g_config.read(&dbms::Config::workMemKb);
    const auto kib = session ? session->workMem.effective(defaultValue) : defaultValue;
    return kib > std::numeric_limits<size_t>::max() / 1024
        ? std::numeric_limits<size_t>::max() : std::max<size_t>(1, kib) * 1024;
}

} // namespace

struct GroupedRowSort::State {
    using Runs = sort_detail::BoundedRuns<GroupRow, GroupRowCodec, GroupRowLess>;

    State(size_t width, size_t bound, size_t budget, const Compare& compare)
        : width(width),
          runs(budget, GroupRowCodec{width}, GroupRowLess{compare},
               bound ? std::optional<size_t>(bound) : std::nullopt,
               [](std::vector<GroupRow>& rows, const GroupRowLess& less) {
                   size_t comparisons = 0;
                   std::sort(rows.begin(), rows.end(), [&](const GroupRow& left, const GroupRow& right) {
                       if ((comparisons++ & 127U) == 0) checkForQueryInterrupt();
                       return less(left, right);
                   });
               }) { runs.detectOrderedBatches(); }

    const size_t width;
    Runs runs;
    GroupRow current;
    bool hasCurrent = false;
};

GroupedRowSort::GroupedRowSort(OpPtr child, Compare compare, size_t bound)
    : child_(std::move(child)), compare_(std::move(compare)), bound_(bound) {}

GroupedRowSort::~GroupedRowSort() { try { close(); } catch (...) {} }

bool GroupedRowSort::open() {
    OpenInstrument instrument(this);
    close();
    clearError();
    spilled_.reset();
    const auto budget = groupedSortBudgetBytes();
    const auto fail = [&](const char* reason) {
        propagateChildError(child_.get(), reason);
        try { close(); } catch (...) {} // Keep the input error primary.
        return false;
    };
    try {
        childOpen_ = true;
        if (!child_->open()) return fail("could not open grouped rows");
        uint64_t ordinal = 0;
        GroupRow row;
        while (child_->next(row.display)) {
            checkForQueryInterrupt();
            if (!child_->lastStructuredRow(row.values, row.nulls) || row.nulls.size() != row.values.size() ||
                (state_ && state_->width != row.values.size()))
                throw DbError("XX000", "group sort requires matching value and NULL columns");
            if (ordinal == std::numeric_limits<uint64_t>::max())
                throw DbError("54000", "too many grouped sort input rows");
            row.ordinal = ordinal++;
            if (!state_) state_ = std::make_unique<State>(row.values.size(), bound_, budget, compare_);
            state_->runs.addReusable(row);
        }
        if (child_->hasError()) return fail("could not read grouped rows");
        // The rows contain all cells and their NULL flags. No surviving
        // sort row borrows from the group operator or its input.
        childOpen_ = false;
        child_->close();
        if (state_) {
            state_->runs.finish();
            spilled_ = state_->runs.spilled();
        } else {
            spilled_ = false;
        }
        return true;
    } catch (...) {
        const auto failure = std::current_exception();
        try { close(); } catch (...) {}
        std::rethrow_exception(failure);
    }
}

bool GroupedRowSort::next(std::string& out) {
    NextInstrument instrument(this);
    if (!state_) return false;
    state_->hasCurrent = false;
    try {
        if (!state_->runs.next(state_->current)) return false;
        out = std::move(state_->current.display);
        state_->hasCurrent = true;
        instrument.emitted = true;
        return true;
    } catch (...) {
        const auto failure = std::current_exception();
        try { close(); } catch (...) {}
        std::rethrow_exception(failure);
    }
}

bool GroupedRowSort::lastStructuredRow(std::vector<std::string>& cells, std::vector<bool>& nulls) const {
    if (!state_ || !state_->hasCurrent) return false;
    cells = state_->current.values;
    nulls = state_->current.nulls;
    return true;
}

void GroupedRowSort::close() {
    state_.reset();
    if (std::exchange(childOpen_, false)) child_->close();
}

std::map<std::string, std::string> GroupedRowSort::preparedPlanAttributes() const {
    std::map<std::string, std::string> result;
    if (bound_) result.emplace("sortBound", std::to_string(bound_));
    if (spilled_.has_value()) result.emplace("sortMethod", *spilled_ ? "external merge" : "memory");
    return result;
}

} // namespace dbms
