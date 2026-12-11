#pragma once

#include "executor/TypedSortSpill.h"

#include <list>

namespace dbms::window_detail {

// Read/write store for owning row payloads. Window layout ordinals and the
// active ordering keys are separate and never need to read this file to sort.
// An append-only end-offset directory permits both backward and forward
// access without evaluating the source again or touching its cursor.
class RowStore {
public:
    struct Stats {
        size_t rows = 0, spilledRows = 0, readRows = 0, peakBytes = 0;
        uint64_t spilledBytes = 0;
    };

private:
    struct Cached { size_t ordinal, bytes; RowContext row; };
    static constexpr size_t maxCached = 32;
    size_t budget_ = 0, buffer_ = 0, cacheBudget_ = 0;
    size_t memoryDynamic_ = 0, cacheBytes_ = 0;
    uint64_t readable_ = 0;
    std::vector<RowContext> memory_;
    std::vector<uint64_t> ends_;
    std::list<Cached> cache_;
    // The writer borrows the file descriptor. The registry preserves only
    // existing descriptor identities, never row owners or evaluator state.
    std::unique_ptr<sort_detail::File> file_;
    std::unique_ptr<sort_detail::Writer> writer_;
    typed_sort_detail::InputRegistry registry_;
    Stats stats_;

    void observe(size_t bytes) { stats_.peakBytes = std::max(stats_.peakBytes, bytes); }

    void appendToTape(const RowContext& row) {
        checkForQueryInterrupt();
        const auto start = writer_->position();
        typed_sort_detail::writeContext(*writer_, row, &registry_);
        const auto end = writer_->position();
        if (end <= start) typed_sort_detail::invalid("window payload extent");
        ends_.push_back(end);
        stats_.spilledRows = ends_.size();
        stats_.spilledBytes = end;
    }

    void spill() {
        file_ = std::make_unique<sort_detail::File>();
        writer_ = std::make_unique<sort_detail::Writer>(file_->fd(), buffer_);
        ends_.reserve(memory_.size());
        for (auto& row : memory_) {
            appendToTape(row);
            row = RowContext{};
        }
        std::vector<RowContext>().swap(memory_);
        memoryDynamic_ = 0;
    }

public:
    void close() noexcept {
        writer_.reset();
        file_.reset();
        registry_ = {};
        std::vector<RowContext>().swap(memory_);
        std::vector<uint64_t>().swap(ends_);
        cache_.clear();
        memoryDynamic_ = cacheBytes_ = 0;
        readable_ = 0;
        // Runtime EXPLAIN reads the last run's numbers even after EOF.
    }

    void open(size_t budget) {
        close();
        stats_ = {};
        budget_ = budget;
        buffer_ = std::clamp(budget / 16, size_t{64}, size_t{65536});
        // The memory rows were released after migration. Reserve room for
        // the write and read buffers and let reuse fill the rest, subject
        // to a small lookup cap even at very large work_mem settings.
        cacheBudget_ = budget > 2 * buffer_ ? budget - 2 * buffer_ : 0;
    }

    void append(RowContext row) {
        using namespace typed_sort_detail;
        if (!file_) {
            const size_t rowBytes = contextBytes(row);
            const size_t extra = rowBytes == SIZE_MAX ? rowBytes : rowBytes - sizeof(RowContext);
            const size_t dynamic = addBytes(memoryDynamic_, extra);
            auto capacity = memory_.capacity();
            if (memory_.size() == capacity)
                capacity = std::max<size_t>(1, std::min(memory_.max_size(), multiplyBytes(capacity, 2)));
            const auto estimate = addBytes(dynamic, multiplyBytes(capacity, sizeof(RowContext)));
            if (estimate <= budget_ && memory_.size() < capacity) {
                if (capacity > memory_.capacity()) memory_.reserve(capacity);
                memory_.push_back(std::move(row));
                memoryDynamic_ = dynamic;
                observe(addBytes(memoryDynamic_, multiplyBytes(memory_.capacity(), sizeof(RowContext))));
            } else {
                spill();
                appendToTape(row);
            }
        } else appendToTape(row);
        ++stats_.rows;
    }

    // A reference is borrowed only until a later at/append/close on this
    // store. Callers evaluate argument and FILTER sites synchronously.
    const RowContext& at(size_t ordinal) {
        using namespace typed_sort_detail;
        if (!file_) return memory_.at(ordinal);
        const auto hit = std::find_if(cache_.begin(), cache_.end(),
            [&](const Cached& entry) { return entry.ordinal == ordinal; });
        if (hit != cache_.end()) {
            cache_.splice(cache_.end(), cache_, hit);
            return hit->row;
        }
        if (ordinal >= ends_.size()) invalid("window payload ordinal");
        const auto start = ordinal ? ends_[ordinal - 1] : 0;
        const auto end = ends_[ordinal];
        if (end <= start || end > writer_->position()) invalid("window payload extent");
        if (end > readable_) {
            writer_->flush();
            readable_ = writer_->position();
        }
        sort_detail::Reader reader(file_->fd(), start, end, static_cast<size_t>(std::min<uint64_t>(end - start, buffer_)));
        auto row = readContext(reader, &registry_);
        if (reader.remaining()) invalid("window payload extent");
        ++stats_.readRows;

        const auto bytes = addBytes(contextBytes(row), sizeof(Cached) - sizeof(RowContext) + 2 * sizeof(void*));
        while (!cache_.empty() && (cache_.size() >= maxCached || addBytes(cacheBytes_, bytes) > cacheBudget_)) {
            cacheBytes_ -= cache_.front().bytes;
            cache_.pop_front();
        }
        // One datum wider than the budget is permitted, but not cached
        // alongside other payloads. It is still written to the tape.
        cache_.push_back({ordinal, bytes, std::move(row)});
        cacheBytes_ += bytes;
        observe(cacheBytes_);
        return cache_.back().row;
    }

    const Stats& stats() const noexcept { return stats_; }
};

} // namespace dbms::window_detail
