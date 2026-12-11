#pragma once

#include "commands/TableManage.h"
#include "executor/SortSpill.h"

#include <array>
#include <memory>
#include <vector>

namespace dbms::group_spill_detail {

// Each batch owns a private, already unlinked tape. Only the batch being
// read and the output partitions currently being written have I/O buffers.
struct Batch {
    std::unique_ptr<sort_detail::File> tape;
    uint64_t bytes, rows;
    unsigned nextBit;
};

class Partitions {
    static constexpr unsigned radixBits = 3, hashBits = 64;
    static constexpr size_t fanout = 1 << radixBits;
    struct Partition {
        std::unique_ptr<sort_detail::File> tape = std::make_unique<sort_detail::File>();
        sort_detail::Writer writer;
        uint64_t firstHash, variation = 0, rows = 0;
        Partition(size_t bufferBytes, uint64_t hash)
            : writer(tape->fd(), bufferBytes), firstHash(hash) {}
    };
    std::array<std::unique_ptr<Partition>, fanout> parts_;
    unsigned bit_;
    size_t bufferBytes_;

public:
    Partitions(unsigned bit, size_t bufferBytes) : bit_(bit), bufferBytes_(bufferBytes) {}

    template<class Write>
    void append(uint64_t hash, const Write& write) {
        checkForQueryInterrupt();
        auto& slot = parts_[bit_ < hashBits ? (hash >> bit_) & (fanout - 1) : 0];
        if (!slot) slot = std::make_unique<Partition>(bufferBytes_, hash);
        if (slot->rows == UINT64_MAX) throw DbError("54000", "too many spilled group rows");
        slot->variation |= hash ^ slot->firstHash;
        write(slot->writer);
        ++slot->rows;
    }

    void finish(std::vector<Batch>& pending, uint64_t& bytes, uint64_t& rows) {
        // Reverse insertion makes the first partition the next batch on
        // the LIFO queue. At most seven unopened siblings per level remain.
        for (auto it = parts_.rbegin(); it != parts_.rend(); ++it) {
            if (!*it) continue;
            auto part = std::move(*it);
            part->writer.flush();
            const auto length = part->writer.position();
            if (length > UINT64_MAX - bytes || part->rows > UINT64_MAX - rows)
                throw DbError("54000", "group spill statistics overflow");
            bytes += length;
            rows += part->rows;
            const auto next = std::min(hashBits, bit_ + radixBits);
            // Skip bits known to be shared by the entire partition. For
            // identical hashes, use successive bounded batches of the same
            // partition. Each pass admits at least one group so even equal
            // hashes with unequal SQL keys make progress without recursion.
            const unsigned varying = part->variation
                ? static_cast<unsigned>(__builtin_ctzll(part->variation)) : hashBits;
            pending.push_back({std::move(part->tape), length, part->rows, std::max(next, varying)});
        }
    }
};

} // namespace dbms::group_spill_detail
