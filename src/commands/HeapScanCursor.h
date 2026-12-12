#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace dbms {

struct HeapSample {
    enum class Method { System, Bernoulli };
    static constexpr uint64_t full = uint64_t{1} << 32;

    Method method;
    uint64_t cutoff;
    uint64_t seed;
    std::size_t* pagesRead = nullptr;

    bool acceptsPage(uint64_t relation, uint32_t fork, uint32_t page) const {
        return cutoff != 0 && (method == Method::Bernoulli ||
            accepts(relation, (uint64_t{fork} << 32) | page));
    }

    bool acceptsRow(uint64_t relation, uint32_t fork, uint32_t page, uint16_t slot) const {
        return method == Method::System || accepts(relation ^ fork, (uint64_t{page} << 16) | slot);
    }

private:
    static uint64_t mix(uint64_t hash) {
        hash = (hash ^ (hash >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
        hash = (hash ^ (hash >> 27)) * UINT64_C(0x94d049bb133111eb);
        return hash ^ (hash >> 31);
    }

    bool accepts(uint64_t relation, uint64_t location) const {
        return cutoff == full || (mix(mix(relation) ^ seed ^ location) >> 32) < cutoff;
    }
};

// A row owns its bytes and physical NULL bitmap after the page lock and pin
// have been released. No page pointer escapes into expression evaluation.
struct HeapScanRow {
    int64_t rid = 0;
    std::string data;
    std::vector<bool> nulls;
};

struct OrderedPrimaryKeyNullTest {
    std::size_t column;
    bool expectsNull;
};

struct OrderedPrimaryKeyReadPage {
    std::vector<HeapScanRow> rows;
    std::size_t indexEntries = 0;
    std::size_t indexNodesVisited = 0;
    std::size_t heapRowsFetched = 0;
    bool orderedIndex = false;
};

class HeapScanCursor {
public:
    virtual ~HeapScanCursor() = default;
    // false means EOF; storage/visibility failures throw a typed DbError.
    virtual bool next(HeapScanRow& row) = 0;
};

} // namespace dbms
