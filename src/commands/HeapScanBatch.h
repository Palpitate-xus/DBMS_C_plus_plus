#pragma once

#include "commands/HeapScanCursor.h"

namespace dbms {

// One page at most. The cursor selects visible tuples while holding the pin.
// Expressions run afterwards on this private copy, never on a shared page.
struct HeapScanBatch {
    struct Tuple {
        size_t offset;
        size_t length;
        size_t payload;
        int64_t rid;  // Preserve physical identity across a page copy.
    };
    enum class Mode { Count, Tuples };
    explicit HeapScanBatch(Mode mode) : mode(mode) {}

    Mode mode;
    size_t visible = 0;
    std::vector<char> page;
    std::vector<Tuple> tuples;
};

// A batch consumes the next whole page, including an empty or sampled-out
// page. Only callers which have not started reading individual rows use it.
class BatchHeapScanCursor : public HeapScanCursor {
public:
    virtual bool nextPage(HeapScanBatch& batch) = 0;

    // Only for plain text/varchar fields in the current visible page.
    // Callers never retain storage handles across page or snapshot changes.
    virtual bool readExternalText(size_t column, uint64_t id, std::string& value) = 0;
};

} // namespace dbms
