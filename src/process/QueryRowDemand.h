#pragma once

#include "process/SqlExecutionDepth.h"

#include <cstddef>
#include <vector>

namespace dbms {

// A demand belongs to exactly one executed SQL statement. Derived queries,
// CTE bodies and nested function commands execute at a different depth and
// must not inherit a caller's cap on delivered result rows.
struct QueryRowDemandFrame {
    unsigned depth;
    std::size_t maxRows;
};
inline thread_local std::vector<QueryRowDemandFrame> queryRowDemandFrames;
class QueryRowDemandScope {
public:
    explicit QueryRowDemandScope(std::size_t maxRows) {
        queryRowDemandFrames.push_back({executeDepth + 1, maxRows});
    }
    ~QueryRowDemandScope() { queryRowDemandFrames.pop_back(); }
    QueryRowDemandScope(const QueryRowDemandScope&) = delete;
    QueryRowDemandScope& operator=(const QueryRowDemandScope&) = delete;
};
inline std::size_t currentQueryRowDemand() {
    for (auto frame = queryRowDemandFrames.rbegin();
         frame != queryRowDemandFrames.rend(); ++frame) {
        if (frame->depth == executeDepth) return frame->maxRows;
    }
    return 0;
}

} // namespace dbms
