#pragma once

#include <chrono>
#include <cstdint>

namespace dbms {

// Times are microseconds since the Unix epoch. Only the transaction start
// survives a command. A protocol cycle can span several frontend messages.
struct SqlClock {
    int64_t transaction = 0;
    int64_t statement = 0;
    bool extended = false;

    static int64_t now() {
        using namespace std::chrono;
        return duration_cast<microseconds>(system_clock::now().time_since_epoch()).count();
    }

    void endTransaction() {
        // COMMIT/ROLLBACK AND CHAIN starts a new transaction in this command.
        transaction = statement;
    }
};

class SqlClockScope {
    SqlClock* owner_ = nullptr;
public:
    SqlClockScope(SqlClock& clock, bool inTransaction, char message = 'Q') {
        // Recursive execution and all statements in one simple Query share
        // the outer command's timestamp.
        if (clock.statement) return;
        if (message == 'S') {
            clock.extended = false;
            return;
        }
        if (message != 'Q' && message != 'P' && message != 'B' &&
            message != 'D' && message != 'E') return;
        owner_ = &clock;
        clock.statement = SqlClock::now();
        if (!clock.transaction || (!inTransaction && (!clock.extended || message == 'Q')))
            clock.transaction = clock.statement;
        clock.extended = message != 'Q';
    }
    ~SqlClockScope() { if (owner_) owner_->statement = 0; }
    SqlClockScope(const SqlClockScope&) = delete;
    SqlClockScope& operator=(const SqlClockScope&) = delete;
};

} // namespace dbms
