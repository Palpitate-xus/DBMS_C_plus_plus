#pragma once

namespace dbms {

// SQL invoked by a trigger is nested even when its parent command is
// streamed by the wire protocol outside execute().
inline thread_local unsigned executeDepth = 0;

struct ScopedSqlExecutionDepth {
    ScopedSqlExecutionDepth() { ++executeDepth; }
    ~ScopedSqlExecutionDepth() { --executeDepth; }
    ScopedSqlExecutionDepth(const ScopedSqlExecutionDepth&) = delete;
    ScopedSqlExecutionDepth& operator=(const ScopedSqlExecutionDepth&) = delete;
};

} // namespace dbms
