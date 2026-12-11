#pragma once

namespace dbms {

// The returned descriptor is read/write, close-on-exec and has no pathname.
// A failure returns -1 with errno set. Uses the current instance directory.
extern "C" int dbms_open_query_scratch();

// Best effort. Call only after validating and taking the instance directory
// lock, before opening any queries. The caller retains ownership of the fd.
void cleanupQueryScratchFiles(int lockedDirectoryFd);

} // namespace dbms
