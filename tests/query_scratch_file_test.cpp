// test_link_flags: -Wl,--wrap=open,--wrap=mkostemp
#include "common/QueryScratch.h"

#include <cassert>
#include <cerrno>
#include <cstdarg>
#include <cstring>
#include <filesystem>
#include <fcntl.h>
#include <iostream>
#include <poll.h>
#include <signal.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

namespace fs = std::filesystem;
namespace {

enum class StopAfter { Nothing, AnonymousOpen, NamedCreate };
StopAfter stopAfter = StopAfter::Nothing;
int ready = -1;
int openError = 0;
unsigned attempts = 0, fallbackCreates = 0;

void stopAt(int fd, StopAfter step) {
    if (fd < 0 || step != stopAfter) return;
    struct stat info;
    if (::fstat(fd, &info) != 0 || !S_ISREG(info.st_mode) ||
        info.st_nlink != (step == StopAfter::NamedCreate ? 1U : 0U) ||
        !(::fcntl(fd, F_GETFD) & FD_CLOEXEC)) ::_exit(2);
    if (::write(ready, "R", 1) != 1) ::_exit(3);
    for (;;) ::pause();
}

void reset(int error = 0) {
    openError = error;
    attempts = fallbackCreates = 0;
}

void roundTrip() {
    const int fd = dbms::dbms_open_query_scratch();
    assert(fd >= 0);
    struct stat info;
    assert(::fstat(fd, &info) == 0 && S_ISREG(info.st_mode) && info.st_nlink == 0);
    assert((::fcntl(fd, F_GETFD) & FD_CLOEXEC) != 0);
    assert(fs::is_empty("."));
    char value[4]{};
    assert(::pwrite(fd, "123", 3, 42) == 3);
    assert(::pread(fd, value, 3, 42) == 3 && std::strcmp(value, "123") == 0);
    assert(::ftruncate(fd, 0) == 0 && ::pread(fd, value, 1, 42) == 0);
    assert(::close(fd) == 0);
    assert(fs::is_empty("."));
}

void crashAfterCreate(StopAfter step, bool expectNamed) {
    int pipe[2];
    assert(::pipe(pipe) == 0);
    const pid_t child = ::fork();
    assert(child != -1);
    if (child == 0) {
        ::close(pipe[0]);
        const int dir = ::open(".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (dir < 0 || ::flock(dir, LOCK_EX | LOCK_NB) != 0) ::_exit(4);
        ready = pipe[1];
        stopAfter = step;
        reset(expectNamed ? EOPNOTSUPP : 0);
        (void)dbms::dbms_open_query_scratch();
        ::_exit(5);
    }
    ::close(pipe[1]);
    pollfd event{pipe[0], POLLIN, 0};
    const int polled = ::poll(&event, 1, 5000);
    char marker = 0;
    const auto signaled = polled > 0 && ::read(pipe[0], &marker, 1) == 1 && marker == 'R';
    const auto files = std::distance(fs::directory_iterator("."), fs::directory_iterator());
    bool namedFileMatches = false;
    if (signaled && expectNamed && files == 1) {
        const auto leftover = *fs::directory_iterator(".");
        namedFileMatches = leftover.path().filename().string().find(".dbms-sort-") == 0 &&
            leftover.is_regular_file() && leftover.file_size() == 0;
    }
    const int owner = ::open(".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    const bool locked = owner >= 0 && ::flock(owner, LOCK_EX | LOCK_NB) == -1 && errno == EWOULDBLOCK;
    ::close(pipe[0]);
    assert(::kill(child, SIGKILL) == 0);
    int status;
    assert(::waitpid(child, &status, 0) == child);
    assert(signaled && locked && WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);
    assert(files == (expectNamed ? 1 : 0));
    assert(!expectNamed || namedFileMatches);
    assert(fs::is_empty(".") == !expectNamed);
    // Emulate the new instance obtaining the directory lock with an
    // independent open file description, not the child's inherited fd.
    assert(::flock(owner, LOCK_EX | LOCK_NB) == 0);
    dbms::cleanupQueryScratchFiles(owner);
    assert(fs::is_empty("."));
    assert(::close(owner) == 0);
}

} // namespace

extern "C" int __real_open(const char*, int, ...);
extern "C" int __real_mkostemp(char*, int);

extern "C" int __wrap_open(const char* path, int flags, ...) {
    const bool anonymous = (flags & O_TMPFILE) == O_TMPFILE;
    if (!(flags & O_CREAT) && !anonymous) return __real_open(path, flags);
    va_list args;
    va_start(args, flags);
    const auto mode = va_arg(args, int);
    va_end(args);
    if (anonymous) {
        ++attempts;
        if (openError && (openError != EINTR || attempts == 1)) {
            errno = openError;
            return -1;
        }
    }
    const int fd = __real_open(path, flags, mode);
    if (anonymous) stopAt(fd, StopAfter::AnonymousOpen);
    return fd;
}

extern "C" int __wrap_mkostemp(char* name, int flags) {
    ++fallbackCreates;
    const int fd = __real_mkostemp(name, flags);
    stopAt(fd, StopAfter::NamedCreate);
    return fd;
}

int main() {
    const auto previous = fs::current_path();
    char dirname[] = "query-scratch-test-XXXXXX";
    assert(::mkdtemp(dirname));
    fs::current_path(dirname);

    reset();
    roundTrip();
    assert(attempts == 1 && fallbackCreates <= 1);
    const bool anonymousSupported = fallbackCreates == 0;
    reset(EINTR);
    roundTrip();
    assert(attempts == 2 && fallbackCreates == (anonymousSupported ? 0U : 1U));

    for (const int error : {EOPNOTSUPP, EINVAL, EISDIR, ENOENT, ENOSYS}) {
        reset(error);
        roundTrip();
        assert(attempts == 1 && fallbackCreates == 1);
    }
    for (const int error : {ENOSPC, EDQUOT, EMFILE, ENFILE, EACCES}) {
        reset(error);
        assert(dbms::dbms_open_query_scratch() == -1 && errno == error);
        assert(attempts == 1 && fallbackCreates == 0 && fs::is_empty("."));
    }

    for (const auto step : {StopAfter::AnonymousOpen, StopAfter::NamedCreate}) {
        if (step == StopAfter::AnonymousOpen && !anonymousSupported) continue;
        crashAfterCreate(step, step == StopAfter::NamedCreate);
    }
    fs::current_path(previous);
    assert(fs::remove(dirname));
    std::cout << "QUERY_SCRATCH_FILE_PASS anonymous_creation_crash="
              << anonymousSupported << " fallback_creation_crash=1\n";
}
