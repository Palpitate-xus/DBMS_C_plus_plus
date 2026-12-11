#include "QueryScratch.h"

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <dirent.h>
#include <fcntl.h>
#include <string_view>
#include <sys/stat.h>
#include <unistd.h>

namespace dbms {
namespace {

bool scratchName(std::string_view name) {
    constexpr std::string_view prefix = ".dbms-sort-";
    if (name.size() != prefix.size() + 6 || name.substr(0, prefix.size()) != prefix)
        return false;
    for (const char c : name.substr(prefix.size())) {
        if (!(('0' <= c && c <= '9') || ('A' <= c && c <= 'Z') ||
              ('a' <= c && c <= 'z'))) return false;
    }
    return true;
}

void cleanupWarning(const char* operation, const char* path, int error) {
    std::fprintf(stderr, "WARNING: could not %s query scratch path %s: %s\n",
                 operation, path, std::strerror(error));
}

int closeWithError(int fd, int error) {
    (void)::close(fd);
    errno = error;
    return -1;
}

} // namespace

extern "C" int dbms_open_query_scratch() {
#ifdef O_TMPFILE
    int unnamed;
    do {
        unnamed = ::open(".", O_TMPFILE | O_EXCL | O_RDWR | O_CLOEXEC, 0600);
    } while (unnamed < 0 && errno == EINTR);
    if (unnamed >= 0) return unnamed;
    // Old Linux kernels report EISDIR or ENOENT for this valid call on ".".
    // Never turn quota, permissions or descriptor exhaustion into retries.
    if (errno != EOPNOTSUPP && errno != EINVAL && errno != EISDIR &&
        errno != ENOENT && errno != ENOSYS) return -1;
#endif

    char name[] = ".dbms-sort-XXXXXX";
#if defined(__linux__)
    const int fd = ::mkostemp(name, O_CLOEXEC);
#else
    const int fd = ::mkstemp(name);
#endif
    if (fd < 0) return -1;
    // Do not write anything until the name is gone. If killed before unlink,
    // this empty file is identifiable on the next exclusively locked startup.
    if (::unlink(name) != 0) return closeWithError(fd, errno);
#if !defined(__linux__)
    if (::fcntl(fd, F_SETFD, FD_CLOEXEC) < 0) return closeWithError(fd, errno);
#endif
    return fd;
}

void cleanupQueryScratchFiles(int lockedDirectoryFd) {
    const int fd = ::openat(lockedDirectoryFd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) {
        cleanupWarning("open", ".", errno);
        return;
    }
    DIR* directory = ::fdopendir(fd);
    if (!directory) {
        cleanupWarning("scan", ".", errno);
        (void)::close(fd);
        return;
    }
    const auto owner = ::geteuid();
    for (;;) {
        errno = 0;
        const auto* entry = ::readdir(directory);
        if (!entry) {
            if (errno) cleanupWarning("scan", ".", errno);
            break;
        }
        if (!scratchName(entry->d_name)) continue;
        struct stat info;
        if (::fstatat(fd, entry->d_name, &info, AT_SYMLINK_NOFOLLOW) != 0) {
            if (errno != ENOENT) cleanupWarning("inspect", entry->d_name, errno);
            continue;
        }
        // Both old and fallback creators use 0600 (or stricter under umask).
        // Never descend or remove symlinks, hard links, or nonempty files.
        if (!S_ISREG(info.st_mode) || info.st_uid != owner ||
            (info.st_mode & 0177) || info.st_nlink != 1 || info.st_size != 0)
            continue;
        if (::unlinkat(fd, entry->d_name, 0) != 0 && errno != ENOENT)
            cleanupWarning("remove", entry->d_name, errno);
    }
    (void)::closedir(directory);
}

} // namespace dbms
