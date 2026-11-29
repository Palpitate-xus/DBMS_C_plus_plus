#pragma once

#include <cerrno>
#include <dirent.h>
#include <filesystem>
#include <system_error>
#include <sys/stat.h>

namespace dbms {

// Inspect directory entry names before constructing paths or looking up files.
// The entry returned by next() is valid until the next read or close.
class DirectoryReader {
public:
    DirectoryReader(const std::filesystem::path& path, std::error_code& error)
        : path_(path) {
        do { directory_ = ::opendir(path_.c_str()); } while (!directory_ && errno == EINTR);
        if (directory_) error.clear();
        else error.assign(errno, std::generic_category());
    }
    ~DirectoryReader() { if (directory_) ::closedir(directory_); }
    DirectoryReader(const DirectoryReader&) = delete;
    DirectoryReader& operator=(const DirectoryReader&) = delete;

    const dirent* next(std::error_code& error) {
        if (!directory_) return nullptr;
        for (;;) {
            errno = 0;
            if (const auto* entry = ::readdir(directory_)) return entry;
            if (errno == EINTR) continue;
            error.assign(errno, std::generic_category());
            if (!error) {
                struct stat opened{}, current{};
                if (::fstat(fd(), &opened) != 0 || ::stat(path_.c_str(), &current) != 0)
                    error.assign(errno, std::generic_category());
                else if (opened.st_dev != current.st_dev || opened.st_ino != current.st_ino)
                    error.assign(ESTALE, std::generic_category());
            }
            return nullptr;
        }
    }

    bool regularFile(const dirent& entry) const {
#ifdef _DIRENT_HAVE_D_TYPE
        if (entry.d_type == DT_REG) return true;
        if (entry.d_type != DT_UNKNOWN && entry.d_type != DT_LNK) return false;
#endif
        // Preserve errors resolving links, even if the name is unrelated.
        return std::filesystem::is_regular_file(path_ / entry.d_name);
    }

    int fd() const { return ::dirfd(directory_); }

private:
    std::filesystem::path path_;
    DIR* directory_;
};

} // namespace dbms
