#pragma once

#include <string_view>
#include <unistd.h>

namespace test {

// Linux procfs shows an unnamed inode as "<directory>/#<inode> (deleted)".
// The legacy/fallback spelling retains its generated filename after unlink.
// Do not confuse deleted files from other directories with query scratch.
inline bool isQueryScratchTarget(std::string_view target) {
    constexpr std::string_view deleted = " (deleted)";
    const bool unlinked = target.size() >= deleted.size() &&
        target.substr(target.size() - deleted.size()) == deleted;
    if (unlinked) target.remove_suffix(deleted.size());
    const auto slash = target.rfind('/');
    if (slash == std::string_view::npos) return false;
    const auto name = target.substr(slash + 1);
    const bool named = name.size() == 17 && name.substr(0, 11) == ".dbms-sort-" &&
        name.find_first_not_of("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz", 11) ==
            std::string_view::npos;
    const bool anonymous = unlinked && name.size() > 1 && name.front() == '#' &&
        name.find_first_not_of("0123456789", 1) == std::string_view::npos;
    if (!named && !anonymous) return false;
    char cwd[4096];
    return ::getcwd(cwd, sizeof(cwd)) && std::string_view(cwd) == target.substr(0, slash ? slash : 1);
}

} // namespace test
