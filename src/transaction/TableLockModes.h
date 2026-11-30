#pragma once
#include <array>
#include <cerrno>
#include <cstdint>
#include <fcntl.h>

namespace pg_table_lock {

enum class Mode : uint8_t {
    AccessShare, RowShare, RowExclusive, ShareUpdateExclusive,
    Share, ShareRowExclusive, Exclusive, AccessExclusive
};

// Each bit identifies a conflicting mode, in the order above.
constexpr std::array<uint8_t, 8> conflicts{0x80, 0xc0, 0xf0, 0xf8, 0xec, 0xfc, 0xfe, 0xff};

constexpr bool compatible(Mode requested, Mode held) {
    return (conflicts[static_cast<unsigned>(requested)] & (1u << static_cast<unsigned>(held))) == 0;
}

constexpr Mode combine(Mode held, Mode requested) {
    const auto mask = conflicts[static_cast<unsigned>(held)] | conflicts[static_cast<unsigned>(requested)];
    for (unsigned index = 0; index < conflicts.size(); ++index) {
        if (conflicts[index] == mask) return static_cast<Mode>(index);
    }
    return Mode::AccessExclusive;
}

enum class Token : uint8_t { None, Read, Write };
using Tokens = std::array<Token, 6>;

constexpr Tokens tokens(Mode mode) {
    using T = Token;
    // Byte zero keeps older servers' access-share/access-exclusive interlock.
    // On bytes 1..3 an exclusive holder conflicts with a group of other modes.
    // ROW EXCLUSIVE and SHARE are each self-compatible but mutually exclusive.
    // They take shared locks on separate bytes and check the opposite group.
    switch (mode) {
        case Mode::AccessShare:          return {T::Read};
        case Mode::RowShare:             return {T::Read, T::Read};
        case Mode::RowExclusive:         return {T::Read, T::Read, T::Read, T::None, T::Read};
        case Mode::ShareUpdateExclusive: return {T::Read, T::Read, T::Read, T::Write};
        case Mode::Share:                return {T::Read, T::Read, T::Read, T::Read, T::None, T::Read};
        case Mode::ShareRowExclusive:    return {T::Read, T::Read, T::Write};
        case Mode::Exclusive:            return {T::Read, T::Write};
        case Mode::AccessExclusive:      return {T::Write};
    }
    return {T::Write};
}

inline bool setRange(int fd, unsigned offset, unsigned count, Token token, int command = F_OFD_SETLK) {
    struct flock lock{};
    lock.l_whence = SEEK_SET;
    lock.l_start = offset;
    lock.l_len = count;
    switch (token) {
        case Token::Read: lock.l_type = F_RDLCK; break;
        case Token::Write: lock.l_type = F_WRLCK; break;
        case Token::None: lock.l_type = F_UNLCK; break;
    }
    int result;
    do {
        result = fcntl(fd, command, &lock);
    } while (result < 0 && errno == EINTR);
    return result == 0;
}

inline bool freeOfOtherReaders(int fd, unsigned offset) {
    struct flock lock{};
    lock.l_whence = SEEK_SET;
    lock.l_start = offset;
    lock.l_len = 1;
    lock.l_type = F_WRLCK;
    int result;
    do {
        result = fcntl(fd, F_OFD_GETLK, &lock);
    } while (result < 0 && errno == EINTR);
    if (result < 0) return false;
    if (lock.l_type == F_UNLCK) return true;
    errno = EAGAIN;
    return false;
}

// The caller holds its process registry mutex. Every mode held on this open
// description contributes to before/after. Keep old bytes until all additions
// succeed so a failed NOWAIT or upgrade preserves the original ownership.
inline bool change(int fd, const Tokens& before, const Tokens& after) {
    constexpr unsigned writers = 4;
    constexpr unsigned sharers = 5;
    constexpr unsigned admission = 6;
    const bool addWriter = before[writers] == Token::None && after[writers] != Token::None;
    const bool addSharer = before[sharers] == Token::None && after[sharers] != Token::None;
    const bool inspectGroups = addWriter || addSharer;
    // No table operation waits while holding this short internal latch. Even
    // NOWAIT must see the completed inspection of a concurrent compatible writer.
    if (inspectGroups && !setRange(fd, admission, 1, Token::Write, F_OFD_SETLKW)) return false;
    struct Admission {
        int fd;
        bool held;
        ~Admission() {
            if (held) {
                const int saved = errno;
                setRange(fd, admission, 1, Token::None);
                errno = saved;
            }
        }
    } guard{fd, inspectGroups};
    if ((addWriter && !freeOfOtherReaders(fd, sharers)) ||
        (addSharer && !freeOfOtherReaders(fd, writers))) return false;

    for (unsigned begin = 0; begin < after.size();) {
        if (after[begin] <= before[begin]) {
            ++begin;
            continue;
        }
        unsigned end = begin + 1;
        while (end < after.size() && after[end] == after[begin] && after[end] > before[end]) ++end;
        if (!setRange(fd, begin, end - begin, after[begin])) {
            const int saved = errno;
            for (unsigned i = 0; i < begin; ++i) {
                if (after[i] > before[i]) setRange(fd, i, 1, before[i]);
            }
            errno = saved;
            return false;
        }
        begin = end;
    }
    for (unsigned begin = 0; begin < after.size();) {
        if (after[begin] >= before[begin]) {
            ++begin;
            continue;
        }
        unsigned end = begin + 1;
        while (end < after.size() && after[end] == after[begin] && after[end] < before[end]) ++end;
        if (!setRange(fd, begin, end - begin, after[begin])) return false;
        begin = end;
    }
    return true;
}

} // namespace pg_table_lock
