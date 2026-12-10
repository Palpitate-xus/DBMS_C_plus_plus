#include "WAL.h"
#include "HeapWalIdentity.h"
#include "access/IndexChecksum.h"
#include "storage/WalRecordScan.h"
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <limits>
#include <map>
#include <mutex>
#include <system_error>
#include <vector>

namespace dbms {

namespace {

// A retained segment can begin in the middle of a record whose first bytes
// were archived with the previous segment. The existing durable checkpoint
// file supplies an exact record anchor; follow its checked xl_prev links
// backwards, rather than guessing headers inside arbitrary payload bytes.
std::optional<Lsn> retainedRecordStart(const WALManager& wal,
                                     const std::filesystem::path& checkpoint,
                                     Lsn segmentStart, Lsn limit) {
    if (const auto first = wal.ReadRecord(segmentStart)) {
        if ((segmentStart == 0 && first->header.xl_prev == 0) ||
            (segmentStart != 0 && first->header.xl_prev < segmentStart))
            return segmentStart;
    }
    if (segmentStart == 0) return std::nullopt;
    const int fd = ::open(checkpoint.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) return std::nullopt;
    std::array<uint64_t, 3> metadata{};
    struct stat status{};
    bool valid = ::fstat(fd, &status) == 0 && S_ISREG(status.st_mode) &&
        status.st_size == static_cast<off_t>(sizeof(metadata));
    size_t done = 0;
    while (valid && done < sizeof(metadata)) {
        const auto count = ::read(fd, reinterpret_cast<char*>(metadata.data()) + done,
                                  sizeof(metadata) - done);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) { valid = false; break; }
        done += static_cast<size_t>(count);
    }
    ::close(fd);
    const Lsn anchor = metadata[2];
    if (!valid || anchor < segmentStart || anchor > limit ||
        anchor >= wal.currentWriteLsn()) return std::nullopt;
    auto record = wal.ReadRecord(anchor);
    if (!record || record->rmid() != RM_CHECKPOINT_ID) return std::nullopt;
    Lsn current = anchor;
    while (record->header.xl_prev >= segmentStart) {
        const Lsn previous = record->header.xl_prev;
        if (previous >= current) return std::nullopt;
        auto prior = wal.ReadRecord(previous);
        if (!prior || prior->header.xl_tot_len != current - previous)
            return std::nullopt;
        current = previous;
        record = std::move(prior);
    }
    return current;
}

// Each WAL directory gets its own in-process mutex instead of one global for
// the whole process: different databases no longer serialize their WAL
// appends. The file lock below still protects separate processes; this map
// also prevents two in-process WALManager instances observing the same
// end-of-WAL and appending at the same offset.
//
// The registry is allocated on the heap and intentionally leaked: a
// StorageEngine destructor may construct a WALManager (shutdown WAL flush)
// during static destruction, long after function-local statics in other TUs
// have been destroyed. A plain namespace-scope map would already be freed by
// then; the leak keeps every mutex valid for the remainder of the process.
std::map<std::string, std::shared_ptr<std::mutex>>& walDirMutexRegistry() {
    static auto* registry = new std::map<std::string, std::shared_ptr<std::mutex>>();
    return *registry;
}

std::mutex& walDirMutexRegistryGuard() {
    static auto* guard = new std::mutex();
    return *guard;
}

std::shared_ptr<std::mutex> walDirMutex(const std::filesystem::path& walDir) {
    std::lock_guard<std::mutex> guard(walDirMutexRegistryGuard());
    auto& entry = walDirMutexRegistry()[walDir.string()];
    if (!entry) entry = std::make_shared<std::mutex>();
    return entry;
}

uint64_t alignLen(uint64_t len, uint64_t align) {
    return (len + align - 1) & ~(align - 1);
}

bool syncFileDescriptor(int fd) {
    if (fd < 0) return false;
    int result;
    do { result = ::fsync(fd); } while (result != 0 && errno == EINTR);
    return result == 0;
}

bool syncDirectory(const std::filesystem::path& path) {
    const int fd = ::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) return false;
    const bool ok = syncFileDescriptor(fd);
    ::close(fd);
    return ok;
}

std::filesystem::path temporaryPath(const std::filesystem::path& target) {
    return target.string() + ".tmp." +
        std::to_string(static_cast<unsigned long long>(::getpid()));
}

bool writeEmptyFileAtomically(const std::filesystem::path& target) {
    const auto temp = temporaryPath(target);
    const int fd = ::open(temp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) return false;
    const bool synced = syncFileDescriptor(fd);
    ::close(fd);
    if (!synced) {
        std::error_code ec;
        std::filesystem::remove(temp, ec);
        return false;
    }
    std::error_code ec;
    std::filesystem::rename(temp, target, ec);
    if (ec) {
        std::filesystem::remove(temp, ec);
        return false;
    }
    return syncDirectory(target.parent_path());
}

bool sameRegularFileContents(const std::filesystem::path& first,
                             const std::filesystem::path& second) {
    const int firstFd = ::open(first.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (firstFd < 0) return false;
    const int secondFd = ::open(second.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (secondFd < 0) {
        ::close(firstFd);
        return false;
    }
    struct stat firstStat{};
    struct stat secondStat{};
    bool same = ::fstat(firstFd, &firstStat) == 0 &&
                ::fstat(secondFd, &secondStat) == 0 &&
                S_ISREG(firstStat.st_mode) && S_ISREG(secondStat.st_mode) &&
                firstStat.st_size == secondStat.st_size &&
                firstStat.st_size >= 0;
    std::array<char, 64 * 1024> firstBytes{};
    std::array<char, 64 * 1024> secondBytes{};
    const auto readExactly = [](int fd, char* bytes, size_t size, off_t offset) {
        size_t readTotal = 0;
        while (readTotal < size) {
            const ssize_t count = ::pread(fd, bytes + readTotal,
                                          size - readTotal,
                                          offset + static_cast<off_t>(readTotal));
            if (count < 0 && errno == EINTR) continue;
            if (count <= 0) return false;
            readTotal += static_cast<size_t>(count);
        }
        return true;
    };
    for (off_t offset = 0; same && offset < firstStat.st_size;) {
        const auto count = static_cast<size_t>(std::min<off_t>(
            static_cast<off_t>(firstBytes.size()), firstStat.st_size - offset));
        same = readExactly(firstFd, firstBytes.data(), count, offset) &&
               readExactly(secondFd, secondBytes.data(), count, offset) &&
               std::memcmp(firstBytes.data(), secondBytes.data(), count) == 0;
        offset += static_cast<off_t>(count);
    }
    if (same) same = syncFileDescriptor(secondFd);
    ::close(secondFd);
    ::close(firstFd);
    return same;
}

bool copyFileAtomically(const std::filesystem::path& source,
                        const std::filesystem::path& target) {
    const int sourceFd = ::open(source.c_str(), O_RDONLY | O_CLOEXEC);
    if (sourceFd < 0) return false;
    // A previous process can die between link(temp, target) and unlink(temp).
    // Never truncate a predictable stale temporary name: it may be another
    // hard link to an already-published archive segment.
    const std::string tempPattern = target.string() + ".tmp.XXXXXX";
    std::vector<char> tempName(tempPattern.begin(), tempPattern.end());
    tempName.push_back('\0');
    const int targetFd = ::mkstemp(tempName.data());
    if (targetFd < 0) {
        ::close(sourceFd);
        return false;
    }
    const std::filesystem::path temp(tempName.data());
    if (::fcntl(targetFd, F_SETFD, FD_CLOEXEC) != 0 ||
        ::fchmod(targetFd, 0644) != 0) {
        ::close(targetFd);
        ::close(sourceFd);
        std::error_code cleanupEc;
        std::filesystem::remove(temp, cleanupEc);
        return false;
    }

    bool ok = true;
    char buffer[1024 * 1024];
    while (ok) {
        const ssize_t readCount = ::read(sourceFd, buffer, sizeof(buffer));
        if (readCount == 0) break;
        if (readCount < 0) {
            ok = false;
            break;
        }
        ssize_t written = 0;
        while (written < readCount) {
            const ssize_t n = ::write(targetFd, buffer + written,
                                      static_cast<size_t>(readCount - written));
            if (n <= 0) {
                ok = false;
                break;
            }
            written += n;
        }
    }
    if (ok) ok = syncFileDescriptor(targetFd);
    ::close(targetFd);
    ::close(sourceFd);
    if (!ok) {
        std::error_code ec;
        std::filesystem::remove(temp, ec);
        return false;
    }

    // Publishing with rename would replace an existing WAL segment from a
    // different database generation. A hard link is atomic and refuses to
    // overwrite; an identical prior copy is safe to retry after a marker
    // publication failure.
    if (::link(temp.c_str(), target.c_str()) != 0 &&
        (errno != EEXIST || !sameRegularFileContents(temp, target))) {
        std::error_code cleanupEc;
        std::filesystem::remove(temp, cleanupEc);
        return false;
    }
    std::error_code ec;
    if (!std::filesystem::remove(temp, ec) || ec) return false;
    return syncDirectory(target.parent_path());
}

bool parseSegmentName(const std::string& name, uint32_t expectedTli,
                     uint32_t& segNo) {
    if (name.size() != 24) return false;
    uint32_t fields[3]{};
    for (size_t i = 0; i < 3; ++i) {
        const char* first = name.data() + i * 8;
        const char* last = first + 8;
        const auto value = std::from_chars(first, last, fields[i], 16);
        if (value.ec != std::errc{} || value.ptr != last) return false;
    }
    if (fields[0] != expectedTli || fields[1] != 0) return false;
    segNo = fields[2];
    return true;
}

} // namespace

WALManager::WALManager(const std::filesystem::path& walDir)
    : walDir_(walDir), currentLsn_(0),
      dirMutex_(walDirMutex(walDir)) {}

WALManager::~WALManager() {
    closeWriteFd();
    if (lockFd_ >= 0) {
        ::flock(lockFd_, LOCK_UN);
        ::close(lockFd_);
        lockFd_ = -1;
    }
    if (directoryFd_ >= 0) ::close(directoryFd_);
}

bool WALManager::refersToCurrentDirectory() const {
    struct stat opened {}, current {};
    return directoryFd_ >= 0 && ::fstat(directoryFd_, &opened) == 0 &&
           ::stat(walDir_.c_str(), &current) == 0 &&
           S_ISDIR(current.st_mode) && opened.st_dev == current.st_dev &&
           opened.st_ino == current.st_ino;
}

namespace {
bool matchesRecordCrc(const XLogRecord& record) {
    if (record.header.xl_tot_len < sizeof(XLogRecHeader) ||
        record.header.xl_tot_len != sizeof(XLogRecHeader) + record.data.size()) return false;
    XLogRecHeader header = record.header;
    header.xl_crc = 0;
    const auto headerState = index_checksum::crc32cUpdate(
        0xFFFFFFFFu, reinterpret_cast<const char*>(&header), sizeof(header));
    const auto recordState = index_checksum::crc32cUpdate(
        headerState, record.data.data(), record.data.size());
    return index_checksum::crc32cFinish(recordState) == record.header.xl_crc;
}

bool readCompleteAt(int fd, uint32_t offset, char* bytes, size_t count) {
    size_t done = 0;
    while (done < count) {
        const auto received = ::pread(fd, bytes + done, count - done,
                                     static_cast<off_t>(offset + done));
        if (received < 0 && errno == EINTR) continue;
        if (received <= 0) return false;
        done += static_cast<size_t>(received);
    }
    return true;
}

template <class ReadBytes>
std::optional<XLogRecord> readRecordPayload(Lsn lsn, Lsn end, ReadBytes readBytes) {
    if (lsn >= end || lsn % MAXALIGN != 0) return std::nullopt;
    XLogRecord record;
    auto& header = record.header;
    if (!readBytes(lsn, reinterpret_cast<char*>(&header), sizeof(header))) return std::nullopt;
    if (header.xl_tot_len < sizeof(header) ||
        header.xl_tot_len > sizeof(header) + WALManager::kMaxRecordPayload + MAXALIGN - 1 ||
        header.xl_tot_len % MAXALIGN != 0 || header.xl_tot_len > end - lsn)
        return std::nullopt;
    record.data.resize(header.xl_tot_len - sizeof(header));
    if (!record.data.empty() &&
        !readBytes(lsn + sizeof(header), record.data.data(), record.data.size()))
        return std::nullopt;
    return record;
}

// Reader state is private to this immutable-snapshot operation. Ordinary WAL
// manager/read/write paths and their persistent ownership remain unchanged.
class SnapshotWalReader {
public:
    struct Segment { std::filesystem::path path; uintmax_t size; };
    std::map<uint32_t, std::map<uint32_t, Segment>> timelines;

    bool addRoot(const std::filesystem::path& root) {
        directories_.push_back(-1); // Allocate the owner before opening an fd.
        const int directory = ::open(root.c_str(),
            O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (directory < 0) return false;
        directories_.back() = directory;
        for (const auto& entry : std::filesystem::directory_iterator(root)) {
            const auto name = entry.path().filename().string();
            if (name.size() != 24 || !std::all_of(name.begin(), name.end(),
                    [](unsigned char ch) {
                        return (ch >= '0' && ch <= '9') ||
                               (ch >= 'a' && ch <= 'f') ||
                               (ch >= 'A' && ch <= 'F');
                    })) continue;
            const auto timeline = static_cast<uint32_t>(
                std::stoull(name.substr(0, 8), nullptr, 16));
            uint32_t segment = 0;
            if (!timeline || !parseSegmentName(name, timeline, segment) ||
                !entry.is_regular_file() || entry.is_symlink()) return false;
            const uintmax_t size = entry.file_size();
            if (size > WALManager::kSegmentSize) return false;
            auto& chain = timelines[timeline];
            const auto found = chain.find(segment);
            if (found == chain.end()) {
                chain.emplace(segment, Segment{entry.path(), size});
            } else {
                if (!samePrefix(found->second.path, entry.path(),
                                std::min(found->second.size, size))) return false;
                if (size > found->second.size)
                    found->second = Segment{entry.path(), size};
            }
        }
        return true;
    }
    ~SnapshotWalReader() {
        for (int descriptor : directories_) if (descriptor >= 0) ::close(descriptor);
    }

    bool readBytes(uint32_t timeline, Lsn offset, char* output, size_t size) const {
        const auto chain = timelines.find(timeline);
        if (chain == timelines.end()) return false;
        while (size) {
            const auto segment = static_cast<uint32_t>(offset / WALManager::kSegmentSize);
            const auto within = static_cast<size_t>(offset % WALManager::kSegmentSize);
            const auto found = chain->second.find(segment);
            if (found == chain->second.end()) return false;
            const size_t count = std::min<size_t>(size,
                WALManager::kSegmentSize - within);
            if (within > found->second.size ||
                count > found->second.size - within ||
                !readFile(found->second.path, within, output, count)) return false;
            size -= count;
            output += count;
            offset += count;
        }
        return true;
    }

    std::optional<XLogRecord> readRecord(uint32_t timeline, Lsn lsn, Lsn limit) const {
        if (lsn >= limit || lsn % MAXALIGN) return std::nullopt;
        XLogRecord record;
        if (!readBytes(timeline, lsn, reinterpret_cast<char*>(&record.header),
                       sizeof(record.header))) return std::nullopt;
        const auto size = record.header.xl_tot_len;
        if (size < sizeof(XLogRecHeader) ||
            size > sizeof(XLogRecHeader) + WALManager::kMaxRecordPayload + MAXALIGN - 1 ||
            size % MAXALIGN || size > limit - lsn) return std::nullopt;
        record.data.resize(size - sizeof(XLogRecHeader));
        if (!record.data.empty() && !readBytes(timeline,
                lsn + sizeof(XLogRecHeader), record.data.data(), record.data.size()))
            return std::nullopt;
        if (!matchesRecordCrc(record)) return std::nullopt;
        return record;
    }

    bool zeroPadding(uint32_t timeline, Lsn begin, Lsn end) const {
        std::array<char, 65536> bytes{};
        for (Lsn offset = begin; offset < end;) {
            const auto count = static_cast<size_t>(
                std::min<Lsn>(bytes.size(), end - offset));
            if (!readBytes(timeline, offset, bytes.data(), count) ||
                std::any_of(bytes.begin(), bytes.begin() + count,
                            [](char byte) { return byte != 0; })) return false;
            offset += count;
        }
        return true;
    }

    bool containsPrefix(uint32_t timeline, uint32_t segment, const Segment& prefix) const {
        const auto chain = timelines.find(timeline);
        if (chain == timelines.end()) return false;
        const auto found = chain->second.find(segment);
        return found != chain->second.end() && found->second.size >= prefix.size &&
            samePrefix(found->second.path, prefix.path, prefix.size);
    }

    std::optional<Lsn> retainedStart(uint32_t timeline,
            const std::filesystem::path& checkpoint, Lsn boundary, Lsn limit) const {
        if (const auto first = readRecord(timeline, boundary, limit)) {
            if ((!boundary && !first->header.xl_prev) ||
                (boundary && first->header.xl_prev < boundary)) return boundary;
        }
        if (!boundary) return std::nullopt;
        const int fd = ::open(checkpoint.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
        if (fd < 0) return std::nullopt;
        std::array<uint64_t, 3> metadata{};
        struct stat status{};
        bool valid = ::fstat(fd, &status) == 0 && S_ISREG(status.st_mode) &&
            status.st_size == static_cast<off_t>(sizeof(metadata));
        size_t done = 0;
        while (valid && done < sizeof(metadata)) {
            const auto count = ::read(fd,
                reinterpret_cast<char*>(metadata.data()) + done, sizeof(metadata) - done);
            if (count < 0 && errno == EINTR) continue;
            if (count <= 0) { valid = false; break; }
            done += static_cast<size_t>(count);
        }
        ::close(fd);
        const Lsn anchor = metadata[2];
        if (!valid || anchor < boundary || anchor >= limit) return std::nullopt;
        auto record = readRecord(timeline, anchor, limit);
        if (!record || record->rmid() != RM_CHECKPOINT_ID) return std::nullopt;
        Lsn current = anchor;
        while (record->header.xl_prev >= boundary) {
            const Lsn previous = record->header.xl_prev;
            if (previous >= current) return std::nullopt;
            auto prior = readRecord(timeline, previous, limit);
            if (!prior || prior->header.xl_tot_len != current - previous)
                return std::nullopt;
            current = previous;
            record = std::move(prior);
        }
        return current;
    }
private:
    std::vector<int> directories_;
    static bool readFile(const std::filesystem::path& path, uint64_t offset,
                         char* output, size_t size) {
        int fd;
        do { fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW); }
        while (fd < 0 && errno == EINTR);
        if (fd < 0) return false;
        size_t done = 0;
        while (done < size) {
            const auto count = ::pread(fd, output + done, size - done,
                                       static_cast<off_t>(offset + done));
            if (count < 0 && errno == EINTR) continue;
            if (count <= 0) { ::close(fd); return false; }
            done += static_cast<size_t>(count);
        }
        ::close(fd);
        return true;
    }
public:
    static bool samePrefix(const std::filesystem::path& left,
                           const std::filesystem::path& right, uintmax_t size) {
        std::array<char, 65536> a{}, b{};
        for (uintmax_t offset = 0; offset < size;) {
            const auto count = static_cast<size_t>(
                std::min<uintmax_t>(a.size(), size - offset));
            if (!readFile(left, offset, a.data(), count) ||
                !readFile(right, offset, b.data(), count) ||
                std::memcmp(a.data(), b.data(), count) != 0) return false;
            offset += count;
        }
        return true;
    }
};
} // namespace

bool stagePitrArchive(const std::filesystem::path& walDir,
                      const std::filesystem::path& archive,
                      const std::function<bool(uint64_t)>& progress) {
    if (!std::filesystem::is_directory(archive)) return false;
    WALManager base(walDir);
    if (!base.ensureOpen()) return false;
    const Lsn baseEnd = base.currentWriteLsn();
    const auto firstImport = static_cast<uint32_t>(
        baseEnd == 0 ? 0 : (baseEnd - 1) / WALManager::kSegmentSize);
    std::map<uint32_t, std::filesystem::path> selected;
    for (const auto& entry : std::filesystem::directory_iterator(archive)) {
        uint32_t segment = 0;
        if (!parseSegmentName(entry.path().filename().string(), base.timelineId(), segment) ||
            segment < firstImport) continue;
        if (entry.is_symlink() || !entry.is_regular_file() ||
            !selected.emplace(segment, entry.path()).second) return false;
    }
    if (baseEnd == 0 && (selected.empty() || selected.begin()->first != 0))
        return false;

    for (const auto& [segment, source] : selected) {
        const auto staged = base.segmentPath(segment);
        const auto incoming = walDir / (staged.filename().string() + ".pitr_import");
        if (!std::filesystem::copy_file(source, incoming)) return false;
        const auto size = std::filesystem::file_size(incoming);
        if (size == 0 || size > WALManager::kSegmentSize) return false;
        if (std::filesystem::exists(staged)) {
            const auto savedSize = std::filesystem::file_size(staged);
            if (!SnapshotWalReader::samePrefix(staged, incoming, std::min(savedSize, size)))
                return false;
            if (size <= savedSize) {
                if (!std::filesystem::remove(incoming)) return false;
            } else {
                std::filesystem::rename(incoming, staged);
            }
        } else {
            std::filesystem::rename(incoming, staged);
        }
        if (progress && !progress(size)) return false;
    }

    // Validate exactly the files the next startup will use. The later
    // admission scan also reserves XIDs across all staged timelines.
    WALManager merged(walDir);
    return merged.ensureOpen(false) && merged.currentWriteLsn() != 0;
}

namespace {
template <class ReadAt>
bool readWalRecordAt(const WALManager& wal, Lsn end, Lsn& lsn,
                    std::optional<XLogRecord>& record, ReadAt read) {
    record.reset();
    if (lsn >= end) return lsn == end;
    record = read(lsn);
    if (record) return true;

    const auto inSegment = lsn % WALManager::kSegmentSize;
    const Lsn next = lsn - inSegment + WALManager::kSegmentSize;
    if (!inSegment || next > end) return false;

    const auto path = wal.segmentPath(static_cast<uint32_t>(lsn / WALManager::kSegmentSize));
    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) return false;
    std::array<char, 65536> padding;
    bool valid = true;
    for (auto offset = inSegment; offset < WALManager::kSegmentSize;) {
        const auto requested = std::min<uint64_t>(padding.size(), WALManager::kSegmentSize - offset);
        const auto count = ::pread(fd, padding.data(), requested, static_cast<off_t>(offset));
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0 || std::any_of(padding.begin(), padding.begin() + count,
                                     [](char byte) { return byte != 0; })) {
            valid = false;
            break;
        }
        offset += static_cast<uint64_t>(count);
    }
    ::close(fd);
    if (!valid) return false;

    lsn = next;
    if (lsn == end) return true;
    record = read(lsn);
    return record.has_value();
}
}  // namespace

bool readWalRecord(const WALManager& wal, Lsn& lsn,
                   std::optional<XLogRecord>& record) {
    return readWalRecordAt(wal, wal.currentWriteLsn(), lsn, record,
                           [&](Lsn position) { return wal.ReadRecord(position); });
}

WalRecoveryReader::WalRecoveryReader(const WALManager& wal)
    : wal_(wal), end_(wal.currentWriteLsn()), timeline_(wal.timelineId()), valid_(wal.isOpen()) {}

WalRecoveryReader::~WalRecoveryReader() {
    if (fd_ >= 0) ::close(fd_);
}

bool WalRecoveryReader::closeSegment() {
    if (fd_ < 0) return valid_;
    struct stat current {};
    const bool sameFile = ::stat(path_.c_str(), &current) == 0 &&
        S_ISREG(current.st_mode) && current.st_dev == opened_.st_dev &&
        current.st_ino == opened_.st_ino;
    const bool unchanged = sameFile && current.st_size == opened_.st_size &&
        current.st_mtim.tv_sec == opened_.st_mtim.tv_sec &&
        current.st_mtim.tv_nsec == opened_.st_mtim.tv_nsec &&
        current.st_ctim.tv_sec == opened_.st_ctim.tv_sec &&
        current.st_ctim.tv_nsec == opened_.st_ctim.tv_nsec;
    finalSegmentGrew_ = sameFile && current.st_size > opened_.st_size &&
        static_cast<uint64_t>(current.st_size) <= WALManager::kSegmentSize &&
        end_ != 0 && segment_ == (end_ - 1) / WALManager::kSegmentSize;
    ::close(fd_);
    fd_ = -1;
    valid_ = valid_ && unchanged;
    return valid_;
}

bool WalRecoveryReader::openSegment(uint32_t segment) {
    if (fd_ >= 0 && segment_ == segment) return valid_;
    if (!closeSegment()) return false;
    path_ = wal_.segmentPath(segment);
    do {
        fd_ = ::open(path_.c_str(), O_RDONLY | O_CLOEXEC);
    } while (fd_ < 0 && errno == EINTR);
    if (fd_ < 0) return false;
    if (::fstat(fd_, &opened_) != 0 || !S_ISREG(opened_.st_mode) || opened_.st_size < 0 ||
        static_cast<uint64_t>(opened_.st_size) > WALManager::kSegmentSize) {
        ::close(fd_);
        fd_ = -1;
        valid_ = false;
        return false;
    }
    segment_ = segment;
    return true;
}

bool WalRecoveryReader::readBytes(Lsn offset, char* bytes, size_t count) {
    while (count > 0) {
        const auto segment = static_cast<uint32_t>(offset / WALManager::kSegmentSize);
        const auto position = static_cast<uint32_t>(offset % WALManager::kSegmentSize);
        const auto chunk = std::min<size_t>(count, WALManager::kSegmentSize - position);
        if (!openSegment(segment) || !readCompleteAt(fd_, position, bytes, chunk)) return false;
        offset += chunk;
        bytes += chunk;
        count -= chunk;
    }
    return true;
}

std::optional<XLogRecord> WalRecoveryReader::read(Lsn lsn) {
    if (!valid_) return std::nullopt;
    auto record = readRecordPayload(lsn, end_, [&](Lsn offset, char* bytes, size_t count) {
        return readBytes(offset, bytes, count);
    });
    if (record && !matchesRecordCrc(*record)) return std::nullopt;
    return record;
}

bool WalRecoveryReader::next(Lsn& lsn, std::optional<XLogRecord>& record) {
    if (!valid_) return false;
    const bool readOk = readWalRecordAt(wal_, end_, lsn, record,
                                       [&](Lsn position) { return read(position); });
    return readOk && valid_;
}

bool WalRecoveryReader::finish() {
    valid_ = closeSegment() && wal_.currentWriteLsn() == end_ &&
        wal_.timelineId() == timeline_ && wal_.isOpen();
    return valid_;
}

bool heap_wal_identity::readArchivedCreateNames(
    const WALManager& wal, const std::filesystem::path& active,
    const std::filesystem::path& archive,
    std::map<uint64_t, std::string>& names) {
    try {
        const Lsn anchor = wal.earliestAvailableLsn();
        if (anchor == 0) return false;
        auto record = wal.ReadRecord(anchor);
        if (!record) return false;

        SnapshotWalReader reader;
        if (!reader.addRoot(active) || !reader.addRoot(archive)) return false;
        const uint32_t timeline = wal.timelineId();
        std::map<uint64_t, std::string> result;
        for (Lsn current = anchor; current != 0;) {
            const Lsn previous = record->header.xl_prev;
            if (previous >= current) return false;
            record = reader.readRecord(timeline, previous, current);
            if (!record) return false;
            const Lsn recordEnd = previous + record->header.xl_tot_len;
            if (recordEnd != current) {
                // SWITCH WAL may insert zero padding up to the segment edge.
                if (current % WALManager::kSegmentSize ||
                    recordEnd <= current - WALManager::kSegmentSize ||
                    !reader.zeroPadding(timeline, recordEnd, current)) return false;
            }
            if (record->rmid() == RM_SMGR_ID && record->info() == XLOG_SMGR_RELATION_CREATE) {
                Event birth;
                if (!event(*record, birth) ||
                    !result.emplace(birth.relationId, std::move(birth.name)).second) return false;
            }
            current = previous;
        }
        if (record->header.xl_prev != 0) return false;
        names = std::move(result);
        return true;
    } catch (const std::filesystem::filesystem_error&) {
        return false;
    }
}

SnapshotWalCoverage readSnapshotTransactionWal(
    const WALManager& wal, const std::filesystem::path& snapshotWal,
    const std::filesystem::path& archive, uint64_t xid,
    std::vector<XLogRecord>& records) {
    const auto unknown = SnapshotWalCoverage::Unverified;
    try {
        const auto timeline = wal.timelineId();
        SnapshotWalReader saved;
        if (!saved.addRoot(snapshotWal)) return unknown;
        const auto history = saved.timelines.find(timeline);
        if (history == saved.timelines.end() || history->second.empty()) return unknown;
        const auto& [segment, prefix] = *history->second.rbegin();
        if (prefix.size == 0) return unknown;

        const Lsn imageEnd = static_cast<Lsn>(segment) * WALManager::kSegmentSize + prefix.size;
        const Lsn retained = wal.earliestAvailableLsn();
        if (imageEnd > wal.currentWriteLsn()) return unknown;
        SnapshotWalReader current;
        const auto active = wal.segmentPath(segment).parent_path();
        if (!current.addRoot(active)) return unknown;
        if (imageEnd >= retained && current.containsPrefix(timeline, segment, prefix))
            return SnapshotWalCoverage::Retained;
        if (imageEnd > retained || !current.addRoot(archive) ||
            !current.containsPrefix(timeline, segment, prefix)) return unknown;

        // The first retained record anchors the archived predecessor chain.
        // Never treat an older writer's discontinuous link as proof that the
        // skipped interval contains no transaction decision.
        Lsn position = retained;
        auto record = wal.ReadRecord(position);
        if (!record) return unknown;
        std::vector<XLogRecord> result;
        for (;;) {
            const Lsn previous = record->header.xl_prev;
            if (previous >= position) return unknown;
            record = current.readRecord(timeline, previous, position);
            if (!record) return unknown;
            const Lsn end = previous + record->header.xl_tot_len;
            if (end != position && (position % WALManager::kSegmentSize ||
                    end <= position - WALManager::kSegmentSize ||
                    !current.zeroPadding(timeline, end, position))) return unknown;

            if (previous < imageEnd) {
                // The snapshot can end at a record boundary, or exactly at
                // the end of the padding from a completed switch.
                if (imageEnd != end && imageEnd != position) return unknown;
                records = std::move(result);
                return SnapshotWalCoverage::Archived;
            }
            if (record->rmid() == RM_XACT_ID && record->header.xl_xid == xid)
                result.push_back(*record);
            position = previous;
        }
    } catch (const std::filesystem::filesystem_error&) {
        return unknown;
    }
}

bool WALManager::readSnapshotTransactionHighWater(
    const std::filesystem::path& walDir, uint64_t& highWater) {
    return readSnapshotTransactionHighWater(
        std::vector<std::filesystem::path>{walDir},
        walDir.parent_path() / "checkpoint", highWater);
}

bool WALManager::readSnapshotTransactionHighWater(
    const std::vector<std::filesystem::path>& roots,
    const std::filesystem::path& checkpoint, uint64_t& highWater) {
    try {
        if (roots.empty()) return false;
        SnapshotWalReader reader;
        for (const auto& root : roots) if (!reader.addRoot(root)) return false;
        uint64_t result = 0;
        for (const auto& [timeline, segments] : reader.timelines) {
            auto prior = segments.begin();
            for (auto current = std::next(prior); current != segments.end();
                 ++current, ++prior) {
                if (prior->first == std::numeric_limits<uint32_t>::max() ||
                    current->first != prior->first + 1 ||
                    prior->second.size != kSegmentSize) return false;
            }
            const Lsn boundary = static_cast<Lsn>(segments.begin()->first) * kSegmentSize;
            const Lsn limit = static_cast<Lsn>(segments.rbegin()->first) * kSegmentSize +
                segments.rbegin()->second.size;
            Lsn lsn = boundary;
            if (boundary) {
                const auto retained = reader.retainedStart(timeline,
                    checkpoint, boundary, limit);
                if (retained) lsn = *retained;
            }
            std::optional<Lsn> previous;
            while (lsn < limit) {
                const auto record = reader.readRecord(timeline, lsn, limit);
                if (!record) {
                    const Lsn end = std::min(limit,
                        (lsn / kSegmentSize + 1) * kSegmentSize);
                    if (!reader.zeroPadding(timeline, lsn, end)) return false;
                    lsn = end;
                    continue;
                }
                if (previous) {
                    if (record->header.xl_prev != *previous) return false;
                } else if ((!lsn && record->header.xl_prev) ||
                           (lsn && record->header.xl_prev >= lsn)) return false;
                result = std::max(result, record->header.xl_xid);
                if (record->rmid() == RM_CHECKPOINT_ID) {
                    if (record->data.size() < sizeof(uint64_t)) return false;
                    uint64_t nextXid = 0;
                    std::memcpy(&nextXid, record->data.data(), sizeof(nextXid));
                    if (!nextXid) return false;
                    result = std::max(result, nextXid - 1);
                }
                previous = lsn;
                const Lsn next = lsn + record->header.xl_tot_len;
                if (next <= lsn || next > limit) return false;
                lsn = next;
            }
        }
        highWater = result;
        return true;
    } catch (...) {
        return false;
    }
}

bool WALManager::ensureOpen(bool createDirectory) {
    if (directoryFd_ >= 0 && !refersToCurrentDirectory()) return false;
    if (open_) return true;
    std::error_code ec;
    if (directoryFd_ < 0) {
        if (createDirectory) {
            std::filesystem::create_directories(walDir_, ec);
            if (ec) return false;
        }
        directoryFd_ = ::open(walDir_.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (directoryFd_ < 0) return false;
    }
    if (!refersToCurrentDirectory()) return false;
    // Never recreate a missing parent through a retained stale manager.
    std::filesystem::create_directory(archiveStatusDir(), ec);
    if (ec) return false;

    // Load or infer timeline ID.
    if (!loadTimeline()) return false;
    if (!std::filesystem::exists(timelinePath())) {
        if (!persistTimeline()) return false;
    }

    lastSyncedLsn_ = 0;
    if (!refreshCurrentLsnFromDisk()) return false;
    open_ = true;
    earliestSegValid_ = false;
    // Validate the record chain and seed the append state in the same pass.
    if (!scanWalTail(true)) {
        open_ = false;
        return false;
    }
    earliestSegValid_ = false;
    return true;
}

bool WALManager::refreshCurrentLsnFromDisk() {
    // Scan existing segments to find current LSN (end of last segment).
    currentLsn_.store(0, std::memory_order_relaxed);
    uint32_t maxSeg = 0;
    bool found = false;
    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(walDir_, ec)) {
        if (ec) return false;
        std::string name = entry.path().filename().string();
        uint32_t segNo = 0;
        if (!parseSegmentName(name, timelineId_, segNo)) continue;
        if (segNo >= maxSeg) {
            maxSeg = segNo;
            found = true;
        }
    }
    if (found) {
        auto path = segmentPath(maxSeg);
        auto size = std::filesystem::file_size(path, ec);
        if (ec) return false;
        if (size > kSegmentSize) return false;
        currentLsn_.store(static_cast<Lsn>(maxSeg) * kSegmentSize + size, std::memory_order_relaxed);
    }
    return true;
}

namespace {
struct WalTail {
    std::optional<Lsn> record;
    uint32_t length = 0;
};

std::optional<WalTail> readWalTail(const WALManager& wal, WalRecoveryReader& reader) {
    const Lsn end = wal.currentWriteLsn();
    Lsn lsn = wal.earliestAvailableLsn();
    std::optional<Lsn> previous;
    std::optional<Lsn> legacySwitchPredecessor;
    WalTail tail;
    while (lsn < end) {
        const Lsn beforePadding = lsn;
        std::optional<XLogRecord> rec;
        if (!reader.next(lsn, rec)) return std::nullopt;
        if (!rec) break;
        // Older writers reopened at the first switched segment and could
        // link a later append to its predecessor. Accept only that exact,
        // already validated record while reading the contiguous stream.
        if (lsn != beforePadding && !legacySwitchPredecessor)
            legacySwitchPredecessor = previous;
        if (previous) {
            if (rec->header.xl_prev != *previous &&
                rec->header.xl_prev != legacySwitchPredecessor) return std::nullopt;
        } else if ((lsn == 0 && rec->header.xl_prev != 0) ||
                   (lsn != 0 && rec->header.xl_prev >= lsn)) {
            // The first retained record may point to a segment already
            // truncated from this WAL directory, but never forward into the
            // retained stream.
            return std::nullopt;
        }
        previous = lsn;
        tail = {lsn, rec->header.xl_tot_len};
        const Lsn next = lsn + rec->header.xl_tot_len;
        if (next <= lsn || next > end) return std::nullopt;
        lsn = next;
    }
    return tail;
}
}  // namespace

bool WALManager::scanWalTail(bool retryConcurrentAppend) {
    WalRecoveryReader reader(*this);
    const auto tail = readWalTail(*this, reader);
    if (!tail) return false;
    if (!reader.finish()) {
        if (!retryConcurrentAppend || !reader.finalSegmentGrew()) return false;
        // A cold open can overlap a peer's append. Recheck under the writer
        // lock so growth never authorizes accepting an old or partial tail.
        const int walLock = acquireWalFileLock();
        if (walLock < 0) return false;
        struct Unlock {
            int fd;
            ~Unlock() { WALManager::releaseWalFileLock(fd); }
        } unlock{walLock};
        earliestSegValid_ = false;
        return loadTimeline() && refreshCurrentLsnFromDisk() && scanWalTail();
    }
    lastRecordLsn_ = tail->record.value_or(0);
    hasLastRecord_ = tail->record.has_value();
    lastRecordTotLen_ = tail->length;
    return true;
}

int WALManager::acquireWalFileLock() const {
    if (!refersToCurrentDirectory()) return -1;
    // Reuse the long-lived lock descriptor across operations. Only the flock
    // itself is taken/dropped per operation, preserving cross-process
    // semantics while removing the per-record open/close syscalls.
    if (lockFd_ < 0) {
        int fd = ::openat(directoryFd_, "wal.lock", O_RDWR | O_CREAT | O_CLOEXEC, 0644);
        if (fd < 0) return -1;
        lockFd_ = fd;
    }
    if (::flock(lockFd_, LOCK_EX) != 0) return -1;
    if (!refersToCurrentDirectory()) {
        ::flock(lockFd_, LOCK_UN);
        return -1;
    }
    return lockFd_;
}

void WALManager::releaseWalFileLock(int fd) {
    if (fd < 0) return;
    ::flock(fd, LOCK_UN);
}

// Metadata check that the on-disk tail and its adjacent segment match
// currentLsn_. Must run under the WAL file lock. Returns false when another
// process appended (or the stream is damaged) and the caller must rebuild
// state from disk.
bool WALManager::validateAppendOffset() {
    // A cached empty stream has no retained segment against which to prove
    // freshness. Rebuild it under the WAL lock, including retained prefixes.
    if (currentLsn_ == 0) return false;
    const uint32_t seg = segmentNumber(currentLsn_ - 1);
    struct stat tail{};
    if (::stat(segmentPath(seg).c_str(), &tail) != 0 || !S_ISREG(tail.st_mode) ||
        tail.st_size < 0 || static_cast<uint64_t>(tail.st_size) > kSegmentSize)
        return false;
    const Lsn onDisk = static_cast<Lsn>(seg) * kSegmentSize + tail.st_size;
    if (onDisk != currentLsn_) return false;
    if (seg == std::numeric_limits<uint32_t>::max()) return true;

    // At a boundary, a peer can append into the next segment without changing
    // the full previous file at all. A later segment beside a partial tail
    // also invalidates this cache, even when a failed cleanup left it empty.
    struct stat next{};
    if (::stat(segmentPath(seg + 1).c_str(), &next) != 0) return errno == ENOENT;
    return segmentOffset(currentLsn_) == 0 && S_ISREG(next.st_mode) && next.st_size == 0;
}

std::filesystem::path WALManager::segmentPath(uint32_t segNo) const {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "%08X%08X%08X", timelineId_, 0u, segNo);
    return walDir_ / buf;
}

bool WALManager::loadTimeline() {
    auto path = timelinePath();
    if (!std::filesystem::exists(path)) {
        timelineId_ = 1;
        return true;
    }
    std::ifstream ifs(path, std::ios::binary);
    if (!ifs) return false;
    uint32_t tli = 1;
    ifs.read(reinterpret_cast<char*>(&tli), sizeof(tli));
    if (ifs.gcount() == sizeof(tli) && tli != 0) {
        timelineId_ = tli;
        return true;
    }
    // Fallback: infer from segment filenames.
    for (const auto& entry : std::filesystem::directory_iterator(walDir_)) {
        std::string name = entry.path().filename().string();
        if (name.size() == 24) {
            try {
                uint32_t tli = static_cast<uint32_t>(
                    std::stoull(name.substr(0, 8), nullptr, 16));
                if (tli != 0) {
                    timelineId_ = tli;
                    return true;
                }
            } catch (...) {}
        }
    }
    timelineId_ = 1;
    return true;
}

bool WALManager::persistTimeline() {
    auto path = timelinePath();
    const auto temp = temporaryPath(path);
    const int fd = ::open(temp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) return false;
    const uint32_t tli = timelineId_;
    const ssize_t written = ::write(fd, &tli, sizeof(tli));
    const bool ok = written == static_cast<ssize_t>(sizeof(tli)) && syncFileDescriptor(fd);
    ::close(fd);
    if (!ok) {
        std::error_code ec;
        std::filesystem::remove(temp, ec);
        return false;
    }
    std::error_code ec;
    std::filesystem::rename(temp, path, ec);
    if (ec) {
        std::filesystem::remove(temp, ec);
        return false;
    }
    return syncDirectory(path.parent_path());
}

bool WALManager::setTimeline(uint32_t tli) {
    if (tli == 0) return false;
    if (!ensureOpen()) return false;
    if (tli == timelineId_) return true;

    // Timeline changes are metadata commits.  Serialize the persisted
    // timeline switch with appenders before changing any in-memory path
    // state; otherwise another manager can append to the old timeline while
    // this instance already reports the new one.
    std::lock_guard<std::mutex> processLock(*dirMutex_);
    const int walLock = acquireWalFileLock();
    if (walLock < 0) return false;

    const uint32_t previousTli = timelineId_;
    lastSyncedLsn_ = 0;
    timelineId_ = tli;
    // Segment filenames embed the timeline; cached fd/path state must be
    // rebuilt and the tail state re-derived after the switch.
    closeWriteFd();
    earliestSegValid_ = false;

    if (persistTimeline() && refreshCurrentLsnFromDisk() && scanWalTail()) {
        releaseWalFileLock(walLock);
        return true;
    }

    // A failed switch must not leave the durable timeline file pointing at a
    // timeline that this manager rejected.  Best-effort restoration keeps a
    // retry on the old timeline safe; if restoration itself fails, mark this
    // manager unusable so no caller can append through inconsistent state.
    timelineId_ = previousTli;
    earliestSegValid_ = false;
    const bool restored = persistTimeline() &&
                          refreshCurrentLsnFromDisk() &&
                          scanWalTail();
    if (!restored) open_ = false;
    releaseWalFileLock(walLock);
    return false;
}

std::filesystem::path WALManager::readyPath(uint32_t segNo) const {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "%08X%08X%08X.ready", timelineId_, 0u, segNo);
    return archiveStatusDir() / buf;
}

std::filesystem::path WALManager::donePath(uint32_t segNo) const {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "%08X%08X%08X.done", timelineId_, 0u, segNo);
    return archiveStatusDir() / buf;
}

bool WALManager::markSegmentReadyForArchive(uint32_t segNo) {
    if (!ensureOpen()) return false;
    std::lock_guard<std::mutex> processLock(*dirMutex_);
    const int walLock = acquireWalFileLock();
    if (walLock < 0) return false;
    const bool ok = markSegmentReadyForArchiveLocked(segNo);
    releaseWalFileLock(walLock);
    return ok;
}

bool WALManager::markSegmentReadyForArchiveLocked(uint32_t segNo) {
    std::error_code ec;
    std::filesystem::create_directory(archiveStatusDir(), ec);
    if (ec) return false;
    return writeEmptyFileAtomically(readyPath(segNo));
}

bool WALManager::markSegmentArchived(uint32_t segNo) {
    if (!ensureOpen()) return false;
    std::lock_guard<std::mutex> processLock(*dirMutex_);
    const int walLock = acquireWalFileLock();
    if (walLock < 0) return false;
    const bool ok = markSegmentArchivedLocked(segNo);
    releaseWalFileLock(walLock);
    return ok;
}

bool WALManager::markSegmentArchivedLocked(uint32_t segNo) {
    std::error_code ec;
    if (!writeEmptyFileAtomically(donePath(segNo))) return false;
    std::filesystem::remove(readyPath(segNo), ec);
    if (ec) return false;
    if (syncDirectory(archiveStatusDir())) return true;

    // Keep the operation retryable if the final marker-directory sync fails.
    // A later archiver can verify/copy the segment again and complete cleanup.
    (void)writeEmptyFileAtomically(readyPath(segNo));
    return false;
}

bool WALManager::isSegmentArchived(uint32_t segNo) const {
    return std::filesystem::exists(donePath(segNo));
}

std::vector<uint32_t> WALManager::pendingArchiveSegments() const {
    std::vector<uint32_t> result;
    if (!open_) return result;
    if (!std::filesystem::exists(archiveStatusDir())) return result;
    for (const auto& entry : std::filesystem::directory_iterator(archiveStatusDir())) {
        std::string name = entry.path().filename().string();
        // Segment filename is 24 hex chars; .ready suffix makes it 30.
        if (name.size() != 30 || name.substr(24, 6) != ".ready") continue;
        uint32_t segNo = 0;
        if (!parseSegmentName(name.substr(0, 24), timelineId_, segNo)) continue;
        // A ready marker remains retryable even if a previous process managed
        // to publish .done but failed while durably removing .ready.
        result.push_back(segNo);
    }
    std::sort(result.begin(), result.end());
    result.erase(std::unique(result.begin(), result.end()), result.end());
    return result;
}

bool WALManager::archiveSegment(uint32_t segNo, const std::filesystem::path& archiveDir) {
    if (!ensureOpen()) return false;
    std::lock_guard<std::mutex> processLock(*dirMutex_);
    const int walLock = acquireWalFileLock();
    if (walLock < 0) return false;
    const bool ok = archiveSegmentLocked(segNo, archiveDir);
    releaseWalFileLock(walLock);
    return ok;
}

bool WALManager::archiveSegmentLocked(uint32_t segNo,
                                      const std::filesystem::path& archiveDir) {
    auto src = segmentPath(segNo);
    std::error_code sourceEc;
    if (!std::filesystem::is_regular_file(src, sourceEc) || sourceEc) return false;
    std::error_code ec;
    std::filesystem::create_directories(archiveDir, ec);
    if (ec) return false;
    auto dst = archiveDir / src.filename();
    if (!syncDirectory(archiveDir)) return false;
    if (!syncSegment(segNo)) return false;
    if (!copyFileAtomically(src, dst)) return false;
    return markSegmentArchivedLocked(segNo);
}

bool WALManager::archivePendingSegments(const std::filesystem::path& archiveDir) {
    if (!ensureOpen()) return false;
    std::lock_guard<std::mutex> processLock(*dirMutex_);
    const int walLock = acquireWalFileLock();
    if (walLock < 0) return false;
    auto pending = pendingArchiveSegments();
    bool ok = true;
    for (uint32_t segNo : pending) {
        if (!archiveSegmentLocked(segNo, archiveDir)) ok = false;
    }
    releaseWalFileLock(walLock);
    return ok;
}

Lsn WALManager::switchWal() {
    if (!ensureOpen()) return INVALID_LSN;
    std::lock_guard<std::mutex> processLock(*dirMutex_);
    const int walLock = acquireWalFileLock();
    if (walLock < 0) return INVALID_LSN;

    if (!validateAppendOffset()) {
        earliestSegValid_ = false;
        if (!refreshCurrentLsnFromDisk() || !scanWalTail()) {
            releaseWalFileLock(walLock);
            return INVALID_LSN;
        }
    }
    const uint64_t cur = currentLsn_.load(std::memory_order_relaxed);
    const uint32_t curSeg = segmentNumber(cur);
    const uint64_t off = segmentOffset(cur);
    if (off == 0) {
        // A switch at the boundary has no segment to close. Advancing would
        // skip an entire segment without creating any durable history for it.
        releaseWalFileLock(walLock);
        return cur;
    }
    if (off > 0) {
        // Zero-fill the rest of the current segment so its file exists in
        // full and a later reader sees end-of-records at the padding.
        int fd = segmentWriteFd(curSeg);
        if (fd < 0) {
            releaseWalFileLock(walLock);
            return INVALID_LSN;
        }
        const uint64_t padLen = kSegmentSize - off;
        std::vector<char> zeros(4096, 0);
        uint64_t remaining = padLen;
        if (::lseek(fd, static_cast<off_t>(off), SEEK_SET) < 0) {
            releaseWalFileLock(walLock);
            return INVALID_LSN;
        }
        while (remaining > 0) {
            const uint64_t chunk = std::min<uint64_t>(remaining, zeros.size());
            const ssize_t wrote = ::write(fd, zeros.data(), static_cast<size_t>(chunk));
            if (wrote < 0 || static_cast<uint64_t>(wrote) != chunk) {
                releaseWalFileLock(walLock);
                return INVALID_LSN;
            }
            remaining -= chunk;
        }
        if (!syncFileDescriptor(fd)) {
            releaseWalFileLock(walLock);
            return INVALID_LSN;
        }
    }

    const Lsn next = static_cast<Lsn>(curSeg + 1) * kSegmentSize;
    currentLsn_.store(next, std::memory_order_relaxed);
    if (currentFlushLsn() > static_cast<Lsn>(curSeg) * kSegmentSize)
        lastSyncedLsn_ = next;
    closeWriteFd();
    releaseWalFileLock(walLock);
    return next;
}

bool WALManager::markSegmentsReadyBefore(Lsn lsn) {
    if (!ensureOpen() || lsn == INVALID_LSN) return false;
    std::lock_guard<std::mutex> processLock(*dirMutex_);
    const int walLock = acquireWalFileLock();
    if (walLock < 0) return false;
    uint32_t endSeg = segmentNumber(lsn);
    bool ok = true;
    for (uint32_t seg = 0; seg < endSeg; ++seg) {
        std::error_code ec;
        if (!std::filesystem::exists(segmentPath(seg), ec)) {
            if (ec) ok = false;
            continue;
        }
        if (!markSegmentReadyForArchiveLocked(seg)) ok = false;
    }
    releaseWalFileLock(walLock);
    return ok;
}

Lsn WALManager::earliestAvailableLsn() const {
    // Cached answer: the first retained segment only changes through
    // truncateBefore()/reset(), both of which invalidate the cache. The
    // directory walk used to run on every XLogFlush.
    if (earliestSegValid_) {
        return earliestRecordLsn_;
    }
    if (!std::filesystem::is_directory(walDir_)) return 0;

    std::error_code ec;
    uint32_t firstSeg = std::numeric_limits<uint32_t>::max();
    for (const auto& entry : std::filesystem::directory_iterator(
             walDir_, std::filesystem::directory_options::skip_permission_denied, ec)) {
        if (ec) return 0;
        std::error_code entryEc;
        if (!entry.is_regular_file(entryEc) || entryEc) continue;
        const std::string name = entry.path().filename().string();
        uint32_t seg = 0;
        if (!parseSegmentName(name, timelineId_, seg)) continue;
        firstSeg = std::min(firstSeg, seg);
    }
    if (firstSeg == std::numeric_limits<uint32_t>::max()) {
        earliestSeg_ = 0;
        earliestRecordLsn_ = 0;
        earliestSegValid_ = true;
        return 0;
    }
    earliestSeg_ = firstSeg;
    const Lsn boundary = static_cast<Lsn>(firstSeg) * kSegmentSize;
    const auto first = open_ && firstSeg != 0
        ? retainedRecordStart(*this, walDir_.parent_path() / "checkpoint",
                              boundary, currentLsn_)
        : std::optional<Lsn>{boundary};
    // An absent, corrupt or unrelated checkpoint does not authorize skipping
    // bytes. Fall back to the segment boundary so the normal CRC/chain scan
    // rejects a malformed retained prefix.
    earliestRecordLsn_ = first.value_or(boundary);
    earliestSegValid_ = true;
    return earliestRecordLsn_;
}

bool WALManager::truncateBefore(Lsn lsn) {
    if (!ensureOpen() || lsn == INVALID_LSN || lsn > currentLsn_) return false;

    std::lock_guard<std::mutex> processLock(*dirMutex_);
    const int walLock = acquireWalFileLock();
    if (walLock < 0) return false;

    const uint32_t keepSeg = segmentNumber(lsn);
    const uint32_t currentSeg = currentLsn_ == 0
        ? 0
        : segmentNumber(currentLsn_ - 1);
    std::vector<uint32_t> candidates;
    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(
             walDir_, std::filesystem::directory_options::skip_permission_denied, ec)) {
        if (ec) {
            releaseWalFileLock(walLock);
            return false;
        }
        std::error_code entryEc;
        if (!entry.is_regular_file(entryEc) || entryEc) continue;
        const std::string name = entry.path().filename().string();
        uint32_t seg = 0;
        if (!parseSegmentName(name, timelineId_, seg)) continue;
        if (seg < keepSeg && seg < currentSeg) candidates.push_back(seg);
    }
    std::sort(candidates.begin(), candidates.end());

    // Preflight the complete removal set before unlinking anything. A
    // partially archived range must not produce a partially truncated WAL.
    for (uint32_t segNo : candidates) {
        std::error_code statusEc;
        if (!std::filesystem::exists(donePath(segNo), statusEc) || statusEc) {
            releaseWalFileLock(walLock);
            return false;
        }
    }

    // Do not create an unreadable retained prefix. Engine checkpoints publish
    // the durable anchor before this call; standalone callers can truncate at
    // a real record boundary without such an anchor. Other cuts fail closed.
    if (!candidates.empty() &&
        !retainedRecordStart(*this, walDir_.parent_path() / "checkpoint",
                             static_cast<Lsn>(keepSeg) * kSegmentSize, lsn)) {
        releaseWalFileLock(walLock);
        return false;
    }

    bool ok = true;
    bool changed = false;
    for (uint32_t segNo : candidates) {
        std::error_code removeEc;
        if (!std::filesystem::remove(segmentPath(segNo), removeEc) && removeEc) {
            ok = false;
            continue;
        }
        changed = true;

        std::error_code markerEc;
        std::filesystem::remove(readyPath(segNo), markerEc);
        if (markerEc) ok = false;
        markerEc.clear();
        std::filesystem::remove(donePath(segNo), markerEc);
        if (markerEc) ok = false;
    }

    if (changed) {
        const int dirFd = ::open(walDir_.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (dirFd < 0 || ::fsync(dirFd) != 0) ok = false;
        if (dirFd >= 0) ::close(dirFd);
        // Removal changes the retained prefix and may have unlinked the
        // segment the cached write fd points at.
        earliestSegValid_ = false;
        closeWriteFd();
    }
    releaseWalFileLock(walLock);
    return ok;
}

void WALManager::advanceCurrentLsn(uint32_t len) {
    currentLsn_.store(currentLsn_.load(std::memory_order_relaxed) + len,
                      std::memory_order_relaxed);
}

uint32_t WALManager::computeCrc(const char* data, size_t len) const {
    return index_checksum::crc32c(data, len);
}

bool WALManager::verifyCrc(const XLogRecord& rec) const {
    return matchesRecordCrc(rec);
}

bool WALManager::ensureSegment(uint32_t segNo) {
    auto path = segmentPath(segNo);
    if (std::filesystem::exists(path)) return true;
    std::ofstream ofs(path, std::ios::binary);
    return ofs.good();
}

// Ensure writeFd_ targets the given segment, opening/switching as needed.
// Returns the raw fd or -1. The fd stays open across appends; it is reopened
// only when the stream rolls into a new segment (or after truncation).
int WALManager::segmentWriteFd(uint32_t segNo) {
    if (writeFdValid_ && writeFdSeg_ == segNo && writeFd_ >= 0) return writeFd_;
    if (!closeWriteFd()) return -1;
    if (!ensureSegment(segNo)) return -1;
    auto path = segmentPath(segNo);
    int fd = ::open(path.c_str(), O_WRONLY | O_CREAT, 0644);
    if (fd < 0) return -1;
    writeFd_ = fd;
    writeFdSeg_ = segNo;
    writeFdValid_ = true;
    return fd;
}

bool WALManager::closeWriteFd() {
    if (writeFd_ >= 0) {
        ::close(writeFd_);
        writeFd_ = -1;
    }
    writeFdValid_ = false;
    return true;
}

WALManager::AppendResult WALManager::appendBytes(const char* buf, size_t len,
                                                 bool verifyCachedTail) {
    if (!ensureOpen()) return AppendResult::Failed;
    if (len == 0) return AppendResult::Written;
    const Lsn start = currentLsn_;
    if (len > std::numeric_limits<Lsn>::max() - start) return AppendResult::Failed;
    const uint64_t first = start / kSegmentSize;
    const uint64_t last = (start + len - 1) / kSegmentSize;
    constexpr size_t capacity = kMaxRecordPayload / kSegmentSize + 2;
    if (last > std::numeric_limits<uint32_t>::max() ||
        last - first + 1 > capacity) return AppendResult::Failed;
    const auto wrongSegment = verifyCachedTail ? AppendResult::StaleTail : AppendResult::Failed;

    struct AppendSegment {
        std::filesystem::path path;
        int fd = -1;
        bool existed = false;
        bool modified = false;
        off_t size = 0;
        dev_t device = 0;
        ino_t inode = 0;
        ~AppendSegment() { if (fd >= 0) ::close(fd); }
    };
    std::array<AppendSegment, capacity> segments;
    const size_t count = static_cast<size_t>(last - first + 1);
    // Prepare all allocating paths and establish the rollback boundary before
    // any byte is changed. Future segments may be absent or empty, never data
    // belonging to a writer whose tail this manager has not refreshed.
    for (size_t i = 0; i < count; ++i) {
        auto& segment = segments[i];
        segment.path = segmentPath(static_cast<uint32_t>(first + i));
        segment.size = i == 0 ? static_cast<off_t>(start % kSegmentSize) : 0;
        struct stat status{};
        if (::stat(segment.path.c_str(), &status) == 0) {
            if (!S_ISREG(status.st_mode) || status.st_size != segment.size)
                return wrongSegment;
            segment.existed = true;
            segment.device = status.st_dev;
            segment.inode = status.st_ino;
        } else if (errno != ENOENT) {
            return wrongSegment;
        } else if (segment.size != 0) {
            return wrongSegment;
        }
    }
    if (verifyCachedTail && first != std::numeric_limits<uint32_t>::max()) {
        // A partial tail cannot have a later named segment, even an empty
        // one left by a failed append. Check this while holding the file lock.
        struct stat adjacent{};
        if (::stat(segmentPath(static_cast<uint32_t>(first + 1)).c_str(), &adjacent) == 0 ||
            errno != ENOENT) return AppendResult::StaleTail;
    }
    const auto sync = [](int fd) {
        int result;
        do { result = ::fsync(fd); } while (result != 0 && errno == EINTR);
        return result == 0;
    };
    const auto rollback = [&]() {
        bool ok = true;
        bool removed = false;
        for (size_t i = 0; i < count; ++i) {
            auto& segment = segments[i];
            if (segment.fd < 0) continue;
            if (segment.existed && segment.modified) {
                int result;
                do { result = ::ftruncate(segment.fd, segment.size); }
                while (result != 0 && errno == EINTR);
                if (result != 0 || !sync(segment.fd)) ok = false;
            }
        }
        // Remove new names from the end. If unlink itself fails, keep the
        // preceding new names as well: no hole may hide the damaged suffix
        // from another manager's adjacent-segment refresh check.
        for (size_t i = count; i-- > 0;) {
            auto& segment = segments[i];
            if (segment.fd < 0 || segment.existed) continue;
            int result;
            do { result = ::unlink(segment.path.c_str()); }
            while (result != 0 && errno == EINTR);
            if (result == 0) removed = true;
            else if (errno != ENOENT) { ok = false; break; }
        }
        if (removed && !sync(directoryFd_)) ok = false;
        // A failed cleanup cannot be trusted by the hot append fast path.
        // Reopening must validate the actual on-disk stream before reuse.
        if (!ok) open_ = false;
        return AppendResult::Failed;
    };

    size_t written = 0;
    for (size_t i = 0; i < count; ++i) {
        auto& segment = segments[i];
        const uint32_t number = static_cast<uint32_t>(first + i);
        struct stat cached{};
        const bool sameFile = writeFdValid_ && writeFd_ >= 0 && writeFdSeg_ == number &&
            segment.existed && ::fstat(writeFd_, &cached) == 0 &&
            cached.st_dev == segment.device && cached.st_ino == segment.inode &&
            cached.st_size == segment.size;
        // The fast path encoded xl_prev from this descriptor's cached
        // history. A replacement of the same length still requires a rescan.
        if (verifyCachedTail && !sameFile) {
            // A replaced file does not inherit the old file's fsync proof.
            lastSyncedLsn_ = 0;
            return AppendResult::StaleTail;
        }
        if (sameFile) {
            segment.fd = writeFd_;
            writeFd_ = -1;
            writeFdValid_ = false;
        } else {
            closeWriteFd();
            const int flags = O_WRONLY | (segment.existed ? 0 : O_CREAT | O_EXCL);
            do { segment.fd = ::open(segment.path.c_str(), flags, 0644); }
            while (segment.fd < 0 && errno == EINTR);
            if (segment.fd < 0) return rollback();
            struct stat opened{};
            if (::fstat(segment.fd, &opened) != 0 ||
                !S_ISREG(opened.st_mode) || opened.st_size != segment.size ||
                (segment.existed && (opened.st_dev != segment.device ||
                                     opened.st_ino != segment.inode))) {
                return rollback();
            }
        }
        const size_t chunk = static_cast<size_t>(std::min<uint64_t>(
            len - written, kSegmentSize - static_cast<uint64_t>(segment.size)));
        size_t complete = 0;
        while (complete < chunk) {
            const auto offset = segment.size + static_cast<off_t>(complete);
            const ssize_t n = ::pwrite(segment.fd, buf + written + complete, chunk - complete, offset);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) return rollback();
            segment.modified = true;
            complete += static_cast<size_t>(n);
        }
        written += chunk;
    }
    // Retain only the last descriptor as the normal cached append fd. The
    // local owners close earlier segments on success and all on failure.
    writeFd_ = segments[count - 1].fd;
    segments[count - 1].fd = -1;
    writeFdSeg_ = static_cast<uint32_t>(last);
    writeFdValid_ = true;
    return AppendResult::Written;
}

bool WALManager::readBytes(uint64_t offset, char* buf, size_t len) const {
    uint64_t remaining = len;
    char* ptr = buf;
    while (remaining > 0) {
        uint32_t segNo = segmentNumber(offset);
        uint32_t off = segmentOffset(offset);
        auto path = segmentPath(segNo);
        int fd;
        do {
            fd = ::open(path.c_str(), O_RDONLY);
        } while (fd < 0 && errno == EINTR);
        if (fd < 0) return false;
        uint64_t chunk = std::min(remaining, kSegmentSize - off);
        const bool complete = readCompleteAt(fd, off, ptr, static_cast<size_t>(chunk));
        ::close(fd);
        if (!complete) return false;
        ptr += chunk;
        offset += chunk;
        remaining -= chunk;
    }
    return true;
}

bool WALManager::syncSegment(uint32_t segNo) {
    // Reuse the long-lived append descriptor when it targets this segment;
    // otherwise open briefly read-only (fsync does not require write access).
    if (writeFdValid_ && writeFdSeg_ == segNo && writeFd_ >= 0) {
        return syncFileDescriptor(writeFd_);
    }
    auto path = segmentPath(segNo);
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) return false;
    const bool synced = syncFileDescriptor(fd);
    ::close(fd);
    return synced;
}

Lsn WALManager::XLogInsert(uint8_t rmid, uint8_t info, uint64_t xid,
                           const std::vector<char>& data) {
    static_assert(sizeof(XLogRecHeader) + kMaxRecordPayload + MAXALIGN - 1 <=
                  std::numeric_limits<uint32_t>::max());
    if (data.size() > kMaxRecordPayload) return INVALID_LSN;
    const uint32_t totalLen = static_cast<uint32_t>(alignLen(
        sizeof(XLogRecHeader) + data.size(), MAXALIGN));

    std::lock_guard<std::mutex> processLock(*dirMutex_);
    // Lock acquisition verifies the directory both before and after flock.
    // A cold writer or a writer with an incomplete rollback still reopens.
    if (!open_ && !ensureOpen()) return INVALID_LSN;
    const int walLock = acquireWalFileLock();
    if (walLock < 0) return INVALID_LSN;
    struct Unlock {
        int fd;
        ~Unlock() { WALManager::releaseWalFileLock(fd); }
    } unlock{walLock};

    const auto refreshTail = [&]() {
        const Lsn previousEnd = currentLsn_;
        // The stream moved; the cached write fd may point at a removed or
        // rewritten segment. Force a reopen on next append.
        closeWriteFd();
        earliestSegValid_ = false;
        if (refreshCurrentLsnFromDisk() && scanWalTail()) return true;
        // refreshCurrentLsnFromDisk updates the offset before scanWalTail
        // proves it. Don't publish that position or any fsync proof for the
        // now unvalidated stream, and require a full reopen on retry.
        currentLsn_.store(previousEnd, std::memory_order_relaxed);
        lastSyncedLsn_ = 0;
        open_ = false;
        return false;
    };
    std::string record;
    record.reserve(totalLen);
    record.resize(sizeof(XLogRecHeader));
    if (!data.empty()) record.append(data.data(), data.size());
    record.resize(totalLen, '\0');

    const auto append = [&](bool verifyCachedTail) {
        XLogRecHeader header{lastRecordLsn_, totalLen,
                             (static_cast<uint32_t>(rmid) << 8) | info, xid, 0};
        std::memcpy(record.data(), &header, sizeof(header));
        header.xl_crc = computeCrc(record.data(), record.size());
        std::memcpy(record.data(), &header, sizeof(header));
        return appendBytes(record.data(), record.size(), verifyCachedTail);
    };
    Lsn recLsn = currentLsn_;
    const uint32_t offset = segmentOffset(recLsn);
    const bool inCachedTail = hasLastRecord_ && offset != 0 &&
        totalLen <= kSegmentSize - offset && writeFdValid_ && writeFd_ >= 0 &&
        writeFdSeg_ == segmentNumber(recLsn);
    auto result = inCachedTail ? append(true) : AppendResult::StaleTail;
    if (result == AppendResult::StaleTail) {
        // Slow path for cold or crossing appends, or after a peer changed
        // the warm tail. Rebuild xl_prev before writing a byte.
        if ((inCachedTail || !validateAppendOffset()) && !refreshTail()) return INVALID_LSN;
        if (currentLsn_ != 0 && !hasLastRecord_ && !scanWalTail()) return INVALID_LSN;
        recLsn = currentLsn_;
        result = append(false);
    }
    if (result != AppendResult::Written) return INVALID_LSN;
    uint32_t prevSeg = segmentNumber(recLsn);
    // Advance the incremental tail state together with the LSN.
    lastRecordLsn_ = recLsn;
    hasLastRecord_ = true;
    lastRecordTotLen_ = totalLen;
    advanceCurrentLsn(totalLen);
    uint32_t newSeg = segmentNumber(currentLsn_);
    if (newSeg != prevSeg) {
        // The previous segment is now complete; mark it ready for archiving.
        markSegmentReadyForArchiveLocked(prevSeg);
    }
    return recLsn;
}

bool WALManager::XLogFlush(Lsn targetLsn) {
    if (!ensureOpen() || targetLsn == INVALID_LSN) return false;
    // ---- Group commit gate ----------------------------------------------
    // Serialize flushes on a dedicated mutex BEFORE dirMutex_.  While one
    // thread fsyncs inside dirMutex_, queued committers block here rather
    // than on dirMutex_, so concurrent XLogInserts keep appending; when
    // the in-flight fsync lands, its synced prefix almost always already
    // covers the waiters' targets and they return from the durable-prefix
    // check without any fsync of their own.  A slow jbd2 commit costs a
    // waiter one queue delay instead of serializing N full fsyncs under
    // the insert lock (the observed world-stop pattern: every connection
    // stalls ~30s while commits queue behind each other's fsync).
    std::lock_guard<std::mutex> flushQueue(flushMutex_);
    std::lock_guard<std::mutex> processLock(*dirMutex_);
    const int walLock = acquireWalFileLock();
    if (walLock < 0) return false;
    if (targetLsn > currentLsn_) {
        releaseWalFileLock(walLock);
        return false;
    }
    // The synced prefix ends just before lastSyncedLsn_. A record beginning
    // there still needs to be flushed, even if the previous record was synced.
    const Lsn synced = currentFlushLsn();
    if (targetLsn != 0 && targetLsn < synced) {
        releaseWalFileLock(walLock);
        return true;
    }
    Lsn endLsn = targetLsn;
    if (targetLsn < currentLsn_) {
        if (hasLastRecord_ && targetLsn == lastRecordLsn_) {
            endLsn = targetLsn + lastRecordTotLen_;
        } else {
            const auto record = ReadRecord(targetLsn);
            if (!record) {
                releaseWalFileLock(walLock);
                return false;
            }
            endLsn = targetLsn + record->header.xl_tot_len;
        }
        if (endLsn <= targetLsn || endLsn > currentLsn_) {
            releaseWalFileLock(walLock);
            return false;
        }
    }
    if (endLsn <= synced) {
        releaseWalFileLock(walLock);
        return true;
    }
    const uint32_t startSeg = std::max(segmentNumber(earliestAvailableLsn()), segmentNumber(synced));
    const uint32_t endSeg = segmentNumber(endLsn - 1);
    if (startSeg > endSeg) {
        releaseWalFileLock(walLock);
        return false;
    }
    for (uint64_t seg = startSeg; seg <= endSeg; ++seg) {
        if (!syncSegment(static_cast<uint32_t>(seg))) {
            releaseWalFileLock(walLock);
            return false;
        }
    }
    // A segment's contents and its directory entry must both survive a crash.
    if ((synced == 0 || segmentNumber(synced - 1) != endSeg) && !syncFileDescriptor(directoryFd_)) {
        releaseWalFileLock(walLock);
        return false;
    }
    if (synced == 0) {
        const auto parent = walDir_.parent_path();
        if (!syncDirectory(parent.empty() ? std::filesystem::path(".") : parent)) {
            releaseWalFileLock(walLock);
            return false;
        }
    }
    // fsync covers the whole file. Include pending records in that same
    // final segment, but never publish part of a record spanning two files.
    const Lsn written = currentWriteLsn();
    lastSyncedLsn_ = segmentNumber(written - 1) == endSeg ? written : endLsn;
    releaseWalFileLock(walLock);
    return true;
}

std::optional<Lsn> WALManager::lastRecordPosition() const {
    std::lock_guard<std::mutex> lock(*dirMutex_);
    if (!open_ || !hasLastRecord_) return std::nullopt;
    return lastRecordLsn_;
}

std::optional<XLogRecord> WALManager::ReadRecord(Lsn lsn) const {
    if (!open_) return std::nullopt;
    auto record = readRecordPayload(lsn, currentWriteLsn(), [&](Lsn offset, char* bytes, size_t count) {
        return readBytes(offset, bytes, count);
    });
    if (record && !verifyCrc(*record)) return std::nullopt;
    return record;
}

std::optional<XLogRecord> WALManager::ReadNextRecord(Lsn lsn) const {
    if (lsn == 0) {
        return ReadRecord(earliestAvailableLsn());
    }
    auto rec = ReadRecord(lsn);
    if (!rec) return std::nullopt;
    Lsn next = lsn + rec->header.xl_tot_len;
    if (next < lsn) return std::nullopt;
    return readWalRecord(*this, next, rec) ? std::move(rec) : std::nullopt;
}

std::optional<Lsn> WALManager::findLastCheckpointLsn() const {
    Lsn lsn = earliestAvailableLsn();
    std::optional<Lsn> lastCp;
    while (true) {
        std::optional<XLogRecord> rec;
        if (!readWalRecord(*this, lsn, rec)) return std::nullopt;
        if (!rec) break;
        if (rec->rmid() == RM_CHECKPOINT_ID) {
            lastCp = lsn;
        }
        lsn += rec->header.xl_tot_len;
    }
    return lastCp;
}

std::optional<XLogRecord> WALManager::readCheckpoint(Lsn lsn) const {
    return ReadRecord(lsn);
}

void WALManager::reset() {
    if (!ensureOpen()) return;
    std::lock_guard<std::mutex> processLock(*dirMutex_);
    const int walLock = acquireWalFileLock();
    if (walLock < 0) return;
    std::error_code ec;
    // Close the append descriptor before unlinking the segments it targets.
    closeWriteFd();
    for (const auto& entry : std::filesystem::directory_iterator(walDir_)) {
        std::filesystem::remove_all(entry.path(), ec);
    }
    lastSyncedLsn_ = 0;
    currentLsn_ = 0;
    timelineId_ = 1;
    lastRecordLsn_ = 0;
    hasLastRecord_ = false;
    lastRecordTotLen_ = 0;
    earliestSeg_ = 0;
    earliestRecordLsn_ = 0;
    earliestSegValid_ = false;
    releaseWalFileLock(walLock);
}

// ============================================================================
// Helpers for decoding common payload layouts
// ============================================================================

namespace {

// Payload layout for HEAP records:
//   uint32_t nameLen
//   nameLen bytes table name
//   uint32_t blockNum
//   uint32_t forkNum
//   uint16_t slotId
//   [HEAP_INSERT/UPDATE:] uint32_t rowLen + rowData
//   [HEAP_DELETE:] uint64_t xmax
//   [HEAP_UPDATE:] uint32_t newBlockNum, uint32_t newForkNum, uint16_t newSlotId

bool readU32(const char*& p, const char* end, uint32_t& out) {
    if (p > end || static_cast<size_t>(end - p) < sizeof(uint32_t)) return false;
    std::memcpy(&out, p, sizeof(out));
    p += sizeof(out);
    return true;
}
bool readU16(const char*& p, const char* end, uint16_t& out) {
    if (p > end || static_cast<size_t>(end - p) < sizeof(uint16_t)) return false;
    std::memcpy(&out, p, sizeof(out));
    p += sizeof(out);
    return true;
}
bool readU64(const char*& p, const char* end, uint64_t& out) {
    if (p > end || static_cast<size_t>(end - p) < sizeof(uint64_t)) return false;
    std::memcpy(&out, p, sizeof(out));
    p += sizeof(out);
    return true;
}
bool readString(const char*& p, const char* end, std::string& out) {
    uint32_t len = 0;
    if (!readU32(p, end, len)) return false;
    if (p > end || static_cast<size_t>(end - p) < len) return false;
    out.assign(p, len);
    p += len;
    return true;
}

} // namespace

bool RedoApplyRecord(const XLogRecord& rec,
                     const std::function<bool(const std::string& tableName,
                                              uint32_t blockNum, uint32_t forkNum,
                                              const char* pageData, size_t pageLen)>& redoPageImage,
                     const std::function<bool(const std::string& tableName,
                                              uint32_t blockNum, uint32_t forkNum,
                                              uint16_t slotId, const char* rowData, size_t rowLen)>& redoInsert,
                     const std::function<bool(const std::string& tableName,
                                              uint32_t blockNum, uint32_t forkNum,
                                              uint16_t slotId, uint64_t xmax)>& redoDelete,
                     const std::function<bool(const std::string& tableName,
                                              uint32_t oldBlock, uint32_t oldFork,
                                              uint16_t oldSlot,
                                              uint32_t newBlock, uint32_t newFork,
                                              uint16_t newSlot,
                                              const char* rowData, size_t rowLen)>& redoUpdate) {
    const char* p = rec.data.data();
    const char* end = p + rec.data.size();
    uint8_t rmid = rec.rmid();
    uint8_t info = rec.info();

    if (rmid == RM_HEAP_ID) {
        if (info == XLOG_HEAP_PAGE_BEFORE || info == XLOG_HEAP_PAGE_AFTER) {
            heap_wal_identity::PageImage image;
            if (!heap_wal_identity::decodePageImage(rec, image)) return false;
            const std::string tableName(image.table);
            if (image.gapLength == 0) {
                return redoPageImage(tableName, image.block, image.fork,
                                     image.bytes, image.storedLength);
            }
            std::array<char, PgPage::PAGE_SIZE> page;
            std::memcpy(page.data(), image.bytes, image.gapOffset);
            std::memset(page.data() + image.gapOffset, 0, image.gapLength);
            std::memcpy(page.data() + image.gapOffset + image.gapLength,
                        image.bytes + image.gapOffset, image.storedLength - image.gapOffset);
            return redoPageImage(tableName, image.block, image.fork, page.data(), page.size());
        }

        std::string tableName;
        if (!readString(p, end, tableName)) return false;
        uint32_t blockNum = 0, forkNum = 0;
        uint16_t slotId = 0;
        if (!readU32(p, end, blockNum)) return false;
        if (!readU32(p, end, forkNum)) return false;
        if (!readU16(p, end, slotId)) return false;

        if (info == XLOG_HEAP_INSERT) {
            uint32_t rowLen = 0;
            if (!readU32(p, end, rowLen)) return false;
            if (p > end || static_cast<size_t>(end - p) < rowLen) return false;
            return redoInsert(tableName, blockNum, forkNum, slotId, p, rowLen);
        } else if (info == XLOG_HEAP_DELETE) {
            uint64_t xmax = 0;
            if (!readU64(p, end, xmax)) return false;
            return redoDelete(tableName, blockNum, forkNum, slotId, xmax);
        } else if (info == XLOG_HEAP_UPDATE || info == XLOG_HEAP_HOT_UPDATE) {
            uint32_t newBlock = 0, newFork = 0;
            uint16_t newSlot = 0;
            uint32_t rowLen = 0;
            if (!readU32(p, end, newBlock)) return false;
            if (!readU32(p, end, newFork)) return false;
            if (!readU16(p, end, newSlot)) return false;
            if (!readU32(p, end, rowLen)) return false;
            if (p > end || static_cast<size_t>(end - p) < rowLen) return false;
            return redoUpdate(tableName, blockNum, forkNum, slotId, newBlock, newFork, newSlot, p, rowLen);
        }
        return false;
    } else if (rmid == RM_XACT_ID) {
        return true;
    } else if (rmid == RM_SMGR_ID) {
        return true;
    } else if (rmid == RM_CHECKPOINT_ID) {
        return true;
    }
    return false;
}

} // namespace dbms
