#include "TxnIdGenerator.h"
#include "access/IndexFileUtil.h"
#include "common/DbError.h"

#include <algorithm>
#include <cstring>
#include <string_view>
#include <limits>
#include <string>
#include <cerrno>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

namespace dbms {

namespace {

constexpr uint32_t kTxnIdMagic = 0x31444958u;  // 'XID1'
constexpr uint32_t kTxnIdVersion = 1;
constexpr size_t kLegacyStateSize = sizeof(uint64_t) * 2;
constexpr size_t kStatePayloadSize = sizeof(uint32_t) * 2 + sizeof(uint64_t) * 2;
constexpr size_t kStateSize = kStatePayloadSize + sizeof(uint64_t);
// HeapTupleFields currently stores xmin/xmax as 32-bit values and there is
// no epoch/freeze scheme to disambiguate wraparound.  Do not allocate a full
// transaction ID that the durable tuple header would silently truncate.
constexpr uint64_t kMaxHeapTupleXid =
    std::numeric_limits<uint32_t>::max();

class CounterFileLock {
public:
    explicit CounterFileLock(const std::string& statePath) {
        const std::string path = statePath + ".lock";
        fd_ = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK, 0600);
        if (fd_ < 0) return;
        struct stat info{};
        if (::fstat(fd_, &info) != 0 || !S_ISREG(info.st_mode)) {
            ::close(fd_);
            fd_ = -1;
            return;
        }
        while (::flock(fd_, LOCK_EX) != 0) {
            if (errno == EINTR) continue;
            ::close(fd_);
            fd_ = -1;
            return;
        }
    }
    ~CounterFileLock() {
        if (fd_ >= 0) {
            (void)::flock(fd_, LOCK_UN);
            (void)::close(fd_);
        }
    }
    bool ok() const { return fd_ >= 0; }
    CounterFileLock(const CounterFileLock&) = delete;
    CounterFileLock& operator=(const CounterFileLock&) = delete;
private:
    int fd_ = -1;
};

uint64_t checksum(const char* data, size_t size) {
    uint64_t hash = 1469598103934665603ULL;
    for (size_t i = 0; i < size; ++i) {
        hash ^= static_cast<unsigned char>(data[i]);
        hash *= 1099511628211ULL;
    }
    return hash;
}

template <typename T>
void append(std::string& bytes, const T& value) {
    bytes.append(reinterpret_cast<const char*>(&value), sizeof(value));
}

template <typename T>
bool extract(std::string_view bytes, size_t& offset, T& value) {
    if (offset > bytes.size() || bytes.size() - offset < sizeof(value)) return false;
    std::memcpy(&value, bytes.data() + offset, sizeof(value));
    offset += sizeof(value);
    return true;
}

}  // namespace

TxnIdGenerator& TxnIdGenerator::instance() {
    static TxnIdGenerator gen;
    return gen;
}

TxnIdGenerator::TxnIdGenerator() {
    CounterFileLock lock(persistPath_);
    healthy_ = lock.ok() && load();
}

bool TxnIdGenerator::load() {
    // A different process can publish a new counter between snapshots.
    // Reopen it under the counter lock, then validate and read the same
    // file descriptor. Never treat a dangling link as an unused counter.
    const int fd = ::open(persistPath_.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (fd < 0) return errno == ENOENT && nextTxId_ == 1 && maxCommitted_ == 0;
    struct CloseFile {
        int fd;
        ~CloseFile() { ::close(fd); }
    } closeFile{fd};
    struct stat info{};
    if (::fstat(fd, &info) != 0 || !S_ISREG(info.st_mode) ||
        (info.st_size != kLegacyStateSize && info.st_size != kStateSize)) return false;

    // Reserve one extra byte to reject trailing data. Short reads must
    // not allow a damaged current record to be decoded as a legacy one.
    char buffer[kStateSize + 1];
    const auto size = static_cast<size_t>(info.st_size);
    size_t used = 0;
    while (used < sizeof(buffer)) {
        const ssize_t n = ::read(fd, buffer + used, sizeof(buffer) - used);
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) return false;
        if (!n) break;
        used += static_cast<size_t>(n);
    }
    if (used != size) return false;
    const std::string_view bytes(buffer, used);

    uint64_t parsedNext = 0;
    uint64_t parsedHighWater = 0;
    size_t offset = 0;
    if (bytes.size() == kLegacyStateSize) {
        if (!extract(bytes, offset, parsedNext) ||
            !extract(bytes, offset, parsedHighWater)) {
            return false;
        }
    } else {
        uint32_t magic = 0;
        uint32_t version = 0;
        uint64_t storedChecksum = 0;
        if (!extract(bytes, offset, magic) || !extract(bytes, offset, version) ||
            !extract(bytes, offset, parsedNext) ||
            !extract(bytes, offset, parsedHighWater) ||
            !extract(bytes, offset, storedChecksum) || magic != kTxnIdMagic ||
            version != kTxnIdVersion ||
            storedChecksum != checksum(bytes.data(), kStatePayloadSize)) {
            return false;
        }
    }
    if (offset != bytes.size() || parsedNext == 0 ||
        parsedHighWater >= parsedNext) {
        return false;
    }

    nextTxId_ = std::max(nextTxId_, parsedNext);
    // Old files tracked only committed transactions.  Advancing to the last
    // allocated ID is conservative for snapshot xmax and prevents an aborted
    // or prepared gap from lowering the horizon after restart.
    maxCommitted_ = std::max(maxCommitted_, std::max(parsedHighWater, nextTxId_ - 1));
    return true;
}

bool TxnIdGenerator::save(uint64_t nextTxId,
                          uint64_t allocationHighWater) const {
    std::string bytes;
    bytes.reserve(kStateSize);
    append(bytes, kTxnIdMagic);
    append(bytes, kTxnIdVersion);
    append(bytes, nextTxId);
    append(bytes, allocationHighWater);
    const uint64_t stateChecksum = checksum(bytes.data(), bytes.size());
    append(bytes, stateChecksum);
    return index_file::writeAtomically(persistPath_, bytes);
}

uint64_t TxnIdGenerator::nextTxId() {
    std::lock_guard<std::mutex> lock(mtx_);
    CounterFileLock fileLock(persistPath_);
    if (!fileLock.ok() || !healthy_) return 0;
    if (!load()) {
        healthy_ = false;
        return 0;
    }
    if (!healthy_ || nextTxId_ > kMaxHeapTupleXid) return 0;

    const uint64_t id = nextTxId_;
    const uint64_t persistedNext = id + 1;
    const uint64_t persistedHighWater = std::max(maxCommitted_, id);
    if (!save(persistedNext, persistedHighWater)) return 0;

    nextTxId_ = persistedNext;
    maxCommitted_ = persistedHighWater;
    return id;
}

uint64_t TxnIdGenerator::maxCommittedTxId() const {
    std::lock_guard<std::mutex> lock(mtx_);
    CounterFileLock fileLock(persistPath_);
    if (!fileLock.ok())
        throw DbError("58030", "could not lock durable transaction counter");
    auto* generator = const_cast<TxnIdGenerator*>(this);
    if (!healthy_ || !generator->load()) {
        generator->healthy_ = false;
        throw DbError("58030", "durable transaction counter is invalid or missing");
    }
    return maxCommitted_;
}

bool TxnIdGenerator::advancePast(uint64_t recoveredTxId) {
    if (recoveredTxId > kMaxHeapTupleXid) return false;
    std::lock_guard<std::mutex> lock(mtx_);
    CounterFileLock fileLock(persistPath_);
    if (!fileLock.ok() || !healthy_) return false;
    if (!load()) {
        healthy_ = false;
        return false;
    }
    if (recoveredTxId < nextTxId_) return true;

    // The exhausted next value UINT32_MAX+1 is representable in the durable
    // 64-bit counter; nextTxId() will refuse further heap XID allocations.
    const uint64_t next = recoveredTxId + 1;
    const uint64_t highWater = std::max(maxCommitted_, recoveredTxId);
    if (!save(next, highWater)) return false;
    nextTxId_ = next;
    maxCommitted_ = highWater;
    return true;
}

void TxnIdGenerator::notifyCommit(uint64_t txId) {
    std::lock_guard<std::mutex> lock(mtx_);
    // Allocation is the durability point for both nextTxId and the snapshot
    // horizon, so COMMIT does not need a second file rewrite.  Keep this
    // update for legacy/recovery callers that notify an older allocated ID.
    if (healthy_ && txId != 0 && txId < nextTxId_ && txId > maxCommitted_) {
        maxCommitted_ = txId;
    }
}

} // namespace dbms
