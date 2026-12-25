#include "oid.h"
#include "access/IndexFileUtil.h"
#include "common/DbError.h"
#include <algorithm>
#include <cerrno>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <optional>
#include <unordered_map>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace dbms {

namespace {
struct CounterReceipt {
    uint64_t next;
    struct stat generation;
};

struct CounterState {
    uint64_t watermark = 0;
    std::optional<CounterReceipt> saved;
};

// Physical DDL rollback can restore an older counter file, but active
// backends still hold object identities allocated after that snapshot.
// Preserve the allocation watermark independently of transactional files.
struct OidWatermarkState {
    std::mutex mutex;
    std::unordered_map<std::string, CounterState> values;
};

OidWatermarkState& oidWatermarkState() {
    // StorageEngine can construct catalog generators from global startup.
    // Initialize on first use so their translation-unit order cannot access
    // an unordered_map whose constructor has not run yet.
    // Global catalogs may persist from their destructors after ordinary
    // function-local statics have been destroyed. This process-lifetime
    // registry must outlive them too.
    static OidWatermarkState* state = new OidWatermarkState;
    return *state;
}

Oid rememberOidWatermark(const std::string& path, Oid next) {
    auto& state = oidWatermarkState();
    std::lock_guard<std::mutex> lock(state.mutex);
    auto& watermark = state.values[path].watermark;
    watermark = std::max(watermark, static_cast<uint64_t>(next));
    return static_cast<Oid>(watermark);
}

Oid reserveOidRange(const std::string& path, std::atomic<Oid>& next,
                    uint32_t count) {
    auto& state = oidWatermarkState();
    std::lock_guard<std::mutex> lock(state.mutex);
    auto& watermark = state.values[path].watermark;
    const uint64_t start = std::max(watermark,
        static_cast<uint64_t>(next.load(std::memory_order_relaxed)));
    const uint64_t end = start + count;
    if (end > std::numeric_limits<Oid>::max()) {
        throw DbError("54000", "object identifier space exhausted");
    }
    watermark = end;
    next.store(static_cast<Oid>(end), std::memory_order_relaxed);
    return static_cast<Oid>(start);
}

bool matchesReceipt(const std::optional<CounterReceipt>& saved, uint64_t next,
                    const struct stat& current) {
    if (!saved || saved->next != next || !S_ISREG(current.st_mode)) return false;
    const auto& last = saved->generation;
    return last.st_dev == current.st_dev && last.st_ino == current.st_ino &&
        last.st_mode == current.st_mode && last.st_size == current.st_size &&
        last.st_mtim.tv_sec == current.st_mtim.tv_sec &&
        last.st_mtim.tv_nsec == current.st_mtim.tv_nsec &&
        last.st_ctim.tv_sec == current.st_ctim.tv_sec &&
        last.st_ctim.tv_nsec == current.st_ctim.tv_nsec;
}

bool writeCounter(const std::string& path, uint64_t next,
                  std::optional<CounterReceipt>& saved) {
    saved.reset();
    const auto bytes = std::to_string(next) + '\n';
    // Preserve the ordinary counter write and its durability policy. Take the
    // receipt from the descriptor actually written, not from a later lookup
    // of a name that a physical restore might have replaced.
    const int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0666);
    if (fd < 0) return false;
    size_t written = 0;
    while (written != bytes.size()) {
        const auto result = ::write(fd, bytes.data() + written, bytes.size() - written);
        if (result < 0 && errno == EINTR) continue;
        if (result <= 0) break;
        written += static_cast<size_t>(result);
    }
    struct stat generation {};
    const bool captured = written == bytes.size() &&
        ::fstat(fd, &generation) == 0 && S_ISREG(generation.st_mode) &&
        generation.st_size == static_cast<off_t>(bytes.size());
    if (::close(fd) != 0 || written != bytes.size()) return false;
    if (captured) saved = CounterReceipt{next, generation};
    return true;
}
} // namespace

OidGenerator::OidGenerator(const std::string& persistPath, Reuse reuse)
    : persistPath_(std::filesystem::absolute(persistPath).string())
    , counterKey_(std::filesystem::path(persistPath_).lexically_normal().string())
    , freeListPath_(persistPath_ + ".free")
    , reuse_(reuse) {
    std::ifstream in(persistPath_);
    uint32_t val = 0;
    if (in >> val) {
        nextOid_.store(val, std::memory_order_relaxed);
    }
    nextOid_.store(rememberOidWatermark(counterKey_, nextOid_.load()),
                   std::memory_order_relaxed);
    if (reuse_ == Reuse::Allowed) loadFreeList();
}

void OidGenerator::advanceToAtLeast(Oid floor) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto& state = oidWatermarkState();
    std::lock_guard<std::mutex> watermarkLock(state.mutex);
    auto& watermark = state.values[counterKey_].watermark;
    watermark = std::max<uint64_t>(watermark, std::max(floor, nextOid_.load(std::memory_order_relaxed)));
    nextOid_.store(static_cast<Oid>(watermark), std::memory_order_relaxed);
}

void OidGenerator::loadFreeList() {
    std::ifstream in(freeListPath_);
    if (!in) return;
    Oid oid = 0;
    while (in >> oid) {
        if (oid >= kFirstUserOid) {
            freeList_.insert(oid);
        }
    }
}

void OidGenerator::persistFreeList() {
    std::ofstream out(freeListPath_);
    if (!out) return;
    for (Oid oid : freeList_) {
        out << oid << "\n";
    }
}

Oid OidGenerator::allocate(bool deferPersistence) {
    if (reuse_ == Reuse::Allowed) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!freeList_.empty()) {
            auto it = freeList_.begin();
            Oid oid = *it;
            freeList_.erase(it);
            if (!deferPersistence) persistFreeList();
            return oid;
        }
    }

    Oid oid = reserveOidRange(counterKey_, nextOid_, 1);
    // Lazy persist: write every 100 allocations
    if (!deferPersistence && oid % 100 == 0) {
        (void)persist();
    }
    return oid;
}

Oid OidGenerator::allocateBatch(uint32_t count) {
    if (count == 0) return kInvalidOid;
    Oid start = reserveOidRange(counterKey_, nextOid_, count);
    (void)persist();
    return start;
}

Oid OidGenerator::peekNext() const {
    return nextOid_.load(std::memory_order_relaxed);
}

bool OidGenerator::counterIsCurrent() const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto& state = oidWatermarkState();
    std::lock_guard<std::mutex> watermarkLock(state.mutex);
    const auto found = state.values.find(counterKey_);
    const auto local = static_cast<uint64_t>(nextOid_.load(std::memory_order_relaxed));
    const auto wanted = found == state.values.end() ? local : std::max(local, found->second.watermark);
    struct stat attributes {};
    if (::lstat(persistPath_.c_str(), &attributes) != 0 || !S_ISREG(attributes.st_mode))
        return false;
    if (found != state.values.end() && matchesReceipt(found->second.saved, wanted, attributes))
        return true;
    std::ifstream in(persistPath_);
    uint64_t persisted = 0;
    if (!(in >> persisted) || persisted != wanted) return false;
    in >> std::ws;
    return in.eof() && !in.bad();
}

bool OidGenerator::persist(bool includeFreeList) {
    std::lock_guard<std::mutex> lock(mutex_);
    // An older instance must not publish a counter below a range reserved by
    // another instance for this same file.
    auto& state = oidWatermarkState();
    std::lock_guard<std::mutex> watermarkLock(state.mutex);
    auto& counter = state.values[counterKey_];
    auto& watermark = counter.watermark;
    watermark = std::max(watermark,
        static_cast<uint64_t>(nextOid_.load(std::memory_order_relaxed)));
    nextOid_.store(static_cast<Oid>(watermark), std::memory_order_relaxed);
    if (includeFreeList) {
        counter.saved.reset();
        // The column undo journal protects the reusable IDs. The counter
        // keeps its high-water mark across rollback and is replaced atomically.
        const auto publish = [](const std::string& path, const std::string& bytes) {
            struct stat attributes {};
            std::optional<mode_t> mode;
            if (::lstat(path.c_str(), &attributes) == 0) {
                if (!S_ISREG(attributes.st_mode)) return false;
                mode = attributes.st_mode & 0777;
            } else if (errno != ENOENT) {
                return false;
            }
            return index_file::writeAtomically(path, bytes, index_file::DirectorySync::RetryOnce, mode);
        };
        std::string freeIds;
        for (Oid oid : freeList_) freeIds += std::to_string(oid) + '\n';
        return publish(persistPath_, std::to_string(watermark) + '\n') &&
               publish(freeListPath_, freeIds);
    }
    if (counter.saved && counter.saved->next == watermark) {
        struct stat current {};
        if (::lstat(persistPath_.c_str(), &current) == 0 &&
            matchesReceipt(counter.saved, watermark, current))
            return true;
    }
    return writeCounter(persistPath_, watermark, counter.saved);
}

void OidGenerator::setNext(Oid next) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        nextOid_.store(next, std::memory_order_relaxed);
    }
    (void)persist();
}

void OidGenerator::deallocate(Oid oid, bool deferPersistence) {
    if (reuse_ == Reuse::Never || oid < kFirstUserOid) return;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        freeList_.insert(oid);
    }
        if (!deferPersistence) persistFreeList();
}

size_t OidGenerator::freeCount() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return freeList_.size();
}

} // namespace dbms
