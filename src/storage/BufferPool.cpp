#include "BufferPool.h"
#include "storage/PageCrypto.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <sys/stat.h>
#include <unistd.h>

namespace dbms {

namespace {
// A notification can finish one load while another starts before this waiter
// reacquires the mutex. Register for one wait only, then let the caller recheck
// state and register for the current generation. Never retain a vector reference
// across wait: the loader may erase its entire map entry before waking us.
template<class WaiterMap>
void waitForPageLoadChange(std::unique_lock<std::mutex>& lock,
                           WaiterMap& waiters, uint32_t pageId) {
    std::condition_variable cv;
    const auto unregister = [&] {
        const auto entry = waiters.find(pageId);
        if (entry == waiters.end()) return;
        auto& registered = entry->second;
        registered.erase(std::remove(registered.begin(), registered.end(), &cv),
                         registered.end());
        if (registered.empty()) waiters.erase(entry);
    };
    try {
        waiters[pageId].push_back(&cv);
        cv.wait(lock);
    } catch (...) {
        unregister();
        throw;
    }
    unregister();
}
// The orphan waiter vector itself remains alive across a wait, even when a
// draining unpin clears its contents. Remove our own registration on every
// exit so a spurious wake or allocation failure cannot leave an expired CV.
template<class WaitAction>
void waitForOrphanChange(std::unique_lock<std::mutex>& lock,
                         std::vector<std::condition_variable*>& waiters,
                         WaitAction waitAction) {
    std::condition_variable cv;
    const auto unregister = [&] {
        waiters.erase(std::remove(waiters.begin(), waiters.end(), &cv), waiters.end());
    };
    try {
        waiters.push_back(&cv);
        waitAction(cv, lock);
    } catch (...) {
        unregister();
        throw;
    }
    unregister();
}
}  // namespace

BufferPool::BufferPool(const std::string& filename, size_t numFrames, size_t pageSize)
    : filename_(filename), numFrames_(numFrames == 0 ? 1 : numFrames),
      pageSize_(pageSize), clockHand_(0) {
    initializeFramesUnlocked();
}

void BufferPool::initializeFramesUnlocked() {
    frames_.clear();
    frames_.resize(numFrames_);
    for (size_t i = 0; i < numFrames_; ++i) {
        frames_[i].pageId = static_cast<uint32_t>(-1);
        frames_[i].dirty = false;
        frames_[i].pinCount = 0;
        frames_[i].usageCount = 0;
        frames_[i].data.resize(pageSize_);
    }
    pageMap_.clear();
    clockHand_ = 0;
}

BufferPool::~BufferPool() {
    close();
}

bool BufferPool::open() {
    return openInternal(true);
}

bool BufferPool::openExisting() {
    return openInternal(false);
}

bool BufferPool::openInternal(bool createIfMissing) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (fd_ >= 0) return true;
    try {
        // close() releases frame data. Never retain a partly rebuilt array
        // after an allocation failure: its size alone is not readiness.
        if (frames_.size() != numFrames_) initializeFramesUnlocked();
        fd_ = ::open(filename_.c_str(), O_RDWR | (createIfMissing ? O_CREAT : 0), 0644);
        if (fd_ < 0) return false;
        // The existing sidecar policy is unchanged; constructing its name
        // can itself throw after the main descriptor has been acquired.
        tdeFd_ = ::open((filename_ + ".tde").c_str(), O_RDWR | O_CREAT, 0600);
        if (tdeFd_ < 0 && PageCrypto::enabled()) {
            ::close(fd_);
            fd_ = -1;
            return false;
        }
        return true;
    } catch (...) {
        const int savedError = errno;
        if (tdeFd_ >= 0) ::close(tdeFd_);
        if (fd_ >= 0) ::close(fd_);
        tdeFd_ = -1;
        fd_ = -1;
        frames_.clear();
        pageMap_.clear();
        clockHand_ = 0;
        errno = savedError;
        throw;
    }
}

bool BufferPool::refersToCurrentFiles() const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto descriptorMatchesPath = [](int descriptor,
                                          const std::string& path) {
        struct stat descriptorStatus {};
        struct stat pathStatus {};
        return descriptor >= 0 &&
               ::fstat(descriptor, &descriptorStatus) == 0 &&
               ::stat(path.c_str(), &pathStatus) == 0 &&
               descriptorStatus.st_dev == pathStatus.st_dev &&
               descriptorStatus.st_ino == pathStatus.st_ino;
    };

    if (!descriptorMatchesPath(fd_, filename_)) return false;
    return tdeFd_ < 0 || descriptorMatchesPath(
        tdeFd_, filename_ + ".tde");
}

bool BufferPool::hasCleanRetiredMainFile(const std::string& currentFilename) const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!orphanedPins_.empty() || !loadingPages_.empty()) return false;
    for (const auto& frame : frames_) {
        if (frame.dirty || frame.pinCount != 0 || frame.pageId == kOrphanedPage)
            return false;
    }
    struct stat opened {}, oldLocation {}, current {};
    if (fd_ < 0 || ::fstat(fd_, &opened) != 0 || !S_ISREG(opened.st_mode))
        return false;
    if (::lstat(filename_.c_str(), &oldLocation) == 0 &&
        S_ISREG(oldLocation.st_mode) && opened.st_dev == oldLocation.st_dev &&
        opened.st_ino == oldLocation.st_ino) {
        // The main is still current. Do not suppress a missing/replaced TDE
        // sidecar, a closed descriptor or an unrelated writeback failure.
        return false;
    }
    const auto& path = currentFilename.empty() ? filename_ : currentFilename;
    return ::lstat(path.c_str(), &current) == 0 && S_ISREG(current.st_mode);
}

bool BufferPool::quiescentForSnapshot() const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (fd_ < 0 || !orphanedPins_.empty() || !loadingPages_.empty()) return false;
    for (const auto& frame : frames_)
        if (frame.dirty || frame.pinCount != 0 || frame.pageId == kOrphanedPage)
            return false;
    struct stat opened{}, current{};
    if (::fstat(fd_, &opened) != 0 || !S_ISREG(opened.st_mode) ||
        ::lstat(filename_.c_str(), &current) != 0 || !S_ISREG(current.st_mode) ||
        opened.st_dev != current.st_dev || opened.st_ino != current.st_ino)
        return false;
    if (tdeFd_ >= 0) {
        if (::fstat(tdeFd_, &opened) != 0 ||
            ::lstat((filename_ + ".tde").c_str(), &current) != 0 ||
            opened.st_dev != current.st_dev || opened.st_ino != current.st_ino)
            return false;
    }
    return true;
}

// Read one sidecar record.  Returns an all-zero record for pageIds beyond
// the sidecar EOF (plaintext pages of a database not yet encrypted).
bool BufferPool::readTdeRecord(uint32_t pageId,
                               uint8_t record[PageCrypto::kRecordSize]) {
    PageCrypto::clearRecord(record);
    if (tdeFd_ < 0) return false;
    const off_t off = static_cast<off_t>(pageId) * PageCrypto::kRecordSize;
    uint8_t buf[PageCrypto::kRecordSize];
    ssize_t n = -1;
    do {
        n = ::pread(tdeFd_, buf, sizeof(buf), off);
    } while (n < 0 && errno == EINTR);
    if (n == 0) return true;
    if (n != static_cast<ssize_t>(sizeof(buf))) return false;
    std::memcpy(record, buf, sizeof(buf));
    return true;
}

bool BufferPool::writeTdeRecord(
    uint32_t pageId, const uint8_t record[PageCrypto::kRecordSize]) {
    if (tdeFd_ < 0) return false;
    const off_t off = static_cast<off_t>(pageId) * PageCrypto::kRecordSize;
    size_t written = 0;
    while (written < PageCrypto::kRecordSize) {
        const ssize_t n = ::pwrite(tdeFd_, record + written,
                                   PageCrypto::kRecordSize - written,
                                   off + static_cast<off_t>(written));
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        written += static_cast<size_t>(n);
    }
    return true;
}

void BufferPool::close(bool flushPages) {
    std::unique_lock<std::mutex> lock(mutex_);
    // Drain in-flight loads: a loader still holds a Frame& reference and a
    // spare-buffer copy pending memcpy into a frame that close() clears.
    while (!loadingPages_.empty()) {
        const uint32_t pid = loadingPages_.begin()->first;
        waitForPageLoadChange(lock, loadWaiters_, pid);
    }
    if (fd_ >= 0) {
        // Flush under the same lock as close.  Destructors cannot propagate
        // the error, but flushUnlocked still preserves dirty flags until the
        // last write attempt rather than falsely declaring pages clean.
        if (flushPages) flushUnlocked();
        ::close(fd_);
        fd_ = -1;
    }
    if (tdeFd_ >= 0) {
        ::close(tdeFd_);
        tdeFd_ = -1;
    }
    frames_.clear();
    pageMap_.clear();
}

void BufferPool::invalidatePage(uint32_t pageId) {
    std::unique_lock<std::mutex> lock(mutex_);
    // If a peer thread is mid-load for this page, wait it out: publishing
    // after our erase would resurrect the invalidated page, and resetting
    // the frame underneath the loader would recycle its buffer.
    while (loadingPages_.count(pageId)) {
        waitForPageLoadChange(lock, loadWaiters_, pageId);
    }
    auto it = pageMap_.find(pageId);
    if (it == pageMap_.end()) return;
    const size_t idx = it->second;
    Frame& f = frames_[idx];
    // Allocate orphan ownership before removing the only live mapping or
    // discarding dirty state. A failed allocation must leave caller pins
    // routable and the original cached bytes eligible for writeback.
    if (f.pinCount > 0) orphanedPins_[pageId] = {f.pinCount, idx};
    pageMap_.erase(it);
    f.dirty = false;
    f.usageCount = 0;
    if (f.pinCount == 0) {
        // No reader holds it: free the frame immediately.
        f.pageId = static_cast<uint32_t>(-1);
        return;
    }
    // Readers still hold pointers into this frame's buffer. Orphan it: the
    // buffer stays valid for them, but the frame is excluded from eviction
    // and no new load of this page may start until they drain (the
    // pageMap/orphanedPins mutual exclusion is what keeps unpin routing
    // unambiguous).
    f.pageId = kOrphanedPage;
    f.pinCount = 0;  // the orphan entry now owns the countdown
}

void BufferPool::reclaimOrphanedFrame(size_t idx) {
    Frame& f = frames_[idx];
    if (f.pageId == kOrphanedPage) {
        f.pageId = static_cast<uint32_t>(-1);
        f.usageCount = 0;
    }
}

void BufferPool::notifyOrphanDrained(uint32_t pageId) {
    for (auto* cv : orphanWaiters_) cv->notify_all();
    orphanWaiters_.clear();
}

void BufferPool::invalidateAll() {
    std::unique_lock<std::mutex> lock(mutex_);
    // Drain every in-flight load before dropping the frames.
    while (!loadingPages_.empty()) {
        // Register on one in-flight page; notified loads erase their waiter
        // lists, so re-register until the map drains.
        const uint32_t pid = loadingPages_.begin()->first;
        waitForPageLoadChange(lock, loadWaiters_, pid);
    }
    // Orphaned frames are unwound by their readers' unpins; a fresh
    // invalidateAll must not race them, so wait for those too.
    while (!orphanedPins_.empty()) {
        waitForOrphanChange(lock, orphanWaiters_, [](auto& cv, auto& held) {
            cv.wait(held);
        });
    }
    // All previous orphans have drained under this lock. Prepare the entire
    // new ownership map before touching any frame or live mapping. On an
    // allocation failure only these provisional records need rolling back;
    // pageMap_, dirty bytes and caller pins remain unchanged.
    try {
        for (const auto& [pageId, idx] : pageMap_) {
            const Frame& frame = frames_[idx];
            if (frame.pinCount > 0) {
                orphanedPins_[pageId] = {
                    static_cast<size_t>(frame.pinCount), idx};
            }
        }
    } catch (...) {
        orphanedPins_.clear();
        throw;
    }
    // Keep frames with outstanding readers alive just as invalidatePage()
    // does.  Clearing their pin counts here lets the clock sweep overwrite a
    // pointer that a caller still holds; its later unpin can then decrement a
    // different page's pin after the frame has been reused.
    for (const auto& [pageId, idx] : pageMap_) {
        Frame& frame = frames_[idx];
        frame.dirty = false;
        frame.usageCount = 0;
        if (frame.pinCount > 0) {
            frame.pageId = kOrphanedPage;
            frame.pinCount = 0;  // orphanedPins_ now owns the pin count
        } else {
            frame.pageId = static_cast<uint32_t>(-1);
        }
    }
    for (auto& frame : frames_) {
        if (frame.pageId == kOrphanedPage) continue;
        frame.pageId = static_cast<uint32_t>(-1);
        frame.dirty = false;
        frame.pinCount = 0;
        frame.usageCount = 0;
    }
    pageMap_.clear();
}

bool BufferPool::readFromDisk(uint32_t pageId, char* buf, bool* fullPageRead) {
    if (fd_ < 0) return false;
    off_t offset = static_cast<off_t>(pageId) * pageSize_;
    size_t bytesRead = 0;
    while (bytesRead < pageSize_) {
        const ssize_t n = ::pread(fd_, buf + bytesRead, pageSize_ - bytesRead,
                                  offset + static_cast<off_t>(bytesRead));
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) return false;
        if (n == 0) break;  // Only EOF proves the remaining bytes are absent.
        bytesRead += static_cast<size_t>(n);
    }
    // A positive short transfer is not EOF. Complete it before deciding
    // whether this is a new/partial page and whether validation is required.
    if (bytesRead < pageSize_)
        std::memset(buf + bytesRead, 0, pageSize_ - bytesRead);
    if (fullPageRead) *fullPageRead = bytesRead == pageSize_;
    // TDE: transparently decrypt sealed pages on load.  Page 0 (the
    // structural file header) and pages whose sidecar record is the
    // all-zero plaintext marker pass through untouched, so an unencrypted
    // database keeps working and can be encrypted in place as it is
    // rewritten.
    if (pageId != 0 && PageCrypto::enabled()) {
        uint8_t record[PageCrypto::kRecordSize];
        if (!readTdeRecord(pageId, record)) return false;
        if (!PageCrypto::isPlaintextRecord(record) &&
            !PageCrypto::openPage(pageId, buf, pageSize_, record)) {
            return false;  // MAC mismatch: tampering or wrong key
        }
    }
    return true;
}

bool BufferPool::writeToDisk(uint32_t pageId, const char* buf) {
    if (fd_ < 0) {
        return false;
    }
    // TDE: seal the page into a scratch copy (the caller's plaintext frame
    // stays untouched) and persist the envelope in the sidecar.  Page 0
    // stays plaintext so the file can always be opened and header-verified.
    const char* toWrite = buf;
    std::vector<char> sealed;
    uint8_t record[PageCrypto::kRecordSize];
    if (pageId != 0 && PageCrypto::enabled()) {
        sealed.assign(buf, buf + pageSize_);
        if (PageCrypto::sealPage(pageId, sealed.data(), pageSize_, record)) {
            toWrite = sealed.data();
            if (!writeTdeRecord(pageId, record)) return false;
        } else {
            // Could not seal (e.g. empty page): mark the sidecar record as
            // plaintext so loads skip decryption.
            PageCrypto::clearRecord(record);
            if (!writeTdeRecord(pageId, record)) return false;
        }
    }
    off_t offset = static_cast<off_t>(pageId) * pageSize_;
    size_t written = 0;
    while (written < pageSize_) {
        const ssize_t n = ::pwrite(fd_, toWrite + written, pageSize_ - written,
                                   offset + static_cast<off_t>(written));
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        written += static_cast<size_t>(n);
    }
    return true;
}

std::optional<size_t> BufferPool::evictFrame() {
    // Clock sweep: scan frames in circular order.
    //   pinCount  > 0  -> pinned, skip
    //   usageCount > 0 -> recently used, decrement and skip
    //   otherwise      -> evict this frame
    while (true) {
        bool usageChanged = false;
        const size_t start = clockHand_;
        do {
            size_t idx = clockHand_;
            clockHand_ = (clockHand_ + 1) % numFrames_;

            Frame& f = frames_[idx];
            if (f.pinCount > 0 || f.pageId == kOrphanedPage) {
                continue; // pinned pages and orphaned buffers are never evicted
            }
            if (f.dirty && writeLastPage_.has_value() &&
                f.pageId == *writeLastPage_) {
                // This frame publishes structural state for other pages.
                // Only an ordered flush may write it; a one-frame eviction
                // cannot establish the required data-before-header barrier.
                continue;
            }
            if (f.usageCount > 0) {
                f.usageCount--;
                usageChanged = true;
                continue; // second chance
            }

            // A dirty page must cross its owner's durability boundary before
            // it can reach the data file. For heap buffers this flushes WAL;
            // otherwise an asynchronous data-file writeback could survive a
            // crash without the before/after image needed by recovery. Leave
            // the frame and mapping intact when either step fails.
            if (f.dirty) {
                if (writebackBarrier_ && !writebackBarrier_()) {
                    return std::nullopt;
                }
                if (!writeToDisk(f.pageId, f.data.data())) {
                    return std::nullopt;
                }
            }
            pageMap_.erase(f.pageId);
            f.pageId = static_cast<uint32_t>(-1);
            f.dirty = false;
            f.pinCount = 0;
            f.usageCount = 0;
            return idx;
        } while (clockHand_ != start);

        // A second sweep is needed after usage counts receive their second
        // chance.  If nothing changed, every frame is pinned.
        if (!usageChanged) return std::nullopt;
    }
}

char* BufferPool::tryPinCached(uint32_t pageId) {
    std::unique_lock<std::mutex> lock(mutex_);
    while (true) {
        auto lit = loadingPages_.find(pageId);
        if (lit != loadingPages_.end()) {
            // A wake may finish an earlier load generation or be spurious.
            // End that registration before rechecking the current owner.
            waitForPageLoadChange(lock, loadWaiters_, pageId);
            continue;  // re-check cache (and loadingPages_) after wakeup
        }
        auto it = pageMap_.find(pageId);
        if (it != pageMap_.end()) {
            size_t idx = it->second;
            frames_[idx].pinCount++;
            frames_[idx].usageCount = 3; // boost usage count on hit
            ++hits_;
            return frames_[idx].data.data();
        }
        return nullptr;
    }
}

void BufferPool::failLoad(uint32_t pageId, size_t idx) {
    Frame& f = frames_[idx];
    f.pageId = static_cast<uint32_t>(-1);
    f.dirty = false;
    f.pinCount = 0;
    f.usageCount = 0;
    loadingPages_.erase(pageId);
    auto w = loadWaiters_.find(pageId);
    if (w != loadWaiters_.end()) {
        for (auto* cv : w->second) cv->notify_all();
        loadWaiters_.erase(w);
    }
}

bool BufferPool::publishLoadedPage(uint32_t pageId, size_t idx, bool fullPageRead) {
    Frame& f = frames_[idx];
    // A short read means the page was never written; the caller initializes
    // it (e.g. allocPage's newPage.init). Only fully written pages carry a
    // checksum worth verifying.
    if (fullPageRead && pageValidator_ && !pageValidator_(pageId, f.data.data())) {
        // Corrupt on disk: do not cache or expose it.
        failLoad(pageId, idx);
        return false;
    }
    pageMap_[pageId] = idx;
    loadingPages_.erase(pageId);
    auto w = loadWaiters_.find(pageId);
    if (w != loadWaiters_.end()) {
        for (auto* cv : w->second) cv->notify_all();
        loadWaiters_.erase(w);
    }
    return true;
}

char* BufferPool::fetchPage(uint32_t pageId) {
    // These values describe free/orphan frames, never caller-owned pages.
    if (pageId >= kOrphanedPage) return nullptr;
    // Fast path: page already cached (or being loaded by a peer).
    if (char* cached = tryPinCached(pageId)) return cached;

    // Slow path: reserve a frame under the lock, then do the disk I/O with
    // the lock RELEASED so concurrent hits on other pages are not blocked
    // behind one pread.
    std::unique_lock<std::mutex> lock(mutex_);

    // A peer may have cached this page between the fast-path miss and
    // acquiring this lock, or while an orphan wait released it. Recheck all
    // admission state under the same lock before selecting any victim.
    int orphanAttempts = 0;
    while (true) {
        // close() releases frame storage. Never index that storage after a
        // closed/failed open, including a close that wins a lock gap.
        if (fd_ < 0) return nullptr;
        const auto cached = pageMap_.find(pageId);
        if (cached != pageMap_.end()) {
            Frame& frame = frames_[cached->second];
            ++frame.pinCount;
            frame.usageCount = 3;
            ++hits_;  // peer satisfied this request without another read
            return frame.data.data();
        }
        if (loadingPages_.count(pageId)) {
            waitForPageLoadChange(lock, loadWaiters_, pageId);
            continue;
        }
        if (orphanedPins_.count(pageId)) {
            // Preserve the existing bounded self-pin retry: admission cannot
            // give a new copy the old orphan's later unpin.
            if (++orphanAttempts > 50) return nullptr;
            waitForOrphanChange(lock, orphanWaiters_, [](auto& cv, auto& held) {
                cv.wait_for(held, std::chrono::milliseconds(200));
            });
            continue;
        }
        break;
    }

    // Select a victim frame. A frame mid-load is pinned by its loader, so
    // the sweep below (and evictFrame) already skip it.
    size_t idx = static_cast<size_t>(-1);
    for (size_t i = 0; i < numFrames_; ++i) {
        if (frames_[i].pageId == static_cast<uint32_t>(-1) &&
            frames_[i].pinCount == 0) {
            idx = i;
            break;
        }
    }
    if (idx == static_cast<size_t>(-1)) {
        auto evicted = evictFrame();
        if (!evicted) return nullptr;
        idx = *evicted;
    }

    Frame& f = frames_[idx];
    f.pageId = pageId;
    f.dirty = false;
    f.pinCount = 1;   // this thread owns the frame while loading
    f.usageCount = 3;
    // The reserved frame is not caller-owned until publication succeeds.
    // Allocation, IO adapters and validators may throw after reservation;
    // roll back that private state and wake peers before preserving the
    // original exception. close()/invalidate must not wait on a dead loader.
    try {
        loadingPages_[pageId] = idx;

        // Read into a PRIVATE scratch buffer WITHOUT the lock, then copy into
        // the reserved frame. pread on a cold file can take milliseconds;
        // holding mutex_ through it serialized every concurrent cache hit, and
        // a shared scratch buffer would race with a concurrent loader.
        std::vector<char> scratch(pageSize_);
        // misses_ feeds shared_read: count an actual page-load attempt, not
        // failed admission/allocation. IO or validation failure still counts.
        ++misses_;
        lock.unlock();
        bool fullPageRead = false;
        const bool readOk = readFromDisk(pageId, scratch.data(), &fullPageRead);
        lock.lock();
        if (!readOk) {
            failLoad(pageId, idx);
            return nullptr;
        }
        std::memcpy(f.data.data(), scratch.data(), pageSize_);
        // Another loader may have published this page while we held the lock
        // off. Only one frame may own the page; the loser retires its frame and
        // redirects to the winner so no mapping ever points at two buffers.
        {
            auto pit = pageMap_.find(pageId);
            if (pit != pageMap_.end() && pit->second != idx) {
                const size_t winner = pit->second;
                // Give our pin to the winner's frame.
                frames_[winner].pinCount++;
                frames_[winner].usageCount = 3;
                // Retire our frame (it was only ever ours; readers never saw it).
                f.pageId = static_cast<uint32_t>(-1);
                f.pinCount = 0;
                f.usageCount = 0;
                f.dirty = false;
                loadingPages_.erase(pageId);
                auto w = loadWaiters_.find(pageId);
                if (w != loadWaiters_.end()) {
                    for (auto* cv : w->second) cv->notify_all();
                    loadWaiters_.erase(w);
                }
                return frames_[winner].data.data();
            }
        }
        if (!publishLoadedPage(pageId, idx, fullPageRead)) return nullptr;
        return f.data.data();
    } catch (...) {
        if (!lock.owns_lock()) lock.lock();
        failLoad(pageId, idx);
        throw;
    }
}

void BufferPool::markDirty(uint32_t pageId) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = pageMap_.find(pageId);
    if (it != pageMap_.end()) {
        frames_[it->second].dirty = true;
    }
}

void BufferPool::unpinPage(uint32_t pageId) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = pageMap_.find(pageId);
    if (it != pageMap_.end()) {
        Frame& f = frames_[it->second];
        if (f.pinCount > 0) f.pinCount--;
        return;
    }
    // Not the cached copy: this unpin may belong to an orphaned buffer of
    // the same page (pageMap/orphanedPins mutual exclusion guarantees we
    // are not stealing a live mapping's pin).
    auto oit = orphanedPins_.find(pageId);
    if (oit != orphanedPins_.end()) {
        if (oit->second.first > 0) oit->second.first--;
        if (oit->second.first == 0) {
            reclaimOrphanedFrame(oit->second.second);
            orphanedPins_.erase(oit);
            notifyOrphanDrained(pageId);
        }
    }
}

// fdatasync persists the contents and any metadata needed to read them
// (including size), without forcing unrelated timestamp updates. Never
// mask a writeback error by issuing a second sync after an I/O failure.
static bool syncPageFile(int fd, bool dataOnly) {
    int rc;
#if defined(__linux__)
    if (dataOnly) {
        do { rc = ::fdatasync(fd); } while (rc != 0 && errno == EINTR);
        if (rc == 0) return true;
        if (errno != ENOSYS && errno != EOPNOTSUPP && errno != EINVAL) return false;
    }
#else
    (void)dataOnly;
#endif
    do { rc = ::fsync(fd); } while (rc != 0 && errno == EINTR);
    return rc == 0;
}

bool BufferPool::flushUnlocked(bool useInstalledBarrier, bool indexData) {
    if (fd_ < 0) return false;
    if (useInstalledBarrier && writebackBarrier_) {
        const bool hasDirtyFrame = std::any_of(
            frames_.begin(), frames_.end(), [](const Frame& frame) {
                return frame.dirty &&
                    frame.pageId != static_cast<uint32_t>(-1) &&
                    frame.pageId != kOrphanedPage;
            });
        if (hasDirtyFrame && !writebackBarrier_()) return false;
    }
    bool ok = true;
    std::vector<size_t> writtenFrames;
    std::optional<size_t> writeLastFrame;
    bool dataOnly = indexData && !writeLastPage_ && !PageCrypto::enabled();
    for (size_t index = 0; index < frames_.size(); ++index) {
        auto& frame = frames_[index];
        if (frame.dirty && frame.pageId != static_cast<uint32_t>(-1) &&
            frame.pageId != kOrphanedPage) {
            if (frame.pageId == 0) dataOnly = false;
            if (writeLastPage_.has_value() &&
                frame.pageId == *writeLastPage_) {
                writeLastFrame = index;
                continue;
            }
            if (writeToDisk(frame.pageId, frame.data.data())) {
                writtenFrames.push_back(index);
            } else {
                ok = false;
            }
        }
    }
    // The first sync makes every data page durable before a structural page
    // (for heap files, page zero's numPages/free-list header) can advertise
    // those changes.  Keep the unconditional sync: an evicted dirty page was
    // pwrite'd already but still needs a later durability barrier.
    if (!syncPageFile(fd_, dataOnly && !writtenFrames.empty())) ok = false;
    if (PageCrypto::enabled() && (tdeFd_ < 0 || ::fsync(tdeFd_) != 0)) ok = false;
    if (!ok) return false;

    if (writeLastFrame.has_value()) {
        Frame& frame = frames_[*writeLastFrame];
        if (!writeToDisk(frame.pageId, frame.data.data())) return false;
        if (::fsync(fd_) != 0) return false;
        if (PageCrypto::enabled() &&
            (tdeFd_ < 0 || ::fsync(tdeFd_) != 0)) {
            return false;
        }
        writtenFrames.push_back(*writeLastFrame);
    }
    for (size_t index : writtenFrames) {
        frames_[index].dirty = false;
    }
    return ok;
}

bool BufferPool::flush() {
    std::lock_guard<std::mutex> lock(mutex_);
    return flushUnlocked();
}

bool BufferPool::flushIndexData() {
    std::lock_guard<std::mutex> lock(mutex_);
    return flushUnlocked(/*useInstalledBarrier=*/true, /*indexData=*/true);
}

bool BufferPool::flushDirtyUnpinned(
    const std::function<bool()>& walBarrier) {
    std::lock_guard<std::mutex> lock(mutex_);
    bool hasDirtyFrame = false;
    for (const auto& frame : frames_) {
        if (!frame.dirty || frame.pageId == static_cast<uint32_t>(-1) ||
            frame.pageId == kOrphanedPage) {
            continue;
        }
        hasDirtyFrame = true;
        if (frame.pinCount != 0) {
            // A pin holder can still be changing bytes without mutex_. Defer
            // the whole pool so a structural write-last page cannot publish
            // a data page that is only partly updated.
            return true;
        }
    }
    if (!hasDirtyFrame) return true;
    if (!walBarrier || !walBarrier()) return false;
    // The caller supplied the equivalent frozen-frame WAL boundary above;
    // do not invoke the installed callback a second time.
    return flushUnlocked(/*useInstalledBarrier=*/false);
}

bool BufferPool::isPageDirty(uint32_t pageId) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = pageMap_.find(pageId);
    return it != pageMap_.end() && frames_[it->second].dirty;
}

bool BufferPool::flushPage(uint32_t pageId) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = pageMap_.find(pageId);
    if (it == pageMap_.end()) return true;  // not cached: nothing to write
    Frame& frame = frames_[it->second];
    if (writeLastPage_.has_value() && pageId == *writeLastPage_) {
        // A structural rewrite is never an independent page write: even
        // previously evicted data must cross the first durability barrier.
        // Force the requested rewrite when clean, and retain it on failure.
        frame.dirty = true;
        return flushUnlocked();
    }
    if (writebackBarrier_ && !writebackBarrier_()) {
        frame.dirty = true;
        return false;
    }
    if (!writeToDisk(pageId, frame.data.data())) {
        frame.dirty = true;
        return false;
    }
    if (PageCrypto::enabled() && (tdeFd_ < 0 || ::fsync(tdeFd_) != 0)) {
        frame.dirty = true;
        return false;
    }
    frame.dirty = false;
    return true;
}

BufferPool::Statistics BufferPool::statistics() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return {hits_, misses_};
}

size_t BufferPool::hits() const { return statistics().hits; }
size_t BufferPool::misses() const { return statistics().misses; }
double BufferPool::hitRate() const { return statistics().hitRate(); }

void BufferPool::resetStats() {
    std::lock_guard<std::mutex> lock(mutex_);
    hits_ = 0;
    misses_ = 0;
}

std::vector<BufferPool::FrameInfo> BufferPool::getFrameInfo() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<FrameInfo> result;
    for (const auto& frame : frames_) {
        if (frame.pageId != static_cast<uint32_t>(-1) &&
            frame.pageId != kOrphanedPage) {
            result.push_back({frame.pageId, frame.dirty, frame.pinCount,
                              frame.usageCount, true});
        }
    }
    return result;
}

} // namespace dbms
