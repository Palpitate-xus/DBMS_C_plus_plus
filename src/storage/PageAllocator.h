#pragma once

#include <array>
#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_set>
#include <vector>

#include "BufferPool.h"
#include "DataFileHeader.h"
#include "PageWrapper.h"

namespace dbms {

// Heap buffer-pool frame count. Overridable with DBMS_BUFFER_FRAMES so
// larger working sets do not thrash a 16-frame (128KB) pool by default.
size_t heapBufferFrameCount();

// Manages page allocation for a heap data file (.dt).
// Page 0 is reserved as the file header page.
// Pages 1..N are data pages managed via a free list.
//
// allocPage/freePage serialize on an internal mutex: they read-modify-write
// the header page (free list head, numPages) which concurrent writers
// (intent-locked DML, background flush) may reach from different threads.
class PageAllocator {
public:
    PageAllocator(const std::string& filename, size_t rowSize,
                  size_t pageSize = 8192,
                  uint32_t formatVersion = DATA_FILE_FORMAT_VERSION);
    ~PageAllocator();

    // Open or create the data file.
    bool open();
    void close();
    bool isOpen() const;

    size_t pageSize() const { return pageSize_; }
    uint32_t formatVersion() const { return formatVersion_; }
    const std::string& filePath() const { return filename_; }

    // Allocate a new data page (pageId >= 1).
    // Reuses a page from the free list if available.
    uint32_t allocPage();

    // Reserve the first write to a newly allocated or reclaimed page.
    // Other heap writers must hold the page lock and check isWritablePage().
    class WriteReservation {
    public:
        enum class Policy { ReuseOrExtend, ReuseOnly };
        explicit WriteReservation(PageAllocator& allocator, Policy policy = Policy::ReuseOrExtend);
        ~WriteReservation();
        WriteReservation(const WriteReservation&) = delete;
        WriteReservation& operator=(const WriteReservation&) = delete;
        uint32_t pageId() const { return pageId_; }

    private:
        PageAllocator& allocator_;
        const uint32_t pageId_;
    };

    bool isWritablePage(uint32_t pageId) const;

    // Space observed from the live heap. An unknown page remains a candidate.
    // Observe with the page lock held. A returned page must still be locked
    // and checked before writing, since its contents may have changed.
    void rememberFreeSpace(uint32_t pageId, size_t bytes);
    uint32_t findPossibleWritePage(uint32_t first, uint32_t limit, size_t bytesNeeded) const;
    void invalidateBuffers();

    // Free a data page, add it to the free list.
    void freePage(uint32_t pageId);

    // Total number of pages in the file (including page 0).
    uint32_t numPages() const;

    // Whether the page already has a complete physical extent in the data
    // file header. nullopt reports an unavailable or structurally invalid
    // durable header; false is the normal state for a newly allocated page.
    std::optional<bool> pageExistsOnDisk(uint32_t pageId) const;

    // True when page zero contains unpublished allocator metadata.
    bool hasDirtyAllocationState() const;

    // Publish dirty heap pages before page zero, using a recoverable marker
    // so a torn header write can be rolled back on the next open. COMMIT
    // calls this only after the matching heap WAL has been flushed.
    bool flushAllocationStateForCommit();

    // Direct access to the underlying buffer pool.
    BufferPool* bufferPool() { return bp_.get(); }

    size_t rowSize() const { return rowSize_; }

    // Fetch a page (pinned). Caller must unpin.
    char* fetchPage(uint32_t pageId);
    void unpinPage(uint32_t pageId);
    void markDirty(uint32_t pageId);

    // A pin prevents eviction, but a full foreground flush also copies
    // pinned dirty frames. Keep the page edit and its dirty bit together
    // for heaps (notably TOAST) that commit by flushing the whole file.
    // The caller must already own the page lock and a pin. Never wait
    // for another page, the index or the catalog inside edit().
    template<class Edit>
    bool editPinnedPage(uint32_t pageId, Edit edit) {
        std::lock_guard<std::mutex> lock(flushMutex_);
        if (!edit()) return false;
        markDirty(pageId);
        return true;
    }

    // Flush all dirty pages and propagate write/fsync failures.
    bool flush();

    // Background writeback. Dirty pinned pages are deferred, and the WAL
    // barrier runs only after the remaining frames are frozen.
    bool flushDirtyUnpinned(const std::function<bool()>& walBarrier);

    // Force one transaction-owned data page through the allocator's marker
    // serialization. Used by COMMIT after its terminal WAL is durable.
    bool flushPage(uint32_t pageId);

private:
    std::string filename_;
    size_t rowSize_;
    size_t pageSize_;
    uint32_t formatVersion_;
    // Readers check bounds without allocMutex_. Publish a new number only
    // after initializing the corresponding buffer frame.
    std::atomic<uint32_t> numPages_{0};
    // Rebuilt from the persisted free chain at open, then kept under
    // allocMutex_. A page must occur only once in that chain.
    std::unordered_set<uint32_t> freePages_;
    std::unordered_set<uint32_t> writeReservations_;
    static constexpr uint16_t kUnknownSpace = UINT16_MAX;
    struct SpaceGroup {
        static constexpr size_t kPages = 64;
        std::array<uint16_t, kPages> bytes;
        uint16_t maximum = kUnknownSpace;
        SpaceGroup() { bytes.fill(kUnknownSpace); }
    };
    mutable std::mutex spaceMutex_;
    std::vector<SpaceGroup> observedSpace_;
    std::unique_ptr<BufferPool> bp_;
    mutable std::mutex allocMutex_;
    mutable std::mutex flushMutex_;
    bool durableHeaderPresent_ = false;
    bool pendingAllocationFlush_ = false;

    bool prepareAllocationFlushMarker(std::string& markerPath,
                                      std::string& markerBytes);
    bool finishAllocationFlushMarker(const std::string& markerPath);
    bool flushWithAllocationMarker(bool allocationOnly);
    bool recoverPendingAllocationFlush();
    bool validateFileHeader(const DataFileHeader& fh) const;
    uint32_t allocPage(bool reserveWrite, WriteReservation::Policy policy);
    void releaseWriteReservation(uint32_t pageId);
    void clearSpaceObservations();
};

} // namespace dbms
