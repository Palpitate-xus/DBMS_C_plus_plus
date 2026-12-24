#include "PgPage.h"
#include "HeapTupleHeader.h"
#include "common/DbError.h"

#include <algorithm>
#include <cstring>
#include <vector>

#if defined(__SSE2__)
#include <emmintrin.h>
#endif

namespace dbms {

// ============================================================================
// Checksum (Fletcher-16)
// ============================================================================

namespace {

#if defined(__SSE2__)
uint32_t sumLanes(__m128i values) {
    uint32_t lanes[4];
    std::memcpy(lanes, &values, sizeof(lanes));
    return lanes[0] + lanes[1] + lanes[2] + lanes[3];
}
#endif

struct Fletcher16 {
    uint32_t sum1 = 0;
    uint32_t sum2 = 0;

#if defined(__SSE2__)
    // For 16 bytes, the second sum grows by 16 times the incoming first
    // sum, plus the bytes weighted from 16 down to 1. Keep the preceding
    // groups' byte sums separate so no horizontal sum is needed in the loop.
    size_t addVectors(const char* data, size_t count) {
        constexpr size_t width = 16;
        const size_t length = count - count % width;
        const auto zero = _mm_setzero_si128();
        const auto lowWeights = _mm_setr_epi16(16, 15, 14, 13, 12, 11, 10, 9);
        const auto highWeights = _mm_setr_epi16(8, 7, 6, 5, 4, 3, 2, 1);
        auto byteSums = zero;
        auto precedingSums = zero;
        auto weightedSums = zero;
        for (size_t i = 0; i < length; i += width) {
            __m128i bytes;
            std::memcpy(&bytes, data + i, sizeof(bytes));
            precedingSums = _mm_add_epi32(precedingSums, byteSums);
            byteSums = _mm_add_epi32(byteSums, _mm_sad_epu8(bytes, zero));
            const auto low = _mm_madd_epi16(_mm_unpacklo_epi8(bytes, zero), lowWeights);
            const auto high = _mm_madd_epi16(_mm_unpackhi_epi8(bytes, zero), highWeights);
            weightedSums = _mm_add_epi32(weightedSums, _mm_add_epi32(low, high));
        }
        sum2 += length * sum1 + width * sumLanes(precedingSums) + sumLanes(weightedSums);
        sum1 += sumLanes(byteSums);
        return length;
    }
#endif

    void add(const char* data, size_t len) {
        // Reducing both sums after a block gives the same result as reducing
        // after each byte. With 4096 bytes, even an all-255 block beginning
        // at sum1 == sum2 == 254 fits in the 32-bit accumulators.
        constexpr size_t blockSize = 4096;
        while (len != 0) {
            const size_t count = std::min(len, blockSize);
            size_t i = 0;
#if defined(__SSE2__)
            if (count >= 16) i = addVectors(data, count);
#endif
            uint32_t first = sum1;
            uint32_t second = sum2;
            for (; i < count; ++i) {
                first += static_cast<uint8_t>(data[i]);
                second += first;
            }
            sum1 = first % 255;
            sum2 = second % 255;
            data += count;
            len -= count;
        }
    }

    uint16_t result() const {
        return static_cast<uint16_t>((sum2 << 8) | sum1);
    }
};

}  // namespace

uint16_t PgPage::computeChecksum(const char* data, size_t len) {
    Fletcher16 checksum;
    checksum.add(data, len);
    return checksum.result();
}

void PgPage::writeChecksum() {
    PageHeaderData* h = header();
    h->pd_checksum = 0;
    const uint16_t computed = computeChecksum(buf_, PAGE_SIZE);
    // Zero is reserved for an unchecked/corrupt page in the current format.
    // Normalize the rare legitimate zero result so a valid page can never be
    // mistaken for an uninitialized page.
    h->pd_checksum = computed == 0 ? 0xFFFF : computed;
}

bool PgPage::verifyChecksum() const {
    const PageHeaderData* h = header();
    const uint16_t saved = h->pd_checksum;
    if (saved == 0) return false;
    constexpr size_t checksumOffset = offsetof(PageHeaderData, pd_checksum);
    constexpr size_t checksumSize = sizeof(h->pd_checksum);
    constexpr size_t afterChecksum = checksumOffset + checksumSize;
    Fletcher16 checksum;
    checksum.add(buf_, checksumOffset);
    // Treat the stored field as zero bytes while keeping its positions in
    // the running second sum. Verification never writes to the page.
    checksum.sum2 = (checksum.sum2 + checksumSize * checksum.sum1) % 255;
    checksum.add(buf_ + afterChecksum, PAGE_SIZE - afterChecksum);
    const uint16_t computed = checksum.result();
    return saved == (computed == 0 ? 0xFFFF : computed);
}

bool PgPage::isValid() const {
    const PageHeaderData* h = header();
    const uint16_t pageSizeVersion = h->pd_pagesize_version;
    const uint16_t expectedPageSize =
        static_cast<uint16_t>((PAGE_SIZE / 512) << 8);
    const uint16_t encodedPageSize = pageSizeVersion & 0xFF00;
    const uint16_t layoutVersion = pageSizeVersion & 0x00FF;
    const bool pageIdBound = (h->pd_flags & PD_PAGE_ID_BOUND) != 0;
    const uint16_t knownPageFlags = PD_HAS_FREE_LINES | PD_PAGE_FULL |
        PD_ALL_VISIBLE | PD_PAGE_ID_BOUND;
    if (!verifyChecksum() || encodedPageSize != expectedPageSize ||
        (layoutVersion != PAGE_LAYOUT_VERSION &&
         layoutVersion != LEGACY_PAGE_LAYOUT_VERSION) ||
        (h->pd_flags & ~knownPageFlags) != 0 ||
        pageIdBound != (layoutVersion == PAGE_LAYOUT_VERSION) ||
        h->pd_lower < sizeof(PageHeaderData) || h->pd_lower > h->pd_upper ||
        h->pd_upper > h->pd_special || h->pd_special > PAGE_SIZE ||
        ((h->pd_lower - sizeof(PageHeaderData)) % sizeof(ItemIdData)) != 0) {
        return false;
    }

    const uint16_t slots = numLinePointers();
    for (uint16_t i = 1; i <= slots; ++i) {
        const ItemIdData* id = itemId(i);
        const uint16_t flags = getLpFlags(id);
        const uint16_t off = getLpOff(id);
        const uint16_t len = getLpLen(id);
        if (flags == LP_UNUSED) {
            // A removed tuple may retain its location for transaction
            // rollback; an unused slot created by compaction is zeroed.
            if ((off != 0 || len != 0) &&
                (len == 0 || off < h->pd_upper ||
                 static_cast<size_t>(off) + len > h->pd_special)) return false;
        } else if (flags == LP_NORMAL) {
            if (len == 0 || off < h->pd_upper ||
                static_cast<size_t>(off) + len > h->pd_special) return false;
        } else if (flags == LP_REDIRECT) {
            if (len != 0 || off == 0 || off > slots) return false;
        } else if (flags == LP_DEAD) {
            if (len != 0 || off != 0) return false;
        } else {
            return false;
        }
    }
    return true;
}

bool PgPage::isValid(PageId expectedPageId) const {
    return isValid() && hasBoundPageId() &&
        header()->pd_page_id == expectedPageId;
}

bool PgPage::hasBoundPageId() const {
    return (header()->pd_flags & PD_PAGE_ID_BOUND) != 0 &&
        (header()->pd_pagesize_version & 0x00FF) == PAGE_LAYOUT_VERSION;
}

bool PgPage::bindPageId(PageId pageId) {
    PageHeaderData* h = header();
    if (!isValid()) return false;
    if (hasBoundPageId()) return h->pd_page_id == pageId;
    if ((h->pd_pagesize_version & 0x00FF) != LEGACY_PAGE_LAYOUT_VERSION) {
        return false;
    }
    h->pd_page_id = pageId;
    h->pd_flags |= PD_PAGE_ID_BOUND;
    h->pd_pagesize_version = static_cast<uint16_t>(
        (PAGE_SIZE / 512 << 8) | PAGE_LAYOUT_VERSION);
    writeChecksum();
    return true;
}

// ============================================================================
// Initialization
// ============================================================================

void PgPage::init(PageId pageId) {
    std::memset(buf_, 0, PAGE_SIZE);
    PageHeaderData* h = header();
    h->pd_lsn = INVALID_LSN;
    h->pd_checksum = 0;
    h->pd_flags = 0;
    h->pd_lower = sizeof(PageHeaderData);
    h->pd_upper = static_cast<uint16_t>(PAGE_SIZE - sizeof(uint32_t)); // reserve special space for nextPage
    h->pd_special = static_cast<uint16_t>(PAGE_SIZE - sizeof(uint32_t));
    h->pd_pagesize_version = (static_cast<uint16_t>(PAGE_SIZE / 512) << 8) | PAGE_LAYOUT_VERSION;
    h->pd_flags = PD_PAGE_ID_BOUND;
    h->pd_page_id = static_cast<uint32_t>(pageId);
    writeChecksum();
}

uint32_t PgPage::nextPage() const {
    uint32_t val = 0;
    std::memcpy(&val, buf_ + PAGE_SIZE - sizeof(uint32_t), sizeof(uint32_t));
    return val;
}

void PgPage::setNextPage(uint32_t next) {
    std::memcpy(buf_ + PAGE_SIZE - sizeof(uint32_t), &next, sizeof(uint32_t));
    writeChecksum();
}

// ============================================================================
// Insert
// ============================================================================

bool PgPage::insert(const char* data, size_t len, OffsetNumber& linePtr) {
    return insertInternal(data, len, linePtr, nullptr);
}

bool PgPage::insertHeapTuple(const char* data, size_t len, PageId pageId, OffsetNumber& linePtr) {
    if (len < sizeof(HeapTupleHeaderData)) return false;
    return insertInternal(data, len, linePtr, &pageId);
}

size_t PgPage::insertHeapTuples(const std::string* rows, size_t count, PageId pageId,
                                size_t reserve, OffsetNumber* slots) {
    size_t added = 0;
    for (; added < count; ++added) {
        const auto& row = rows[added];
        if (row.size() < sizeof(HeapTupleHeaderData)) break;
        if (added && (freeSpace() < reserve || row.size() > freeSpace() - reserve)) break;
        if (!insertInternal(row.data(), row.size(), slots[added], &pageId, false)) break;
    }
    if (added) writeChecksum();
    return added;
}

bool PgPage::insertInternal(const char* data, size_t len, OffsetNumber& linePtr,
                            const PageId* selfPage, bool checksum) {
    if (len == 0 || len > PAGE_SIZE - sizeof(PageHeaderData) - sizeof(ItemIdData)) {
        return false;
    }

    PageHeaderData* h = header();
    if (h->pd_lower < sizeof(PageHeaderData) || h->pd_lower > h->pd_upper ||
        h->pd_upper > h->pd_special || h->pd_special > PAGE_SIZE)
        return false;
    const size_t available = static_cast<size_t>(h->pd_upper) - h->pd_lower;
    if (len > available) return false;

    const auto slots = numLinePointers();
    OffsetNumber slot = 1;
    while (slot <= slots && getLpFlags(itemId(slot)) != LP_UNUSED) ++slot;
    const bool appendSlot = slot > slots;
    if (appendSlot && sizeof(ItemIdData) > available - len) return false;
    h->pd_upper -= static_cast<uint16_t>(len);
    char* stored = buf_ + h->pd_upper;
    std::memcpy(stored, data, len);
    if (selfPage) setCtid(castHeapHeader(stored), {*selfPage, slot});
    ItemIdData* id = itemId(slot);
    setLpOff(id, h->pd_upper);
    setLpLen(id, static_cast<uint16_t>(len));
    setLpFlags(id, LP_NORMAL);

    if (appendSlot) h->pd_lower += sizeof(ItemIdData);
    linePtr = slot;
    if (checksum) writeChecksum();
    return true;
}

// ============================================================================
// Remove (mark as UNUSED)
// ============================================================================

bool PgPage::remove(OffsetNumber linePtr) {
    if (linePtr == 0) return false;
    uint16_t n = numLinePointers();
    if (linePtr > n) return false;

    ItemIdData* id = itemId(linePtr);
    if (getLpFlags(id) != LP_NORMAL) {
        return false;
    }

    setLpFlags(id, LP_UNUSED);

    header()->pd_flags |= PD_HAS_FREE_LINES;
    writeChecksum();
    return true;
}

// ============================================================================
// Restore (undo remove: LP_UNUSED -> LP_NORMAL)
// ============================================================================

bool PgPage::restore(OffsetNumber linePtr) {
    if (linePtr == 0) return false;
    uint16_t n = numLinePointers();
    if (linePtr > n) return false;

    ItemIdData* id = itemId(linePtr);
    if (getLpFlags(id) != LP_UNUSED) return false;
    if (getLpLen(id) == 0) return false;

    setLpFlags(id, LP_NORMAL);
    writeChecksum();
    return true;
}

// ============================================================================
// HOT redirect: LP_NORMAL -> LP_REDIRECT
// ============================================================================

bool PgPage::redirect(OffsetNumber fromLinePtr, OffsetNumber toLinePtr) {
    // A self redirect discards the tuple and leaves an unreadable cycle.
    // Reject it before changing the line pointer or page checksum.
    if (fromLinePtr == 0 || toLinePtr == 0 || fromLinePtr == toLinePtr) return false;
    uint16_t n = numLinePointers();
    if (fromLinePtr > n || toLinePtr > n) return false;

    ItemIdData* fromId = itemId(fromLinePtr);
    if (getLpFlags(fromId) != LP_NORMAL) return false;

    ItemIdData* toId = itemId(toLinePtr);
    if (getLpFlags(toId) != LP_NORMAL) return false;

    // Redirect: store target offset in lp_off, set flag to LP_REDIRECT, len = 0
    setLpOff(fromId, toLinePtr);
    setLpLen(fromId, 0);
    setLpFlags(fromId, LP_REDIRECT);
    writeChecksum();
    return true;
}

// ============================================================================
// Get
// ============================================================================

bool PgPage::get(OffsetNumber linePtr, const char*& data, size_t& len) const {
    if (linePtr == 0) return false;
    uint16_t n = numLinePointers();
    if (linePtr > n) return false;

    // A valid acyclic chain may visit every line pointer on this page.
    // Bound traversal by the page's slot count, not an arbitrary hop limit;
    // a chain still redirected after n visits must contain a cycle.
    for (uint16_t visited = 0; visited < n; ++visited) {
        const ItemIdData* id = itemId(linePtr);
        const uint16_t flags = getLpFlags(id);
        if (flags == LP_NORMAL) {
            data = buf_ + getLpOff(id);
            len = getLpLen(id);
            return true;
        }
        if (flags != LP_REDIRECT) return false;
        const OffsetNumber target = getLpOff(id);
        if (target == 0 || target > n) return false;
        linePtr = target;
    }
    return false;
}

// ============================================================================
// Update
// ============================================================================

bool PgPage::update(OffsetNumber linePtr, const char* data, size_t len,
                    OffsetNumber* newLinePtr) {
    // As with insert(), an empty tuple cannot be a valid live row. Reject
    // before changing tuple bytes, line pointers, checksum or output slot.
    if (linePtr == 0 || len == 0) return false;
    uint16_t n = numLinePointers();
    if (linePtr > n) return false;

    ItemIdData* id = itemId(linePtr);
    if (getLpFlags(id) != LP_NORMAL) return false;

    uint16_t oldLen = getLpLen(id);

    // 原位更新：新长度 <= 旧长度
    if (len <= oldLen) {
        uint16_t off = getLpOff(id);
        std::memcpy(buf_ + off, data, len);
        if (len < oldLen) {
            std::memset(buf_ + off + len, 0, oldLen - len);
        }
        setLpLen(id, static_cast<uint16_t>(len));
        writeChecksum();
        if (newLinePtr) *newLinePtr = linePtr;
        return true;
    }

    // 空间不够：删除旧 + 插入新
    if (!remove(linePtr)) return false;

    OffsetNumber insertedLp = 0;
    if (!insert(data, len, insertedLp)) {
        // 插入失败：恢复旧行（best effort）
        setLpFlags(id, LP_NORMAL);
        writeChecksum();
        if (newLinePtr) *newLinePtr = linePtr;
        return false;
    }

    if (newLinePtr) *newLinePtr = insertedLp;
    return true;
}

// ============================================================================
// Compact: defragment page
// ============================================================================

void PgPage::compact() {
    if (!isValid()) throw DbError("XX001", "cannot compact an invalid heap page");
    PageHeaderData* h = header();
    uint16_t n = numLinePointers();
    if (n == 0) return;

    // 收集所有活行
    struct LiveItem {
        OffsetNumber linePtr;
        uint16_t off;
        uint16_t len;
    };
    std::vector<LiveItem> items;
    items.reserve(n);
    OffsetNumber highestRedirectTarget = 0;
    size_t liveBytes = 0;

    for (uint16_t i = 1; i <= n; ++i) {
        ItemIdData* id = itemId(i);
        if (getLpFlags(id) == LP_NORMAL) {
            items.push_back({i, getLpOff(id), getLpLen(id)});
            liveBytes += getLpLen(id);
        } else if (getLpFlags(id) == LP_REDIRECT) {
            highestRedirectTarget = std::max(highestRedirectTarget, getLpOff(id));
        }
    }

    // 按偏移量降序排序（从底部到顶部）
    std::sort(items.begin(), items.end(),
              [](const LiveItem& a, const LiveItem& b) {
                  return a.off > b.off;
              });
    size_t previousOffset = h->pd_special;
    for (const auto& item : items) {
        if (static_cast<size_t>(item.off) + item.len > previousOffset)
            throw DbError("XX001", "overlapping heap tuples during compaction");
        previousOffset = item.off;
    }
    if (liveBytes > static_cast<size_t>(h->pd_special - h->pd_lower))
        throw DbError("XX001", "heap tuples exceed page capacity during compaction");

    // 重新排列数据
    // Keep the reserved special space outside the heap tuple area.  Starting
    // at PAGE_SIZE would place compacted tuples over the free-list pointer
    // stored in the final four bytes and makes the page structurally invalid.
    uint16_t newUpper = h->pd_special;
    for (const auto& item : items) {
        newUpper -= item.len;
        std::memmove(buf_ + newUpper, buf_ + item.off, item.len);
        // 更新 line pointer
        ItemIdData* id = itemId(item.linePtr);
        setLpOff(id, newUpper);
    }

    // Deleted tuple bytes have now been reclaimed. Their former offsets must
    // not be restored or mistaken for still-owned data after relocation.
    for (uint16_t i = 1; i <= n; ++i) {
        ItemIdData* id = itemId(i);
        if (getLpFlags(id) == LP_UNUSED) {
            setLpOff(id, 0);
            setLpLen(id, 0);
        }
    }

    // 清理 trailing unused line pointers
    while (n > highestRedirectTarget) {
        ItemIdData* id = itemId(n);
        if (getLpFlags(id) != LP_UNUSED) break;
        setLpOff(id, 0);
        setLpLen(id, 0);
        --n;
    }

    h->pd_lower = static_cast<uint16_t>(sizeof(PageHeaderData) + n * sizeof(ItemIdData));
    h->pd_upper = newUpper;
    h->pd_flags &= ~PD_HAS_FREE_LINES;
    for (uint16_t i = 1; i <= n; ++i)
        if (getLpFlags(itemId(i)) == LP_UNUSED) h->pd_flags |= PD_HAS_FREE_LINES;
    writeChecksum();
}

// ============================================================================
// Utilities
// ============================================================================

size_t PgPage::freeSpace() const {
    const PageHeaderData* h = header();
    if (h->pd_upper <= h->pd_lower) return 0;
    return h->pd_upper - h->pd_lower;
}

size_t PgPage::freeSpaceWithFrag() const {
    const PageHeaderData* h = header();
    if (h->pd_upper <= h->pd_lower) return 0;

    size_t free = h->pd_upper - h->pd_lower;

    // 加上所有 UNUSED line pointer 对应的空间（可重用）
    uint16_t n = numLinePointers();
    for (uint16_t i = 1; i <= n; ++i) {
        const ItemIdData* id = itemId(i);
        if (getLpFlags(id) == LP_UNUSED) {
            free += sizeof(ItemIdData);
        }
    }
    return free;
}

bool PgPage::canFit(size_t len) const {
    const PageHeaderData* h = header();
    if (len == 0 || len > PAGE_SIZE - sizeof(PageHeaderData) - sizeof(ItemIdData) ||
        h->pd_lower < sizeof(PageHeaderData) || h->pd_lower > h->pd_upper ||
        h->pd_upper > h->pd_special || h->pd_special > PAGE_SIZE)
        return false;
    const size_t available = static_cast<size_t>(h->pd_upper) - h->pd_lower;
    if (len > available) return false;
    if (sizeof(ItemIdData) <= available - len) return true;
    for (uint16_t i = 1; i <= numLinePointers(); ++i)
        if (getLpFlags(itemId(i)) == LP_UNUSED) return true;
    return false;
}

uint16_t PgPage::numLinePointers() const {
    const PageHeaderData* h = header();
    if (h->pd_lower <= sizeof(PageHeaderData)) return 0;
    return static_cast<uint16_t>((h->pd_lower - sizeof(PageHeaderData)) / sizeof(ItemIdData));
}

uint16_t PgPage::liveCount() const {
    uint16_t count = 0;
    uint16_t n = numLinePointers();
    for (uint16_t i = 1; i <= n; ++i) {
        if (getLpFlags(itemId(i)) == LP_NORMAL) {
            ++count;
        }
    }
    return count;
}

} // namespace dbms
