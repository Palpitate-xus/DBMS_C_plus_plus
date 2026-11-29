#include "FreeSpaceMap.h"
#include "DerivedMapFile.h"

#include <new>

namespace dbms {

namespace derived_map_file {
namespace {
constexpr size_t groupSize = 64;

// Unknown (255) must never win a maximum. Zero percent is a known value
// and can satisfy a request for zero, so encode known values as 1..255.
uint8_t rank(uint8_t value) {
    return value == 255 ? 0 : static_cast<uint8_t>(value + 1);
}

uint8_t groupMaximum(const std::vector<uint8_t>& bytes, size_t start) {
    const size_t end = start + std::min(groupSize, bytes.size() - start);
    uint8_t best = 0;
    for (size_t i = start; i < end; ++i) best = std::max(best, rank(bytes[i]));
    return best;
}
} // namespace

uint32_t FreeSpaceSearch::find(const std::vector<uint8_t>& bytes, uint8_t minimum, uint32_t start) {
    if (start >= bytes.size() || minimum == 255) return 0;
    const auto fits = [minimum](uint8_t space) { return space != 255 && space >= minimum; };
    const size_t firstEnd = start + std::min(bytes.size() - start, groupSize - start % groupSize);
    const auto first = std::find_if(bytes.begin() + start, bytes.begin() + firstEnd, fits);
    if (first != bytes.begin() + firstEnd) return static_cast<uint32_t>(first - bytes.begin());
    if (firstEnd == bytes.size()) return 0;

    if (maxima.empty()) {
        const size_t groups = (bytes.size() - 1) / groupSize + 1;
        size_t leaves = 1;
        while (leaves < groups) leaves *= 2;
        try { maxima.assign(2 * leaves, 0); }
        catch (const std::bad_alloc&) {
            const auto hit = std::find_if(bytes.begin() + firstEnd, bytes.end(), fits);
            return hit == bytes.end() ? 0 : static_cast<uint32_t>(hit - bytes.begin());
        }
        for (size_t i = 0; i < groups; ++i) maxima[leaves + i] = groupMaximum(bytes, i * groupSize);
        for (size_t i = leaves - 1; i > 0; --i) maxima[i] = std::max(maxima[i * 2], maxima[i * 2 + 1]);
    }
    const size_t leaves = maxima.size() / 2;
    const uint8_t needed = rank(minimum);
    // The first group has already been checked from the exact start page.
    // Visit right siblings in order, then descend to the earliest match.
    for (size_t node = leaves + start / groupSize; node > 1; node /= 2) {
        if (node % 2 != 0 || maxima[node + 1] < needed) continue;
        ++node;
        while (node < leaves) {
            node *= 2;
            if (maxima[node] < needed) ++node;
        }
        const size_t begin = (node - leaves) * groupSize;
        const size_t end = begin + std::min(groupSize, bytes.size() - begin);
        const auto hit = std::find_if(bytes.begin() + begin, bytes.begin() + end, fits);
        return static_cast<uint32_t>(hit - bytes.begin());
    }
    return 0;
}

void FreeSpaceSearch::changed(const std::vector<uint8_t>& bytes, size_t page, uint8_t previous) {
    if (maxima.empty()) return;
    const size_t leaves = maxima.size() / 2;
    if (page / groupSize >= leaves) {
        maxima.clear();
        return;
    }
    size_t node = leaves + page / groupSize;
    uint8_t best = rank(bytes[page]);
    if (best < maxima[node]) {
        if (rank(previous) != maxima[node]) return;
        best = groupMaximum(bytes, page - page % groupSize);
    }
    while (best != maxima[node]) {
        maxima[node] = best;
        if (node == 1) break;
        node /= 2;
        best = std::max(maxima[node * 2], maxima[node * 2 + 1]);
    }
}
} // namespace derived_map_file

FreeSpaceMap::FreeSpaceMap(const std::string& filename) : filename_(filename) {}
FreeSpaceMap::~FreeSpaceMap() {
    flush(); close();
    if (fd_ >= 0) ::close(fd_);
}

bool FreeSpaceMap::open() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (fd_ >= 0) return derived_map_file::owned(fd_, filename_);
    std::vector<uint8_t> initial;
    fd_ = derived_map_file::open(filename_, initial);
    if (fd_ < 0) return false;
    cache_ = derived_map_file::sharedCache(fd_, filename_, 0, std::move(initial));
    if (!cache_) { ::close(fd_); fd_ = -1; return false; }
    return true;
}

void FreeSpaceMap::close() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (fd_ >= 0) {
        std::lock_guard<std::mutex> sharedLock(cache_->mutex);
        if (cache_->dirty && !derived_map_file::publish(fd_, filename_, *cache_, 255) &&
            !derived_map_file::retainPending(cache_, fd_)) return;
        if (fd_ >= 0) ::close(fd_);
        fd_ = -1;
    }
    cache_.reset();
}

bool FreeSpaceMap::isOpen() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return fd_ >= 0;
}

uint8_t FreeSpaceMap::getFreePercent(uint32_t pageId) const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!cache_) return 255;
    std::lock_guard<std::mutex> sharedLock(cache_->mutex);
    if (!derived_map_file::refresh(fd_, filename_, *cache_, 255) ||
        pageId >= cache_->bytes.size()) return 255;
    return cache_->bytes[pageId];
}

void FreeSpaceMap::setFreePercent(uint32_t pageId, uint8_t percent) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!cache_) return;
    std::lock_guard<std::mutex> sharedLock(cache_->mutex);
    const auto previous = derived_map_file::setBits(fd_, filename_, *cache_, pageId, 255, percent, 255);
    if (previous) cache_->freeSpace.changed(cache_->bytes, pageId, *previous);
}

uint32_t FreeSpaceMap::findPage(uint8_t minPercent, uint32_t startPage) const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!cache_) return 0;
    std::lock_guard<std::mutex> sharedLock(cache_->mutex);
    if (!derived_map_file::refresh(fd_, filename_, *cache_, 255)) return 0;
    return cache_->freeSpace.find(cache_->bytes, minPercent, startPage);
}

uint32_t FreeSpaceMap::numPages() const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!cache_) return 0;
    std::lock_guard<std::mutex> sharedLock(cache_->mutex);
    if (!derived_map_file::refresh(fd_, filename_, *cache_, 255)) return 0;
    return static_cast<uint32_t>(cache_->bytes.size());
}

void FreeSpaceMap::flush() { (void)flushChecked(); }

bool FreeSpaceMap::flushChecked() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!cache_) return false;
    std::lock_guard<std::mutex> sharedLock(cache_->mutex);
    return derived_map_file::publish(fd_, filename_, *cache_, 255);
}

bool FreeSpaceMap::quiescentForSnapshot() const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!cache_) return false;
    std::lock_guard<std::mutex> sharedLock(cache_->mutex);
    return !cache_->dirty && derived_map_file::matches(fd_, filename_, cache_->bytes);
}

bool FreeSpaceMap::refreshPublishedChecked() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!cache_) return false;
    std::lock_guard<std::mutex> sharedLock(cache_->mutex);
    return derived_map_file::refreshPublished(fd_, filename_, *cache_);
}

} // namespace dbms
