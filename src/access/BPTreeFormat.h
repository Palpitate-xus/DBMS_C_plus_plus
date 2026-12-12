#pragma once

#include "IndexChecksum.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace dbms::bptree_format {

constexpr size_t kPageSize = 4096;
constexpr size_t kKeySize = 20;
constexpr size_t kChecksumOffset = kPageSize - sizeof(uint32_t);
constexpr uint16_t kContentChecksumFormat = 0xC551;
constexpr uint16_t kPageBoundChecksumFormat = 0xC552;
constexpr uint16_t kSignedIntegerKeyFormat = 0xC553;
constexpr uint16_t kCompletePrimaryPrefixesFormat = 0xC554;
constexpr uint16_t kCompositePrimaryFingerprintFormat = 0xC555;
constexpr uint16_t kCompositePrimaryRangeFormat = 0xC556;
constexpr uint16_t kRecordArrayCandidateFormat = 0xC557;
constexpr uint16_t kDateKeyFormat = 0xC558;
constexpr uint16_t kCompletePartialIntegerFormat = 0xC559;
// Duplicate signed keys may span both children of a separator.
constexpr uint16_t kSignedSecondaryFormat = 0xC55A;

constexpr bool usesPageBoundChecksum(uint16_t format) {
    return format == kPageBoundChecksumFormat ||
           format == kSignedIntegerKeyFormat ||
           format == kCompletePrimaryPrefixesFormat ||
           format == kCompositePrimaryFingerprintFormat ||
           format == kCompositePrimaryRangeFormat ||
           format == kRecordArrayCandidateFormat ||
           format == kDateKeyFormat ||
           format == kCompletePartialIntegerFormat ||
           format == kSignedSecondaryFormat;
}

struct FileHeader {
    uint32_t rootPage = 0;
    uint32_t nextFreePage = 1;
    uint16_t order = 100;
    uint16_t reserved = 0;
};
static_assert(sizeof(FileHeader) == 12, "unexpected B+ tree file header size");

struct PartialIntegerCoverage {
    uint64_t relationId;
    uint32_t keyColumn;
    uint16_t keyType;
    uint16_t predicateBytes;
};
static_assert(sizeof(PartialIntegerCoverage) == 16, "unexpected partial index coverage header size");
constexpr size_t kMaxCoveragePredicate = kChecksumOffset - sizeof(FileHeader) - sizeof(PartialIntegerCoverage);

inline bool validCoverage(const PartialIntegerCoverage& coverage) {
    return coverage.relationId && coverage.predicateBytes && coverage.predicateBytes <= kMaxCoveragePredicate &&
           (coverage.keyType == 20 || coverage.keyType == 21 || coverage.keyType == 23);
}

constexpr size_t kMaxLeafKeys =
    (kPageSize - 3 - 2 * sizeof(uint32_t)) /
    (kKeySize + sizeof(int64_t));
constexpr size_t kMaxInternalKeys =
    (kPageSize - 3 - 2 * sizeof(uint32_t)) /
    (kKeySize + sizeof(uint32_t));
constexpr size_t kMaxNodeOrder =
    kMaxLeafKeys < kMaxInternalKeys ? kMaxLeafKeys : kMaxInternalKeys;

inline uint32_t pageChecksum(const char* page, bool bindPageId,
                             uint32_t pageId) {
    // Treat the stored checksum as zero. Bound formats then append the page
    // number in little-endian order, regardless of the host byte order.
    const unsigned char suffix[] = {
        0, 0, 0, 0,
        static_cast<unsigned char>(pageId),
        static_cast<unsigned char>(pageId >> 8),
        static_cast<unsigned char>(pageId >> 16),
        static_cast<unsigned char>(pageId >> 24),
    };
    const size_t suffixSize = bindPageId ? sizeof(suffix) : sizeof(uint32_t);
    const auto pageState = index_checksum::crc32cUpdate(0xFFFFFFFFu, page, kChecksumOffset);
    const auto crc = index_checksum::crc32cFinish(index_checksum::crc32cUpdate(
        pageState, reinterpret_cast<const char*>(suffix), suffixSize));
    return crc == 0 ? 0xFFFFFFFFu : crc;
}

inline bool verifyPageChecksum(const char* page, uint32_t pageId,
                               bool bindPageId) {
    uint32_t stored = 0;
    std::memcpy(&stored, page + kChecksumOffset, sizeof(stored));
    return stored != 0 &&
           stored == pageChecksum(page, bindPageId, pageId);
}

inline void writePageChecksum(char* page, uint32_t pageId) {
    const uint32_t checksum = pageChecksum(page, true, pageId);
    std::memcpy(page + kChecksumOffset, &checksum, sizeof(checksum));
}

}  // namespace dbms::bptree_format
