#pragma once

#include "storage/PgPage.h"
#include "storage/WAL.h"
#include "storage/WalPglz.h"
#include "commands/RelationNameCodec.h"
#include <array>
#include <cstring>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace dbms::heap_wal_identity {

constexpr uint32_t kImageMagic = 0x31444948u;  // HID1
constexpr uint32_t kVersion = 1;
constexpr uint32_t kEventMagic = 0x31454752u;  // RGE1
constexpr size_t kMaxName = relation_name_codec::storageWidth;
constexpr uint32_t kPageWithZeroGap = std::numeric_limits<uint32_t>::max();
constexpr uint32_t kPageWithPglz = kPageWithZeroGap - 1;
constexpr uint16_t kMinimumElidedGap = 16;

template <typename T>
inline void append(std::vector<char>& bytes, const T& value) {
    const auto* begin = reinterpret_cast<const char*>(&value);
    bytes.insert(bytes.end(), begin, begin + sizeof(value));
}

template <typename T>
inline bool read(const std::vector<char>& bytes, size_t& offset, T& value) {
    if (offset > bytes.size() || bytes.size() - offset < sizeof(value)) return false;
    std::memcpy(&value, bytes.data() + offset, sizeof(value));
    offset += sizeof(value);
    return true;
}

inline bool padding(const std::vector<char>& bytes, size_t offset) {
    if (offset > bytes.size() || bytes.size() - offset > MAXALIGN - 1) return false;
    for (; offset < bytes.size(); ++offset)
        if (bytes[offset] != 0) return false;
    return true;
}

inline void appendImage(std::vector<char>& bytes, uint64_t relationId) {
    if (relationId == 0) return;  // Legacy name-only schema/record.
    append(bytes, kImageMagic);
    append(bytes, kVersion);
    append(bytes, relationId);
}

// Account for the additional fields and require at least one alignment unit
// of savings relative to the best legacy representation.
inline size_t compressedLimit(uint16_t gapLength) {
    const size_t extra = gapLength ? 2 : 6;
    return PgPage::PAGE_SIZE - gapLength - extra - MAXALIGN;
}

inline void appendPageBytes(std::vector<char>& bytes, const char* page, size_t length,
                            bool compress = false) {
    if (length == PgPage::PAGE_SIZE) {
        PgPage::PageHeaderData header{};
        std::memcpy(&header, page, sizeof(header));
        const size_t lower = header.pd_lower;
        const size_t upper = header.pd_upper;
        static constexpr std::array<char, PgPage::PAGE_SIZE> zeros{};
        const bool omit = lower >= sizeof(header) && upper <= length &&
            upper >= lower + kMinimumElidedGap &&
            std::memcmp(page + lower, zeros.data(), upper - lower) == 0;
        const uint16_t gap = omit ? upper - lower : 0;
        if (compress && length - gap >= 32) {
            std::array<char, PgPage::PAGE_SIZE> compact, encoded;
            if (omit) {
                std::memcpy(compact.data(), page, lower);
                std::memcpy(compact.data() + lower, page + upper, length - upper);
            }
            const size_t stored = wal_pglz::compress(omit ? compact.data() : page,
                length - gap, encoded.data(), compressedLimit(gap));
            if (stored) {
                append(bytes, kPageWithPglz);
                append(bytes, static_cast<uint16_t>(stored));
                append(bytes, static_cast<uint16_t>(omit ? lower : 0));
                append(bytes, gap);
                bytes.insert(bytes.end(), encoded.data(), encoded.data() + stored);
                return;
            }
        }
        if (omit) {
            append(bytes, kPageWithZeroGap);
            append(bytes, header.pd_lower);
            append(bytes, gap);
            bytes.insert(bytes.end(), page, page + lower);
            bytes.insert(bytes.end(), page + upper, page + length);
            return;
        }
    }
    append(bytes, static_cast<uint32_t>(length));
    bytes.insert(bytes.end(), page, page + length);
}

inline bool nameIdentity(const std::vector<char>& bytes, std::string& name,
                          std::optional<uint64_t>& relationId) {
    name.clear();
    relationId.reset();
    size_t offset = 0;
    uint32_t length = 0;
    if (!read(bytes, offset, length) || length == 0 || length >= kMaxName ||
        length > bytes.size() - offset) return false;
    name.assign(bytes.data() + offset, length);
    offset += length;
    if (!relation_name_codec::valid(name)) return false;
    if (padding(bytes, offset)) return true;
    uint32_t magic = 0, version = 0;
    uint64_t identity = 0;
    if (!read(bytes, offset, magic) || !read(bytes, offset, version) ||
        !read(bytes, offset, identity) || magic != kImageMagic ||
        version != kVersion || identity == 0 || !padding(bytes, offset)) return false;
    relationId = identity;
    return true;
}

struct PageImage {
    std::string_view table;
    uint32_t block = 0;
    uint32_t fork = 0;
    std::shared_ptr<std::array<char, PgPage::PAGE_SIZE>> expanded;
    const char* bytes = nullptr;
    size_t storedLength = 0;
    uint16_t gapOffset = 0;
    uint16_t gapLength = 0;
    std::optional<uint64_t> relationId;
};

// The record owns the name and uncompressed bytes. Compressed images retain
// the decoded buffer across copies until replay has consumed it.
inline bool decodePageImage(const XLogRecord& record, PageImage& image) {
    image = {};
    if (record.rmid() != RM_HEAP_ID ||
        (record.info() != XLOG_HEAP_PAGE_BEFORE && record.info() != XLOG_HEAP_PAGE_AFTER))
        return false;
    size_t offset = 0;
    uint32_t nameLength = 0;
    if (!read(record.data, offset, nameLength) || nameLength == 0 ||
        nameLength >= kMaxName || nameLength > record.data.size() - offset)
        return false;
    image.table = std::string_view(record.data.data() + offset, nameLength);
    if (!relation_name_codec::valid(image.table)) return false;
    offset += nameLength;
    uint32_t pageLength = 0;
    uint16_t slot = 0;
    if (!read(record.data, offset, image.block) || !read(record.data, offset, image.fork) ||
        !read(record.data, offset, slot) || !read(record.data, offset, pageLength)) return false;
    const bool compressed = pageLength == kPageWithPglz;
    uint16_t encoded = 0;
    if (compressed && !read(record.data, offset, encoded)) return false;
    if (compressed || pageLength == kPageWithZeroGap) {
        if (!read(record.data, offset, image.gapOffset) ||
            !read(record.data, offset, image.gapLength)) return false;
        if (image.gapLength == 0) {
            if (!compressed || image.gapOffset != 0) return false;
        } else if (image.gapOffset < sizeof(PgPage::PageHeaderData) ||
                   image.gapLength < kMinimumElidedGap ||
                   static_cast<size_t>(image.gapOffset) + image.gapLength > PgPage::PAGE_SIZE)
            return false;
        pageLength = PgPage::PAGE_SIZE - image.gapLength;
    }
    const size_t stored = compressed ? encoded : pageLength;
    if (stored == 0 || stored > record.data.size() - offset) return false;
    image.bytes = record.data.data() + offset;
    if (compressed) {
        if (encoded > compressedLimit(image.gapLength)) return false;
        image.expanded = std::make_shared<std::array<char, PgPage::PAGE_SIZE>>();
        if (!wal_pglz::decompress(image.bytes, encoded, image.expanded->data(), pageLength))
            return false;
        image.bytes = image.expanded->data();
    }
    if (image.gapLength) {
        PgPage::PageHeaderData header{};
        std::memcpy(&header, image.bytes, sizeof(header));
        if (header.pd_lower != image.gapOffset ||
            header.pd_upper != image.gapOffset + image.gapLength) return false;
    }
    image.storedLength = pageLength;
    offset += stored;
    if (padding(record.data, offset)) return true;
    uint32_t magic = 0, version = 0;
    uint64_t identity = 0;
    if (!read(record.data, offset, magic) || !read(record.data, offset, version) ||
        !read(record.data, offset, identity) || magic != kImageMagic ||
        version != kVersion || identity == 0 || !padding(record.data, offset))
        return false;
    image.relationId = identity;
    return true;
}

inline bool image(const XLogRecord& record, std::optional<uint64_t>& relationId) {
    PageImage decoded;
    const bool valid = decodePageImage(record, decoded);
    relationId = decoded.relationId;
    return valid;
}

struct Event {
    uint64_t relationId = 0;
    std::string name;
};

inline std::vector<char> event(uint64_t relationId, const std::string& name) {
    std::vector<char> bytes;
    if (relationId == 0 || !relation_name_codec::valid(name)) return bytes;
    append(bytes, kEventMagic);
    append(bytes, kVersion);
    append(bytes, relationId);
    append(bytes, static_cast<uint32_t>(name.size()));
    bytes.insert(bytes.end(), name.begin(), name.end());
    return bytes;
}

inline bool event(const XLogRecord& record, Event& result) {
    result = {};
    if (record.rmid() != RM_SMGR_ID ||
        (record.info() != XLOG_SMGR_RELATION_CREATE &&
         record.info() != XLOG_SMGR_RELATION_RETIRE &&
         record.info() != XLOG_SMGR_RELATION_RETIRE_COMPLETE &&
         record.info() != XLOG_SMGR_LEGACY_REWRITE_COMPLETE)) return false;
    size_t offset = 0;
    uint32_t magic = 0, version = 0, length = 0;
    if (!read(record.data, offset, magic) || !read(record.data, offset, version) ||
        !read(record.data, offset, result.relationId) || !read(record.data, offset, length) ||
        magic != kEventMagic || version != kVersion || result.relationId == 0 ||
        length == 0 || length >= kMaxName || length > record.data.size() - offset)
        return false;
    result.name.assign(record.data.data() + offset, length);
    offset += length;
    return relation_name_codec::valid(result.name) && padding(record.data, offset);
}

// Read the checked chain preceding the first retained record. This is used
// on demand when recovery needs a relation birth that was archived.
bool readArchivedCreateNames(const WALManager& wal,
                             const std::filesystem::path& active,
                             const std::filesystem::path& archive,
                             std::map<uint64_t, std::string>& names);

}  // namespace dbms::heap_wal_identity
