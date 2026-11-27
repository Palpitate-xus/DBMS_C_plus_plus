#pragma once

#include "storage/PgPage.h"
#include "storage/WAL.h"
#include "commands/RelationNameCodec.h"
#include <array>
#include <cstring>
#include <limits>
#include <map>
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

inline void appendPageBytes(std::vector<char>& bytes, const char* page, size_t length) {
    PgPage::PageHeaderData header{};
    if (length == PgPage::PAGE_SIZE) {
        std::memcpy(&header, page, sizeof(header));
        const size_t lower = header.pd_lower;
        const size_t upper = header.pd_upper;
        constexpr size_t headerSize = sizeof(PgPage::PageHeaderData);
        static constexpr std::array<char, PgPage::PAGE_SIZE> zeros{};
        if (lower >= headerSize && upper <= length && upper >= lower + kMinimumElidedGap &&
            std::memcmp(page + lower, zeros.data(), upper - lower) == 0) {
            // The sentinel cannot be a valid raw length. Older replay code
            // rejects this record instead of interpreting it as a short page.
            append(bytes, kPageWithZeroGap);
            append(bytes, header.pd_lower);
            append(bytes, static_cast<uint16_t>(upper - lower));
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
    const char* bytes = nullptr;
    size_t storedLength = 0;
    uint16_t gapOffset = 0;
    uint16_t gapLength = 0;
    std::optional<uint64_t> relationId;
};

// The encoded bytes belong to the record. Both image layouts may have
// alignment padding after the optional relation identity.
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
    if (pageLength == kPageWithZeroGap) {
        if (!read(record.data, offset, image.gapOffset) || !read(record.data, offset, image.gapLength) ||
            image.gapOffset < sizeof(PgPage::PageHeaderData) || image.gapLength < kMinimumElidedGap ||
            static_cast<size_t>(image.gapOffset) + image.gapLength > PgPage::PAGE_SIZE) return false;
        pageLength = PgPage::PAGE_SIZE - image.gapLength;
        PgPage::PageHeaderData header{};
        if (pageLength > record.data.size() - offset) return false;
        std::memcpy(&header, record.data.data() + offset, sizeof(header));
        if (header.pd_lower != image.gapOffset ||
            header.pd_upper != image.gapOffset + image.gapLength) return false;
    }
    if (pageLength == 0 || pageLength > record.data.size() - offset) return false;
    image.bytes = record.data.data() + offset;
    image.storedLength = pageLength;
    offset += pageLength;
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
