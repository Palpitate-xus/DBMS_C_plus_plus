#include "storage/HeapWalIdentity.h"

#include <cassert>
#include <iostream>
#include <random>

using namespace dbms;
namespace codec = dbms::heap_wal_identity;

static XLogRecord imagePrefix() {
    XLogRecord record{};
    record.header.xl_info = (uint32_t{RM_HEAP_ID} << 8) | XLOG_HEAP_PAGE_AFTER;
    codec::append(record.data, uint32_t{5});
    record.data.insert(record.data.end(), {'i', 't', 'e', 'm', 's'});
    codec::append(record.data, uint32_t{1});
    codec::append(record.data, uint32_t{0});
    codec::append(record.data, uint16_t{0});
    return record;
}

static XLogRecord pageImage() {
    auto record = imagePrefix();
    codec::append(record.data, uint32_t{8192});
    record.data.resize(record.data.size() + 8192, '\0');
    return record;
}

static void checkPageRoundTrip(const XLogRecord& record,
                               const std::array<char, PgPage::PAGE_SIZE>& source) {
    const auto unexpected = [](const auto&...) { return false; };
    assert(RedoApplyRecord(record,
        [&](const std::string& table, uint32_t block, uint32_t fork, const char* bytes, size_t size) {
            assert(table == "items" && block == 1 && fork == 0 && size == source.size());
            assert(std::memcmp(bytes, source.data(), size) == 0);
            return PgPage(const_cast<char*>(bytes)).isValid(1);
        }, unexpected, unexpected, unexpected));
}

static void testZeroGap() {
    std::array<char, PgPage::PAGE_SIZE> bytes;
    PgPage page(bytes.data());
    page.init(1);
    const char row[] = "preserve these bytes and the original checksum";
    OffsetNumber slot = 0;
    assert(page.insert(row, sizeof(row), slot));

    auto compressed = imagePrefix();
    const auto lengthOffset = compressed.data.size();
    codec::appendPageBytes(compressed.data, bytes.data(), bytes.size());
    codec::appendImage(compressed.data, 99);
    codec::PageImage decoded;
    assert(codec::decodePageImage(compressed, decoded) && decoded.relationId == 99);
    assert(decoded.gapOffset == page.header()->pd_lower && decoded.gapLength > 4096);
    assert(compressed.data.size() < bytes.size() / 2);
    checkPageRoundTrip(compressed, bytes);

    auto wrongOffset = compressed;
    wrongOffset.data[lengthOffset + sizeof(uint32_t)] ^= 1;
    assert(!codec::decodePageImage(wrongOffset, decoded));
    auto wrongLength = compressed;
    const uint16_t impossibleLength = PgPage::PAGE_SIZE;
    std::memcpy(wrongLength.data.data() + lengthOffset + sizeof(uint32_t) + sizeof(uint16_t),
                &impossibleLength, sizeof(impossibleLength));
    assert(!codec::decodePageImage(wrongLength, decoded));
    auto truncated = compressed;
    truncated.data.resize(lengthOffset + sizeof(uint32_t) + 1);
    assert(!codec::decodePageImage(truncated, decoded));

    // A reclaimed free region may still contain old bytes. Keep it raw.
    bytes[page.header()->pd_lower] = '\x7f';
    page.writeChecksum();
    auto raw = imagePrefix();
    codec::appendPageBytes(raw.data, bytes.data(), bytes.size());
    assert(codec::decodePageImage(raw, decoded) && decoded.gapLength == 0 && !decoded.relationId);
    checkPageRoundTrip(raw, bytes);
}

static void testPglz() {
    // A literal followed by a maximum-length overlapping match.
    const char run[] = {2, 'x', 15, 1, static_cast<char>(255)};
    char result[274]{};
    assert(wal_pglz::decompress(run, sizeof(run), result, sizeof(result)));
    for (auto ch : result) assert(ch == 'x');
    assert(!wal_pglz::decompress(run, sizeof(run), result, sizeof(result) - 1));
    for (size_t n = 0; n < sizeof(run); ++n)
        assert(!wal_pglz::decompress(run, n, result, sizeof(result)));

    std::array<char, PgPage::PAGE_SIZE> bytes;
    PgPage page(bytes.data());
    page.init(1);
    OffsetNumber slot = 0;
    const std::string row(1600, 'x');
    assert(page.insert(row.data(), row.size(), slot));
    const auto unexpected = [](const auto&...) -> bool { assert(false); return false; };
    for (bool residual : {false, true}) {
        if (residual) {
            bytes[page.header()->pd_lower] = 'q';
            page.writeChecksum();
        }
        auto record = imagePrefix();
        const auto start = record.data.size();
        codec::appendPageBytes(record.data, bytes.data(), bytes.size(), true);
        const auto end = record.data.size();
        // A nonzero byte in the gap forces the full 8 KiB through PGLZ.
        // Compare each image with its own uncompressed representation.
        std::vector<char> legacy;
        codec::appendPageBytes(legacy, bytes.data(), bytes.size());
        assert((end - start) * 10 < legacy.size());
        codec::appendImage(record.data, 99);
        codec::PageImage image;
        assert(codec::decodePageImage(record, image) && image.relationId == 99);
        assert(image.expanded && (image.gapLength == 0) == residual);
        const auto copy = image;
        image = {};
        assert(copy.bytes == copy.expanded->data());
        checkPageRoundTrip(record, bytes);
        for (size_t size = start; size < end; ++size) {
            auto truncated = record;
            truncated.data.resize(size);
            assert(!codec::decodePageImage(truncated, image));
        }
        // Length, gap offset/size, a back-reference with no history and identity.
        for (size_t index : {start + 4, start + 6, start + 8, start + 10, end}) {
            auto bad = record;
            bad.data[index] ^= 1;
            assert(!codec::decodePageImage(bad, image));
            assert(!RedoApplyRecord(bad, unexpected, unexpected, unexpected, unexpected));
        }
        record.data.push_back('x');
        assert(!codec::decodePageImage(record, image));
    }

    std::mt19937 random(9182);
    for (auto& ch : bytes) ch = static_cast<char>(random());
    auto raw = imagePrefix(), fallback = imagePrefix();
    codec::appendPageBytes(raw.data, bytes.data(), bytes.size());
    codec::appendPageBytes(fallback.data, bytes.data(), bytes.size(), true);
    assert(raw.data == fallback.data);
}

int main() {
    testPglz();
    testZeroGap();
    std::optional<uint64_t> identity;
    auto legacy = pageImage();
    assert(codec::image(legacy, identity) && !identity);
    for (int padding = 0; padding <= 7; ++padding) {
        auto padded = legacy;
        padded.data.resize(padded.data.size() + padding, '\0');
        assert(codec::image(padded, identity) && !identity);
    }
    auto current = pageImage();
    codec::appendImage(current.data, 99);
    assert(codec::image(current, identity) && identity == 99);
    for (int missing = 1; missing <= 16; ++missing) {
        auto truncated = current;
        truncated.data.resize(truncated.data.size() - missing);
        // Removing the entire explicit extension yields the legacy prefix;
        // other partial extension bytes must never appear legacy.
        assert(codec::image(truncated, identity) == (missing == 16));
    }
    auto malformed = current;
    malformed.data.back() = 1;
    assert(codec::image(malformed, identity) && identity != 99);
    malformed = current;
    std::fill(malformed.data.end() - 8, malformed.data.end(), '\0');
    assert(!codec::image(malformed, identity));
    malformed = current;
    malformed.data[malformed.data.size() - 16] ^= 1;
    assert(!codec::image(malformed, identity));
    malformed = current;
    malformed.data.push_back('x');
    assert(!codec::image(malformed, identity));
    malformed = legacy;
    malformed.data.resize(malformed.data.size() + 8, '\0');
    assert(!codec::image(malformed, identity));

    XLogRecord event{};
    event.header.xl_info = (uint32_t{RM_SMGR_ID} << 8) | XLOG_SMGR_RELATION_CREATE;
    event.data = codec::event(99, "items");
    codec::Event decoded;
    assert(codec::event(event, decoded) && decoded.relationId == 99 && decoded.name == "items");
    event.header.xl_info = (uint32_t{RM_SMGR_ID} << 8) | XLOG_SMGR_RELATION_RETIRE;
    assert(codec::event(event, decoded));
    event.header.xl_info = (uint32_t{RM_SMGR_ID} << 8) | XLOG_SMGR_RELATION_RETIRE_COMPLETE;
    assert(codec::event(event, decoded));
    for (size_t length = 0; length < event.data.size(); ++length) {
        auto truncated = event;
        truncated.data.resize(length);
        assert(!codec::event(truncated, decoded));
    }
    event.data.push_back('x');
    assert(!codec::event(event, decoded));
    assert(codec::event(0, "items").empty());
    assert(codec::event(1, "").empty());
    assert(codec::event(1, std::string(64, 'x')).empty());
    assert(codec::event(1, std::string("a\0b", 3)).empty());
    std::vector<char> truncate;
    codec::append(truncate, uint32_t{5});
    truncate.insert(truncate.end(), {'i', 't', 'e', 'm', 's'});
    std::string name;
    assert(codec::nameIdentity(truncate, name, identity) && name == "items" && !identity);
    codec::appendImage(truncate, 99);
    assert(codec::nameIdentity(truncate, name, identity) && name == "items" && identity == 99);
    for (int missing = 1; missing < 16; ++missing) {
        auto truncated = truncate;
        truncated.resize(truncated.size() - missing);
        assert(!codec::nameIdentity(truncated, name, identity));
    }
    truncate.push_back('x');
    assert(!codec::nameIdentity(truncate, name, identity));
    std::cout << "[HEAP WAL IDENTITY CODEC] strict legacy/current image and lifecycle bounds passed\n";
}
