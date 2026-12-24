// test_sources: src/storage/PgPage.cpp
#include "storage/PgPage.h"
#include "storage/HeapTupleHeader.h"

#include <array>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <map>
#include <random>
#include <vector>

using namespace dbms;

static std::vector<char> tuple(int16_t value) {
    const size_t headerSize = computeHeapHeaderSize(1);
    std::vector<char> bytes(headerSize + sizeof(value), 0);
    auto* header = reinterpret_cast<HeapTupleHeaderData*>(bytes.data());
    initHeapTupleHeader(header, 1, 1);
    setNotNull(header, 0);
    setXminCommitted(header);
    std::memcpy(bytes.data() + headerSize, &value, sizeof(value));
    return bytes;
}

static void verifyRows(const PgPage& page,
                       const std::map<OffsetNumber, std::vector<char>>& rows) {
    assert(page.isValid(41));
    assert(page.verifyChecksum());
    assert(page.nextPage() == 73);
    assert(page.liveCount() == rows.size());
    for (const auto& row : rows) {
        const char* bytes = nullptr;
        size_t length = 0;
        assert(page.get(row.first, bytes, length));
        assert(length == row.second.size());
        assert(std::memcmp(bytes, row.second.data(), length) == 0);
    }
}

static void exercise(int initial, int deletion) {
    alignas(8) std::array<char, PgPage::PAGE_SIZE> buffer{};
    PgPage page(buffer.data());
    page.init(41);
    page.setNextPage(73);
    std::map<OffsetNumber, std::vector<char>> rows;
    std::vector<OffsetNumber> slots;
    for (int i = 0; i < initial; ++i) {
        auto bytes = tuple(static_cast<int16_t>(i + 1));
        OffsetNumber slot = 0;
        assert(page.insert(bytes.data(), bytes.size(), slot));
        slots.push_back(slot);
        rows.emplace(slot, std::move(bytes));
    }
    verifyRows(page, rows);
    std::vector<OffsetNumber> removed;
    for (int i = 0; i < initial; ++i) {
        const bool erase = deletion == 0 ? i == 0 :
                           deletion == 1 ? i == initial / 2 :
                           deletion == 2 ? i == initial - 1 :
                           deletion == 3 ? i % 3 == 0 : true;
        if (erase) {
            assert(page.remove(slots[i]));
            rows.erase(slots[i]);
            removed.push_back(slots[i]);
        }
    }
    verifyRows(page, rows);
    page.compact();
    verifyRows(page, rows);
    const size_t expectedFree = page.header()->pd_special -
        sizeof(PgPage::PageHeaderData) -
        page.numLinePointers() * sizeof(PgPage::ItemIdData) -
        rows.size() * tuple(0).size();
    assert(page.freeSpace() == expectedFree);
    for (auto slot : removed) {
        const char* bytes = nullptr;
        size_t length = 0;
        assert(!page.get(slot, bytes, length));
        assert(!page.restore(slot)); // VACUUM has reclaimed this tuple.
    }
    page.compact();
    verifyRows(page, rows);
    assert(page.freeSpace() == expectedFree);
    for (int i = 0; i < 4; ++i) {
        auto bytes = tuple(static_cast<int16_t>(1000 + i));
        if (!page.canFit(bytes.size())) break;
        OffsetNumber slot = 0;
        assert(page.insert(bytes.data(), bytes.size(), slot));
        assert(rows.emplace(slot, std::move(bytes)).second);
        verifyRows(page, rows);
    }
    std::cout << "[PAGE COMPACTION] initial=" << initial
              << " deletion=" << deletion << " surviving=" << rows.size()
              << " free=" << page.freeSpace() << '\n';
}

static void redirectIdentity() {
    alignas(8) std::array<char, PgPage::PAGE_SIZE> buffer{};
    PgPage page(buffer.data());
    page.init(41);
    page.setNextPage(73);
    auto oldValue = tuple(1);
    auto currentValue = tuple(2);
    OffsetNumber oldSlot = 0, newSlot = 0;
    assert(page.insert(oldValue.data(), oldValue.size(), oldSlot));
    assert(page.insert(currentValue.data(), currentValue.size(), newSlot));
    assert(page.redirect(oldSlot, newSlot));
    page.compact();
    const char* bytes = nullptr;
    size_t length = 0;
    assert(page.get(oldSlot, bytes, length));
    assert(length == currentValue.size());
    assert(std::memcmp(bytes, currentValue.data(), length) == 0);
    assert(page.isValid(41) && page.nextPage() == 73);
    std::cout << "[PAGE COMPACTION] HOT redirect preserved\n";
}

static void compareHeapBatch() {
    std::mt19937 rng(731);
    for (unsigned attempt = 0; attempt < 240; ++attempt) {
        std::array<char, PgPage::PAGE_SIZE> expected{}, actual{};
        PgPage single(expected.data()), batch(actual.data());
        single.init(41);
        for (unsigned i = 0; i < attempt % 30; ++i) {
            const auto bytes = tuple(i);
            OffsetNumber slot = 0;
            assert(single.insertHeapTuple(bytes.data(), bytes.size(), 41, slot));
        }
        for (OffsetNumber slot = 1; slot <= single.numLinePointers(); slot += 3)
            assert(single.remove(slot));
        if (attempt % 2) single.compact();
        actual = expected;

        std::vector<std::string> rows;
        for (unsigned i = 0; i < 120; ++i) {
            const auto bytes = tuple(i + 1000);
            rows.emplace_back(bytes.begin(), bytes.end());
            rows.back().append(rng() % (attempt % 2 ? 200 : 1100), 'q');
        }
        const size_t reserve = attempt % 4 * 1024;
        if (attempt % 5 == 0) rows[attempt % 13].resize(1);
        if (attempt % 11 == 0) rows[0].resize(PgPage::PAGE_SIZE);
        std::vector<OffsetNumber> slots(rows.size()), reference(rows.size());
        size_t count = 0;
        for (const auto& row : rows) {
            if (count && single.freeSpace() < reserve + row.size()) break;
            if (!single.insertHeapTuple(row.data(), row.size(), 41, reference[count])) break;
            ++count;
        }
        assert(batch.insertHeapTuples(rows.data(), rows.size(), 41, reserve, slots.data()) == count);
        assert(slots == reference && expected == actual && batch.isValid(41));
    }
}

int main() {
    compareHeapBatch();
    for (int initial : {258, 270, 272, 257, 1})
        for (int deletion = 0; deletion < 5; ++deletion)
            exercise(initial, deletion);
    redirectIdentity();
    std::cout << "[PAGE COMPACTION] all controls passed\n";
}
