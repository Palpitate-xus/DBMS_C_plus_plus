// Recovery integrity test: valid WAL records with invalid images fail closed.

#include <fstream>
#include "TableManage.h"
#include "Config.h"
#include "WAL.h"
#include "PgPage.h"
#include "storage/HeapWalIdentity.h"
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <vector>

dbms::Config g_config;

using namespace dbms;

static uint64_t setupDatabase(const std::string& dbname) {
    StorageEngine engine;
    assert(engine.createDatabase(dbname) == DBStatus::OK);
    TableSchema table;
    table.tablename = "t";
    table.formatVersion = 2;
    table.append(makeIntColumn("id", false, 0, true));
    assert(engine.createTable(dbname, table) == DBStatus::OK);
    return engine.getTableSchema(dbname, "t").physicalRelationId;
}

static std::vector<char> indexPayload(const std::string& path,
                                      const std::vector<char>& image) {
    const uint32_t pathLen = static_cast<uint32_t>(path.size());
    const uint64_t imageLen = static_cast<uint64_t>(image.size());
    std::vector<char> payload;
    payload.insert(payload.end(), reinterpret_cast<const char*>(&pathLen),
                   reinterpret_cast<const char*>(&pathLen) + sizeof(pathLen));
    payload.insert(payload.end(), path.begin(), path.end());
    payload.insert(payload.end(), reinterpret_cast<const char*>(&imageLen),
                   reinterpret_cast<const char*>(&imageLen) + sizeof(imageLen));
    payload.insert(payload.end(), image.begin(), image.end());
    return payload;
}

static void appendIndexRecord(const std::string& dbname,
                              const std::vector<char>& payload) {
    WALManager wal(std::filesystem::path(dbname) / "pg_wal");
    assert(wal.ensureOpen());
    const Lsn lsn = wal.XLogInsert(RM_INDEX_ID, XLOG_INDEX_FILE_AFTER, 0, payload);
    assert(lsn != INVALID_LSN);
    assert(wal.XLogFlush(lsn));
}

static void appendHeapImageRecord(const std::string& dbname,
                                  const std::vector<char>& image,
                                  uint32_t blockNum = 1) {
    WALManager wal(std::filesystem::path(dbname) / "pg_wal");
    assert(wal.ensureOpen());
    const std::string tableName = "t";
    const uint32_t nameLen = static_cast<uint32_t>(tableName.size());
    const uint32_t forkNum = 0;
    const uint16_t slotId = 0;
    const uint32_t imageLen = static_cast<uint32_t>(image.size());
    std::vector<char> payload;
    payload.insert(payload.end(), reinterpret_cast<const char*>(&nameLen),
                   reinterpret_cast<const char*>(&nameLen) + sizeof(nameLen));
    payload.insert(payload.end(), tableName.begin(), tableName.end());
    payload.insert(payload.end(), reinterpret_cast<const char*>(&blockNum),
                   reinterpret_cast<const char*>(&blockNum) + sizeof(blockNum));
    payload.insert(payload.end(), reinterpret_cast<const char*>(&forkNum),
                   reinterpret_cast<const char*>(&forkNum) + sizeof(forkNum));
    payload.insert(payload.end(), reinterpret_cast<const char*>(&slotId),
                   reinterpret_cast<const char*>(&slotId) + sizeof(slotId));
    payload.insert(payload.end(), reinterpret_cast<const char*>(&imageLen),
                   reinterpret_cast<const char*>(&imageLen) + sizeof(imageLen));
    payload.insert(payload.end(), image.begin(), image.end());
    const Lsn lsn = wal.XLogInsert(RM_HEAP_ID, XLOG_HEAP_PAGE_AFTER, 0, payload);
    assert(lsn != INVALID_LSN);
    assert(wal.XLogFlush(lsn));
}

static void appendXactRecord(const std::string& dbname, uint8_t info,
                             uint64_t headerXid, uint64_t payloadXid,
                             bool trailingByte = false) {
    WALManager wal(std::filesystem::path(dbname) / "pg_wal");
    assert(wal.ensureOpen());
    std::vector<char> payload(
        reinterpret_cast<const char*>(&payloadXid),
        reinterpret_cast<const char*>(&payloadXid) + sizeof(payloadXid));
    if (trailingByte) payload.push_back('!');
    const Lsn lsn = wal.XLogInsert(RM_XACT_ID, info, headerXid, payload);
    assert(lsn != INVALID_LSN);
    assert(wal.XLogFlush(lsn));
}

static void expectRecoveryFailure() {
    bool failedClosed = false;
    try {
        StorageEngine recovered;
    } catch (const std::runtime_error&) {
        failedClosed = true;
    }
    assert(failedClosed);
}

static void test_malformed_compact_image(const std::string& dbname, bool pglz) {
    const uint64_t relation = setupDatabase(dbname);
    assert(relation != 0);
    std::array<char, PgPage::PAGE_SIZE> bytes;
    PgPage page(bytes.data());
    page.init(1);
    if (pglz) {
        OffsetNumber slot = 0;
        const std::string row(1200, 'x');
        assert(page.insert(row.data(), row.size(), slot));
    }
    namespace codec = dbms::heap_wal_identity;
    std::vector<char> payload;
    codec::append(payload, uint32_t{1});
    payload.push_back('t');
    codec::append(payload, uint32_t{1}); // block
    codec::append(payload, uint32_t{0}); // fork
    codec::append(payload, uint16_t{0}); // slot
    const size_t offset = payload.size();
    codec::appendPageBytes(payload, bytes.data(), bytes.size(), pglz);
    codec::appendImage(payload, relation);
    assert(payload.size() < 128);
    // The outer record gets a valid CRC. Corrupt only the inner encoding.
    if (pglz) {
        uint32_t marker = 0;
        std::memcpy(&marker, payload.data() + offset, sizeof(marker));
        assert(marker == codec::kPageWithPglz);
        // A back-reference before the first literal cannot be resolved.
        payload[offset + sizeof(marker) + 3 * sizeof(uint16_t)] |= 1;
    } else {
        payload[offset + sizeof(uint32_t)] ^= 1;
    }
    const auto heap = std::filesystem::path(dbname) / "t.dt";
    const auto originalSize = std::filesystem::file_size(heap);
    {
        WALManager wal(std::filesystem::path(dbname) / "pg_wal");
        assert(wal.ensureOpen());
        const auto lsn = wal.XLogInsert(RM_HEAP_ID, XLOG_HEAP_PAGE_AFTER, 0, payload);
        assert(lsn != INVALID_LSN && wal.XLogFlush(lsn));
        assert(wal.ReadRecord(lsn));
    }
    expectRecoveryFailure();
    assert(std::filesystem::file_size(heap) == originalSize);
    std::filesystem::remove_all(dbname);
    std::cout << "[RECOVERY INTEGRITY] malformed compact page rejected OK\n";
}

static void test_wal_record_chain_and_corrupt_length() {
    const std::filesystem::path walDir = "recovery_integrity_wal";
    std::filesystem::remove_all(walDir);
    {
        WALManager wal(walDir);
        assert(wal.ensureOpen());
        const Lsn first = wal.XLogInsert(RM_CHECKPOINT_ID, XLOG_CHECKPOINT_ONLINE, 0, {});
        const Lsn second = wal.XLogInsert(RM_CHECKPOINT_ID, XLOG_CHECKPOINT_ONLINE, 0, {'x'});
        assert(first == 0);
        assert(second > first);
        assert(wal.XLogFlush(second));
    }
    const auto segment = walDir / "000000010000000000000000";
    {
        std::fstream file(segment, std::ios::in | std::ios::out | std::ios::binary);
        assert(file);
        file.seekp(static_cast<std::streamoff>(sizeof(uint64_t)));
        const uint32_t corruptLength = 0xFFFFFFFFu;
        file.write(reinterpret_cast<const char*>(&corruptLength), sizeof(corruptLength));
        assert(file);
    }
    WALManager corrupted(walDir);
    assert(!corrupted.ensureOpen());
    std::filesystem::remove_all(walDir);

    {
        WALManager walWithBadPrev(walDir);
        assert(walWithBadPrev.ensureOpen());
        const Lsn first = walWithBadPrev.XLogInsert(
            RM_CHECKPOINT_ID, XLOG_CHECKPOINT_ONLINE, 0, {});
        assert(first == 0);
        assert(walWithBadPrev.XLogInsert(
            RM_CHECKPOINT_ID, XLOG_CHECKPOINT_ONLINE, 0, {'x'}) != INVALID_LSN);
        assert(walWithBadPrev.XLogFlush(walWithBadPrev.currentWriteLsn()));
    }
    {
        std::fstream file(segment, std::ios::in | std::ios::out | std::ios::binary);
        assert(file);
        const uint64_t badPrevious = 0x1000;
        file.seekp(static_cast<std::streamoff>(32 + offsetof(XLogRecHeader, xl_prev)));
        file.write(reinterpret_cast<const char*>(&badPrevious), sizeof(badPrevious));
        assert(file);
    }
    WALManager badChain(walDir);
    assert(!badChain.ensureOpen());
    std::filesystem::remove_all(walDir);
}

static void test_heap_image_boundaries() {
    alignas(8) char validPage[PgPage::PAGE_SIZE] = {};
    PgPage page(validPage);
    page.init(1);

    const std::filesystem::path walDir = "recovery_integrity_heap_wal";
    std::filesystem::remove_all(walDir);
    WALManager wal(walDir);
    assert(wal.ensureOpen());

    auto payload = std::vector<char>{};
    const uint32_t nameLen = 1;
    const uint32_t blockNum = 1;
    const uint32_t forkNum = 0;
    const uint16_t slotId = 0;
    const uint32_t pageLen = PgPage::PAGE_SIZE;
    payload.insert(payload.end(), reinterpret_cast<const char*>(&nameLen),
                   reinterpret_cast<const char*>(&nameLen) + sizeof(nameLen));
    payload.push_back('t');
    payload.insert(payload.end(), reinterpret_cast<const char*>(&blockNum),
                   reinterpret_cast<const char*>(&blockNum) + sizeof(blockNum));
    payload.insert(payload.end(), reinterpret_cast<const char*>(&forkNum),
                   reinterpret_cast<const char*>(&forkNum) + sizeof(forkNum));
    payload.insert(payload.end(), reinterpret_cast<const char*>(&slotId),
                   reinterpret_cast<const char*>(&slotId) + sizeof(slotId));
    payload.insert(payload.end(), reinterpret_cast<const char*>(&pageLen),
                   reinterpret_cast<const char*>(&pageLen) + sizeof(pageLen));
    payload.insert(payload.end(), validPage, validPage + sizeof(validPage));
    const Lsn validLsn = wal.XLogInsert(RM_HEAP_ID, XLOG_HEAP_PAGE_AFTER, 0, payload);
    assert(validLsn != INVALID_LSN);

    payload.back() ^= 0x01; // CRC remains valid, page checksum does not.
    assert(wal.XLogInsert(RM_HEAP_ID, XLOG_HEAP_PAGE_AFTER, 0, payload) != INVALID_LSN);

    std::filesystem::remove_all(walDir);
}

int main() {
    const std::string malformedDb = "recovery_integrity_malformed_db";
    const std::string unsafeDb = "recovery_integrity_unsafe_db";
    const std::string malformedHeapDb = "recovery_integrity_malformed_heap_db";
    const std::string mismatchedXactDb =
        "recovery_integrity_mismatched_xact_db";
    const std::string malformedXactDb =
        "recovery_integrity_malformed_xact_db";
    std::filesystem::remove_all(malformedDb);
    std::filesystem::remove_all(unsafeDb);
    std::filesystem::remove_all(malformedHeapDb);
    std::filesystem::remove_all(mismatchedXactDb);
    std::filesystem::remove_all(malformedXactDb);
    std::filesystem::remove_all(".txnid");

    test_wal_record_chain_and_corrupt_length();
    std::cout << "[RECOVERY INTEGRITY] WAL length/chain corruption fails closed OK\n";
    test_heap_image_boundaries();
    std::cout << "[RECOVERY INTEGRITY] heap image checksum boundary encoded OK\n";
    test_malformed_compact_image(malformedHeapDb, false);
    test_malformed_compact_image(malformedHeapDb, true);

    setupDatabase(mismatchedXactDb);
    appendXactRecord(
        mismatchedXactDb, XLOG_XACT_COMMIT, 41, 42);
    expectRecoveryFailure();
    std::cout << "[RECOVERY INTEGRITY] transaction header/payload xid mismatch fails closed OK\n";
    std::filesystem::remove_all(mismatchedXactDb);

    setupDatabase(malformedXactDb);
    appendXactRecord(
        malformedXactDb, XLOG_XACT_ABORT, 43, 43, true);
    expectRecoveryFailure();
    std::cout << "[RECOVERY INTEGRITY] transaction payload suffix fails closed OK\n";
    std::filesystem::remove_all(malformedXactDb);

    setupDatabase(malformedHeapDb);
    std::vector<char> invalidPage(PgPage::PAGE_SIZE, 0);
    PgPage heapPage(invalidPage.data());
    heapPage.init(1);
    invalidPage[sizeof(PgPage::PageHeaderData) + 1] ^= 0x01;
    appendHeapImageRecord(malformedHeapDb, invalidPage);
    expectRecoveryFailure();
    std::cout << "[RECOVERY INTEGRITY] malformed heap image fails closed OK\n";
    std::filesystem::remove_all(malformedHeapDb);

    setupDatabase(malformedHeapDb);
    PgPage validHeapPage(invalidPage.data());
    validHeapPage.init(1);
    appendHeapImageRecord(malformedHeapDb, invalidPage, 2);
    expectRecoveryFailure();
    std::cout << "[RECOVERY INTEGRITY] non-contiguous heap page ID fails closed OK\n";
    std::filesystem::remove_all(malformedHeapDb);

    setupDatabase(malformedDb);
    appendIndexRecord(malformedDb, std::vector<char>{0x01, 0x02});
    expectRecoveryFailure();
    std::cout << "[RECOVERY INTEGRITY] malformed image fails closed OK\n";
    std::filesystem::remove_all(malformedDb);

    setupDatabase(unsafeDb);
    const auto outsidePath = std::filesystem::current_path().parent_path() /
                             "recovery_integrity_escape.idx";
    std::filesystem::remove(outsidePath);
    const auto payload = indexPayload(outsidePath.string(), {});
    appendIndexRecord(unsafeDb, payload);
    expectRecoveryFailure();
    assert(!std::filesystem::exists(outsidePath));
    std::cout << "[RECOVERY INTEGRITY] unsafe index path rejected OK\n";

    std::filesystem::remove_all(malformedDb);
    std::filesystem::remove_all(unsafeDb);
    std::filesystem::remove_all(malformedHeapDb);
    std::filesystem::remove_all(mismatchedXactDb);
    std::filesystem::remove_all(malformedXactDb);
    std::filesystem::remove_all(".txnid");
    std::cout << "[RECOVERY INTEGRITY] all passed\n";
    return 0;
}
