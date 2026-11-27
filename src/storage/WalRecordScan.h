#pragma once

#include "storage/WAL.h"
#include <sys/stat.h>

namespace dbms {

// Read at lsn, advancing it to the next record if it points at zero padding
// written by SWITCH WAL. An empty result on success means end of stream.
// A malformed record, nonzero padding or missing segment is an error.
bool readWalRecord(const WALManager& wal, Lsn& lsn,
                   std::optional<XLogRecord>& record);

// A startup recovery pass over one fixed WAL generation. Finish the pass
// before accepting its results, even if the last read succeeded.
class WalRecoveryReader {
public:
    explicit WalRecoveryReader(const WALManager& wal);
    ~WalRecoveryReader();
    WalRecoveryReader(const WalRecoveryReader&) = delete;
    WalRecoveryReader& operator=(const WalRecoveryReader&) = delete;

    std::optional<XLogRecord> read(Lsn lsn);
    bool next(Lsn& lsn, std::optional<XLogRecord>& record);
    bool finish();
    bool finalSegmentGrew() const { return finalSegmentGrew_; }

private:
    bool readBytes(Lsn offset, char* bytes, size_t count);
    bool openSegment(uint32_t segment);
    bool closeSegment();

    const WALManager& wal_;
    const Lsn end_;
    const uint32_t timeline_;
    bool valid_;
    bool finalSegmentGrew_ = false;
    int fd_ = -1;
    uint32_t segment_ = 0;
    std::filesystem::path path_;
    struct stat opened_ {};
};

enum class SnapshotWalCoverage { Retained, Archived, Unverified };

// Verify that the saved WAL is a prefix of this timeline. If part of the
// interval after the snapshot was recycled, return its transaction records
// newest first. The caller must make a terminal decision before using it.
SnapshotWalCoverage readSnapshotTransactionWal(
    const WALManager& wal, const std::filesystem::path& snapshotWal,
    const std::filesystem::path& archive, uint64_t xid,
    std::vector<XLogRecord>& records);

// Merge the selected timeline into a private restore directory. Keep the
// longest copy of an overlapping segment only if their common bytes agree.
bool stagePitrArchive(const std::filesystem::path& walDir,
                      const std::filesystem::path& archive,
                      const std::function<bool(uint64_t)>& progress);

}  // namespace dbms
