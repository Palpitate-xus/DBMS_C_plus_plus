#pragma once

#include "commands/TableManage.h"
#include "storage/WAL.h"

#include <cassert>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>

class WalTailFailure {
public:
    WalTailFailure(dbms::StorageEngine& engine, const std::string& database)
        : engine_(engine) {
        const auto* wal = engine_.getWAL(database);
        assert(wal != nullptr);
        const auto end = wal->currentWriteLsn();
        assert(end > 0 && end % dbms::WALManager::kSegmentSize != 0);
        const auto segment = end / dbms::WALManager::kSegmentSize;
        segmentStart_ = segment * dbms::WALManager::kSegmentSize;
        path_ = wal->segmentPath(static_cast<uint32_t>(segment));
    }

    void inject() {
        assert(!injected_);
        original_ = readImage();
        std::ofstream output(path_, std::ios::binary | std::ios::app);
        assert(output);
        output.put(kExtraByte);
        output.close();
        assert(output);
        injected_ = true;
    }

    void verifyFailureAndFinishRollback() {
        using dbms::DBStatus;
        assert(injected_);
        const auto damaged = original_ + kExtraByte;
        // Never let an automatic or retried ABORT record follow a malformed
        // tail. The caller can finish rollback after this fixture removes
        // exactly the byte it injected.
        assert(readImage() == damaged);
        assert(engine_.inTransaction());
        const auto xid = engine_.currentTxnId();
        assert(xid != 0);
        assert(engine_.commitTransaction() == DBStatus::IO_ERROR);
        assert(engine_.rollbackTransaction() == DBStatus::IO_ERROR);
        assert(readImage() == damaged && engine_.inTransaction());
        std::filesystem::resize_file(path_, original_.size());
        injected_ = false;
        assert(engine_.rollbackTransaction() == DBStatus::OK);
        assert(!engine_.inTransaction());
        const auto repaired = readImage();
        assert(repaired.size() > original_.size() &&
               repaired.compare(0, original_.size(), original_) == 0);
        dbms::WALManager reader(path_.parent_path());
        assert(reader.ensureOpen(false));
        unsigned aborts = 0;
        for (auto offset = segmentStart_ + original_.size();
             offset < reader.currentWriteLsn();) {
            const auto record = reader.ReadRecord(offset);
            assert(record && record->header.xl_tot_len > 0);
            offset += record->header.xl_tot_len;
            if (record->rmid() == dbms::RM_XACT_ID && record->info() == dbms::XLOG_XACT_ABORT &&
                record->header.xl_xid == xid) ++aborts;
        }
        assert(aborts == 1);
    }

private:
    std::string readImage() const {
        std::ifstream input(path_, std::ios::binary);
        assert(input);
        return {std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
    }

    static constexpr char kExtraByte = 'Z';
    dbms::StorageEngine& engine_;
    std::filesystem::path path_;
    dbms::Lsn segmentStart_ = 0;
    std::string original_;
    bool injected_ = false;
};
