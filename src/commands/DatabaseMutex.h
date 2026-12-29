#pragma once

#include <mutex>
#include <shared_mutex>

namespace dbms {

// One instance per canonical database name. Transactions, writeback and
// physical scans share the data lock. Catalog lookups use a separate read
// lock so a checkpoint can exclude all transactions without masquerading as
// a DDL writer. DROP, RESTORE, DDL and all other writers exclude both.
class DatabaseMutex {
public:
    void lock_shared() { data_.lock_shared(); }
    bool try_lock_shared() { return data_.try_lock_shared(); }
    void unlock_shared() { data_.unlock_shared(); }

    void lock() {
        std::unique_lock<std::shared_mutex> data(data_);
        catalog_.lock();
        data.release();
    }
    bool try_lock() {
        std::unique_lock<std::shared_mutex> data(data_, std::try_to_lock);
        if (!data || !catalog_.try_lock()) return false;
        data.release();
        return true;
    }
    void unlock() {
        if (!checkpoint_) catalog_.unlock();
        checkpoint_ = false;
        data_.unlock();
    }

    std::unique_lock<DatabaseMutex> tryCheckpoint() {
        if (!data_.try_lock()) return {};
        checkpoint_ = true;
        return std::unique_lock<DatabaseMutex>(*this, std::adopt_lock);
    }

    std::shared_lock<std::shared_mutex> tryReadCatalog() {
        return std::shared_lock<std::shared_mutex>(catalog_, std::try_to_lock);
    }

private:
    std::shared_mutex data_;
    std::shared_mutex catalog_;
    bool checkpoint_ = false; // Only the exclusive data owner reads or writes this.
};

} // namespace dbms
