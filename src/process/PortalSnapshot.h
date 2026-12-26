#pragma once

#include "commands/TableManage.h"
#include "process/SqlExecutionDepth.h"

#include <cstdint>
#include <set>
#include <utility>

namespace dbms {

// Bind fixes the visibility horizon for a SELECT, but its first Execute may
// follow other commands. Do not retain CLOG pointers or copy the combo CID
// map: subsequent writes can add pairs needed to decode the older tuples.
struct PortalSnapshot {
    uint64_t owner;
    uint64_t xmin;
    uint64_t xmax;
    uint32_t command;
    std::set<uint64_t> active;
    std::set<uint64_t> subtransactions;

    static PortalSnapshot capture(StorageEngine& engine) {
        const auto isolation = engine.getIsolationLevel();
        if (isolation == IsolationLevel::READ_COMMITTED ||
            isolation == IsolationLevel::READ_UNCOMMITTED)
            engine.refreshReadView();
        const auto& view = *engine.getCurrentReadView();
        return {view.creatorTxnId, view.upLimitId, view.lowLimitId,
                engine.currentCommandId(), view.activeTxnIds, view.subTxnIds};
    }

    void exchange(StorageEngine::ReadView& view) noexcept {
        std::swap(xmin, view.upLimitId);
        std::swap(xmax, view.lowLimitId);
        std::swap(command, view.currentCommandId);
        active.swap(view.activeTxnIds);
        subtransactions.swap(view.subTxnIds);
    }
};

// The thread only borrows the portal's snapshot for one top-level SELECT.
// Its normal and exceptional paths both finish the command. Nested commands
// and transaction cleanup must never consume or reapply this snapshot.
class PortalSnapshotScope {
public:
    explicit PortalSnapshotScope(PortalSnapshot& snapshot)
        : saved_(snapshot), depth_(executeDepth + 1), previous_(current_) {
        current_ = this;
    }
    ~PortalSnapshotScope() { current_ = previous_; }
    PortalSnapshotScope(const PortalSnapshotScope&) = delete;
    PortalSnapshotScope& operator=(const PortalSnapshotScope&) = delete;

    static bool begin(StorageEngine::ReadView& view) noexcept {
        if (!matches(view) || current_->used_) return false;
        current_->saved_.exchange(view);
        current_->used_ = current_->installed_ = true;
        return true;
    }
    static void finish(StorageEngine::ReadView& view) noexcept {
        if (!matches(view) || !current_->installed_) return;
        current_->saved_.exchange(view);
        current_->installed_ = false;
    }

private:
    static bool matches(const StorageEngine::ReadView& view) noexcept {
        return current_ && current_->depth_ == executeDepth &&
               current_->saved_.owner == view.creatorTxnId;
    }
    PortalSnapshot& saved_;
    unsigned depth_;
    PortalSnapshotScope* previous_;
    bool used_ = false;
    bool installed_ = false;
    inline static thread_local PortalSnapshotScope* current_ = nullptr;
};

} // namespace dbms
