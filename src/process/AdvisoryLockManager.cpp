#include "process/AdvisoryLockManager.h"

#include "commands/TableManage.h"
#include "common/DbError.h"
#include "utils/Session.h"
#include <algorithm>
#include <chrono>
#include <iterator>
#include <set>
#include <tuple>

namespace dbms {

bool AdvisoryLockKey::operator<(const AdvisoryLockKey& other) const {
    return std::tie(database, keySpace, first, second) <
        std::tie(other.database, other.keySpace, other.first, other.second);
}

static bool conflicts(AdvisoryLockMode requested, AdvisoryLockMode held) {
    return requested == AdvisoryLockMode::Exclusive || held == AdvisoryLockMode::Exclusive;
}

bool AdvisoryLockManager::compatibleLocked(
    const AdvisoryLockKey& key, uint64_t owner,
    AdvisoryLockMode mode) const {
    const auto found = holders_.find(key);
    if (found == holders_.end()) return true;
    for (const auto& holder : found->second) {
        if (holder.owner != owner && conflicts(mode, holder.mode)) return false;
    }
    return true;
}

bool AdvisoryLockManager::acquire(
    const AdvisoryLockKey& key, uint64_t owner,
    AdvisoryLockScope scope, AdvisoryLockMode mode, bool wait) {
    if (owner == 0 || scope == AdvisoryLockScope::Prepared) return false;
    std::unique_lock<std::mutex> lock(mutex_);
    if (!compatibleLocked(key, owner, mode)) {
        if (!wait) return false;
        // Two shared holders promoting the same key block one another.
        // Detect this before sleeping, even if lock_timeout is shorter than
        // deadlock_timeout. A non-holder queued for exclusive access alone
        // does not make an upgrade a deadlock.
        if (mode == AdvisoryLockMode::Exclusive && !waiters_.empty()) {
            const auto& held = holders_.at(key);
            const auto owns = [&](uint64_t id) {
                return std::any_of(held.begin(), held.end(), [&](const Holder& holder) {
                    return holder.owner == id;
                });
            };
            if (owns(owner)) {
                for (const auto& waiter : waiters_)
                    if (waiter.owner != owner && waiter.mode == AdvisoryLockMode::Exclusive &&
                        !(waiter.key < key) && !(key < waiter.key) && owns(waiter.owner))
                        throw DbError("40P01", "deadlock detected");
            }
        }
        using Clock = std::chrono::steady_clock;
        const auto* session = currentSession();
        const auto timeout = session ? session->timeouts.get(TimeoutParameter::Lock) : 0;
        const auto delay = session ? session->timeouts.get(TimeoutParameter::Deadlock) : 1000;
        const auto start = Clock::now();
        const auto deadline = timeout > 0 ? start + std::chrono::milliseconds(timeout)
                                          : Clock::time_point::max();
        auto checkAt = start + std::chrono::milliseconds(delay);
        const uint64_t waiterId = nextWaiterId_++;
        const auto now = std::chrono::system_clock::now();
        const uint64_t waitStartMillis = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                now.time_since_epoch()).count());
        waiters_.push_back(
            Waiter{waiterId, key, owner, scope, mode, waitStartMillis});
        const auto removeWaiter = [&] {
            waiters_.erase(std::remove_if(
                waiters_.begin(), waiters_.end(), [&](const Waiter& waiter) {
                    return waiter.id == waiterId;
                }), waiters_.end());
        };
        const auto inCycle = [&] {
            // Build edges from current holders while the wait queue is stable.
            // Only a path back to this waiter makes it a possible victim.
            std::map<uint64_t, const Waiter*> waiting;
            for (const auto& waiter : waiters_) waiting.emplace(waiter.owner, &waiter);
            std::vector<uint64_t> pending{owner};
            while (!pending.empty()) {
                const auto current = pending.back();
                pending.pop_back();
                const auto it = waiting.find(current);
                if (it == waiting.end()) continue;
                const Waiter& request = *it->second;
                waiting.erase(it);
                const auto blockers = holders_.find(request.key);
                if (blockers == holders_.end()) continue;
                for (const auto& held : blockers->second) {
                    if (held.owner == current || !conflicts(request.mode, held.mode)) continue;
                    if (held.owner == owner) return true;
                    if (waiting.count(held.owner)) pending.push_back(held.owner);
                }
            }
            return false;
        };
        try {
            // Cancellation sets a session flag without signalling changed_.
            // Only contended locks need to poll it. Unlock still wakes us immediately.
            do {
                const auto pollAt = Clock::now() + std::chrono::milliseconds(10);
                changed_.wait_until(lock, std::min({deadline, checkAt, pollAt}));
                checkForQueryInterrupt();
                const auto current = Clock::now();
                if (current >= deadline)
                    throw DbError("55P03", "canceling statement due to lock timeout");
                if (current >= checkAt) {
                    if (inCycle()) throw DbError("40P01", "deadlock detected");
                    // A new cycle needs a new waiter, which has its own timer.
                    checkAt = Clock::time_point::max();
                }
            } while (!compatibleLocked(key, owner, mode));
        } catch (...) {
            removeWaiter();
            throw;
        }
        removeWaiter();
    }
    uint64_t sequence = 0;
    if (scope == AdvisoryLockScope::Transaction) {
        auto& transaction = transactions_[owner];
        sequence = transaction.nextSequence++;
    }
    holders_[key].push_back(Holder{owner, scope, mode, sequence, {}});
    return true;
}

bool AdvisoryLockManager::unlockSession(
    const AdvisoryLockKey& key, uint64_t owner, AdvisoryLockMode mode) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto found = holders_.find(key);
    if (found == holders_.end()) return false;
    auto& holders = found->second;
    const auto holder = std::find_if(
        holders.rbegin(), holders.rend(), [&](const Holder& candidate) {
            return candidate.owner == owner &&
                candidate.scope == AdvisoryLockScope::Session &&
                candidate.mode == mode;
        });
    if (holder == holders.rend()) return false;
    holders.erase(std::next(holder).base());
    if (holders.empty()) holders_.erase(found);
    changed_.notify_all();
    return true;
}

size_t AdvisoryLockManager::removeLocked(
    uint64_t owner, bool session, bool transaction) {
    // Every transaction acquisition advances nextSequence. Ordinary statements
    // therefore need no walk over locks held by other sessions.
    if (transaction && !session) {
        const auto state = transactions_.find(owner);
        if (state == transactions_.end() || state->second.nextSequence == 1) return 0;
    }
    size_t removed = 0;
    for (auto& [key, holders] : holders_) {
        (void)key;
        const auto before = holders.size();
        holders.erase(std::remove_if(
            holders.begin(), holders.end(), [&](const Holder& holder) {
                if (holder.owner != owner) return false;
                return (session && holder.scope == AdvisoryLockScope::Session) ||
                    (transaction &&
                     holder.scope == AdvisoryLockScope::Transaction);
            }), holders.end());
        removed += before - holders.size();
    }
    return removed;
}

void AdvisoryLockManager::pruneEmptyLocked() {
    for (auto iterator = holders_.begin(); iterator != holders_.end();) {
        if (iterator->second.empty()) iterator = holders_.erase(iterator);
        else ++iterator;
    }
}

size_t AdvisoryLockManager::releaseSession(uint64_t owner) {
    std::lock_guard<std::mutex> lock(mutex_);
    const size_t removed = removeLocked(owner, true, false);
    if (removed != 0) {
        pruneEmptyLocked();
        changed_.notify_all();
    }
    return removed;
}

size_t AdvisoryLockManager::releaseTransaction(uint64_t owner) {
    std::lock_guard<std::mutex> lock(mutex_);
    const size_t removed = removeLocked(owner, false, true);
    transactions_.erase(owner);
    if (removed != 0) {
        pruneEmptyLocked();
        changed_.notify_all();
    }
    return removed;
}

size_t AdvisoryLockManager::releaseAll(uint64_t owner) {
    std::lock_guard<std::mutex> lock(mutex_);
    const size_t removed = removeLocked(owner, true, true);
    transactions_.erase(owner);
    if (removed != 0) {
        pruneEmptyLocked();
        changed_.notify_all();
    }
    return removed;
}

void AdvisoryLockManager::beginTransaction(uint64_t owner) {
    std::lock_guard<std::mutex> lock(mutex_);
    const size_t removed = removeLocked(owner, false, true);
    transactions_[owner] = TransactionState{};
    if (removed != 0) {
        pruneEmptyLocked();
        changed_.notify_all();
    }
}

void AdvisoryLockManager::savepoint(
    uint64_t owner, const std::string& name) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto& transaction = transactions_[owner];
    transaction.savepoints.push_back(
        Savepoint{name, transaction.nextSequence - 1});
}

void AdvisoryLockManager::releaseSavepoint(
    uint64_t owner, const std::string& name) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto found = transactions_.find(owner);
    if (found == transactions_.end()) return;
    auto& savepoints = found->second.savepoints;
    const auto savepoint = std::find_if(
        savepoints.rbegin(), savepoints.rend(),
        [&](const Savepoint& item) { return item.name == name; });
    if (savepoint == savepoints.rend()) return;
    savepoints.erase(std::next(savepoint).base(), savepoints.end());
}

void AdvisoryLockManager::rollbackToSavepoint(
    uint64_t owner, const std::string& name) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto found = transactions_.find(owner);
    if (found == transactions_.end()) return;
    auto& transaction = found->second;
    const auto savepoint = std::find_if(
        transaction.savepoints.rbegin(), transaction.savepoints.rend(),
        [&](const Savepoint& item) { return item.name == name; });
    if (savepoint == transaction.savepoints.rend()) return;
    const uint64_t sequence = savepoint->sequence;
    size_t removed = 0;
    for (auto& [key, holders] : holders_) {
        (void)key;
        const auto before = holders.size();
        holders.erase(std::remove_if(
            holders.begin(), holders.end(), [&](const Holder& holder) {
                return holder.owner == owner &&
                    holder.scope == AdvisoryLockScope::Transaction &&
                    holder.sequence > sequence;
            }), holders.end());
        removed += before - holders.size();
    }
    transaction.savepoints.erase(
        savepoint.base(), transaction.savepoints.end());
    if (removed != 0) {
        pruneEmptyLocked();
        changed_.notify_all();
    }
}

bool AdvisoryLockManager::prepareTransaction(
    uint64_t owner, const std::string& gid) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (preparedOwners_.count(gid) != 0 || nextPreparedOwner_ == 0)
        return false;
    const uint64_t preparedOwner = nextPreparedOwner_--;
    preparedOwners_[gid] = preparedOwner;
    for (auto& [key, holders] : holders_) {
        (void)key;
        for (auto& holder : holders) {
            if (holder.owner != owner ||
                holder.scope != AdvisoryLockScope::Transaction) continue;
            holder.owner = preparedOwner;
            holder.scope = AdvisoryLockScope::Prepared;
            holder.preparedGid = gid;
        }
    }
    transactions_.erase(owner);
    return true;
}

void AdvisoryLockManager::finishPrepared(const std::string& gid) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto owner = preparedOwners_.find(gid);
    if (owner == preparedOwners_.end()) return;
    size_t removed = 0;
    for (auto& [key, holders] : holders_) {
        (void)key;
        const auto before = holders.size();
        holders.erase(std::remove_if(
            holders.begin(), holders.end(), [&](const Holder& holder) {
                return holder.scope == AdvisoryLockScope::Prepared &&
                    holder.preparedGid == gid;
            }), holders.end());
        removed += before - holders.size();
    }
    preparedOwners_.erase(owner);
    if (removed != 0) {
        pruneEmptyLocked();
        changed_.notify_all();
    }
}

std::vector<AdvisoryLockSnapshot> AdvisoryLockManager::snapshot() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<AdvisoryLockSnapshot> result;
    std::set<std::tuple<std::string, AdvisoryKeySpace, int64_t, int64_t,
                        uint64_t, AdvisoryLockScope, AdvisoryLockMode>> seen;
    for (const auto& [key, holders] : holders_) {
        for (const auto& holder : holders) {
            const auto identity = std::make_tuple(
                key.database, key.keySpace, key.first, key.second,
                holder.owner, holder.scope, holder.mode);
            if (!seen.insert(identity).second) continue;
            result.push_back(AdvisoryLockSnapshot{
                key, holder.owner, holder.scope, holder.mode, true, 0});
        }
    }
    for (const auto& waiter : waiters_) {
        result.push_back(AdvisoryLockSnapshot{
            waiter.key, waiter.owner, waiter.scope, waiter.mode, false,
            waiter.waitStartMillis});
    }
    return result;
}

AdvisoryLockManager& advisoryLockManager() {
    static AdvisoryLockManager manager;
    return manager;
}

}  // namespace dbms
