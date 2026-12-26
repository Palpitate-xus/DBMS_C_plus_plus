// test_sources: src/transaction/LockManager.cpp
// Long resource identities must remain usable without truncating lock names.
#include "transaction/LockManager.h"
#include <algorithm>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <sys/wait.h>
#include <unistd.h>

namespace fs = std::filesystem;
using Manager = dbms::LockManager;

static bool process(const std::function<bool()>& body) {
    const pid_t child = fork();
    if (child == 0) { const bool ok = body(); _exit(ok ? 0 : 1); }
    int status = 0;
    return child > 0 && waitpid(child,&status,0) == child &&
        WIFEXITED(status) && WEXITSTATUS(status) == 0;
}

int main() {
    std::string pattern = (fs::temp_directory_path()/"dbms-long-resource-lock-XXXXXX").string();
    char* created = mkdtemp(pattern.data());
    if (!created) return 2;
    const fs::path root(created);
    const std::string first = (root/"a").string(), second = (root/"b").string();
    fs::create_directory(first); fs::create_directory(second);
    size_t controls = 0, failures = 0;
    auto check = [&](const std::string& label, bool valid) {
        ++controls; if (!valid) { ++failures; std::cerr << "FAIL " << label << '\n'; }
    };
    {
        // Opening a lock must not recreate a dropped database or replace
        // a non-directory entry. Retrying after repair must succeed.
        const auto database = root / "cold";
        const auto locks = database / ".lockmgr";
        Manager manager;
        manager.setResourceNamespace(database.string());
        manager.setLockTimeout(20);
        auto exercise = [&](bool expected) {
            check("table lock open", manager.lockExclusive("t") == expected);
            check("row lock open", manager.rowLockExclusiveNoWait("t", 5) == expected);
            check("page lock open", manager.pageLockShared(database.string(), "t", 1) == expected);
            check("gap lock open", manager.lockGap("t", "a", "z") == expected);
            manager.unlockAll();
        };
        exercise(false);
        check("missing database stays absent", !fs::exists(database));
        fs::create_directory(database);
        std::ofstream(locks) << "keep";
        exercise(false);
        check("obstructing file unchanged", fs::is_regular_file(locks) && fs::file_size(locks) == 4);
        fs::remove(locks);
        exercise(true);
        check("first lock creates directory", fs::is_directory(locks));
        exercise(true);
    }
    {
        Manager manager; manager.setResourceNamespace(first); manager.setLockTimeout(20);
        for (const size_t length : {3,119,120,121,122,123,124,125,126,127,128,255,1024}) {
            const std::string name(length,'x');
            for (const auto mode : {Manager::LockMode::Shared,Manager::LockMode::Exclusive,
                    Manager::LockMode::IntentShared,Manager::LockMode::IntentExclusive,Manager::LockMode::Metadata}) {
                bool acquired = false;
                switch (mode) {
                    case Manager::LockMode::Shared: acquired=manager.lockShared(name);break;
                    case Manager::LockMode::Exclusive: acquired=manager.lockExclusive(name);break;
                    case Manager::LockMode::IntentShared: acquired=manager.lockIntentShared(name);break;
                    case Manager::LockMode::IntentExclusive: acquired=manager.lockIntentExclusive(name);break;
                    case Manager::LockMode::Metadata: acquired=manager.lockMetadata(name);break;
                }
                check("table "+std::to_string(length)+" mode "+std::to_string(int(mode)),acquired);
                if (acquired) manager.unlock(name);
            }
            check("row shared "+std::to_string(length),manager.rowLockSharedNoWait(name,INT64_MAX));
            manager.rowUnlock(name,INT64_MAX);
            check("row exclusive "+std::to_string(length),manager.rowLockExclusiveNoWait(name,INT64_MAX));
            manager.rowUnlock(name,INT64_MAX);
            check("page shared "+std::to_string(length),manager.pageLockShared(first,name,UINT32_MAX));
            manager.pageUnlock(first,name,UINT32_MAX);
            check("page exclusive "+std::to_string(length),manager.pageLockExclusive(first,name,UINT32_MAX));
            manager.pageUnlock(first,name,UINT32_MAX);
            check("gap "+std::to_string(length),manager.lockGap(name,"a","z"));
            manager.unlockGaps(name);
        }
        const std::string target(128,'q'), neighbor=std::string(127,'q')+"r";
        auto competitor = [&](const std::string& database,const std::string& name,bool expected) {
            return process([&] { Manager other;other.setResourceNamespace(database);other.setLockTimeout(20);
                const bool acquired=other.lockExclusive(name);if(acquired)other.unlock(name);return acquired==expected; });
        };
        check("hold long resource",manager.lockExclusive(target));
        check("same resource blocks another process",competitor(first,target,false));
        check("different suffix remains independent",competitor(first,neighbor,true));
        check("same resource in another database remains independent",competitor(second,target,true));
        manager.unlock(target);
        check("release permits another process",competitor(first,target,true));
        // Short names retain their historical byte-for-byte pathname, so old
        // and new backends still meet at the same existing advisory token.
        check("short acquisition",manager.lockShared("abc"));manager.unlock("abc");
        check("legacy short filename",fs::is_regular_file(fs::path(first)/".lockmgr/table-616263.lock"));
        // Encoding remains injective for the old short-name path spellings.
        for (const auto& name : std::vector<std::string>{"a/b","a_b","a\\b","quo\"ted",std::string("a\xffz",3)})
            check("distinct encoded resource",manager.lockExclusive(name));
        manager.unlockAll();
        check("all lock filenames bounded",std::all_of(fs::directory_iterator(fs::path(first)/".lockmgr"),
            fs::directory_iterator(),[](const auto& e){return e.path().filename().string().size()<=255;}));
        // Prepared ownership serializes full logical names, not file locators.
        check("prepare acquisition",manager.lockExclusive(target));
        std::vector<Manager::PreparedLockInfo> records;
        check("prepared record retains full identity",manager.getPreparedLockInfos(records) && records.size()==1 &&
            records[0].table==target && records[0].dbname==first);
        check("suspend prepared lock",manager.suspendCurrentLocksForPrepared(223));
        check("prepared lock blocks another process",competitor(first,target,false));
        manager.releasePreparedLocks(223);
        check("restore prepared lock",manager.restorePreparedLocks(224,first,records));
        check("restored prepared lock blocks another process",competitor(first,target,false));
        manager.releasePreparedLocks(224);
        check("prepared release permits another process",competitor(first,target,true));

        const std::string reference = std::string(1, '\0') + "id:42";
        const int64_t key = -(int64_t{1} << 61) - 7;
        const int64_t neighborKey = key + 1;
        const auto keyAvailable = [&](int64_t slot, bool exclusive, bool expected) {
            return process([&] {
                Manager other;
                other.setResourceNamespace(first);
                const bool acquired = exclusive ? other.rowLockExclusiveNoWait(reference, slot)
                                                : other.rowLockSharedNoWait(reference, slot);
                return acquired == expected;
            });
        };
        check("shared foreign-key lock", manager.rowLockSharedNoWait(reference, key));
        check("another reader can check the same key", keyAvailable(key, false, true));
        check("a writer conflicts on the same key", keyAvailable(key, true, false));
        check("a writer can change a different key", keyAvailable(neighborKey, true, true));

        const auto beforeUpgrade = manager.captureCheckpoint();
        check("upgrade foreign-key lock", manager.rowLockExclusiveNoWait(reference, key));
        check("upgrade blocks another reader", keyAvailable(key, false, false));
        manager.rollbackToCheckpoint(beforeUpgrade);
        check("savepoint restores shared foreign-key lock", keyAvailable(key, false, true));
        check("savepoint retains conflict with writer", keyAvailable(key, true, false));

        records.clear();
        check("prepared record captures foreign-key resource and byte",
            manager.getPreparedLockInfos(records) && records.size() == 1 &&
            records.front().table == reference && records.front().rid == key);
        check("suspend prepared foreign-key lock", manager.suspendCurrentLocksForPrepared(225));
        check("prepared key holds its range", keyAvailable(key, true, false));
        manager.releasePreparedLocks(225);
        check("restore prepared foreign-key lock", manager.restorePreparedLocks(226, first, records));
        check("restored lock protects the original key", keyAvailable(key, true, false));
        check("restored lock leaves a different key free", keyAvailable(neighborKey, true, true));
        manager.releasePreparedLocks(226);
        check("release prepared foreign-key lock", keyAvailable(key, true, true));
        const auto keyFiles = std::count_if(fs::directory_iterator(fs::path(first) / ".lockmgr"),
            fs::directory_iterator(), [](const auto& e) {
                return e.path().filename().string().rfind("foreign-key-", 0) == 0;
            });
        check("all tested keys share one lock file", keyFiles == 1);
    }
    // Only this invocation's mkdtemp-owned directory is removed.
    fs::remove_all(root);
    std::cout << "LONG_RESOURCE_LOCK_COMPLETE " << controls << " FAILURES " << failures << std::endl;
    return failures ? 1 : 0;
}
