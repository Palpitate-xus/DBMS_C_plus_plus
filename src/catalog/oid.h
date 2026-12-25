#pragma once

#include "dbms_defs.h"
#include <atomic>
#include <mutex>
#include <set>
#include <string>

namespace dbms {

// ============================================================================
// System catalog bootstrap can allocate from 10000. After initialization,
// normal objects start at 16384. Old catalogs may contain user objects in
// the bootstrap interval, so never infer ownership from this boundary.
// ============================================================================

class OidGenerator {
public:
    static constexpr Oid kFirstUserOid = 10000;
    static constexpr Oid kFirstNormalOid = 16384;
    static constexpr Oid kInvalidOid = 0;
    enum class Reuse { Allowed, Never };

    // 初始化（从持久化文件加载当前值）
    explicit OidGenerator(const std::string& persistPath, Reuse reuse = Reuse::Allowed);

    // Raise this counter and its peer watermark without allocating a range.
    // The owning publisher persists it along with the catalog.
    void advanceToAtLeast(Oid floor);

    // 分配单个 OID（优先从空闲列表复用）
    Oid allocate(bool deferPersistence = false);

    // 批量预留 OID（返回起始 OID，连续 count 个）
    // 批量分配不尝试复用空闲列表，以保证连续性。
    Oid allocateBatch(uint32_t count);

    // 获取下一个将分配的 OID（不分配）
    Oid peekNext() const;

    // 显式持久化当前计数器（通常在事务提交时调用）
    bool persist(bool includeFreeList = false);
    // A reader can prove persist() would not advance or repair the counter.
    bool counterIsCurrent() const;

    // 设置下一个 OID（用于恢复或测试）
    void setNext(Oid next);

    // 回收 OID（删除对象时调用）
    void deallocate(Oid oid, bool deferPersistence = false);

    // 当前可复用的 OID 数量
    size_t freeCount() const;

private:
    std::atomic<Oid> nextOid_{kFirstUserOid};
    const std::string persistPath_;
    const std::string counterKey_;
    mutable std::mutex mutex_;

    // 空闲 OID 集合，升序排列，优先复用最小值
    std::set<Oid> freeList_;
    std::string freeListPath_;
    const Reuse reuse_;

    void loadFreeList();
    void persistFreeList();
};

} // namespace dbms
