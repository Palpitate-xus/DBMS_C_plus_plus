#pragma once

#include "dbms_defs.h"
#include <array>
#include <cstdint>
#include <filesystem>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace dbms {

// ============================================================================
// PostgreSQL 风格 CLOG（Commit Log）
// ============================================================================
//
// 每个事务 ID 占用 2 bits，记录事务状态：
//   00 = IN_PROGRESS
//   01 = COMMITTED
//   10 = ABORTED
//   11 = SUB_COMMITTED（用于子事务，当前简化处理）
//
// 本项目的文件布局使用不补零的小写十六进制段号。
//   <dataDir>/pg_xact/0       // 覆盖 xid [0, kXidsPerSegment)
//   <dataDir>/pg_xact/1       // 覆盖 xid [kXidsPerSegment, 2*kXidsPerSegment)
//   ...
//
// 每段文件大小 = kXidsPerSegment / 4 bytes
//
// 使用方式：
//   CommitLog clog(dataDir);
//   clog.setStatus(xid, CommitLog::Status::Committed);
//   auto s = clog.getStatus(xid);
//
// 注意：
//   - 调用方负责在事务提交/回滚时调用 setStatus，并检查 flush() 结果
//   - 调用方定期进行 truncate 以回收旧段文件
// ============================================================================

class CommitLog {
public:
    enum class Status : uint8_t {
        InProgress   = 0,
        Committed    = 1,
        Aborted      = 2,
        SubCommitted = 3
    };

    // 每段覆盖的事务数（必须是 4 的倍数）
    static constexpr uint64_t kXidsPerSegment  = 1024 * 1024; // 1M xids
    static constexpr uint64_t kSegmentFileSize = kXidsPerSegment / 4; // 256KB

    explicit CommitLog(const std::string& dataDir);
    ~CommitLog();

    // 禁止拷贝
    CommitLog(const CommitLog&) = delete;
    CommitLog& operator=(const CommitLog&) = delete;

    // 获取事务状态（未找到段文件时返回 InProgress）
    Status getStatus(TxnId xid) const;

    // One instance per pinned heap page, discarded before yielding rows.
    // Only finalized states from a published segment can satisfy later reads.
    class HeapPageReader {
    public:
        explicit HeapPageReader(const CommitLog& log) : log_(log) {}
        Status getStatus(TxnId xid);

    private:
        static constexpr size_t blockBytes = 64;
        static constexpr TxnId xidsPerBlock = 4 * blockBytes;
        static_assert(kSegmentFileSize % blockBytes == 0);
        static constexpr TxnId noBlock = UINT64_MAX;
        struct Block {
            TxnId number = noBlock;
            std::array<uint8_t, blockBytes> bytes{};
        };
        const CommitLog& log_;
        // xmin and xmax can be far apart on updated or deleted heap tuples.
        std::array<Block, 2> blocks_;
        size_t recent_ = 0;
    };

    // 设置单个事务状态
    void setStatus(TxnId xid, Status status);

    // 批量设置并持久化；失败时保留脏状态供后续重试
    [[nodiscard]] bool setStatuses(const std::vector<std::pair<TxnId, Status>>& entries);

    // 删除所有 <= oldestXid 的段文件（VACUUM / checkpoint 后调用）
    void truncate(TxnId oldestXid);

    // 将所有脏段刷盘；任何段或目录 fsync 失败都会返回 false，且脏状态保留
    [[nodiscard]] bool flush();

    // 解析状态为可读字符串
    static const char* statusName(Status s);

private:
    std::string dataDir_;
    mutable std::mutex mutex_;

    struct Segment {
        std::vector<uint8_t> data;
        bool dirty = false;
        // Pending two-bit updates are merged with the latest on-disk segment
        // while holding the process/file lock, so independent backends cannot
        // overwrite each other's transaction states.
        std::unordered_map<size_t, std::pair<uint8_t, uint8_t>> pendingBits;
        uint64_t fileDevice = 0;
        uint64_t fileInode = 0;
        uint64_t fileSize = 0;
        int64_t modifiedSeconds = 0, modifiedNanoseconds = 0;
        int64_t changedSeconds = 0, changedNanoseconds = 0;
        bool fileIdentityValid = false;
    };
    mutable std::unordered_map<uint64_t, Segment> segments_;

    // The caller holds mutex_ while reading the returned segment.
    const Segment& currentSegment(TxnId xid) const;
    std::string segmentPath(uint64_t segNo) const;
    void loadSegment(uint64_t segNo) const;
    void refreshSegmentIfChanged(uint64_t segNo) const;
    // If heldLockFd is provided, the caller owns the .clog.lock exclusive
    // lock and the segment may be saved as part of an atomic truncate.
    bool saveSegment(uint64_t segNo, int heldLockFd = -1);
    void ensureSegment(uint64_t segNo) const;

    static uint64_t segmentNumber(TxnId xid);
    static size_t byteOffset(TxnId xid);
    static uint8_t shiftForXid(TxnId xid);
    static uint8_t statusBits(Status s);
    static Status unpackStatus(uint8_t byte, TxnId xid);
};

} // namespace dbms
