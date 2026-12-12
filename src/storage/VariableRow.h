#pragma once

#include "common/DbError.h"

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <string_view>

namespace dbms::detail {

inline constexpr uint16_t resolvedVariableSentinel =
    std::numeric_limits<uint16_t>::max();
inline constexpr uint32_t resolvedVariableMagic = 0x31525654u; // TVR1

struct VariableFieldSpan {
    size_t offset;
    size_t length;
    bool resolved;
};

// This marker is reserved by the existing executor-row format. A physical
// heap tuple (at most one 8 KiB page) cannot have this offset/length pair.
inline bool hasResolvedVariableMarker(std::string_view row, size_t fixedSize,
                                      size_t variableCount) {
    if (!variableCount || fixedSize > row.size() ||
        variableCount > (row.size() - fixedSize) / 4) return false;
    uint16_t offset = 0, length = 0;
    std::memcpy(&offset, row.data() + fixedSize, sizeof(offset));
    std::memcpy(&length, row.data() + fixedSize + 2, sizeof(length));
    return offset == resolvedVariableSentinel &&
           length == resolvedVariableSentinel;
}

// Both encodings store consecutive values after a complete directory.
// Validate it before exposing any fields, then reuse it for this tuple.
class VariableRowDirectory {
    std::string_view row_;
    size_t count_;
    size_t entriesStart_;
    bool resolved_;

    [[noreturn]] static void corrupt() {
        throw DbError("XX001", "invalid variable-length row directory");
    }

    VariableFieldSpan read(size_t ordinal) const {
        const auto* entry = row_.data() + entriesStart_ + ordinal * (resolved_ ? 8 : 4);
        if (resolved_) {
            uint32_t offset, length;
            std::memcpy(&offset, entry, sizeof(offset));
            std::memcpy(&length, entry + 4, sizeof(length));
            return {offset, length, true};
        }
        uint16_t offset, length;
        std::memcpy(&offset, entry, sizeof(offset));
        std::memcpy(&length, entry + 2, sizeof(length));
        return {offset, length, false};
    }

public:
    VariableRowDirectory(std::string_view row, size_t fixedSize, size_t count)
        : row_(row), count_(count), entriesStart_(fixedSize),
          resolved_(hasResolvedVariableMarker(row, fixedSize, count)) {
        if (!count || fixedSize > row.size() || count > (row.size() - fixedSize) / 4) corrupt();
        size_t expectedOffset = fixedSize + count * 4;
        if (resolved_) {
            if (row.size() - expectedOffset < 8) corrupt();
            uint32_t magic, storedCount;
            std::memcpy(&magic, row.data() + expectedOffset, sizeof(magic));
            std::memcpy(&storedCount, row.data() + expectedOffset + 4, sizeof(storedCount));
            if (magic != resolvedVariableMagic || storedCount != count) corrupt();
            entriesStart_ = expectedOffset + 8;
            if (count > (row.size() - entriesStart_) / 8) corrupt();
            expectedOffset = entriesStart_ + count * 8;
        }
        for (size_t i = 0; i < count; ++i) {
            const auto [offset, length, resolved] = read(i);
            if (offset != expectedOffset || offset > row.size() || length > row.size() - offset) corrupt();
            expectedOffset = offset + length;
        }
        if (expectedOffset != row.size()) corrupt();
    }

    VariableFieldSpan field(size_t ordinal) const {
        if (ordinal >= count_) corrupt();
        return read(ordinal);
    }
};

inline VariableFieldSpan variableFieldSpan(std::string_view row, size_t fixedSize,
                                           size_t variableCount, size_t wanted) {
    return VariableRowDirectory(row, fixedSize, variableCount).field(wanted);
}

} // namespace dbms::detail
