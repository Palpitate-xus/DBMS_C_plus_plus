#pragma once

#include "commands/CopyFormat.h"
#include "common/NetworkValue.h"

namespace dbms {

inline size_t storedNetworkWidth(uint32_t oid) {
    switch (oid) {
        case 869: case 650: return 20;
        case 829: return 6;
        case 774: return 8;
        default: return 0;
    }
}

inline void bindNetworkOffsets(CopyPlan& plan, const TableSchema& table) {
    for (size_t i = 0; i < plan.columnIndexes.size(); ++i) {
        const auto width = storedNetworkWidth(plan.columnTypeOids[i]);
        if (!width) continue;
        const size_t index = plan.columnIndexes[i];
        const auto& col = table.cols[index];
        if (col.isVariableLength || col.generatedKind == 'v' || col.dsize != width ||
            col.isArray || !col.domainName.empty()) continue;
        if (plan.networkOffsets.empty()) plan.networkOffsets.resize(plan.columnIndexes.size());
        plan.networkOffsets[i] = table.getFixedColOffset(index);
    }
}

// Both COPY formats read the same packed table layout. Only read bytes
// belonging to this address, including when the next column is variable.
inline std::string_view storedNetworkField(const CopyPlan& plan, size_t index,
                                           std::string_view row, NetworkAddressValue& address) {
    const auto oid = plan.columnTypeOids.at(index);
    const size_t offset = plan.networkOffsets.at(index).value();
    const size_t width = storedNetworkWidth(oid);
    if (!width || offset > row.size() || width > row.size() - offset)
        throw DbError("XX001", "invalid stored network field length");
    const auto field = row.substr(offset, width);
    if (oid == 829 || oid == 774) return field;

    address.family = static_cast<uint8_t>(field[0]);
    address.bits = static_cast<uint8_t>(field[1]);
    const size_t length = address.byteLength();
    if (!length || address.bits > address.maxBits())
        throw DbError("XX001", "invalid stored network address");
    std::memcpy(address.address.data(), field.data() + 4, length);
    if (oid == 650 && address.hasHostBits())
        throw DbError("XX001", "invalid stored cidr address");
    return field;
}

inline std::string storedNetworkText(const CopyPlan& plan, size_t index, std::string_view row) {
    NetworkAddressValue address;
    const auto field = storedNetworkField(plan, index, row, address);
    const auto oid = plan.columnTypeOids[index];
    if (oid == 829 || oid == 774)
        return formatMacAddress(reinterpret_cast<const uint8_t*>(field.data()), field.size());
    return address.toString(oid == 650);
}

} // namespace dbms
