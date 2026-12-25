#pragma once

#include "catalog/systables.h"
#include <cstdint>

namespace dbms::toast_catalog {
inline constexpr Oid namespaceOid = 99;
inline constexpr Oid heapOid = 2;
inline constexpr Oid btreeOid = 403;

inline bool candidate(const PgClassRow& row) {
    return row.relkind == 'r' && row.relam == heapOid && row.relpersistence != 't' &&
           row.relnamespace && row.relnamespace != 11 && row.relnamespace != namespaceOid &&
           !row.reltoastrelid;
}

// Estimate the largest PG heap tuple from declarations, not from today's
// values or the local page format. An 8 KiB PG page fits four 2032-byte tuples.
class TupleSize {
    int64_t bytes_ = 0;
    bool unbounded_ = false;
    bool toastable_ = false;

    static int64_t align(int64_t n, int width) {
        return (n + width - 1) / width * width;
    }

    static int64_t maximum(const PgAttributeRow& field) {
        if (field.attlen > 0) return field.attlen;
        const int64_t mod = field.atttypmod;
        if (mod < 0) return -1;
        switch (field.atttypid) {
            case 1042: case 1043: // bpchar, varchar in UTF-8
                return mod >= 4 ? (mod - 4) * 4 + 4 : -1;
            case 1560: case 1562: // bit, varbit
                return 8 + (mod + 7) / 8;
            case 1700: // numeric, up to four decimal digits per group
                return mod >= 4 ? 8 + 2 * ((((mod - 4) >> 16) + 6) / 4) : -1;
            default: return -1;
        }
    }

public:
    void add(const PgAttributeRow& field) {
        if (field.attnum <= 0 || field.attisdropped || field.attgenerated == 'v') return;
        if (field.attlen < 0 && field.attstorage != 'p') toastable_ = true;
        const auto length = maximum(field);
        if (length < 0) unbounded_ = true;
        else {
            const int width = field.attalign == 'd' ? 8 : field.attalign == 'i' ? 4 :
                              field.attalign == 's' ? 2 : 1;
            bytes_ = align(bytes_, width) + length;
        }
    }

    bool needed(int columns) const {
        return toastable_ && (unbounded_ ||
               align(23 + (columns + 7) / 8, 8) + align(bytes_, 8) > 2032);
    }
};

inline PgAttributeRow column(Oid relation, int ordinal) {
    PgAttributeRow field;
    field.attrelid = relation;
    field.attnum = ordinal;
    field.attname = ordinal == 1 ? "chunk_id" : ordinal == 2 ? "chunk_seq" : "chunk_data";
    field.atttypid = ordinal == 1 ? 26 : ordinal == 2 ? 23 : 17;
    field.attlen = ordinal == 3 ? -1 : 4;
    field.attbyval = ordinal != 3;
    // The payload must stay inline in the auxiliary heap.
    field.attstorage = 'p';
    return field;
}
} // namespace dbms::toast_catalog
