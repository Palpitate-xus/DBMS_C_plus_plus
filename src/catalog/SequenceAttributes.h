#pragma once

#include "catalog/systables.h"
#include "common/DbError.h"
#include <array>

namespace dbms::sequence_attributes {
// AS smallint/integer/bigint constrains the generator, not the stored row.
struct Field {
    const char* name;
    Oid type;
    int16_t length;
    char alignment;
};
inline constexpr std::array<Field, 3> fields{{
    {"last_value", 20, 8, 'd'}, {"log_cnt", 20, 8, 'd'}, {"is_called", 16, 1, 'c'}
}};

inline void append(Oid relation, std::vector<PgAttributeRow>& attributes) {
    int16_t number = 0;
    for (const auto& field : fields) {
        PgAttributeRow column;
        column.attrelid = relation;
        column.attname = field.name;
        column.attnum = ++number;
        column.atttypid = field.type;
        column.attlen = field.length;
        column.attalign = field.alignment;
        column.attbyval = true;
        column.attnotnull = true;
        attributes.push_back(std::move(column));
    }
}

inline void validate(const PgAttributeRow& column) {
    if (column.attnum <= 0 || static_cast<size_t>(column.attnum) > fields.size())
        throw DbError("XX001", "invalid sequence column number");
    const auto& field = fields[column.attnum - 1];
    if (column.attname != field.name || column.atttypid != field.type ||
        column.attlen != field.length || column.attalign != field.alignment ||
        !column.attnotnull || !column.attbyval || column.attstorage != 'p' ||
        column.attisdropped || column.atthasdef || column.attgenerated || column.attidentity ||
        column.attndims || column.atttypmod != -1 || column.attcollation || column.attinhcount ||
        !column.attislocal)
        throw DbError("XX001", "invalid sequence column declaration");
}
} // namespace dbms::sequence_attributes
