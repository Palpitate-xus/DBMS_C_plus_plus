#pragma once

#include "catalog/PgDefaultCatalog.h"

namespace dbms::cast_catalog {

inline constexpr Oid relationOid = 2605;
inline constexpr char name[] = "pg_cast";
inline constexpr char version[] = "DBMS_CAST_CATALOG1\n";
inline constexpr std::array<system_catalog::Field, 6> fields{{
    {"oid", 26, 4}, {"castsource", 26, 4}, {"casttarget", 26, 4},
    {"castfunc", 26, 4}, {"castcontext", 18, 1}, {"castmethod", 18, 1}}};

inline const QueryRowDescriptor& descriptor() {
    static const auto result = [] {
        auto columns = system_catalog::ownedDescriptor(fields,
            {"oid", "castsource", "casttarget", "castfunc", "castcontext", "castmethod"});
        for (auto& column : columns) column.physicalRelationOid = relationOid;
        return columns;
    }();
    return result;
}

struct Cast {
    Oid source;
    Oid target;
    Oid function;
    char context;
    char method;
};

// PostgreSQL REL_18_6 pg_cast.dat as resolved by initdb. See THIRD_PARTY_NOTICES.
// Bootstrap assigns consecutive OIDs in declaration order. Function OID zero
// identifies binary and I/O conversions, and must remain distinct from NULL.
inline constexpr Oid firstOid = 10000;
inline constexpr Cast builtins[] = {
    // Source type OID 20
    {20, 21, 714, 'a', 'f'},
    {20, 23, 480, 'a', 'f'},
    {20, 700, 652, 'i', 'f'},
    {20, 701, 482, 'i', 'f'},
    {20, 1700, 1781, 'i', 'f'},
    // Source type OID 21
    {21, 20, 754, 'i', 'f'},
    {21, 23, 313, 'i', 'f'},
    {21, 700, 236, 'i', 'f'},
    {21, 701, 235, 'i', 'f'},
    {21, 1700, 1782, 'i', 'f'},
    // Source type OID 23
    {23, 20, 481, 'i', 'f'},
    {23, 21, 314, 'a', 'f'},
    {23, 700, 318, 'i', 'f'},
    {23, 701, 316, 'i', 'f'},
    {23, 1700, 1740, 'i', 'f'},
    // Source type OID 700
    {700, 20, 653, 'a', 'f'},
    {700, 21, 238, 'a', 'f'},
    {700, 23, 319, 'a', 'f'},
    {700, 701, 311, 'i', 'f'},
    {700, 1700, 1742, 'a', 'f'},
    // Source type OID 701
    {701, 20, 483, 'a', 'f'},
    {701, 21, 237, 'a', 'f'},
    {701, 23, 317, 'a', 'f'},
    {701, 700, 312, 'a', 'f'},
    {701, 1700, 1743, 'a', 'f'},
    // Source type OID 1700
    {1700, 20, 1779, 'a', 'f'},
    {1700, 21, 1783, 'a', 'f'},
    {1700, 23, 1744, 'a', 'f'},
    {1700, 700, 1745, 'i', 'f'},
    {1700, 701, 1746, 'i', 'f'},
    // Source type OID 790
    {790, 1700, 3823, 'a', 'f'},
    // Source type OID 1700
    {1700, 790, 3824, 'a', 'f'},
    // Source type OID 23
    {23, 790, 3811, 'a', 'f'},
    // Source type OID 20
    {20, 790, 3812, 'a', 'f'},
    // Source type OID 23
    {23, 16, 2557, 'e', 'f'},
    // Source type OID 16
    {16, 23, 2558, 'e', 'f'},
    // Source type OID 5069
    {5069, 28, 5071, 'e', 'f'},
    // Source type OID 20
    {20, 26, 1287, 'i', 'f'},
    // Source type OID 21
    {21, 26, 313, 'i', 'f'},
    // Source type OID 23
    {23, 26, 0, 'i', 'b'},
    // Source type OID 26
    {26, 20, 1288, 'a', 'f'},
    {26, 23, 0, 'a', 'b'},
    {26, 24, 0, 'i', 'b'},
    // Source type OID 24
    {24, 26, 0, 'i', 'b'},
    // Source type OID 20
    {20, 24, 1287, 'i', 'f'},
    // Source type OID 21
    {21, 24, 313, 'i', 'f'},
    // Source type OID 23
    {23, 24, 0, 'i', 'b'},
    // Source type OID 24
    {24, 20, 1288, 'a', 'f'},
    {24, 23, 0, 'a', 'b'},
    {24, 2202, 0, 'i', 'b'},
    // Source type OID 2202
    {2202, 24, 0, 'i', 'b'},
    // Source type OID 26
    {26, 2202, 0, 'i', 'b'},
    // Source type OID 2202
    {2202, 26, 0, 'i', 'b'},
    // Source type OID 20
    {20, 2202, 1287, 'i', 'f'},
    // Source type OID 21
    {21, 2202, 313, 'i', 'f'},
    // Source type OID 23
    {23, 2202, 0, 'i', 'b'},
    // Source type OID 2202
    {2202, 20, 1288, 'a', 'f'},
    {2202, 23, 0, 'a', 'b'},
    // Source type OID 26
    {26, 2203, 0, 'i', 'b'},
    // Source type OID 2203
    {2203, 26, 0, 'i', 'b'},
    // Source type OID 20
    {20, 2203, 1287, 'i', 'f'},
    // Source type OID 21
    {21, 2203, 313, 'i', 'f'},
    // Source type OID 23
    {23, 2203, 0, 'i', 'b'},
    // Source type OID 2203
    {2203, 20, 1288, 'a', 'f'},
    {2203, 23, 0, 'a', 'b'},
    {2203, 2204, 0, 'i', 'b'},
    // Source type OID 2204
    {2204, 2203, 0, 'i', 'b'},
    // Source type OID 26
    {26, 2204, 0, 'i', 'b'},
    // Source type OID 2204
    {2204, 26, 0, 'i', 'b'},
    // Source type OID 20
    {20, 2204, 1287, 'i', 'f'},
    // Source type OID 21
    {21, 2204, 313, 'i', 'f'},
    // Source type OID 23
    {23, 2204, 0, 'i', 'b'},
    // Source type OID 2204
    {2204, 20, 1288, 'a', 'f'},
    {2204, 23, 0, 'a', 'b'},
    // Source type OID 26
    {26, 2205, 0, 'i', 'b'},
    // Source type OID 2205
    {2205, 26, 0, 'i', 'b'},
    // Source type OID 20
    {20, 2205, 1287, 'i', 'f'},
    // Source type OID 21
    {21, 2205, 313, 'i', 'f'},
    // Source type OID 23
    {23, 2205, 0, 'i', 'b'},
    // Source type OID 2205
    {2205, 20, 1288, 'a', 'f'},
    {2205, 23, 0, 'a', 'b'},
    // Source type OID 26
    {26, 4191, 0, 'i', 'b'},
    // Source type OID 4191
    {4191, 26, 0, 'i', 'b'},
    // Source type OID 20
    {20, 4191, 1287, 'i', 'f'},
    // Source type OID 21
    {21, 4191, 313, 'i', 'f'},
    // Source type OID 23
    {23, 4191, 0, 'i', 'b'},
    // Source type OID 4191
    {4191, 20, 1288, 'a', 'f'},
    {4191, 23, 0, 'a', 'b'},
    // Source type OID 26
    {26, 2206, 0, 'i', 'b'},
    // Source type OID 2206
    {2206, 26, 0, 'i', 'b'},
    // Source type OID 20
    {20, 2206, 1287, 'i', 'f'},
    // Source type OID 21
    {21, 2206, 313, 'i', 'f'},
    // Source type OID 23
    {23, 2206, 0, 'i', 'b'},
    // Source type OID 2206
    {2206, 20, 1288, 'a', 'f'},
    {2206, 23, 0, 'a', 'b'},
    // Source type OID 26
    {26, 3734, 0, 'i', 'b'},
    // Source type OID 3734
    {3734, 26, 0, 'i', 'b'},
    // Source type OID 20
    {20, 3734, 1287, 'i', 'f'},
    // Source type OID 21
    {21, 3734, 313, 'i', 'f'},
    // Source type OID 23
    {23, 3734, 0, 'i', 'b'},
    // Source type OID 3734
    {3734, 20, 1288, 'a', 'f'},
    {3734, 23, 0, 'a', 'b'},
    // Source type OID 26
    {26, 3769, 0, 'i', 'b'},
    // Source type OID 3769
    {3769, 26, 0, 'i', 'b'},
    // Source type OID 20
    {20, 3769, 1287, 'i', 'f'},
    // Source type OID 21
    {21, 3769, 313, 'i', 'f'},
    // Source type OID 23
    {23, 3769, 0, 'i', 'b'},
    // Source type OID 3769
    {3769, 20, 1288, 'a', 'f'},
    {3769, 23, 0, 'a', 'b'},
    // Source type OID 25
    {25, 2205, 1079, 'i', 'f'},
    // Source type OID 1043
    {1043, 2205, 1079, 'i', 'f'},
    // Source type OID 26
    {26, 4096, 0, 'i', 'b'},
    // Source type OID 4096
    {4096, 26, 0, 'i', 'b'},
    // Source type OID 20
    {20, 4096, 1287, 'i', 'f'},
    // Source type OID 21
    {21, 4096, 313, 'i', 'f'},
    // Source type OID 23
    {23, 4096, 0, 'i', 'b'},
    // Source type OID 4096
    {4096, 20, 1288, 'a', 'f'},
    {4096, 23, 0, 'a', 'b'},
    // Source type OID 26
    {26, 4089, 0, 'i', 'b'},
    // Source type OID 4089
    {4089, 26, 0, 'i', 'b'},
    // Source type OID 20
    {20, 4089, 1287, 'i', 'f'},
    // Source type OID 21
    {21, 4089, 313, 'i', 'f'},
    // Source type OID 23
    {23, 4089, 0, 'i', 'b'},
    // Source type OID 4089
    {4089, 20, 1288, 'a', 'f'},
    {4089, 23, 0, 'a', 'b'},
    // Source type OID 25
    {25, 1042, 0, 'i', 'b'},
    {25, 1043, 0, 'i', 'b'},
    // Source type OID 1042
    {1042, 25, 401, 'i', 'f'},
    {1042, 1043, 401, 'i', 'f'},
    // Source type OID 1043
    {1043, 25, 0, 'i', 'b'},
    {1043, 1042, 0, 'i', 'b'},
    // Source type OID 18
    {18, 25, 946, 'i', 'f'},
    {18, 1042, 860, 'a', 'f'},
    {18, 1043, 946, 'a', 'f'},
    // Source type OID 19
    {19, 25, 406, 'i', 'f'},
    {19, 1042, 408, 'a', 'f'},
    {19, 1043, 1401, 'a', 'f'},
    // Source type OID 25
    {25, 18, 944, 'a', 'f'},
    // Source type OID 1042
    {1042, 18, 944, 'a', 'f'},
    // Source type OID 1043
    {1043, 18, 944, 'a', 'f'},
    // Source type OID 25
    {25, 19, 407, 'i', 'f'},
    // Source type OID 1042
    {1042, 19, 409, 'i', 'f'},
    // Source type OID 1043
    {1043, 19, 1400, 'i', 'f'},
    // Source type OID 21
    {21, 17, 6367, 'e', 'f'},
    // Source type OID 23
    {23, 17, 6368, 'e', 'f'},
    // Source type OID 20
    {20, 17, 6369, 'e', 'f'},
    // Source type OID 17
    {17, 21, 6370, 'e', 'f'},
    {17, 23, 6371, 'e', 'f'},
    {17, 20, 6372, 'e', 'f'},
    // Source type OID 18
    {18, 23, 77, 'e', 'f'},
    // Source type OID 23
    {23, 18, 78, 'e', 'f'},
    // Source type OID 194
    {194, 25, 0, 'i', 'b'},
    // Source type OID 3361
    {3361, 17, 0, 'i', 'b'},
    {3361, 25, 0, 'i', 'i'},
    // Source type OID 3402
    {3402, 17, 0, 'i', 'b'},
    {3402, 25, 0, 'i', 'i'},
    // Source type OID 5017
    {5017, 17, 0, 'i', 'b'},
    {5017, 25, 0, 'i', 'i'},
    // Source type OID 1082
    {1082, 1114, 2024, 'i', 'f'},
    {1082, 1184, 1174, 'i', 'f'},
    // Source type OID 1083
    {1083, 1186, 1370, 'i', 'f'},
    {1083, 1266, 2047, 'i', 'f'},
    // Source type OID 1114
    {1114, 1082, 2029, 'a', 'f'},
    {1114, 1083, 1316, 'a', 'f'},
    {1114, 1184, 2028, 'i', 'f'},
    // Source type OID 1184
    {1184, 1082, 1178, 'a', 'f'},
    {1184, 1083, 2019, 'a', 'f'},
    {1184, 1114, 2027, 'a', 'f'},
    {1184, 1266, 1388, 'a', 'f'},
    // Source type OID 1186
    {1186, 1083, 1419, 'a', 'f'},
    // Source type OID 1266
    {1266, 1083, 2046, 'a', 'f'},
    // Source type OID 600
    {600, 603, 4091, 'a', 'f'},
    // Source type OID 601
    {601, 600, 1532, 'e', 'f'},
    // Source type OID 602
    {602, 604, 1449, 'a', 'f'},
    // Source type OID 603
    {603, 600, 1534, 'e', 'f'},
    {603, 601, 1541, 'e', 'f'},
    {603, 604, 1448, 'a', 'f'},
    {603, 718, 1479, 'e', 'f'},
    // Source type OID 604
    {604, 600, 1540, 'e', 'f'},
    {604, 602, 1447, 'a', 'f'},
    {604, 603, 1446, 'e', 'f'},
    {604, 718, 1474, 'e', 'f'},
    // Source type OID 718
    {718, 600, 1416, 'e', 'f'},
    {718, 603, 1480, 'e', 'f'},
    {718, 604, 1544, 'e', 'f'},
    // Source type OID 829
    {829, 774, 4123, 'i', 'f'},
    // Source type OID 774
    {774, 829, 4124, 'i', 'f'},
    // Source type OID 650
    {650, 869, 0, 'i', 'b'},
    // Source type OID 869
    {869, 650, 1715, 'a', 'f'},
    // Source type OID 1560
    {1560, 1562, 0, 'i', 'b'},
    // Source type OID 1562
    {1562, 1560, 0, 'i', 'b'},
    // Source type OID 20
    {20, 1560, 2075, 'e', 'f'},
    // Source type OID 23
    {23, 1560, 1683, 'e', 'f'},
    // Source type OID 1560
    {1560, 20, 2076, 'e', 'f'},
    {1560, 23, 1684, 'e', 'f'},
    // Source type OID 650
    {650, 25, 730, 'a', 'f'},
    // Source type OID 869
    {869, 25, 730, 'a', 'f'},
    // Source type OID 16
    {16, 25, 2971, 'a', 'f'},
    // Source type OID 142
    {142, 25, 0, 'a', 'b'},
    // Source type OID 25
    {25, 142, 2896, 'e', 'f'},
    // Source type OID 650
    {650, 1043, 730, 'a', 'f'},
    // Source type OID 869
    {869, 1043, 730, 'a', 'f'},
    // Source type OID 16
    {16, 1043, 2971, 'a', 'f'},
    // Source type OID 142
    {142, 1043, 0, 'a', 'b'},
    // Source type OID 1043
    {1043, 142, 2896, 'e', 'f'},
    // Source type OID 650
    {650, 1042, 730, 'a', 'f'},
    // Source type OID 869
    {869, 1042, 730, 'a', 'f'},
    // Source type OID 16
    {16, 1042, 2971, 'a', 'f'},
    // Source type OID 142
    {142, 1042, 0, 'a', 'b'},
    // Source type OID 1042
    {1042, 142, 2896, 'e', 'f'},
    {1042, 1042, 668, 'i', 'f'},
    // Source type OID 1043
    {1043, 1043, 669, 'i', 'f'},
    // Source type OID 1083
    {1083, 1083, 1968, 'i', 'f'},
    // Source type OID 1114
    {1114, 1114, 1961, 'i', 'f'},
    // Source type OID 1184
    {1184, 1184, 1967, 'i', 'f'},
    // Source type OID 1186
    {1186, 1186, 1200, 'i', 'f'},
    // Source type OID 1266
    {1266, 1266, 1969, 'i', 'f'},
    // Source type OID 1560
    {1560, 1560, 1685, 'i', 'f'},
    // Source type OID 1562
    {1562, 1562, 1687, 'i', 'f'},
    // Source type OID 1700
    {1700, 1700, 1703, 'i', 'f'},
    // Source type OID 114
    {114, 3802, 0, 'a', 'i'},
    // Source type OID 3802
    {3802, 114, 0, 'a', 'i'},
    {3802, 16, 3556, 'e', 'f'},
    {3802, 1700, 3449, 'e', 'f'},
    {3802, 21, 3450, 'e', 'f'},
    {3802, 23, 3451, 'e', 'f'},
    {3802, 20, 3452, 'e', 'f'},
    {3802, 700, 3453, 'e', 'f'},
    {3802, 701, 2580, 'e', 'f'},
    // Source type OID 3904
    {3904, 4451, 4281, 'e', 'f'},
    // Source type OID 3926
    {3926, 4536, 4296, 'e', 'f'},
    // Source type OID 3906
    {3906, 4532, 4284, 'e', 'f'},
    // Source type OID 3912
    {3912, 4535, 4293, 'e', 'f'},
    // Source type OID 3908
    {3908, 4533, 4287, 'e', 'f'},
    // Source type OID 3910
    {3910, 4534, 4290, 'e', 'f'},
};

// Only the first safe equality is supplied by the caller. Keep the original
// predicate above the scan and preserve declaration order for every subset.
inline std::vector<std::vector<ExprValue>> rows(std::optional<Oid> oid, std::optional<Oid> source,
                                                std::optional<Oid> target, std::optional<Oid> function) {
    std::vector<std::vector<ExprValue>> result;
    if (oid && (*oid < firstOid || *oid - firstOid >= std::size(builtins))) return result;
    const size_t first = oid ? *oid - firstOid : 0;
    const size_t end = oid ? first + 1 : std::size(builtins);
    if (!source && !target && !function) result.reserve(end - first);
    for (size_t i = first; i < end; ++i) {
        const auto& cast = builtins[i];
        if ((source && cast.source != *source) || (target && cast.target != *target) ||
            (function && cast.function != *function)) continue;
        auto& row = result.emplace_back();
        row.reserve(fields.size());
        row.emplace_back("oid", std::to_string(firstOid + i));
        row.emplace_back("oid", std::to_string(cast.source));
        row.emplace_back("oid", std::to_string(cast.target));
        row.emplace_back("oid", std::to_string(cast.function));
        row.emplace_back("\"char\"", std::string(1, cast.context));
        row.emplace_back("\"char\"", std::string(1, cast.method));
    }
    return result;
}

} // namespace dbms::cast_catalog
