#pragma once

#include "catalog/systables.h"
#include "common/DbError.h"
#include <string_view>

namespace dbms::index_catalog {

// Default classes from pg_opclass joined with pg_am on PostgreSQL 18.6.
// The key is the input type, not the representation stored in the index.
// In particular, a text hash index stores int4 but uses hash text_ops.
inline Oid defaultOperatorClass(std::string_view method, Oid input) {
    if (input == 1043) input = 25; // varchar is binary compatible with text
    if (input == 650) input = 869; // cidr uses inet_ops
    struct Entry { Oid input, opclass; };
    if (method == "brin") {
        static constexpr Entry classes[] = {
            {17, 10092}, {18, 10094}, {19, 10096}, {20, 10098}, {21, 10101},
            {23, 10104}, {25, 10107}, {26, 10109}, {27, 10112}, {603, 10163},
            {700, 10115}, {701, 10118}, {774, 10124}, {829, 10121}, {869, 10130},
            {1042, 10131}, {1082, 10136}, {1083, 10133}, {1114, 10139}, {1184, 10142},
            {1186, 10145}, {1266, 10148}, {1560, 10151}, {1562, 10152}, {1700, 10153},
            {2950, 10156}, {3220, 10160}, {3831, 10159},
        };
        for (const auto& entry : classes) if (entry.input == input) return entry.opclass;
    }
    if (method == "btree") {
        static constexpr Entry classes[] = {
            {16, 10003}, {17, 10006}, {18, 10007}, {19, 10028}, {20, 3124},
            {21, 1979}, {23, 1978}, {25, 3126}, {26, 1981}, {27, 10050},
            {30, 10032}, {700, 10012}, {701, 3123}, {774, 10026}, {790, 10047},
            {829, 10024}, {869, 10015}, {1042, 10004}, {1082, 3122}, {1083, 10038},
            {1114, 3128}, {1184, 3127}, {1186, 10022}, {1266, 10041}, {1560, 10002},
            {1562, 10043}, {1700, 3125}, {2249, 10034}, {2277, 10000}, {2950, 10065},
            {3220, 10067}, {3500, 10069}, {3614, 10071}, {3615, 10074}, {3802, 10088},
            {3831, 10076}, {4537, 10080}, {5069, 10053},
        };
        for (const auto& entry : classes) if (entry.input == input) return entry.opclass;
    }
    if (method == "gin") {
        static constexpr Entry classes[] = {
            {2277, 10064}, {3614, 10073}, {3802, 10090},
        };
        for (const auto& entry : classes) if (entry.input == input) return entry.opclass;
    }
    if (method == "gist") {
        static constexpr Entry classes[] = {
            {600, 10061}, {603, 10060}, {604, 10062}, {718, 10063}, {3614, 10072},
            {3615, 10075}, {3831, 10078}, {4537, 10082},
        };
        for (const auto& entry : classes) if (entry.input == input) return entry.opclass;
    }
    if (method == "hash") {
        static constexpr Entry classes[] = {
            {16, 10048}, {17, 10049}, {18, 10008}, {19, 10029}, {20, 10021},
            {21, 10019}, {23, 10020}, {25, 10037}, {26, 10031}, {27, 10055},
            {28, 10051}, {29, 10054}, {30, 10033}, {700, 10013}, {701, 10014},
            {774, 10027}, {829, 10025}, {869, 10016}, {1033, 10059}, {1042, 10005},
            {1082, 10011}, {1083, 10039}, {1114, 10046}, {1184, 10040}, {1186, 10023},
            {1266, 10042}, {1700, 10030}, {2249, 10035}, {2277, 10001}, {2950, 10066},
            {3220, 10068}, {3500, 10070}, {3802, 10089}, {3831, 10077}, {4537, 10081},
            {5069, 10052},
        };
        for (const auto& entry : classes) if (entry.input == input) return entry.opclass;
    }
    if (method == "spgist") {
        static constexpr Entry classes[] = {
            {25, 10086}, {600, 10084}, {603, 10083}, {604, 10087}, {869, 10018},
            {3831, 10079},
        };
        for (const auto& entry : classes) if (entry.input == input) return entry.opclass;
    }
    throw DbError("0A000", "no PostgreSQL default operator class for this index key");
}

} // namespace dbms::index_catalog
