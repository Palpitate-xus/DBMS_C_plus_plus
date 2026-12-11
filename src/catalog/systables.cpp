#include "systables.h"
#include "common/PgLsnCodec.h"
#include <algorithm>
#include <sstream>
#include <unordered_map>

namespace dbms {

static const auto& builtinTypeMap() {
    // Existing databases are opened from the global engine's constructor,
    // before this translation unit's dynamic initialization is guaranteed.
    // Keep immutable lookup data available through engine shutdown as well.
    static const auto* entries = new const std::unordered_map<std::string, Oid>{
    {"bool", 16}, {"boolean", 16},
    {"bool[]", 1000}, {"boolean[]", 1000},
    {"bytea", 17},
    {"bytea[]", 1001},
    // PostgreSQL's quoted internal catalog type is not SQL CHAR/bpchar.
    {"\"char\"", 18},
    {"\"char\"[]", 1002},
    {"name", 19}, {"pg_catalog.name", 19},
    {"name[]", 1003}, {"pg_catalog.name[]", 1003},
    {"bigint", 20}, {"int8", 20},
    {"bigint[]", 1016}, {"int8[]", 1016},
    {"smallint", 21}, {"int2", 21},
    {"smallint[]", 1005}, {"int2[]", 1005},
    {"integer", 23}, {"int", 23}, {"int4", 23},
    {"integer[]", 1007}, {"int[]", 1007}, {"int4[]", 1007},
    {"regproc", 24},
    {"text", 25},
    {"text[]", 1009},
    {"oid", 26},
    {"oid[]", 1028},
    {"tid", 27},
    {"xid", 28},
    {"cid", 29},
    {"oidvector", 30},
    {"point", 600}, {"point[]", 1017},
    {"lseg", 601}, {"lseg[]", 1018},
    {"path", 602}, {"path[]", 1019},
    {"box", 603}, {"box[]", 1020},
    {"polygon", 604}, {"polygon[]", 1027},
    {"line", 628}, {"line[]", 629},
    {"circle", 718}, {"circle[]", 719},
    {"real", 700}, {"float4", 700},
    {"real[]", 1021}, {"float4[]", 1021},
    {"double precision", 701}, {"float8", 701}, {"float", 701},
    {"double precision[]", 1022}, {"float8[]", 1022}, {"float[]", 1022},
    {"bpchar", 1042}, {"char", 1042}, {"character", 1042},
    {"bpchar[]", 1014}, {"char[]", 1014}, {"character[]", 1014},
    {"varchar", 1043}, {"character varying", 1043},
    {"varchar[]", 1015}, {"character varying[]", 1015},
    {"date", 1082},
    {"date[]", 1182},
    {"time", 1083},
    {"time[]", 1183},
    {"timestamp", 1114}, {"timestamp without time zone", 1114},
    {"timestamp[]", 1115}, {"timestamp without time zone[]", 1115},
    {"timestamptz", 1184}, {"timestamp with time zone", 1184},
    {"timestamptz[]", 1185}, {"timestamp with time zone[]", 1185},
    {"interval", 1186},
    {"interval[]", 1187},
    {"timetz", 1266}, {"time with time zone", 1266},
    {"timetz[]", 1270}, {"time with time zone[]", 1270},
    {"money", 790},
    {"money[]", 791},
    {"cidr", 650}, {"cidr[]", 651},
    {"macaddr8", 774}, {"macaddr8[]", 775},
    {"macaddr", 829}, {"macaddr[]", 1040},
    {"inet", 869}, {"inet[]", 1041},
    {"numeric", 1700}, {"decimal", 1700},
    {"numeric[]", 1231}, {"decimal[]", 1231},
    {"bit", 1560}, {"bit[]", 1561},
    {"bit varying", 1562}, {"varbit", 1562},
    {"bit varying[]", 1563}, {"varbit[]", 1563},
    {"regtype", 2206},
    {"regtype[]", 2211},
    {"regclass", 2205}, {"regclass[]", 2210},
    {"regnamespace", 4089}, {"regnamespace[]", 4090},
    {"regrole", 4096}, {"regrole[]", 4097},
    {"anyarray", 2277},
    {"void", 2278},
    {"trigger", PgTypeOid_Trigger},
    {"uuid", 2950},
    {"uuid[]", 2951},
    {"pg_lsn", pg_lsn::oid}, {"pg_catalog.pg_lsn", pg_lsn::oid},
    {"pg_lsn[]", 3221}, {"pg_catalog.pg_lsn[]", 3221},
    {"tsvector", 3614}, {"tsvector[]", 3643},
    {"tsquery", 3615}, {"tsquery[]", 3645},
    {"json", 114}, {"json[]", 199},
    {"jsonb", 3802},
    {"jsonb[]", 3807},
    {"xml", 142}, {"xml[]", 143},
    {"int4range", 3904}, {"int4range[]", 3905},
    {"numrange", 3906}, {"numrange[]", 3907},
    {"tsrange", 3908}, {"tsrange[]", 3909},
    {"tstzrange", 3910}, {"tstzrange[]", 3911},
    {"daterange", 3912}, {"daterange[]", 3913},
    {"int8range", 3926}, {"int8range[]", 3927},
    };
    return *entries;
}

Oid mapBuiltinTypeNameToOid(const std::string& typeName) {
    if (typeName == "record") return 2249;
    if (typeName == "record[]") return 2287;
    const auto& entries = builtinTypeMap();
    auto it = entries.find(typeName);
    if (it != entries.end()) return it->second;
    return INVALID_OID;
}

bool isBuiltinTypeOid(Oid oid) {
    if (oid == INVALID_OID) return false;
    // OID 18 is PostgreSQL's internal "char" type, distinct from SQL CHAR.
    // It has no unquoted SQL type-name mapping but remains a built-in OID.
    if (oid == 18 || oid == 2249 || oid == 2287) return true;
    const auto& entries = builtinTypeMap();
    return std::any_of(
        entries.begin(), entries.end(),
        [oid](const auto& entry) { return entry.second == oid; });
}

std::string PgNamespaceRow::toString() const {
    std::ostringstream oss;
    oss << "PgNamespace(oid=" << oid << ", name=" << nspname << ", owner=" << nspowner << ")";
    return oss.str();
}

std::string PgClassRow::toString() const {
    std::ostringstream oss;
    oss << "PgClass(oid=" << oid << ", name=" << relname
        << ", ns=" << relnamespace << ", kind=" << relkind << ")";
    return oss.str();
}

std::string PgAttributeRow::toString() const {
    std::ostringstream oss;
    oss << "PgAttribute(rel=" << attrelid << ", num=" << attnum
        << ", name=" << attname << ", type=" << atttypid << ")";
    return oss.str();
}

std::string PgTypeRow::toString() const {
    std::ostringstream oss;
    oss << "PgType(oid=" << oid << ", name=" << typname
        << ", category=" << typcategory << ", len=" << typlen << ")";
    return oss.str();
}

std::string PgEnumRow::toString() const {
    std::ostringstream oss;
    oss << "PgEnum(oid=" << oid << ", type=" << enumtypid
        << ", order=" << enumsortorder << ", label=" << enumlabel << ")";
    return oss.str();
}

std::string PgProcRow::toString() const {
    std::ostringstream oss;
    oss << "PgProc(oid=" << oid << ", name=" << proname
        << ", kind=" << prokind << ", ret=" << prorettype << ")";
    return oss.str();
}

std::string PgDependRow::toString() const {
    std::ostringstream oss;
    oss << "PgDepend(class=" << classid << ", obj=" << objid
        << ", refclass=" << refclassid << ", refobj=" << refobjid
        << ", type=" << deptype << ")";
    return oss.str();
}

std::string PgAuthIdRow::toString() const {
    std::ostringstream oss;
    oss << "PgAuthId(oid=" << oid << ", name=" << rolname
        << ", super=" << rolsuper << ", login=" << rolcanlogin << ")";
    return oss.str();
}

std::string PgAuthMembersRow::toString() const {
    std::ostringstream oss;
    oss << "PgAuthMembers(oid=" << oid << ", role=" << roleid
        << ", member=" << member << ", grantor=" << grantor << ")";
    return oss.str();
}

std::string PgDescriptionRow::toString() const {
    std::ostringstream oss;
    oss << "PgDescription(obj=" << objoid << ", class=" << classoid
        << ", sub=" << objsubid << ", desc=" << description << ")";
    return oss.str();
}

} // namespace dbms
