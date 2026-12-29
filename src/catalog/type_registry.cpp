#include "type_registry.h"
#include <memory>
#include "types/numeric.h"
#include "utils/interval_type.h"
#include "utils/numeric_type.h"
#include "common/CharacterColumn.h"

#include <cctype>
#include <cstdint>
#include <limits>
#include <sstream>

namespace dbms {

namespace {

std::string toLower(std::string s) {
    for (char& c : s) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    return s;
}

bool parseInt(const std::string& s, int64_t& out) {
    if (s.empty()) return false;
    char* end = nullptr;
    out = std::strtoll(s.c_str(), &end, 10);
    return *end == '\0';
}

} // anonymous namespace

TypeRegistry& TypeRegistry::instance() {
    // A global storage engine can reload a catalog during shutdown, after
    // ordinary function-local statics have been destroyed. Keep type names
    // available for that process lifetime. Static initialization publishes
    // the registry to other threads only after bootstrap completes.
    static auto* const registry = [] {
        auto result = std::unique_ptr<TypeRegistry>(new TypeRegistry);
        result->bootstrap();
        return result.release();
    }();
    return *registry;
}

void TypeRegistry::registerType(const TypeEntry& entry, const std::vector<std::string>& aliases) {
    TypeEntry copy = entry;
    copy.canonicalName = toLower(entry.canonicalName);
    std::unique_lock lock(mutex_);
    entries_.push_back(std::move(copy));
    const auto* added = &entries_.back();
    // Replacing a definition also moves aliases registered earlier to the
    // new definition. An alias explicitly redirected elsewhere stays there.
    if (byName_.count(added->canonicalName)) {
        for (auto& item : byName_) {
            if (item.second->canonicalName == added->canonicalName) item.second = added;
        }
    }
    byName_[added->canonicalName] = added;
    for (const auto& alias : aliases) byName_[toLower(alias)] = added;
}

std::string TypeRegistry::normalizeTypeName(const std::string& name) const {
    const auto* entry = findType(name);
    return entry ? entry->canonicalName : std::string{};
}

const TypeEntry* TypeRegistry::findType(const std::string& canonicalOrAlias) const {
    const auto name = toLower(canonicalOrAlias);
    std::shared_lock lock(mutex_);
    const auto it = byName_.find(name);
    return it == byName_.end() ? nullptr : it->second;
}

TypeModResult TypeRegistry::applyTypeMods(const std::string& canonicalName,
                                          const std::vector<std::string>& mods) const {
    const TypeEntry* entry = findType(canonicalName);
    TypeModResult res;
    if (!entry) {
        res.error = "unknown type: " + canonicalName;
        return res;
    }

    if (mods.empty()) {
        res.typmod = entry->defaultTypeMod;
        res.dsize = entry->typlen > 0 ? static_cast<size_t>(entry->typlen) : entry->maxLength;
        res.isVariableLength = entry->typlen < 0;
        return res;
    }

    if (!entry->hasTypeMod) {
        res.error = "type " + canonicalName + " does not accept type modifiers";
        return res;
    }

    if (entry->canonicalName == "interval") {
        try { res.typmod = interval_type_detail::modifiers(mods).packed(); }
        catch (const DbError& error) { res.error = error.message(); return res; }
        res.dsize = entry->maxLength;
        res.isVariableLength = true;
        return res;
    }

    // 单修饰符：长度 / 精度
    if (entry->canonicalName == "numeric" || entry->canonicalName == "decimal") {
        try { res.typmod = numeric_type_detail::pack(mods); }
        catch (const DbError& error) { res.error = error.message(); return res; }
        res.dsize = Numeric::kMaxTextLength;
        res.isVariableLength = true;
        return res;
    }

    if (mods.size() == 1) {
        int64_t n = 0;
        if (!parseInt(mods[0], n)) {
            res.error = "invalid type modifier for " + canonicalName + ": " + mods[0];
            return res;
        }
        if (n < 0) {
            res.error = "type modifier must be non-negative";
            return res;
        }

        const std::string& c = entry->canonicalName;
        if (c == "character" || c == "character varying" || c == "bit" || c == "bit varying" ||
            c == "varchar" || c == "char" || c == "nchar" || c == "nvarchar" ||
            c == "binary" || c == "varbinary") {
            if (n == 0 && (c == "character" || c == "character varying" ||
                           c == "varchar" || c == "char")) {
                res.error = "length for type " + canonicalName +
                            " must be greater than zero";
                return res;
            }
            size_t len = static_cast<size_t>(n);
            const size_t declarationLimit = c == "character varying"
                ? static_cast<size_t>(character_column::maxDeclaredCharacters)
                : entry->maxLength;
            if (declarationLimit > 0 && len > declarationLimit) {
                res.error = "length " + std::to_string(len) + " exceeds maximum " +
                            std::to_string(declarationLimit) + " for type " + canonicalName;
                return res;
            }
            res.typmod = static_cast<int32_t>(len);
            res.dsize = c == "character varying"
                ? std::min(len, character_column::nominalVarcharBytes) : len;
            res.isVariableLength = entry->typlen < 0;
        } else if (c == "numeric" || c == "decimal") {
            int64_t precision = n;
            if (precision < 1 || precision > 1000) {
                res.error = "numeric precision must be between 1 and 1000";
                return res;
            }
            res.typmod = static_cast<int32_t>((precision + 4) << 16);
            res.dsize = Numeric::kMaxTextLength;
            res.isVariableLength = true;
        } else if (c == "timestamp" || c == "timestamptz" || c == "time" || c == "timetz") {
            int64_t prec = n;
            if (prec < 0 || prec > 6) {
                res.error = "timestamp precision must be between 0 and 6";
                return res;
            }
            res.typmod = static_cast<int32_t>(prec);
            res.dsize = entry->typlen > 0 ? static_cast<size_t>(entry->typlen) : entry->maxLength;
            res.isVariableLength = entry->typlen < 0;
        } else if (c == "geometry" || c == "geography") {
            // PostGIS 风格 SRID/类型修饰符，暂时仅记录
            res.typmod = static_cast<int32_t>(n);
            res.dsize = entry->maxLength;
            res.isVariableLength = true;
        } else {
            res.error = "unsupported single type modifier for " + canonicalName;
        }
        return res;
    }

    // 双修饰符：NUMERIC(precision, scale)
    if (mods.size() == 2) {
        if (entry->canonicalName != "numeric" && entry->canonicalName != "decimal") {
            res.error = "type " + canonicalName + " does not accept two modifiers";
            return res;
        }
        int64_t precision = 0, scale = 0;
        if (!parseInt(mods[0], precision) || !parseInt(mods[1], scale)) {
            res.error = "invalid numeric modifiers";
            return res;
        }
        if (precision < 1 || precision > 1000 || scale < 0 || scale > precision) {
            res.error = "numeric precision/scale out of range";
            return res;
        }
        res.typmod = static_cast<int32_t>(((precision + 4) << 16) + (scale & 0xFFFF));
        res.dsize = Numeric::kMaxTextLength;
        res.isVariableLength = true;
        return res;
    }

    res.error = "too many type modifiers for " + canonicalName;
    return res;
}

std::string TypeRegistry::resolveColumnType(Column& col,
                                            const std::string& typeName,
                                            const std::vector<std::string>& typeMods,
                                            bool isArray) const {
    std::string canonical = normalizeTypeName(typeName);
    if (canonical.empty()) {
        return "unknown type: " + typeName;
    }

    const TypeEntry* entry = findType(canonical);
    if (!entry) {
        return "unknown type: " + typeName;
    }

    // ENUM 特殊处理：保留原值列表
    if (entry->category == TypeCategory::Enum) {
        col.dataType = "enum";
        col.isVariableLength = false;
        col.dsize = 4; // 内部存枚举索引
        col.isArray = isArray;
        return "";
    }

    const bool retainsModifier = canonical == "interval" || canonical == "numeric" ||
        canonical == "decimal" || canonical == "time" || canonical == "timetz" ||
        canonical == "timestamp" || canonical == "timestamptz";

    // 数组：先解析基类型，再标记为数组
    if (isArray) {
        TypeModResult base = applyTypeMods(canonical, typeMods);
        if (!base.ok()) return base.error;
        col.dataType = canonical + "[]";
        col.dsize = canonical == "regtype" || canonical == "regclass" || canonical == "pg_lsn"
            ? size_t(65535) : base.dsize;
        if (canonical == "regtype" || canonical == "regclass") col.isUnsigned = false;
        col.isVariableLength = true;
        col.isArray = true;
        col.typeMod = canonical == "character varying"
            ? (typeMods.empty() ? character_column::unboundedVarchar : base.typmod)
            : retainsModifier ? base.typmod : -1;
        return "";
    }

    TypeModResult r = applyTypeMods(canonical, typeMods);
    if (!r.ok()) return r.error;

    col.dataType = canonical;
    col.dsize = r.dsize;
    col.isVariableLength = r.isVariableLength;
    col.isArray = false;
    if (canonical == "timetz") {
        col.dsize = TIMETZ_SIZE;
        col.storageCodec = Column::StorageCodec::ZonedClock;
    }
    if (canonical == "regtype" || canonical == "regclass") col.isUnsigned = true;
    col.typeMod = canonical == "character varying"
        ? (typeMods.empty() ? character_column::unboundedVarchar : r.typmod)
        : retainsModifier ? r.typmod : -1;

    // 同步 dataName（列名）不应由类型系统设置，但保留调用者已设置的值
    return "";
}

std::string TypeRegistry::validateColumn(Column& col) const {
    if (col.dataType.empty()) {
        return "column '" + col.dataName + "' has no data type";
    }

    std::string baseType = col.dataType;
    bool isArray = false;
    if (baseType.size() >= 2 && baseType.substr(baseType.size() - 2) == "[]") {
        isArray = true;
        baseType = baseType.substr(0, baseType.size() - 2);
    }
    // Honor an array flag the column factory/parser already set: array columns
    // store the element type in dataType (no "[]" suffix), so the suffix check
    // alone would wrongly clear isArray and revert them to fixed-width scalars.
    if (col.isArray) isArray = true;

    if (col.typeMod != -1) {
        const auto canonical = normalizeTypeName(baseType);
        try {
            if (canonical == "interval") (void)interval_type_detail::unpack(col.typeMod);
            else if (canonical == "numeric" || canonical == "decimal") (void)numeric_type_detail::unpack(col.typeMod);
            else if (canonical == "character varying") {
                if (col.typeMod != character_column::unboundedVarchar &&
                    (col.typeMod <= 0 || col.typeMod > character_column::maxDeclaredCharacters))
                    return "invalid VARCHAR declaration modifier";
            }
            else if (canonical == "time" || canonical == "timetz" ||
                     canonical == "timestamp" || canonical == "timestamptz") {
                if (col.typeMod < 0 || col.typeMod > 6)
                    return "invalid temporal column precision";
            } else return "unsupported persisted column modifier";
        }
        catch (const DbError& error) { return error.message(); }
    }

    const TypeEntry* entry = findType(baseType);
    if (!entry) {
        // Embedded callers may provide complete metadata for an application
        // type. Catalog registration remains the caller's responsibility.
        if (col.dsize == 0) {
            return "column '" + col.dataName + "' has unknown type: " + col.dataType;
        }
        return "";
    }

    // 补齐 dsize（当调用者未设置或设置为 0 时）
    if (col.dsize == 0) {
        if (isArray) {
            col.dsize = entry->typlen > 0 ? static_cast<size_t>(entry->typlen) : entry->maxLength;
            col.isVariableLength = true;
        } else if (entry->typlen > 0) {
            col.dsize = static_cast<size_t>(entry->typlen);
            col.isVariableLength = false;
        } else {
            col.dsize = entry->maxLength;
            col.isVariableLength = true;
        }
    }

    if (entry->canonicalName == "regtype" || entry->canonicalName == "regclass") {
        col.isUnsigned = !isArray;
        col.dsize = isArray ? size_t(65535) : sizeof(uint32_t);
    }
    if (entry->canonicalName == "oid") {
        if (isArray) return "storing oid arrays is not supported";
        // A derived table can carry a provisional text width until its
        // declared column type is resolved.
        col.dsize = sizeof(uint32_t);
        col.isUnsigned = false;
    }

    // 修正 isVariableLength 标记：以注册表为准
    if (!isArray) {
        col.isVariableLength = entry->typlen < 0;
    } else {
        col.isVariableLength = true;
    }

    col.isArray = isArray;
    // Physical columns carry the element type plus the independent array
    // flag. resolveColumnType's public full type spelling remains unchanged,
    // but must not be persisted as the type of each scalar array element.
    if (isArray) col.dataType = baseType;
    return "";
}

void TypeRegistry::bootstrap() {
    std::call_once(bootstrapOnce_, [this] {
        registerNumericTypes();
        registerStringTypes();
        registerBinaryTypes();
        registerDateTimeTypes();
        registerGeometricTypes();
        registerNetworkTypes();
        registerBitTypes();
        registerTextSearchTypes();
        registerUuidTypes();
        registerXmlJsonTypes();
        registerRangeTypes();
        registerEnumCompositeDomainPseudoTypes();
    });
}

void TypeRegistry::registerNumericTypes() {
    registerType({"boolean", 1, 'c', 'p', TypeCategory::Boolean, false, -1, 0, false},
                 {"bool"});

    registerType({"smallint", 2, 's', 'p', TypeCategory::Numeric, false, -1, 0, true},
                 {"int2", "tinyint"});
    registerType({"integer", 4, 'i', 'p', TypeCategory::Numeric, false, -1, 0, true},
                 {"int", "int4"});
    registerType({"bigint", 8, 'd', 'p', TypeCategory::Numeric, false, -1, 0, true},
                 {"int8"});

    registerType({"real", 4, 'i', 'p', TypeCategory::Numeric, false, -1, 0, true},
                 {"float", "float4"});
    registerType({"double precision", 8, 'd', 'p', TypeCategory::Numeric, false, -1, 0, true},
                 {"double", "float8"});

    registerType({"numeric", -1, 'd', 'p', TypeCategory::Numeric, true, -1,
                  Numeric::kMaxTextLength, false},
                 {"decimal"});
    registerType({"money", 8, 'd', 'p', TypeCategory::Numeric, false, -1, 0,
                  false});

    // SERIAL 是宏，不是真正类型；注册为别名以便解析时识别
    registerType({"smallserial", 2, 's', 'p', TypeCategory::Numeric, false, -1, 0, false},
                 {"serial2"});
    registerType({"serial", 4, 'i', 'p', TypeCategory::Numeric, false, -1, 0, false});
    registerType({"bigserial", 8, 'd', 'p', TypeCategory::Numeric, false, -1, 0, false},
                 {"serial8"});

    // MySQL 风格无符号别名（保留兼容）
    registerType({"smallint unsigned", 2, 's', 'p', TypeCategory::Numeric, false, -1, 0, false});
    registerType({"integer unsigned", 4, 'i', 'p', TypeCategory::Numeric, false, -1, 0, false},
                 {"int unsigned"});
    registerType({"bigint unsigned", 8, 'd', 'p', TypeCategory::Numeric, false, -1, 0, false});
}

void TypeRegistry::registerStringTypes() {
    // Table rows retain their variable-length text representation. The
    // separate pg_type and wire declarations describe an eight-byte LSN.
    registerType({"pg_lsn", -1, 'd', 'p', TypeCategory::Unknown, false, -1, 32, false},
                 {"pg_catalog.pg_lsn"});
    registerType({"oid", 4, 'i', 'p', TypeCategory::ObjectReference, false, -1, 0, false});
    registerType({"regtype", 4, 'i', 'p', TypeCategory::ObjectReference, false, -1, 65535, true});
    registerType({"regclass", 4, 'i', 'p', TypeCategory::ObjectReference, false, -1, 65535, true});
    registerType({"name", 64, 'c', 'p', TypeCategory::String, false, -1, 0, true});
    // The catalog's one-byte type has its own quoted identity. Never register
    // unquoted char as its alias: SQL CHAR remains the bpchar grammar alias.
    registerType({"\"char\"", 1, 'c', 'p', TypeCategory::String, false, -1, 0, false});
    registerType({"character", -1, 'c', 'p', TypeCategory::String, true, 1, 1005, false},
                 {"char", "nchar", "bpchar"});
    registerType({"character varying", -1, 'c', 'p', TypeCategory::String, true, -1, 65535, false},
                 {"varchar", "nvarchar"});
    registerType({"text", -1, 'c', 'x', TypeCategory::String, false, -1, 65535, false});
}

void TypeRegistry::registerBinaryTypes() {
    registerType({"bytea", -1, 'i', 'x', TypeCategory::Binary, false, -1,
                  static_cast<size_t>(std::numeric_limits<int32_t>::max()),
                  false},
                 {"blob"});
    registerType({"binary", -1, 'i', 'p', TypeCategory::Binary, true, 1, 1005, false});
    registerType({"varbinary", -1, 'i', 'p', TypeCategory::Binary, true, -1, 65535, false});
}

void TypeRegistry::registerDateTimeTypes() {
    registerType({"date", 12, 'i', 'p', TypeCategory::DateTime, false, -1, 0, false});
    registerType({"time", 4, 'i', 'p', TypeCategory::DateTime, true, -1, 0, false});
    registerType({"timetz", 4, 'i', 'p', TypeCategory::DateTime, true, -1, 0, false});
    registerType({"timestamp", 8, 'd', 'p', TypeCategory::DateTime, true, -1, 0, false},
                 {"datetime"});
    registerType({"timestamptz", 8, 'd', 'p', TypeCategory::DateTime, true, -1, 0, false});
    registerType({"interval", -1, 'd', 'p', TypeCategory::DateTime, true, -1, 64, false});
}

void TypeRegistry::registerGeometricTypes() {
    // point keeps packed-binary storage (typlen 16); the other geometric types
    // are stored as canonical PG text (typlen -1, variable-length) so the
    // engine validates/canonicalizes the literal rather than packing bytes.
    registerType({"point", 16, 'd', 'p', TypeCategory::Geometric, false, -1, 0, false});
    registerType({"line", -1, 'd', 'p', TypeCategory::Geometric, false, -1, 96, false});
    registerType({"lseg", -1, 'd', 'p', TypeCategory::Geometric, false, -1, 128, false});
    registerType({"box", -1, 'd', 'p', TypeCategory::Geometric, false, -1, 128, false});
    registerType({"path", -1, 'd', 'p', TypeCategory::Geometric, false, -1, 4096, false});
    registerType({"polygon", -1, 'd', 'p', TypeCategory::Geometric, false, -1, 4096, false});
    registerType({"circle", -1, 'd', 'p', TypeCategory::Geometric, false, -1, 96, false});
}

void TypeRegistry::registerNetworkTypes() {
    registerType({"inet", 20, 'c', 'p', TypeCategory::Network, false, -1, 0, false});
    registerType({"cidr", 20, 'c', 'p', TypeCategory::Network, false, -1, 0, false});
    registerType({"macaddr", 6, 'c', 'p', TypeCategory::Network, false, -1, 0, false});
    registerType({"macaddr8", 8, 'c', 'p', TypeCategory::Network, false, -1, 0, false});
}

void TypeRegistry::registerBitTypes() {
    registerType({"bit", -1, 'c', 'p', TypeCategory::BitString, true, 1, 8388608, false});
    registerType({"bit varying", -1, 'c', 'p', TypeCategory::BitString, true, -1, 8388608, false},
                 {"varbit"});
}

void TypeRegistry::registerTextSearchTypes() {
    registerType({"tsvector", -1, 'i', 'x', TypeCategory::TextSearch, false, -1, 65535, false});
    registerType({"tsquery", -1, 'i', 'x', TypeCategory::TextSearch, false, -1, 65535, false});
}

void TypeRegistry::registerUuidTypes() {
    registerType({"uuid", 16, 'c', 'p', TypeCategory::UUID, false, -1, 0, false});
}

void TypeRegistry::registerXmlJsonTypes() {
    registerType({"xml", -1, 'i', 'x', TypeCategory::XML, false, -1, 65535, false});
    registerType({"json", -1, 'i', 'x', TypeCategory::JSON, false, -1, 65535, false});
    registerType({"jsonb", -1, 'i', 'x', TypeCategory::JSON, false, -1, 65535, false});
    registerType({"jsonpath", -1, 'i', 'x', TypeCategory::JSONPath, false, -1, 65535, false});
}

void TypeRegistry::registerRangeTypes() {
    registerType({"int4range", -1, 'i', 'x', TypeCategory::Range, false, -1, 64, false});
    registerType({"int8range", -1, 'd', 'x', TypeCategory::Range, false, -1, 64, false});
    registerType({"numrange", -1, 'i', 'x', TypeCategory::Range, false, -1, 128, false});
    registerType({"tsrange", -1, 'd', 'x', TypeCategory::Range, false, -1, 64, false});
    registerType({"tstzrange", -1, 'd', 'x', TypeCategory::Range, false, -1, 64, false});
    registerType({"daterange", -1, 'i', 'x', TypeCategory::Range, false, -1, 64, false});
}

void TypeRegistry::registerEnumCompositeDomainPseudoTypes() {
    // ENUM 作为伪基类型，真实 ENUM 值列表由 Column.enumValues 承载
    registerType({"enum", 4, 'i', 'p', TypeCategory::Enum, false, -1, 0, false});

    // 复合 / 域 / 伪类型占位
    registerType({"record", -1, 'd', 'x', TypeCategory::Composite, false, -1, 65535, false});
    registerType({"anyelement", -1, 'i', 'p', TypeCategory::Pseudo, false, -1, 0, false});
    registerType({"anyarray", -1, 'i', 'p', TypeCategory::Pseudo, false, -1, 0, false});
    registerType({"anynonarray", -1, 'i', 'p', TypeCategory::Pseudo, false, -1, 0, false});
    registerType({"anyenum", -1, 'i', 'p', TypeCategory::Pseudo, false, -1, 0, false});
    registerType({"anyrange", -1, 'i', 'p', TypeCategory::Pseudo, false, -1, 0, false});
    registerType({"void", 0, 'i', 'p', TypeCategory::Pseudo, false, -1, 0, false});
    registerType({"trigger", 4, 'i', 'p', TypeCategory::Pseudo, false, -1, 0, false});
}

} // namespace dbms
