#include "catalog/InformationSchemaAttributes.h"
#include "catalog/FormatType.h"
#include "catalog/PgCollationCatalog.h"

#include <unordered_map>

namespace dbms::information_attributes {
namespace {

using Cells = std::vector<ExprValue>;

// Keep column numbers aligned with the view declaration. Unknown and
// inapplicable properties are SQL NULL, including for empty strings.
Cells nullRow() {
    Cells cells;
    cells.reserve(fields.size());
    for (const auto& field : fields) {
        const char* type = field.type == 19 ? "name" : field.type == 23 ? "integer" : "varchar";
        cells.emplace_back(type, "", true);
    }
    return cells;
}

void put(Cells& cells, size_t number, std::string value) {
    auto& cell = cells.at(number - 1);
    cell.value = std::move(value);
    cell.isNull = false;
}

void precision(Cells& cells, Oid type, int32_t mod) {
    const auto number = [&](size_t field, int32_t value) { put(cells, field, std::to_string(value)); };
    switch (type) {
        case 25: case 1042: case 1043:
            if (mod < 0) number(10, 1 << 30);
            else {
                if (mod < 4 || mod - 4 > INT32_MAX / 4)
                    throw DbError("XX001", "invalid character length modifier");
                number(9, mod - 4);
                number(10, (mod - 4) * 4); // UTF-8
            }
            break;
        case 1560: case 1562:
            if (mod >= 0) number(9, mod);
            break;
        case 20: case 21: case 23:
            number(17, type == 20 ? 64 : type == 21 ? 16 : 32);
            number(18, 2);
            number(19, 0);
            break;
        case 700: case 701:
            number(17, type == 700 ? 24 : 53);
            number(18, 2);
            break;
        case 1700:
            number(18, 10);
            // information_schema._pg_numeric_scale exposes the low 16
            // bits of the modifier, even for a declared negative scale.
            if (mod >= 4) {
                number(17, (mod - 4) >> 16);
                number(19, (mod - 4) & 0xffff);
            }
            break;
        case 1082:
            number(20, 0);
            break;
        case 1083: case 1114: case 1184: case 1266:
            number(20, mod < 0 ? 6 : mod);
            break;
        case 1186: {
            const int digits = mod & 0xffff;
            number(20, digits == interval_type_detail::fullPrecision ? 6 : digits);
            if (mod < 0) break;
            const auto* range = interval_type_detail::fields(mod >> 16);
            if (!range) throw DbError("XX001", "invalid interval field modifier");
            if (*range) {
                std::string label = range;
                if (digits != interval_type_detail::fullPrecision) label += type_display::modifier(digits);
                put(cells, 21, std::move(label));
            }
            break;
        }
    }
}

std::string dataType(const PgTypeRow& type) {
    if (type.typelem && type.typlen == -1) return "ARRAY";
    if (type.typnamespace != 11) return "USER-DEFINED";
    if (auto sql = type_display::sqlBuiltinName(type.oid, std::nullopt)) return *sql;
    return type_display::catalogName(type, std::nullopt);
}

} // namespace

std::vector<Cells> rows(const CatalogManager::DeclarationSnapshot& metadata,
                        const std::string& database, const ClassNameFilter& filter) {
    // Only standalone composites belong here. A table also has a row
    // type, but its columns belong in information_schema.columns.
    std::unordered_map<Oid, const PgClassRow*> owners;
    const auto add = [&](const PgClassRow& row) {
        if (row.relkind == 'c' && !owners.emplace(row.oid, &row).second)
            throw DbError("XX001", "duplicate composite type relation");
    };
    if (filter.usable(metadata)) {
        for (const auto& key : filter.keys)
            for (auto offset : metadata.relationPositions(key)) add(metadata.relations[offset]);
    } else {
        for (const auto& relation : metadata.relations) add(relation);
    }
    if (owners.empty()) return {};

    std::unordered_map<Oid, const PgTypeRow*> types;
    for (const auto& type : metadata.types) types.emplace(type.oid, &type);
    std::unordered_map<Oid, const std::string*> spaces;
    for (const auto& ns : metadata.namespaces) spaces.emplace(ns.oid, &ns.nspname);
    const auto space = [&](Oid oid) -> const std::string& {
        auto it = spaces.find(oid);
        if (it == spaces.end()) throw DbError("XX001", "missing composite field namespace");
        return *it->second;
    };

    std::vector<Cells> result;
    const auto empty = nullRow();
    for (const auto& attr : metadata.attributes) {
        if (attr.attnum <= 0 || attr.attisdropped) continue;
        const auto relation = owners.find(attr.attrelid);
        if (relation == owners.end()) continue;
        const auto& owner = *relation->second;
        const auto declared = types.find(attr.atttypid);
        if (declared == types.end()) throw DbError("XX001", "missing composite attribute type");
        const auto& type = *declared->second;
        auto cells = empty;
        put(cells, 1, database);
        put(cells, 2, space(owner.relnamespace));
        put(cells, 3, owner.relname);
        put(cells, 4, attr.attname);
        put(cells, 5, std::to_string(attr.attnum));
        const bool domain = type.typtype == 'd';
        put(cells, 7, attr.attnotnull || (domain && type.typnotnull) ? "NO" : "YES");
        put(cells, 8, dataType(type));
        precision(cells, domain ? type.typbasetype : type.oid, domain ? type.typtypmod : attr.atttypmod);
        if (attr.attcollation && attr.attcollation != 100) {
            const auto& all = collation_catalog::collations;
            const auto found = std::find_if(all.begin(), all.end(),
                [&](const auto& entry) { return entry.oid == attr.attcollation; });
            if (found == all.end()) throw DbError("XX001", "missing composite attribute collation");
            put(cells, 14, database);
            put(cells, 15, "pg_catalog");
            put(cells, 16, found->name);
        }
        put(cells, 23, database);
        put(cells, 24, space(type.typnamespace));
        put(cells, 25, type.typname);
        put(cells, 30, std::to_string(attr.attnum));
        put(cells, 31, "NO");
        result.emplace_back(std::move(cells));
    }
    return result;
}

} // namespace dbms::information_attributes
