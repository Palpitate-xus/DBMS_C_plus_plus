#pragma once

#include "commands/TableManage.h"
#include "expression/CompoundValueOps.h"

namespace dbms::compound_value_detail {

inline std::vector<DatumArrayDimension> flatDimensions(const sql_array_text::FlatArray& source) {
    std::vector<DatumArrayDimension> result;
    result.reserve(source.dimensions.size());
    for (const auto& dimension : source.dimensions) result.push_back({dimension.length, dimension.lower});
    return result;
}

// Only a value carrying its actual stored declaration can be decoded here.
// The caller can put the materialized comparison keys in a bounded sort run.
inline bool decodeStoredRecordArrayKey(const ExprValue& value, CompoundDatum& result) {
    const auto element = storedRecordArrayElement(value);
    if (!element || value.isNull || owningElements(value)) return false;
    const auto source = sql_array_text::parseFlat(value.value);
    result.type = value.compound->type;
    result.arrayNullBitmap = source.hasNull ? std::optional<bool>(true) : value.compound->arrayNullBitmap;
    result.dimensions = flatDimensions(source);
    auto& items = result.arrayElements.emplace();
    items.reserve(source.elements.size());
    for (const auto& item : source.elements) {
        if ((items.size() & 127U) == 0) checkForQueryInterrupt();
        auto bytes = item.decode();
        items.emplace_back(element->qualifiedScalarName, bytes ? std::move(*bytes) : std::string{}, !bytes);
        stored_record_detail::load(items.back(), element);
    }
    return true;
}

inline void retainStoredRecordArrayKey(ExprValue& value) {
    CompoundDatum decoded;
    if (decodeStoredRecordArrayKey(value, decoded))
        value.compound = std::make_shared<CompoundDatum>(std::move(decoded));
}

} // namespace dbms::compound_value_detail
