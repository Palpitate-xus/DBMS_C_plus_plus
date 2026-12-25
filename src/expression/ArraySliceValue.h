#pragma once

#include "expression/ArrayUpdate.h"
#include "expression/ArrayDatumInput.h"
#include <array>

namespace dbms::array_slice_detail {

// A slice has a single receiver, even when individual axes omit the colon.
// The executor evaluates supplied upper bounds first, then lower bounds.
// A missing endpoint uses the source extent. A NULL expression yields NULL.
template<class Evaluate>
ExprValue fetch(const ExprValue& source, const ArraySliceBounds& bounds, Evaluate evaluate) {
    namespace values = compound_value_detail;
    const auto type = source.compound ? source.compound->type : DatumTypePtr{};
    const auto base = values::baseArrayDeclaration(type);
    const auto resultType = type && base != type && base->arrayElement
        ? values::storageElementType(ExprValue{}, *base->arrayElement) + "[]" : source.typeName;
    constexpr size_t maxRank = 6;
    if (bounds.axes.size() > maxRank) throw DbError("54000", "array has too many dimensions");
    if (source.isNull) return ExprValue(resultType, "", true);

    struct Range { int64_t lo = INT32_MIN, hi = INT32_MAX; };
    std::array<Range, maxRank> ranges{};
    bool null = false;
    for (bool upper : {true, false}) {
        size_t child = 0;
        for (size_t i = 0; i < bounds.axes.size(); ++i) {
            const auto& axis = bounds.axes[i];
            if (!axis.slice) ranges[i].lo = 1;
            if (upper ? axis.upper : axis.lower) {
                const auto index = child + (upper && axis.lower ? 1 : 0);
                const auto value = evaluate(bounds.elements.at(index).get());
                if (value) (upper ? ranges[i].hi : ranges[i].lo) = *value;
                else null = true;
            }
            child += axis.lower + axis.upper;
        }
    }
    if (null) return ExprValue(resultType, "", true);

    // Use typed children when present. Otherwise validate the stored text
    // once and keep spans so only selected elements need decoding.
    const auto* owned = values::owningElements(source);
    sql_array_text::FlatArray flat;
    std::vector<DatumArrayDimension> shape;
    if (owned) shape = source.compound->dimensions;
    else {
        flat = sql_array_text::parseFlat(source.value);
        for (const auto& dim : flat.dimensions) shape.push_back({dim.length, dim.lower});
    }
    const size_t count = values::elementCount(shape);
    if (count != (owned ? owned->size() : flat.elements.size()))
        throw DbError("XX000", "array slice lost its source dimensions");
    std::array<size_t, maxRank> strides{};
    size_t first = 0, stride = 1;
    if (bounds.axes.size() > shape.size()) shape.clear();
    for (size_t i = shape.size(); i-- > 0;) {
        auto& dim = shape[i];
        const auto lo = std::max<int64_t>(dim.lower, ranges[i].lo);
        const auto hi = std::min<int64_t>(int64_t(dim.lower) + dim.length - 1, ranges[i].hi);
        if (hi < lo) {
            shape.clear();
            break;
        }
        first += static_cast<size_t>(lo - dim.lower) * stride;
        strides[i] = stride;
        stride *= dim.length;
        dim = {static_cast<int32_t>(hi - lo + 1), 1};
    }

    std::vector<ExprValue> selected;
    selected.reserve(values::elementCount(shape));
    const auto record = values::storedRecordArrayElement(source);
    const auto canonical = common_type_detail::canonical(source.typeName);
    const auto element = record ? record->qualifiedScalarName :
        common_type_detail::array(canonical) ? canonical.substr(0, canonical.size() - 2) : "unknown";
    const auto collect = [&](const auto& self, size_t depth, size_t offset) -> void {
        for (int32_t i = 0; i < shape[depth].length; ++i, offset += strides[depth]) {
            if (depth + 1 < shape.size()) {
                self(self, depth + 1, offset);
                continue;
            }
            if ((selected.size() & 1023U) == 0) checkForQueryInterrupt();
            if (owned) {
                selected.push_back(owned->at(offset));
                continue;
            }
            auto text = flat.elements.at(offset).decode();
            if (text && element == "record")
                throw DbError("0A000", "input of anonymous composite types is not implemented");
            auto& cell = selected.emplace_back(element, text ? std::move(*text) : std::string{}, !text);
            if (offset < source.elementOids.size()) cell.objectOid = source.elementOids[offset];
            if (record) stored_record_detail::load(cell, record);
            cell.collation = source.collation;
        }
    };
    if (!shape.empty()) collect(collect, 0, first);
    std::optional<bool> bitmap;
    if (owned) bitmap = values::bitmap(source);
    else if (flat.hasNull) bitmap = true;
    else if (source.compound) bitmap = source.compound->arrayNullBitmap;
    ExprValue result(resultType, values::render(selected, shape));
    result.collation = source.collation;
    result.collationUsesSystemLocale = source.collationUsesSystemLocale;
    values::attach(result, std::move(selected), std::move(shape), base, bitmap, true);
    return result;
}

} // namespace dbms::array_slice_detail
