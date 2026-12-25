#pragma once

#include "expression/ArrayUpdate.h"
#include "expression/ArrayDatumInput.h"
#include "common/CharacterColumn.h"
#include "commands/TableManage.h"

namespace dbms::array_write_detail {

struct Range {
    int64_t lower = 0;
    int64_t upper = 0;
    size_t length() const {
        if (upper < lower) throw DbError("2202E", "upper bound cannot be less than lower bound");
        if (upper >= INT32_MAX || upper - lower >= INT32_MAX)
            throw DbError("54000", "array bound or size exceeds the maximum allowed");
        return static_cast<size_t>(upper - lower + 1);
    }
};

// PostgreSQL stores the supplied slice in row-major order. Only its
// cardinality matters, not its rank or lower bounds. A missing trailing
// dimension on the left denotes the entire corresponding dimension.
inline void replace(std::vector<ExprValue>& items, std::vector<DatumArrayDimension>& dims,
                    const std::vector<Range>& ranges, std::vector<ExprValue> source) {
    size_t required = 1;
    for (const auto& range : ranges) {
        // Creating a new array from fully specified bounds permits a
        // zero-sized dimension. Existing arrays reject reversed bounds.
        if (dims.empty() && range.upper < range.lower) {
            if (range.upper + 1 < range.lower)
                throw DbError("54000", "negative array dimension");
            required = 0;
            continue;
        }
        const size_t width = range.length();
        if (required > (character_column::maxVarlenaBytes / sizeof(uint64_t)) / width) throw DbError("54000", "array size exceeds the maximum allowed");
        required *= width;
    }
    if (!required) return;
    if (required > source.size()) throw DbError("2202E", "source array too small");
    if (dims.empty()) {
        for (const auto& range : ranges)
            dims.push_back({static_cast<int32_t>(range.length()), static_cast<int32_t>(range.lower)});
        source.resize(required);
        items = std::move(source);
        return;
    }

    if (dims.size() == 1) {
        auto& dim = dims.front();
        const Range enlarged{std::min<int64_t>(dim.lower, ranges.front().lower),
            std::max<int64_t>(int64_t(dim.lower) + dim.length - 1, ranges.front().upper)};
        const size_t count = enlarged.length();
        if (count > character_column::maxVarlenaBytes / sizeof(ExprValue))
            throw DbError("54000", "array assignment exceeds the maximum allocation size");
        if (count != items.size()) {
            // Gaps are structural NULLs, not inputs to the element codec.
            std::vector<ExprValue> expanded(count);
            const size_t offset = dim.lower - enlarged.lower;
            for (size_t i = 0; i < count; ++i) {
                if ((i & 1023U) == 0) checkForQueryInterrupt();
                if (i >= offset && i - offset < items.size()) expanded[i] = std::move(items[i - offset]);
                else expanded[i].isNull = true;
            }
            items = std::move(expanded);
            dim = {static_cast<int32_t>(count), static_cast<int32_t>(enlarged.lower)};
        }
    }
    for (size_t i = 0; i < required; ++i) {
        if ((i & 1023U) == 0) checkForQueryInterrupt();
        size_t target = 0, stride = 1, remaining = i;
        for (size_t axis = dims.size(); axis-- > 0;) {
            const auto width = ranges[axis].length();
            target += (ranges[axis].lower - dims[axis].lower + remaining % width) * stride;
            stride *= dims[axis].length;
            remaining /= width;
        }
        items.at(target) = std::move(source[i]);
    }
}

// A single in-bounds edit of a plain integer or string needs only the
// selected token. The parser validates the complete shape and exposes spans
// into our private string. Keep domains, records and OID identities on the
// typed path and never mutate the OLD row held by the executor.
inline bool replaceToken(ExprValue& result, const DatumType& type,
                         const std::vector<Range>& ranges, const ExprValue& rhs) {
    const auto& elem = *type.arrayElement;
    if (result.isNull || type.actualOid != type.codecOid || elem.actualOid != elem.codecOid ||
        elem.kind != DatumKind::Scalar || !result.elementOids.empty()) return false;
    switch (elem.codecOid) {
        case 20: case 21: case 23: case 25: case 1042: case 1043: break;
        default: return false;
    }
    const auto flat = sql_array_text::parseFlat(result.value);
    if (flat.dimensions.size() != ranges.size()) return false;
    size_t offset = 0;
    for (size_t i = 0; i < ranges.size(); ++i) {
        const auto& dim = flat.dimensions[i];
        const auto index = ranges[i].lower - dim.lower;
        if (index < 0 || index >= dim.length) return false;
        offset = offset * dim.length + index;
    }
    const auto& token = flat.elements.at(offset);
    const size_t start = token.bytes.data() - result.value.data() - size_t(token.quoted);
    result.value.replace(start, token.bytes.size() + (token.quoted ? 2 : 0),
                         rhs.isNull ? "NULL" : sql_array_text::quote(rhs.value));
    result.compound.reset();
    return true;
}

template<class Eval>
ExprValue assign(const ArrayUpdate& update, Eval evaluate) {
    namespace values = compound_value_detail;
    if (!update.typeMetadata || !update.typeMetadata->arrayElement || update.elements.empty())
        throw DbError("XX000", "unbound array assignment");
    auto result = evaluate(update.elements.front().get());
    std::vector<DatumArrayDimension> dims;
    std::vector<ExprValue> items;
    size_t pos = 1;
    for (const auto& axes : update.writes) {
        const bool slice = ArrayUpdate::isSlice(axes);
        const auto bound = [&](const Expr* expression) -> int64_t {
            const auto value = evaluate(expression);
            if (value.isNull) throw DbError("22004", "array subscript in assignment must not be null");
            const auto subscript = value.asInt();
            if (subscript < INT32_MIN || subscript > INT32_MAX)
                throw DbError("22003", "array subscript out of integer range");
            return subscript;
        };
        std::vector<Range> ranges(axes.size());
        // Bound expressions are stored in lexical order, but execution
        // evaluates all upper subscripts before the lower ones.
        const size_t begin = pos;
        for (size_t i = 0; i < axes.size(); ++i) {
            if (axes[i].lower) ++pos;
            if (axes[i].upper) ranges[i].upper = bound(update.elements.at(pos++).get());
        }
        size_t lower = begin;
        for (size_t i = 0; i < axes.size(); ++i) {
            if (axes[i].lower) ranges[i].lower = bound(update.elements.at(lower++).get());
            if (axes[i].upper) ++lower;
            if (!axes[i].slice) ranges[i].lower = slice ? 1 : ranges[i].upper;
        }
        auto rhs = evaluate(update.elements.at(pos++).get());
        if (begin == 1 && !result.isNull) {
            if (!slice && update.writes.size() == 1 &&
                replaceToken(result, *update.typeMetadata, ranges, rhs)) return result;
            if (values::owningElements(result)) {
                dims = values::arrayDimensions(result);
                items = values::elements(result);
            } else {
                const auto parsed = sql_array_text::parse(result.value);
                dims = values::dimensions(parsed);
                items = values::textElements(result, parsed, dims);
            }
        }
        if (slice && rhs.isNull) continue;
        if (!dims.empty() && (axes.size() > dims.size() || (!slice && dims.size() != axes.size())))
            throw DbError("2202E", "wrong number of array subscripts");
        if (dims.empty()) {
            for (const auto& axis : axes)
                if (axis.slice && (!axis.lower || !axis.upper))
                    throw DbError("2202E", "array slice subscript must provide both boundaries");
        } else {
            ranges.resize(dims.size());
            for (size_t i = 0; i < dims.size(); ++i) {
                const auto last = int64_t(dims[i].lower) + dims[i].length - 1;
                if (i >= axes.size() || (axes[i].slice && !axes[i].lower)) ranges[i].lower = dims[i].lower;
                if (i >= axes.size() || !axes[i].upper) ranges[i].upper = last;
                if (dims.size() > 1 && (ranges[i].lower < dims[i].lower || ranges[i].upper > last))
                    throw DbError("2202E", "array subscript out of range");
            }
        }
        std::vector<ExprValue> source;
        if (slice) source = values::elements(rhs);
        else source.emplace_back(std::move(rhs));
        replace(items, dims, ranges, std::move(source));
    }
    result.isNull = false;
    result.value = values::render(items, dims);
    values::attach(result, std::move(items), std::move(dims), update.typeMetadata);
    return result;
}

} // namespace dbms::array_write_detail
