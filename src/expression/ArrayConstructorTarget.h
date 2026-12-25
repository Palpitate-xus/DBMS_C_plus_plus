#pragma once

#include "parser/parser.h"
#include "catalog/FormatType.h"
#include "expression/array_type.h"

namespace dbms::array_detail {

// Keep the declaration used to construct each value separate from the base
// type used to check whether an explicit element cast exists. An array of
// domains has its own array OID, and checks apply to each element, not the
// container. Preserve the original cast's typmods for the outer conversion.
struct ConstructorDomain {
    std::string base;
    std::string input;
};

inline ConstructorDomain bindConstructorElement(ArrayExpr& array, const DatumTypePtr& target) {
    if (!target || target->kind != DatumKind::Array || target->actualOid != target->codecOid ||
        !target->arrayElement) return {};
    const auto& element = *target->arrayElement;
    if (element.kind != DatumKind::Scalar || element.enumType) return {};
    const auto* base = type_display::builtinRow(element.codecOid);
    if (!base || base->typnamespace != 11 || base->typtype != 'b') return {};
    if (element.actualOid != element.codecOid && !element.qualifiedScalarName.empty()) {
        array.elementType = element.qualifiedScalarName;
        // Literal checking must use the codec already chosen for the
        // domain. Looking up bare text or uuid again could run a different
        // domain's constraints while validating an unrelated constant.
        return {ExprHelper::canonicalResultTypeName(base->typname),
                "pg_catalog." + SQLParser::quoteIdentifier(base->typname)};
    }
    // These SQL grammar names cannot be shadowed by a different search_path.
    if (element.actualOid == element.codecOid && base->typarray == target->actualOid &&
        (base->oid == 20 || base->oid == 21 || base->oid == 23 ||
         base->oid == 700 || base->oid == 701 || base->oid == 1700))
        array.elementType = ExprHelper::canonicalResultTypeName(base->typname);
    return {};
}

// Nested constructors and elements that were already cast to the
// destination domain carry its identity. Use their base only for checking
// compatibility. The expression still returns the original typed value.
inline void useConstructorBase(std::vector<std::string>& inputs,
                               const std::string& element, const std::string& base) {
    if (base.empty()) return;
    for (auto& input : inputs) {
        if (input == element) input = base;
        else if (isArray(input) && elementType(input) == element) input = base + "[]";
    }
}

} // namespace dbms::array_detail
