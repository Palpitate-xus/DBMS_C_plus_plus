#pragma once

#include "expression/ExprEvaluator.h"

namespace dbms {

// Bound field input information. A record uses the catalog's actual field
// declaration and the existing atomic type conversions, not inferred text
// types or the looser legacy heap normalization.
struct NamedRecordInputPlan {
    struct Field {
        std::shared_ptr<const NamedRecordInputPlan> record;
        DatumTypePtr recordArray;
        std::optional<std::vector<std::string>> enumLabels;
        std::string inputType, resultType;
        size_t characterLimit = 0;
    };
    std::shared_ptr<const CompoundDatum> recordMetadata;
    std::vector<Field> fields;
    bool literalInputAvailable = true;
};

struct NamedRecordInputCast final : CastExpr {
    std::shared_ptr<const NamedRecordInputPlan> inputPlan;
    DatumTypePtr arrayDeclaration;
    std::optional<ExprValue> convertedLiteral;
};

inline DatumTypePtr namedRecordArrayElement(const DatumTypePtr& array) {
    if (!array || array->kind != DatumKind::Array || !array->actualOid ||
        array->actualOid != array->codecOid || !array->arrayElement) return {};
    const auto& element = array->arrayElement;
    return element->kind == DatumKind::Record && element->actualOid && element->actualOid != 2249 &&
        element->actualOid == element->codecOid && !element->qualifiedScalarName.empty() ? element : DatumTypePtr{};
}

inline constexpr std::string_view namedRecordArrayComparison = "named-record-array:";
inline bool isNamedRecordArrayComparison(const QueryComparisonBinding& binding) {
    return binding.identity.rfind(namedRecordArrayComparison, 0) == 0;
}

} // namespace dbms
