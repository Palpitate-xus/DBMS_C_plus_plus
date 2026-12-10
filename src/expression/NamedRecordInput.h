#pragma once

#include "expression/ExprEvaluator.h"

namespace dbms {

// Bound field input information. A record uses the catalog's actual field
// declaration and the existing atomic type conversions, not inferred text
// types or the looser legacy heap normalization.
struct NamedRecordInputPlan {
    struct Field {
        std::shared_ptr<const NamedRecordInputPlan> record;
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
    std::optional<ExprValue> convertedLiteral;
};

} // namespace dbms
