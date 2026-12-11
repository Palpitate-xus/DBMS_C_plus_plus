#pragma once

#include <string_view>

namespace dbms {

// These SQL names share declaration routing and the NUMERIC input type.
// The binder still resolves their identity, signature and result type.
inline bool isNumericScaleScalarName(std::string_view name) {
    return name == "scale" || name == "min_scale" || name == "trim_scale";
}

} // namespace dbms
