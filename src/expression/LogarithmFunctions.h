#pragma once

#include <string_view>

namespace dbms {

inline bool isLogarithmScalarName(std::string_view name) {
    return name == "ln" || name == "log" || name == "log10";
}

} // namespace dbms
