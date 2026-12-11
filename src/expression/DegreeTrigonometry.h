#ifndef DBMS_EXPRESSION_DEGREE_TRIGONOMETRY_H
#define DBMS_EXPRESSION_DEGREE_TRIGONOMETRY_H

#include <array>
#include <string_view>

namespace dbms {

inline constexpr std::array<std::string_view, 8> degreeTrigNames = {
    "sind", "cosd", "tand", "cotd", "asind", "acosd", "atand", "atan2d"
};

inline constexpr bool isDegreeTrigScalarName(std::string_view name) {
    for (const auto candidate : degreeTrigNames)
        if (candidate == name) return true;
    return false;
}

} // namespace dbms

#endif
