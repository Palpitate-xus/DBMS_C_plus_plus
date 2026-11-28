#pragma once

#include <locale>
#include <optional>
#include <stdexcept>
#include <string_view>

namespace dbms::collation {

// Resolve the database's default text locale once for a set of comparisons.
class DefaultTextLocale {
    std::optional<std::locale> locale_;

public:
    DefaultTextLocale() {
        try {
            locale_.emplace("en_US.UTF-8");
        } catch (const std::runtime_error&) {
            // The SQL default uses byte order when the locale is unavailable.
        }
    }

    int compareWeights(std::string_view left, std::string_view right) const {
        if (!locale_) return left.compare(right);
        const auto& coll = std::use_facet<std::collate<char>>(*locale_);
        const char* a = left.empty() ? "" : left.data();
        const char* b = right.empty() ? "" : right.data();
        return coll.compare(a, a + left.size(), b, b + right.size());
    }

    int compareDeterministic(std::string_view left, std::string_view right) const {
        const int order = compareWeights(left, right);
        return order ? order : left.compare(right);
    }
};

} // namespace dbms::collation
