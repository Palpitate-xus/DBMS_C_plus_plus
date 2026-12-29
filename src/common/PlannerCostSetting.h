#pragma once

#include "common/Config.h"
#include "common/SessionSetting.h"
#include <cerrno>
#include <cctype>
#include <cmath>
#include <cstdlib>
#include <locale>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <type_traits>

namespace dbms {

struct PlannerOverrides {
    std::optional<double> seqPageCost, randomPageCost, cpuTupleCost, cpuIndexTupleCost, cpuOperatorCost;
    std::optional<bool> enableNestloop, enableHashJoin, enableMergeJoin;
};

// Use the same typed slot for a setting's SQL spelling and its legacy alias.
template<class Visit>
bool visitPlannerSetting(std::string_view name, Visit visit) {
    if (name == "seq_page_cost") visit(&PlannerOverrides::seqPageCost, &Config::seqPageCost);
    else if (name == "random_page_cost") visit(&PlannerOverrides::randomPageCost, &Config::randomPageCost);
    else if (name == "cpu_tuple_cost") visit(&PlannerOverrides::cpuTupleCost, &Config::cpuTupleCost);
    else if (name == "cpu_index_tuple_cost") visit(&PlannerOverrides::cpuIndexTupleCost, &Config::cpuIndexTupleCost);
    else if (name == "cpu_operator_cost") visit(&PlannerOverrides::cpuOperatorCost, &Config::cpuOperatorCost);
    else if (name == "enable_nestloop") visit(&PlannerOverrides::enableNestloop, &Config::enableNestloop);
    else if (name == "enable_hashjoin" || name == "enable_hash_join")
        visit(&PlannerOverrides::enableHashJoin, &Config::enableHashJoin);
    else if (name == "enable_mergejoin" || name == "enable_merge_join")
        visit(&PlannerOverrides::enableMergeJoin, &Config::enableMergeJoin);
    else return false;
    return true;
}

inline bool isPlannerSetting(std::string_view name) {
    return visitPlannerSetting(name, [](auto, auto) {});
}

inline std::optional<double> parsePlannerValue(const std::string& text, double) {
    char* end = nullptr;
    errno = 0;
    const auto number = std::strtod(text.c_str(), &end);
    if (end == text.c_str() || errno == ERANGE || !std::isfinite(number) || number < 0)
        return std::nullopt;
    while (*end && std::isspace(static_cast<unsigned char>(*end))) ++end;
    if (end != text.data() + text.size()) return std::nullopt;
    return number;
}

inline std::optional<bool> parsePlannerValue(const std::string& text, bool) {
    std::string value(text);
    for (auto& ch : value)
        if (ch >= 'A' && ch <= 'Z') ch = static_cast<char>(ch - 'A' + 'a');
    if (value.empty() || value == "o") return std::nullopt;
    for (const std::string_view word : {"true", "yes", "on", "1"})
        if (word.substr(0, value.size()) == value) return true;
    for (const std::string_view word : {"false", "no", "off", "0"})
        if (word.substr(0, value.size()) == value) return false;
    return std::nullopt;
}

inline std::string formatPlannerValue(bool value) { return value ? "on" : "off"; }
inline std::string formatPlannerValue(double value) {
    std::ostringstream out;
    out.imbue(std::locale::classic());
    out << value;
    return out.str();
}

class SessionPlannerSettings : public SessionSetting<PlannerOverrides> {
    PlannerOverrides startup_;

    template<class T>
    T effective(std::optional<T> PlannerOverrides::*slot, T fallback) const {
        return (get().*slot).value_or((startup_.*slot).value_or(fallback));
    }
public:
    bool setStartup(std::string_view name, const std::string& text) {
        bool valid = false;
        visitPlannerSetting(name, [&](auto slot, auto field) {
            using T = std::decay_t<decltype(std::declval<Config>().*field)>;
            const auto parsed = parsePlannerValue(text, T{});
            if (parsed) {
                startup_.*slot = parsed;
                valid = true;
            }
        });
        return valid;
    }

    // Only the named setting is changed. A nonlocal SET made after SET
    // LOCAL must not make another key's temporary value survive COMMIT.
    bool set(std::string_view name, const Config& config, const std::optional<std::string>& text,
             bool fromCurrent, bool local, bool validateOnly) {
        bool valid = false;
        visitPlannerSetting(name, [&](auto slot, auto field) {
            auto value = std::optional{config.*field};
            if (fromCurrent) value = effective(slot, config.*field);
            else if (!text) value.reset();
            else {
                value = parsePlannerValue(*text, config.*field);
                if (!value) return;
            }
            valid = true;
            if (!validateOnly) update([&](PlannerOverrides& target) { target.*slot = value; }, local);
        });
        return valid;
    }

    std::optional<std::string> show(std::string_view name, const Config& config) const {
        std::optional<std::string> result;
        visitPlannerSetting(name, [&](auto slot, auto field) {
            result = formatPlannerValue(effective(slot, config.*field));
        });
        return result;
    }

    template<class Model>
    void applyTo(Model& model) const {
        model.seqPageCost = effective(&PlannerOverrides::seqPageCost, model.seqPageCost);
        model.randomPageCost = effective(&PlannerOverrides::randomPageCost, model.randomPageCost);
        model.cpuTupleCost = effective(&PlannerOverrides::cpuTupleCost, model.cpuTupleCost);
        model.cpuIndexTupleCost = effective(&PlannerOverrides::cpuIndexTupleCost, model.cpuIndexTupleCost);
        model.cpuOperatorCost = effective(&PlannerOverrides::cpuOperatorCost, model.cpuOperatorCost);
        model.enableNestloop = effective(&PlannerOverrides::enableNestloop, model.enableNestloop);
        model.enableHashJoin = effective(&PlannerOverrides::enableHashJoin, model.enableHashJoin);
        model.enableMergeJoin = effective(&PlannerOverrides::enableMergeJoin, model.enableMergeJoin);
    }
};

} // namespace dbms
