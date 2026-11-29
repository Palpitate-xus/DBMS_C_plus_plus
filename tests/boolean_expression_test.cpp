#include "Config.h"
#include "expression/expr_helper.h"

#include <cassert>
#include <iostream>
#include <map>
#include <string>

dbms::Config g_config;

int main() {
    const std::map<std::string, std::string> typeHints = {
        {"enabled", "boolean"},
    };
    std::string error;

    assert(dbms::ExprHelper::evalBool(
        "enabled = true", {{"enabled", "true"}}, typeHints, &error));
    assert(error.empty());
    assert(dbms::ExprHelper::evalBool(
        "enabled = true", {{"enabled", "t"}}, typeHints, &error));
    assert(!dbms::ExprHelper::evalBool(
        "enabled = true", {{"enabled", "false"}}, typeHints, &error));
    assert(dbms::ExprHelper::evalBool(
        "enabled = false", {{"enabled", "f"}}, typeHints, &error));
    assert(dbms::ExprHelper::evalBool(
        "enabled <> false", {{"enabled", "true"}}, typeHints, &error));
    assert(dbms::ExprHelper::evalBool(
        "enabled > false", {{"enabled", "true"}}, typeHints, &error));
    assert(error.empty());

    const std::string operands[] = {"TRUE", "FALSE", "NULL"};
    const std::map<std::string, std::string> truthTable = {
        {"IS TRUE", "tff"}, {"IS NOT TRUE", "ftt"},
        {"IS FALSE", "ftf"}, {"IS NOT FALSE", "tft"},
        {"IS UNKNOWN", "fft"}, {"IS NOT UNKNOWN", "ttf"},
    };
    for (const auto& [predicate, expected] : truthTable) {
        for (size_t i = 0; i < expected.size(); ++i) {
            const auto result = dbms::ExprHelper::evalString(operands[i] + " " + predicate, {});
            assert(result.ok && !result.isNull && result.value == expected.substr(i, 1));
        }
    }

    std::cout << "[BOOLEAN EXPRESSION] all passed\n";
    return 0;
}
