#pragma once

#include "parser/ast.h"
#include "parser/parser.h"
#include "utils/interval_type.h"

namespace dbms {

// Only the execution-private copy owns a resolved target. The parser tree
// can be reused with another search path or a different catalog snapshot.
// Neither the operand nor its conversion result is cached here.
template<class Syntax>
struct PreparedCast final : Syntax {
    std::string spelling;
    std::string inputType;
};

// CAST syntax stores the modifier list separately. Keep the original
// spelling for conversions that also inspect the declaration syntax.
inline std::string castInputSpelling(const CastExpr& cast) {
    std::string spelling = cast.typeName;
    const bool arrayTarget = spelling.size() >= 2 && spelling.compare(spelling.size() - 2, 2, "[]") == 0;
    if (!cast.typeMods.empty()) {
        if (arrayTarget) spelling.resize(spelling.size() - 2);
        std::vector<std::string> modifiers;
        for (size_t i = 0; i < cast.typeMods.size(); ++i) {
            std::string modifier = cast.typeMods[i];
            if ((modifier == "+" || modifier == "-") &&
                i + 1 < cast.typeMods.size()) {
                modifier += cast.typeMods[++i];
            }
            if (modifier != ",") modifiers.push_back(std::move(modifier));
        }
        if (SQLParser::toLower(spelling) == "interval") {
            spelling = interval_type_detail::render(spelling, modifiers);
        } else {
            spelling += "(";
            for (size_t i = 0; i < modifiers.size(); ++i) {
                if (i) spelling += ",";
                spelling += modifiers[i];
            }
            spelling += ")";
        }
        if (arrayTarget) spelling += "[]";
    }
    return spelling;
}

} // namespace dbms
