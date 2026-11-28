#pragma once

#include "expression/common_type.h"
#include "expression/expr_helper.h"

namespace dbms::window_function {

enum class Kind { None, Ranking, Offset, Value, Nth, Buckets };

inline Kind kind(const std::string& name) {
    if (name == "row_number" || name == "rank" || name == "dense_rank" ||
        name == "percent_rank" || name == "cume_dist") return Kind::Ranking;
    if (name == "lag" || name == "lead") return Kind::Offset;
    if (name == "first_value" || name == "last_value") return Kind::Value;
    if (name == "nth_value") return Kind::Nth;
    if (name == "ntile") return Kind::Buckets;
    return Kind::None;
}

// Resolve the value function's declaration without inspecting its OVER
// clause. The caller owns namespace resolution and the expression context.
inline std::optional<std::string> resultType(Kind role, const std::string& name,
    const FunctionCallExpr& call, const std::string& database, StorageEngine* engine) {
    if (role == Kind::None || !call.namedArgs.empty()) return std::nullopt;
    const auto input = [&](size_t i) {
        return ExprHelper::inferParsedInputType(call.args[i].get(), {}, database, engine);
    };
    const auto integer = [&](size_t i) {
        const auto* argument = call.args[i].get();
        if (const auto* literal = dynamic_cast<const LiteralExpr*>(argument)) {
            if (literal->typeName.empty() && !literal->preparedSubquery &&
                (literal->value == "null" || (!literal->value.empty() &&
                 literal->value.front() == '\''))) return true;
        }
        const auto type = ExprHelper::canonicalResultTypeName(
            ExprHelper::inferParsedResultType(argument, {}, database, engine));
        return type == "smallint" || type == "integer";
    };
    const size_t n = call.args.size();
    const bool matches =
        (role == Kind::Ranking && n == 0) ||
        (role == Kind::Offset && n >= 1 && n <= 3 && (n == 1 || integer(1))) ||
        (role == Kind::Value && n == 1) ||
        (role == Kind::Nth && n == 2 && integer(1)) ||
        (role == Kind::Buckets && n == 1 && integer(0));
    if (!matches) return std::nullopt;
    if (!call.hasOver) throw DbError("42809", "window function " + name + " requires an OVER clause");
    if (call.filter) throw DbError("0A000", "FILTER is not implemented for non-aggregate window functions");
    if (call.distinct) throw DbError("0A000", "DISTINCT is not implemented for window functions");
    if (role == Kind::Ranking)
        return name == "percent_rank" || name == "cume_dist" ? "double precision" : "bigint";
    if (role == Kind::Buckets) return "integer";
    if (role == Kind::Offset) {
        std::vector<std::string> inputs{input(0)};
        if (n < 3 && common_type_detail::canonical(inputs.front()) == "unknown")
            throw DbError("42804", "could not determine polymorphic type because input has type unknown");
        if (n == 3) inputs.push_back(input(2));
        try { return selectCommonType(inputs, name); }
        catch (const DbError& error) {
            if (error.sqlState() != "42804" && error.sqlState() != "42846") throw;
            throw DbError("42883", "function does not exist: " +
                (call.schema.empty() ? call.funcName : call.schema + "." + call.funcName));
        }
    }
    return ExprHelper::canonicalResultTypeName(
        ExprHelper::inferParsedResultType(call.args.front().get(), {}, database, engine));
}
} // namespace dbms::window_function
