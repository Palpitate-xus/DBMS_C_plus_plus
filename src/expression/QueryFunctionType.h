#pragma once

#include "expression/WindowFunctionType.h"

namespace dbms::query_function {

// Concrete pg_catalog declarations matter when a stored scalar competes
// with a window or aggregate. Polymorphic signatures (e.g. count(any))
// never hide an exact stored scalar of a concrete argument type.
inline bool numericInput(const std::string& type) {
    return type == "smallint" || type == "integer" || type == "bigint" ||
        type == "numeric" || type == "real" || type == "double precision";
}

enum class Aggregate { None, CollectArray, CollectJson, String, Bits, Numeric, Pair };

inline Aggregate aggregate(const std::string& name) {
    if (name == "array_agg") return Aggregate::CollectArray;
    if (name == "json_agg" || name == "jsonb_agg" ||
        name == "json_agg_strict" || name == "jsonb_agg_strict") return Aggregate::CollectJson;
    if (name == "string_agg") return Aggregate::String;
    if (name == "bit_and" || name == "bit_or" || name == "bit_xor") return Aggregate::Bits;
    if (name == "stddev" || name == "stddev_samp" || name == "stddev_pop" ||
        name == "variance" || name == "var_samp" || name == "var_pop") return Aggregate::Numeric;
    if (name == "corr" || name == "covar_pop" || name == "covar_samp" ||
        name == "regr_avgx" || name == "regr_avgy" || name == "regr_count" ||
        name == "regr_intercept" || name == "regr_r2" || name == "regr_slope" ||
        name == "regr_sxx" || name == "regr_sxy" || name == "regr_syy") return Aggregate::Pair;
    return Aggregate::None;
}

inline bool exactInput(const std::string& name, const std::vector<std::string>& args) {
    if (args.empty()) return window_function::kind(name) == window_function::Kind::Ranking || name == "count";
    if (args.size() == 2) {
        if (name == "string_agg") return args[0] == args[1] && (args[0] == "text" || args[0] == "bytea");
        return aggregate(name) == Aggregate::Pair && args[0] == "double precision" && args[1] == args[0];
    }
    if (args.size() != 1) return false;
    const auto& type = args.front();
    if (name == "ntile") return type == "integer";
    if (name == "sum" || name == "avg") return numericInput(type) || type == "interval" ||
        (name == "sum" && type == "money");
    if (name == "bool_and" || name == "bool_or" || name == "every") return type == "boolean";
    if (name == "min" || name == "max") {
        if (numericInput(type)) return true;
        for (const auto* declared : {"oid","date","time","timetz","money","timestamp","timestamptz",
                 "interval","text","record","character","tid","inet","pg_lsn","xid8","bytea"})
            if (type == declared) return true;
    }
    if (aggregate(name) == Aggregate::Numeric) return numericInput(type);
    return aggregate(name) == Aggregate::Bits &&
        (type == "integer" || type == "smallint" || type == "bigint" || type == "bit");
}

inline bool accepts(Aggregate kind, const std::vector<std::string>& inputs) {
    const size_t count = kind == Aggregate::String || kind == Aggregate::Pair ? 2 : 1;
    if (inputs.size() != count) return false;
    const auto& type = inputs.front();
    switch (kind) {
    case Aggregate::CollectJson:
        if (type == "unknown") throw DbError("42804", "could not determine polymorphic type because input has type unknown");
        return true;
    case Aggregate::CollectArray:
        if (type == "unknown") throw DbError("42725", "function array_agg(unknown) is not unique");
        return true;
    case Aggregate::String:
        return std::all_of(inputs.begin(), inputs.end(), [](const auto& t) {
            return t == "text" || t == "character varying" || t == "character" ||
                   t == "name" || t == "unknown";
        }) || std::all_of(inputs.begin(), inputs.end(), [](const auto& t) { return t == "bytea" || t == "unknown"; });
    case Aggregate::Numeric:
        return numericInput(type) || type == "unknown";
    case Aggregate::Pair:
        return std::all_of(inputs.begin(), inputs.end(), [](const auto& t) { return numericInput(t) || t == "unknown"; });
    case Aggregate::Bits:
        return type == "integer" || type == "smallint" || type == "bigint" || type == "bit" || type == "bit varying";
    case Aggregate::None:
        return false;
    }
    return false;
}
} // namespace dbms::query_function
