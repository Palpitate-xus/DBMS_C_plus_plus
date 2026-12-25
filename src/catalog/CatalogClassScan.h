#pragma once

#include "catalog/SystemCatalogRows.h"
#include "catalog/TypeCatalogScan.h"
#include "parser/parser.h"
#include "expression/ExprEvaluator.h"
#include "expression/NameComparison.h"

namespace dbms {

struct ClassNameFilter {
    // Empty keys request an ordinary scan. Unqualified user-defined casts
    // must run with the original row, even if they have a builtin spelling.
    std::vector<std::string> keys;
    bool checkText = false;
    bool checkName = false;

    bool usable(const CatalogManager::MetadataSnapshot& metadata) const {
        if (keys.empty()) return false;
        if (!checkText && !checkName) return true;
        // Be conservative across changes to search_path during evaluation.
        return std::none_of(metadata.types.begin(), metadata.types.end(), [&](const auto& type) {
            return (checkName && type.typname == "name" && type.oid != 19) ||
                   (checkText && type.typname == "text" && type.oid != 25);
        });
    }
};

namespace class_scan_detail {
using pg_name::ListType;

struct Operand {
    const Expr* expression;
    ListType cast;
};

// Only a single, unmodified builtin cast is reversible here. Do not
// evaluate user expressions or infer lookup keys from the SQL text.
inline Operand operand(const Expr* expression, ClassNameFilter& filter) {
    if (!expression || expression->preparedSubquery) return {};
    std::string spelling;
    if (const auto* cast = dynamic_cast<const CastExpr*>(expression)) {
        if (!cast->typeMods.empty() || cast->implicit) return {};
        spelling = cast->typeName;
        expression = cast->operand.get();
    } else if (const auto* cast = dynamic_cast<const BinaryOpExpr*>(expression); cast && cast->op == "::") {
        const auto* target = dynamic_cast<const LiteralExpr*>(cast->right.get());
        if (!target || target->preparedSubquery) return {};
        spelling = target->value;
        expression = cast->left.get();
    } else {
        return {expression, ListType::Unknown};
    }
    const auto type = SQLParser::toLower(spelling);
    if (type == "text") filter.checkText = true;
    if (type == "name") filter.checkName = true;
    std::string_view target(type);
    constexpr std::string_view prefix = "pg_catalog.";
    if (target.substr(0, prefix.size()) == prefix) target.remove_prefix(prefix.size());
    const auto id = pg_name::listType(target);
    if (id == ListType::Unknown || id == ListType::Unsupported) return {};
    return {expression, id};
}

inline bool byteComparison(const PredicateCollationBinding& binding) {
    return !binding.indeterminate && !binding.selected.usesSystemLocale &&
           binding.selected.comparisonName == "C";
}

} // namespace class_scan_detail

// Only the leading test can exclude a source row without skipping earlier
// errors or volatile expressions. Keep the executor's original predicate.
inline ClassNameFilter catalogNameFilter(const PreparedQuery::SourceRange& range,
        int16_t attribute, std::string_view fieldName) {
    using namespace class_scan_detail;
    const auto* select = dynamic_cast<const SelectStmt*>(range.owner);
    if (!select || range.source != select->fromClause.get()) return {};
    const auto* predicate = dynamic_cast<const BinaryOpExpr*>(select->whereClause.get());
    while (predicate && !predicate->preparedSubquery &&
           (predicate->op == "AND" || predicate->op == "and"))
        predicate = dynamic_cast<const BinaryOpExpr*>(predicate->left.get());
    if (!predicate || predicate->preparedSubquery || predicate->comparison ||
        predicate->rowComparison || predicate->arrayConcat) return {};
    const bool list = predicate->op == "IN" || predicate->op == "in";
    if (!list && predicate->op != "=") return {};
    if (predicate->predicateCollation && !byteComparison(*predicate->predicateCollation)) return {};
    if (!std::all_of(predicate->predicateListCollations.begin(), predicate->predicateListCollations.end(),
                     byteComparison)) return {};

    const auto relname = [&](const Expr* expression) {
        const auto* column = dynamic_cast<const ColumnRefExpr*>(expression);
        if (!column || !column->binding || column->preparedSubquery ||
            column->generatedRead || column->generatedBaseDeclaration) return false;
        const auto& binding = *column->binding;
        if (binding.scopeDepth || binding.mergedUsing || binding.sourceOrdinal != range.ordinal ||
            binding.typeOid != 19 || binding.columnOrdinal >= range.columns.size()) return false;
        const auto& field = range.columns[binding.columnOrdinal];
        return field.physicalAttributeNumber == attribute && field.typeOid == 19 && field.name == fieldName;
    };

    ClassNameFilter filter;
    auto column = operand(predicate->left.get(), filter);
    const Expr* input = predicate->right.get();
    if (!list && !relname(column.expression)) {
        column = operand(input, filter);
        input = predicate->left.get();
    }
    if (!relname(column.expression) || column.cast == ListType::Name) return {};
    const auto columnType = column.cast == ListType::Unknown ? ListType::Name : column.cast;
    const auto* items = list ? dynamic_cast<const RowExpr*>(input) : nullptr;
    if (list && (!items || items->preparedSubquery || items->elements.empty())) return {};
    const auto count = items ? items->elements.size() : 1;
    auto common = columnType;
    for (size_t i = 0; i < count; ++i) {
        auto value = operand(items ? items->elements[i].get() : input, filter);
        const auto* literal = pg_name::unknownString(value.expression);
        if (!literal) return {}; // NULL may still demand a later AND term.
        auto key = ExprEvaluator{}.eval(literal, RowContext{}).value;
        if (value.cast == ListType::Name ||
            (value.cast == ListType::Unknown && columnType == ListType::Name))
            key.resize(pg_name::clip(key).size());
        common = pg_name::mergeListType(common, value.cast);
        filter.keys.push_back(std::move(key));
    }
    if (count > 1) {
        // A multi-item literal list is converted to a common array type.
        if (common == ListType::Name)
            for (auto& key : filter.keys) key.resize(pg_name::clip(key).size());
        std::sort(filter.keys.begin(), filter.keys.end());
        filter.keys.erase(std::unique(filter.keys.begin(), filter.keys.end()), filter.keys.end());
    }
    return filter;
}

inline ClassNameFilter classNameFilter(const PreparedQuery::SourceRange& range) {
    if (range.relationSchema != "pg_catalog" || range.relationName != "pg_class") return {};
    return catalogNameFilter(range, 2, "relname");
}

namespace system_catalog {
inline std::vector<std::vector<ExprValue>> classRows(const CatalogManager::DeclarationSnapshot& snapshot,
        std::optional<Oid> relation = {}, const ClassNameFilter& filter = {}) {
    validateRead(snapshot,1259,"pg_class",83,273,class_catalog::fields,31);
    std::vector<std::vector<ExprValue>> rows;
    const auto append = [&](const auto& positions) {
        rows.reserve(positions.size());
        for (auto index : positions) rows.push_back(classCells(snapshot.relations[index]));
    };
    if (relation) {
        append(snapshot.relationPositions(*relation));
    } else if (!filter.usable(snapshot)) {
        rows.reserve(snapshot.relations.size());
        for (const auto& row : snapshot.relations) rows.push_back(classCells(row));
    } else if (filter.keys.size() == 1) {
        append(snapshot.relationPositions(filter.keys.front()));
    } else {
        // Keys are distinct, and each relation has exactly one name.
        // Restore source order for downstream filters and LIMIT.
        std::vector<size_t> positions;
        for (const auto& key : filter.keys) {
            const auto& hits = snapshot.relationPositions(key);
            positions.insert(positions.end(), hits.begin(), hits.end());
        }
        std::sort(positions.begin(), positions.end());
        append(positions);
    }
    return rows;
}
} // namespace system_catalog

} // namespace dbms
