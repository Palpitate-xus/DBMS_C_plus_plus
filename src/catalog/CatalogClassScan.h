#pragma once

#include "catalog/TypeCatalogScan.h"
#include "expression/ExprEvaluator.h"
#include "expression/NameComparison.h"

namespace dbms {

// Only the leading test can exclude a source row without skipping earlier
// errors or volatile expressions. Keep the executor's original predicate.
inline std::optional<std::string> classNameFilter(const PreparedQuery::SourceRange& range) {
    const auto* select = dynamic_cast<const SelectStmt*>(range.owner);
    if (!select || range.source != select->fromClause.get() ||
        range.relationSchema != "pg_catalog" || range.relationName != "pg_class") return {};
    const auto* predicate = dynamic_cast<const BinaryOpExpr*>(select->whereClause.get());
    while (predicate && !predicate->preparedSubquery &&
           (predicate->op == "AND" || predicate->op == "and"))
        predicate = dynamic_cast<const BinaryOpExpr*>(predicate->left.get());
    if (!predicate || predicate->op != "=" || predicate->preparedSubquery || predicate->comparison ||
        predicate->rowComparison || predicate->arrayConcat || !predicate->predicateListCollations.empty())
        return {};
    if (const auto& collation = predicate->predicateCollation) {
        if (collation->indeterminate || collation->selected.usesSystemLocale ||
            collation->selected.comparisonName != "C") return {};
    }
    const auto relname = [&](const Expr* expression) {
        const auto* column = dynamic_cast<const ColumnRefExpr*>(expression);
        if (!column || !column->binding || column->preparedSubquery ||
            column->generatedRead || column->generatedBaseDeclaration) return false;
        const auto& binding = *column->binding;
        if (binding.scopeDepth || binding.mergedUsing || binding.sourceOrdinal != range.ordinal ||
            binding.typeOid != 19 || binding.columnOrdinal >= range.columns.size()) return false;
        const auto& field = range.columns[binding.columnOrdinal];
        return field.physicalAttributeNumber == 2 && field.typeOid == 19 && field.name == "relname";
    };
    const auto* input = relname(predicate->left.get()) ? predicate->right.get() :
                        relname(predicate->right.get()) ? predicate->left.get() : nullptr;
    const auto* literal = pg_name::unknownString(input);
    if (!literal) return {};
    const auto value = ExprEvaluator{}.eval(literal, RowContext{});
    return std::string(pg_name::clip(value.value));
}

} // namespace dbms
