#pragma once

#include "catalog/PgIndexPredicate.h"
#include "commands/TableManage.h"
#include "expression/expr_helper.h"
#include "storage/StoredIntegerField.h"

#include <iterator>

namespace dbms::partial_btree {

using Values = StorageEngine::IntegerPartitionFilter;
using Constraints = std::map<size_t, Values>;
using Alternatives = std::vector<Constraints>;

inline Oid integerOid(std::string_view type) {
    if (type == "smallint") return 21;
    if (type == "integer") return 23;
    if (type == "bigint") return 20;
    return INVALID_OID;
}

inline Oid columnOid(const TableSchema& table, size_t ordinal) {
    const auto& column = table.cols[ordinal];
    if (column.isArray || column.isUnsigned || column.isVariableLength || column.generatedKind ||
        !column.domainName.empty() || !column.enumValues.empty()) return INVALID_OID;
    const auto type = ExprHelper::canonicalResultTypeName(column.dataType);
    if (type == "boolean" && column.dsize == 1 && column.storageCodec == Column::StorageCodec::Legacy)
        return 16;
    return storedSignedIntegerField(table, ordinal, type) ? integerOid(type) : INVALID_OID;
}

struct Atom {
    size_t column;
    Values values;
};

inline std::optional<size_t> columnOf(const Expr* input, const TableSchema& table, std::optional<size_t> source) {
    const auto* ref = dynamic_cast<const ColumnRefExpr*>(input);
    if (!ref || ref->preparedSubquery || ref->generatedRead || ref->generatedBaseDeclaration || ref->isWildcard)
        return {};
    if (!source) {
        if (!ref->schema.empty() || !ref->table.empty()) return {};
        for (size_t i = 0; i < table.len(); ++i)
            if (table.cols[i].dataName == ref->column && columnOid(table, i)) return i;
        return {};
    }
    const auto& bound = ref->binding;
    if (!bound || bound->sourceOrdinal != *source || bound->scopeDepth || bound->mergedUsing ||
        bound->columnOrdinal >= table.len() || !bound->typeMetadata ||
        table.cols[bound->columnOrdinal].dataName != ref->column) return {};
    const auto oid = columnOid(table, bound->columnOrdinal);
    if (!oid || bound->typeMetadata->actualOid != oid || bound->typeMetadata->codecOid != oid) return {};
    return bound->columnOrdinal;
}

inline std::optional<int64_t> booleanLiteral(const Expr* input) {
    const auto* literal = dynamic_cast<const LiteralExpr*>(input);
    if (!literal || literal->preparedSubquery || !literal->typeName.empty()) return {};
    const auto value = SQLParser::toLower(literal->value);
    if (value == "true") return 1;
    if (value == "false") return 0;
    return {};
}

inline bool junction(const BinaryOpExpr* binary, const char* op) {
    return binary && !binary->comparison && !binary->predicateCollation && !binary->rowComparison &&
        SQLParser::toLower(binary->op) == op;
}

inline std::optional<Atom> atom(const Expr* input, const TableSchema& table,
                                 std::optional<size_t> source, size_t depth = 0) {
    if (!input || input->preparedSubquery || depth >= 32) return {};
    if (const auto column = columnOf(input, table, source)) {
        if (columnOid(table, *column) == 16) return Atom{*column, {{{1, 1}}, false}};
        return {};
    }
    if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(input)) {
        const auto column = columnOf(unary->operand.get(), table, source);
        if (!column || unary->collationBinding) return {};
        if (unary->op == "IS NULL") return Atom{*column, {{}, true}};
        if (unary->op == "IS NOT NULL") return Atom{*column, {{{INT64_MIN, INT64_MAX}}, false}};
        if (SQLParser::toLower(unary->op) == "not" && columnOid(table, *column) == 16)
            return Atom{*column, {{{0, 0}}, false}};
        return {};
    }
    const auto* binary = dynamic_cast<const BinaryOpExpr*>(input);
    if (!binary || binary->predicateCollation || binary->rowComparison) return {};
    // A disjunction on one column still has a one-column set of true values.
    if (junction(binary, "and") || junction(binary, "or")) {
        auto left = atom(binary->left.get(), table, source, depth + 1);
        const auto right = atom(binary->right.get(), table, source, depth + 1);
        if (!left || !right || left->column != right->column) return {};
        if (junction(binary, "and")) left->values.intersect(right->values);
        else left->values.unite(right->values);
        return left;
    }
    const auto left = columnOf(binary->left.get(), table, source);
    const auto column = left ? left : columnOf(binary->right.get(), table, source);
    if (!column) return {};
    const auto* literal = left ? binary->right.get() : binary->left.get();
    const auto columnType = columnOid(table, *column);
    const auto value = columnType == 16 ? booleanLiteral(literal) : index_predicate::integerLiteral(literal);
    if (!value) return {};
    if (const auto& signature = binary->comparison) {
        const auto type = [&](const std::string& name) {
            return columnType == 16 ? name == "boolean" : integerOid(name) != INVALID_OID;
        };
        const auto comparison = binary->op == "!=" ? "<>" : binary->op;
        if (!signature->strict || signature->enumTypeOid || !signature->collation.empty() ||
            signature->collationUsesSystemLocale || !type(signature->leftType) || !type(signature->rightType) ||
            signature->identity != "builtin-comparison:" + comparison + "(" +
                signature->leftType + "," + signature->rightType + ")") return {};
    }
    auto op = binary->op;
    if (!left && !op.empty() && (op.front() == '<' || op.front() == '>') && op != "<>")
        op.front() = op.front() == '<' ? '>' : '<';
    auto values = Values::comparison(op, *value);
    if (!values) return {};
    return Atom{*column, std::move(*values)};
}

inline constexpr size_t maxAlternatives = 32;

inline void addConstraint(Constraints& facts, size_t column, const Values& values) {
    const auto [position, first] = facts.try_emplace(column, values);
    if (!first) position->second.intersect(values);
}

inline bool conjoin(Alternatives& left, const Alternatives& right) {
    if (left.size() * right.size() > maxAlternatives) return false;
    if (right.size() == 1) {
        for (auto& branch : left)
            for (const auto& [column, values] : right.front()) addConstraint(branch, column, values);
        return true;
    }
    Alternatives result;
    for (const auto& existing : left) {
        for (const auto& alternative : right) {
            result.push_back(existing);
            for (const auto& [column, values] : alternative) addConstraint(result.back(), column, values);
        }
    }
    left = std::move(result);
    return true;
}

inline std::optional<Alternatives> alternatives(const Expr* input, const TableSchema& table,
                                                size_t source, size_t depth = 0) {
    if (!input || input->preparedSubquery || depth >= 32) return {};
    if (const auto literal = booleanLiteral(input)) return *literal ? Alternatives(1) : Alternatives{};
    if (const auto field = atom(input, table, source))
        return Alternatives{{{field->column, field->values}}};
    const auto* binary = dynamic_cast<const BinaryOpExpr*>(input);
    const bool conjunction = junction(binary, "and");
    if (!conjunction && !junction(binary, "or")) return {};
    auto left = alternatives(binary->left.get(), table, source, depth + 1);
    auto right = alternatives(binary->right.get(), table, source, depth + 1);
    if (!left || !right) return {};
    if (conjunction) {
        if (!conjoin(*left, *right)) return {};
    } else {
        if (left->size() + right->size() > maxAlternatives) return {};
        left->insert(left->end(), std::make_move_iterator(right->begin()), std::make_move_iterator(right->end()));
    }
    return left;
}

inline bool restrictQuery(const Expr* input, const TableSchema& table, size_t source, Alternatives& known) {
    if (const auto literal = booleanLiteral(input)) {
        if (!*literal) known.clear();
        return true;
    }
    if (const auto field = atom(input, table, source)) {
        for (auto& branch : known) addConstraint(branch, field->column, field->values);
        return true;
    }
    const auto other = alternatives(input, table, source);
    return other && conjoin(known, *other);
}

inline std::optional<int64_t> fixedInteger(const Constraints& branch, size_t ordinal) {
    const auto position = branch.find(ordinal);
    if (position == branch.end() || position->second.matchesNull || position->second.intervals.size() != 1)
        return {};
    const auto [lower, upper] = position->second.intervals.front();
    return lower == upper ? std::optional<int64_t>(lower) : std::nullopt;
}

inline bool contains(const Values& required, const Values& known) {
    if (known.matchesNull && !required.matchesNull) return false;
    size_t i = 0;
    for (const auto& range : known.intervals) {
        while (i < required.intervals.size() && required.intervals[i].second < range.first) ++i;
        if (i == required.intervals.size() || required.intervals[i].first > range.first ||
            required.intervals[i].second < range.second) return false;
    }
    return true;
}

inline std::optional<bool> implies(const Expr* required, const TableSchema& table,
                                   const Constraints& known, size_t depth = 0) {
    if (!required || required->preparedSubquery || depth >= 32) return {};
    if (const auto literal = booleanLiteral(required)) return *literal != 0;
    if (const auto field = atom(required, table, {})) {
        const auto found = known.find(field->column);
        return found != known.end() && contains(field->values, found->second);
    }
    const auto* binary = dynamic_cast<const BinaryOpExpr*>(required);
    const bool conjunction = junction(binary, "and");
    if (!conjunction && !junction(binary, "or")) return {};
    // Both sides must have an admitted representation. An unknown or
    // mutable branch cannot authorize a lookup from older persisted keys.
    const auto left = implies(binary->left.get(), table, known, depth + 1);
    const auto right = implies(binary->right.get(), table, known, depth + 1);
    if (!left || !right) return {};
    return conjunction ? *left && *right : *left || *right;
}

} // namespace dbms::partial_btree
