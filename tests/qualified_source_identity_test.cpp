#include "parser/query_binding.h"
#include "parser/parser.h"
#include "catalog/catalog.h"
#include "common/DbError.h"
#include <cassert>
#include <iostream>

int main() {
    using namespace dbms;
    size_t metadataReads = 0;
    QueryBindingMetadata metadata;
    metadata.relation = [&](const std::string& input) {
        ++metadataReads;
        CatalogManager::QualifiedName name;
        assert(CatalogManager::parseQualifiedName(input, name, true));
        if (name.name != "t") throw DbError("42P01", "missing relation");
        const std::string schema = name.schema.empty() || name.schema == "pg_temp" ? "pg_temp_42" : name.schema;
        return QueryRelationMetadata{schema,"t",{{"id","integer"},{"ID","text"}}, {}};
    };
    for (const auto* sql : {
            "SELECT pg_temp.t.id FROM pg_temp.t WHERE FALSE",
            "SELECT pg_temp.t.id FROM t WHERE FALSE",
            "SELECT pg_temp_42.t.id FROM pg_temp.t WHERE FALSE",
            "SELECT pg_temp.t.\"ID\" FROM t WHERE FALSE",
            "SELECT pg_temp.t.* FROM pg_temp.t WHERE FALSE"}) {
        auto prepared = prepareQuery(sql, {}, metadata);
        const auto* select = dynamic_cast<SelectStmt*>(prepared.ast.get());
        assert(select && prepared.sourceRanges.size() == 1);
        assert(prepared.sourceRanges[0].relationSchema == "pg_temp_42");
        const auto& bindings = prepared.projectionBindings.at(select);
        assert(bindings.size() == prepared.output.size());
        for (size_t i = 0; i < bindings.size(); ++i) {
            assert(bindings[i].column && bindings[i].column->scopeDepth == 0);
            assert(bindings[i].column->sourceOrdinal == prepared.sourceRanges[0].ordinal);
        }
    }
    for (const auto* sql : {
            "SELECT other.t.id FROM t WHERE FALSE",
            "SELECT pg_temp.t.id FROM t AS t WHERE FALSE",
            "SELECT pg_temp.t.* FROM t AS t WHERE FALSE"}) {
        bool failed = false;
        try { (void)prepareQuery(sql, {}, metadata); }
        catch (const DbError& error) { failed = true; assert(error.sqlState() == "42P01"); }
        assert(failed);
    }
    // A lateral star sees its nearest named range. The same spelling
    // denotes a different occurrence when the inner SELECT names it too.
    for (bool local : {false, true}) {
        const std::string sql = std::string("SELECT q.* FROM t a CROSS JOIN LATERAL "
            "(SELECT a.*") + (local ? " FROM t a" : "") + ") q";
        auto result = bindParsedQuery(SQLParser{}.parseForResultDescription(sql), sql, {}, metadata);
        const auto* root = dynamic_cast<const SelectStmt*>(result.ast.get());
        assert(root && root->fromClause && root->fromClause->right);
        const auto* inner = dynamic_cast<const SelectStmt*>(root->fromClause->right->subquery.get());
        assert(inner && result.output.size() == 2);
        const auto& targets = result.projectionBindings.at(inner);
        assert(targets.size() == 2);
        for (size_t i = 0; i < targets.size(); ++i) {
            const auto& column = targets[i].column;
            assert(column && column->columnOrdinal == i);
            assert(column->scopeDepth == (local ? 0u : 1u));
            const auto& source = result.sourceRanges.at(column->sourceOrdinal);
            assert(source.source == (local ? inner->fromClause.get() : root->fromClause->left.get()));
        }
    }
    bool missing = false;
    try { (void)prepareQuery("SELECT q.* FROM t a CROSS JOIN (SELECT a.*) q", {}, metadata); }
    catch (const DbError& error) { missing = true; assert(error.sqlState() == "42P01"); }
    assert(missing);
    assert(metadataReads != 0); // There is no executor callback in this fixture.
    std::cout << "[QUALIFIED SOURCE IDENTITY] passed\n";
}
