#include "Session.h"
#include "catalog/type_registry.h"
#include "commands/DdlExecutor.h"
#include "commands/DmlExecutor.h"
#include "commands/TableManage.h"
#include "expression/expr_helper.h"
#include "parser/parser.h"
#include "test_utils.h"

#include <cassert>
#include <iostream>

extern dbms::StorageEngine g_engine;

int main() {
    dbms::TypeRegistry::instance().bootstrap();
    // Helper callers may supply the same column at several qualification levels.
    const std::map<std::string, std::string> values{
        {"s.t.*", "2"}, {"t.*", "3"}, {"*", "5"}, {"\x01helper_value_0", "11"}
    };
    std::map<std::string, std::string> types;
    for (const auto& column : values) types[column.first] = "integer";
    const std::string expression = "s.t.\"*\" + t.\"*\" + \"*\" + \"*\" + \"\x01helper_value_0\"";
    const auto direct = dbms::ExprHelper::evalString(expression, values, types);
    assert(direct.ok && direct.value == "26");
    std::map<std::string, int> reads;
    const auto lazy = dbms::ExprHelper::evalStringWithLazyColumns(
        expression, types, [&](const std::string& key) {
            ++reads[key];
            return std::optional<std::string>(values.at(key));
        });
    assert(lazy.ok && lazy.value == direct.value);
    assert(reads.size() == 4);
    for (const auto& column : reads) assert(column.second == 1);

    const std::string database = testDbPath("quoted_column_predicate");
    cleanupTestDb("quoted_column_predicate");
    assert(g_engine.createDatabase(database) == dbms::DBStatus::OK);
    Session session;
    session.username = "testuser";
    session.permission = 1;
    session.currentDB = database;
    dbms::DdlExecutor ddl;
    assert(!ddl.executeSql("CREATE TABLE quoted_columns(\"child id\" INT PRIMARY KEY,payload TEXT,\"nullable text\" TEXT,\"a\"\"b\" TEXT,\"key.name\" INT)", session));
    const auto run = [&](const std::string& sql) {
        bool handled = false;
        const bool error = dbms::tryDmlBridge(
            sql, dbms::SQLParser::classify(sql), session, handled);
        assert(handled && !error);
        return dbms::takeLastDmlResult();
    };
    run("INSERT INTO quoted_columns VALUES(1,'original',NULL,'has space',7),(2,'other','','plain',8)");
    auto result = run("UPDATE quoted_columns SET payload='changed' WHERE \"child id\"=1 RETURNING \"child id\",payload");
    assert((result.rows == std::vector<std::vector<std::string>>{{"1", "changed"}}));
    result = run("UPDATE quoted_columns SET payload='empty' WHERE \"nullable text\"='' RETURNING \"child id\"");
    assert((result.rows == std::vector<std::vector<std::string>>{{"2"}}));
    result = run("UPDATE quoted_columns SET payload='null' WHERE \"nullable text\" IS NULL RETURNING \"child id\"");
    assert((result.rows == std::vector<std::vector<std::string>>{{"1"}}));
    result = run("UPDATE quoted_columns SET payload='like' WHERE \"a\"\"b\" LIKE 'has space%' RETURNING \"child id\"");
    assert((result.rows == std::vector<std::vector<std::string>>{{"1"}}));
    result = run("DELETE FROM quoted_columns WHERE \"key.name\"=7 AND \"child id\"<>2 RETURNING \"child id\",payload");
    assert((result.rows == std::vector<std::vector<std::string>>{{"1", "like"}}));
    result = run("DELETE FROM quoted_columns WHERE \"nullable text\" IS NOT NULL RETURNING \"child id\"");
    assert((result.rows == std::vector<std::vector<std::string>>{{"2"}}));
    assert(g_engine.dropDatabase(database) == dbms::DBStatus::OK);
    cleanupTestDb("quoted_column_predicate");
    std::cout << "[QUOTED COLUMN PREDICATE] passed" << std::endl;
}
