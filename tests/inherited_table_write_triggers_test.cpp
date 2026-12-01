#include "Session.h"
#include "catalog/type_registry.h"
#include "commands/DdlExecutor.h"
#include "commands/DmlExecutor.h"
#include "common/DbError.h"
#include "parser/parser.h"
#include "test_utils.h"

#include <cassert>
#include <iostream>

extern dbms::StorageEngine g_engine;

int main() {
    using namespace dbms;
    TypeRegistry::instance().bootstrap();
    const std::string name = "inherited_write_triggers", database = testDbPath(name);
    cleanupTestDb(name);
    assert(g_engine.createDatabase(database) == DBStatus::OK);
    Session session;
    session.username = "testuser";
    session.permission = 1;
    session.currentDB = database;
    DdlExecutor ddl;
    assert(!ddl.executeSql("CREATE TABLE shipments(id int, qty int)", session));
    assert(!ddl.executeSql("CREATE TABLE daily(district text, qty int, id int)", session));
    assert(!ddl.executeSql("ALTER TABLE daily INHERIT shipments", session));
    assert(g_engine.insertRow(database, "shipments", {{"id", "1"}, {"qty", "4"}}) == DBStatus::OK);
    assert(g_engine.insertRow(database, "daily", {{"id", "2"}, {"qty", "8"}, {"district", "east"}})
           == DBStatus::OK);

    for (const std::string table : {"shipments", "daily"})
        for (const std::string event : {"delete", "update"})
            for (bool row : {false, true})
                for (const std::string timing : {"before", "after"}) {
                    const auto label = table + "_" + event + "_" + (row ? "row_" : "statement_") + timing;
                    StorageEngine::Trigger trigger;
                    trigger.name = label;
                    trigger.tableName = table;
                    trigger.event = event;
                    trigger.action = label;
                    trigger.forEachRow = row;
                    trigger.timing = timing;
                    if (table == "shipments" && !row && timing == "after") {
                        trigger.transitions.push_back("old previous");
                        if (event == "update") trigger.transitions.push_back("new changed");
                    }
                    if (table == "shipments" && event == "delete" && row && timing == "after")
                        trigger.transitions.push_back("old batch");
                    assert(g_engine.createTrigger(database, trigger) == DBStatus::OK);
                }

    std::string failAction;
    std::vector<std::string> actions;
    TriggerTransitionRelationPtr rowTransition;
    size_t expectedRows = 2;
    g_engine.setTriggerExecutor([&](const std::string& action) {
        actions.push_back(action);
        const auto& ctx = g_engine.getExecFunctionCtx();
        const auto& vars = ctx.vars;
        assert(vars.at("tg_name") == action);
        const bool row = vars.at("tg_level") == "ROW";
        if (row) {
            const auto owner = vars.at("tg_relname");
            assert(vars.at("old.id") == (owner == "shipments" ? "1" : "2"));
            if (action == "shipments_delete_row_after") {
                rowTransition = ctx.namedTransitionRows.at("batch");
                assert(rowTransition && rowTransition->rows.size() == expectedRows);
            }
            if (vars.at("tg_op") == "UPDATE")
                assert(vars.at("new.qty") == (owner == "shipments" ? "5" : "9"));
        }
        if (action == "shipments_update_statement_after" || action == "shipments_delete_statement_after") {
            const auto verify = [&](const char* alias, const char* first, const char* second) {
                const auto& rows = ctx.transitionRows.at(alias);
                const auto& typed = *ctx.namedTransitionRows.at(alias);
                assert(rows.size() == expectedRows);
                assert(typed.rows.size() == expectedRows);
                assert(typed.columns.size() == 2);
                assert(typed.columns[0].name == "id" && typed.columns[0].typeOid == 23);
                assert(typed.columns[1].name == "qty" && typed.columns[1].typeOid == 23);
                assert(typed.columns[0].physicalRelationOid == 0);
                if (!rows.empty()) {
                    const std::map<std::string, std::string> root{{"id", "1"}, {"qty", first}};
                    const std::map<std::string, std::string> child{{"id", "2"}, {"qty", second}};
                    assert(rows.at(0) == root && rows.at(1) == child);
                    assert(typed.rows[0].size() == 2 && typed.rows[1].size() == 2);
                    assert(!typed.rows[0][0].isNull && typed.rows[0][0].value == "1");
                    assert(!typed.rows[1][0].isNull && typed.rows[1][0].value == "2");
                    assert(!typed.rows[0][1].isNull && typed.rows[0][1].value == first);
                    assert(!typed.rows[1][1].isNull && typed.rows[1][1].value == second);
                }
            };
            if (action == "shipments_update_statement_after") {
                verify("previous", "4", "8");
                verify("changed", "5", "9");
            } else {
                verify("previous", "5", "9");
                if (expectedRows)
                    assert(rowTransition == ctx.namedTransitionRows.at("previous"));
                else
                    assert(!rowTransition);
            }
        }
        g_engine.clearExecFunctionCtx();
        return action == failAction;
    });
    const auto apply = [&](const std::string& sql, const std::string& tag, bool mustFail = false) {
        actions.clear();
        rowTransition.reset();
        bool handled = false;
        bool failed = false;
        clearLastDmlResult();
        try { failed = tryDmlBridge(sql, SQLParser::classify(sql), session, handled, sql); }
        catch (const DbError& e) { assert(e.sqlState() == "58030"); failed = handled = true; }
        auto result = takeLastDmlResult();
        for (const auto& action : actions) std::cout << action << std::endl;
        assert(handled && failed == mustFail && result.commandTag == tag && !g_engine.inTransaction());
    };
    const auto expected = [](const std::string& op) {
        return std::vector<std::string>{
            "shipments_" + op + "_statement_before",
            "shipments_" + op + "_row_before",
            "daily_" + op + "_row_before",
            "shipments_" + op + "_row_after",
            "daily_" + op + "_row_after",
            "shipments_" + op + "_statement_after",
        };
    };
    const auto quantity = [&](const std::string& table) {
        return g_engine.query(database, table, {}, {"qty"}, {});
    };
    failAction = "shipments_update_statement_after";
    apply("UPDATE shipments SET qty=qty+1", "", true);
    assert(actions == expected("update"));
    assert(quantity("shipments") == std::vector<std::string>{"4 "});
    assert(quantity("daily") == std::vector<std::string>{"8 "});
    failAction.clear();
    expectedRows = 0;
    apply("UPDATE shipments SET qty=qty+1 WHERE id=99", "UPDATE 0");
    assert(actions == std::vector<std::string>({"shipments_update_statement_before", "shipments_update_statement_after"}));
    expectedRows = 2;
    apply("UPDATE shipments SET qty=qty+1", "UPDATE 2");
    assert(actions == expected("update"));
    expectedRows = 0;
    apply("DELETE FROM shipments WHERE id=99", "DELETE 0");
    assert(actions == std::vector<std::string>({"shipments_delete_statement_before", "shipments_delete_statement_after"}));
    expectedRows = 2;
    apply("DELETE FROM shipments", "DELETE 2");
    assert(actions == expected("delete"));
    assert(quantity("shipments").empty() && quantity("daily").empty());
    g_engine.setTriggerExecutor({});
    cleanupTestDb(name);
    finalCleanupTestData();
    std::cout << "[INHERITED WRITE TRIGGERS] target and timing checks passed" << std::endl;
}
