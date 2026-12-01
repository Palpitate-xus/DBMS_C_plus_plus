#include "Session.h"
#include "catalog/type_registry.h"
#include "commands/DdlExecutor.h"
#include "commands/DmlExecutor.h"
#include "parser/parser.h"
#include "test_utils.h"

#include <cassert>
#include <iostream>

extern dbms::StorageEngine g_engine;

int main() {
    using namespace dbms;
    TypeRegistry::instance().bootstrap();
    const std::string name = "inherited_write_trigger_order", database = testDbPath(name);
    cleanupTestDb(name);
    assert(g_engine.createDatabase(database) == DBStatus::OK);
    Session session;
    session.username = "testuser";
    session.permission = 1;
    session.currentDB = database;
    DdlExecutor ddl;
    assert(!ddl.executeSql("CREATE TABLE shipments(id int,qty int)", session));
    assert(!ddl.executeSql("CREATE TABLE daily(note text,qty int,id int)", session));
    assert(!ddl.executeSql("ALTER TABLE daily INHERIT shipments", session));
    for (int id : {1, 2, 3, 4}) {
        StorageEngine::SqlRow row{{"id", std::to_string(id)}, {"qty", std::to_string(id * 10)}};
        if (id > 2) row.emplace("note", "child");
        assert(g_engine.insertRow(database, id > 2 ? "daily" : "shipments", row) == DBStatus::OK);
    }
    for (const std::string table : {"shipments", "daily"})
        for (const std::string event : {"update", "delete"})
            for (const std::string phase : {"before", "after"})
                for (const std::string suffix : {"statement", "z", "a", "disabled"}) {
                    const auto marker = table + "_" + event + "_" + phase + "_" + suffix;
                    StorageEngine::Trigger trigger;
                    trigger.name = trigger.action = marker;
                    trigger.tableName = table;
                    trigger.event = event;
                    trigger.timing = phase;
                    trigger.forEachRow = suffix != "statement";
                    trigger.enabled = suffix != "disabled";
                    if (phase == "after" && suffix == "z")
                        trigger.whenCondition = event == "update" ? "NEW.id > 2" : "child_id_only";
                    assert(g_engine.createTrigger(database, trigger) == DBStatus::OK);
                }

    using Event = std::pair<std::string, int>;
    std::vector<Event> observed;
    g_engine.setWhenConditionEvaluator([](const std::string& condition, const auto& fresh,
                                         const auto& prior) {
        // Legacy DELETE continues to exercise its evaluator hook. UPDATE uses
        // a SQL expression bound to the actual typed row images.
        assert(condition == "child_id_only");
        const auto& row = fresh.empty() ? prior : fresh;
        return std::stoi(row.at("id")) > 2;
    });
    g_engine.setTriggerExecutor([&](const std::string& action) {
        const auto& vars = g_engine.getExecFunctionCtx().vars;
        assert(action == vars.at("tg_name"));
        int id = 0;
        if (vars.at("tg_level") == "ROW") {
            id = std::stoi(vars.at("old.id"));
            const bool update = vars.at("tg_op") == "UPDATE";
            const int before = id * 10 + (update ? 0 : 1);
            assert(std::stoi(vars.at("old.qty")) == before);
            if (update) assert(std::stoi(vars.at("new.qty")) == before + 1);
        }
        observed.emplace_back(action, id);
        g_engine.clearExecFunctionCtx();
        return false;
    });
    const auto execute = [&](const std::string& statement, const std::string& tag) {
        observed.clear();
        bool handled = false;
        clearLastDmlResult();
        assert(!tryDmlBridge(statement, SQLParser::classify(statement), session, handled, statement));
        assert(handled && takeLastDmlResult().commandTag == tag && !g_engine.inTransaction());
    };
    const auto expected = [](const std::string& event, bool full) {
        std::vector<Event> actions{{"shipments_" + event + "_before_statement", 0}};
        if (full)
            for (const std::string phase : {"before", "after"})
                for (int id : {1, 2, 3, 4}) {
                    const std::string owner = id < 3 ? "shipments" : "daily";
                    for (const std::string suffix : {"a", "z"}) {
                        if (phase == "after" && suffix == "z" && id < 3) continue;
                        actions.emplace_back(owner + "_" + event + "_" + phase + "_" + suffix, id);
                    }
                }
        actions.emplace_back("shipments_" + event + "_after_statement", 0);
        return actions;
    };
    int differences = 0;
    const auto compare = [&](const std::string& event, bool full) {
        if (observed == expected(event, full)) {
            std::cout << event << " " << full << " exact order and row images\n";
            return;
        }
        ++differences;
        std::cout << event << " " << full << " different order\n";
        for (const auto& [label, id] : observed) std::cout << label << " " << id << '\n';
    };
    execute("UPDATE shipments SET qty=qty+1 WHERE id=99", "UPDATE 0");
    compare("update", false);
    execute("UPDATE shipments SET qty=qty+1", "UPDATE 4");
    compare("update", true);
    execute("DELETE FROM shipments WHERE id=99", "DELETE 0");
    compare("delete", false);
    execute("DELETE FROM shipments", "DELETE 4");
    compare("delete", true);
    assert(g_engine.query(database, "shipments", {}, {"id"}, {}).empty());
    assert(g_engine.query(database, "daily", {}, {"id"}, {}).empty());
    g_engine.setWhenConditionEvaluator({});
    g_engine.setTriggerExecutor({});
    cleanupTestDb(name);
    finalCleanupTestData();
    return differences ? 1 : 0;
}
