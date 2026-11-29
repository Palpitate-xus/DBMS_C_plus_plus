#include "catalog/type_registry.h"
#include "commands/TableManage.h"
#include "common/DbError.h"
#include "executor/ExecutionPlan.h"
#include "test_utils.h"

#include <cassert>
#include <iostream>
#include <map>

extern dbms::StorageEngine g_engine;

class BufferedScan final : public dbms::TableScanOp {
public:
    using TableScanOp::TableScanOp;
    ScanOrigin scanOrigin() const override { return {}; }
};

int main() {
    using namespace dbms;
    TypeRegistry::instance().bootstrap();
    const auto database = testDbPath("grouped_bit_order");
    assert(g_engine.createDatabase(database, "utf8") == DBStatus::OK);
    TableSchema table;
    table.tablename = "flags";
    table.formatVersion = DATA_FILE_FORMAT_VERSION;
    table.append(makeIntColumn("id", false, 4));
    table.append(makeIntColumn("team", false, 4));
    table.append(makeIntColumn("n", true, 4));
    assert(g_engine.createTable(database, table) == DBStatus::OK);
    for (int id = 0; id < 513; ++id) {
        StorageEngine::SqlRow row{{"id", std::to_string(id)}, {"team", std::to_string(id % 2)},
                                 {"n", id == 512 ? std::nullopt : std::optional<std::string>(std::to_string(id % 8))}};
        assert(g_engine.insertRow(database, table.tablename, row) == DBStatus::OK);
    }
    struct Source { bool physical, parallel; };
    for (const auto [physical, parallel] : {Source{true, false}, Source{true, true},
                                           Source{false, false}, Source{false, true}}) {
        for (const bool filter : {false, true}) {
            StorageEngine::AggItem item;
            item.func = "bit_or";
            item.arg = "n";
            item.orderBy = "1 / (id - 512) DESC, n NULLS FIRST";
            if (filter) item.filterConds = {"<id 512"};
            std::vector<StorageEngine::AggItem> aggregates{item};
            std::vector<std::string> keys{"team"};
            OpPtr scan;
            if (physical) scan = std::make_unique<TableScanOp>(&g_engine, database, table.tablename);
            else scan = std::make_unique<BufferedScan>(&g_engine, database, table.tablename);
            OpPtr plan;
            ParallelGroupAggregateOp* workerNode = nullptr;
            if (parallel) {
                auto group = std::make_unique<ParallelGroupAggregateOp>(
                    std::move(scan), table, keys, aggregates, std::vector<std::string>{}, 3);
                workerNode = group.get();
                plan = std::move(group);
            } else {
                plan = std::make_unique<GroupAggregateOp>(std::move(scan), table, keys,
                    std::vector<std::vector<std::string>>{}, aggregates, std::vector<std::string>{});
            }
            if (!filter) {
                try { plan->open(); assert(false && "NULL input must still evaluate its order key"); }
                catch (const DbError& error) { assert(error.sqlState() == "22012"); }
                continue;
            }
            assert(plan->open());
            if (workerNode) assert(workerNode->usedParallelWorkers());
            std::map<std::string, std::string> results;
            std::string row;
            while (plan->next(row)) {
                std::vector<std::string> cells;
                std::vector<bool> nulls;
                assert(plan->lastStructuredRow(cells, nulls));
                assert(cells.size() == 2 && nulls == std::vector<bool>({false, false}));
                assert(results.emplace(cells[0], cells[1]).second);
            }
            assert(results.size() == 2 && results.at("0") == "6" && results.at("1") == "7");
            plan->close();
        }
    }
    cleanupTestDb("grouped_bit_order");
    std::cout << "[grouped bit order] serial and parallel values, NULL, filter and error checks passed\n";
}
