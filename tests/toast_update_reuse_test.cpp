#include "catalog/type_registry.h"
#include "commands/TableManage.h"
#include "test_utils.h"

#include <cassert>
#include <cstdint>
#include <iostream>
#include <map>
#include <string>

namespace {
using namespace dbms;

struct Document {
    std::string counter;
    uint64_t bodyId = 0;
    uint64_t labelId = 0;
};

std::map<std::string, Document> readDocuments(StorageEngine& engine,
    const std::string& database, const TableSchema& schema) {
    std::map<std::string, Document> result;
    assert(engine.forEachRow(database, schema.tablename,
        [&](uint32_t, uint16_t, const char* data, size_t length) {
            const std::string row(data, length);
            const auto id = engine.extractColumnValueStatic(row, schema, 0);
            Document value;
            value.counter = engine.extractColumnValueStatic(row, schema, 1);
            assert(StorageEngine::parseToastMarker(
                engine.extractColumnValueStatic(row, schema, 2), value.bodyId));
            assert(StorageEngine::parseToastMarker(
                engine.extractColumnValueStatic(row, schema, 3), value.labelId));
            assert(result.emplace(id, value).second);
        }));
    return result;
}
} // namespace

int main() {
    using namespace dbms;
    TypeRegistry::instance().bootstrap();
    StorageEngine writer;
    StorageEngine snapshot;
    const auto database = testDbPath("toast_update_reuse");
    assert(writer.createDatabase(database) == DBStatus::OK);

    TableSchema schema;
    schema.tablename = "docs";
    schema.formatVersion = DATA_FILE_FORMAT_VERSION;
    schema.append(makeIntColumn("id", false, 4, true));
    schema.append(makeIntColumn("n", false, 4));
    schema.append(makeTextColumn("body", false));
    schema.append(makeTextColumn("label", false));
    const auto& table = schema.tablename;
    assert(writer.createTable(database, schema) == DBStatus::OK);
    const std::string original(32768, 'a');
    const std::string replacement(32768, 'b');
    const std::string label = "__TOAST__1";
    for (const char* id : {"1", "2"}) {
        assert(writer.insertRow(database, table,
            {{"id", id}, {"n", "0"}, {"body", original}, {"label", label}}) == DBStatus::OK);
    }
    const auto seed = readDocuments(writer, database, schema);
    const auto first = seed.at("1");
    const auto second = seed.at("2");
    assert(first.bodyId != second.bodyId && first.bodyId != first.labelId);
    assert(writer.readToast(database, table, first.bodyId) == original);
    assert(writer.readToast(database, table, first.labelId) == label);

    snapshot.setIsolationLevel(IsolationLevel::REPEATABLE_READ);
    assert(snapshot.beginTransaction(database) == DBStatus::OK);
    assert(readDocuments(snapshot, database, schema).at("1").counter == "0");

    assert(writer.update(database, table, {{"n", "1"}}, {"=id 1"}) == DBStatus::OK);
    const auto unchanged = readDocuments(writer, database, schema).at("1");
    assert(unchanged.counter == "1" && unchanged.bodyId == first.bodyId && unchanged.labelId == first.labelId);

    assert(writer.beginTransaction(database) == DBStatus::OK);
    assert(writer.savepoint("keep_original") == DBStatus::OK);
    assert(writer.update(database, table, {{"n", "2"}, {"body", replacement}}, {"=id 1"}) == DBStatus::OK);
    const auto changed = readDocuments(writer, database, schema).at("1");
    assert(changed.counter == "2" && changed.bodyId != first.bodyId && changed.labelId == first.labelId);
    assert(writer.readToast(database, table, changed.bodyId) == replacement);
    assert(writer.rollbackToSavepoint("keep_original") == DBStatus::OK);
    const auto restored = readDocuments(writer, database, schema).at("1");
    assert(restored.counter == "1" && restored.bodyId == first.bodyId && restored.labelId == first.labelId);
    assert(writer.readToast(database, table, changed.bodyId).empty());
    assert(writer.commitTransaction() == DBStatus::OK);

    assert(writer.update(database, table, {{"id", "10"}}, {}) == DBStatus::DUPLICATE_KEY);
    assert(readDocuments(writer, database, schema).at("1").bodyId == first.bodyId);
    assert(writer.readToast(database, table, first.bodyId) == original);
    assert(writer.readToast(database, table, first.labelId) == label);

    assert(writer.remove(database, table, {"=id 1"}) == DBStatus::OK);
    assert(writer.vacuumToast(database, table) == 0);
    const auto old = readDocuments(snapshot, database, schema).at("1");
    assert(old.counter == "0" && old.bodyId == first.bodyId && old.labelId == first.labelId);
    assert(snapshot.readToast(database, table, old.bodyId) == original);
    assert(snapshot.readToast(database, table, old.labelId) == label);
    assert(snapshot.commitTransaction() == DBStatus::OK);

    assert(writer.update(database, table, {{"n", "5"}}, {"=id 2"}) == DBStatus::OK);
    assert(readDocuments(writer, database, schema).at("2").bodyId == second.bodyId);
    assert(writer.vacuumFull(database, table) == 1);
    assert(writer.readToast(database, table, first.bodyId).empty());
    assert(writer.readToast(database, table, first.labelId).empty());
    const auto remaining = readDocuments(writer, database, schema);
    assert(remaining.size() == 1 && remaining.at("2").bodyId == second.bodyId);
    assert(writer.readToast(database, table, second.bodyId) == original);
    assert(writer.readToast(database, table, second.labelId) == label);
    assert(writer.dropDatabase(database) == DBStatus::OK);
    std::cout << "[TOAST UPDATE REUSE] shared values survived update, rollback, snapshot and vacuum\n";
}
