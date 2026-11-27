// test_link_flags: -Wl,--wrap=_ZN4dbms13PageAllocator9fetchPageEj
#include "catalog/type_registry.h"
#include "commands/TableManage.h"
#include "storage/PageAllocator.h"
#include "test_utils.h"

#include <cassert>
#include <cstdint>
#include <iostream>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

namespace {
using namespace dbms;

thread_local bool countExternalFetches = false;
thread_local size_t externalFetches = 0;

std::string payload(uint32_t seed) {
    constexpr std::string_view alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    std::string result;
    result.reserve(81920);
    for (size_t i = 0; i < 81920; ++i) {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        result += alphabet[seed % alphabet.size()];
    }
    return result;
}
}

extern "C" char* __real__ZN4dbms13PageAllocator9fetchPageEj(dbms::PageAllocator*, uint32_t);
extern "C" char* __wrap__ZN4dbms13PageAllocator9fetchPageEj(dbms::PageAllocator* allocator, uint32_t page) {
    const std::string_view path = allocator->filePath();
    constexpr std::string_view suffix = "returning_docs.toast.dt";
    if (countExternalFetches && path.size() >= suffix.size() &&
        path.substr(path.size() - suffix.size()) == suffix)
        ++externalFetches;
    return __real__ZN4dbms13PageAllocator9fetchPageEj(allocator, page);
}

int main() {
    TypeRegistry::instance().bootstrap();
    StorageEngine engine;
    const auto database = testDbPath("toast_update_result");
    assert(engine.createDatabase(database) == DBStatus::OK);
    TableSchema schema;
    schema.tablename = "returning_docs";
    schema.formatVersion = DATA_FILE_FORMAT_VERSION;
    schema.append(makeIntColumn("id", false, 4, true));
    schema.append(makeIntColumn("n", false, 4));
    schema.append(makeTextColumn("body", false));
    schema.append(makeTextColumn("label", false));
    schema.append(makeTextColumn("missing", true));
    const auto& table = schema.tablename;
    assert(engine.createTable(database, schema) == DBStatus::OK);
    const auto body = payload(2711);
    constexpr const char* label = "__TOAST__1";
    assert(engine.insertRow(database, table,
        {{"id", "1"}, {"n", "0"}, {"body", body}, {"label", label}, {"missing", std::nullopt}}) == DBStatus::OK);

    const auto apply = [&](const char* counter, std::vector<StorageEngine::SqlRow>* returned) {
        externalFetches = 0;
        countExternalFetches = true;
        const auto status = engine.updateRows(database, table, {{"n", counter}}, {"=id 1"}, returned, {}, {});
        countExternalFetches = false;
        assert(status == DBStatus::OK);
        return externalFetches;
    };
    const auto withoutResult = apply("1", nullptr);
    std::vector<StorageEngine::SqlRow> returned;
    const auto withResult = apply("2", &returned);
    const StorageEngine::SqlRow expected{
        {"id", "1"}, {"n", "2"}, {"body", body}, {"label", label}, {"missing", std::nullopt}};
    assert(returned.size() == 1 && returned.front() == expected);
    std::cout << "[TOAST UPDATE RESULT] heap fetches without result " << withoutResult
              << ", with result " << withResult << std::endl;
    assert(withoutResult > 0 && withResult == withoutResult);

    StorageEngine::SqlMutationCallbacks projection;
    projection.updateColumnDemand = std::set<std::string>{"id", "n"};
    std::vector<StorageEngine::UpdateRowImage> images;
    size_t affected = 0;
    externalFetches = 0;
    countExternalFetches = true;
    assert(engine.updateRows(database, table, {{"n", "2"}}, {"=id 1"}, nullptr, {}, {},
                             &affected, &images, &projection) == DBStatus::OK);
    countExternalFetches = false;
    assert(affected == 1 && images.size() == 1 && externalFetches == 0);
    assert(images[0].oldRow.at("id") == "1" && images[0].newRow.at("n") == "2");
    assert(!images[0].oldRow.count("body") && !images[0].newRow.count("body"));
    assert(!images[0].newRow.count("label") && !images[0].newRow.at("missing"));

    projection.updateColumnDemand->insert("label");
    images.clear();
    externalFetches = 0;
    countExternalFetches = true;
    assert(engine.updateRows(database, table, {{"n", "2"}}, {"=id 1"}, nullptr, {}, {},
                             &affected, &images, &projection) == DBStatus::OK);
    countExternalFetches = false;
    assert(affected == 1 && images.size() == 1 && externalFetches > 0 && externalFetches < withResult);
    assert(images[0].oldRow.at("label") == label && images[0].newRow.at("label") == label);
    assert(!images[0].newRow.count("body"));

    assert(engine.beginTransaction(database) == DBStatus::OK);
    assert(engine.savepoint("before_counter") == DBStatus::OK);
    assert(engine.updateRows(database, table, {{"n", "8"}}, {"=id 1"}, nullptr, {}, {},
                             &affected, nullptr, &projection) == DBStatus::OK);
    assert(engine.rollbackToSavepoint("before_counter") == DBStatus::OK);
    assert(engine.commitTransaction() == DBStatus::OK);
    images.clear();
    assert(engine.updateRows(database, table, {{"n", "2"}}, {"=id 1"}, nullptr, {}, {},
                             &affected, &images) == DBStatus::OK);
    assert(images.size() == 1 && images[0].oldRow == expected && images[0].newRow == expected);

    const auto replacement = payload(2701);
    returned.clear();
    assert(engine.updateRows(database, table, {{"body", replacement}, {"missing", ""}},
        {"=id 1"}, &returned, {}, {}) == DBStatus::OK);
    auto changed = expected;
    changed["body"] = replacement;
    changed["missing"] = "";
    assert(returned.size() == 1 && returned.front() == changed);

    assert(engine.createTrigger(database, {"inspect_update", "after", "update", table,
        "SELECT 1", "", true, true, {}}) == DBStatus::OK);
    size_t triggerCalls = 0;
    engine.setTriggerExecutor([&](const std::string&) {
        const auto& variables = engine.getExecFunctionCtx().vars;
        assert(variables.at("old.n") == "2" && variables.at("new.n") == "3");
        assert(variables.at("old.body") == replacement && variables.at("new.body") == replacement);
        assert(variables.at("old.label") == label && variables.at("new.label") == label);
        ++triggerCalls;
        return false;
    });
    assert(engine.updateRows(database, table, {{"n", "3"}}, {"=id 1"}, nullptr, {}, {},
                             &affected, nullptr, &projection) == DBStatus::OK);
    assert(triggerCalls == 1);
    engine.setTriggerExecutor({});
    assert(engine.dropDatabase(database) == DBStatus::OK);
}
