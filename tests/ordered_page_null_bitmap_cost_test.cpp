// test_link_flags: -Wl,--wrap=_ZNK4dbms10BufferPool20refersToCurrentFilesEv
#include "catalog/type_registry.h"
#include "commands/DdlExecutor.h"
#include "commands/StoredZonedClockPredicate.h"
#include "storage/BufferPool.h"
#include "test_utils.h"

#include <filesystem>
#include <iostream>
#include <map>
#include <optional>
#include <stdexcept>

extern dbms::StorageEngine g_engine;

namespace {
thread_local size_t validations = 0;

void require(bool pass, const char* label) {
    if (!pass) throw std::runtime_error(label);
}
}

extern "C" bool realCurrentFiles(const dbms::BufferPool*)
    asm("__real__ZNK4dbms10BufferPool20refersToCurrentFilesEv");
extern "C" bool wrapCurrentFiles(const dbms::BufferPool*)
    asm("__wrap__ZNK4dbms10BufferPool20refersToCurrentFilesEv");
extern "C" bool wrapCurrentFiles(const dbms::BufferPool* pool) {
    ++validations;
    return realCurrentFiles(pool);
}

int main() {
    using namespace dbms;
    try {
        TypeRegistry::instance().bootstrap();
        const auto db = testDbPath("ordered_page_null_bitmap_cost");
        Session session;
        session.username = "admin";
        session.permission = 1;
        session.currentDB = db;
        struct RestoreSession {
            Session* previous = currentSession();
            ~RestoreSession() { setCurrentSession(previous); }
        } sessionOwner;
        setCurrentSession(&session);
        require(g_engine.createDatabase(db, "utf8") == DBStatus::OK, "database creation");
        DdlExecutor ddl;

        const auto read = [&](const TableSchema& table, size_t n, const StoredBtreePageFilter& filter = {}) {
            require(g_engine.lockDataRelation(db, table.tablename), "relation lock");
            struct Unlock {
                const std::string& table;
                ~Unlock() { g_engine.getLockManager().unlock(table); }
            } unlock{table.tablename};
            const auto range = StoredBtreeRange::fullDomain("k", StoredBtreeRange::Key::ObjectNumber);
            return readStoredBtreePage(g_engine, db, table, range, {n, true, false, true, false}, 64 * 1024, filter, {});
        };

        const auto exercise = [&](const std::string& name, bool nullable) {
            std::string create = "CREATE TABLE " + name + " (k oid PRIMARY KEY";
            for (int col = 0; col < 24; ++col)
                create += ",p" + std::to_string(col) + " int" + (nullable ? "" : " NOT NULL");
            require(ddl.executeSql(create + ")", session) == 0, "table creation");
            for (int key = 1; key <= 16; ++key) {
                std::map<std::string, std::optional<std::string>> values{{"k", std::to_string(key)}};
                for (int col = 0; col < 24; ++col)
                    values["p" + std::to_string(col)] = nullable && (key + col) % 4 == 0
                        ? std::nullopt : std::optional<std::string>(std::to_string(key * 100 + col));
                require(g_engine.insertRow(db, name, values) == DBStatus::OK, "row insertion");
            }
            const auto table = g_engine.getTableSchema(db, name);
            // Warm both index and heap before counting actual file checks.
            require(read(table, 6).has_value(), "warm page");
            validations = 0;
            const auto page = read(table, 6);
            const auto calls = validations;
            require(page && page->rows.size() == 6 && page->heapRowsFetched == 6, "bounded page");
            for (size_t i = 0; i < page->rows.size(); ++i) {
                const auto& row = page->rows[i];
                const auto key = static_cast<int>(16 - i);
                require(row.nulls.size() == 25 && !row.nulls[0] &&
                        StorageEngine::extractColumnValueStatic(row.data, table, 0) == std::to_string(key), "key and order");
                for (int col = 0; col < 24; ++col)
                    require(row.nulls[col + 1] == (nullable && (key + col) % 4 == 0), "physical null bit");
            }
            return calls;
        };
        const auto solid = exercise("solid_bitmap", false);
        const auto nullable = exercise("wide_bitmap", true);
        std::cout << "[ORDERED PAGE] file validations, required=" << solid << " nullable=" << nullable << '\n';

        const auto table = g_engine.getTableSchema(db, "wide_bitmap");
        const auto live = g_engine.dbPath(db) / (table.tablename + ".dt");
        auto saved = live;
        saved += ".ordered-page-test-saved";
        require(std::filesystem::is_regular_file(live) && !std::filesystem::exists(saved), "test heap file");
        struct RestoreHeap {
            const std::filesystem::path& live;
            const std::filesystem::path& saved;
            bool moved = false;
            ~RestoreHeap() {
                std::error_code error;
                if (moved) std::filesystem::rename(saved, live, error);
            }
        } file{live, saved};
        const auto missingAtEnd = read(table, 1, [&](const auto&, const auto&) {
            std::filesystem::rename(live, saved);
            file.moved = true;
            return true;
        });
        require(file.moved && !std::filesystem::exists(live), "heap moved on the last qualifying row");
        std::filesystem::rename(saved, live);
        file.moved = false;
        require(read(table, 1).has_value(), "restored original heap is readable");
        require(!missingAtEnd, "no buffered result after its heap file identity is lost");
        require(nullable <= solid + 1 && nullable < 12, "no per-column heap file checks");
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "[ORDERED PAGE] " << error.what() << '\n';
        return 1;
    }
}
