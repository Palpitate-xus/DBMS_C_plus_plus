// Test stubs for symbols referenced by NetworkServer.cpp and DdlExecutor.cpp but normally defined in main.cpp

#include <string>
#include <vector>
#include "Session.h"
#include "catalog/catalog.h"
#include "commands/TableManage.h"
#include "common/Config.h"
#include "common/DbError.h"

struct Session;

int g_checkpointInterval = 0;
double g_slowQueryThresholdMs = 0.0;
dbms::StorageEngine g_engine __attribute__((weak));
dbms::Config g_config __attribute__((weak));

void logSlowQuery(const std::string& sql, double ms,
                  const std::string& username, const std::string& dbname) {
    (void)sql; (void)ms; (void)username; (void)dbname;
}

void recordSqlStat(const std::string& sql, double ms, const std::string& dbname) {
    (void)sql; (void)ms; (void)dbname;
}

// Optional test-only executor: production executables define execute in
// main.cpp and never link this file. Other native fixtures retain the no-op.
extern bool dbmsTestExecute(const std::string&, Session&) __attribute__((weak));

bool execute(const std::string& sql, Session& session) {
    if (dbmsTestExecute) return dbmsTestExecute(sql, session);
    return false;
}

// Stubs for DdlExecutor.cpp helpers that live in main.cpp
bool checkAdmin(const Session& s) { (void)s; return true; }
bool checkDB(const Session& s) { (void)s; return s.currentDB.empty() ? false : true; }
std::string resolveTableName(Session& s, const std::string& spelling) {
    dbms::CatalogManager::QualifiedName qualified;
    if (!dbms::CatalogManager::parseQualifiedName(spelling, qualified, false))
        return spelling;
    const auto& name = qualified.name;
    if (!qualified.schema.empty()) {
        const auto& schema = qualified.schema;
        const auto& table = qualified.name;
        if ((schema == "pg_temp" || schema.rfind("pg_temp_", 0) == 0) &&
            (s.tempTables.count(table) ||
             s.transientTempTables.count(table))) {
            return tempTablePrefix(s, table);
        }
        if (g_engine.schemaExists(s.currentDB, schema)) {
            const std::string physical = schema == "public"
                ? table : schema + "__" + table;
            if (const auto materialized = g_engine.resolveMaterializedView(
                    s.currentDB, schema, table)) {
                if (!materialized->populated) {
                    throw dbms::DbError(
                        "55000", "materialized view \"" + schema + "." +
                                     table + "\" has not been populated");
                }
                return materialized->backingTable;
            }
            const std::string legacyPublic = "public__" + table;
            if (schema == "public" &&
                !g_engine.tableExists(s.currentDB, physical) &&
                !g_engine.viewExists(s.currentDB, physical) &&
                (g_engine.tableExists(s.currentDB, legacyPublic) ||
                 g_engine.viewExists(s.currentDB, legacyPublic))) {
                return legacyPublic;
            }
            return physical;
        }
        return spelling;
    }
    if (s.tempTables.count(name) || s.transientTempTables.count(name)) {
        return tempTablePrefix(s, name);
    }
    std::vector<std::string> entries;
    std::string canonical;
    if (!dbms::parseSessionSearchPath(s.searchPath, entries, canonical)) {
        entries = {"public"};
    }
    std::string firstCandidate;
    for (const auto& rawSchema : entries) {
        const std::string schema = dbms::expandSessionSearchPathEntry(
            rawSchema, s.username);
        if (schema == "pg_catalog" || schema == "pg_temp" ||
            schema.rfind("pg_temp_", 0) == 0 ||
            !g_engine.schemaExists(s.currentDB, schema)) {
            continue;
        }
        std::string physical = schema == "public"
            ? name : schema + "__" + name;
        if (const auto materialized = g_engine.resolveMaterializedView(
                s.currentDB, schema, name)) {
            if (!materialized->populated) {
                throw dbms::DbError(
                    "55000", "materialized view \"" + schema + "." +
                                 name + "\" has not been populated");
            }
            return materialized->backingTable;
        }
        const std::string legacyPublic = "public__" + name;
        if (schema == "public" &&
            !g_engine.tableExists(s.currentDB, physical) &&
            !g_engine.viewExists(s.currentDB, physical) &&
            (g_engine.tableExists(s.currentDB, legacyPublic) ||
             g_engine.viewExists(s.currentDB, legacyPublic))) {
            physical = legacyPublic;
        }
        if (firstCandidate.empty()) firstCandidate = physical;
        if (g_engine.tableExists(s.currentDB, physical) ||
            g_engine.viewExists(s.currentDB, physical)) {
            return physical;
        }
    }
    return firstCandidate.empty() ? name : firstCandidate;
}
