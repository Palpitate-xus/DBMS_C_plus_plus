#include "Session.h"
#include "common/DbError.h"
#include "catalog/type_registry.h"
#include "commands/DdlExecutor.h"
#include "commands/TableManage.h"
#include "expression/expr_helper.h"
#include "test_utils.h"
#include <cassert>
#include <iostream>
#include <sstream>

extern dbms::StorageEngine g_engine;
int main() {
    dbms::TypeRegistry::instance().bootstrap();
    const std::string name = "routine_array_signature";
    cleanupTestDb(name);
    const auto database = testDbPath(name);
    assert(g_engine.createDatabase(database, "utf8") == dbms::DBStatus::OK);
    Session session;
    session.username = "testuser"; session.permission = 1; session.currentDB = database;
    dbms::setCurrentSession(&session);
    dbms::DdlExecutor ddl;
    assert(!ddl.executeSql("CREATE FUNCTION f(p INT[]) RETURNS INT LANGUAGE plpgsql AS $$BEGIN RETURN 77; END$$", session));
    auto stored = g_engine.getUDF(database, "f");
    assert(stored.paramTypes.size() == 1 &&
           dbms::ExprHelper::canonicalResultTypeName(stored.paramTypes[0]) == "integer[]");
    const auto reject = [&](const std::string& sql, const char* state) {
        std::ostringstream diagnostic;
        auto* previous = std::cout.rdbuf(diagnostic.rdbuf());
        bool failed;
        std::string thrownState;
        try {
            failed = ddl.executeSql(sql, session);
        } catch (const dbms::DbError& error) {
            failed = true;
            thrownState = error.sqlState();
        }
        std::cout.rdbuf(previous);
        std::cout << "ROUTINE_ARRAY_REJECT " << diagnostic.str();
        assert(failed && (thrownState == state || diagnostic.str().find(state) != std::string::npos));
    };
    // Different parameter types create distinct overloads. Changing only
    // the result declaration of an existing signature is rejected.
    assert(!ddl.executeSql("CREATE OR REPLACE FUNCTION f(p INT) RETURNS INT LANGUAGE plpgsql AS $$BEGIN RETURN 88; END$$", session));
    assert(!ddl.executeSql("CREATE OR REPLACE FUNCTION f(p TEXT[]) RETURNS INT LANGUAGE plpgsql AS $$BEGIN RETURN 99; END$$", session));
    assert(g_engine.getUDFOverloads(database, "f").size() == 3);
    assert(g_engine.getUDFBySignature(database, "f", stored.paramTypeOids).expression == stored.expression);
    reject("CREATE OR REPLACE FUNCTION f(p INT[]) RETURNS INT[] LANGUAGE plpgsql AS $$BEGIN RETURN p; END$$", "42P13");
    assert(!ddl.executeSql("CREATE OR REPLACE FUNCTION f(p INTEGER[][]) RETURNS INTEGER LANGUAGE plpgsql AS $$BEGIN RETURN 78; END$$", session));
    assert(dbms::ExprHelper::canonicalResultTypeName(g_engine.getUDFBySignature(database, "f", stored.paramTypeOids).paramTypes[0]) == "integer[]");
    reject("CREATE FUNCTION invalid_array(p imaginary[]) RETURNS INT LANGUAGE plpgsql AS $$BEGIN RETURN 1; END$$", "42704");
    reject("CREATE FUNCTION invalid_void_array(p VOID[]) RETURNS INT LANGUAGE plpgsql AS $$BEGIN RETURN 1; END$$", "42704");
    assert(!g_engine.udfExists(database, "invalid_array") && !g_engine.udfExists(database, "invalid_void_array"));
    reject("DROP FUNCTION f", "42725");
    assert(!ddl.executeSql("DROP FUNCTION f(integer[])", session));
    assert(!ddl.executeSql("DROP FUNCTION f(integer)", session));
    assert(!ddl.executeSql("DROP FUNCTION f(text[])", session));
    dbms::setCurrentSession(nullptr);
    assert(g_engine.dropDatabase(database) == dbms::DBStatus::OK);
    finalCleanupTestData();
    std::cout << "[ROUTINE ARRAY SIGNATURE] passed\n";
}
