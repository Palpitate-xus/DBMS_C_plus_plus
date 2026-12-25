#include "commands/DdlExecutor.h"
#include "commands/RoutineStore.h"
#include "commands/TableManage.h"
#include "catalog/CatalogService.h"
#include "test_utils.h"
#include <cassert>
#include <filesystem>
#include <fstream>
#include <iostream>

extern dbms::StorageEngine g_engine;

int main() {
    using namespace dbms;
    TypeRegistry::instance().bootstrap();
    const std::string name = "schema_routine_namespace_identity";
    const std::string db = testDbPath(name);
    cleanupTestDb(name);
    assert(g_engine.createDatabase(db) == DBStatus::OK);
    Session session;
    session.username = "schema_owner";
    session.permission = 1;
    session.currentDB = db;
    Session* previous = currentSession();
    setCurrentSession(&session);
    struct Restore { Session* previous; ~Restore() { setCurrentSession(previous); } } restore{previous};
    DdlExecutor ddl;
    assert(!ddl.executeSql("CREATE SCHEMA app_aux", session));

    // Preserve the original low-level call. Its existing explicit schema
    // argument defaults to public; decoded dots remain name bytes.
    assert(g_engine.createUDF(db, "app_aux.bump", "x", "x + 1") == DBStatus::OK);
    assert(g_engine.udfExists(db, "app_aux.bump", "public"));
    assert(!g_engine.udfExists(db, "bump", "app_aux"));
    RoutineStore store(g_engine.dbPath(db));
    const auto dotted = store.path("public", "app_aux.bump", {INVALID_OID});
    const auto qualified = store.path("app_aux", "bump", {23});
    assert(dotted != qualified && std::filesystem::is_regular_file(dotted));
    assert(!std::filesystem::exists(qualified));
    assert(store.mayHaveCandidates("public", "app_aux.bump"));
    assert(!store.mayHaveCandidates("app_aux", "bump"));
    // A lookup may skip a namespace only if both storage formats are
    // absent. Do not decode a legacy file just to test its presence.
    const auto root = g_engine.dbPath(db) / ".funcs";
    for (const std::string schema : {"public", "app_aux"}) {
        const auto dir = schema == "public" ? root : root / ".namespaces" / schema;
        std::filesystem::create_directories(dir);
        const auto file = dir / "nextval.func";
        assert(!store.mayHaveCandidates(schema, "nextval"));
        std::ofstream(file) << "legacy";
        assert(store.mayHaveCandidates(schema, "nextval"));
        std::filesystem::remove(file);
        assert(!store.mayHaveCandidates(schema, "nextval"));
    }
    // The original API call omitted its argument type. An explicitly
    // typed text overload can coexist with it in public. Repeating that
    // same SQL declaration must fail without replacing either overload.
    const std::string textOverload = "CREATE FUNCTION public.\"app_aux.bump\"(x TEXT) "
                                     "RETURNS TEXT LANGUAGE SQL AS $$SELECT x$$";
    assert(!ddl.executeSql(textOverload, session));
    try {
        ddl.executeSql(textOverload, session);
        assert(false && "duplicate signature was accepted");
    } catch (const DbError& error) {
        assert(error.sqlState() == "42723");
    }
    assert(std::filesystem::is_regular_file(store.path("public", "app_aux.bump", {25})));
    const auto original = store.find("public", "app_aux.bump", {INVALID_OID});
    assert(original && original->body == "x + 1" && std::filesystem::is_regular_file(dotted));
    assert(g_engine.getUDFOverloads(db, "app_aux.bump", "public").size() == 2);
    assert(!ddl.executeSql("CREATE FUNCTION app_aux.bump(x INT) RETURNS INT LANGUAGE SQL AS $$SELECT x+1$$", session));
    assert(g_engine.udfExists(db, "bump", "app_aux"));
    assert(std::filesystem::is_regular_file(qualified));

    assert(g_engine.dropSchema(db, "app_aux", false) == DBStatus::INVALID_VALUE);
    assert(g_engine.udfExists(db, "app_aux.bump", "public"));
    assert(g_engine.udfExists(db, "bump", "app_aux"));
    assert(g_engine.dropSchema(db, "app_aux", true) == DBStatus::OK);
    assert(g_engine.udfExists(db, "app_aux.bump", "public"));
    assert(!g_engine.udfExists(db, "bump", "app_aux"));
    assert(!g_engine.schemaExists(db, "app_aux"));
    assert(!g_engine.inTransaction());
    assert(g_engine.dropDatabase(db) == DBStatus::OK);
    cleanupTestDb(name);
    std::cout << "[SCHEMA ROUTINE IDENTITY] canonical API/path and same SQL identity controls passed\n";
}
