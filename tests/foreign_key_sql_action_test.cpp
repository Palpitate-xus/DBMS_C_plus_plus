#include "access/PrimaryKeyIndex.h"
#include "catalog/type_registry.h"
#include "commands/DdlExecutor.h"
#include "commands/TableManage.h"
#include "test_utils.h"

#include <cassert>
#include <iostream>
#include <string>

extern dbms::StorageEngine g_engine;

namespace {

struct ChildReference {
    bool found = false;
    bool isNull = false;
    std::string value;
};

ChildReference childReference(const std::string& database,
                              const std::string& tableName,
                              const std::string& id) {
    const dbms::TableSchema table =
        g_engine.getTableSchema(database, tableName);
    assert(table.len() == 2);
    ChildReference result;
    assert(g_engine.forEachRow(
        database, tableName,
        [&](uint32_t pageId, uint16_t slotId, const char* data,
            size_t length) {
            const std::string row(data, length);
            if (g_engine.extractColumnValue(
                    row, table, 0, database, true) != id) {
                return;
            }
            result.found = true;
            const int64_t rid =
                dbms::StorageEngine::encodeRid(pageId, slotId);
            result.isNull = g_engine.isColumnNullByRid(
                database, tableName, rid, 1);
            result.value = g_engine.extractColumnValue(
                row, table, 1, database, true);
        }));
    return result;
}

void checkOidParentProbe(dbms::DdlExecutor& ddl, Session& session) {
    using namespace dbms;
    const auto& database = session.currentDB;
    assert(!ddl.executeSql("CREATE TABLE oid_parent(k oid PRIMARY KEY)", session));
    assert(!ddl.executeSql("CREATE TABLE oid_child(id int PRIMARY KEY, v int REFERENCES oid_parent(k))", session));
    assert(g_engine.insert(database, "oid_parent", {{"k", "1"}}) == DBStatus::OK);
    assert(g_engine.insert(database, "oid_parent", {{"k", "4294967295"}}) == DBStatus::OK);
    assert(g_engine.insert(database, "oid_child", {{"id", "1"}, {"v", "1"}}) == DBStatus::OK);

    // A missing index entry for -1 must fall back to the visible parent.
    // A stale entry for -2 pointing at that same row is not a match.
    const auto table = g_engine.getTableSchema(database, "oid_parent");
    const auto valid = table.buildPKValue({{"k", "4294967295"}});
    const auto stale = table.buildPKValue({{"k", "4294967294"}});
    auto* index = g_engine.getPKIndex(database, "oid_parent");
    int64_t rid;
    assert(index && index->searchChecked(valid, rid) == BPTree::SearchResult::Found);
    assert(index->remove(valid) && index->insert(stale, rid));
    for (const auto& value : {"-1", "-2"}) {
        assert(g_engine.beginTransaction(database) == DBStatus::OK);
        assert(g_engine.beginSqlCommand());
        const auto status = g_engine.update(database, "oid_child", {{"v", value}}, {"=id 1"});
        assert(status == (std::string(value) == "-1" ? DBStatus::OK : DBStatus::FOREIGN_KEY_VIOLATION));
        assert(g_engine.rollbackTransaction() == DBStatus::OK);
    }
    index = g_engine.getPKIndex(database, "oid_parent");
    assert(index && index->remove(stale) && index->insert(valid, rid));
    assert(childReference(database, "oid_child", "1").value == "1");
}

void checkCompositeParentProbe(dbms::DdlExecutor& ddl, Session& session) {
    using namespace dbms;
    const auto& database = session.currentDB;
    assert(!ddl.executeSql("CREATE TABLE pair_parent (a int, b int, PRIMARY KEY (a,b))", session));
    assert(!ddl.executeSql("CREATE TABLE pair_child (id int PRIMARY KEY, x int, y int, "
                           "CONSTRAINT pair_fk FOREIGN KEY (x,y) REFERENCES pair_parent(b,a) MATCH FULL)", session));
    const auto child = g_engine.getTableSchema(database, "pair_child");
    assert(child.fks.size() == 1 && child.fks.front().matchFull);
    const auto parent = g_engine.getTableSchema(database, "pair_parent");
    const std::map<std::string, std::string> one{{"a", "1"}, {"b", "7"}};
    const std::map<std::string, std::string> two{{"a", "2"}, {"b", "7"}};
    assert(g_engine.insert(database, "pair_parent", one) == DBStatus::OK);
    assert(g_engine.insert(database, "pair_parent", two) == DBStatus::OK);
    const auto tree = [&] { return g_engine.getPKIndex(database, "pair_parent"); };
    auto* index = tree();
    assert(index && index->hasCompletePrimaryKeys());
    const auto key = primary_key_index::keyForValues(parent, *index, one);
    const auto wrong = primary_key_index::keyForValues(parent, *index, {{"a", "3"}, {"b", "7"}});
    const auto first = index->searchMulti(key);
    const auto second = index->searchMulti(primary_key_index::keyForValues(parent, *index, two));
    assert(first.size() == 1 && second.size() == 1);

    // A missing index entry must not hide a visible parent. A stale entry
    // with one equal field must not satisfy the complete foreign key.
    assert(index->removeMulti(key, first.front()));
    assert(index->insertMulti(wrong, second.front()));
    assert(g_engine.beginTransaction(database) == DBStatus::OK);
    assert(g_engine.insert(database, "pair_child", {{"id", "1"}, {"x", "7"}, {"y", "1"}}) == DBStatus::OK);
    assert(g_engine.commitTransaction() == DBStatus::OK);
    assert(g_engine.beginTransaction(database) == DBStatus::OK);
    assert(g_engine.insert(database, "pair_child", {{"id", "2"}, {"x", "7"}, {"y", "3"}}) ==
           DBStatus::FOREIGN_KEY_VIOLATION);
    assert(g_engine.rollbackTransaction() == DBStatus::OK);
    // Changing an existing reference must check the entire new key as well.
    // The index still has the wrong RID for (3,7) and no RID for (1,7).
    assert(g_engine.beginTransaction(database) == DBStatus::OK);
    assert(g_engine.beginSqlCommand());
    assert(g_engine.update(database, "pair_child", {{"y", "3"}}, {"=id 1"}) ==
           DBStatus::FOREIGN_KEY_VIOLATION);
    assert(g_engine.rollbackTransaction() == DBStatus::OK);
    assert(g_engine.beginTransaction(database) == DBStatus::OK);
    assert(g_engine.beginSqlCommand());
    assert(g_engine.update(database, "pair_child", {{"y", "2"}}, {"=id 1"}) == DBStatus::OK);
    assert(g_engine.finishSqlCommand() && g_engine.beginSqlCommand());
    assert(g_engine.update(database, "pair_child", {{"y", "1"}}, {"=id 1"}) == DBStatus::OK);
    assert(g_engine.rollbackTransaction() == DBStatus::OK);

    index = tree();
    assert(index && index->removeMulti(wrong, second.front()));
    assert(index->insertMulti(key, first.front()));
    assert(g_engine.query(database, "pair_child", {}, {"id"}, {}).size() == 1);

    // The reverse lookup must also survive a missing entry, a stale entry
    // for an unreferenced key and a stale entry hiding a real reference.
    assert(!ddl.executeSql("CREATE INDEX by_pair ON pair_child(y,x)", session));
    const auto childTree = [&] { return g_engine.getCompositeIndexTree(database, "pair_child", "by_pair"); };
    std::string childKey;
    int64_t childRid = 0;
    assert(g_engine.forEachRow(database, "pair_child",
        [&](uint32_t page, uint16_t slot, const char* data, size_t length) {
            childRid = StorageEngine::encodeRid(page, slot);
            childKey = g_engine.buildCompositeKey(std::string(data, length), child, {"y", "x"}, database);
        }));
    auto* secondary = childTree();
    int64_t actual;
    assert(secondary && secondary->searchChecked(childKey, actual) == BPTree::SearchResult::Found);
    assert(actual == childRid && secondary->removeMulti(childKey, childRid));
    const auto removeParent = [&](const std::string& a, DBStatus expected) {
        assert(g_engine.beginTransaction(database) == DBStatus::OK);
        assert(g_engine.beginSqlCommand());
        assert(g_engine.remove(database, "pair_parent", {"=a " + a}) == expected);
        assert(g_engine.rollbackTransaction() == DBStatus::OK);
    };
    removeParent("1", DBStatus::FOREIGN_KEY_VIOLATION);
    assert(g_engine.insert(database, "pair_parent", {{"a", "3"}, {"b", "7"}}) == DBStatus::OK);
    assert(g_engine.insert(database, "pair_child", {{"id", "2"}, {"x", "7"}, {"y", "3"}}) == DBStatus::OK);
    int64_t otherRid = childRid;
    assert(g_engine.forEachRow(database, "pair_child",
        [&](uint32_t page, uint16_t slot, const char*, size_t) {
            const auto rid = StorageEngine::encodeRid(page, slot);
            if (rid != childRid) otherRid = rid;
        }));
    assert(otherRid != childRid && childTree()->insertMulti(childKey, otherRid));
    removeParent("1", DBStatus::FOREIGN_KEY_VIOLATION);
    assert(childTree()->removeMulti(childKey, otherRid));
    assert(childTree()->insertMulti(childKey, childRid));
    const std::string unusedKey = std::string("2") + '\x01' + "7";
    assert(childTree()->insertMulti(unusedKey, childRid));
    removeParent("2", DBStatus::OK);
    assert(childTree()->removeMulti(unusedKey, childRid));
}

}  // namespace

int main() {
    dbms::TypeRegistry::instance().bootstrap();
    const std::string testName = "foreign_key_sql_action";
    const std::string database = testDbPath(testName);
    cleanupTestDb(testName);
    assert(g_engine.createDatabase(database, "utf8") == dbms::DBStatus::OK);

    Session session;
    session.username = "admin";
    session.permission = 1;
    session.currentDB = database;
    dbms::DdlExecutor ddl;

    assert(!ddl.executeSql("CREATE TABLE parent (id INT PRIMARY KEY)",
                           session));
    assert(!ddl.executeSql(
        "CREATE TABLE table_child ("
        "id INT PRIMARY KEY, parent_id INT, "
        "CONSTRAINT table_child_parent_fk FOREIGN KEY (parent_id) "
        "REFERENCES parent (id) ON DELETE SET NULL ON UPDATE CASCADE)",
        session));
    const dbms::TableSchema child =
        g_engine.getTableSchema(database, "table_child");
    assert(child.fkLen() == 1);
    assert(child.fks[0].onDelete == "setnull");
    assert(child.fks[0].onUpdate == "cascade");

    assert(g_engine.insert(database, "parent", {{"id", "1"}}) ==
           dbms::DBStatus::OK);
    assert(g_engine.insert(database, "table_child",
                           {{"id", "10"}, {"parent_id", "1"}}) ==
           dbms::DBStatus::OK);
    assert(g_engine.update(database, "parent", {{"id", "2"}}, {"=id 1"}) ==
           dbms::DBStatus::OK);
    assert(childReference(database, "table_child", "10").value == "2");
    assert(g_engine.remove(database, "parent", {"=id 2"}) ==
           dbms::DBStatus::OK);
    const ChildReference nulled =
        childReference(database, "table_child", "10");
    assert(nulled.found && nulled.isNull);

    assert(!ddl.executeSql(
        "CREATE TABLE inline_child ("
        "id INT PRIMARY KEY, "
        "parent_id INT REFERENCES parent (id) "
        "ON UPDATE CASCADE ON DELETE SET NULL)",
        session));
    const dbms::TableSchema inlineChild =
        g_engine.getTableSchema(database, "inline_child");
    assert(inlineChild.fkLen() == 1);
    assert(inlineChild.fks[0].onDelete == "setnull");
    assert(inlineChild.fks[0].onUpdate == "cascade");
    assert(g_engine.insert(database, "parent", {{"id", "3"}}) ==
           dbms::DBStatus::OK);
    assert(g_engine.insert(database, "inline_child",
                           {{"id", "30"}, {"parent_id", "3"}}) ==
           dbms::DBStatus::OK);
    assert(g_engine.update(database, "parent", {{"id", "4"}}, {"=id 3"}) ==
           dbms::DBStatus::OK);
    assert(childReference(database, "inline_child", "30").value == "4");
    assert(g_engine.remove(database, "parent", {"=id 4"}) ==
           dbms::DBStatus::OK);
    assert(childReference(database, "inline_child", "30").isNull);

    assert(!ddl.executeSql(
        "CREATE TABLE alter_child (id INT PRIMARY KEY, parent_id INT)",
        session));
    assert(g_engine.insert(database, "parent", {{"id", "5"}}) ==
           dbms::DBStatus::OK);
    assert(g_engine.insert(database, "alter_child",
                           {{"id", "50"}, {"parent_id", "5"}}) ==
           dbms::DBStatus::OK);
    assert(!ddl.executeSql(
        "ALTER TABLE alter_child ADD CONSTRAINT alter_child_parent_fk "
        "FOREIGN KEY (parent_id) REFERENCES parent (id) "
        "ON DELETE SET NULL ON UPDATE CASCADE",
        session));
    const dbms::TableSchema alteredChild =
        g_engine.getTableSchema(database, "alter_child");
    assert(alteredChild.fkLen() == 1);
    assert(alteredChild.fks[0].onDelete == "setnull");
    assert(alteredChild.fks[0].onUpdate == "cascade");
    assert(g_engine.update(database, "parent", {{"id", "6"}}, {"=id 5"}) ==
           dbms::DBStatus::OK);
    assert(childReference(database, "alter_child", "50").value == "6");
    assert(g_engine.remove(database, "parent", {"=id 6"}) ==
           dbms::DBStatus::OK);
    assert(childReference(database, "alter_child", "50").isNull);

    assert(!ddl.executeSql(
        "CREATE TABLE no_action_child ("
        "id INT PRIMARY KEY, parent_id INT, "
        "FOREIGN KEY (parent_id) REFERENCES parent (id) "
        "ON DELETE NO ACTION ON UPDATE RESTRICT)",
        session));
    const dbms::TableSchema noActionChild =
        g_engine.getTableSchema(database, "no_action_child");
    assert(noActionChild.fkLen() == 1);
    assert(noActionChild.fks[0].onDelete == "noaction");
    assert(noActionChild.fks[0].onUpdate == "restrict");

    assert(!ddl.executeSql(
        "CREATE TABLE api_child (id INT PRIMARY KEY, parent_id INT)",
        session));
    assert(g_engine.alterTableAddFKConstraint(
               database, "api_child", "api_child_parent_fk", {"parent_id"},
               "parent", {"id"}, "SET NULL", "NO ACTION") ==
           dbms::DBStatus::OK);
    const dbms::TableSchema apiChild =
        g_engine.getTableSchema(database, "api_child");
    assert(apiChild.fkLen() == 1);
    assert(apiChild.fks[0].onDelete == "setnull");
    assert(apiChild.fks[0].onUpdate == "noaction");

    assert(!ddl.executeSql(
        "CREATE TABLE default_child ("
        "id INT PRIMARY KEY, parent_id INT DEFAULT 100, "
        "FOREIGN KEY (parent_id) REFERENCES parent (id) "
        "ON DELETE SET DEFAULT ON UPDATE SET DEFAULT)",
        session));
    const auto defaultChild = g_engine.getTableSchema(database, "default_child");
    assert(defaultChild.fks.size() == 1);
    assert(defaultChild.fks[0].onDelete == "setdefault");
    assert(defaultChild.fks[0].onUpdate == "setdefault");
    assert(g_engine.insert(database, "parent", {{"id", "90"}}) == dbms::DBStatus::OK);
    assert(g_engine.insert(database, "default_child", {{"id", "1"}, {"parent_id", "90"}})
           == dbms::DBStatus::OK);
    // The new parent key can supply the default for the child.
    assert(g_engine.update(database, "parent", {{"id", "100"}}, {"=id 90"}) == dbms::DBStatus::OK);
    assert(childReference(database, "default_child", "1").value == "100");
    assert(g_engine.remove(database, "parent", {"=id 100"}) == dbms::DBStatus::FOREIGN_KEY_VIOLATION);
    assert(childReference(database, "default_child", "1").value == "100");
    assert(g_engine.alterTableSetDefault(database, "default_child", "parent_id", "NULL")
           == dbms::DBStatus::OK);
    assert(g_engine.remove(database, "parent", {"=id 100"}) == dbms::DBStatus::OK);
    assert(childReference(database, "default_child", "1").isNull);

    assert(ddl.executeSql(
        "CREATE TABLE duplicate_action_child ("
        "id INT PRIMARY KEY, parent_id INT, "
        "FOREIGN KEY (parent_id) REFERENCES parent (id) "
        "ON DELETE CASCADE ON DELETE SET NULL)",
        session));
    assert(!g_engine.tableExists(database, "duplicate_action_child"));

    checkCompositeParentProbe(ddl, session);
    checkOidParentProbe(ddl, session);
    assert(g_engine.dropDatabase(database) == dbms::DBStatus::OK);
    finalCleanupTestData();
    std::cout << "[FOREIGN KEY SQL ACTION] multi-word actions preserved OK"
              << std::endl;
    return 0;
}
