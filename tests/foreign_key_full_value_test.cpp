#include "catalog/type_registry.h"
#include "access/BPTree.h"
#include "commands/TableManage.h"
#include "Session.h"
#include "test_utils.h"

#include <iostream>
#include <string>
#include <vector>

extern dbms::StorageEngine g_engine;

int main() {
    using namespace dbms;
    using SqlRow = StorageEngine::SqlRow;
    TypeRegistry::instance().bootstrap();
    const std::string database=testDbPath("fk_full_value");
    size_t controls=0,failures=0;
    const auto check=[&](bool pass,const std::string& label){
        ++controls;
        if(!pass){++failures;std::cerr<<"FK_FULL_VALUE_FAILURE "<<label<<'\n';}
    };
    check(g_engine.createDatabase(database,"utf8")==DBStatus::OK,"owned database");
    Session session;session.username="testuser";session.permission=1;session.currentDB=database;
    setCurrentSession(&session);
    struct Clear {~Clear(){setCurrentSession(nullptr);}} clear;
    struct Value {std::string parent,missing;};
    const std::vector<Value> values={
        {"abcdefghijklmnopqrstA","abcdefghijklmnopqrstB"},
        {"abcdefghijklmnopqrst","abcdefghijklmnopqrstZ"},
        {"abcdefghijklmnopqrs","abcdefghijklmnopqrst"},
        {"汉汉汉汉汉汉abA","汉汉汉汉汉汉abB"},
        {"","not-present"},
        {"NULL","NULL-but-not-null"},
        {std::string(127,'a')+"x",std::string(127,'a')+"y"}
    };
    for(size_t i=0;i<values.size();++i) {
        const auto parent="p"+std::to_string(i),child="c"+std::to_string(i);
        TableSchema referenced;referenced.tablename=parent;
        auto key=makeVarCharColumn("v",false,256);key.isPrimaryKey=true;
        referenced.append(key);
        check(g_engine.createTable(database,referenced)==DBStatus::OK,"parent schema");
        check(g_engine.insertRow(database,parent,{{"v",values[i].parent}})==DBStatus::OK,"parent row");
        TableSchema local;local.tablename=child;
        local.append(makeIntColumn("id",false,4,true));
        local.append(makeVarCharColumn("v",true,256));
        ForeignKey fk;fk.colNames={"v"};fk.refTable=parent;fk.refCols={"v"};
        local.appendFK(fk);
        check(g_engine.createTable(database,local)==DBStatus::OK,"child schema");
        check(g_engine.insertRow(database,child,{{"id",std::string("1")},{"v",values[i].missing}})==
            DBStatus::FOREIGN_KEY_VIOLATION,"prefix match is not a parent");
        check(g_engine.query(database,child,{},{"id"},{}).empty(),"rejected insert has no row");
        check(g_engine.insertRow(database,child,{{"id",std::string("2")},{"v",values[i].parent}})==
            DBStatus::OK,"exact parent succeeds");
        check(g_engine.insertRow(database,child,{{"id",std::string("3")},{"v",std::nullopt}})==
            DBStatus::OK,"SQL NULL does not require parent");
        check(g_engine.query(database,child,{},{"id"},{}).size()==2,"only exact and NULL rows");
    }
    struct TypedValue {Column column;std::string parent,missing;};
    const std::vector<TypedValue> typed={
        {makeINetColumn("v",false),"192.0.2.1","192.0.2.2"},
        {makeMacAddrColumn("v",false),"08-00-2b-01-02-03","08-00-2b-01-02-04"},
        {makeDateColumn("v",false),"2000-1-1","2000-1-2"},
        {makeTimestamptzColumn("v",false),"2000-01-01 00:00:00+00","2000-01-01 00:00:01+00"}
    };
    session.timeZone="America/New_York";session.timezoneOffsetMinutes=-300;
    for(size_t i=0;i<typed.size();++i) {
        const auto parent="typed_p"+std::to_string(i),child="typed_c"+std::to_string(i);
        TableSchema referenced;referenced.tablename=parent;
        Column key=typed[i].column;key.isPrimaryKey=true;referenced.append(key);
        check(g_engine.createTable(database,referenced)==DBStatus::OK,"typed parent schema");
        check(g_engine.insertRow(database,parent,{{"v",typed[i].parent}})==DBStatus::OK,"typed parent row");
        TableSchema local;local.tablename=child;local.append(makeIntColumn("id",false,4,true));
        key.isPrimaryKey=false;key.isNull=true;local.append(key);
        ForeignKey fk;fk.colNames={"v"};fk.refTable=parent;fk.refCols={"v"};local.appendFK(fk);
        check(g_engine.createTable(database,local)==DBStatus::OK,"typed child schema");
        check(g_engine.insertRow(database,child,{{"id",std::string("1")},{"v",typed[i].missing}})==
            DBStatus::FOREIGN_KEY_VIOLATION,"typed nonexistent parent rejected");
        check(g_engine.query(database,child,{},{"id"},{}).empty(),"typed rejection atomic");
        check(g_engine.insertRow(database,child,{{"id",std::string("2")},{"v",typed[i].parent}})==
            DBStatus::OK,"typed and alternate spelling exact parent accepted");
        check(g_engine.insertRow(database,child,{{"id",std::string("3")},{"v",std::nullopt}})==
            DBStatus::OK,"typed SQL NULL accepted");
        check(g_engine.query(database,child,{},{"id"},{}).size()==2,"typed exact and NULL rows only");
    }
    TableSchema parent;
    parent.tablename = "indexed_parent";
    parent.append(makeIntColumn("id", false, 4, true));
    auto uniqueColumn = makeIntColumn("code", true, 4);
    uniqueColumn.isUnique = true;
    parent.append(uniqueColumn);
    check(g_engine.createTable(database, parent) == DBStatus::OK, "indexed parent schema");
    check(g_engine.insertRow(database, parent.tablename, SqlRow{
        {"id", "1"}, {"code", std::nullopt}}) == DBStatus::OK, "parent NULL");
    check(g_engine.insertRow(database, parent.tablename, SqlRow{
        {"id", "2"}, {"code", "7"}}) == DBStatus::OK, "parent value");

    TableSchema child;
    child.tablename = "indexed_child";
    child.append(makeIntColumn("id", false, 4, true));
    child.append(makeIntColumn("code", true, 4));
    ForeignKey key;
    key.name = "indexed_fk";
    key.refTable = parent.tablename;
    key.colNames = {"code"};
    key.refCols = {"code"};
    key.onUpdate = key.onDelete = "noaction";
    child.appendFK(key);
    check(g_engine.createTable(database, child) == DBStatus::OK, "indexed child schema");
    check(g_engine.setStorageParams(database, child.tablename, {
        {"constraint.indexed_fk.deferrable", "1"},
        {"constraint.indexed_fk.initially_deferred", "1"}}) == DBStatus::OK, "deferred metadata");

    auto* primary = g_engine.getPKIndex(database, parent.tablename);
    const auto parentIndex = [&] {
        return g_engine.getSecondaryIndex(database, parent.tablename, "code");
    };
    auto* index = parentIndex();
    int64_t nullRow = -1;
    int64_t valueRow = -1;
    check(primary && primary->search(parent.buildPKValue({{"id", "1"}}), nullRow) &&
        primary->search(parent.buildPKValue({{"id", "2"}}), valueRow), "retrieve fixture row positions");
    if (!index || nullRow < 0 || valueRow < 0) return 1;

    const auto insertAndCommit = [&](const std::string& code, DBStatus expected) {
        check(g_engine.beginTransaction(database) == DBStatus::OK, "begin deferred lookup");
        check(g_engine.insertRow(database, child.tablename, SqlRow{{"id", "1"}, {"code", code}})
            == DBStatus::OK, "queue deferred lookup");
        check(g_engine.commitTransaction() == expected, "deferred lookup status for " + code);
    };
    // Modify only the disposable index. A stale positive and a missing
    // mapping must both be decided by visible, complete heap values.
    check(index->insertMulti("0", nullRow), "seed stale NULL row entry");
    check(index->insertMulti("6", valueRow), "seed mismatched value entry");
    insertAndCommit("0", DBStatus::FOREIGN_KEY_VIOLATION);
    insertAndCommit("6", DBStatus::FOREIGN_KEY_VIOLATION);
    index = parentIndex();
    check(index && index->removeMulti("0", nullRow) && index->removeMulti("6", valueRow) &&
        index->removeMulti("7", valueRow), "remove only fixture entries");
    insertAndCommit("7", DBStatus::OK);
    index = parentIndex();
    check(index && index->insertMulti("7", valueRow), "restore valid index entry");
    check(g_engine.query(database, child.tablename, {}, {"code"}, {}).size() == 1,
        "only the exact parent reference survived");
    std::cout<<"FK_FULL_VALUE_NATIVE_COMPLETE "<<controls<<" FAILURES "<<failures<<'\n';
    return controls==109 && failures==0?0:1;
}
