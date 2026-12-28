#include "catalog/CatalogService.h"
#include "catalog/declared_type.h"
#include "commands/TableManage.h"
#include "commands/DdlExecutor.h"
#include "expression/prepared_query_execution.h"
#include "expression/expr_helper.h"
#include "common/DbError.h"
#include "utils/Session.h"
#include "test_utils.h"
#include <filesystem>
#include <fstream>
#include <iostream>
extern dbms::StorageEngine g_engine;

// Changing search_path between rows must not retarget an already prepared
// conversion. A new execution must resolve the same spelling independently.
static bool checkCastBindings(const std::string& database) {
    using namespace dbms;
    Session session;
    session.currentDB = database;
    session.username = "testuser";
    session.permission = 1;
    struct Restore { Session* old; ~Restore() { setCurrentSession(old); } } restore{currentSession()};
    setCurrentSession(&session);
    DdlExecutor ddl;
    if (ddl.executeSql("CREATE SCHEMA masks", session) ||
        ddl.executeSql("CREATE DOMAIN masks.text AS pg_catalog.text CHECK (VALUE <> 'deny')", session) ||
        ddl.executeSql("CREATE TABLE public.words (v pg_catalog.text)", session))
        return false;
    const auto bind = [&](const std::string& path) {
        session.searchPath = path;
        auto query = std::make_shared<PreparedQuery>(g_engine.prepareBoundQuery(database,
            "SELECT v::text, CAST(v AS text), v::pg_catalog.text, CAST(v AS varchar(2)) FROM public.words"));
        auto* select = dynamic_cast<SelectStmt*>(query->ast.get());
        if (!select || select->selectList.size() != 4) throw std::runtime_error("missing cast targets");
        auto execution = std::make_unique<PreparedQueryExecution>(query, &g_engine, database);
        for (auto& item : select->selectList) execution->prepareExpression(item.expr.get());
        return std::make_pair(query, std::move(execution));
    };
    auto builtin = bind("pg_catalog, public");
    auto domain = bind("masks, pg_catalog, public");
    for (const auto& path : {"pg_catalog, public", "masks, pg_catalog, public"}) {
        session.searchPath = path;
        for (auto* bound : {&builtin, &domain}) {
            auto& execution = *bound->second;
            auto* select = static_cast<SelectStmt*>(bound->first->ast.get());
            for (const std::string input : {"ok", "deny", "after"}) {
                auto row = execution.context();
                execution.setSourceRow(row, bound->first->sourceRanges.front().ordinal,
                                       {ExprValue("text", input)});
                for (size_t i = 0; i < select->selectList.size(); ++i) {
                    const bool rejected = bound == &domain && i < 2 && input == "deny";
                    try {
                        const auto value = execution.evaluate(select->selectList[i].expr.get(), row);
                        if (rejected || value.isNull || value.value != (i == 3 ? input.substr(0, 2) : input))
                            return false;
                    } catch (const DbError& error) {
                        if (!rejected || error.sqlState() != "23514") throw;
                    }
                }
            }
        }
    }
    return true;
}

int main() {
    using namespace dbms;
    struct Case {std::string spelling,state;Oid oid;};
    const Case cases[]={
        {"\"integer\"","42704",0},
        {"\"integer\"[]","42704",0},
        {"pg_catalog.\"integer\"","42704",0},
        {"pg_catalog.\"integer\"[]","42704",0},
        {"\"smallint\"","42704",0},
        {"\"smallint\"[]","42704",0},
        {"pg_catalog.\"smallint\"","42704",0},
        {"pg_catalog.\"smallint\"[]","42704",0},
        {"\"bigint\"","42704",0},
        {"\"bigint\"[]","42704",0},
        {"pg_catalog.\"bigint\"","42704",0},
        {"pg_catalog.\"bigint\"[]","42704",0},
        {"\"boolean\"","42704",0},
        {"\"boolean\"[]","42704",0},
        {"pg_catalog.\"boolean\"","42704",0},
        {"pg_catalog.\"boolean\"[]","42704",0},
        {"\"real\"","42704",0},
        {"\"real\"[]","42704",0},
        {"pg_catalog.\"real\"","42704",0},
        {"pg_catalog.\"real\"[]","42704",0},
        {"\"double precision\"","42704",0},
        {"\"double precision\"[]","42704",0},
        {"pg_catalog.\"double precision\"","42704",0},
        {"pg_catalog.\"double precision\"[]","42704",0},
        {"\"character\"","42704",0},
        {"\"character\"[]","42704",0},
        {"pg_catalog.\"character\"","42704",0},
        {"pg_catalog.\"character\"[]","42704",0},
        {"\"character varying\"","42704",0},
        {"\"character varying\"[]","42704",0},
        {"pg_catalog.\"character varying\"","42704",0},
        {"pg_catalog.\"character varying\"[]","42704",0},
        {"\"bit varying\"","42704",0},
        {"\"bit varying\"[]","42704",0},
        {"pg_catalog.\"bit varying\"","42704",0},
        {"pg_catalog.\"bit varying\"[]","42704",0},
        {"\"decimal\"","42704",0},
        {"\"decimal\"[]","42704",0},
        {"pg_catalog.\"decimal\"","42704",0},
        {"pg_catalog.\"decimal\"[]","42704",0},
        {"\"int4\"","",23},
        {"\"int4\"[]","",1007},
        {"pg_catalog.\"int4\"","",23},
        {"pg_catalog.\"int4\"[]","",1007},
        {"\"int2\"","",21},
        {"\"int2\"[]","",1005},
        {"pg_catalog.\"int2\"","",21},
        {"pg_catalog.\"int2\"[]","",1005},
        {"\"int8\"","",20},
        {"\"int8\"[]","",1016},
        {"pg_catalog.\"int8\"","",20},
        {"pg_catalog.\"int8\"[]","",1016},
        {"\"bool\"","",16},
        {"\"bool\"[]","",1000},
        {"pg_catalog.\"bool\"","",16},
        {"pg_catalog.\"bool\"[]","",1000},
        {"\"float4\"","",700},
        {"\"float4\"[]","",1021},
        {"pg_catalog.\"float4\"","",700},
        {"pg_catalog.\"float4\"[]","",1021},
        {"\"float8\"","",701},
        {"\"float8\"[]","",1022},
        {"pg_catalog.\"float8\"","",701},
        {"pg_catalog.\"float8\"[]","",1022},
        {"\"bpchar\"","",1042},
        {"\"bpchar\"[]","",1014},
        {"pg_catalog.\"bpchar\"","",1042},
        {"pg_catalog.\"bpchar\"[]","",1014},
        {"\"varchar\"","",1043},
        {"\"varchar\"[]","",1015},
        {"pg_catalog.\"varchar\"","",1043},
        {"pg_catalog.\"varchar\"[]","",1015},
        {"\"varbit\"","",1562},
        {"\"varbit\"[]","",1563},
        {"pg_catalog.\"varbit\"","",1562},
        {"pg_catalog.\"varbit\"[]","",1563},
        {"\"numeric\"","",1700},
        {"\"numeric\"[]","",1231},
        {"pg_catalog.\"numeric\"","",1700},
        {"pg_catalog.\"numeric\"[]","",1231},
        {"\"char\"","",18},
        {"\"char\"[]","",1002},
        {"pg_catalog.\"char\"","",18},
        {"pg_catalog.\"char\"[]","",1002},
        {"\"text\"","",25},
        {"\"text\"[]","",1009},
        {"pg_catalog.\"text\"","",25},
        {"pg_catalog.\"text\"[]","",1009},
        {"\"name\"","",19},
        {"\"name\"[]","",1003},
        {"pg_catalog.\"name\"","",19},
        {"pg_catalog.\"name\"[]","",1003},
        {"\"bytea\"","",17},
        {"\"bytea\"[]","",1001},
        {"pg_catalog.\"bytea\"","",17},
        {"pg_catalog.\"bytea\"[]","",1001},
        {"\"_int8\"","",1016},
        {"\"_int8\"[]","42704",0},
        {"pg_catalog.\"_int8\"","",1016},
        {"pg_catalog.\"_int8\"[]","42704",0},
        {"\"_char\"","",1002},
        {"\"_char\"[]","42704",0},
        {"pg_catalog.\"_char\"","",1002},
        {"pg_catalog.\"_char\"[]","42704",0},
    };
    size_t checked=0,failed=0;
    const auto require=[&](bool pass,const std::string& role) {
        ++checked;failed+=!pass;
        std::cout<<"PHYSICAL_CATALOG "<<role<<" pass="<<pass<<'\n';
    };
    const auto database=testDbPath("declared_type_physical_catalog");
    require(g_engine.createDatabase(database)==DBStatus::OK,"create isolated database");
    const auto catalogDirectory=g_engine.dbPath(database)/"pg_catalog";
    const auto diskSnapshot=[&] {
        std::map<std::string,std::string> files;
        if(!std::filesystem::exists(catalogDirectory))return files;
        files.emplace("directory:","");
        for(const auto& entry:std::filesystem::recursive_directory_iterator(catalogDirectory)) {
            const auto relative=entry.path().lexically_relative(catalogDirectory).string();
            if(entry.is_directory())files.emplace("directory:"+relative,"");
            else if(entry.is_regular_file()) {
                std::ifstream input(entry.path(),std::ios::binary);
                if(!input)throw std::runtime_error("cannot read actual catalog fixture file");
                const std::string bytes((std::istreambuf_iterator<char>(input)),std::istreambuf_iterator<char>());
                if(input.bad())throw std::runtime_error("cannot finish actual catalog fixture file read");
                files.emplace("file:"+relative,bytes);
            } else throw std::runtime_error("unexpected catalog fixture file kind");
        }
        return files;
    };
    // CREATE publishes real system metadata. Recreate the original legacy
    // no-image fixture before taking its baseline; preserve all original
    // cold lookup, no-allocation and byte-equality assertions.
    g_engine.catalogService().evict(database);
    require(std::filesystem::remove_all(g_engine.dbPath(database)/"pg_catalog")>0,
        "prepare legacy database without a catalog image");
    const auto diskBefore=diskSnapshot();
    const auto before=g_engine.catalogService().metadataSnapshot(database);
    require(before.types.empty() && before.namespaces.empty() && !g_engine.catalogService().has(database),
        "actual cold catalog before type lookup");
    for(const auto& expected:cases) {
        const auto check=[&](const std::string& role,const auto& lookup) {
            std::string state;Oid oid=0;
            try{oid=lookup();}catch(const DbError& error){state=error.sqlState();}
            require(state==expected.state && (!state.empty() || oid==expected.oid),role+" "+expected.spelling);
        };
        check("native no-callback declaration identity",[&] {
            const auto query=prepareQuery("SELECT NULL::"+expected.spelling+" AS value WHERE false",{},{});
            return query.output.size()==1?query.output[0].typeOid:Oid(0);
        });
        check("standalone physical identity",[&]{return resolveDeclaredTypeName(expected.spelling,nullptr,nullptr).typeOid;});
        check("cold scalar input identity",[&]{return mapBuiltinTypeNameToOid(
            ExprHelper::declaredTypeInput(expected.spelling,database,&g_engine));});
        check("cold prepare without value demand",[&] {
            const auto query=g_engine.prepareBoundQuery(database,"SELECT NULL::"+expected.spelling+" AS value WHERE false");
            return query.output.size()==1?query.output[0].typeOid:Oid(0);
        });
    }
    // A metadata-free binder owns builtins, never an ambient session's
    // custom type catalog. An explicitly supplied declaration callback wins.
    QueryBindingMetadata custom;
    size_t declarations=0;
    custom.declaredType=[&](const std::string&) {
        ++declarations;
        return QueryOutputColumn{"","\"application\".\"bpchar\"",false,0,900001,17};
    };
    for(const auto* spelling:{"pg_catalog.bpchar","\"application\".\"bpchar\""}) {
        const auto query=prepareQuery(std::string("SELECT NULL::")+spelling+" AS value WHERE false",{},custom);
        require(query.output.size()==1 && query.output[0].type=="\"application\".\"bpchar\"" &&
            query.output[0].typeOid==900001 && query.output[0].typeMod==17,"explicit caller-owned type callback");
    }
    require(declarations==2,"explicit declaration callback, not default builtin lookup");
    bool noValuePass=false;
    try {
        const auto noValue=prepareQuery("SELECT ARRAY[(1/0)::pg_catalog.int4,2::integer] AS value WHERE false",{},{});
        noValuePass=noValue.output.size()==1 && noValue.output[0].type=="integer[]" && noValue.output[0].typeOid==1007;
    } catch(const DbError& error) {std::cerr<<"native no-value declaration SQLSTATE="<<error.sqlState()<<'\n';}
    require(noValuePass,"native type inference does not execute division by zero");
    const auto after=g_engine.catalogService().metadataSnapshot(database);
    require(after.types.empty() && after.namespaces.empty() && !g_engine.catalogService().has(database),
        "type lookup/preparation did not initialize or write catalog");
    require(diskSnapshot()==diskBefore,"cold lookup left catalog directory/file bytes unchanged");
    (void)g_engine.catalogService().get(database);
    const auto metadata=g_engine.catalogService().metadataSnapshot(database);
    require(!metadata.types.empty(),"actual initialized catalog");
    for(const auto& expected:cases) {
        const auto check=[&](const std::string& role,const auto& lookup) {
            std::string state;Oid oid=0;
            try{oid=lookup();}catch(const DbError& error){state=error.sqlState();}
            require(state==expected.state && (!state.empty() || oid==expected.oid),role+" "+expected.spelling);
        };
        check("copied initialized physical identity",[&]{return resolveDeclaredTypeName(expected.spelling,&metadata,nullptr).typeOid;});
        check("initialized prepare without value demand",[&] {
            const auto query=g_engine.prepareBoundQuery(database,"SELECT NULL::"+expected.spelling+" AS value WHERE false");
            return query.output.size()==1?query.output[0].typeOid:Oid(0);
        });
    }
    // The qualified builtin shortcut and the normal lookup must agree
    // on invalid declarations as well as on the selected input codec.
    const auto outcome=[](const auto& resolve) {
        try {return "type " + resolve();}
        catch(const DbError& error) {return "error " + error.sqlState();}
    };
    const auto checkInput=[&](const std::string& spelling) {
        const auto actual=outcome([&]{return ExprHelper::declaredTypeInput(spelling,database,&g_engine);});
        const auto reference=outcome([&]{return resolveDeclaredTypeName(spelling,&metadata,nullptr).inputType;});
        require(actual==reference,"input codec "+spelling+" got "+actual+" expected "+reference);
    };
    size_t variants=0;
    for(const auto& type:CatalogManager::builtinTypeRows()) {
        if(type.typnamespace!=11)continue;
        for(const auto& name:{"pg_catalog."+type.typname,"PG_CATALOG."+type.typname,
                              R"("pg_catalog".)"+quotedTypeIdentifier(type.typname)}) {
            for(const auto* suffix:{"","[]","(5)","(4,2)","(2)[]","[][]"}) {
                checkInput(name+suffix);
                ++variants;
            }
        }
    }
    for(const auto* spelling:{"pg_catalog.integer",R"(pg_catalog."integer")",R"(pg_catalog."int4"[])",
        "pg_catalog.DOUBLE PRECISION","pg_catalog.boolean","pg_catalog.foo","pg_catalog.int4(1)",
        R"("PG_CATALOG".int4)",R"(pg_catalog."array")","private.int4","pg_catalog.numeric(2,1)[]",
        "pg_catalog.bit(3)[]","pg_catalog.varbit(6)",R"(pg_catalog."char")",R"("pg_catalog.int4")"})
        checkInput(spelling);
    bool shared=true;
    for(const auto& expected:CatalogManager::builtinTypeRows()) {
        const auto found=std::find_if(metadata.types.begin(),metadata.types.end(),
            [&](const PgTypeRow& type){return type.oid==expected.oid;});
        shared=shared && found!=metadata.types.end() && found->typnamespace==expected.typnamespace &&
            found->typname==expected.typname && found->typlen==expected.typlen &&
            found->typtype==expected.typtype && found->typcategory==expected.typcategory &&
            found->typelem==expected.typelem && found->typarray==expected.typarray;
    }
    require(shared,"pure physical definitions equal actual initialized rows");
    require(checkCastBindings(database), "execution-local cast targets and per-row domain checks");
    std::cout<<"PHYSICAL_CATALOG_CHECKED="<<checked<<" FAILED="<<failed<<'\n';
    return variants>0 && checked==635+variants+16 && !failed?0:1;
}
