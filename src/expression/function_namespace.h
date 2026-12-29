#pragma once

#include "commands/TableManage.h"
#include "catalog/CatalogService.h"
#include "utils/Session.h"
#include <algorithm>

namespace dbms {
// Metadata-only function lookup path. Temporary namespaces are never implicit
// routine namespaces. pg_catalog is implicit only if not explicitly placed.
inline std::vector<std::string> configuredFunctionNamespaces(const Session* session = currentSession()) {
    std::vector<std::string> path;std::string canonical;
    if(!session || !parseSessionSearchPath(session->searchPath,path,canonical))path={"public"};
    std::vector<std::string> actual;
    for(const auto& entry:path) {
        const auto schema=expandSessionSearchPathEntry(entry,session?session->effectiveUser():std::string{});
        if(schema.empty() || schema=="pg_temp" || schema.rfind("pg_temp_",0)==0)continue;
        if(std::find(actual.begin(),actual.end(),schema)==actual.end())actual.push_back(schema);
    }
    if(std::find(actual.begin(),actual.end(),"pg_catalog")==actual.end())actual.insert(actual.begin(),"pg_catalog");
    return actual;
}

// Resolve existence only when a candidate could come from another schema.
// Explicitly qualified calls use their supplied schema without this step.
inline void filterFunctionNamespaces(StorageEngine& engine, const std::string& database,
                                     std::vector<std::string>& actual) {
    if(!database.empty() && engine.databaseExists(database)) {
        const auto namespaces=engine.catalogService().namespaceSnapshot(database);
        actual.erase(std::remove_if(actual.begin(),actual.end(),[&](const auto& schema) {
            if (schema == "pg_catalog") return false;
            // Native StorageEngine creation persists real schema markers
            // before any catalog is bootstrapped. A pure lookup may read that
            // namespace fact, but must not create/bootstrap a catalog to find
            // it, nor assume public exists after an actual DROP.
            const bool storedName=!schema.empty() && schema.size()<MAX_TABLE_NAME_LEN &&
                schema.find('\0')==std::string::npos && schema.find('/')==std::string::npos &&
                schema.find('\\')==std::string::npos && schema!="." && schema!="..";
            if(storedName && std::filesystem::exists(engine.dbPath(database)/(".schema_"+schema)))return false;
            return std::none_of(namespaces.begin(),namespaces.end(),
                [&](const auto& entry){return entry.nspname==schema;});
        }),actual.end());
    }
}

inline std::vector<std::string> functionNamespaceSearchPath(
    StorageEngine& engine,const std::string& database,const std::string& explicitSchema={}) {
    if (!explicitSchema.empty()) return {explicitSchema};
    auto actual = configuredFunctionNamespaces();
    filterFunctionNamespaces(engine, database, actual);
    return actual;
}
} // namespace dbms
