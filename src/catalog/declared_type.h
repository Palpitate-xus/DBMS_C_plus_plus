#pragma once
#include "catalog/RelationSearchPath.h"
#include "catalog/catalog.h"
#include "catalog/type_registry.h"
#include "catalog/systables.h"
#include "parser/parser.h"
#include "utils/Session.h"
#include "common/DbError.h"
#include "utils/interval_type.h"
#include <algorithm>

namespace dbms {
struct DeclaredTypeBinding {
    std::string typeName; // real result identity, without modifiers
    std::string inputType; // same identity plus the actual input modifiers
    Oid typeOid=INVALID_OID;
};

// Copied namespace values only. This does not create a Session or retain
// one, and contains no transaction/provider/parameter execution state.
struct DeclaredTypeNamespace {
    std::vector<std::string> schemas;
    std::string temporarySchema;
};
inline DeclaredTypeNamespace freezeDeclaredTypeNamespace(const Session* session) {
    return {effectiveRelationSearchPath(session), activeTemporarySchema(session)};
}

// A declaration keeps quoted names even when a display name could omit the quotes.
inline std::string quotedTypeIdentifier(const std::string& name) {
    std::string result = "\"";
    for (char c : name) {
        result += c;
        if (c == '"') result += c;
    }
    return result + '"';
}

// SQL grammar keywords bind to pg_catalog even when a same-named
// quoted domain is visible. Keep domain ancestry and cast lookup in sync.
inline const char* declaredTypeKeyword(const std::string& spelling) {
    if (spelling.empty() || spelling.front() == '"' || spelling.find('.') != std::string::npos)
        return nullptr;
    // Schema lookup also runs while the storage engine flushes its caches
    // at shutdown. This table must not require a static destructor.
    static constexpr std::pair<const char*, const char*> syntaxAliases[] = {
        {"integer","int4"},{"int","int4"},{"smallint","int2"},{"bigint","int8"},
        {"boolean","bool"},{"real","float4"},{"double precision","float8"},
        {"character","bpchar"},{"char","bpchar"},{"character varying","varchar"},
        {"varchar","varchar"},{"bit","bit"},{"bit varying","varbit"},
        {"numeric","numeric"},{"decimal","numeric"},{"dec","numeric"},
        {"time","time"},{"timestamp","timestamp"},{"interval","interval"},{"json","json"}
    };
    const auto lower = SQLParser::toLower(spelling);
    for (const auto& alias : syntaxAliases)
        if (lower == alias.first) return alias.second;
    return nullptr;
}

// A copied catalog generation owns named declarations; syntax aliases select
// catalog builtins. No routine/value/row is consulted to resolve a type.
inline DeclaredTypeBinding resolveDeclaredTypeName(const std::string& spelling,
    const CatalogManager::MetadataSnapshot* catalog,const Session* session,
    const DeclaredTypeNamespace* frozenNamespace = nullptr) {
    auto declaration=SQLParser::parseTypeSpecification(spelling);
    CatalogManager::QualifiedName requested;
    if (const auto* keyword = declaredTypeKeyword(declaration.typeName)) {
        requested.schema = "pg_catalog";
        requested.name = keyword;
    } else if(!CatalogManager::parseQualifiedName(declaration.typeName,requested,true))
        throw DbError("42601","invalid declared type name");
    DeclaredTypeBinding result;
    const PgTypeRow* modifierOwner=nullptr;
    const auto ownModifiers=[&](const PgTypeRow& type,const std::vector<PgTypeRow>& types) {
        modifierOwner=&type;
        if(type.typcategory=='A' && type.typelem) {
            const auto element=std::find_if(types.begin(),types.end(),[&](const PgTypeRow& row){return row.oid==type.typelem;});
            if(element==types.end())throw DbError("42704","array element type does not exist");
            modifierOwner=&*element;
        }
    };
    const auto builtinInput=[&](const PgTypeRow& type,const std::vector<PgTypeRow>& types) {
        const PgTypeRow* element=&type;
        if(type.typcategory=='A' && type.typelem) {
            const auto found=std::find_if(types.begin(),types.end(),[&](const PgTypeRow& row) {
                return row.oid==type.typelem && row.typnamespace==11;
            });
            if(found==types.end())throw DbError("42704","array element type does not exist");
            element=&*found;
        }
        auto input=element->oid==18?std::string("\"char\""):
            TypeRegistry::instance().normalizeTypeName(element->typname);
        if(input.empty())input=element->typname;
        if(element!=&type)input+="[]";
        return input;
    };
    if(catalog) {
        std::vector<std::string> schemas;
        if(!requested.schema.empty())schemas.push_back(requested.schema);
        else if(frozenNamespace)schemas=frozenNamespace->schemas;
        else schemas=effectiveRelationSearchPath(session);
        for(auto schema:schemas) {
            if(schema=="pg_temp") {
                schema=frozenNamespace?frozenNamespace->temporarySchema:activeTemporarySchema(session);
                if(schema.empty())throw DbError("3F000","schema \"pg_temp\" does not exist");
            }
            Oid namespaceOid=INVALID_OID;
            for(const auto& space:catalog->namespaces)if(space.nspname==schema){namespaceOid=space.oid;break;}
            if(!namespaceOid) {
                if(!requested.schema.empty())throw DbError("3F000","schema \""+schema+"\" does not exist");
                continue;
            }
            for(const auto& type:catalog->types)if(type.typnamespace==namespaceOid && type.typname==requested.name) {
                ownModifiers(type,catalog->types);
                result.typeOid=type.oid;
                result.typeName=schema=="pg_catalog"
                    ?builtinInput(type,catalog->types)
                    :quotedTypeIdentifier(schema)+"."+quotedTypeIdentifier(type.typname);
                if(result.typeName.empty())result.typeName=quotedTypeIdentifier(schema)+"."+quotedTypeIdentifier(type.typname);
                // A generated array name (including one moved out of the
                // way by later DDL) denotes the same domain[] declaration.
                if (type.typtype == 'b' && type.typcategory == 'A' && type.typelem && modifierOwner &&
                    modifierOwner->typtype == 'd' && modifierOwner->typarray == type.oid &&
                    modifierOwner->typnamespace == type.typnamespace)
                    result.typeName = quotedTypeIdentifier(schema) + "." +
                        quotedTypeIdentifier(modifierOwner->typname) + "[]";
                if(declaration.isArray) {
                    Oid arrayOid=type.typarray;
                    if(!arrayOid && type.typtype != 'd')for(const auto& candidate:catalog->types)
                        if(candidate.typnamespace==namespaceOid && candidate.typname=="_"+type.typname && candidate.typcategory=='A') {arrayOid=candidate.oid;break;}
                    if(!arrayOid)throw DbError("42704","array type for declared type does not exist");
                    result.typeOid=arrayOid;
                }
                break;
            }
            if(result.typeOid)break;
        }
    } else {
        // Only actual bootstrap physical identities are eligible. SQL aliases
        // were handled by grammar above; quoted/qualified aliases are not rows.
        // This immutable shared producer performs no catalog or filesystem I/O.
        if(!requested.schema.empty() && requested.schema!="pg_catalog")
            throw DbError("3F000","schema \""+requested.schema+"\" does not exist");
        const auto& types=CatalogManager::builtinTypeRows();
        for(const auto& type:types)if(type.typnamespace==11 && type.typname==requested.name) {
            ownModifiers(type,types);
            result.typeName=builtinInput(type,types);
            result.typeOid=type.oid;
            if(declaration.isArray) {
                if(!type.typarray)throw DbError("42704","array type for declared type does not exist");
                result.typeOid=type.typarray;
            }
            break;
        }
    }
    if(!result.typeOid)throw DbError("42704","type \""+declaration.typeName+"\" does not exist");
    if(!declaration.typeMods.empty()) {
        auto inputName=result.typeName;
        while(inputName.size()>=2 && inputName.compare(inputName.size()-2,2,"[]")==0)
            inputName.resize(inputName.size()-2);
        const auto* input=TypeRegistry::instance().findType(inputName);
        // The actual scalar/element owns modifier input. Absence from the
        // frontend codec registry must not grant arbitrary modifiers to
        // genuine named reference types, domains or other catalog rows.
        const bool accepts=input?input->hasTypeMod:modifierOwner && modifierOwner->typmodin!=INVALID_OID;
        if(!accepts)
            throw DbError("42601","type modifier is not allowed for type "+declaration.typeName);
    }
    result.inputType=result.typeName;
    std::string existingArray;
    while(result.inputType.size()>=2 && result.inputType.compare(result.inputType.size()-2,2,"[]")==0) {
        existingArray+="[]";result.inputType.resize(result.inputType.size()-2);
    }
    if(!declaration.typeMods.empty()) {
        if (modifierOwner && modifierOwner->oid == 1186) {
            result.inputType = interval_type_detail::render(result.inputType, declaration.typeMods);
        } else {
            result.inputType+='(';
            for(size_t i=0;i<declaration.typeMods.size();++i) {
                if(!declaration.typeMods[i].empty() && declaration.typeMods[i].front()=='+')
                    throw DbError("42601","type modifiers must be simple constants or identifiers");
                result.inputType+=(i?",":"")+declaration.typeMods[i];
            }
            result.inputType+=')';
        }
    }
    result.inputType+=existingArray;
    if(declaration.isArray){result.typeName+="[]";result.inputType+="[]";}
    return result;
}
} // namespace dbms
