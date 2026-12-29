#include "process/AdvisoryFunctions.h"
#include "commands/InheritedRelationNames.h"
#include "commands/DomainCheck.h"
#include "catalog/SystemAttributeDeclaration.h"
#include "catalog/declared_type.h"
#include "commands/StoredDomainColumn.h"
#include "catalog/DatumMetadataFactory.h"
#include "catalog/FormatType.h"
// ============================================================================
// DDL AST Executor — Phase 4 Wave 0.3
// ============================================================================

#include "commands/DdlExecutor.h"
#include "commands/DmlExecutor.h"
#include "commands/DdlTransaction.h"
#include "commands/CompositeTypeCatalog.h"
#include "commands/InheritanceGraph.h"
#include "commands/SessionTemporaryRelation.h"
#include "common/DatabaseMetadataWrite.h"
#include "commands/DdlRewrite.h"
#include "commands/SchemaNamespace.h"
#include "commands/ColumnDefaultBinding.h"
#include "common/QueryHostProvider.h"
#include "expression/QueryFunctionType.h"
#include "expression/TimestampTruncationIndex.h"
#include "expression/function_namespace.h"
#include "utils/prepared_stmts.h"
#include "commands/SequenceStorageName.h"
#include "commands/IdentitySequenceOptions.h"
#include "commands/SequenceParameters.h"
#include "process/StatementNotice.h"
#include "process/PortalRelations.h"
#include "parser/parser.h"
#include "parser/CompositeTypeSyntax.h"
#include "parser/ViewOptions.h"
#include "executor/ExecutionPlan.h"
#include "commands/ViewWriteShape.h"
#include "catalog/CatalogService.h"
#include "catalog/PgAccessMethodCatalog.h"
#include "catalog/PgCollationCatalog.h"
#include "catalog/PgForeignKeyCatalog.h"
#include "catalog/KeyName.h"
#include "catalog/PgIndexCatalog.h"
#include "catalog/PgIndexPredicate.h"
#include "catalog/PgRolesCatalog.h"
#include "catalog/PgPublicationTables.h"
#include "catalog/PgSequences.h"
#include "catalog/InformationSchema.h"
#include "catalog/ExplicitIndexAttributes.h"
#include "catalog/RelationSearchPath.h"
#include "catalog/systables.h"
#include "catalog/type_registry.h"
#include "utils/interval_type.h"
#include "utils/numeric_type.h"
#include "access/IndexFileUtil.h"
#include "common/logs.h"
#include "common/FeatureGate.h"
#include "common/DbError.h"
#include "common/CharacterColumn.h"
#include "common/IntegerTextCodec.h"
#include "common/BooleanCodec.h"
#include "common/PgLsnCodec.h"
#include "common/SqlSyntax.h"
#include "common/SqlTrivia.h"
#include "process/OutputCapture.h"
#include "common/GeometryValue.h"
#include "common/scram_sha256.h"
#include "expression/expr_helper.h"
#include "expression/StoredRegtypeValue.h"
#include "expression/TimestampSessionCast.h"
#include "network/NetworkServer.h"
#include "replication/LogicalDecoder.h"
#include "permissions.h"
#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <cctype>
#include <cmath>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <set>
#include <sstream>
#include <stdexcept>
#include <tuple>
#include <unordered_map>
#include <unordered_set>

extern dbms::StorageEngine g_engine;

// Helpers defined in main.cpp (now non-static)
bool checkAdmin(const Session& s);
bool checkDB(const Session& s);
std::string resolveTableName(Session& s, const std::string& name);

namespace dbms {

static std::string quoteSqlIdentifierPart(
    const std::string& part) {
    std::string quoted = "\"";
    for (char ch : part) {
        quoted += ch;
        if (ch == '"') quoted += '"';
    }
    quoted += '"';
    return quoted;
}

namespace {

struct DdlSourceIdentity {
    const Stmt* statement = nullptr;
    const std::string* source = nullptr;
};
thread_local DdlSourceIdentity ddlSourceIdentity;
struct DdlSourceScope {
    DdlSourceIdentity prior = ddlSourceIdentity;
    DdlSourceScope(const Stmt* statement,const std::string& source) { ddlSourceIdentity={statement,&source}; }
    ~DdlSourceScope() { ddlSourceIdentity=prior; }
};
static std::string storedColumnDefault(const Expr* expression) {
    if (!expression) return {};
    if (ddlSourceIdentity.source && expression->sourceBegin != std::string::npos &&
        expression->sourceBegin < expression->sourceEnd && expression->sourceEnd <= ddlSourceIdentity.source->size())
        return ddlSourceIdentity.source->substr(expression->sourceBegin, expression->sourceEnd - expression->sourceBegin);
    return expression->toString();
}

// Definition validation reads existing namespace facts. In particular it
// must not fabricate public after a cold native DROP or bootstrap a catalog merely
// to reject a declaration. The physical namespace marker must be a real file.
std::set<std::string> declarationNamespaceFacts(const std::string& database) {
    std::set<std::string> names;
    for(const auto& entry:g_engine.catalogService().metadataSnapshot(database).namespaces)
        names.insert(entry.nspname);
    for(const auto& name:g_engine.getSchemaNames(database))names.insert(name);
    return names;
}

struct StoredRoutineDropTarget {
    std::string name;
    std::string schema;
    bool scalar=false,table=false,procedure=false;
};

StoredRoutineDropTarget resolveStoredRoutineDropTarget(
    const std::string& spelling,const Session& session,bool functions,bool procedures) {
    CatalogManager::QualifiedName identity;
    if(!CatalogManager::parseQualifiedName(spelling,identity,true))
        throw DbError("42601","invalid routine name");
    std::vector<std::string> path;
    if(!identity.schema.empty())path.push_back(identity.schema);
    else {
        std::string canonical;
        if(!parseSessionSearchPath(session.searchPath,path,canonical))
            throw DbError("22023","invalid search_path");
        for(auto& entry:path)entry=expandSessionSearchPathEntry(entry,session.effectiveUser());
        if(std::find(path.begin(),path.end(),"pg_catalog")==path.end())
            path.insert(path.begin(),"pg_catalog");
    }
    for(auto schema:path) {
        if(schema=="pg_temp")schema=sessionTempSchemaName(session);
        StoredRoutineDropTarget target{identity.name,schema};
        target.scalar=functions && g_engine.udfExists(session.currentDB,target.name,schema);
        // The old TVF store is public-only. Never reinterpret a
        // qualified non-public object as a same-named public stored object.
        target.table=functions && schema=="public" && g_engine.tvfExists(session.currentDB,target.name);
        target.procedure=procedures && g_engine.procedureExists(session.currentDB,target.name,schema);
        if(target.scalar || target.table || target.procedure)return target;
    }
    return {identity.name,identity.schema};
}


struct RoutineDdlTarget {
    enum class Kind { Scalar, Table, Procedure } kind=Kind::Scalar;
    std::string name,schema;
    std::vector<uint32_t> inputs;
    StorageEngine::UDFInfo scalar;
};

bool identifiesScalarRoutine(const PgProcRow& row, Oid space, const std::string& name,
                            const std::vector<uint32_t>& inputs) {
    return row.prokind == 'f' && row.pronamespace == space &&
           row.proname == name && row.proargtypes == inputs;
}

std::optional<Oid> scalarCatalogRowToDrop(CatalogManager& catalog, const RoutineDdlTarget& target,
                                         const std::string& database) {
    const Oid oid = target.scalar.oid;
    const auto space = catalog.getNamespaceByName(target.schema);
    if (!space)
        throw DbError("58030", "missing function catalog namespace");
    const auto row = catalog.getProc(oid);
    if (row && identifiesScalarRoutine(*row, space->oid, target.name, target.inputs))
        return oid;

    // Older servers could commit the exact function file without publishing
    // its catalog row. A subsequent allocation could also reuse its OID.
    for (const auto& candidate : catalog.getProcsByName(target.name, space->oid)) {
        if (candidate.proargtypes == target.inputs)
            throw DbError("58030", "function catalog signature has a different object identifier");
    }
    const auto dependencies = catalog.findDepends(PgClassOid_Proc, oid, -1);
    if (!catalog.findRefs(PgClassOid_Proc, oid, -1).empty() ||
        (!row && !dependencies.empty()))
        throw DbError("58030", "missing function catalog row has unresolved dependencies");
    if (row) {
        const auto otherSpace = catalog.getNamespace(row->pronamespace);
        if (row->prokind != 'f' || !otherSpace ||
            g_engine.getUDFBySignature(database, row->proname, row->proargtypes, otherSpace->nspname).oid != oid)
            throw DbError("58030", "function file and catalog identify different routines");
        // The namespace link belongs to the other live definition. Incoming
        // references or other links cannot be assigned to either file safely.
        for (const auto& dependency : dependencies) {
            if (dependency.objsubid != 0 || dependency.refclassid != PgClassOid_Namespace ||
                dependency.refobjid != row->pronamespace || dependency.refobjsubid != 0 ||
                dependency.deptype != 'n')
                throw DbError("58030", "shared function identifier has unresolved dependencies");
        }
    }
    return std::nullopt;
}

std::vector<uint32_t> routineDdlInputs(const std::vector<std::string>& declarations,
    const Session& session) {
    const auto metadata=g_engine.catalogService().metadataSnapshot(session.currentDB);
    std::vector<uint32_t> result;
    for(auto declaration:declarations) {
        auto tokens=SQLParser::tokenize(declaration);
        bool output=false;
        if(!tokens.empty()) {
            const auto mode=SQLParser::toLower(tokens.front());
            if(mode=="in" || mode=="out" || mode=="inout" || mode=="variadic") {
                output=mode=="out";tokens.erase(tokens.begin());
                declaration.clear();for(const auto& part:tokens){if(!declaration.empty())declaration+=' ';declaration+=part;}
            }
        }
        DeclaredTypeBinding type;
        try {type=resolveDeclaredTypeName(declaration,&metadata,&session);}
        catch(const DbError& error) {
            // Optional argument labels are not part of a DROP signature.
            // Never strip a qualified type's namespace or a typmod token.
            if(error.sqlState()!="42704" || tokens.size()<2 || tokens[1]=="." ||
               tokens[1]=="(" || tokens[1]=="[")throw;
            declaration.clear();
            for(size_t i=1;i<tokens.size();++i){if(!declaration.empty())declaration+=' ';declaration+=tokens[i];}
            type=resolveDeclaredTypeName(declaration,&metadata,&session);
        }
        if(!output)result.push_back(type.typeOid);
    }
    return result;
}

std::optional<RoutineDdlTarget> resolveRoutineDdl(const RoutineIdentitySpec& spec,
    const Session& session,bool procedures) {
    CatalogManager::QualifiedName name;
    if(!CatalogManager::parseQualifiedName(spec.name,name,true))throw DbError("42601","invalid routine name");
    std::optional<std::vector<uint32_t>> requested;
    if(spec.argumentTypes)requested=routineDdlInputs(*spec.argumentTypes,session);
    std::vector<std::string> path;
    if(!name.schema.empty())path.push_back(name.schema);
    else {
        std::string canonical;
        if(!parseSessionSearchPath(session.searchPath,path,canonical))throw DbError("22023","invalid search_path");
        for(auto& schema:path)schema=expandSessionSearchPathEntry(schema,session.effectiveUser());
        if(std::find(path.begin(),path.end(),"pg_catalog")==path.end())path.insert(path.begin(),"pg_catalog");
    }
    const auto namespaces=declarationNamespaceFacts(session.currentDB);
    std::vector<RoutineDdlTarget> candidates;
    std::map<std::vector<uint32_t>,std::string> visible;
    for(auto schema:path) {
        if(schema=="pg_temp")schema=sessionTempSchemaName(session);
        if(!namespaces.count(schema)) {
            if(!name.schema.empty())throw DbError("3F000","routine namespace does not exist");
            continue;
        }
        const auto add=[&](RoutineDdlTarget value) {
            if(requested && value.inputs!=*requested)return;
            const auto found=visible.find(value.inputs);
            if(found!=visible.end() && found->second!=schema)return;
            visible[value.inputs]=schema;candidates.push_back(std::move(value));
        };
        if (requested) {
            auto value = g_engine.getUDFBySignature(session.currentDB, name.name, *requested, schema);
            if (!value.expression.empty())
                add({RoutineDdlTarget::Kind::Scalar, name.name, schema, *requested, std::move(value)});
        } else {
            for (auto value : g_engine.getUDFOverloads(session.currentDB, name.name, schema))
                add({RoutineDdlTarget::Kind::Scalar, name.name, schema, value.paramTypeOids, std::move(value)});
        }
        if(procedures && g_engine.procedureExists(session.currentDB,name.name,schema)) {
            std::vector<std::string> types;
            for(const auto& parameter:g_engine.getProcedureParams(session.currentDB,name.name,schema))
                if(SQLParser::toLower(parameter.mode)!="out")types.push_back(parameter.type);
            add({RoutineDdlTarget::Kind::Procedure,name.name,schema,routineDdlInputs(types,session),{}});
        }
        if(schema=="public" && g_engine.tvfExists(session.currentDB,name.name)) {
            const bool empty=g_engine.getTVFParam(session.currentDB,name.name).empty();
            // Old table functions do not persist input type declarations.
            // Their bare-name/zero-argument contract remains explicit; do
            // not fabricate TEXT or steal a typed scalar signature.
            if(!requested || (requested->empty() && empty))
                candidates.push_back({RoutineDdlTarget::Kind::Table,name.name,schema,{}, {}});
        }
    }
    if(candidates.size()>1)throw DbError("42725","routine "+spec.name+" is not unique");
    if(candidates.empty())return std::nullopt;
    return std::move(candidates.front());
}

bool dropRoutineDdl(const DropStmt& statement,Session& session,bool procedures) {
    if(!checkAdmin(session) || !checkDB(session))return true;
    if(statement.cascade)throw DbError("0A000","routine CASCADE dependencies are not implemented");
    DdlTransaction transaction(session);
    if (!transaction.enableSnapshotRollback() ||
        !transaction.begin(DdlTransaction::SnapshotTiming::BeforeChange))
        throw DbError("58030", "cannot begin routine DDL rollback owner");

    std::vector<RoutineDdlTarget> targets;
    for(const auto& spec:statement.routineTargets) {
        std::optional<RoutineDdlTarget> target;
        try {target=resolveRoutineDdl(spec,session,procedures);}
        catch(const DbError& error){if(!statement.ifExists || error.sqlState()!="3F000")throw;}
        if(!target) {
            if(!statement.ifExists)throw DbError("42883","routine "+spec.name+" does not exist");
            emitNotice("routine "+spec.name+" does not exist, skipping");continue;
        }
        targets.push_back(std::move(*target));
    }
    if (!targets.empty()) {
        if (!transaction.prepareSnapshot())
            throw DbError("58030", "cannot prepare routine drop rollback");
        transaction.markSnapshotDirty();
    }
    CatalogManager* scalarCatalog = nullptr;
    bool catalogChanged = false;
    for(const auto& target:targets) {
        DBStatus status=DBStatus::TABLE_NOT_FOUND;
        if(target.kind==RoutineDdlTarget::Kind::Scalar) {
            std::optional<Oid> catalogOid;
            if (target.scalar.oid) {
                if (!scalarCatalog) scalarCatalog = &g_engine.catalogService().get(session.currentDB);
                catalogOid = scalarCatalogRowToDrop(*scalarCatalog, target, session.currentDB);
            }
            status=g_engine.dropUDFBySignature(session.currentDB,target.name,target.inputs,target.schema);
            if (status == DBStatus::OK && catalogOid) {
                if (!scalarCatalog->dropProc(*catalogOid))
                    throw DbError("58030", "cannot remove exact routine catalog row");
                catalogChanged = true;
            }
        } else if(target.kind==RoutineDdlTarget::Kind::Procedure)
            status=g_engine.dropProcedure(session.currentDB,target.name,target.schema);
        else status=g_engine.dropTVF(session.currentDB,target.name);
        if(status!=DBStatus::OK)throw DbError(status==DBStatus::TABLE_NOT_FOUND?"42883":sqlstateForDBStatus(status),"cannot drop exact routine");
        transaction.recordDrop(target.kind==RoutineDdlTarget::Kind::Procedure?DdlObjectKind::Procedure:DdlObjectKind::Function,target.name,target.schema);
    }
    if (catalogChanged && !scalarCatalog->persistAll())
        throw DbError("58030", "could not publish routine catalog removal");
    if(!transaction.commit())return true;
    std::cout<<(procedures?"DROP ROUTINE":"DROP FUNCTION")<<" succeeded"<<std::endl;
    return false;
}

std::string toLower(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(),
                   [](unsigned char c){ return static_cast<char>(std::tolower(c)); });
    return s;
}

std::string trim(const std::string& s) {
    size_t a = 0;
    while (a < s.size() && std::isspace(static_cast<unsigned char>(s[a]))) ++a;
    size_t b = s.size();
    while (b > a && std::isspace(static_cast<unsigned char>(s[b - 1]))) --b;
    return s.substr(a, b - a);
}

std::string domainQuotedIdentifier(const std::string& name) {
    std::string quoted = "\"";
    for (char c : name) { quoted += c; if (c == '"') quoted += c; }
    return quoted + '"';
}

std::string bindDomainCheck(const std::string& db, const std::string& check,
                            const std::string& baseType, const std::string& column) {
    const std::string prefix = "SELECT ";
    QueryBindingDatum value;
    value.identity = "domain-value";
    value.name = "value";
    value.type = baseType;
    value.origin = ParameterOrigin::MetadataPlaceholder;
    const auto prepared = g_engine.prepareBoundQuery(db, prefix + check, {value});
    if (prepared.output.size() != 1 ||
        ExprHelper::canonicalResultTypeName(prepared.output[0].type) != "boolean")
        throw DbError("42804", "domain CHECK expression must be boolean");
    std::string rewritten = check;
    for (auto use = prepared.uses.rbegin(); use != prepared.uses.rend(); ++use) {
        if (use->begin < prefix.size() || use->end > prefix.size() + check.size())
            throw DbError("XX000", "invalid domain CHECK binding provenance");
        rewritten.replace(use->begin - prefix.size(), use->end - use->begin,
                          domainQuotedIdentifier(column));
    }
    return rewritten;
}

bool rejectDdlCommand(const char* state, const std::string& message) {
    std::cout << "ERROR: " << message << " (SQLSTATE " << state << ")" << std::endl;
    return true;
}

bool rejectMalformedDdlAst() {
    std::cout << "ERROR: malformed DDL statement (SQLSTATE XX000)"
              << std::endl;
    return true;
}

bool declaredColumnTypeMod(const ColumnDef& definition, int32_t& modifier) {
    const std::string type = toLower(trim(definition.typeName));
    if (type == "interval") {
        modifier = interval_type_detail::modifiers(definition.typeMods).packed();
        return true;
    }
    const bool varying = type == "varchar" || type == "character varying";
    const bool fixed = type == "char" || type == "character" || type == "bpchar";
    const bool numeric = type == "numeric" || type == "decimal";
    const bool fixedBit = type == "bit";
    const bool varyingBit = type == "varbit" || type == "bit varying";
    const bool temporal = type == "time" || type == "timetz" ||
        type == "timestamp" || type == "timestamptz" || type == "datetime";
    if (!varying && !fixed && !numeric && !fixedBit && !varyingBit && !temporal) return false;
    if (definition.typeMods.empty()) {
        modifier = fixed ? 5 : fixedBit ? 1 : -1;
        return true;
    }
    const auto integer = [](const std::string& text, int32_t& value) {
        const auto parsed = std::from_chars(text.data(), text.data() + text.size(), value);
        return parsed.ec == std::errc() && parsed.ptr == text.data() + text.size();
    };
    int32_t first = 0;
    if (!integer(definition.typeMods.front(), first)) return false;
    if (temporal) {
        if (definition.typeMods.size() != 1 || first < 0 || first > 6) return false;
        modifier = first;
    } else if (numeric) {
        int32_t scale = 0;
        if (definition.typeMods.size() > 2 || first < 1 || first > 1000 ||
            (definition.typeMods.size() == 2 && !integer(definition.typeMods[1], scale)) ||
            scale < -1000 || scale > 1000) return false;
        // PostgreSQL numeric typmod is a packed precision/11-bit signed
        // scale plus VARHDRSZ. The physical numeric width contains neither.
        modifier = static_cast<int32_t>(((first << 16) | (scale & 0x7ff)) + 4);
    } else if (fixedBit || varyingBit) {
        if (definition.typeMods.size() != 1 || first <= 0 || first > 8388608) return false;
        // BIT typmods count bits, without the character VARHDRSZ offset.
        modifier = first;
    } else {
        const int32_t maximum = varying ? character_column::maxDeclaredCharacters : 65535;
        if (definition.typeMods.size() != 1 || first <= 0 || first > maximum) return false;
        modifier = first + 4;
    }
    return true;
}

bool splitProcedureStatements(const std::string& body,
                              std::vector<std::string>& statements,
                              std::string& error) {
    statements.clear();
    error.clear();
    size_t statementStart = 0;
    bool statementHasContent = false;
    bool singleQuoted = false;
    bool escapeSingleQuoted = false;
    bool doubleQuoted = false;
    bool lineComment = false;
    size_t blockCommentDepth = 0;
    std::string dollarDelimiter;

    const auto appendStatement = [&](size_t end) {
        if (!statementHasContent) return;
        const std::string statement =
            trim(body.substr(statementStart, end - statementStart));
        if (!statement.empty()) statements.push_back(statement);
    };
    const auto markStatementContent = [&](size_t offset) {
        if (!statementHasContent) statementStart = offset;
        statementHasContent = true;
    };

    for (size_t i = 0; i < body.size(); ++i) {
        const char current = body[i];
        if (lineComment) {
            if (current == '\n' || current == '\r') lineComment = false;
            continue;
        }
        if (blockCommentDepth != 0) {
            if (current == '/' && i + 1 < body.size() &&
                body[i + 1] == '*') {
                ++blockCommentDepth;
                ++i;
            } else if (current == '*' && i + 1 < body.size() &&
                       body[i + 1] == '/') {
                --blockCommentDepth;
                ++i;
            }
            continue;
        }
        if (!dollarDelimiter.empty()) {
            if (body.compare(i, dollarDelimiter.size(), dollarDelimiter) == 0) {
                i += dollarDelimiter.size() - 1;
                dollarDelimiter.clear();
            }
            continue;
        }
        if (singleQuoted) {
            if (escapeSingleQuoted && current == '\\' &&
                i + 1 < body.size()) {
                ++i;
            } else if (current == '\'' && i + 1 < body.size() &&
                       body[i + 1] == '\'') {
                ++i;
            } else if (current == '\'') {
                singleQuoted = false;
                escapeSingleQuoted = false;
            }
            continue;
        }
        if (doubleQuoted) {
            if (current == '"' && i + 1 < body.size() &&
                body[i + 1] == '"') {
                ++i;
            } else if (current == '"') {
                doubleQuoted = false;
            }
            continue;
        }
        if (current == '-' && i + 1 < body.size() && body[i + 1] == '-') {
            lineComment = true;
            ++i;
            continue;
        }
        if (current == '/' && i + 1 < body.size() && body[i + 1] == '*') {
            blockCommentDepth = 1;
            ++i;
            continue;
        }
        if (current == '\'') {
            markStatementContent(i);
            singleQuoted = true;
            escapeSingleQuoted = i > 0 &&
                (body[i - 1] == 'e' || body[i - 1] == 'E') &&
                (i < 2 || (!std::isalnum(
                    static_cast<unsigned char>(body[i - 2])) &&
                    body[i - 2] != '_' && body[i - 2] != '$'));
            continue;
        }
        if (current == '"') {
            markStatementContent(i);
            doubleQuoted = true;
            continue;
        }
        if (current == '$') {
            size_t end = i + 1;
            if (end < body.size() &&
                (std::isalpha(static_cast<unsigned char>(body[end])) ||
                 body[end] == '_')) {
                while (end < body.size() &&
                       (std::isalnum(static_cast<unsigned char>(body[end])) ||
                        body[end] == '_')) {
                    ++end;
                }
            }
            if (end < body.size() && body[end] == '$') {
                markStatementContent(i);
                dollarDelimiter = body.substr(i, end - i + 1);
                i = end;
                continue;
            }
        }
        if (current == ';') {
            appendStatement(i);
            statementStart = i + 1;
            statementHasContent = false;
            continue;
        }
        if (!std::isspace(static_cast<unsigned char>(current))) {
            markStatementContent(i);
        }
    }

    if (singleQuoted) error = "unterminated string literal";
    else if (doubleQuoted) error = "unterminated quoted identifier";
    else if (!dollarDelimiter.empty()) error = "unterminated dollar quote";
    else if (blockCommentDepth != 0) error = "unterminated block comment";
    if (!error.empty()) {
        statements.clear();
        return false;
    }
    appendStatement(body.size());
    return true;
}

std::optional<StorageEngine::MaterializedViewResolution>
resolveMaterializedViewForSession(Session& session,
                                  const std::string& requestedName) {
    CatalogManager::QualifiedName qualified;
    if (!CatalogManager::parseQualifiedName(requestedName, qualified) ||
        qualified.name.empty()) {
        return std::nullopt;
    }
    if (!qualified.schema.empty()) {
        return g_engine.resolveMaterializedView(
            session.currentDB, qualified.schema, qualified.name);
    }

    std::vector<std::string> searchPath;
    std::string canonical;
    if (!dbms::parseSessionSearchPath(
            session.searchPath, searchPath, canonical)) {
        searchPath = {"public"};
    }
    for (const auto& rawSchema : searchPath) {
        const std::string schema = dbms::expandSessionSearchPathEntry(
            rawSchema, session.effectiveUser());
        if (schema == "pg_catalog" || schema == "pg_temp" ||
            schema.rfind("pg_temp_", 0) == 0 ||
            !g_engine.schemaExists(session.currentDB, schema)) {
            continue;
        }
        if (auto materialized = g_engine.resolveMaterializedView(
                session.currentDB, schema, qualified.name)) {
            return materialized;
        }
    }
    return std::nullopt;
}

std::string stripQuotes(const std::string& s) {
    if (s.size() >= 2 && ((s.front() == '\'' && s.back() == '\'') ||
                          (s.front() == '"' && s.back() == '"'))) {
        return s.substr(1, s.size() - 2);
    }
    return s;
}

bool parseInt64Strict(const std::string& token, int64_t& value) {
    if (token.empty()) return false;
    const char* begin = token.data();
    const char* end = begin + token.size();
    if (*begin == '+') {
        ++begin;
        if (begin == end) return false;
    }
    const auto result = std::from_chars(begin, end, value);
    return result.ec == std::errc{} && result.ptr == end;
}

bool parseInt64Tokens(const std::vector<std::string>& tokens,
                      size_t position, int64_t& value,
                      size_t& consumed) {
    consumed = 0;
    if (position >= tokens.size()) return false;
    std::string token = tokens[position];
    consumed = 1;
    if (token == "+" || token == "-") {
        if (position + 1 >= tokens.size()) return false;
        token += tokens[position + 1];
        consumed = 2;
    }
    if (!parseInt64Strict(token, value)) {
        consumed = 0;
        return false;
    }
    return true;
}

bool likeSourceHasExtendedStatistics(const std::string& dbname,
                                     const std::string& tableName,
                                     bool& hasStatistics,
                                     std::string& error) {
    hasStatistics = false;
    error.clear();
    const std::filesystem::path path =
        g_engine.dbPath(dbname) / ".extended_stats";
    std::error_code filesystemError;
    if (!std::filesystem::exists(path, filesystemError)) {
        if (filesystemError) error = filesystemError.message();
        return !filesystemError;
    }
    if (!std::filesystem::is_regular_file(path, filesystemError) ||
        filesystemError) {
        error = filesystemError
            ? filesystemError.message()
            : "extended statistics catalog is not a regular file";
        return false;
    }

    std::ifstream input(path);
    if (!input) {
        error = "cannot read extended statistics catalog";
        return false;
    }
    std::string line;
    while (std::getline(input, line)) {
        if (trim(line).empty()) continue;
        const size_t nameEnd = line.find('|');
        const size_t tableEnd = nameEnd == std::string::npos
            ? std::string::npos : line.find('|', nameEnd + 1);
        if (nameEnd == std::string::npos || tableEnd == std::string::npos) {
            error = "malformed extended statistics catalog";
            return false;
        }
        if (line.substr(nameEnd + 1, tableEnd - nameEnd - 1) == tableName) {
            hasStatistics = true;
            return true;
        }
    }
    if (input.bad()) {
        error = "cannot read extended statistics catalog";
        return false;
    }
    return true;
}

bool inspectLikeSourceIndexes(const std::string& dbname,
                              const std::string& tableName,
                              const TableSchema& table,
                              bool& hasUncopyableIndex,
                              std::string& error) {
    hasUncopyableIndex = false;
    error.clear();

    // Every SQL-created standalone index has a durable name mapping. Check
    // that first, including for temporary/legacy relations with no pg_class
    // entry. Constraint-backed indexes created with the table do not use this
    // file and are represented by TableSchema below.
    const std::filesystem::path namesPath =
        g_engine.dbPath(dbname) / (tableName + ".idxnames");
    std::error_code filesystemError;
    if (std::filesystem::exists(namesPath, filesystemError)) {
        if (!std::filesystem::is_regular_file(namesPath, filesystemError) ||
            filesystemError) {
            error = filesystemError
                ? filesystemError.message()
                : "index-name metadata is not a regular file";
            return false;
        }
        std::ifstream names(namesPath, std::ios::binary);
        if (!names) {
            error = "cannot read index-name metadata";
            return false;
        }
        const std::string contents{
            std::istreambuf_iterator<char>(names),
            std::istreambuf_iterator<char>()};
        if (names.bad()) {
            error = "cannot read index-name metadata";
            return false;
        }
        if (!trim(contents).empty()) {
            hasUncopyableIndex = true;
            return true;
        }
    } else if (filesystemError) {
        error = filesystemError.message();
        return false;
    }

    // A plain single-column index is implicit only when it is the default
    // index backing a column-level UNIQUE constraint. Every richer B-tree
    // shape and every specialized access method is a standalone index.
    for (const auto& metadata :
         g_engine.getIndexMetadata(dbname, tableName)) {
        const Column* indexedColumn = nullptr;
        if (!metadata.isExpression) {
            for (size_t column = 0; column < table.len(); ++column) {
                if (table.cols[column].dataName == metadata.name) {
                    indexedColumn = &table.cols[column];
                    break;
                }
            }
        }
        if (!indexedColumn || !indexedColumn->isUnique ||
            metadata.descending || !metadata.includeCols.empty() ||
            !metadata.whereCondition.empty()) {
            hasUncopyableIndex = true;
            return true;
        }
    }
    if (!g_engine.getCompositeIndexes(dbname, tableName).empty() ||
        !g_engine.getHashIndexedColumns(dbname, tableName).empty() ||
        !g_engine.getBloomIndexedColumns(dbname, tableName).empty() ||
        !g_engine.getFullTextIndexedColumns(dbname, tableName).empty() ||
        !g_engine.getGinIndexedColumns(dbname, tableName).empty() ||
        !g_engine.getGiSTIndexedColumns(dbname, tableName).empty() ||
        !g_engine.getBrinIndexedColumns(dbname, tableName).empty() ||
        !g_engine.getSPGiSTIndexedColumns(dbname, tableName).empty() ||
        !g_engine.getExclusionConstraints(dbname, tableName).empty()) {
        hasUncopyableIndex = true;
    }
    return true;
}

std::string canonicalRoleName(const std::string& raw) {
    const std::string value = trim(raw);
    if (value.size() >= 2 && value.front() == '"' && value.back() == '"') {
        return stripQuotes(value);
    }
    return toLower(stripQuotes(value));
}

bool tableConstraintExists(const std::string& dbname,
                           const std::string& tableName,
                           const std::string& constraintName) {
    if (!g_engine.tableExists(dbname, tableName)) return false;
    const auto table = g_engine.getTableSchema(dbname, tableName);
    for (size_t i = 0; i < table.len(); ++i) {
        if (table.cols[i].checkConstraintName == constraintName) return true;
    }
    for (const auto& check : table.additionalCheckConstraints) {
        if (check.name == constraintName) return true;
    }
    for (const auto& name : table.uniqueConstraintNames) {
        if (name == constraintName) return true;
    }
    for (size_t i = 0; i < table.fkLen(); ++i) {
        if (table.fks[i].name == constraintName) return true;
    }
    const auto exclusions = g_engine.getExclusionConstraints(dbname, tableName);
    return std::any_of(exclusions.begin(), exclusions.end(),
                       [&](const auto& constraint) { return constraint.name == constraintName; });
}

bool checkConstraintExists(const std::string& dbname,
                           const std::string& tableName,
                           const std::string& constraintName) {
    if (!g_engine.tableExists(dbname, tableName)) return false;
    const auto table = g_engine.getTableSchema(dbname, tableName);
    for (size_t i = 0; i < table.len(); ++i) {
        if (table.cols[i].checkConstraintName == constraintName) return true;
    }
    for (const auto& check : table.additionalCheckConstraints) {
        if (check.name == constraintName) return true;
    }
    return false;
}

std::string constraintMetadataKey(const std::string& name, const std::string& option) {
    return "constraint." + name + "." + option;
}

// SQL storage options cannot stand in for a successful constraint proof.
// Quoted option spelling is inspected too; the native metadata publication
// API remains available to the real ADD/VALIDATE/rename/drop owners.
bool internalConstraintStorageOption(const std::string& spelling) {
    const auto name = toLower(stripQuotes(trim(spelling)));
    return name == "constraint" || name.rfind("constraint.", 0) == 0;
}

std::optional<int> parseIntegerReloptionText(const std::string& input) {
    char* end = nullptr;
    errno = 0;
    double value = std::strtol(input.c_str(), &end, 0);
    if (*end == '.' || *end == 'e' || *end == 'E' || errno == ERANGE) {
        errno = 0;
        value = std::strtod(input.c_str(), &end);
    }
    if (end == input.c_str() || errno == ERANGE || !std::isfinite(value)) return std::nullopt;
    while (std::isspace(static_cast<unsigned char>(*end))) ++end;
    value = std::rint(value);
    if (end != input.c_str() + input.size() ||
        value < std::numeric_limits<int>::min() || value > std::numeric_limits<int>::max()) {
        return std::nullopt;
    }
    return static_cast<int>(value);
}

std::string normalizedTableFillfactor(const std::string& token) {
    auto text = stripQuotes(token);
    if (text == token) {
        // The SQL lexer interprets integer literals before reloption checking.
        // A quoted value instead keeps the text parser's base-zero rules.
        const auto literal = parsePostgresIntegerText(text, 64);
        if (literal.error == IntegerTextError::None) {
            text = std::to_string(literal.value);
        } else {
            for (size_t i = 0; i < text.size(); ++i) {
                if (text[i] == '_' && (i == 0 || i + 1 == text.size() ||
                    !std::isdigit(static_cast<unsigned char>(text[i - 1])) ||
                    !std::isdigit(static_cast<unsigned char>(text[i + 1])))) {
                    throw DbError("22023", "fillfactor requires an integer value");
                }
            }
            text.erase(std::remove(text.begin(), text.end(), '_'), text.end());
        }
    }
    const auto value = parseIntegerReloptionText(text);
    if (!value) throw DbError("22023", "fillfactor requires an integer value");
    if (*value < 10 || *value > 100)
        throw DbError("22023", "fillfactor must be between 10 and 100");
    return std::to_string(*value);
}

bool metadataBool(const std::map<std::string, std::string>& params,
                  const std::string& key, bool fallback) {
    auto it = params.find(key);
    if (it == params.end()) return fallback;
    return it->second == "1" || it->second == "true";
}

DBStatus persistConstraintMetadata(const std::string& dbname,
                                   const std::string& tableName,
                                   const std::string& constraintName,
                                   bool validated,
                                   bool notValid,
                                   bool deferrable,
                                   bool initiallyDeferred) {
    std::map<std::string, std::string> changes;
    changes[constraintMetadataKey(constraintName, "validated")] = validated ? "1" : "0";
    changes[constraintMetadataKey(constraintName, "not_valid")] = notValid ? "1" : "0";
    changes[constraintMetadataKey(constraintName, "deferrable")] = deferrable ? "1" : "0";
    changes[constraintMetadataKey(constraintName, "initially_deferred")] =
        initiallyDeferred ? "1" : "0";
    return g_engine.updateStorageParams(dbname, tableName, changes);
}

// ---- Shell type sidecar catalog (CREATE TYPE name) ----
// Stored in {db}/.shell_types as one type name per line.
static std::filesystem::path shellTypesPath(const std::string& dbname) {
    return g_engine.dbPath(dbname) / ".shell_types";
}

static bool validAuxiliaryTypeName(const std::string& name) {
    if (name.empty() || name.find('\0') != std::string::npos ||
        name.find('\n') != std::string::npos ||
        name.find('\r') != std::string::npos) {
        return false;
    }
    CatalogManager::QualifiedName qualified;
    return CatalogManager::parseQualifiedName(name, qualified) &&
           !qualified.name.empty() &&
           qualified.schema.find('.') == std::string::npos;
}

static DBStatus loadShellTypes(const std::string& dbname,
                               std::vector<std::string>& names) {
    names.clear();
    const auto path = shellTypesPath(dbname);
    std::error_code error;
    const bool exists = std::filesystem::exists(path, error);
    if (error) return DBStatus::IO_ERROR;
    if (!exists) return DBStatus::OK;

    std::ifstream in(path);
    if (!in) return DBStatus::IO_ERROR;
    std::set<std::string> normalizedNames;
    std::string line;
    while (std::getline(in, line)) {
        line = trim(line);
        if (line.empty()) continue;
        if (!validAuxiliaryTypeName(line) ||
            !normalizedNames.insert(toLower(line)).second) {
            names.clear();
            return DBStatus::CORRUPTED_DATA;
        }
        names.push_back(std::move(line));
    }
    return in.bad() ? DBStatus::IO_ERROR : DBStatus::OK;
}

static DBStatus saveShellTypes(const std::string& dbname,
                               const std::vector<std::string>& names) {
    std::ostringstream serialized;
    for (const auto& name : names) serialized << name << '\n';
    return index_file::writeAtomically(
               shellTypesPath(dbname), serialized.str())
        ? DBStatus::OK : DBStatus::IO_ERROR;
}

static DBStatus shellTypeExists(const std::string& dbname,
                                const std::string& name, bool& exists) {
    exists = false;
    std::vector<std::string> names;
    const DBStatus status = loadShellTypes(dbname, names);
    if (status != DBStatus::OK) return status;
    for (const auto& existing : names) {
        if (toLower(existing) == toLower(name)) {
            exists = true;
            break;
        }
    }
    return DBStatus::OK;
}

static DBStatus recordShellType(const std::string& dbname,
                                const std::string& name) {
    if (!validAuxiliaryTypeName(name)) return DBStatus::INVALID_ARGUMENT;
    std::vector<std::string> names;
    const DBStatus status = loadShellTypes(dbname, names);
    if (status != DBStatus::OK) return status;
    for (const auto& existing : names) {
        if (toLower(existing) == toLower(name)) {
            return DBStatus::TABLE_ALREADY_EXISTS;
        }
    }
    names.push_back(name);
    return saveShellTypes(dbname, names);
}

static DBStatus removeShellType(const std::string& dbname,
                                const std::string& name) {
    if (!validAuxiliaryTypeName(name)) return DBStatus::INVALID_ARGUMENT;
    std::vector<std::string> names;
    const DBStatus status = loadShellTypes(dbname, names);
    if (status != DBStatus::OK) return status;
    bool removed = false;
    std::vector<std::string> retained;
    retained.reserve(names.size());
    for (auto& existing : names) {
        if (toLower(existing) == toLower(name)) {
            removed = true;
        } else {
            retained.push_back(std::move(existing));
        }
    }
    if (!removed) return DBStatus::TABLE_NOT_FOUND;
    return saveShellTypes(dbname, retained);
}

// ---- Range / base type metadata sidecar (CREATE TYPE AS RANGE / CREATE TYPE name (...)) ----
// Legacy format: kind|name|key=value;key=value...
struct UdtMeta {
    std::string kind;  // "range" or "base"
    std::string name;
    std::map<std::string, std::string> attrs;
};

static std::filesystem::path udtMetaPath(const std::string& dbname) {
    return g_engine.dbPath(dbname) / ".udt_meta";
}

static constexpr const char* UDT_METADATA_V2_PREFIX = "DBMS_UDT_V2:";

static std::string encodeUdtField(const std::string& value) {
    static constexpr char hex[] = "0123456789abcdef";
    std::string encoded;
    encoded.reserve(value.size() * 2);
    for (unsigned char byte : value) {
        encoded.push_back(hex[byte >> 4]);
        encoded.push_back(hex[byte & 0x0f]);
    }
    return encoded;
}

static bool decodeUdtField(const std::string& encoded, std::string& value) {
    if (encoded.size() % 2 != 0) return false;
    auto nibble = [](char c) -> int {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        if (c >= 'A' && c <= 'F') return c - 'A' + 10;
        return -1;
    };
    value.clear();
    value.reserve(encoded.size() / 2);
    for (size_t i = 0; i < encoded.size(); i += 2) {
        const int high = nibble(encoded[i]);
        const int low = nibble(encoded[i + 1]);
        if (high < 0 || low < 0) {
            value.clear();
            return false;
        }
        value.push_back(static_cast<char>((high << 4) | low));
    }
    return true;
}

static bool validUdtMeta(const UdtMeta& meta) {
    if ((meta.kind != "range" && meta.kind != "base") ||
        !validAuxiliaryTypeName(meta.name)) {
        return false;
    }
    for (const auto& [key, value] : meta.attrs) {
        if (key.empty() || key.find('\0') != std::string::npos ||
            value.find('\0') != std::string::npos) {
            return false;
        }
    }
    if (meta.kind == "range") return meta.attrs.count("subtype") != 0;
    return meta.attrs.count("input") != 0 && meta.attrs.count("output") != 0;
}

static bool parseUdtRecord(const std::string& rawLine, UdtMeta& meta) {
    meta = {};
    if (rawLine.rfind(UDT_METADATA_V2_PREFIX, 0) == 0) {
        const size_t prefixLength =
            std::char_traits<char>::length(UDT_METADATA_V2_PREFIX);
        std::vector<std::string> fields;
        size_t position = prefixLength;
        while (true) {
            const size_t separator = rawLine.find('|', position);
            fields.push_back(separator == std::string::npos
                ? rawLine.substr(position)
                : rawLine.substr(position, separator - position));
            if (separator == std::string::npos) break;
            position = separator + 1;
        }
        if (fields.size() < 2 || (fields.size() - 2) % 2 != 0 ||
            !decodeUdtField(fields[0], meta.kind) ||
            !decodeUdtField(fields[1], meta.name)) {
            return false;
        }
        for (size_t i = 2; i < fields.size(); i += 2) {
            std::string key;
            std::string value;
            if (!decodeUdtField(fields[i], key) ||
                !decodeUdtField(fields[i + 1], value) ||
                !meta.attrs.emplace(std::move(key), std::move(value)).second) {
                return false;
            }
        }
    } else {
        const std::string line = trim(rawLine);
        const size_t kindEnd = line.find('|');
        const size_t nameEnd = kindEnd == std::string::npos
            ? std::string::npos : line.find('|', kindEnd + 1);
        if (kindEnd == std::string::npos || nameEnd == std::string::npos) {
            return false;
        }
        meta.kind = line.substr(0, kindEnd);
        meta.name = line.substr(kindEnd + 1, nameEnd - kindEnd - 1);
        std::stringstream attributes(line.substr(nameEnd + 1));
        std::string attribute;
        while (std::getline(attributes, attribute, ';')) {
            attribute = trim(attribute);
            if (attribute.empty()) continue;
            const size_t equals = attribute.find('=');
            if (equals == std::string::npos) return false;
            const std::string key = trim(attribute.substr(0, equals));
            const std::string value = trim(attribute.substr(equals + 1));
            if (!meta.attrs.emplace(key, value).second) return false;
        }
    }
    return validUdtMeta(meta);
}

static DBStatus loadUdtMeta(const std::string& dbname,
                            std::vector<UdtMeta>& metas) {
    metas.clear();
    const auto path = udtMetaPath(dbname);
    std::error_code error;
    const bool exists = std::filesystem::exists(path, error);
    if (error) return DBStatus::IO_ERROR;
    if (!exists) return DBStatus::OK;

    std::ifstream in(path);
    if (!in) return DBStatus::IO_ERROR;
    std::set<std::string> normalizedNames;
    std::string line;
    while (std::getline(in, line)) {
        if (line.empty()) continue;
        UdtMeta meta;
        if (!parseUdtRecord(line, meta) ||
            !normalizedNames.insert(toLower(meta.name)).second) {
            metas.clear();
            return DBStatus::CORRUPTED_DATA;
        }
        metas.push_back(std::move(meta));
    }
    return in.bad() ? DBStatus::IO_ERROR : DBStatus::OK;
}

static DBStatus saveUdtMeta(const std::string& dbname,
                            const std::vector<UdtMeta>& metas) {
    std::ostringstream serialized;
    for (const auto& meta : metas) {
        serialized << UDT_METADATA_V2_PREFIX
                   << encodeUdtField(meta.kind) << '|'
                   << encodeUdtField(meta.name);
        for (const auto& [key, value] : meta.attrs) {
            serialized << '|' << encodeUdtField(key)
                       << '|' << encodeUdtField(value);
        }
        serialized << '\n';
    }
    return index_file::writeAtomically(
               udtMetaPath(dbname), serialized.str())
        ? DBStatus::OK : DBStatus::IO_ERROR;
}

static DBStatus udtMetaExists(const std::string& dbname,
                              const std::string& name, bool& exists,
                              const std::string& kind = "") {
    exists = false;
    std::vector<UdtMeta> metas;
    const DBStatus status = loadUdtMeta(dbname, metas);
    if (status != DBStatus::OK) return status;
    for (const auto& meta : metas) {
        if (toLower(meta.name) == toLower(name) &&
            (kind.empty() || toLower(meta.kind) == toLower(kind))) {
            exists = true;
            break;
        }
    }
    return DBStatus::OK;
}

static DBStatus recordUdtMeta(const std::string& dbname,
                              const UdtMeta& meta) {
    if (!validUdtMeta(meta)) return DBStatus::INVALID_ARGUMENT;
    std::vector<UdtMeta> metas;
    const DBStatus status = loadUdtMeta(dbname, metas);
    if (status != DBStatus::OK) return status;
    for (const auto& existing : metas) {
        if (toLower(existing.name) == toLower(meta.name)) {
            return DBStatus::TABLE_ALREADY_EXISTS;
        }
    }
    metas.push_back(meta);
    return saveUdtMeta(dbname, metas);
}

static DBStatus removeUdtMeta(const std::string& dbname,
                              const std::string& name) {
    if (!validAuxiliaryTypeName(name)) return DBStatus::INVALID_ARGUMENT;
    std::vector<UdtMeta> metas;
    const DBStatus status = loadUdtMeta(dbname, metas);
    if (status != DBStatus::OK) return status;
    bool removed = false;
    std::vector<UdtMeta> kept;
    kept.reserve(metas.size());
    for (auto& meta : metas) {
        if (toLower(meta.name) == toLower(name)) {
            removed = true;
        } else {
            kept.push_back(std::move(meta));
        }
    }
    if (!removed) return DBStatus::TABLE_NOT_FOUND;
    return saveUdtMeta(dbname, kept);
}

static DBStatus anyTypeExists(const std::string& dbname,
                              const std::string& name, bool& exists) {
    exists = g_engine.isCompositeType(dbname, name) ||
             !g_engine.getEnumType(dbname, name).name.empty();
    if (exists) return DBStatus::OK;
    DBStatus status = shellTypeExists(dbname, name, exists);
    if (status != DBStatus::OK || exists) return status;
    return udtMetaExists(dbname, name, exists);
}

} // anonymous namespace

// ----------------------------------------------------------------------------
// Catalog registration helpers
// ----------------------------------------------------------------------------

static Oid ensureTypeInCatalog(CatalogManager& cat, Oid nspOid, const Column& col) {
    // Storage's four-byte factory retains its legacy "float" codec spelling.
    // Do not confuse that physical REAL element with bare SQL FLOAT/float8.
    // This is declared layout metadata, equally available for empty/NULL
    // arrays; changing the codec spelling itself would break scalar storage.
    if (col.dataType == "float" && col.dsize == sizeof(float)) return 700;
    if (col.dataType == "double" && col.dsize == sizeof(double)) return 701;
    // BYTEA uses the legacy BLOB heap codec. That physical spelling is not
    // a new user base type in the table's schema (including an empty table).
    // Qualified user enum/composite names retain their separate identities.
    if (col.dataType == "blob" && col.enumValues.empty()) return 17;
    Oid typid = mapBuiltinTypeNameToOid(col.dataType);
    if (typid != INVALID_OID) return typid;

    CatalogManager::QualifiedName typeName;
    if (!CatalogManager::parseQualifiedName(col.dataType, typeName))
        throw std::runtime_error("invalid column type name");
    Oid typeNamespace = nspOid;
    if (!typeName.schema.empty()) {
        const auto namedNamespace =
            cat.getNamespaceByName(typeName.schema);
        if (!namedNamespace)
            throw std::runtime_error("column type schema has no catalog entry");
        typeNamespace = namedNamespace->oid;
    }
    if (const auto existing =
            cat.getTypeByName(typeName.name, typeNamespace)) {
        const Oid existingOid = existing->oid;
        if (!col.enumValues.empty()) {
            if (existing->typtype != 'e') {
                PgTypeRow corrected = *existing;
                corrected.typlen = 4;
                corrected.typbyval = true;
                corrected.typtype = 'e';
                corrected.typcategory = 'E';
                if (!cat.updateType(existingOid, corrected))
                    throw std::runtime_error("cannot repair enum catalog type");
            }
            if (!cat.replaceEnumLabels(existingOid, col.enumValues))
                throw std::runtime_error("cannot synchronize enum labels");
        }
        return existingOid;
    }

    PgTypeRow typ;
    typ.typname = typeName.name;
    typ.typnamespace = typeNamespace;
    typ.typlen = !col.enumValues.empty()
        ? static_cast<int16_t>(4)
        : (col.isVariableLength ? static_cast<int16_t>(-1)
                                : static_cast<int16_t>(col.dsize));
    typ.typbyval = !col.enumValues.empty();
    typ.typtype = col.enumValues.empty() ? 'b' : 'e';
    typ.typcategory = col.enumValues.empty() ? 'U' : 'E';
    const Oid createdOid = cat.createType(typ);
    if (!col.enumValues.empty() &&
        !cat.replaceEnumLabels(createdOid, col.enumValues)) {
        (void)cat.dropType(createdOid);
        throw std::runtime_error("cannot register enum labels");
    }
    return createdOid;
}

static PgAttributeRow catalogAttributeForColumn(
    CatalogManager& cat, Oid relationOid, Oid namespaceOid,
    const Column& column, size_t columnIndex,
    const PgAttributeRow* previous = nullptr) {
    PgAttributeRow attribute = previous ? *previous : PgAttributeRow{};
    attribute.attrelid = relationOid;
    attribute.attnum = static_cast<int16_t>(columnIndex + 1);
    attribute.attname = column.dataName;
    attribute.atttypid = ensureTypeInCatalog(cat, namespaceOid, column);
    if (column.isArray && stored_regtype_detail::columnType(column.dataType)) {
        // This newly supported stored family has a real built-in array
        // identity. Do not manufacture a pair or change any older family.
        const bool relationReference=column.dataType=="regclass" || column.dataType=="regclass[]";
        const Oid elementOid=relationReference?2205:2206,arrayOid=relationReference?2210:2211;
        const auto element = cat.getType(elementOid);
        const auto array = cat.getType(arrayOid);
        if (!element || !array || element->typarray != arrayOid || array->typelem != elementOid ||
            element->typnamespace != 11 || array->typnamespace != 11)
            throw DbError("XX001", "regtype array has no genuine built-in catalog pair");
        attribute.atttypid = array->oid;
    }
    if (!column.domainName.empty()) {
        CatalogManager::QualifiedName domain;
        if (!CatalogManager::parseQualifiedName(stored_domain::name(column), domain, true))
            throw DbError("XX001", "invalid persisted domain identity");
        const auto ns = cat.getNamespaceByName(domain.schema.empty() ? "public" : domain.schema);
        const auto type = ns ? cat.getTypeByName(domain.name, ns->oid) : std::nullopt;
        if (!type || type->typtype != 'd')
            throw DbError("XX001", "domain has no catalog identity");
        attribute.atttypid = type->oid;
        if (stored_domain::hasDomainElements(column)) {
            const auto array = cat.getType(type->typarray);
            if (!array || array->typelem != type->oid || array->typnamespace != ns->oid ||
                array->typtype != 'b' || array->typcategory != 'A' || !array->typisdefined)
                throw DbError("XX001", "domain array has no matching catalog identity");
            attribute.atttypid = array->oid;
        }
    }
    auto declaredType = cat.getType(attribute.atttypid);
    if (!declaredType) throw DbError("XX001", "column has no declared catalog type");
    if (column.isArray && declaredType->typnamespace == 11 && declaredType->typcategory != 'A') {
        const auto array = cat.getType(declaredType->typarray);
        if (!array || array->typnamespace != 11 || array->typcategory != 'A' ||
            array->typelem != declaredType->oid)
            throw DbError("XX001", "array column has no genuine built-in catalog pair");
        attribute.atttypid = array->oid;
        declaredType = array;
    }
    if (column.isArray && column.domainName.empty() && declaredType->typtype == 'c') {
        const auto owner = cat.getClass(declaredType->typrelid);
        const auto array = cat.getType(declaredType->typarray);
        if (!owner || owner->reltype != declaredType->oid || !array || !array->typisdefined ||
            array->typtype != 'b' || array->typcategory != 'A' || array->typlen != -1 ||
            array->typnamespace != declaredType->typnamespace || array->typelem != declaredType->oid ||
            array->typsend != 2401)
            throw DbError("XX001", "record array column has no genuine catalog pair");
        attribute.atttypid = array->oid;
        declaredType = array;
    }
    // PostgreSQL attlen copies the declared type, not this engine's heap
    // codec width (DATE/TIME/TIMETZ/INTERVAL deliberately use other layouts).
    // Legacy physical arrays can still name their element plus attndims.
    attribute.attlen = column.isArray ? static_cast<int16_t>(-1) : declaredType->typlen;
    // A domain's own array envelope is described by pg_type.typbasetype /
    // typndims. This column was declared D, not D[].
    attribute.attndims = column.isArray && !stored_domain::inheritsDefault(column) ? 1 : 0;
    attribute.atttypmod = -1;
    if (column.dataType == "interval" || column.dataType == "numeric" ||
        column.dataType == "time" || column.dataType == "timetz" ||
        column.dataType == "timestamp" || column.dataType == "timestamptz")
        attribute.atttypmod = column.typeMod;
    std::string bitBaseType = column.dataType;
    if (bitBaseType.size() >= 2 && bitBaseType.compare(bitBaseType.size() - 2, 2, "[]") == 0)
        bitBaseType.resize(bitBaseType.size() - 2);
    if (bitBaseType == "bit") {
        attribute.atttypmod = static_cast<int32_t>(column.dsize);
    } else if ((bitBaseType == "bit varying" || bitBaseType == "varbit") &&
               column.dsize != 8388608) {
        attribute.atttypmod = static_cast<int32_t>(column.dsize);
    } else if (
               (column.dataType == "character" || column.dataType == "char" ||
                column.dataType == "bpchar") && column.dsize > 0) {
        attribute.atttypmod = static_cast<int32_t>(column.dsize + 4);
    } else if (character_column::varying(column)) {
        attribute.atttypmod = character_column::protocolModifier(column);
    }
    if (previous && attribute.atttypid == previous->atttypid &&
        (previous->attndims > 0) == column.isArray &&
        ((attribute.atttypid == 1043 && column.typeMod == -1 && previous->atttypmod >= 4 &&
          static_cast<size_t>(previous->atttypmod - 4) == column.dsize) ||
         (attribute.atttypid == 1700 && column.typeMod == -1) ||
         ((attribute.atttypid == 1562 || attribute.atttypid == 1563) &&
          previous->atttypmod >= 0 &&
          static_cast<size_t>(previous->atttypmod) == column.dsize))) {
        // A catalog-backed VARCHAR bound can equal the physical capacity.
        // Preserve it across unrelated ALTER TABLE catalog synchronizations.
        // Preserve historical catalog-only numeric modifiers when an older
        // physical descriptor has no modifier. Current physical declaration
        // metadata is authoritative and must not inherit a stale typmod.
        // Likewise retain explicitly bounded VARBIT at the storage capacity;
        // its width alone cannot distinguish it from unbounded VARBIT.
        attribute.atttypmod = previous->atttypmod;
    }
    if (!column.domainName.empty()) attribute.atttypmod = -1;
    attribute.attnotnull = !column.isNull;
    attribute.atthasdef = (!column.defaultValue.empty() && column.defaultOrigin != Column::DefaultOrigin::Domain) ||
        !column.generatedExpr.empty();
    attribute.attbyval = declaredType->typbyval;
    attribute.attalign = declaredType->typalign;
    attribute.attstorage = declaredType->typstorage;
    if (!previous || previous->atttypid != attribute.atttypid || !attribute.attcollation)
        attribute.attcollation = declaredType->typcollation;
    if (declaredType->typcollation)
        if (const auto oid = collation_catalog::builtinOid(column.collation)) attribute.attcollation = oid;
    attribute.attidentity = column.identityKind;
    attribute.attgenerated = column.generatedExpr.empty()
        ? '\0' : (column.generatedKind == 'v' ? 'v' : 's');
    // Preserve inheritance provenance while synchronizing storage-backed
    // column metadata after ALTER TABLE.  CREATE TABLE supplies the initial
    // value below; an unrelated ALTER must not turn an inherited column into
    // a local one.
    if (!previous) attribute.attislocal = true;
    attribute.attisdropped = false;
    return attribute;
}

struct CatalogInheritanceColumn {
    bool isLocal = true;
    int32_t directParentCount = 0;
};

using CatalogInheritanceColumns =
    std::map<std::string, CatalogInheritanceColumn>;

static int16_t tableCheckConstraintCount(const TableSchema& table) {
    size_t count = 0;
    for (size_t column = 0; column < table.len(); ++column) {
        if (!table.cols[column].checkExpr.empty()) ++count;
    }
    for (const auto& check : table.additionalCheckConstraints) {
        if (!check.expression.empty()) ++count;
    }
    return static_cast<int16_t>(count);
}

static bool normalizeNamedCheckConstraints(TableSchema& table,
                                           std::string& error) {
    struct Definition {
        std::string expression;
        bool deferrable = false;
        bool initiallyDeferred = false;
    };
    std::map<std::string, Definition> named;
    const auto record = [&](const std::string& name,
                            const std::string& expression,
                            bool deferrable,
                            bool initiallyDeferred) {
        if (name.empty()) return 1;
        const auto [position, inserted] = named.emplace(
            name, Definition{expression, deferrable, initiallyDeferred});
        if (inserted) return 1;
        if (position->second.expression != expression ||
            position->second.deferrable != deferrable ||
            position->second.initiallyDeferred != initiallyDeferred) {
            error = "CHECK constraint \"" + name +
                "\" has conflicting definitions";
            return -1;
        }
        return 0;
    };

    for (size_t columnIndex = 0; columnIndex < table.len(); ++columnIndex) {
        Column& column = table.cols[columnIndex];
        if (column.checkExpr.empty()) continue;
        const int result = record(
            column.checkConstraintName, column.checkExpr,
            column.deferrable, column.initiallyDeferred);
        if (result < 0) return false;
        if (result == 0) {
            column.checkExpr.clear();
            column.hasStoredDomainCheck = false;
            column.checkConstraintName.clear();
            column.deferrable = false;
            column.initiallyDeferred = false;
        }
    }

    std::vector<CheckConstraint> retained;
    retained.reserve(table.additionalCheckConstraints.size());
    for (const auto& check : table.additionalCheckConstraints) {
        if (check.expression.empty()) continue;
        const int result = record(
            check.name, check.expression,
            check.deferrable, check.initiallyDeferred);
        if (result < 0) return false;
        if (result > 0) retained.push_back(check);
    }
    table.additionalCheckConstraints = std::move(retained);
    return true;
}

static bool tableSchemaHasImplicitIndex(const TableSchema& table) {
    if (table.hasPrimaryKey()) return true;
    for (size_t column = 0; column < table.len(); ++column) {
        if (table.cols[column].isUnique) return true;
    }
    return false;
}

static bool tableSchemaHasPartitionChildren(const TableSchema& table) {
    switch (table.partitionType) {
        case TableSchema::PartitionType::Range:
            return !table.rangePartitions.empty() ||
                   !table.defaultPartitionName.empty();
        case TableSchema::PartitionType::List:
            return !table.listPartitions.empty() ||
                   !table.defaultPartitionName.empty();
        case TableSchema::PartitionType::Hash:
            return table.hashPartitions != 0;
        case TableSchema::PartitionType::None:
            return false;
    }
    return false;
}

static bool storageTableHasIndex(const std::string& dbname,
                                 const std::string& physicalTableName) {
    const TableSchema table =
        g_engine.getTableSchema(dbname, physicalTableName);
    return tableSchemaHasImplicitIndex(table) ||
           !g_engine.getIndexedColumns(dbname, physicalTableName).empty() ||
           !g_engine.getCompositeIndexes(dbname, physicalTableName).empty() ||
           !g_engine.getHashIndexedColumns(dbname, physicalTableName).empty() ||
           !g_engine.getBloomIndexedColumns(dbname, physicalTableName).empty() ||
           !g_engine.getFullTextIndexedColumns(dbname, physicalTableName).empty() ||
           !g_engine.getGinIndexedColumns(dbname, physicalTableName).empty() ||
           !g_engine.getGiSTIndexedColumns(dbname, physicalTableName).empty() ||
           !g_engine.getBrinIndexedColumns(dbname, physicalTableName).empty() ||
           !g_engine.getSPGiSTIndexedColumns(dbname, physicalTableName).empty();
}

static void registerTableInCatalog(CatalogManager& cat, const TableSchema& tbl,
                                   const std::string& logicalSchema,
                                   const std::string& logicalName,
                                   const CatalogInheritanceColumns*
                                       inheritedColumns = nullptr,
                                   const std::map<std::string, int32_t>*
                                       declaredVarcharMods = nullptr) {
    const auto ns = cat.getNamespaceByName(logicalSchema);
    if (!ns) {
        throw std::runtime_error("table schema has no catalog entry");
    }
    const Oid nspOid = ns->oid;
    if (cat.getClassByName(logicalName, nspOid)) {
        throw std::runtime_error("table name already exists in catalog");
    }

    PgClassRow cls;
    cls.relname = logicalName;
    cls.relnamespace = nspOid;
    cls.relkind = 'r';
    if (tbl.partitionType == TableSchema::PartitionType::None)
        cls.relam = access_method_catalog::heapOid;
    cls.relnatts = static_cast<int16_t>(tbl.len());
    cls.relchecks = tableCheckConstraintCount(tbl);
    cls.relhasindex = tableSchemaHasImplicitIndex(tbl);
    cls.relhassubclass = tableSchemaHasPartitionChildren(tbl);
    cls.relpersistence = tbl.isTemporary ? 't' : (tbl.isUnlogged ? 'u' : 'p');
    if (!tbl.owner.empty()) {
        const auto owner = authCatalog().getAuthIdByName(tbl.owner);
        if (owner) cls.relowner = owner->oid;
    }
    Oid classOid = tbl.isTemporary ? cat.createClass(cls) : cat.createTableClass(cls);

    for (size_t i = 0; i < tbl.len(); ++i) {
        PgAttributeRow attribute = catalogAttributeForColumn(
            cat, classOid, nspOid, tbl.cols[i], i);
        if (declaredVarcharMods) {
            const auto declared = declaredVarcharMods->find(tbl.cols[i].dataName);
            if (declared != declaredVarcharMods->end()) {
                attribute.atttypmod = declared->second;
            }
        }
        if (inheritedColumns) {
            const auto provenance =
                inheritedColumns->find(tbl.cols[i].dataName);
            if (provenance != inheritedColumns->end()) {
                attribute.attislocal = provenance->second.isLocal;
                attribute.attinhcount =
                    provenance->second.directParentCount;
            }
        }
        cat.addAttribute(attribute);
    }
    cat.ensureToastRelation(classOid);

    for (size_t i = 0; i < tbl.fkLen(); ++i) {
        PgDependRow dep;
        dep.classid = PgClassOid_Class;
        dep.objid = classOid;
        dep.objsubid = 0;
        dep.refclassid = PgClassOid_Class;
        dep.refobjid = INVALID_OID; // FK target OID resolution deferred
        dep.refobjsubid = 0;
        dep.deptype = 'n';
        cat.addDepend(dep);
    }
}

static void synchronizeConstraintIdentities(const std::string& database, const std::string& physical,
    const std::optional<std::pair<std::string, std::string>>& rename = {}) {
    auto& catalog = g_engine.catalogService().get(database);
    const auto logical = CatalogService::logicalName(physical);
    const auto space = catalog.getNamespaceByName(logical.schema.empty() ? "public" : logical.schema);
    auto owner = space ? catalog.getClassByName(logical.name, space->oid) : std::nullopt;
    if (!owner && !logical.schema.empty()) {
        const auto publicSpace = catalog.getNamespaceByName("public");
        if (publicSpace) owner = catalog.getClassByName(physical, publicSpace->oid);
    }
    if (!owner) return;
    foreign_key_catalog::synchronize(g_engine, database, catalog, *owner, physical, rename);
    if (!catalog.persistAll()) throw DbError("58030", "could not persist constraint identities");
}

static std::string availablePrimaryKeyName(const CatalogManager& catalog, Oid schema, const std::string& table) {
    const auto base = table + "_pkey";
    std::string name = base;
    for (size_t suffix = 1; catalog.getClassByName(name, schema); ++suffix)
        name = base + std::to_string(suffix);
    return name;
}

static void synchronizePrimaryIndex(const std::string& database, const std::string& physical,
                                    bool legacy = false, const std::string* rebuiltColumn = nullptr) {
    auto& catalog = g_engine.catalogService().get(database);
    const auto name = CatalogService::logicalName(physical);
    const auto space = catalog.getNamespaceByName(name.schema.empty() ? "public" : name.schema);
    auto owner = space ? catalog.getClassByName(name.name, space->oid) : std::nullopt;
    if (!owner && !name.schema.empty()) {
        const auto publicSpace = catalog.getNamespaceByName("public");
        if (publicSpace) owner = catalog.getClassByName(physical, publicSpace->oid);
    }
    if (!owner) return;
    index_catalog::synchronizePrimary(g_engine, database, catalog, *owner, physical, legacy);
    if (rebuiltColumn && owner->relhasindex)
        index_catalog::rebuildExplicitColumnIndexes(g_engine, database, catalog, owner->oid, *rebuiltColumn);
    if (!catalog.persistAll()) throw DbError("58030", "could not persist index identities");
}

static Oid registerMaterializedViewInCatalog(
    CatalogManager& catalog, const TableSchema& output,
    const std::string& logicalSchema, const std::string& logicalName,
    bool populated) {
    const auto viewNamespace =
        catalog.getNamespaceByName(logicalSchema);
    if (!viewNamespace) {
        throw std::runtime_error("materialized-view schema has no catalog entry");
    }
    const Oid namespaceOid = viewNamespace->oid;
    if (catalog.getClassByName(logicalName, namespaceOid)) {
        throw std::runtime_error("materialized-view name already exists");
    }

    PgClassRow relation;
    relation.relname = logicalName;
    relation.relnamespace = namespaceOid;
    relation.relkind = 'm';
    relation.relam = access_method_catalog::heapOid;
    relation.relnatts = static_cast<int16_t>(output.len());
    relation.relispopulated = populated;
    if (!output.owner.empty()) {
        const auto owner = authCatalog().getAuthIdByName(output.owner);
        if (owner) relation.relowner = owner->oid;
    }
    const Oid relationOid = catalog.createClass(relation);
    for (size_t column = 0; column < output.len(); ++column) {
        catalog.addAttribute(catalogAttributeForColumn(
            catalog, relationOid, namespaceOid, output.cols[column],
            column));
    }
    return relationOid;
}

static Oid viewOutputTypeOid(CatalogManager& catalog, Oid oid, bool array) {
    const auto type = catalog.getType(oid);
    // Older physical array descriptors expose the element OID plus an array
    // marker. A new view must publish the real registered array identity.
    if (array && type && type->typcategory != 'A' && type->typarray != INVALID_OID) {
        const auto registered = catalog.getType(type->typarray);
        if (!registered || registered->typcategory != 'A' || registered->typelem != oid)
            throw DbError("XX001", "invalid view array type identity");
        return registered->oid;
    }
    return oid;
}

static std::vector<PgAttributeRow> viewCatalogAttributes(
    CatalogManager& catalog, const QueryRowDescriptor& output) {
    if (output.size() > static_cast<size_t>(std::numeric_limits<int16_t>::max()))
        throw DbError("54011", "too many columns in view");
    std::vector<PgAttributeRow> attributes;
    std::set<std::string> names;
    for (size_t column = 0; column < output.size(); ++column) {
        const auto& description = output[column];
        if (!names.insert(description.name).second)
            throw DbError("42701", "column \"" + description.name + "\" specified more than once");
        const bool array = description.type.size() >= 2 &&
            description.type.compare(description.type.size() - 2, 2, "[]") == 0;
        const Oid declaredOid = description.typeOid != INVALID_OID
            ? description.typeOid : mapBuiltinTypeNameToOid(description.type);
        const Oid typeOid = viewOutputTypeOid(catalog, declaredOid, array);
        const auto type = catalog.getType(typeOid);
        if (!type) throw DbError("42704", "view output type does not exist: " + description.type);
        PgAttributeRow attribute;
        attribute.attname = description.name;
        attribute.attnum = static_cast<int16_t>(column + 1);
        attribute.atttypid = typeOid;
        attribute.atttypmod = description.typeMod;
        attribute.attlen = type->typlen;
        attribute.attbyval = type->typbyval;
        attribute.attalign = type->typalign;
        attribute.attstorage = type->typstorage;
        attribute.attcollation = type->typcollation;
        attribute.attndims = array || type->typcategory == 'A' ? 1 : 0;
        attributes.push_back(std::move(attribute));
    }
    return attributes;
}

static void validateViewReplacement(
    CatalogManager& catalog,
    const std::vector<PgAttributeRow>& previous,
    const std::vector<PgAttributeRow>& replacement) {
    if (replacement.size() < previous.size())
        throw DbError("42P16", "cannot drop columns from view");
    for (size_t column = 0; column < previous.size(); ++column) {
        const auto& oldColumn = previous[column];
        const auto& newColumn = replacement[column];
        if (newColumn.attname != oldColumn.attname)
            throw DbError("42P16", "cannot change name of view column \"" + oldColumn.attname + "\"");
        if (viewOutputTypeOid(catalog, newColumn.atttypid, newColumn.attndims > 0) !=
                viewOutputTypeOid(catalog, oldColumn.atttypid, oldColumn.attndims > 0) ||
            newColumn.atttypmod != oldColumn.atttypmod)
            throw DbError("42P16", "cannot change data type of view column \"" + oldColumn.attname + "\"");
    }
}

static Oid registerViewInCatalog(
    CatalogManager& catalog, std::vector<PgAttributeRow> attributes,
    const std::string& logicalSchema, const std::string& logicalName,
    const std::string& owner, bool temporary, Oid replaceOid) {
    const auto viewNamespace = catalog.getNamespaceByName(logicalSchema);
    if (!viewNamespace) {
        throw std::runtime_error("view schema has no catalog entry");
    }
    const Oid namespaceOid = viewNamespace->oid;

    Oid relationOid = replaceOid;
    if (relationOid == INVALID_OID) {
        if (catalog.getClassByName(logicalName, namespaceOid)) {
            throw std::runtime_error("view name already exists");
        }
        PgClassRow relation;
        relation.relname = logicalName;
        relation.relnamespace = namespaceOid;
        relation.relkind = 'v';
        relation.relpersistence = temporary ? 't' : 'p';
        relation.relnatts = static_cast<int16_t>(attributes.size());
        const auto ownerRole = authCatalog().getAuthIdByName(owner);
        if (ownerRole) relation.relowner = ownerRole->oid;
        relationOid = catalog.createClass(relation);
    } else {
        const auto current = catalog.getClass(relationOid);
        if (!current || current->relkind != 'v' ||
            current->relnamespace != namespaceOid ||
            current->relname != logicalName) {
            throw std::runtime_error("cannot replace non-view catalog object");
        }
        PgClassRow replacement = *current;
        replacement.relnatts = static_cast<int16_t>(attributes.size());
        if (!catalog.updateClass(relationOid, replacement)) {
            throw std::runtime_error("cannot update view catalog row");
        }
    }

    for (auto& attribute : attributes) attribute.attrelid = relationOid;
    if (!catalog.replaceAttributes(relationOid, attributes)) {
        throw std::runtime_error("cannot replace view attributes");
    }
    return relationOid;
}

static bool defaultUserCallExists(const FunctionCallExpr& call,
                                  const CatalogManager::QualifiedName& name, const std::string& database) {
    auto& catalogManager = g_engine.catalogService().get(database);
    const auto path = functionNamespaceSearchPath(g_engine, database, name.schema);
    for (const auto& ns : path) {
        const auto space = catalogManager.getNamespaceByName(ns);
        if (!space) {
            if (!name.schema.empty() && !g_engine.schemaExists(database, ns))
                throw DbError("3F000", "schema \"" + ns + "\" does not exist");
            continue;
        }
        // A type name with one argument can denote a cast. Existing
        // routines with named arguments use their normal runtime binder.
        if ((!call.namedArgs.empty() && !catalogManager.getProcsByName(name.name, space->oid).empty()) ||
            (call.args.size() == 1 && catalogManager.getTypeByName(name.name, space->oid))) return true;
    }
    return false;
}

static void validateDefaultIntegerLiteral(const Expr* argument) {
    const auto value = column_default::stringLiteral(argument);
    if (!value) return;
    const auto input = parsePostgresIntegerText(*value, 32);
    if (input.error == IntegerTextError::InvalidSyntax)
        throw DbError("22P02", "invalid input syntax for type integer: \"" + *value + "\"");
    if (input.error == IntegerTextError::OutOfRange)
        throw DbError("22003", "value \"" + *value + "\" is out of range for type integer");
}

static void validateDefaultBooleanLiteral(const Expr* argument) {
    const auto value = column_default::stringLiteral(argument);
    if (value && !parsePostgresBoolean(*value))
        throw DbError("22P02", "invalid input syntax for type boolean: \"" + *value + "\"");
}

// Resolve row-producing calls only when a default actually uses one. Plain
// scalar defaults, including late-bound sequence references, need no query
// catalog lookup here. Never execute a function to find out its role.
static void validateColumnFunction(const FunctionCallExpr& call, const std::string& database,
                                    std::optional<ExprEvaluator>& resolver, const std::string& context) {
    const auto spelling = call.schema.empty() ? call.funcName : call.schema + "." + call.funcName;
    CatalogManager::QualifiedName name;
    if (!CatalogManager::parseQualifiedName(spelling, name, true)) return;
    const bool catalog = name.schema.empty() || name.schema == "pg_catalog";
    const bool basic = catalog && aggregate_type_detail::basicAggregate(name.name);
    const auto additional = catalog ? query_function::aggregate(name.name) : query_function::Aggregate::None;
    const bool aggregate = basic || additional != query_function::Aggregate::None;
    const bool grouping = call.schema.empty() && toLower(call.funcName) == "grouping";
    const bool subscripts = catalog && name.name == "generate_subscripts";
    const auto window = catalog ? window_function::kind(name.name) : window_function::Kind::None;
    const bool provider = catalog && queryHostSetReturningProvider(name.name);
    // Unqualified SQL keywords such as EXTRACT also have call-shaped nodes.
    // Explicit user namespaces and case-sensitive names can be looked up
    // without treating those syntax nodes as catalog routines.
    const bool userName = !catalog || name.name != toLower(name.name);
    if (!aggregate && window == window_function::Kind::None && !provider && !subscripts &&
        name.name != "grouping" && !call.hasOver && !userName) return;
    const auto* first = call.args.empty() ? nullptr : dynamic_cast<const LiteralExpr*>(call.args.front().get());
    if (first && first->value == "*" && (call.distinct || grouping))
        throw DbError("42601", "syntax error at or near \"*\"");
    if (grouping) throw DbError("42803", "grouping operations are not allowed in " + context + " expressions");
    if (!resolver) { resolver.emplace(); resolver->setCurrentDB(database); }
    if (resolver->hasScalarFunction(&call, &g_engine)) {
        if (call.hasOver)
            throw DbError("42809", "OVER specified, but " + spelling + " is not a window function nor an aggregate function");
        return;
    }
    const auto inputType = [&](const Expr* argument) {
        return ExprHelper::canonicalResultTypeName(
            ExprHelper::inferParsedInputType(argument, {}, database, &g_engine, &*resolver));
    };
    std::vector<std::string> types;
    for (const auto& arg : call.args) types.push_back(inputType(arg.get()));
    const auto missing = [&]() {
        std::string signature;
        for (const auto& type : types) {
            if (!signature.empty()) signature += ", ";
            signature += type;
        }
        for (const auto& arg : call.namedArgs) {
            if (!signature.empty()) signature += ", ";
            signature += arg.name + " => " + inputType(arg.value.get());
        }
        const auto display = name.schema.empty() ? name.name : name.schema + "." + name.name;
        return DbError("42883", "function " + display + "(" + signature + ") does not exist");
    };
    if (userName && !call.hasOver) {
        if (defaultUserCallExists(call, name, database)) return;
        throw missing();
    }
    const auto rejectSet = [&]() {
        if (call.hasOver) throw DbError("42809", "OVER specified, but " + spelling +
            " is not a window function nor an aggregate function");
        throw DbError("0A000", "set-returning functions are not allowed in " + context + " expressions");
    };
    if (subscripts) {
        if (!call.namedArgs.empty() || (types.size() != 2 && types.size() != 3) ||
            !common_type_detail::array(types[0]) ||
            !common_type_detail::implicit(types[1], "integer") ||
            (types.size() == 3 && !common_type_detail::implicit(types[2], "boolean")))
            throw missing();
        validateDefaultIntegerLiteral(call.args[1].get());
        if (types.size() == 3) validateDefaultBooleanLiteral(call.args[2].get());
        rejectSet();
    }
    if (const auto* role = provider ? resolver->queryHostSetReturningRole(&call, &g_engine) : nullptr) {
        const Expr* single = role->singleInputType ? role->singleInput(call) : nullptr;
        if (!role->acceptsArity(single ? 1 : call.args.size()) || (!single && !call.namedArgs.empty()))
            throw missing();
        if (single && call.args.empty()) types.push_back(inputType(single));
        try { (void)role->resultType(types); }
        catch (const DbError& error) { if (error.sqlState() == "42883") throw missing(); throw; }
        rejectSet();
    }
    if (aggregate) {
        if (name.name == "count" && call.args.empty() && call.namedArgs.empty())
            throw DbError("42809", "count(*) must be used to call a parameterless aggregate function");
        if (!call.namedArgs.empty()) throw missing();
        if (basic) {
            if (types.size() != 1) throw missing();
            try {
                if (!query_function::exactInput(name.name, types))
                    (void)aggregate_type_detail::resultType(&call, name.name, types.front());
            }
            catch (const DbError& error) { if (error.sqlState() == "42883") throw missing(); throw; }
        } else {
            if (additional == query_function::Aggregate::Bits && types == std::vector<std::string>{"unknown"})
                throw DbError("42725", "function " + spelling + "(unknown) is not unique");
            if (!query_function::accepts(additional, types)) throw missing();
        }
        if (call.hasOver && !call.aggregateOrderKeys.empty())
            throw DbError("0A000", "aggregate ORDER BY is not implemented for window functions");
        if (dynamic_cast<const LiteralExpr*>(call.filter.get())) {
            const auto type = inputType(call.filter.get());
            if (type != "unknown" && type != "boolean")
                throw DbError("42804", "argument of FILTER must be type boolean, not type " + type);
            validateDefaultBooleanLiteral(call.filter.get());
        }
        if (!call.hasOver) throw DbError("42803", "aggregate functions are not allowed in " + context + " expressions");
    } else {
        if (!call.hasOver && window == window_function::Kind::Ranking && name.name != "row_number" &&
            !call.args.empty() && call.namedArgs.empty())
            throw DbError("42809", "WITHIN GROUP is required for ordered-set aggregate " + name.name);
        if (!window_function::resultType(window, name.name, call, database, &g_engine)) throw missing();
        if (window == window_function::Kind::Buckets) validateDefaultIntegerLiteral(call.args[0].get());
        else if ((window == window_function::Kind::Nth || window == window_function::Kind::Offset) &&
                 call.args.size() > 1) validateDefaultIntegerLiteral(call.args[1].get());
    }
    throw DbError("42P20", "window functions are not allowed in " + context + " expressions");
}

// A default has no input row. Check the reached value syntax without running
// functions or resolving regclass names that may refer to the table being created.
static void validateColumnDefaultInputs(const std::string& definition, const std::string& database) {
    SQLParser parser;
    const std::string sql = "SELECT " + definition;
    const auto parsed = parser.parseForBinding(sql);
    const auto* select = parsed.success ? dynamic_cast<const SelectStmt*>(parsed.stmt.get()) : nullptr;
    if (!select || select->selectList.size() != 1 || !select->selectList.front().expr ||
        !select->selectList.front().alias.empty() || select->fromClause || select->whereClause ||
        !select->groupBy.empty() || select->having || !select->orderBy.empty() ||
        select->setOp != SetOp::None || select->hasRowCountClause)
        throw DbError("42601", "invalid column default expression");
    std::set<const Expr*> labels;
    std::optional<ExprEvaluator> resolver;
    view_write::visitExpression(select->selectList.front().expr.get(), [&](const Expr& node) {
        if (const auto* literal = dynamic_cast<const LiteralExpr*>(&node)) {
            if (literal->parenthesizedQuery() || literal->arraySubquery)
                throw DbError("0A000", "cannot use subquery in DEFAULT expression");
        } else if (const auto* call = dynamic_cast<const FunctionCallExpr*>(&node)) {
            // The first bare identifier in EXTRACT is a field name.
            if (call->schema.empty() && toLower(call->funcName) == "extract" && !call->args.empty()) {
                const auto* field = dynamic_cast<const ColumnRefExpr*>(call->args.front().get());
                if (field && field->schema.empty() && field->table.empty()) labels.insert(field);
            }
        } else if (const auto* column = dynamic_cast<const ColumnRefExpr*>(&node)) {
            if (labels.count(column)) return;
            // The parser represents SYSTEM_USER as an identifier. Match its
            // original token so that the quoted column "system_user" stays distinct.
            if (column->table.empty() && column->schema.empty() && column->column == "system_user" &&
                column->sourceBegin < column->sourceEnd && column->sourceEnd <= sql.size() &&
                toLower(sql.substr(column->sourceBegin, column->sourceEnd - column->sourceBegin)) == "system_user")
                return;
            throw DbError("0A000", "cannot use column reference in DEFAULT expression");
        } else if (const auto* parameter = dynamic_cast<const ParameterExpr*>(&node)) {
            throw DbError("42P02", "there is no parameter " + parameter->toString());
        }
    }, [&](const FunctionCallExpr& call) {
        validateColumnFunction(call, database, resolver, "DEFAULT");
    });
}

static column_default::Bound bindColumnDefault(const CatalogManager::MetadataSnapshot& catalog,
    const std::string& database, const std::string& expression, Oid type,
    StorageEngine& engine, Session* session) {
    std::unique_ptr<ExprEvaluator> resolver;
    return column_default::bind(expression, type, catalog, session,
        [&](const FunctionCallExpr* call) {
            if (!resolver) { resolver = std::make_unique<ExprEvaluator>(); resolver->setCurrentDB(database); }
            return resolver->scalarFunctionIdentity(call, &engine).rfind("builtin", 0) == 0;
        }, database);
}

void validateArrayDomainDefaultLiteral(const std::string& database,
    const std::string& baseType, const std::string& definition) {
    SQLParser parser;
    const auto parsed = parser.parseForBinding("SELECT " + definition);
    const auto* select = parsed.success ? dynamic_cast<const SelectStmt*>(parsed.stmt.get()) : nullptr;
    if (!select || select->selectList.size() != 1 || select->fromClause || select->whereClause ||
        !select->selectList.front().alias.empty() || select->setOp != SetOp::None ||
        !select->groupBy.empty() || select->having || !select->orderBy.empty() ||
        !select->locking.empty() || select->hasRowCountClause)
        throw DbError("42601", "invalid array domain default expression");
    const auto* literal = dynamic_cast<const LiteralExpr*>(select->selectList.front().expr.get());
    if (!literal || !literal->typeName.empty() || literal->preparedSubquery) return;
    const auto input = column_default::stringLiteral(literal);
    if (!input) return;

    // A text literal enters the base array's input codec at declaration
    // time. The row write still owns evaluation of the domain constraints.
    ExprEvaluator evaluator;
    evaluator.setCurrentDB(database);
    (void)evaluator.convertArrayDomainBase(baseType, ExprValue("unknown", *input));
}

static bool omitsNullColumnDefault(CatalogManager& catalog, const PgAttributeRow& attribute,
                                   const column_default::Bound& bound) {
    if (!bound.nullConstant) return false;
    const auto type = catalog.getType(attribute.atttypid);
    // A domain coercion is not a NULL Const: its constraints/default context
    // still belong to the domain. Only a proven, ordinary NULL is omitted.
    return type && type->typtype != 'd';
}

static void clearColumnDefaultObject(CatalogManager& catalog, Oid relation, int16_t number,
                                     bool deferOidWrites = false) {
    if (const auto previous = catalog.getAttrdefForColumn(relation, number)) {
        if (!catalog.dropAttrdef(previous->oid, deferOidWrites))
            throw DbError("XX001", "could not remove the prior default object");
        return;
    }
    auto attributes = catalog.findUserAttributes(relation);
    for (auto& attribute : attributes) if (attribute.attnum == number) attribute.atthasdef = false;
    if (!catalog.replaceAttributes(relation, attributes)) throw DbError("XX001", "could not clear the NULL default flag");
}

static void synchronizeDefaultObjects(CatalogManager& catalog, const std::string& database,
    const std::string& physicalName, Oid relationOid, const TableSchema& table,
    StorageEngine& engine, Session* session, const std::set<std::string>& declared = {}) {
    // Binding reads namespace, relation and type identities. Publishing the
    // default objects below does not change any of those lookup inputs.
    std::optional<CatalogManager::MetadataSnapshot> bindingCatalog;
    std::set<int16_t> present;
    for (size_t i = 0; i < table.len(); ++i) {
        const auto& column = table.cols[i];
        const bool generated = !column.generatedExpr.empty();
        const bool explicitDefault = !column.defaultValue.empty() && column.defaultOrigin != Column::DefaultOrigin::Domain;
        if (!generated && !explicitDefault) continue;
        const auto attribute = catalog.getAttribute(relationOid, column.dataName);
        if (!attribute || attribute->attnum <= 0) throw DbError("XX001", "default owner field is missing");
        const auto number = attribute->attnum;
        present.insert(number);
        const auto previous = catalog.getAttrdefForColumn(relationOid, number);
        const std::string expression = generated ? column.generatedExpr : column.defaultValue;
        // An older database did not retain the declaration's lookup context.
        // Do not guess its original object identity during unrelated ALTER.
        if (!previous && !declared.count(column.dataName)) continue;
        PgAttrdefRow row; row.adrelid = relationOid; row.adnum = number;
        std::vector<std::pair<Oid, Oid>> references;
        if (previous && previous->expression == expression) {
            row.expression = previous->expression; row.adbin = previous->adbin;
            for (const auto& edge : catalog.findDepends(PgClassOid_Attrdef, previous->oid))
                if (edge.deptype == 'n') references.emplace_back(edge.refclassid, edge.refobjid);
        } else if (generated) {
            // Generation programs retain their existing execution owner.
            // Their complete expression dependency/PG-node compiler is a
            // separate unfinished gate; do not reinterpret their SQL here.
            row.expression = expression;
        } else {
            if (!bindingCatalog) bindingCatalog.emplace(catalog.metadataSnapshot(false));
            const auto bound = bindColumnDefault(*bindingCatalog, database, expression, attribute->atttypid, engine, session);
            if (omitsNullColumnDefault(catalog, *attribute, bound)) {
                if (engine.alterTableDropDefault(database, physicalName, column.dataName) != DBStatus::OK)
                    throw DbError("58030", "could not publish the NULL default");
                clearColumnDefaultObject(catalog, relationOid, number);
                continue;
            }
            row.expression = bound.expression; row.adbin = bound.adbin; references = bound.references;
            if (bound.expression != expression) {
                const auto status = engine.alterTableSetDefault(database, physicalName, column.dataName, bound.expression);
                if (status != DBStatus::OK) throw DbError(sqlstateForDBStatus(status), "could not publish bound column default");
            }
        }
        (void)catalog.storeAttrdef(row, references, false);
    }
    for (const auto& definition : catalog.findAttrdefs(relationOid))
        if (!present.count(definition.adnum) && !catalog.dropAttrdef(definition.oid))
            throw DbError("XX001", "could not remove obsolete attribute default");
}

enum class AttributeSync { Complete, StageRewrite, FinishRewrite };

static bool synchronizeTableAttributesInCatalog(
    const std::string& dbname, const std::string& physicalTableName,
    const std::map<std::string, int32_t>* declaredVarcharMods = nullptr,
    StorageEngine& engine = g_engine, Oid actualRelation = INVALID_OID,
    const std::set<std::string>& declaredDefaults = {},
    AttributeSync sync = AttributeSync::Complete) {
    try {
        CatalogManager& catalog = engine.catalogService().get(dbname);
        const auto qualifiedName =
            CatalogService::logicalName(physicalTableName);
        const std::string schemaName = qualifiedName.schema.empty()
            ? "public" : qualifiedName.schema;
        const auto relation = actualRelation == INVALID_OID
            ? catalog.resolveRelationSnapshot(qualifiedName.name, {schemaName})
            : catalog.getClass(actualRelation);
        // Storage-only relations intentionally remain outside pg_catalog.
        if (!relation) return true;
        const Oid relationOid = relation->oid;
        const Oid namespaceOid = relation->relnamespace;
        if (actualRelation != INVALID_OID) {
            const auto* actualNamespace = catalog.findNamespace(namespaceOid);
            if (!actualNamespace || physicalTableName !=
                (actualNamespace->nspname == "public" ? relation->relname
                    : actualNamespace->nspname + "__" + relation->relname))
                return false;
        }

        const TableSchema table =
            engine.getTableSchema(dbname, physicalTableName);
        if (table.tablename != physicalTableName) return false;
        if (sync != AttributeSync::FinishRewrite) {
            auto replacement = catalog.findAttributesByNum(relationOid);
            size_t slot = 0;
            for (const auto& column : table.cols) {
                while (slot < replacement.size() && replacement[slot].attisdropped) ++slot;
                const PgAttributeRow* retained = slot < replacement.size() ? &replacement[slot] : nullptr;
                if (retained && (retained->attnum != static_cast<int16_t>(slot + 1) ||
                                 retained->attname != column.dataName)) return false;
                if (slot >= MAX_COLUMNS) throw DbError("54011", "tables can have at most " +
                    std::to_string(MAX_COLUMNS) + " columns, including dropped columns");
                PgAttributeRow attribute = catalogAttributeForColumn(
                    catalog, relationOid, namespaceOid, column, slot, retained);
                if (declaredVarcharMods) {
                    const auto declared = declaredVarcharMods->find(column.dataName);
                    if (declared != declaredVarcharMods->end()) attribute.atttypmod = declared->second;
                }
                if (retained) replacement[slot] = std::move(attribute);
                else replacement.push_back(std::move(attribute));
                ++slot;
            }
            if (std::any_of(replacement.begin() + slot, replacement.end(),
                            [](const auto& field) { return !field.attisdropped; })) return false;
            if (!catalog.replaceAttributes(relationOid, replacement)) return false;
        }
        if (sync == AttributeSync::StageRewrite) return true;
        catalog.ensureToastRelation(relationOid);
        synchronizeDefaultObjects(catalog, dbname, physicalTableName, relationOid, table,
                                  engine, currentSession(), declaredDefaults);
        const auto updatedRelation = catalog.getClass(relationOid);
        if (!updatedRelation) return false;
        PgClassRow classReplacement = *updatedRelation;
        classReplacement.relchecks = tableCheckConstraintCount(table);
        return catalog.updateClass(relationOid, classReplacement) &&
               catalog.persistAll();
    } catch (const DbError&) {
        throw;
    } catch (const std::exception& error) {
        std::cerr << "ALTER TABLE column catalog update failed: "
                  << error.what() << std::endl;
        return false;
    }
}

template <typename Update>
static bool updateTableClassInCatalog(
    const std::string& dbname, const std::string& physicalTableName,
    Update update) {
    try {
        CatalogManager& catalog = g_engine.catalogService().get(dbname);
        const auto qualifiedName =
            CatalogService::logicalName(physicalTableName);
        const std::string schemaName = qualifiedName.schema.empty()
            ? "public" : qualifiedName.schema;
        const auto relation = catalog.resolveRelationSnapshot(
            qualifiedName.name, {schemaName});
        // Storage-only relations intentionally remain outside pg_catalog.
        if (!relation) return true;
        const Oid relationOid = relation->oid;
        PgClassRow replacement = *relation;
        update(replacement);
        return catalog.updateClass(relationOid, replacement) &&
               catalog.persistAll();
    } catch (const std::exception& error) {
        std::cerr << "ALTER TABLE relation catalog update failed: "
                  << error.what() << std::endl;
        return false;
    }
}

static bool synchronizeTableRlsInCatalog(
    const std::string& dbname, const std::string& physicalTableName) {
    try {
        const TableSchema table =
            g_engine.getTableSchema(dbname, physicalTableName);
        return updateTableClassInCatalog(
            dbname, physicalTableName,
            [&](PgClassRow& relation) {
                relation.relrowsecurity = table.rowLevelSecurity;
                relation.relforcerowsecurity = table.forceRowLevelSecurity;
            });
    } catch (const std::exception& error) {
        std::cerr << "ALTER TABLE row-security catalog update failed: "
                  << error.what() << std::endl;
        return false;
    }
}

static bool synchronizeRelationTriggerFlagInCatalog(
    const std::string& dbname, const std::string& physicalTableName) {
    std::vector<StorageEngine::Trigger> triggers;
    if (!g_engine.tryGetAllTriggers(dbname, triggers)) return false;
    const bool hasTriggers = std::any_of(
        triggers.begin(), triggers.end(),
        [&](const StorageEngine::Trigger& trigger) {
            return trigger.tableName == physicalTableName;
        });
    return updateTableClassInCatalog(
        dbname, physicalTableName,
        [&](PgClassRow& relation) {
            relation.relhastriggers = hasTriggers;
        });
}

static bool synchronizeTableCheckCountInCatalog(
    const std::string& dbname, const std::string& physicalTableName) {
    try {
        const TableSchema table =
            g_engine.getTableSchema(dbname, physicalTableName);
        const int16_t count = tableCheckConstraintCount(table);
        return updateTableClassInCatalog(
            dbname, physicalTableName,
            [&](PgClassRow& relation) {
                relation.relchecks = count;
            });
    } catch (const std::exception& error) {
        std::cerr << "ALTER TABLE CHECK catalog update failed: "
                  << error.what() << std::endl;
        return false;
    }
}

static bool synchronizeTableIndexFlagInCatalog(
    const std::string& dbname, const std::string& physicalTableName) {
    try {
        const bool hasIndex =
            storageTableHasIndex(dbname, physicalTableName);
        return updateTableClassInCatalog(
            dbname, physicalTableName,
            [&](PgClassRow& relation) {
                relation.relhasindex = hasIndex;
            });
    } catch (const std::exception& error) {
        std::cerr << "ALTER TABLE index catalog update failed: "
                  << error.what() << std::endl;
        return false;
    }
}

static std::optional<std::string> resolveInheritanceParent(
    Session& session, const std::string& parent, const std::string& childStorageName) {
    CatalogManager::QualifiedName name;
    if (!CatalogManager::parseQualifiedName(parent, name) || name.name.empty()) {
        std::cout << "ERROR: invalid inheritance parent name (SQLSTATE 42601)" << std::endl;
        return {};
    }
    auto& catalog = g_engine.catalogService().get(session.currentDB);
    std::optional<PgClassRow> relation;
    if (name.schema.empty()) {
        relation = catalog.resolveRelationSnapshot(parent, effectiveRelationSearchPath(&session));
    } else {
        const bool temporary = name.schema == "pg_temp";
        const auto schema = temporary ? sessionTempSchemaName(session) : name.schema;
        if (const auto ns = catalog.getNamespaceByName(schema)) {
            relation = catalog.getClassByName(name.name, ns->oid);
        } else if (!temporary && !g_engine.schemaExists(session.currentDB, schema)) {
            std::cout << "ERROR: schema \"" << name.schema << "\" does not exist (SQLSTATE 3F000)" << std::endl;
            return {};
        }
    }
    if (relation && relation->relkind != 'r' && relation->relkind != 'f') {
        std::cout << "ERROR: inherited relation \"" << name.name
                  << "\" is not a table or foreign table (SQLSTATE 42809)" << std::endl;
        return {};
    }
    auto physicalName = resolveTableName(session, parent);
    if (!g_engine.tableExists(session.currentDB, physicalName)) {
        const auto logicalName = name.schema.empty() ? name.name : name.schema + "." + name.name;
        std::cout << "ERROR: relation \"" << logicalName << "\" does not exist (SQLSTATE 42P01)" << std::endl;
        return {};
    }
    if (physicalName.find_first_of("|\r\n") != std::string::npos ||
        childStorageName.find_first_of("|\r\n") != std::string::npos) {
        std::cout << "ERROR: table name cannot be represented in inheritance metadata (SQLSTATE 0A000)" << std::endl;
        return {};
    }
    return physicalName;
}

// Dependency and catalog maintenance must see the full stored topology,
// even when a data statement in this session cannot visit a child.
static bool hasStoredInheritanceChildren(const std::string& database, const std::string& parent) {
    const auto graph = inheritance_graph::read(g_engine.dbPath(database) / ".inherits");
    return std::any_of(graph.edges.begin(), graph.edges.end(), [&parent](const auto& edge) {
        return edge.parent == parent;
    });
}

static bool updateTableHierarchyFlagsInCatalog(
    CatalogManager& catalog, const std::string& dbname,
    const std::string& physicalTableName,
    std::optional<bool> isPartition = std::nullopt) {
    const auto qualifiedName =
        CatalogService::logicalName(physicalTableName);
    const std::string schemaName = qualifiedName.schema.empty()
        ? "public" : qualifiedName.schema;
    const auto relation = catalog.resolveRelationSnapshot(
        qualifiedName.name, {schemaName});
    // Storage-only relations intentionally remain outside pg_catalog.
    if (!relation) return true;
    if (!g_engine.tableExists(dbname, physicalTableName)) return false;

    PgClassRow replacement = *relation;
    const TableSchema table =
        g_engine.getTableSchema(dbname, physicalTableName);
    replacement.relhassubclass =
        tableSchemaHasPartitionChildren(table) ||
        hasStoredInheritanceChildren(dbname, physicalTableName);
    if (isPartition.has_value()) {
        replacement.relispartition = *isPartition;
    }
    return catalog.updateClass(replacement.oid, replacement);
}

static bool synchronizeTableHierarchyFlagsInCatalog(
    const std::string& dbname, const std::string& physicalTableName,
    std::optional<bool> isPartition = std::nullopt) {
    try {
        CatalogManager& catalog = g_engine.catalogService().get(dbname);
        return updateTableHierarchyFlagsInCatalog(
                   catalog, dbname, physicalTableName, isPartition) &&
               catalog.persistAll();
    } catch (const std::exception& error) {
        std::cerr << "table hierarchy catalog update failed: "
                  << error.what() << std::endl;
        return false;
    }
}

// One command may visit a shared descendant through several roots.
class InheritanceTraversal {
public:
    explicit InheritanceTraversal(const inheritance_graph::Image& graph) {
        for (const auto& edge : graph.edges) children_[edge.parent].push_back(edge.child);
    }

    void includeDescendants(const std::string& root, std::set<std::string>& selected,
                            std::vector<std::string>* order = nullptr,
                            const std::function<void(std::vector<std::string>&)>& sortChildren = {}) {
        std::vector<std::string_view> pending{root};
        for (size_t next = 0; next < pending.size(); ++next) {
            const auto parent = pending[next];
            const auto found = children_.find(parent);
            if (found == children_.end() || !expanded_.insert(found->first).second) continue;
            if (sortChildren) sortChildren(found->second);
            for (const auto& child : found->second) {
                if (selected.insert(child).second && order) order->push_back(child);
                pending.push_back(child);
            }
        }
    }
private:
    std::map<std::string, std::vector<std::string>, std::less<>> children_;
    std::set<std::string_view> expanded_;
};

static bool updateInheritanceColumnsInCatalog(
    CatalogManager& catalog, const std::string& dbname,
    const std::string& physicalChildName,
    const std::string& physicalParentName, bool adding, const inheritance_graph::Image& graph) {
    const auto qualifiedChild =
        CatalogService::logicalName(physicalChildName);
    const std::string childSchema = qualifiedChild.schema.empty()
        ? "public" : qualifiedChild.schema;
    const auto childRelation = catalog.resolveRelationSnapshot(
        qualifiedChild.name, {childSchema});
    // Temporary and storage-only relations intentionally have no catalog row.
    if (!childRelation) return true;

    auto attributes = catalog.findUserAttributes(childRelation->oid);
    std::map<std::string, int32_t> directParentCounts;
    for (const auto& edge : graph.edges) {
        if (edge.child != physicalChildName) continue;
        const auto parent = g_engine.getTableSchema(dbname, edge.parent);
        if (parent.tablename != edge.parent) return false;
        for (size_t column = 0; column < parent.len(); ++column) {
            ++directParentCounts[parent.cols[column].dataName];
        }
    }

    for (auto& attribute : attributes) {
        attribute.attinhcount = directParentCounts[attribute.attname];
    }
    if (!adding) {
        const TableSchema removedParent =
            g_engine.getTableSchema(dbname, physicalParentName);
        for (size_t parentColumn = 0; parentColumn < removedParent.len();
             ++parentColumn) {
            const auto attribute = std::find_if(
                attributes.begin(), attributes.end(),
                [&](const PgAttributeRow& row) {
                    return row.attname ==
                        removedParent.cols[parentColumn].dataName;
                });
            if (attribute == attributes.end()) return false;
            // PostgreSQL deliberately retains columns after NO INHERIT by
            // turning them into local definitions.
            attribute->attislocal = true;
        }
    }
    return catalog.replaceAttributes(childRelation->oid, attributes);
}

static bool columnHasInheritanceParents(
    const std::string& dbname, const std::string& physicalTableName,
    const std::string& columnName, bool& inherited) {
    inherited = false;
    try {
        CatalogManager& catalog = g_engine.catalogService().get(dbname);
        const auto qualifiedName =
            CatalogService::logicalName(physicalTableName);
        const std::string schemaName = qualifiedName.schema.empty()
            ? "public" : qualifiedName.schema;
        const auto relation = catalog.resolveRelationSnapshot(
            qualifiedName.name, {schemaName});
        if (!relation) return true;
        const auto attribute =
            catalog.getAttribute(relation->oid, columnName);
        inherited = attribute && attribute->attinhcount > 0;
        // The graph is authoritative for databases created by older builds,
        // whose pg_attribute rows always contained attinhcount=0.
        if (!inherited) {
            const auto graph = inheritance_graph::read(g_engine.dbPath(dbname) / ".inherits");
            for (const auto& edge : graph.edges) {
                if (edge.child != physicalTableName) continue;
                const auto parent = g_engine.getTableSchema(dbname, edge.parent);
                if (parent.tablename != edge.parent) return false;
                for (size_t column = 0; column < parent.len(); ++column) {
                    if (parent.cols[column].dataName == columnName) {
                        inherited = true;
                        break;
                    }
                }
                if (inherited) break;
            }
        }
        return true;
    } catch (const std::exception& error) {
        std::cerr << "inheritance catalog lookup failed: "
                  << error.what() << std::endl;
        return false;
    }
}

static bool updateColumnStatisticsInCatalog(
    const std::string& dbname, const std::string& physicalTableName,
    const std::string& columnName, int statisticsTarget) {
    try {
        CatalogManager& catalog = g_engine.catalogService().get(dbname);
        const auto qualifiedName =
            CatalogService::logicalName(physicalTableName);
        const std::string schemaName = qualifiedName.schema.empty()
            ? "public" : qualifiedName.schema;
        const auto relation = catalog.resolveRelationSnapshot(
            qualifiedName.name, {schemaName});
        // Storage-only relations intentionally remain outside pg_catalog.
        if (!relation) return true;
        const Oid relationOid = relation->oid;
        auto attributes = catalog.findUserAttributes(relationOid);
        const auto attribute = std::find_if(
            attributes.begin(), attributes.end(),
            [&](const PgAttributeRow& row) {
                return row.attname == columnName;
            });
        if (attribute == attributes.end()) return false;
        attribute->attstattarget = statisticsTarget;
        return catalog.replaceAttributes(relationOid, attributes) &&
               catalog.persistAll();
    } catch (const std::exception& error) {
        std::cerr << "ALTER COLUMN SET STATISTICS catalog update failed: "
                  << error.what() << std::endl;
        return false;
    }
}

// ----------------------------------------------------------------------------
// Public entry points
// ----------------------------------------------------------------------------

bool DdlExecutor::execute(const StmtPtr& stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    Session* previousSession = currentSession();
    setCurrentSession(&s);
    struct SessionGuard {
        Session* previous;
        ~SessionGuard() { setCurrentSession(previous); }
    } sessionGuard{previousSession};

    // PostgreSQL rejects catalog and relation utility writes in a read-only
    // transaction, including operations on temporary relations.  Enforce the
    // boundary before an executor can implicitly commit, create a file, or
    // register a catalog row.
    if (g_engine.inTransaction() && g_engine.isReadOnly()) {
        std::cout << "ERROR: cannot execute " << stmt->toString()
                  << " in a read-only transaction (SQLSTATE 25006)"
                  << std::endl;
        return true;
    }

    switch (stmt->command) {
        case SqlCommand::CreateTable:
            return executeCreateTable(dynamic_cast<const CreateTableStmt*>(stmt.get()), s);
        case SqlCommand::DropTable:
            return executeDropTable(dynamic_cast<const DropStmt*>(stmt.get()), s);
        case SqlCommand::AlterTable:
            return executeAlterTable(dynamic_cast<const AlterTableStmt*>(stmt.get()), s);
        case SqlCommand::CreateIndex:
            return executeCreateIndex(dynamic_cast<const CreateIndexStmt*>(stmt.get()), s);
        case SqlCommand::DropIndex:
            return executeDropIndex(dynamic_cast<const DropStmt*>(stmt.get()), s);
        case SqlCommand::CreateSequence:
            return executeCreateSequence(dynamic_cast<const CreateObjectStmt*>(stmt.get()), s);
        case SqlCommand::AlterSequence:
            return executeAlterSequence(dynamic_cast<const AlterObjectStmt*>(stmt.get()), s);
        case SqlCommand::DropSequence:
            return executeDropSequence(dynamic_cast<const DropStmt*>(stmt.get()), s);
        case SqlCommand::CreateDomain:
            return executeCreateDomain(dynamic_cast<const CreateObjectStmt*>(stmt.get()), s);
        case SqlCommand::DropDomain:
            return executeDropDomain(dynamic_cast<const DropStmt*>(stmt.get()), s);
        case SqlCommand::CreateType:
            return executeCreateType(dynamic_cast<const CreateObjectStmt*>(stmt.get()), s);
        case SqlCommand::DropType:
            return executeDropType(dynamic_cast<const DropStmt*>(stmt.get()), s);
        case SqlCommand::CreateView:
            return executeCreateView(dynamic_cast<const CreateViewStmt*>(stmt.get()), s);
        case SqlCommand::AlterView:
            return executeAlterView(dynamic_cast<const AlterObjectStmt*>(stmt.get()), s);
        case SqlCommand::DropView:
            return executeDropView(dynamic_cast<const DropStmt*>(stmt.get()), s);
        case SqlCommand::CreateTrigger:
            return executeCreateTrigger(dynamic_cast<const CreateTriggerStmt*>(stmt.get()), s);
        case SqlCommand::DropTrigger:
            return executeDropTrigger(dynamic_cast<const DropStmt*>(stmt.get()), s);
        case SqlCommand::CreateFunction:
            return executeCreateFunction(dynamic_cast<const CreateFunctionStmt*>(stmt.get()), s);
        case SqlCommand::AlterFunction:
            return executeAlterFunction(dynamic_cast<const AlterObjectStmt*>(stmt.get()),s);
        case SqlCommand::DropFunction:
            return executeDropFunction(dynamic_cast<const DropStmt*>(stmt.get()), s);
        case SqlCommand::CreateProcedure:
            return executeCreateProcedure(dynamic_cast<const CreateFunctionStmt*>(stmt.get()), s);
        case SqlCommand::DropProcedure:
            return executeDropProcedure(dynamic_cast<const DropStmt*>(stmt.get()), s);
        case SqlCommand::DropRoutine:
            return executeDropRoutine(dynamic_cast<const DropStmt*>(stmt.get()), s);
        case SqlCommand::CreatePolicy:
            return executeCreatePolicy(dynamic_cast<const CreatePolicyStmt*>(stmt.get()), s);
        case SqlCommand::CreateMaterializedView:
            return executeCreateMaterializedView(dynamic_cast<const CreateViewStmt*>(stmt.get()), s);
        case SqlCommand::RefreshMaterializedView:
            return executeRefreshMaterializedView(
                dynamic_cast<const RefreshMaterializedViewStmt*>(stmt.get()), s);
        case SqlCommand::DropMaterializedView:
            return executeDropMaterializedView(dynamic_cast<const DropStmt*>(stmt.get()), s);
        case SqlCommand::CreateCollation:
            return executeCreateCollation(dynamic_cast<const CreateObjectStmt*>(stmt.get()), s);
        case SqlCommand::DropCollation:
            return executeDropCollation(dynamic_cast<const DropStmt*>(stmt.get()), s);
        case SqlCommand::CreateDatabase:
            return executeCreateDatabase(dynamic_cast<const CreateDatabaseStmt*>(stmt.get()), s);
        case SqlCommand::DropDatabase:
            return executeDropDatabase(dynamic_cast<const DropStmt*>(stmt.get()), s);
        case SqlCommand::CreateSchema:
            return executeCreateSchema(dynamic_cast<const CreateObjectStmt*>(stmt.get()), s);
        case SqlCommand::AlterSchema:
            return executeAlterSchema(dynamic_cast<const AlterObjectStmt*>(stmt.get()), s);
        case SqlCommand::CreateRole:
            return executeCreateRole(dynamic_cast<const CreateRoleStmt*>(stmt.get()), s);
        case SqlCommand::AlterRole:
        case SqlCommand::AlterUser:
            return executeAlterRole(dynamic_cast<const AlterObjectStmt*>(stmt.get()), s);
        case SqlCommand::AlterDefaultPrivileges:
            return executeAlterDefaultPrivileges(
                dynamic_cast<const AlterDefaultPrivilegesStmt*>(stmt.get()), s);
        case SqlCommand::Truncate:
            return executeTruncate(dynamic_cast<const TruncateStmt*>(stmt.get()), s);
        case SqlCommand::DropRole:
        case SqlCommand::DropUser:
            return executeDropRole(dynamic_cast<const DropStmt*>(stmt.get()), s);
        case SqlCommand::DropSchema:
            return executeDropSchema(dynamic_cast<const DropStmt*>(stmt.get()), s);
        case SqlCommand::Comment:
            return executeComment(dynamic_cast<const CommentStmt*>(stmt.get()), s);
        default:
            return false; // not handled by bridge; fall back to legacy dispatch
    }
}

bool DdlExecutor::executeSql(const std::string& sql, Session& s) {
    SQLParser parser;
    const auto command=SQLParser::classify(sql);
    ParseResult r = command==SqlCommand::AlterTable || command==SqlCommand::CreateTable ||
                    command==SqlCommand::AlterView
        ? parser.parseForBinding(sql) : parser.parse(sql);
    if (!r.success || !r.stmt) {
        std::cout << "SQL syntax error";
        if (!r.error.empty()) std::cout << ": " << r.error;
        std::cout << " (SQLSTATE 42601)" << std::endl;
        return true;
    }
    DdlSourceScope sourceScope(r.stmt.get(),sql);
    return execute(r.stmt, s);
}

// ----------------------------------------------------------------------------
// DDL AST bridge helper (used by main.cpp::execute)
// ----------------------------------------------------------------------------

bool tryDdlBridge(const std::string& sql, dbms::SqlCommand parsedCmd,
                  Session& s, bool& handled, const std::string& rawSql) {
    handled = false;
    switch (parsedCmd) {
        case dbms::SqlCommand::CreateTable:
        case dbms::SqlCommand::DropTable:
        case dbms::SqlCommand::AlterTable:
        case dbms::SqlCommand::CreateIndex:
        case dbms::SqlCommand::CreateFullTextIndex:
        case dbms::SqlCommand::CreateHashIndex:
        case dbms::SqlCommand::DropIndex:
        case dbms::SqlCommand::DropFullTextIndex:
        case dbms::SqlCommand::CreateSequence:
        case dbms::SqlCommand::AlterSequence:
        case dbms::SqlCommand::DropSequence:
        case dbms::SqlCommand::CreateDomain:
        case dbms::SqlCommand::DropDomain:
        case dbms::SqlCommand::CreateType:
        case dbms::SqlCommand::DropType:
        case dbms::SqlCommand::CreateView:
        case dbms::SqlCommand::AlterView:
        case dbms::SqlCommand::DropView:
        case dbms::SqlCommand::CreateTrigger:
        case dbms::SqlCommand::DropTrigger:
        case dbms::SqlCommand::CreateFunction:
        case dbms::SqlCommand::AlterFunction:
        case dbms::SqlCommand::DropFunction:
        case dbms::SqlCommand::CreateProcedure:
        case dbms::SqlCommand::DropProcedure:
        case dbms::SqlCommand::DropRoutine:
        case dbms::SqlCommand::CreatePolicy:
        case dbms::SqlCommand::CreateMaterializedView:
        case dbms::SqlCommand::RefreshMaterializedView:
        case dbms::SqlCommand::DropMaterializedView:
        case dbms::SqlCommand::CreateDatabase:
        case dbms::SqlCommand::DropDatabase:
        case dbms::SqlCommand::CreateSchema:
        case dbms::SqlCommand::DropSchema:
        case dbms::SqlCommand::AlterSchema:
        case dbms::SqlCommand::CreateCollation:
        case dbms::SqlCommand::DropCollation:
        case dbms::SqlCommand::CreateRole:
        case dbms::SqlCommand::CreateUser:
        case dbms::SqlCommand::AlterRole:
        case dbms::SqlCommand::AlterUser:
        case dbms::SqlCommand::AlterDefaultPrivileges:
        case dbms::SqlCommand::Truncate:
        case dbms::SqlCommand::DropRole:
        case dbms::SqlCommand::DropUser:
        case dbms::SqlCommand::Comment:
            handled = true;
            break;
        default:
            return false;
    }

    // The main dispatcher normalizes SQL before routing. Authentication DDL
    // must receive the original statement so password literals retain case.
    const bool authDdl = parsedCmd == dbms::SqlCommand::CreateRole ||
                         parsedCmd == dbms::SqlCommand::CreateUser ||
                         parsedCmd == dbms::SqlCommand::AlterRole ||
                         parsedCmd == dbms::SqlCommand::AlterUser ||
                         parsedCmd == dbms::SqlCommand::DropRole ||
                         parsedCmd == dbms::SqlCommand::DropUser;
    const bool preservesLiteralText =
        authDdl || parsedCmd == dbms::SqlCommand::Comment ||
        parsedCmd == dbms::SqlCommand::CreateFunction ||
        parsedCmd == dbms::SqlCommand::AlterFunction ||
        parsedCmd == dbms::SqlCommand::DropFunction ||
        parsedCmd == dbms::SqlCommand::CreateProcedure ||
        parsedCmd == dbms::SqlCommand::DropProcedure ||
        parsedCmd == dbms::SqlCommand::DropRoutine ||
        parsedCmd == dbms::SqlCommand::CreateView ||
        parsedCmd == dbms::SqlCommand::AlterView ||
        parsedCmd == dbms::SqlCommand::AlterSchema ||
        parsedCmd == dbms::SqlCommand::AlterTable ||
        parsedCmd == dbms::SqlCommand::CreateTable;
    const std::string& parseInput = preservesLiteralText && !rawSql.empty()
        ? rawSql : sql;
    dbms::SQLParser parser;
    dbms::ParseResult r = parsedCmd==dbms::SqlCommand::AlterTable || parsedCmd==dbms::SqlCommand::CreateTable
        ? parser.parseForBinding(parseInput) : parser.parse(parseInput);
    if (!r.success || !r.stmt) {
        // A bridge-owned command must fail closed. Falling back after a parse
        // error can execute a different legacy interpretation.
        handled = true;
        std::cout << "SQL syntax error";
        if (!r.error.empty()) std::cout << ": " << r.error;
        std::cout << " (SQLSTATE 42601)" << std::endl;
        return true;
    }
    // A trigger predicate is stored SQL, parsed again against OLD/NEW when a
    // row is changed. The frontend's legacy CASE rewrite creates pseudo-
    // tokens that are not SQL operators. Keep its normalized trigger name
    // and action for compatibility, but save the predicate from original SQL.
    if (parsedCmd == dbms::SqlCommand::CreateTrigger && !rawSql.empty() && rawSql != parseInput) {
        auto* trigger = dynamic_cast<dbms::CreateTriggerStmt*>(r.stmt.get());
        if (trigger && trigger->whenCondition) {
            auto original = parser.parse(rawSql);
            auto* originalTrigger = dynamic_cast<dbms::CreateTriggerStmt*>(original.stmt.get());
            if (!original.success || !originalTrigger || !originalTrigger->whenCondition) {
                std::cout << "SQL syntax error in CREATE TRIGGER condition (SQLSTATE 42601)" << std::endl;
                return true;
            }
            trigger->whenCondition = std::move(originalTrigger->whenCondition);
        }
    }
    if (r.stmt->command == dbms::SqlCommand::AlterView &&
        dbms::isExtendedCompatMode(s.compatibilityMode)) {
        const auto* view = dynamic_cast<const dbms::AlterObjectStmt*>(r.stmt.get());
        const auto words = view ? dbms::SQLParser::tokenize(view->subCommand)
                                : std::vector<std::string>{};
        CatalogManager::QualifiedName target;
        // Extended mode also has an older cross-database command. An actual
        // namespace in the current database takes precedence over that name.
        if (view && !view->ifExists && !s.currentDB.empty() && words.size() == 3 &&
            toLower(words[0]) == "set" && toLower(words[1]) == "schema" &&
            CatalogManager::parseQualifiedName(words[2], target) && target.schema.empty() &&
            g_engine.databaseExists(target.name) && g_engine.databaseExists(s.currentDB) &&
            !g_engine.catalogService().get(s.currentDB).getNamespaceByName(target.name)) {
            handled = false;
            return false;
        }
    }
    if (parsedCmd == dbms::SqlCommand::AlterTable && r.stmt->command != dbms::SqlCommand::AlterView) {
        const auto* alter = dynamic_cast<const dbms::AlterTableStmt*>(r.stmt.get());
        bool supported = alter && !alter->subCommands.empty();
        if (supported) {
            for (const auto& sub : alter->subCommands) {
                switch (sub.action) {
                    case dbms::AlterTableStmt::Action::AddColumn:
                    case dbms::AlterTableStmt::Action::DropColumn:
                    case dbms::AlterTableStmt::Action::AlterColumn:
                    case dbms::AlterTableStmt::Action::RenameColumn:
                    case dbms::AlterTableStmt::Action::RenameConstraint:
                    case dbms::AlterTableStmt::Action::RenameTable:
                    case dbms::AlterTableStmt::Action::SetSchema:
                    case dbms::AlterTableStmt::Action::SetTablespace:
                    case dbms::AlterTableStmt::Action::AddConstraint:
                    case dbms::AlterTableStmt::Action::DropConstraint:
                    case dbms::AlterTableStmt::Action::SetOptions:
                    case dbms::AlterTableStmt::Action::ResetOptions:
                    case dbms::AlterTableStmt::Action::SetLogged:
                    case dbms::AlterTableStmt::Action::SetUnlogged:
                    case dbms::AlterTableStmt::Action::ValidateConstraint:
                    case dbms::AlterTableStmt::Action::AlterConstraint:
                    case dbms::AlterTableStmt::Action::ClusterOn:
                    case dbms::AlterTableStmt::Action::SetWithoutCluster:
                    case dbms::AlterTableStmt::Action::SetReplicaIdentity:
                    case dbms::AlterTableStmt::Action::EnableRowLevelSecurity:
                    case dbms::AlterTableStmt::Action::DisableRowLevelSecurity:
                    case dbms::AlterTableStmt::Action::ForceRowLevelSecurity:
                    case dbms::AlterTableStmt::Action::NoForceRowLevelSecurity:
                    case dbms::AlterTableStmt::Action::EnableTrigger:
                    case dbms::AlterTableStmt::Action::DisableTrigger:
                    case dbms::AlterTableStmt::Action::AttachPartition:
                    case dbms::AlterTableStmt::Action::DetachPartition:
                    case dbms::AlterTableStmt::Action::SetStatistics:
                    case dbms::AlterTableStmt::Action::Inherit:
                    case dbms::AlterTableStmt::Action::NoInherit:
                    case dbms::AlterTableStmt::Action::Owner:
                        break;
                    default:
                        supported = false;
                        break;
                }
                if (!supported) break;
            }
        }
        if (!supported) {
            // Leave the command to main.cpp's still-supported legacy handlers.
            handled = false;
            return false;
        }
    }
    dbms::DdlExecutor ddlExec;
    DdlSourceScope sourceScope(r.stmt.get(),parseInput);
    return ddlExec.execute(r.stmt, s); // false=success, true=error
}

// ----------------------------------------------------------------------------
// Transaction helpers
// ----------------------------------------------------------------------------

bool DdlExecutor::checkDatabaseCommandOutsideTransaction(Session& s) {
    (void)s;
    if (!g_engine.inTransaction()) return true;
    std::cout << "ERROR: CREATE/DROP DATABASE cannot run inside a "
                 "transaction block (SQLSTATE 25001)"
              << std::endl;
    return false;
}

// ALTER TABLE is deliberately executed from the typed AST.  Keep the
// conversion here small and deterministic: the storage engine receives the
// same Column representation used by CREATE TABLE, so ALTER COLUMN TYPE does
// not have a second, subtly different type mapping.
static ColumnDef columnDefFromAlterType(const std::string& name,
                                        const std::string& typeSpec,
                                        bool allowArraySuffix = false) {
    if (allowArraySuffix) {
        // The AST stores a rendered declaration, not a physical type name.
        // Decode it with the same grammar as CREATE/Cast rather than treating
        // INTERVAL SECOND(1) as a user type named "INTERVAL SECOND".
        auto definition = SQLParser::parseTypeSpecification(typeSpec);
        definition.name = name;
        definition.isNull = true;
        return definition;
    }
    ColumnDef cd;
    cd.name = name;
    cd.isNull = true;
    std::string spec = trim(typeSpec);
    // Only callers owning array declarations opt in. Other existing callers
    // (e.g. domains) must not accidentally discard an unsupported suffix.
    // Routine type envelopes retain lexer spacing: INT [ ] is still INT[].
    while (allowArraySuffix && !spec.empty() && spec.back() == ']') {
        const size_t open = spec.find_last_not_of(" \t\r\n", spec.size() - 2);
        if (open == std::string::npos || spec[open] != '[') break;
        cd.isArray = true;
        spec = trim(spec.substr(0, open));
    }
    size_t lp = spec.find('(');
    if (lp == std::string::npos) {
        cd.typeName = trim(spec);
        return cd;
    }
    cd.typeName = trim(spec.substr(0, lp));
    size_t rp = spec.rfind(')');
    std::string mods = spec.substr(lp + 1, (rp == std::string::npos ? spec.size() : rp) - lp - 1);
    std::stringstream ss(mods);
    std::string mod;
    while (std::getline(ss, mod, ',')) {
        mod = trim(mod);
        if (!mod.empty()) cd.typeMods.push_back(mod);
    }
    return cd;
}

static bool alterStatusOk(DBStatus status, const std::string& operation) {
    if (status == DBStatus::OK) return true;
    if (status == DBStatus::FEATURE_NOT_SUPPORTED)
        throw DbError(sqlstateForDBStatus(status), operation + " change is not supported");
    if (status == DBStatus::TABLE_NOT_FOUND) std::cout << "Table not found" << std::endl;
    else if (status == DBStatus::TABLE_ALREADY_EXISTS)
        std::cout << operation << " already exists" << std::endl;
    else if (status == DBStatus::INVALID_VALUE)
        std::cout << operation << " is invalid or does not exist" << std::endl;
    else
        std::cout << operation << " failed" << std::endl;
    return false;
}

static bool updateOwnedSequenceTableNames(
    CatalogManager& catalog, const std::string& dbname, Oid tableOid,
    const std::string& oldTableName, const std::string& newTableName);

static bool updateOwnedSequenceColumnNames(
    CatalogManager& catalog, const std::string& dbname, Oid tableOid,
    int32_t columnNumber, const std::string& tableName,
    const std::string& oldColumnName, const std::string& newColumnName);

static bool dropOwnedSequencesForColumn(
    CatalogManager& catalog, const std::string& dbname,
    const std::string& physicalTableName,
    const std::string& logicalTableName, Oid tableOid,
    int32_t columnNumber, const std::string& columnName, bool cascade,
    std::set<std::string>& droppedSequenceStorageNames,
    StorageEngine& engine = g_engine);

static bool executeSchemaPhysicalDropPlan(
    StorageEngine& engine, CatalogManager& catalog, const std::string& dbname,
    const CatalogManager::DropPlan& catalogPlan, bool cascade,
    const std::vector<std::string>& storageOnlyTables,
    std::set<std::string>& droppedSequenceStorageNames,
    std::string& error);

static bool catalogTableStorageName(const CatalogManager& catalog,
    const PgClassRow& relation, std::string& storageName, std::string& error);

static void dropColumnDependentViews(
    CatalogManager& catalog, const std::string& database, Oid relation,
    int32_t attribute, bool cascade, DdlTransaction& transaction);

using ViewRelationDependencies = std::set<std::pair<Oid, int32_t>>;
using ViewSourceBinding = std::tuple<size_t, size_t, size_t>;
using ViewEditSpan = std::pair<size_t, size_t>;
using ViewSourceRenames = std::map<std::pair<std::string, std::string>,
                                   std::pair<std::string, std::string>>;
struct ViewRenamePlan {
    Oid oid = INVALID_OID;
    std::string name;
    std::string definition;
    std::string query;
    bool changed = false;
    bool materialized = false;
    ViewRelationDependencies dependencies;
    std::vector<ViewSourceBinding> references;
    std::map<size_t, std::set<std::string>> joinKeys;
    QueryRowDescriptor output;
    std::set<Oid> newSequenceDependencies;
};
static std::vector<ViewRenamePlan> planDependentViewRenames(
    CatalogManager& catalog, const std::string& database,
    const PgClassRow& relation, const PgAttributeRow& attribute,
    const std::string& newName);
static std::vector<ViewRenamePlan> planViewSourceRename(
    CatalogManager& catalog, const std::string& database,
    const std::string& oldSchema, const std::string& oldName,
    const std::string& newSchema, const std::string& newName);
static std::vector<ViewRenamePlan> planViewSourceRenames(
    StorageEngine& engine, CatalogManager& catalog, const std::string& database,
    const ViewSourceRenames& renames, const std::set<Oid>& sequences = {});
static void publishDependentViewRenames(
    CatalogManager& catalog, const std::string& database,
    const std::vector<ViewRenamePlan>& plans, DdlTransaction& transaction,
    StorageEngine& engine = g_engine);
static std::vector<ViewRenamePlan> planCompositeFieldViewRenames(
    StorageEngine& engine, CatalogManager& catalog, const std::string& database,
    const CatalogManager::MetadataSnapshot& metadata, Oid recordType, size_t ordinal,
    const std::string& oldName, const std::string& newName);

// Resolve a generation declaration in the normal type namespace, including
// quoted and schema-qualified names. A missing type has no identity yet.
static std::optional<bool> generatedTypeIsUserDefined(const std::string& dbname,
                                                      const std::string& spelling) {
    if (dbname.empty()) return std::nullopt;
    const auto* session = currentSession();
    const auto path = effectiveRelationSearchPath(session);
    if (!path.empty() && path.front() == "pg_catalog") {
        // A built-in found in the first namespace cannot be shadowed.
        try {
            (void)resolveDeclaredTypeName(spelling, nullptr, session);
            return false;
        } catch (const DbError& error) {
            if (error.sqlState() != "42704" && error.sqlState() != "3F000") throw;
        }
    }
    const auto snapshot = g_engine.catalogService().metadataSnapshot(dbname, false);
    try {
        const Oid oid = resolveDeclaredTypeName(spelling, &snapshot, session).typeOid;
        const auto& builtins = CatalogManager::builtinTypeRows();
        return std::none_of(builtins.begin(), builtins.end(),
                                   [oid](const PgTypeRow& type) { return type.oid == oid; });
    } catch (const DbError& error) {
        if (error.sqlState() != "42704" && error.sqlState() != "3F000") throw;
        // Older catalogs may store a composite definition or relation before
        // publishing its pg_type row. Unknown types keep the DDL diagnostic.
        CatalogManager::QualifiedName name;
        if (!CatalogManager::parseQualifiedName(spelling, name, true)) return std::nullopt;
        const auto search = name.schema.empty() ? path : std::vector<std::string>{name.schema};
        for (const auto& schema : search) {
            const auto ns = std::find_if(snapshot.namespaces.begin(), snapshot.namespaces.end(),
                [&](const auto& row) { return row.nspname == schema; });
            if (ns == snapshot.namespaces.end()) continue;
            const auto rel = std::find_if(snapshot.relations.begin(), snapshot.relations.end(),
                [&](const auto& row) { return row.relnamespace == ns->oid && row.relname == name.name; });
            if (rel != snapshot.relations.end() && std::string_view("rpcvmf").find(rel->relkind) != std::string_view::npos) {
                return schema != "pg_catalog";
            }
            if (schema == "public" && g_engine.isCompositeType(dbname, name.name)) {
                return true;
            }
        }
    }
    return std::nullopt;
}

static void checkVirtualColumnType(const std::string& dbname, const std::string& name,
                                   const std::string& spelling) {
    if (generatedTypeIsUserDefined(dbname, spelling).value_or(false))
        throw DbError("0A000", "virtual generated column \"" + name + "\" cannot have a user-defined type");
}

// The evaluator's default of 'v' also covers unclassified builtins. These
// calls have known dependence on the session, clock, or database state.
static bool generationUsesMutableBuiltin(const std::string& name) {
    static const std::set<std::string> mutableBuiltins = {
        "clock_timestamp", "concat", "concat_ws", "currval", "current_database",
        "current_schema", "current_schemas", "current_setting", "gen_random_uuid",
        "lastval", "localtimestamp", "nextval", "now", "pg_backend_pid", "pg_notify",
        "random", "set_config", "setseed", "setval", "statement_timestamp",
        "timeofday", "to_json", "to_jsonb", "transaction_timestamp", "version"
    };
    return dbms::advisoryFunction(name) || mutableBuiltins.count(name) != 0;
}

// Bind only the declaration. The table may not exist yet, and evaluating a
// formula here would run functions or raise data-dependent errors during DDL.
static std::string bindGenerationExpression(const std::string& definition, char kind,
    const std::string& target, const TableSchema& table, const std::string& schema,
    const std::string& relation, const std::string& database) {
    auto expression = GeneratedColumnProgram::parseDefinition(definition);
    std::set<const Expr*> labels;
    std::vector<const ColumnRefExpr*> qualified;
    std::vector<std::pair<const Expr*, std::string>> casts;
    std::vector<const BinaryOpExpr*> comparisons;
    std::optional<ExprEvaluator> resolver;
    bool generatedInput = false, customInput = false, mutableCall = false;
    const auto bindType = [&](const std::string& type) {
        const auto user = generatedTypeIsUserDefined(database, type);
        if (!user) throw DbError("42704", "type \"" + type + "\" does not exist");
        customInput |= *user;
    };
    const auto baseType = [&](std::string type) {
        if (type.find('.') != std::string::npos) {
            const auto domain = g_engine.resolveDomainAncestry(database, type);
            if (!domain.name.empty()) type = domain.baseType;
        }
        return ExprHelper::canonicalResultTypeName(type);
    };
    const auto inputType = [&](const Expr* input) {
        return baseType(ExprHelper::inferParsedInputType(input, {}, database, &g_engine,
                                                       resolver ? &*resolver : nullptr));
    };
    view_write::visitExpression(expression.get(), [&](const Expr& node) {
        if (const auto* ref = dynamic_cast<const ColumnRefExpr*>(&node)) {
            if (labels.count(ref)) return;
            if (ref->table.empty() && ref->schema.empty() && ref->column == "system_user" &&
                ref->sourceBegin < ref->sourceEnd && ref->sourceEnd <= definition.size() &&
                toLower(definition.substr(ref->sourceBegin, ref->sourceEnd - ref->sourceBegin)) == "system_user") {
                mutableCall = true;
                return;
            }
            const bool temporaryAlias = ref->schema == "pg_temp" &&
                schema == activeTemporarySchema(currentSession());
            if ((!ref->table.empty() && ref->table != relation) ||
                (!ref->schema.empty() && ref->schema != schema && !temporaryAlias))
                throw DbError("42P01", "missing FROM-clause entry for table \"" + ref->table + "\"");
            if (!ref->table.empty()) qualified.push_back(ref);
            const auto field = std::find_if(table.cols.begin(), table.cols.end(),
                [&](const Column& column) { return column.dataName == ref->column; });
            if (ref->isWildcard || ref->column == target ||
                (field == table.cols.end() && ref->table.empty() && ref->column == relation)) {
                generatedInput = true;
                return;
            }
            if (field == table.cols.end()) {
                if (ref->column == "tableoid") return;
                if (system_attributes::reserved(ref->column))
                    throw DbError("42P10", "cannot use system column in column generation expression");
                throw DbError("42703", "column \"" + ref->column + "\" does not exist");
            }
            generatedInput |= field->generatedKind != 0;
            customInput |= !field->domainName.empty() || !field->enumValues.empty();
            if (kind == 'v' && !customInput && !mapBuiltinTypeNameToOid(field->dataType))
                customInput = generatedTypeIsUserDefined(database, field->dataType).value_or(false);
            std::string type = field->domainName.empty()
                ? ExprHelper::canonicalResultTypeName(field->dataType) : field->domainName;
            if (field->domainName.empty() && field->isArray && !common_type_detail::array(type))
                type += "[]";
            // All nodes belong to this fresh parse. Supply actual column types
            // before resolving an overloaded function on its arguments.
            const_cast<ColumnRefExpr*>(ref)->binding = QueryColumnBinding{0, 0,
                static_cast<size_t>(field - table.cols.begin()), std::move(type)};
        } else if (const auto* value = dynamic_cast<const LiteralExpr*>(&node)) {
            if (value->parenthesizedQuery() || value->arraySubquery)
                throw DbError("0A000", "cannot use subquery in column generation expression");
            if (!value->typeName.empty()) bindType(value->typeName);
        } else if (const auto* cast = dynamic_cast<const CastExpr*>(&node)) {
            bindType(cast->typeName);
            casts.emplace_back(cast->operand.get(), cast->typeName);
        } else if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(&node)) {
            if (isTimestampComparisonOperator(binary->op))
                comparisons.push_back(binary);
            if (binary->op == "::")
                if (const auto* t = dynamic_cast<const LiteralExpr*>(binary->right.get())) {
                    bindType(t->value);
                    casts.emplace_back(binary->left.get(), t->value);
                }
        } else if (const auto* parameter = dynamic_cast<const ParameterExpr*>(&node)) {
            throw DbError("42P02", "there is no parameter " + parameter->toString());
        } else if (const auto* call = dynamic_cast<const FunctionCallExpr*>(&node)) {
            if (call->schema.empty() && toLower(call->funcName) == "extract" && !call->args.empty()) {
                const auto* field = dynamic_cast<const ColumnRefExpr*>(call->args.front().get());
                if (field && field->schema.empty() && field->table.empty()) labels.insert(field);
            }
        }
    }, [&](const FunctionCallExpr& call) {
        if (call.sqlValue != FunctionCallExpr::SqlValue::None) {
            mutableCall = true;
            return;
        }
        validateColumnFunction(call, database, resolver, "column generation");
        if (!resolver) { resolver.emplace(); resolver->setCurrentDB(database); }
        std::string identity;
        try {
            identity = resolver->scalarFunctionIdentity(&call, &g_engine);
        } catch (const DbError& error) {
            if (error.sqlState() != "42883" || call.args.size() != 1 || !call.namedArgs.empty())
                throw;
            const auto type = generatedTypeIsUserDefined(database,
                call.schema.empty() ? call.funcName : call.schema + "." + call.funcName);
            if (!type) throw;
            customInput |= *type;
            return;
        }
        if (identity.rfind("stored", 0) == 0) {
            customInput = true;
        } else if (identity.rfind("builtin", 0) == 0) {
            CatalogManager::QualifiedName name;
            if (!CatalogManager::parseQualifiedName(call.funcName, name, true)) return;
            mutableCall |= generationUsesMutableBuiltin(name.name);
            if (name.name == "date_trunc") {
                mutableCall |= resolver->scalarFunctionVolatility(&call, &g_engine) != 'i';
                if (call.args.size() == 3)
                    mutableCall |= timestampCastUsesSessionSettings(inputType(call.args[1].get()), "timestamptz");
            }
            if ((name.name == "extract" || name.name == "date_part") && call.args.size() == 2) {
                const auto input = ExprHelper::canonicalResultTypeName(ExprHelper::inferParsedInputType(
                    call.args[1].get(), {}, database, &g_engine, &*resolver));
                mutableCall |= input == "timestamp with time zone" || input == "timestamptz";
            }
        }
    });
    if (generatedInput) throw DbError("42P17", "a generated column cannot reference a generated column or its own row");
    const bool timeZoneComparison = std::any_of(comparisons.begin(), comparisons.end(), [&](const auto* comparison) {
        const auto left = inputType(comparison->left.get()), right = inputType(comparison->right.get());
        return left != "unknown" && right != "unknown" && timestampComparisonUsesSessionSettings(left, right);
    });
    if (mutableCall || timeZoneComparison || std::any_of(casts.begin(), casts.end(), [&](const auto& cast) {
            return timestampCastUsesSessionSettings(inputType(cast.first), baseType(cast.second));
        })) throw DbError("42P17", "generation expression is not immutable");
    if (kind == 'v' && customInput)
        throw DbError("0A000", "virtual generated column cannot use a user-defined function or type");

    // This is a reference to a field of the current row. Persist the field
    // without the source qualifier so LIKE and INHERITS can reuse the formula.
    if (qualified.empty()) return definition;
    std::sort(qualified.begin(), qualified.end(), [](const auto* a, const auto* b) {
        return a->sourceBegin > b->sourceBegin;
    });
    std::string bound = definition;
    auto previous = definition.size();
    for (const auto* ref : qualified) {
        if (ref->sourceBegin >= ref->sourceEnd || ref->sourceEnd > previous)
            throw DbError("XX000", "generation column reference lost its source position");
        bound.replace(ref->sourceBegin, ref->sourceEnd - ref->sourceBegin,
                      SQLParser::quoteIdentifier(ref->column));
        previous = ref->sourceBegin;
    }
    return bound;
}

static bool generatedVirtualName(const TableSchema& table,const std::string& name) {
    for(size_t i=0;i<table.len();++i)if(table.cols[i].dataName==name)return table.cols[i].generatedKind=='v';
    return false;
}
static bool generatedVirtualReference(const Expr* expression,const TableSchema& table) {
    if(!expression || expression->preparedSubquery)return false;
    if(const auto* column=dynamic_cast<const ColumnRefExpr*>(expression)) {
        const auto name=[](const std::string& spelling) {
            if(spelling.size()>=2 && spelling.front()=='"' && spelling.back()=='"') {
                std::string decoded;for(size_t i=1;i+1<spelling.size();++i) {
                    decoded+=spelling[i];if(spelling[i]=='"' && i+2<spelling.size() && spelling[i+1]=='"')++i;
                }return decoded;
            }return SQLParser::toLower(spelling);
        };
        const auto actual=CatalogService::logicalName(table.tablename);
        if(!column->table.empty() && name(column->table)!=actual.name)return false;
        if(!column->schema.empty() && name(column->schema)!=(actual.schema.empty()?"public":actual.schema))return false;
        return generatedVirtualName(table,name(column->column));
    }
    if(const auto* node=dynamic_cast<const BinaryOpExpr*>(expression))return generatedVirtualReference(node->left.get(),table) ||
        ((node->op!="::" && node->op!="COLLATE") && generatedVirtualReference(node->right.get(),table));
    if(const auto* node=dynamic_cast<const UnaryOpExpr*>(expression))return generatedVirtualReference(node->operand.get(),table);
    if(const auto* node=dynamic_cast<const CastExpr*>(expression))return generatedVirtualReference(node->operand.get(),table);
    if(const auto* node=dynamic_cast<const CaseExpr*>(expression)) {
        if(generatedVirtualReference(node->switchExpr.get(),table) || generatedVirtualReference(node->elseExpr.get(),table))return true;
        for(const auto& arm:node->whenClauses)if(generatedVirtualReference(arm.first.get(),table) || generatedVirtualReference(arm.second.get(),table))return true;
    } else if(const auto* node=dynamic_cast<const FunctionCallExpr*>(expression)) {
        for(size_t i=0;i<node->args.size();++i) {
            if(i==0 && node->schema.empty() && SQLParser::toLower(node->funcName)=="extract")
                if(const auto* field=dynamic_cast<const ColumnRefExpr*>(node->args[i].get());field && field->schema.empty() && field->table.empty())continue;
            if(generatedVirtualReference(node->args[i].get(),table))return true;
        }
        for(const auto& argument:node->namedArgs)if(generatedVirtualReference(argument.value.get(),table))return true;
        if(generatedVirtualReference(node->filter.get(),table))return true;
        for(const auto& key:node->aggregateOrderKeys)if(generatedVirtualReference(key.expr.get(),table))return true;
    } else if(const auto* node=dynamic_cast<const ArrayExpr*>(expression)) {
        for(const auto& value:node->elements)if(generatedVirtualReference(value.get(),table))return true;
    } else if(const auto* node=dynamic_cast<const RowExpr*>(expression)) {
        for(const auto& value:node->elements)if(generatedVirtualReference(value.get(),table))return true;
    } else if(const auto* node=dynamic_cast<const QuantifiedComparisonExpr*>(expression))return
        generatedVirtualReference(node->left.get(),table) || generatedVirtualReference(node->right.get(),table);
    return false;
}
static void rejectVirtualKey(const TableSchema& table,const std::vector<std::string>& columns,const char* role) {
    for(const auto& name:columns)if(generatedVirtualName(table,name))
        throw DbError("0A000",std::string(role)+" on virtual generated columns are not supported");
}

// Resolve table-level index keys in declaration order before CREATE or ALTER
// publishes anything. The storage API's INVALID_VALUE loses the SQLSTATE.
static std::vector<size_t> resolveIndexKeyColumns(const TableSchema& table,
        const std::vector<std::string>& names, const std::string& kind) {
    std::vector<size_t> indices;
    for (const auto& name : names) {
        size_t index = 0;
        while (index < table.len() && table.cols[index].dataName != name) ++index;
        if (index == table.len())
            throw DbError("42703", "column \"" + name + "\" named in key does not exist");
        if (std::find(indices.begin(), indices.end(), index) != indices.end())
            throw DbError("42701", "column \"" + name + "\" appears twice in " + kind + " constraint");
        indices.push_back(index);
    }
    return indices;
}

struct PendingIdentitySequence {
    std::string column;
    uint32_t oid = 0;
};
static PendingIdentitySequence createIdentityColumnSequence(
    Session&, DdlTransaction&, CatalogManager&, const std::string&, const std::string&,
    Column&, const std::vector<std::pair<std::string, std::string>>&,
    const SequenceInfo* copied = nullptr, bool tableUnlogged = false);
static void attachIdentityColumnSequences(CatalogManager&, Oid,
    const std::vector<PendingIdentitySequence>&);

// Use the resolved storage target, including inherited and cascading
// targets. A different table of the same name must remain usable.
static void checkPortalUse(const Session& session, const std::string& physical,
                           const char* operation) {
    if (!PortalRelations::active()) return;
    const auto catalog = g_engine.catalogService().acquire(session.currentDB);
    const auto check = [&](const std::string& storage, bool inherited) {
        auto candidate = CatalogService::logicalName(storage);
        // The physical separator is also legal in a public table name.
        if (!candidate.schema.empty()) {
            const auto publicSchema = catalog->getNamespaceByName("public");
            if (publicSchema && catalog->getClassByName(storage, publicSchema->oid))
                candidate = {"public", storage};
        }
        const auto ns = catalog->getNamespaceByName(candidate.schema.empty() ? "public" : candidate.schema);
        if (!ns) return;
        const auto table = catalog->getClassByName(candidate.name, ns->oid);
        if (table && PortalRelations::contains(table->oid, inherited))
            throw DbError("55006", std::string("cannot ") + operation + " \"" + candidate.name +
                "\" because it is being used by active queries in this session");
    };
    check(physical, false);
    // Scanning a parent opens its descendants unless ONLY was specified.
    // Walk upwards at DDL time, never on the hot point-lookup path.
    auto reverse = inheritance_graph::read(g_engine.dbPath(session.currentDB) / ".inherits");
    for (auto& edge : reverse.edges) std::swap(edge.parent, edge.child);
    std::set<std::string> ancestors;
    InheritanceTraversal(reverse).includeDescendants(physical, ancestors);
    for (const auto& parent : ancestors) check(parent, true);
}

bool DdlExecutor::executeAlterTable(const AlterTableStmt* stmt, Session& s) {
    if (!stmt) return true;
    if (!checkDB(s)) return true;
    if (stmt->tableName.empty() || stmt->subCommands.empty()) {
        std::cout << "SQL syntax error: ALTER TABLE requires a subcommand" << std::endl;
        return true;
    }

    const bool ownerOnly = std::all_of(
        stmt->subCommands.begin(), stmt->subCommands.end(),
        [](const auto& sub) { return sub.action == AlterTableStmt::Action::Owner; });
    if (!ownerOnly && !checkAdmin(s)) return true;

    const bool standaloneRename = stmt->subCommands.size() == 1 &&
        stmt->subCommands.front().action == AlterTableStmt::Action::RenameTable;
    // Reject unsupported actions before deciding that a missing table can
    // skip the statement.
    for (const auto& sub : stmt->subCommands) {
        switch (sub.action) {
            case AlterTableStmt::Action::AddColumn:
            case AlterTableStmt::Action::DropColumn:
            case AlterTableStmt::Action::AlterColumn:
            case AlterTableStmt::Action::RenameColumn:
            case AlterTableStmt::Action::RenameConstraint:
            case AlterTableStmt::Action::RenameTable:
            case AlterTableStmt::Action::SetSchema:
            case AlterTableStmt::Action::SetTablespace:
            case AlterTableStmt::Action::AddConstraint:
            case AlterTableStmt::Action::DropConstraint:
            case AlterTableStmt::Action::SetOptions:
            case AlterTableStmt::Action::ResetOptions:
            case AlterTableStmt::Action::SetLogged:
            case AlterTableStmt::Action::SetUnlogged:
            case AlterTableStmt::Action::ValidateConstraint:
            case AlterTableStmt::Action::AlterConstraint:
            case AlterTableStmt::Action::ClusterOn:
            case AlterTableStmt::Action::SetWithoutCluster:
            case AlterTableStmt::Action::SetReplicaIdentity:
            case AlterTableStmt::Action::EnableRowLevelSecurity:
            case AlterTableStmt::Action::DisableRowLevelSecurity:
            case AlterTableStmt::Action::ForceRowLevelSecurity:
            case AlterTableStmt::Action::NoForceRowLevelSecurity:
            case AlterTableStmt::Action::EnableTrigger:
            case AlterTableStmt::Action::DisableTrigger:
            case AlterTableStmt::Action::AttachPartition:
            case AlterTableStmt::Action::DetachPartition:
            case AlterTableStmt::Action::SetStatistics:
            case AlterTableStmt::Action::Inherit:
            case AlterTableStmt::Action::NoInherit:
            case AlterTableStmt::Action::Owner:
                break;
            default:
                std::cout << "ALTER TABLE subcommand is not supported by the AST executor" << std::endl;
                return true;
        }
    }

    CatalogManager::QualifiedName requestedName;
    if (!CatalogManager::parseQualifiedName(stmt->tableName, requestedName)) {
        std::cout << "ERROR: invalid table name (SQLSTATE 42601)" << std::endl;
        return true;
    }

    std::string tableName;
    const bool checkSource = standaloneRename || stmt->ifExists;
    const auto validatesBeforeSnapshot = [](const auto& sub) {
        return sub.action == AlterTableStmt::Action::AlterColumn &&
            (sub.defaultValue || sub.dropDefault || sub.generationExpression);
    };
    const bool changesOnlyColumnDefaultsOrAdds = std::all_of(
        stmt->subCommands.begin(), stmt->subCommands.end(), [&](const auto& sub) {
            return sub.action == AlterTableStmt::Action::AddColumn ||
                   validatesBeforeSnapshot(sub);
        });
    enum class Source { Found, Missing, Error };
    const auto resolveSource = [&]() {
        try {
            if (!checkSource) {
                tableName = resolveTableName(s, stmt->tableName);
                return Source::Found;
            }
            auto& catalog = g_engine.catalogService().get(s.currentDB);
            const std::string schema = requestedName.schema == "pg_temp"
                ? sessionTempSchemaName(s) : requestedName.schema;
            const auto nameSpace = schema.empty()
                ? std::nullopt : catalog.getNamespaceByName(schema);
            const auto source = schema.empty()
                ? catalog.resolveRelationSnapshot(stmt->tableName, effectiveRelationSearchPath(&s))
                : (nameSpace ? catalog.getClassByName(requestedName.name, nameSpace->oid)
                             : std::nullopt);
            const auto wrongKind = [&]() {
                if (standaloneRename)
                    throw DbError("0A000", "ALTER TABLE RENAME requires a table");
                throw DbError("42809", "\"" + requestedName.name + "\" is not a table");
            };
            if (source && source->relkind != 'r' && source->relkind != 'p')
                wrongKind();
            tableName = resolveTableName(s, stmt->tableName);
            if (g_engine.viewExists(s.currentDB, tableName)) wrongKind();
            if (g_engine.tableExists(s.currentDB, tableName)) return Source::Found;
            if (source) throw DbError("58030", "relation storage is missing");
            if (stmt->ifExists) return Source::Missing;
            const bool ownTemporarySchema =
                requestedName.schema == "pg_temp" && s.tempNamespaceCreated;
            if (!schema.empty() && !nameSpace && !ownTemporarySchema &&
                !g_engine.schemaExists(s.currentDB, requestedName.schema))
                throw DbError("3F000", "schema \"" + requestedName.schema + "\" does not exist");
            const auto missingName = requestedName.schema.empty()
                ? requestedName.name : requestedName.schema + "." + requestedName.name;
            throw DbError("42P01", "relation \"" + missingName + "\" does not exist");
        } catch (const DbError& error) {
            std::cout << "ERROR: " << error.what()
                      << " (SQLSTATE " << error.sqlState() << ")" << std::endl;
        } catch (const std::exception& error) {
            std::cout << "ALTER TABLE catalog lookup failed: " << error.what() << std::endl;
        }
        return Source::Error;
    };
    const auto skipMissing = [&]() {
        emitNotice("relation \"" + requestedName.name + "\" does not exist, skipping");
        std::cout << "ALTER TABLE succeeded" << std::endl;
        return false;
    };

    // A missing IF EXISTS target inside a transaction needs no DDL ownership.
    // Resolve existing targets again after taking the exclusive lock.
    if ((!checkSource && !changesOnlyColumnDefaultsOrAdds) || (stmt->ifExists && g_engine.inTransaction())) {
        const auto source = resolveSource();
        if (source == Source::Missing) return skipMissing();
        if (source == Source::Error) return true;
    }
    const bool standaloneColumnChange = !g_engine.inTransaction() && stmt->subCommands.size() == 1;
    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    const bool validateUnderLock = checkSource || changesOnlyColumnDefaultsOrAdds;
    if (!txn.begin(validateUnderLock ? DdlTransaction::SnapshotTiming::BeforeChange
                                    : DdlTransaction::SnapshotTiming::AtBegin)) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }
    if (validateUnderLock) {
        const auto source = resolveSource();
        if (source == Source::Error) return true;
        if (source == Source::Missing) {
            if (!txn.commit()) return true;
            return skipMissing();
        }
        if (!standaloneRename && !changesOnlyColumnDefaultsOrAdds && !txn.prepareSnapshot()) {
            std::cout << "DDL transaction begin failed" << std::endl;
            return true;
        }
    }
    // Standalone renames and SET SCHEMA do not rewrite the underlying scan.
    using Action = AlterTableStmt::Action;
    const auto action = stmt->subCommands.front().action;
    if (stmt->subCommands.size() != 1 ||
        (action != Action::RenameColumn && action != Action::RenameTable &&
         action != Action::RenameConstraint && action != Action::SetSchema)) {
        checkPortalUse(s, tableName, "ALTER TABLE");
        if (PortalRelations::active() && !stmt->only && std::any_of(stmt->subCommands.begin(),
            stmt->subCommands.end(), [](const auto& sub) {
                return sub.action == Action::AddColumn || sub.action == Action::DropColumn ||
                       sub.action == Action::AlterColumn;
            })) {
            std::set<std::string> descendants;
            InheritanceTraversal(inheritance_graph::read(g_engine.dbPath(s.currentDB) / ".inherits"))
                .includeDescendants(tableName, descendants);
            for (const auto& child : descendants) checkPortalUse(s, child, "ALTER TABLE");
        }
    }
    // A list of ADD/DEFAULT actions needs one image of the state before
    // its first change, including any sequence created for an identity.
    bool snapshotReady = !changesOnlyColumnDefaultsOrAdds;
    const auto prepareColumnChange = [&]() {
        if (snapshotReady) return;
        if (!txn.prepareSnapshot()) throw DbError("58030", "could not prepare ALTER TABLE rollback");
        snapshotReady = true;
    };
    const bool tableIsTemporary = s.tempTables.count(requestedName.name) != 0 &&
        tableName == tempTablePrefix(s, requestedName.name);
    const auto prepareScopedColumnChange = [&](CatalogManager& catalog, const PgClassRow& relation) {
        return standaloneColumnChange && !tableIsTemporary && relation.relkind == 'r' &&
            !relation.relispartition && catalog.hasCompleteColumnDefinitionCatalog() &&
            g_engine.prepareColumnChangeUndo(s.currentDB, tableName);
    };
    std::string pendingTemporaryRename;
    std::set<std::string> droppedOwnedSequenceStorageNames;

    for (const auto& sub : stmt->subCommands) {
        // ADD COLUMN declaration conversion is pure. A rejected declaration
        // must not turn a clean snapshot into a database-wide physical
        // restore; successful earlier actions still keep the snapshot dirty.
        if (sub.action != AlterTableStmt::Action::AddColumn &&
            sub.action != AlterTableStmt::Action::DropColumn &&
            sub.action != AlterTableStmt::Action::RenameColumn &&
            sub.action != AlterTableStmt::Action::RenameTable &&
            !validatesBeforeSnapshot(sub))
            txn.markSnapshotDirty();
        DBStatus status = DBStatus::OK;
        switch (sub.action) {
            case AlterTableStmt::Action::AddColumn: {
                if (sub.colDef.name.empty() || sub.colDef.typeName.empty()) {
                    std::cout << "SQL syntax error: ADD COLUMN requires name and type" << std::endl;
                    return true;
                }
                const auto existing = g_engine.getTableSchema(s.currentDB, tableName);
                if (existing.tablename.empty() && !g_engine.tableExists(s.currentDB, tableName))
                    throw DbError("42P01", "relation \"" + requestedName.name + "\" does not exist");
                const auto& name = sub.colDef.name;
                if (system_attributes::reserved(name))
                    throw DbError("42701", "column name \"" + name + "\" conflicts with a system column name");
                const bool duplicate = std::any_of(existing.cols.begin(), existing.cols.end(),
                    [&](const Column& c) { return c.dataName == name; });
                if (duplicate) {
                    if (!sub.ifNotExists)
                        throw DbError("42701", "column \"" + name + "\" of relation \"" + requestedName.name + "\" already exists");
                    emitDiagnostic({"NOTICE", "42701", "column \"" + name + "\" of relation \"" +
                                    requestedName.name + "\" already exists, skipping"});
                    break;
                }
                Column column;
                std::string typeError;
                if (!columnDefToColumn(sub.colDef, s.currentDB, column, typeError,
                                        s.compatibilityMode)) {
                    std::cout << "Invalid column type: " << typeError << std::endl;
                    return true;
                }
                if (column.generatedKind) {
                    const auto logical = CatalogService::logicalName(tableName);
                    column.generatedExpr = bindGenerationExpression(column.generatedExpr, column.generatedKind, name, existing,
                        tableIsTemporary ? sessionTempSchemaName(s) : logical.schema.empty() ? "public" : logical.schema,
                        requestedName.name, s.currentDB);
                }
                if (!column.defaultValue.empty() && column.defaultOrigin != Column::DefaultOrigin::Domain) {
                    validateColumnDefaultInputs(column.defaultValue, s.currentDB);
                    auto& catalog = g_engine.catalogService().get(s.currentDB);
                    Oid type = column.domainName.empty() ? mapBuiltinTypeNameToOid(column.dataType) : INVALID_OID;
                    if (column.isArray && type) {
                        const auto declaration = catalog.getType(type);
                        if (declaration && declaration->typcategory != 'A') type = declaration->typarray;
                    }
                    column.defaultValue = bindColumnDefault(catalog.metadataSnapshot(false), s.currentDB, column.defaultValue, type, g_engine, &s).expression;
                }
                prepareColumnChange();
                std::vector<PendingIdentitySequence> addedIdentity;
                if (column.identityKind != 0) {
                    auto& catalog = g_engine.catalogService().get(s.currentDB);
                    const auto name = CatalogService::logicalName(tableName);
                    const auto schema = name.schema.empty() ? "public" : name.schema;
                    addedIdentity.push_back(createIdentityColumnSequence(s, txn, catalog,
                        schema, name.name, column, sub.colDef.identityOptions, nullptr, existing.isUnlogged));
                }
                txn.markSnapshotDirty();
                if (column.isArray && column.domainName.empty() && column.enumValues.empty()) {
                    // Reopening a physical array during the rewrite needs its
                    // actual pg_attribute identity. The enclosing DDL lock and
                    // rollback image cover both this declaration and the heap.
                    auto& catalog = g_engine.catalogService().get(s.currentDB);
                    const auto logical = CatalogService::logicalName(tableName);
                    const auto ns = tableIsTemporary ? catalog.getTempNamespace(s.pid)
                        : catalog.getNamespaceByName(logical.schema.empty() ? "public" : logical.schema);
                    const auto relation = ns ? catalog.getClassByName(
                        tableIsTemporary ? requestedName.name : logical.name, ns->oid) : std::nullopt;
                    if (relation) {
                        auto attributes = catalog.findAttributesByNum(relation->oid);
                        if (attributes.size() >= MAX_COLUMNS)
                            throw DbError("54011", "too many columns, including dropped columns");
                        attributes.push_back(catalogAttributeForColumn(catalog, relation->oid,
                            ns->oid, column, attributes.size()));
                        if (!catalog.replaceAttributes(relation->oid, attributes) || !catalog.persistAll())
                            throw DbError("58030", "could not publish the array column declaration");
                    }
                }
                {
                    detail::DdlRewriteScope rewriting(txn, g_engine, s.currentDB, tableName);
                    status = g_engine.alterTableAddColumn(s.currentDB, tableName, column);
                }
                if (status == DBStatus::TABLE_ALREADY_EXISTS && sub.ifNotExists) {
                    {
                        std::ostringstream diagnostic;
                        diagnostic << "column already exists, skipping";
                        dbms::emitNotice(diagnostic.str());
                    }
                    break;
                }
                if (status == DBStatus::TABLE_ALREADY_EXISTS) {
                    std::cout << "ERROR: column \"" << sub.colDef.name
                              << "\" of relation \"" << stmt->tableName
                              << "\" already exists (SQLSTATE 42701)"
                              << std::endl;
                    return true;
                }
                if (!alterStatusOk(status, "Column")) return true;
                std::map<std::string, int32_t> declaredVarcharMods;
                int32_t varcharModifier = -1;
                if (declaredColumnTypeMod(sub.colDef, varcharModifier)) {
                    declaredVarcharMods[sub.colDef.name] = varcharModifier;
                }
                if (!synchronizeTableAttributesInCatalog(
                        s.currentDB, tableName, &declaredVarcharMods, g_engine, INVALID_OID, {sub.colDef.name})) {
                    std::cout << "ALTER TABLE ADD COLUMN catalog update failed"
                              << std::endl;
                    return true;
                }
                if (!tableIsTemporary && column.isUnique) synchronizeConstraintIdentities(s.currentDB, tableName);
                if (!addedIdentity.empty()) {
                    auto& catalog = g_engine.catalogService().get(s.currentDB);
                    const auto name = CatalogService::logicalName(tableName);
                    const auto ns = catalog.getNamespaceByName(name.schema.empty() ? "public" : name.schema);
                    const auto relation = ns ? catalog.getClassByName(name.name, ns->oid) : std::nullopt;
                    if (!relation) throw DbError("XX001", "identity owner relation is missing");
                    attachIdentityColumnSequences(catalog, relation->oid, addedIdentity);
                }
                break;
            }
            case AlterTableStmt::Action::DropColumn: {
                if (sub.name.empty()) {
                    std::cout << "SQL syntax error: DROP COLUMN requires a name" << std::endl;
                    return true;
                }
                if (!tableIsTemporary) {
                    bool inherited = false;
                    if (!columnHasInheritanceParents(
                            s.currentDB, tableName, sub.name, inherited)) {
                        return true;
                    }
                    if (inherited) {
                        return rejectDdlCommand("42P16", "cannot drop inherited column \"" + sub.name + "\"");
                    }
                }
                // Resolve column dependencies before clearing comments or
                // rewriting a single heap row. A view reads columns in its
                // predicates/joins/children as well as its visible output.
                bool droppedIndex = false;
                try {
                    CatalogManager& catalog =
                        g_engine.catalogService().get(s.currentDB);
                    const auto name = CatalogService::logicalName(tableName);
                    const auto relation = catalog.resolveRelationSnapshot(
                        name.name, {name.schema.empty() ? "public" : name.schema});
                    const auto attribute = relation
                        ? catalog.getAttribute(relation->oid, sub.name)
                        : std::nullopt;
                    if (attribute) {
                        dropColumnDependentViews(
                            catalog, s.currentDB, relation->oid, attribute->attnum,
                            sub.options.count("cascade") != 0, txn);
                        if (relation->relhasindex) {
                            txn.markSnapshotDirty();
                            droppedIndex = index_catalog::dropExplicitColumnIndexes(
                                g_engine, s.currentDB, catalog, relation->oid, sub.name);
                        }
                    }
                } catch (const std::exception& error) {
                    std::cout << "ALTER TABLE DROP COLUMN: " << error.what()
                              << std::endl;
                    return true;
                }
                txn.markSnapshotDirty();
                if (!g_engine.getColumnComment(
                         s.currentDB, tableName, sub.name).empty() &&
                    g_engine.commentOnColumn(
                        s.currentDB, tableName, sub.name, "") !=
                        DBStatus::OK) {
                    std::cout << "ALTER TABLE DROP COLUMN comment cleanup failed"
                              << std::endl;
                    return true;
                }
                {
                    detail::DdlRewriteScope rewriting(txn, g_engine, s.currentDB, tableName);
                    status = g_engine.alterTableDropColumn(s.currentDB, tableName, sub.name);
                }
                if (status == DBStatus::INVALID_VALUE) {
                    const TableSchema currentSchema =
                        g_engine.getTableSchema(s.currentDB, tableName);
                    bool columnExists = false;
                    for (size_t i = 0; i < currentSchema.len(); ++i) {
                        if (currentSchema.cols[i].dataName == sub.name) {
                            columnExists = true;
                            break;
                        }
                    }
                    if (!columnExists) {
                        if (sub.ifExists) {
                            {
                                std::ostringstream diagnostic;
                                diagnostic << "column does not exist, skipping";
                                dbms::emitNotice(diagnostic.str());
                            }
                            break;
                        }
                        std::cout << "ERROR: column \"" << sub.name
                                  << "\" of relation \"" << stmt->tableName
                                  << "\" does not exist (SQLSTATE 42703)"
                                  << std::endl;
                        return true;
                    }
                }
                if (!alterStatusOk(status, "Column")) return true;
                {
                    try {
                        CatalogManager& catalog =
                            g_engine.catalogService().get(s.currentDB);
                        const auto qualifiedName =
                            CatalogService::logicalName(tableName);
                        const std::string schemaName =
                            qualifiedName.schema.empty()
                                ? "public" : qualifiedName.schema;
                        const auto relation = catalog.resolveRelationSnapshot(
                            qualifiedName.name, {schemaName});
                        const auto droppedAttribute = relation
                            ? catalog.getAttribute(relation->oid, sub.name)
                            : std::nullopt;
                        const int32_t droppedAttributeNumber =
                            droppedAttribute ? droppedAttribute->attnum : 0;
                        if (relation &&
                            (!droppedAttribute ||
                             !dropOwnedSequencesForColumn(
                                 catalog, s.currentDB, tableName,
                                 schemaName == "public"
                                     ? qualifiedName.name
                                     : schemaName + "." + qualifiedName.name,
                                 relation->oid, droppedAttributeNumber,
                                 sub.name,
                                 sub.options.find("cascade") !=
                                     sub.options.end(),
                                 droppedOwnedSequenceStorageNames) ||
                             !catalog.dropColumnMetadata(
                                 relation->oid,
                                 droppedAttributeNumber))) {
                            std::cout
                                << "ALTER TABLE DROP COLUMN has dependent catalog objects"
                                << std::endl;
                            return true;
                        }
                    } catch (const DbError&) {
                        throw;
                    } catch (const std::exception& error) {
                        std::cout << "ALTER TABLE DROP COLUMN catalog cleanup failed: "
                                  << error.what() << std::endl;
                        return true;
                    }
                    if (!synchronizeTableAttributesInCatalog(
                            s.currentDB, tableName)) {
                        std::cout
                            << "ALTER TABLE DROP COLUMN catalog update failed"
                            << std::endl;
                        return true;
                    }
                    if (droppedIndex && !synchronizeTableIndexFlagInCatalog(s.currentDB, tableName)) return true;
                }
                break;
            }
            case AlterTableStmt::Action::RenameColumn: {
                if (sub.name.empty() || sub.newName.empty()) {
                    std::cout << "SQL syntax error: RENAME COLUMN requires two names" << std::endl;
                    return true;
                }
                if (!tableIsTemporary) {
                    bool inherited = false;
                    if (!columnHasInheritanceParents(
                            s.currentDB, tableName, sub.name, inherited)) {
                        return true;
                    }
                    if (inherited) {
                        return rejectDdlCommand("42P16", "cannot rename inherited column \"" + sub.name + "\"");
                    }
                }
                std::vector<ViewRenamePlan> viewRenames;
                try {
                    auto& catalog = g_engine.catalogService().get(s.currentDB);
                    const auto name = CatalogService::logicalName(tableName);
                    const auto relation = catalog.resolveRelationSnapshot(
                        name.name, {name.schema.empty() ? "public" : name.schema});
                    if (relation && sub.name != sub.newName &&
                        !catalog.getAttribute(relation->oid, sub.newName)) {
                        const auto attribute = catalog.getAttribute(relation->oid, sub.name);
                        const auto owner = catalog.getClass(relation->oid);
                        if (attribute && owner)
                            viewRenames = planDependentViewRenames(
                                catalog, s.currentDB, *owner, *attribute, sub.newName);
                    }
                } catch (const DbError& error) {
                    std::cout << "ALTER TABLE RENAME COLUMN: " << error.what()
                              << " (SQLSTATE " << error.sqlState() << ")" << std::endl;
                    return true;
                }
                txn.markSnapshotDirty();
                status = g_engine.alterTableRenameColumn(s.currentDB, tableName,
                                                         sub.name, sub.newName);
                if (status == DBStatus::INVALID_VALUE) {
                    const TableSchema currentSchema =
                        g_engine.getTableSchema(s.currentDB, tableName);
                    bool sourceColumnExists = false;
                    for (size_t i = 0; i < currentSchema.len(); ++i) {
                        if (currentSchema.cols[i].dataName == sub.name) {
                            sourceColumnExists = true;
                            break;
                        }
                    }
                    if (!sourceColumnExists) {
                        if (sub.ifExists) {
                            {
                                std::ostringstream diagnostic;
                                diagnostic << "column does not exist, skipping";
                                dbms::emitNotice(diagnostic.str());
                            }
                            break;
                        }
                        std::cout << "ERROR: column \"" << sub.name
                                  << "\" does not exist (SQLSTATE 42703)"
                                  << std::endl;
                        return true;
                    }
                }
                if (status == DBStatus::TABLE_ALREADY_EXISTS) {
                    std::cout << "ERROR: column \"" << sub.newName
                              << "\" of relation \"" << stmt->tableName
                              << "\" already exists (SQLSTATE 42701)"
                              << std::endl;
                    return true;
                }
                if (!alterStatusOk(status, "Column")) return true;
                {
                    try {
                        dbms::CatalogManager& catalog =
                            g_engine.catalogService().get(s.currentDB);
                        const auto qualifiedName =
                            dbms::CatalogService::logicalName(tableName);
                        const std::string schemaName =
                            qualifiedName.schema.empty()
                                ? "public" : qualifiedName.schema;
                        const auto relation = catalog.resolveRelationSnapshot(
                            qualifiedName.name, {schemaName});
                        if (relation) {
                            const dbms::Oid relationOid = relation->oid;
                            if (!catalog.renameAttribute(
                                    relationOid, sub.name, sub.newName)) {
                                std::cout
                                    << "ALTER TABLE RENAME COLUMN catalog update failed"
                                    << std::endl;
                                return true;
                            }
                            const auto renamedAttribute = catalog.getAttribute(
                                relationOid, sub.newName);
                            index_catalog::synchronizePrimary(g_engine, s.currentDB, catalog, *relation, tableName, true);
                            const std::string logicalTableName =
                                schemaName == "public"
                                    ? qualifiedName.name
                                    : schemaName + "." + qualifiedName.name;
                            if (!renamedAttribute ||
                                !updateOwnedSequenceColumnNames(
                                    catalog, s.currentDB, relationOid,
                                    renamedAttribute->attnum, logicalTableName,
                                    sub.name, sub.newName) ||
                                !catalog.persistAll()) {
                                std::cout
                                    << "ALTER TABLE RENAME COLUMN owned sequence update failed"
                                    << std::endl;
                                return true;
                            }
                        }
                        publishDependentViewRenames(catalog, s.currentDB, viewRenames, txn);
                    } catch (const DbError& error) {
                        std::cout << "ALTER TABLE RENAME COLUMN: " << error.what()
                                  << " (SQLSTATE " << error.sqlState() << ")" << std::endl;
                        return true;
                    } catch (const std::exception& e) {
                        std::cerr
                            << "ALTER TABLE RENAME COLUMN catalog update failed: "
                            << e.what() << std::endl;
                        return true;
                    }
                }
                break;
            }
            case AlterTableStmt::Action::RenameConstraint:
                if (sub.name.empty() || sub.newName.empty()) {
                    std::cout << "SQL syntax error: RENAME CONSTRAINT requires two names" << std::endl;
                    return true;
                }
                status = g_engine.alterTableRenameConstraint(s.currentDB, tableName,
                                                             sub.name, sub.newName);
                if (status == DBStatus::NOT_FOUND && sub.ifExists) {
                    {
                        std::ostringstream diagnostic;
                        diagnostic << "constraint does not exist, skipping";
                        dbms::emitNotice(diagnostic.str());
                    }
                    break;
                }
                if (status == DBStatus::NOT_FOUND) {
                    std::cout << "ERROR: constraint \"" << sub.name
                              << "\" for table \"" << stmt->tableName
                              << "\" does not exist (SQLSTATE 42704)"
                              << std::endl;
                    return true;
                }
                if (status == DBStatus::TABLE_ALREADY_EXISTS) {
                    std::cout << "ERROR: constraint \"" << sub.newName
                              << "\" for relation \"" << stmt->tableName
                              << "\" already exists (SQLSTATE 42710)"
                              << std::endl;
                    return true;
                }
                if (!alterStatusOk(status, "Constraint")) return true;
                if (!tableIsTemporary) {
                    synchronizePrimaryIndex(s.currentDB, tableName);
                    synchronizeConstraintIdentities(s.currentDB, tableName, std::make_pair(sub.name, sub.newName));
                }
                break;
            case AlterTableStmt::Action::RenameTable: {
                if (!standaloneRename || sub.newName.empty() || requestedName.name.empty()) {
                    std::cout << "SQL syntax error: RENAME TO requires a table name" << std::endl;
                    return true;
                }
                const auto qualifiedName = tableIsTemporary
                    ? requestedName : dbms::CatalogService::logicalName(tableName);
                const std::string schemaName = tableIsTemporary
                    ? sessionTempSchemaName(s)
                    : (qualifiedName.schema.empty() ? "public" : qualifiedName.schema);
                std::vector<ViewRenamePlan> viewRenames;
                try {
                    auto& catalog = g_engine.catalogService().get(s.currentDB);
                    const auto nameSpace = catalog.getNamespaceByName(schemaName);
                    const auto relationByName = [&](const std::string& name) {
                        return nameSpace ? catalog.getClassByName(name, nameSpace->oid)
                                         : std::nullopt;
                    };
                    if (relationByName(sub.newName)) {
                        std::cout << "ERROR: relation \"" << sub.newName
                                  << "\" already exists (SQLSTATE 42P07)" << std::endl;
                        return true;
                    }
                    if (!tableIsTemporary && sub.newName != qualifiedName.name)
                        viewRenames = planViewSourceRename(catalog, s.currentDB,
                            schemaName, qualifiedName.name, schemaName, sub.newName);
                } catch (const DbError& error) {
                    std::cout << "ALTER TABLE RENAME: " << error.what()
                              << " (SQLSTATE " << error.sqlState() << ")" << std::endl;
                    return true;
                } catch (const std::exception& error) {
                    std::cout << "ALTER TABLE RENAME catalog lookup failed: "
                              << error.what() << std::endl;
                    return true;
                }
                const std::string physicalNewName = tableIsTemporary
                    ? tempTablePrefix(s, sub.newName)
                    : (qualifiedName.schema.empty()
                           ? sub.newName
                           : qualifiedName.schema + "__" + sub.newName);
                status = g_engine.alterTableRenameTable(
                    s.currentDB, tableName, physicalNewName, [&] {
                        if (!txn.prepareSnapshot())
                            throw DbError("58030", "could not save files before renaming table");
                        txn.markSnapshotDirty();
                    });
                if (status == DBStatus::TABLE_ALREADY_EXISTS) {
                    std::cout << "ERROR: relation \"" << sub.newName
                              << "\" already exists (SQLSTATE 42P07)"
                              << std::endl;
                    return true;
                }
                if (!alterStatusOk(status, "Table")) return true;
                if (tableIsTemporary) {
                    pendingTemporaryRename = sub.newName;
                }
                {
                    try {
                        dbms::CatalogManager& catalog =
                            g_engine.catalogService().get(s.currentDB);
                        const auto nameSpace = catalog.getNamespaceByName(schemaName);
                        const auto relation = nameSpace ? catalog.getClassByName(
                            qualifiedName.name, nameSpace->oid) : std::nullopt;
                        if (relation) {
                            const dbms::Oid relationOid = relation->oid;
                            if (!catalog.renameClass(relationOid, sub.newName)) {
                                std::cout << "ALTER TABLE RENAME catalog update failed"
                                          << std::endl;
                                return true;
                            }
                            const std::string oldLogicalName =
                                schemaName == "public"
                                    ? qualifiedName.name
                                    : schemaName + "." + qualifiedName.name;
                            const std::string newLogicalName =
                                schemaName == "public"
                                    ? sub.newName
                                    : schemaName + "." + sub.newName;
                            if (!updateOwnedSequenceTableNames(
                                    catalog, s.currentDB, relationOid,
                                    oldLogicalName, newLogicalName) ||
                                !catalog.persistAll()) {
                                std::cout
                                    << "ALTER TABLE RENAME owned sequence update failed"
                                    << std::endl;
                                return true;
                            }
                        }
                        publishDependentViewRenames(catalog, s.currentDB, viewRenames, txn);
                    } catch (const DbError& error) {
                        std::cout << "ALTER TABLE RENAME: " << error.what()
                                  << " (SQLSTATE " << error.sqlState() << ")" << std::endl;
                        return true;
                    } catch (const std::exception& e) {
                        std::cerr << "ALTER TABLE RENAME catalog update failed: "
                                  << e.what() << std::endl;
                        return true;
                    }
                }
                break;
            }
            case AlterTableStmt::Action::AlterColumn: {
                if (sub.name.empty()) {
                    std::cout << "SQL syntax error: ALTER COLUMN requires a name" << std::endl;
                    return true;
                }
                std::map<std::string, int32_t> declaredVarcharMods;
                if (!sub.identityAction.empty()) {
                    const auto table = g_engine.getTableSchema(s.currentDB, tableName);
                    auto found = std::find_if(table.cols.begin(), table.cols.end(),
                        [&](const Column& c) { return c.dataName == sub.name; });
                    if (found == table.cols.end()) {
                        std::cout << "ERROR: " << DbError("42703", "column does not exist: " + sub.name).what() << std::endl;
                        return true;
                    }
                    auto& catalog = g_engine.catalogService().get(s.currentDB);
                    const auto name = CatalogService::logicalName(tableName);
                    const auto schema = name.schema.empty() ? "public" : name.schema;
                    const auto ns = catalog.getNamespaceByName(schema);
                    const auto relation = ns ? catalog.getClassByName(name.name, ns->oid) : std::nullopt;
                    if (!relation) throw DbError("XX001", "identity owner relation is missing");
                    uint32_t sequenceOid = 0;
                    if (sub.identityAction == "add") {
                        if (found->identityKind != 0 || found->isNull || !found->defaultValue.empty()) {
                            const auto reason = found->identityKind != 0 ? "column is already an identity column" :
                                found->isNull ? "column must be declared NOT NULL before identity can be added" :
                                "column already has a default value";
                            std::cout << "ERROR: " << DbError("55000", reason).what() << std::endl;
                            return true;
                        }
                        try { (void)identity_sequence::parameters(*found, sub.colDef.identityOptions); }
                        catch (const DbError& error) {
                            std::cout << "ERROR: " << error.what() << std::endl;
                            return true;
                        }
                        auto column = *found;
                        column.identityKind = sub.identityKind; column.isAutoIncrement = true;
                        auto pending = createIdentityColumnSequence(s, txn, catalog, schema, name.name,
                            column, sub.colDef.identityOptions, nullptr, table.isUnlogged);
                        sequenceOid = pending.oid;
                        attachIdentityColumnSequences(catalog, relation->oid, {pending});
                    } else if (sub.identityAction == "set") {
                        const auto reject = [](const std::string& state, const std::string& message) {
                            std::cout << "ERROR: " << DbError(state, message).what() << std::endl;
                            return true;
                        };
                        if (found->identityKind == 0)
                            return reject("55000", "column is not an identity column");
                        bool generated = false;
                        std::vector<std::pair<std::string, std::string>> options;
                        for (const auto& option : sub.colDef.identityOptions) {
                            if (option.first == "generated") {
                                if (generated) return reject("42601", "conflicting or redundant options");
                                generated = true;
                            } else options.push_back(option);
                        }
                        if (options.empty() && sub.identityKind == 0)
                            return reject("42601", "identity alteration requires an option");
                        if (!options.empty()) {
                            // PostgreSQL's ALTER identity grammar accepts these
                            // spellings, but the sequence executor rejects them.
                            // Keep its actual diagnostic classes and validate
                            // all options before changing the mode or sequence.
                            std::set<std::string> seen;
                            for (const auto& option : options) {
                                auto key = option.first;
                                if (key == "sequence_name")
                                    return reject("42601", "invalid sequence option SEQUENCE NAME");
                                if (key == "logged" || key == "unlogged")
                                    return reject("XX000", "option \"" + key + "\" not recognized");
                                if (key == "nominvalue") key = "minvalue";
                                if (key == "nomaxvalue") key = "maxvalue";
                                if (key == "nocycle") key = "cycle";
                                if (!seen.insert(key).second)
                                    return reject("42601", "conflicting or redundant options");
                            }
                            if (found->identitySequenceOid == 0)
                                return reject("0A000", "legacy anonymous identity sequence options require migration");
                            const auto sequence = catalog.getClass(found->identitySequenceOid);
                            const auto sequenceNamespace = sequence
                                ? catalog.getNamespace(sequence->relnamespace) : std::nullopt;
                            if (!sequence || sequence->relkind != 'S' || !sequenceNamespace)
                                throw DbError("XX001", "identity sequence catalog binding is missing");
                            const auto storage = sequenceStorageName(sequenceNamespace->nspname, sequence->relname);
                            SequenceInfo previous;
                            if (g_engine.getSequenceInfo(s.currentDB, storage, previous) != DBStatus::OK)
                                throw DbError("XX001", "identity sequence definition cannot be read");
                            identity_sequence::Options parsed;
                            try { parsed = identity_sequence::parameters(*found, options, &previous); }
                            catch (const DbError& error) { return reject(error.sqlState(), error.message()); }
                            parsed.sequence.restartSpecified = parsed.restartSpecified;
                            parsed.sequence.restartValueSpecified = parsed.restart.has_value();
                            parsed.sequence.restart = parsed.restart.value_or(parsed.sequence.start);
                            const auto altered = g_engine.alterSequence(s.currentDB, storage, parsed.sequence);
                            if (altered != DBStatus::OK)
                                return reject(altered == DBStatus::INVALID_VALUE ? "22023" : sqlstateForDBStatus(altered),
                                              "could not alter identity sequence");
                        }
                        if (sub.identityKind != 0)
                            status = g_engine.alterTableIdentity(s.currentDB, tableName, sub.name,
                                                                "set", sub.identityKind, false);
                        // Even SET GENERATED alone drops this session's unused
                        // numbers. A later rollback restores storage, not this cache.
                        if (status == DBStatus::OK && found->identitySequenceOid)
                            s.sequenceReservations->erase(found->identitySequenceOid);
                    } else if (sub.identityAction == "drop" && found->identitySequenceOid != 0) {
                        const auto sequence = catalog.getClass(found->identitySequenceOid);
                        const auto attribute = catalog.getAttribute(relation->oid, found->dataName);
                        if (!sequence || sequence->relkind != 'S' || !attribute)
                            throw DbError("XX001", "identity sequence or owner attribute is missing");
                        if (!catalog.removeDepend(PgClassOid_Class, sequence->oid, 0,
                                PgClassOid_Class, relation->oid, attribute->attnum))
                            throw DbError("XX001", "identity ownership dependency is missing");
                        DropStmt drop;
                        drop.command = SqlCommand::DropSequence;
                        drop.objectType = "SEQUENCE";
                        drop.objectNames.push_back(g_engine.identitySequenceName(s.currentDB, sequence->oid));
                        if (executeDropSequence(&drop, s)) return true;
                    }
                    if (sub.identityAction != "set")
                        status = g_engine.alterTableIdentity(
                            s.currentDB, tableName, sub.name,
                            sub.identityAction, sub.identityKind,
                            sub.identityIfExists, sequenceOid);
                } else if (sub.generationExpression) {
                    if (!g_engine.tableExists(s.currentDB, tableName))
                        throw DbError("42P01", "relation \"" + requestedName.name + "\" does not exist");
                    if (system_attributes::reserved(sub.name))
                        throw DbError("0A000", "cannot alter system column \"" + sub.name + "\"");
                    const auto table = g_engine.getTableSchema(s.currentDB, tableName);
                    const auto column = std::find_if(table.cols.begin(), table.cols.end(),
                        [&](const Column& field) { return field.dataName == sub.name; });
                    if (column == table.cols.end())
                        throw DbError("42703", "column \"" + sub.name + "\" does not exist");
                    const bool drop = sub.generationExpression->empty();
                    const auto logical = CatalogService::logicalName(tableName);
                    const auto schema = tableIsTemporary ? sessionTempSchemaName(s) :
                        (logical.schema.empty() ? "public" : logical.schema);
                    auto& catalog = g_engine.catalogService().get(s.currentDB);
                    const auto ns = catalog.getNamespaceByName(schema);
                    const auto relation = ns ? catalog.getClassByName(requestedName.name, ns->oid)
                                             : std::nullopt;
                    const auto attribute = relation ? catalog.getAttribute(relation->oid, sub.name)
                                                    : std::nullopt;
                    if (drop && attribute && attribute->attinhcount > 0)
                        throw DbError("42P16", "cannot drop generation expression from inherited column");
                    if ((drop || !stmt->only) && hasStoredInheritanceChildren(s.currentDB, tableName))
                        throw DbError("0A000", "changing generation expressions through a parent table is not supported");
                    if (table.partitionType != TableSchema::PartitionType::None ||
                        (relation && relation->relispartition))
                        throw DbError("0A000", "changing generation expressions on partitions is not supported");
                    if (!column->generatedKind) {
                        const std::string message = "column \"" + sub.name + "\" of relation \"" +
                            requestedName.name + "\" is not a generated column";
                        if (drop && sub.dropExpressionIfExists) {
                            emitDiagnostic({"NOTICE", "55000", message + ", skipping"});
                            break;
                        }
                        throw DbError("55000", message);
                    }
                    if (column->generatedKind == 'v') {
                        if (drop) throw DbError("0A000", "DROP EXPRESSION is not supported for virtual generated columns");
                        if (tableCheckConstraintCount(table) > 0)
                            throw DbError("0A000", "SET EXPRESSION is not supported for virtual generated columns in tables with check constraints");
                        if (!tableIsTemporary && !table.isUnlogged &&
                            PublicationCatalog::instance().publishes(s.currentDB, tableName))
                            throw DbError("0A000", "SET EXPRESSION is not supported for virtual generated columns in published tables");
                    }
                    const auto expression = drop ? std::string{} : bindGenerationExpression(
                        *sub.generationExpression, column->generatedKind, sub.name,
                        table, schema, requestedName.name, s.currentDB);
                    const bool scopedUndo = (drop || column->generatedKind == 'v') && attribute &&
                        prepareScopedColumnChange(catalog, *relation);
                    if (scopedUndo) {
                        status = g_engine.alterTableGenerationExpression(
                            s.currentDB, tableName, sub.name, expression, true);
                    } else {
                        prepareColumnChange();
                        txn.markSnapshotDirty();
                        detail::DdlRewriteScope rewriting(txn, g_engine, s.currentDB, tableName, true);
                        status = g_engine.alterTableGenerationExpression(s.currentDB, tableName, sub.name, expression);
                    }
                    if (status != DBStatus::OK)
                        throw DbError(sqlstateForDBStatus(status), "could not change the generation expression");
                    if (relation && !attribute)
                        throw DbError("XX001", "generation expression has no catalog attribute");
                    if (attribute) {
                        if (drop) {
                            clearColumnDefaultObject(catalog, relation->oid, attribute->attnum, scopedUndo);
                            auto attributes = catalog.findAttributesByNum(relation->oid);
                            auto actual = std::find_if(attributes.begin(), attributes.end(),
                                [&](const PgAttributeRow& row) { return row.attnum == attribute->attnum; });
                            if (actual == attributes.end()) throw DbError("XX001", "generation attribute was lost");
                            actual->attgenerated = 0;
                            if (!catalog.replaceAttributes(relation->oid, attributes))
                                throw DbError("58030", "could not update the generation attribute");
                        } else {
                            PgAttrdefRow row;
                            row.adrelid = relation->oid;
                            row.adnum = attribute->attnum;
                            row.expression = expression;
                            (void)catalog.storeAttrdef(row, {}, true, scopedUndo);
                        }
                        if (!(scopedUndo ? catalog.persistColumnDefinitions() : catalog.persistAll()))
                            throw DbError("58030", "could not publish the generation expression");
                    }
                    break;
                } else if (sub.defaultValue || sub.dropDefault) {
                    auto& catalog = g_engine.catalogService().get(s.currentDB);
                    const auto logical = CatalogService::logicalName(tableName);
                    const auto ns = tableIsTemporary ? catalog.getTempNamespace(s.pid) :
                        catalog.getNamespaceByName(logical.schema.empty() ? "public" : logical.schema);
                    const auto relation = ns ? catalog.getClassByName(
                        tableIsTemporary ? requestedName.name : logical.name, ns->oid) : std::nullopt;
                    const auto attribute = relation ? catalog.getAttribute(relation->oid, sub.name) : std::nullopt;
                    const auto target = "column \"" + sub.name + "\" of relation \"" + requestedName.name + "\"";
                    char identity = 0, generated = 0;
                    if (!relation && !g_engine.tableExists(s.currentDB, tableName))
                        throw DbError("42P01", "relation \"" + requestedName.name + "\" does not exist");
                    if (system_attributes::reserved(sub.name))
                        throw DbError("0A000", "cannot alter system column \"" + sub.name + "\"");
                    if (relation) {
                        if (!attribute || attribute->attisdropped)
                            throw DbError("42703", target + " does not exist");
                        identity = attribute->attidentity;
                        generated = attribute->attgenerated;
                    } else {
                        // Older storage-only tables have no pg_attribute owner.
                        const auto table = g_engine.getTableSchema(s.currentDB, tableName);
                        const auto found = std::find_if(table.cols.begin(), table.cols.end(),
                            [&](const Column& c) { return c.dataName == sub.name; });
                        if (found == table.cols.end()) throw DbError("42703", target + " does not exist");
                        identity = found->identityKind;
                        generated = found->generatedKind;
                    }
                    if (identity) throw DbError("42601", target + " is an identity column");
                    if (generated) throw DbError("42601", target + " is a generated column");

                    std::optional<column_default::Bound> bound;
                    if (sub.defaultValue) {
                        std::string definition;
                        if (ddlSourceIdentity.statement == stmt && ddlSourceIdentity.source) {
                            const auto begin = sub.defaultValue->sourceBegin, end = sub.defaultValue->sourceEnd;
                            if (begin >= end || end > ddlSourceIdentity.source->size())
                                throw DbError("XX000", "ALTER DEFAULT lost its original value-expression span");
                            definition = ddlSourceIdentity.source->substr(begin, end - begin);
                        } else {
                            definition = sub.defaultValue->toString();
                        }
                        validateColumnDefaultInputs(definition, s.currentDB);
                        bound = bindColumnDefault(catalog.metadataSnapshot(false), s.currentDB, definition,
                                                  attribute ? attribute->atttypid : INVALID_OID, g_engine, &s);
                    }
                    const bool drop = !bound || (attribute && omitsNullColumnDefault(catalog, *attribute, *bound));
                    const bool scopedUndo = attribute && prepareScopedColumnChange(catalog, *relation);
                    if (!scopedUndo) {
                        prepareColumnChange();
                        txn.markSnapshotDirty();
                    }
                    status = drop
                        ? g_engine.alterTableDropDefault(s.currentDB, tableName, sub.name)
                        : g_engine.alterTableSetDefault(s.currentDB, tableName, sub.name, bound->expression);
                    if (status == DBStatus::OK && attribute) {
                        if (drop) clearColumnDefaultObject(catalog, relation->oid, attribute->attnum, scopedUndo);
                        else {
                            PgAttrdefRow row; row.adrelid = relation->oid; row.adnum = attribute->attnum;
                            row.expression = bound->expression; row.adbin = bound->adbin;
                            (void)catalog.storeAttrdef(row, bound->references, true, scopedUndo);
                        }
                    }
                    if (scopedUndo) {
                        if (!alterStatusOk(status, "Column")) return true;
                        if (!catalog.persistColumnDefinitions())
                            throw DbError("58030", "could not publish the column default");
                        break;
                    }
                } else if (sub.setNotNull) {
                    status = g_engine.alterTableSetNotNull(s.currentDB, tableName, sub.name);
                } else if (sub.dropNotNull) {
                    status = g_engine.alterTableDropNotNull(s.currentDB, tableName, sub.name);
                } else if (!sub.dataType.empty()) {
                    ColumnDef cd = columnDefFromAlterType(sub.name, sub.dataType, true);
                    if (generatedVirtualName(g_engine.getTableSchema(s.currentDB, tableName), sub.name))
                        checkVirtualColumnType(s.currentDB, sub.name, cd.typeName);
                    Column column;
                    std::string error;
                    if (!columnDefToColumn(cd, s.currentDB, column, error,
                                            s.compatibilityMode)) {
                        std::cout << "Invalid column type: " << error << std::endl;
                        return true;
                    }
                    for (const auto& index : g_engine.getIndexMetadata(s.currentDB, tableName)) {
                        const auto expression = index.isExpression
                            ? timestamp_truncation::IndexExpression::read(index.name) : std::nullopt;
                        if (expression && expression->column == sub.name && !expression->matches(column))
                            throw DbError("0A000", "cannot change the timestamp type used by a date_trunc index");
                    }
                    int32_t varcharModifier = -1;
                    if (declaredColumnTypeMod(cd, varcharModifier)) {
                        declaredVarcharMods[sub.name] = varcharModifier;
                    }
                    {
                        // Check out the writer's catalog while the old heap
                        // schema and its attributes still agree. Bootstrap
                        // validation must never see an in-flight rewrite.
                        (void)g_engine.catalogService().get(s.currentDB);
                        detail::DdlRewriteScope rewriting(txn, g_engine, s.currentDB, tableName, false, [&] {
                            if (!synchronizeTableAttributesInCatalog(s.currentDB, tableName, &declaredVarcharMods,
                                    g_engine, INVALID_OID, {}, AttributeSync::StageRewrite))
                                throw DbError("58030", "could not stage the altered column declaration");
                        });
                        status = g_engine.alterTableAlterColumnType(
                            s.currentDB, tableName, sub.name, column, cd.typeMods);
                    }
                    if (status == DBStatus::DUPLICATE_KEY) {
                        throw DbError("23505", "could not rebuild unique index after altering column \"" +
                            sub.name + "\"");
                    }
                    if (status == DBStatus::STRING_DATA_RIGHT_TRUNCATION) {
                        throw DbError("22001", "value too long for the requested type of column \"" +
                            sub.name + "\"");
                    }
                } else {
                    std::cout << "ALTER COLUMN subcommand is unsupported" << std::endl;
                    return true;
                }
                if (!alterStatusOk(status, "Column")) return true;
                if (!synchronizeTableAttributesInCatalog(
                        s.currentDB, tableName, &declaredVarcharMods, g_engine, INVALID_OID, {},
                        sub.dataType.empty() ? AttributeSync::Complete : AttributeSync::FinishRewrite)) {
                    std::cout << "ALTER COLUMN catalog update failed"
                              << std::endl;
                    return true;
                }
                if (!sub.dataType.empty()) synchronizePrimaryIndex(s.currentDB, tableName, true, &sub.name);
                break;
            }
            case AlterTableStmt::Action::SetStatistics: {
                if (sub.name.empty() || sub.statisticsTarget < -1 ||
                    sub.statisticsTarget > 10000) {
                    std::cout << "Invalid statistics target" << std::endl;
                    return true;
                }
                const TableSchema table =
                    g_engine.getTableSchema(s.currentDB, tableName);
                bool columnExists = false;
                for (size_t column = 0; column < table.len(); ++column) {
                    if (table.cols[column].dataName == sub.name) {
                        columnExists = true;
                        break;
                    }
                }
                if (!columnExists) {
                    std::cout << "Column " << sub.name << " not found"
                              << std::endl;
                    return true;
                }
                std::map<std::string, std::string> params;
                params["column_statistics:" + sub.name] =
                    sub.statisticsTarget == -1
                        ? std::string{}
                        : std::to_string(sub.statisticsTarget);
                status = g_engine.updateStorageParams(s.currentDB, tableName, params);
                if (!alterStatusOk(status, "Statistics")) return true;
                if (!tableIsTemporary &&
                    !updateColumnStatisticsInCatalog(
                        s.currentDB, tableName, sub.name,
                        sub.statisticsTarget)) {
                    std::cout
                        << "ALTER COLUMN SET STATISTICS catalog update failed"
                        << std::endl;
                    return true;
                }
                break;
            }
            case AlterTableStmt::Action::SetLogged:
                status = g_engine.alterTableSetLogged(s.currentDB, tableName, true);
                if (!alterStatusOk(status, "Table")) return true;
                if (!tableIsTemporary &&
                    !updateTableClassInCatalog(
                        s.currentDB, tableName,
                        [](PgClassRow& relation) {
                            relation.relpersistence = 'p';
                        })) {
                    std::cout << "ALTER TABLE SET LOGGED catalog update failed"
                              << std::endl;
                    return true;
                }
                if (!tableIsTemporary) synchronizePrimaryIndex(s.currentDB, tableName, true);
                break;
            case AlterTableStmt::Action::SetUnlogged:
                status = g_engine.alterTableSetLogged(s.currentDB, tableName, false);
                if (!alterStatusOk(status, "Table")) return true;
                if (!tableIsTemporary &&
                    !updateTableClassInCatalog(
                        s.currentDB, tableName,
                        [](PgClassRow& relation) {
                            relation.relpersistence = 'u';
                        })) {
                    std::cout
                        << "ALTER TABLE SET UNLOGGED catalog update failed"
                        << std::endl;
                    return true;
                }
                if (!tableIsTemporary) synchronizePrimaryIndex(s.currentDB, tableName, true);
                break;
            case AlterTableStmt::Action::ClusterOn:
                if (sub.name.empty()) {
                    std::cout << "SQL syntax error: CLUSTER ON requires an index name" << std::endl;
                    return true;
                }
                status = g_engine.alterTableSetCluster(s.currentDB, tableName, sub.name);
                if (!alterStatusOk(status, "Cluster")) return true;
                break;
            case AlterTableStmt::Action::SetWithoutCluster:
                status = g_engine.alterTableSetCluster(s.currentDB, tableName, "");
                if (!alterStatusOk(status, "Cluster")) return true;
                break;
            case AlterTableStmt::Action::SetReplicaIdentity:
                if (sub.replicaIdentity.empty()) {
                    std::cout << "SQL syntax error: invalid REPLICA IDENTITY mode" << std::endl;
                    return true;
                }
                status = g_engine.alterTableSetReplicaIdentity(
                    s.currentDB, tableName, sub.replicaIdentity, sub.name);
                if (!alterStatusOk(status, "Replica identity")) return true;
                break;
            case AlterTableStmt::Action::ValidateConstraint: {
                if (sub.name.empty()) {
                    std::cout << "SQL syntax error: VALIDATE CONSTRAINT requires a name" << std::endl;
                    return true;
                }
                status = g_engine.validateTableConstraint(s.currentDB, tableName, sub.name);
                if (status == DBStatus::CHECK_VIOLATION)
                    throw DbError("23514", "check constraint \"" + sub.name + "\" is violated by some row");
                if (status == DBStatus::FOREIGN_KEY_VIOLATION)
                    throw DbError("23503", "foreign key constraint \"" + sub.name + "\" is violated by some row");
                if (!alterStatusOk(status, "Constraint")) return true;
                std::cout << "Constraint " << sub.name << " validated" << std::endl;
                break;
            }
            case AlterTableStmt::Action::AlterConstraint: {
                if (sub.name.empty() || (!sub.setDeferrable && !sub.setInitiallyDeferred)) {
                    std::cout << "SQL syntax error: ALTER CONSTRAINT requires a deferrability option"
                              << std::endl;
                    return true;
                }
                if (!tableConstraintExists(s.currentDB, tableName, sub.name)) {
                    std::cout << "Constraint not found" << std::endl;
                    return true;
                }
                const auto params = g_engine.getStorageParams(s.currentDB, tableName);
                const bool validated = metadataBool(
                    params, constraintMetadataKey(sub.name, "validated"), true);
                const bool notValid = metadataBool(
                    params, constraintMetadataKey(sub.name, "not_valid"), !validated);
                bool deferrable = metadataBool(
                    params, constraintMetadataKey(sub.name, "deferrable"), false);
                bool initiallyDeferred = metadataBool(
                    params, constraintMetadataKey(sub.name, "initially_deferred"), false);
                if (sub.setDeferrable) deferrable = sub.deferrable;
                if (sub.setInitiallyDeferred) initiallyDeferred = sub.initiallyDeferred;
                if (initiallyDeferred) deferrable = true;
                status = persistConstraintMetadata(
                    s.currentDB, tableName, sub.name, validated, notValid,
                    deferrable, initiallyDeferred);
                if (!alterStatusOk(status, "Constraint")) return true;
                if (checkConstraintExists(s.currentDB, tableName, sub.name)) {
                    status = g_engine.alterTableSetConstraintDeferrability(
                        s.currentDB, tableName, sub.name, deferrable, initiallyDeferred);
                    if (!alterStatusOk(status, "Constraint")) return true;
                }
                std::cout << "Constraint " << sub.name << " options updated" << std::endl;
                break;
            }
            case AlterTableStmt::Action::EnableRowLevelSecurity:
                status = g_engine.alterTableRowLevelSecurity(
                    s.currentDB, tableName, true, std::nullopt);
                if (!alterStatusOk(status, "Table")) return true;
                if (!tableIsTemporary &&
                    !synchronizeTableRlsInCatalog(s.currentDB, tableName)) {
                    std::cout << "ALTER TABLE row-security catalog update failed"
                              << std::endl;
                    return true;
                }
                break;
            case AlterTableStmt::Action::DisableRowLevelSecurity:
                status = g_engine.alterTableRowLevelSecurity(
                    s.currentDB, tableName, false, std::nullopt);
                if (!alterStatusOk(status, "Table")) return true;
                if (!tableIsTemporary &&
                    !synchronizeTableRlsInCatalog(s.currentDB, tableName)) {
                    std::cout << "ALTER TABLE row-security catalog update failed"
                              << std::endl;
                    return true;
                }
                break;
            case AlterTableStmt::Action::ForceRowLevelSecurity:
                status = g_engine.alterTableRowLevelSecurity(
                    s.currentDB, tableName, std::nullopt, true);
                if (!alterStatusOk(status, "Table")) return true;
                if (!tableIsTemporary &&
                    !synchronizeTableRlsInCatalog(s.currentDB, tableName)) {
                    std::cout << "ALTER TABLE row-security catalog update failed"
                              << std::endl;
                    return true;
                }
                break;
            case AlterTableStmt::Action::NoForceRowLevelSecurity:
                status = g_engine.alterTableRowLevelSecurity(
                    s.currentDB, tableName, std::nullopt, false);
                if (!alterStatusOk(status, "Table")) return true;
                if (!tableIsTemporary &&
                    !synchronizeTableRlsInCatalog(s.currentDB, tableName)) {
                    std::cout << "ALTER TABLE row-security catalog update failed"
                              << std::endl;
                    return true;
                }
                break;
            case AlterTableStmt::Action::EnableTrigger:
                if (sub.name.empty()) {
                    std::cout << "SQL syntax error: ENABLE TRIGGER requires a name" << std::endl;
                    return true;
                }
                status = g_engine.enableTrigger(
                    s.currentDB, sub.name, tableName);
                if (!alterStatusOk(status, "Trigger")) return true;
                break;
            case AlterTableStmt::Action::DisableTrigger:
                if (sub.name.empty()) {
                    std::cout << "SQL syntax error: DISABLE TRIGGER requires a name" << std::endl;
                    return true;
                }
                status = g_engine.disableTrigger(
                    s.currentDB, sub.name, tableName);
                if (!alterStatusOk(status, "Trigger")) return true;
                break;
            case AlterTableStmt::Action::AttachPartition: {
                if (sub.name.empty()) {
                    std::cout << "SQL syntax error: ATTACH PARTITION requires a name" << std::endl;
                    return true;
                }
                const std::string partitionTableName =
                    resolveTableName(s, sub.name);
                if (!g_engine.tableExists(s.currentDB, partitionTableName)) {
                    throw DbError(
                        "42P01",
                        "relation \"" + sub.name + "\" does not exist");
                }
                status = g_engine.attachPartition(s.currentDB, tableName,
                                                  partitionTableName,
                                                  sub.partitionSpec);
                if (status == DBStatus::CHECK_VIOLATION) {
                    const std::string defaultPartition =
                        g_engine.getTableSchema(s.currentDB, tableName)
                            .defaultPartitionName;
                    throw DbError(
                        "23514",
                        "updated partition constraint for default partition \"" +
                            defaultPartition +
                            "\" would be violated by some row");
                }
                if (status == DBStatus::FEATURE_NOT_SUPPORTED) {
                    throw DbError(
                        "0A000",
                        "ATTACH PARTITION for an existing relation is not "
                        "supported because partition storage migration is "
                        "not implemented");
                }
                if (!alterStatusOk(status, "Partition")) return true;
                if (!tableIsTemporary &&
                    !synchronizeTableHierarchyFlagsInCatalog(
                        s.currentDB, tableName)) {
                    std::cout << "ALTER TABLE partition catalog update failed"
                              << std::endl;
                    return true;
                }
                if (!tableIsTemporary) {
                    if (g_engine.tableExists(
                            s.currentDB, partitionTableName) &&
                        !synchronizeTableHierarchyFlagsInCatalog(
                            s.currentDB, partitionTableName, true)) {
                        std::cout << "ALTER TABLE partition catalog update failed"
                                  << std::endl;
                        return true;
                    }
                }
                break;
            }
            case AlterTableStmt::Action::DetachPartition:
                if (sub.name.empty()) {
                    std::cout << "SQL syntax error: DETACH PARTITION requires a name" << std::endl;
                    return true;
                }
                status = g_engine.detachPartition(s.currentDB, tableName, sub.name);
                if (!alterStatusOk(status, "Partition")) return true;
                if (!tableIsTemporary &&
                    !synchronizeTableHierarchyFlagsInCatalog(
                        s.currentDB, tableName)) {
                    std::cout << "ALTER TABLE partition catalog update failed"
                              << std::endl;
                    return true;
                }
                if (!tableIsTemporary) {
                    const std::string partitionTableName =
                        resolveTableName(s, sub.name);
                    if (g_engine.tableExists(
                            s.currentDB, partitionTableName) &&
                        !synchronizeTableHierarchyFlagsInCatalog(
                            s.currentDB, partitionTableName, false)) {
                        std::cout << "ALTER TABLE partition catalog update failed"
                                  << std::endl;
                        return true;
                    }
                }
                break;
            case AlterTableStmt::Action::SetSchema: {
                if (tableIsTemporary)
                    throw DbError("0A000", "cannot move objects into or out of temporary schemas");
                const auto name = CatalogService::logicalName(tableName);
                const auto oldSchema = name.schema.empty() ? "public" : name.schema;
                const auto viewRenames = oldSchema == sub.newName
                    ? std::vector<ViewRenamePlan>{}
                    : planViewSourceRename(g_engine.catalogService().get(s.currentDB),
                          s.currentDB, oldSchema, name.name, sub.newName, name.name);
                status = g_engine.alterTableSetSchema(s.currentDB, tableName, sub.newName);
                if (status != DBStatus::OK) {
                    std::cout << "ERROR: ALTER TABLE SET SCHEMA failed (SQLSTATE "
                              << sqlstateForDBStatus(status) << ")" << std::endl;
                    return true;
                }
                if (!viewRenames.empty())
                    publishDependentViewRenames(g_engine.catalogService().get(s.currentDB),
                        s.currentDB, viewRenames, txn);
                break;
            }
            case AlterTableStmt::Action::SetTablespace:
                status = g_engine.alterTableTablespace(s.currentDB, tableName, sub.newName);
                if (!alterStatusOk(status, "Tablespace")) return true;
                break;
            case AlterTableStmt::Action::AddConstraint: {
                const auto& tc = sub.constraint;
                const std::string type = toLower(tc.type);
                std::string constraintName = tc.name;
                if(type=="primary key" || type=="unique" || type=="foreign key") {
                    const auto actual=g_engine.getTableSchema(s.currentDB,tableName);
                    if (type != "foreign key") resolveIndexKeyColumns(actual, tc.columns, type);
                    rejectVirtualKey(actual,tc.columns,type=="foreign key"?"foreign keys":"indexes");
                    if (type == "unique" && constraintName.empty()) {
                        const auto table = CatalogService::logicalName(tableName).name;
                        const auto& names = actual.uniqueConstraintNames;
                        size_t suffix = 0;
                        do {
                            constraintName = generatedKeyName(table, tc.columns, "_key", suffix++);
                        } while (std::find(names.begin(), names.end(), constraintName) != names.end());
                    }
                    if(type=="foreign key") {
                        const auto referenced=resolveTableName(s,tc.refTable);
                        if(g_engine.tableExists(s.currentDB,referenced))
                            rejectVirtualKey(g_engine.getTableSchema(s.currentDB,referenced),tc.refColumns,"foreign keys");
                    }
                }
                if (constraintName.empty()) {
                    if (type == "primary key") {
                        const auto logical = CatalogService::logicalName(tableName);
                        const auto& catalog = g_engine.catalogService().get(s.currentDB);
                        const auto space = catalog.getNamespaceByName(logical.schema.empty() ? "public" : logical.schema);
                        constraintName = !tableIsTemporary && space
                            ? availablePrimaryKeyName(catalog, space->oid, logical.name) : tableName + "_pkey";
                    }
                    else if (type == "foreign key")
                        constraintName = generatedKeyName(CatalogService::logicalName(tableName).name, tc.columns, "_fkey");
                    else if (type == "check") constraintName = tableName + "_check";
                    else if (type == "exclude") constraintName = tableName + "_excl";
                    else {
                        std::cout << "ALTER TABLE constraint name is required" << std::endl;
                        return true;
                    }
                }
                if (type == "exclude") {
                    if (tc.excludeElements.empty()) {
                        std::cout << "EXCLUDE constraint requires at least one element" << std::endl;
                        return true;
                    }
                    if (!g_engine.tableExists(s.currentDB, tableName)) {
                        std::cout << "Table not found" << std::endl;
                        return true;
                    }
                    const auto table = g_engine.getTableSchema(s.currentDB, tableName);
                    bool nameExists = false;
                    for (size_t i = 0; i < table.len() && !nameExists; ++i) {
                        nameExists = table.cols[i].checkConstraintName == constraintName;
                    }
                    for (const auto& check : table.additionalCheckConstraints) {
                        if (check.name == constraintName) {
                            nameExists = true;
                            break;
                        }
                    }
                    for (const auto& name : table.uniqueConstraintNames) {
                        if (name == constraintName) { nameExists = true; break; }
                    }
                    for (size_t i = 0; i < table.fkLen() && !nameExists; ++i) {
                        nameExists = table.fks[i].name == constraintName;
                    }
                    const auto exclusions = g_engine.getExclusionConstraints(s.currentDB, tableName);
                    if (std::any_of(exclusions.begin(), exclusions.end(),
                                    [&](const auto& ec) { return ec.name == constraintName; })) {
                        nameExists = true;
                    }
                    if (nameExists) {
                        std::cout << "Constraint name already exists" << std::endl;
                        return true;
                    }
                    StorageEngine::ExclusionConstraint ec;
                    ec.name = constraintName;
                    ec.tableName = tableName;
                    ec.accessMethod = tc.accessMethod.empty() ? "btree" : toLower(tc.accessMethod);
                    for (const auto& element : tc.excludeElements) {
                        if (element.first.empty() || element.second.empty()) {
                            std::cout << "Invalid EXCLUDE constraint element" << std::endl;
                            return true;
                        }
                        ec.elements.push_back({element.first, toLower(element.second)});
                    }
                    ec.wherePredicate = tc.excludeWhere;
                    status = g_engine.createExclusionConstraint(s.currentDB, ec);
                    if (!alterStatusOk(status, "Constraint")) return true;
                } else if (type == "check") {
                    if (!tc.checkExpr) {
                        std::cout << "CHECK constraint expression is required" << std::endl;
                        return true;
                    }
                    std::string expression = tc.checkExpr->toString();
                    if (ddlSourceIdentity.statement == stmt && ddlSourceIdentity.source) {
                        const size_t begin = tc.checkExpr->sourceBegin;
                        const size_t end = tc.checkExpr->sourceEnd;
                        if (begin == std::string::npos || end < begin || end > ddlSourceIdentity.source->size())
                            throw DbError("XX000", "CHECK definition lost its original source span");
                        expression = ddlSourceIdentity.source->substr(begin, end - begin);
                    }
                    status = g_engine.alterTableAddCheckConstraint(
                        s.currentDB, tableName, constraintName, expression, !tc.notValid);
                    if (status == DBStatus::CHECK_VIOLATION) {
                        throw DbError("23514", "check constraint \"" +
                            constraintName + "\" of relation \"" +
                            stmt->tableName + "\" is violated by some row");
                    }
                } else if (type == "primary key") {
                    if (tc.notValid) throw DbError("0A000", "PRIMARY KEY constraints cannot be marked NOT VALID");
                    status = g_engine.alterTableAddPrimaryKey(
                        s.currentDB, tableName, constraintName, tc.columns, StorageEngine::KeyDiagnostics::Sql);
                } else if (type == "unique") {
                    if (tc.notValid) throw DbError("0A000", "UNIQUE constraints cannot be marked NOT VALID");
                    status = g_engine.alterTableAddUniqueConstraint(
                        s.currentDB, tableName, constraintName, tc.columns, StorageEngine::KeyDiagnostics::Sql);
                } else if (type == "foreign key") {
                    status = g_engine.alterTableAddFKConstraint(
                        s.currentDB, tableName, constraintName, tc.columns,
                        resolveTableName(s, tc.refTable),
                        tc.refColumns, tc.onDelete.empty() ? "noaction" : tc.onDelete,
                        tc.onUpdate.empty() ? "noaction" : tc.onUpdate, !tc.notValid, tc.deleteSetColumns, tc.matchFull);
                } else {
                    std::cout << "ALTER TABLE constraint type is unsupported" << std::endl;
                    return true;
                }
                if (status == DBStatus::FOREIGN_KEY_VIOLATION)
                    throw DbError("23503", "foreign key constraint \"" + constraintName + "\" is violated by some row");
                if ((type == "unique" || type == "primary key") && status == DBStatus::DUPLICATE_KEY)
                    throw DbError("23505", "could not create unique constraint \"" + constraintName + "\"");
                if (!alterStatusOk(status, "Constraint")) return true;
                if (type == "check") {
                    status = g_engine.alterTableSetConstraintDeferrability(
                        s.currentDB, tableName, constraintName,
                        tc.deferrable, tc.initiallyDeferred);
                    if (!alterStatusOk(status, "Constraint")) return true;
                }
                TableConstraint metadata;
                metadata.name = constraintName;
                metadata.type = tc.type;
                metadata.columns = tc.columns;
                metadata.refTable = tc.refTable;
                metadata.refColumns = tc.refColumns;
                metadata.accessMethod = tc.accessMethod;
                metadata.excludeElements = tc.excludeElements;
                metadata.excludeWhere = tc.excludeWhere;
                status = persistConstraintMetadata(
                    s.currentDB, tableName, constraintName, !tc.notValid, tc.notValid,
                    tc.deferrable, tc.initiallyDeferred);
                if (!alterStatusOk(status, "Constraint")) return true;
                if (!tableIsTemporary && (type == "foreign key" || type == "unique"))
                    synchronizeConstraintIdentities(s.currentDB, tableName);
                if (!tableIsTemporary && type == "primary key") synchronizePrimaryIndex(s.currentDB, tableName);
                if (!tableIsTemporary &&
                    (type == "primary key" || type == "unique") &&
                    !synchronizeTableIndexFlagInCatalog(
                        s.currentDB, tableName)) {
                    std::cout << "ALTER TABLE index catalog update failed"
                              << std::endl;
                    return true;
                }
                if (type == "check" && !tableIsTemporary &&
                    !synchronizeTableCheckCountInCatalog(
                        s.currentDB, tableName)) {
                    std::cout << "ALTER TABLE CHECK catalog update failed"
                              << std::endl;
                    return true;
                }
                break;
            }
            case AlterTableStmt::Action::DropConstraint: {
                const auto exclusions = g_engine.getExclusionConstraints(s.currentDB, tableName);
                const bool isExclusion = std::any_of(
                    exclusions.begin(), exclusions.end(),
                    [&](const auto& ec) { return ec.name == sub.name; });
                status = isExclusion
                    ? g_engine.dropExclusionConstraint(s.currentDB, sub.name)
                    : g_engine.alterTableDropConstraint(s.currentDB, tableName, sub.name);
                if (status == DBStatus::INVALID_VALUE && sub.ifExists) {
                    {
                        std::ostringstream diagnostic;
                        diagnostic << "constraint does not exist, skipping";
                        dbms::emitNotice(diagnostic.str());
                    }
                    break;
                }
                if (!alterStatusOk(status, "Constraint")) return true;
                status = g_engine.updateStorageParams(
                    s.currentDB, tableName,
                    {{constraintMetadataKey(sub.name, "validated"), ""},
                     {constraintMetadataKey(sub.name, "not_valid"), ""},
                     {constraintMetadataKey(sub.name, "deferrable"), ""},
                     {constraintMetadataKey(sub.name, "initially_deferred"), ""}});
                if (!alterStatusOk(status, "Constraint")) return true;
                if (!tableIsTemporary && !isExclusion) synchronizeConstraintIdentities(s.currentDB, tableName);
                if (!tableIsTemporary && !isExclusion) synchronizePrimaryIndex(s.currentDB, tableName, true);
                if (!tableIsTemporary && !isExclusion &&
                    !synchronizeTableCheckCountInCatalog(
                        s.currentDB, tableName)) {
                    std::cout << "ALTER TABLE CHECK catalog update failed"
                              << std::endl;
                    return true;
                }
                if (!tableIsTemporary && !isExclusion &&
                    !synchronizeTableIndexFlagInCatalog(
                        s.currentDB, tableName)) {
                    std::cout << "ALTER TABLE index catalog update failed"
                              << std::endl;
                    return true;
                }
                break;
            }
            case AlterTableStmt::Action::SetOptions:
            case AlterTableStmt::Action::ResetOptions: {
                const bool reset = sub.action == AlterTableStmt::Action::ResetOptions;
                std::map<std::string, std::string> params;
                for (const auto& option : sub.storageOptions) {
                    if (internalConstraintStorageOption(option.first)) {
                        // RESET of an unrecognized reloption is a successful
                        // no-op, not permission to erase an internal proof.
                        if (reset) continue;
                        throw DbError("22023", "unrecognized storage parameter: " + option.first);
                    }
                    if (option.first == "fillfactor") {
                        if (reset) {
                            params[option.first] = "";
                            continue;
                        }
                        if (params.count(option.first) != 0)
                            throw DbError("22023", "parameter \"fillfactor\" specified more than once");
                        if (!isExtendedCompatMode(s.compatibilityMode) &&
                            g_engine.getTableSchema(s.currentDB, tableName).partitionType !=
                                TableSchema::PartitionType::None) {
                            throw DbError("42809", "fillfactor is not supported on partitioned tables");
                        }
                        params.emplace(option.first, normalizedTableFillfactor(option.second));
                    } else if (toLower(option.first) != "fillfactor") {
                        if (!reset && option.second.empty())
                            throw DbError("42601", "storage parameter value is required");
                        params[option.first] = option.second;
                    } else if (!reset) {
                        throw DbError("22023", "unrecognized storage parameter: " + option.first);
                    }
                }
                status = g_engine.updateStorageParams(s.currentDB, tableName, params);
                if (!alterStatusOk(status, "Storage option")) return true;
                break;
            }
            case AlterTableStmt::Action::Inherit:
            case AlterTableStmt::Action::NoInherit: {
                if (sub.parentTable.empty()) {
                    std::cout << "INHERIT requires a parent table" << std::endl;
                    return true;
                }
                if (!g_engine.tableExists(s.currentDB, tableName)) {
                    std::cout << "Table " << stmt->tableName
                              << " not found" << std::endl;
                    return true;
                }
                const auto resolvedParent = resolveInheritanceParent(s, sub.parentTable, tableName);
                if (!resolvedParent) return true;
                const auto& parentName = *resolvedParent;
                if (parentName == tableName && sub.action == AlterTableStmt::Action::Inherit)
                    return rejectDdlCommand("42P07", "circular inheritance not allowed");

                if (sub.action == AlterTableStmt::Action::Inherit) {
                    const TableSchema childSchema =
                        g_engine.getTableSchema(s.currentDB, tableName);
                    const TableSchema parentSchema =
                        g_engine.getTableSchema(s.currentDB, parentName);
                    std::unordered_map<std::string_view, const Column*> childColumns;
                    childColumns.reserve(childSchema.len());
                    for (size_t i = 0; i < childSchema.len(); ++i)
                        childColumns.emplace(childSchema.cols[i].dataName, &childSchema.cols[i]);
                    for (size_t parentColumn = 0; parentColumn < parentSchema.len(); ++parentColumn) {
                        const Column& expected = parentSchema.cols[parentColumn];
                        const auto found = childColumns.find(expected.dataName);
                        const Column* actual = found == childColumns.end() ? nullptr : found->second;
                        const bool sameTemporalStorageType = actual && !actual->isArray &&
                            !expected.isArray && actual->dataType == "time" && expected.dataType == "time" &&
                            !actual->isVariableLength && !expected.isVariableLength &&
                            ((actual->dsize == 4 && actual->storageCodec == Column::StorageCodec::Legacy &&
                              expected.dsize == 8 && expected.storageCodec == Column::StorageCodec::TemporalMicros) ||
                             (expected.dsize == 4 && expected.storageCodec == Column::StorageCodec::Legacy &&
                              actual->dsize == 8 && actual->storageCodec == Column::StorageCodec::TemporalMicros));
                        if (!actual || actual->dataType != expected.dataType ||
                            (actual->dsize != expected.dsize && !sameTemporalStorageType) ||
                            actual->isVariableLength != expected.isVariableLength ||
                            actual->isUnsigned != expected.isUnsigned ||
                            actual->isArray != expected.isArray ||
                            actual->collation != expected.collation ||
                            actual->enumValues != expected.enumValues ||
                            actual->domainName != expected.domainName) {
                            std::cout << "Child table has no compatible inherited column "
                                      << expected.dataName << std::endl;
                            return true;
                        }
                        if (!expected.isNull && actual->isNull) {
                            std::cout << "Child column " << expected.dataName
                                      << " must be NOT NULL to inherit"
                                      << std::endl;
                            return true;
                        }
                        if (expected.generatedKind != actual->generatedKind) {
                            const std::string column = "column " + quoteSqlIdentifierPart(expected.dataName);
                            if (!actual->generatedKind)
                                return rejectDdlCommand("42804", column + " in child table must be a generated column");
                            if (!expected.generatedKind)
                                return rejectDdlCommand("42804", column + " in child table must not be a generated column");
                            return rejectDdlCommand("42804", column + " inherits from generated column of different kind");
                        }
                    }

                    struct InheritableCheck {
                        std::string name;
                        std::string expression;
                        bool deferrable = false;
                        bool initiallyDeferred = false;
                    };
                    const auto collectChecks = [](const TableSchema& table) {
                        std::vector<InheritableCheck> checks;
                        for (size_t columnIndex = 0;
                             columnIndex < table.len(); ++columnIndex) {
                            const Column& column = table.cols[columnIndex];
                            if (column.checkExpr.empty()) continue;
                            checks.push_back({
                                column.checkConstraintName,
                                column.checkExpr,
                                column.deferrable,
                                column.initiallyDeferred});
                        }
                        for (const auto& check :
                             table.additionalCheckConstraints) {
                            if (check.expression.empty()) continue;
                            checks.push_back({check.name, check.expression,
                                              check.deferrable,
                                              check.initiallyDeferred});
                        }
                        return checks;
                    };
                    auto childChecks = collectChecks(childSchema);
                    for (const auto& required :
                         collectChecks(parentSchema)) {
                        const auto matching = std::find_if(
                            childChecks.begin(), childChecks.end(),
                            [&](const InheritableCheck& candidate) {
                                return candidate.name == required.name &&
                                       candidate.expression ==
                                           required.expression &&
                                       candidate.deferrable ==
                                           required.deferrable &&
                                       candidate.initiallyDeferred ==
                                           required.initiallyDeferred;
                            });
                        if (matching == childChecks.end()) {
                            std::cout << "Child table is missing matching CHECK constraint";
                            if (!required.name.empty()) {
                                std::cout << " " << required.name;
                            }
                            std::cout << std::endl;
                            return true;
                        }
                        childChecks.erase(matching);
                    }

                }

                const auto path =
                    std::filesystem::path(g_engine.dbPath(s.currentDB)) /
                    ".inherits";
                const DatabaseMetadataWrite write(g_engine.dbPath(s.currentDB));
                if (!write.acquired())
                    throw DbError("55P03", "another backend is publishing database metadata");
                inheritance_graph::Image graph;
                try {
                    graph = inheritance_graph::read(path);
                } catch (const DbError& error) {
                    std::cout << error.what() << std::endl;
                    return true;
                }
                const auto existing = std::find_if(graph.edges.begin(), graph.edges.end(), [&](const auto& edge) {
                    return edge.parent == parentName && edge.child == tableName;
                });
                const bool edgeFound = existing != graph.edges.end();
                if (sub.action == AlterTableStmt::Action::Inherit &&
                    edgeFound) {
                    std::cout << "Relation \"" << stmt->tableName
                              << "\" would be inherited from \""
                              << sub.parentTable << "\" more than once"
                              << std::endl;
                    return true;
                }
                if (sub.action == AlterTableStmt::Action::NoInherit &&
                    !edgeFound) {
                    std::cout << "Relation \"" << sub.parentTable
                              << "\" is not a parent of relation \""
                              << stmt->tableName << "\"" << std::endl;
                    return true;
                }
                if (sub.action == AlterTableStmt::Action::Inherit) {
                    std::set<std::string> descendants{tableName};
                    InheritanceTraversal(graph).includeDescendants(tableName, descendants);
                    if (descendants.count(parentName))
                        return rejectDdlCommand("42P07", "circular inheritance not allowed");
                    std::vector<StorageEngine::Trigger> triggers;
                    if (!g_engine.tryGetAllTriggers(s.currentDB, triggers))
                        return rejectDdlCommand("XX001", "could not read inheritance child triggers");
                    for (const auto& trigger : triggers) {
                        if (trigger.tableName == tableName && trigger.forEachRow &&
                            !trigger.transitions.empty())
                            return rejectDdlCommand("0A000",
                                "row trigger " + quoteSqlIdentifierPart(trigger.name) +
                                " with transition tables prevents this table from becoming an inheritance child");
                    }
                    int32_t highest = 0;
                    for (const auto& edge : graph.edges)
                        if (edge.child == tableName) highest = std::max(highest, edge.sequence);
                    graph.edges.push_back({parentName, tableName, inheritance_graph::nextSequence(highest)});
                } else {
                    graph.edges.erase(existing);
                }
                if (!index_file::writeAtomically(path, inheritance_graph::serialize(graph.edges))) {
                    std::cout << "Could not persist inheritance metadata"
                              << std::endl;
                    return true;
                }
                if (!tableIsTemporary) {
                    try {
                        CatalogManager& catalog =
                            g_engine.catalogService().get(s.currentDB);
                        if (!updateInheritanceColumnsInCatalog(
                                catalog, s.currentDB, tableName, parentName,
                                sub.action ==
                                    AlterTableStmt::Action::Inherit, graph) ||
                            !updateTableHierarchyFlagsInCatalog(
                                catalog, s.currentDB, parentName) ||
                            !catalog.persistAll()) {
                            std::cout
                                << "ALTER TABLE inheritance catalog update failed"
                                << std::endl;
                            return true;
                        }
                    } catch (const std::exception& error) {
                        std::cout
                            << "ALTER TABLE inheritance catalog update failed: "
                            << error.what() << std::endl;
                        return true;
                    }
                }
                break;
            }
            case AlterTableStmt::Action::Owner:
                {
                    const std::string targetOwner = canonicalRoleName(sub.newName);
                    if (targetOwner.empty()) {
                    std::cout << "ALTER TABLE OWNER TO requires a role" << std::endl;
                    return true;
                    }
                    const std::string sessionUser = s.authenticatedUser.empty()
                                                        ? s.username
                                                        : s.authenticatedUser;
                    const std::string effectiveRole = effectiveSessionRole(s);
                    const auto table = g_engine.getTableSchema(s.currentDB, tableName);
                    if (!canAlterTableOwner(sessionUser, effectiveRole, table.owner,
                                             targetOwner)) {
                        std::cout << "permission denied: must own table and be able to SET ROLE to "
                                  << targetOwner << std::endl;
                        return true;
                    }
                    status = g_engine.alterTableOwner(s.currentDB, tableName, targetOwner);
                }
                if (!alterStatusOk(status, "Owner")) return true;
                break;
            default:
                return true;
        }
        // File-rewriting actions insert replacement tuples with this SQL
        // command's cmin.  A following CHECK validation (or another rewrite)
        // must see that completed action, not an apparently empty relation.
        // Advance only the command counter: refreshing the transaction's
        // statement snapshot would expose concurrent commits mid-statement.
        const auto* readView = g_engine.getCurrentReadView();
        if (readView && readView->commandIdVisibility &&
            !g_engine.advanceSqlCommandCounter()) {
            throw DbError("54000", "SQL command counter limit exceeded");
        }
    }
    txn.recordUpdate(DdlObjectKind::Table, tableName);
    for (const auto& sequenceName : droppedOwnedSequenceStorageNames) {
        txn.recordDrop(DdlObjectKind::Sequence, sequenceName);
    }
    bool temporarySessionRenamed = false;
    bool hadOnCommitAction = false;
    bool wasCreatedInTransaction = false;
    std::string onCommitAction;
    if (tableIsTemporary && !pendingTemporaryRename.empty()) {
        s.tempTables.erase(requestedName.name);
        s.tempTables.insert(pendingTemporaryRename);
        const auto action = s.tempTableOnCommit.find(requestedName.name);
        if (action != s.tempTableOnCommit.end()) {
            hadOnCommitAction = true;
            onCommitAction = action->second;
            s.tempTableOnCommit.erase(action);
            s.tempTableOnCommit[pendingTemporaryRename] = onCommitAction;
        }
        wasCreatedInTransaction =
            s.tempTablesCreatedInTransaction.erase(requestedName.name) != 0;
        if (wasCreatedInTransaction) {
            s.tempTablesCreatedInTransaction.insert(pendingTemporaryRename);
        }
        temporarySessionRenamed = true;
    }
    if (!txn.commit()) {
        if (temporarySessionRenamed) {
            s.tempTables.erase(pendingTemporaryRename);
            s.tempTables.insert(requestedName.name);
            s.tempTableOnCommit.erase(pendingTemporaryRename);
            if (hadOnCommitAction) {
                s.tempTableOnCommit[requestedName.name] = onCommitAction;
            }
            s.tempTablesCreatedInTransaction.erase(pendingTemporaryRename);
            if (wasCreatedInTransaction) {
                s.tempTablesCreatedInTransaction.insert(requestedName.name);
            }
        }
        return true;
    }
    for (const auto& sequenceName : droppedOwnedSequenceStorageNames) {
        s.sequenceLastValues.erase(sequenceName);
        if (sequenceName.find('.') == std::string::npos) {
            s.sequenceLastValues.erase("public." + sequenceName);
        }
    }
    std::cout << "ALTER TABLE succeeded" << std::endl;
    return false;
}

// ----------------------------------------------------------------------------
// CREATE / DROP DATABASE
// ----------------------------------------------------------------------------

bool DdlExecutor::executeCreateDatabase(const CreateDatabaseStmt* stmt, Session& s) {
    if (!stmt) {
        std::cout << "ERROR: malformed CREATE DATABASE statement (SQLSTATE XX000)"
                  << std::endl;
        return true;
    }
    if (!checkAdmin(s)) return true;
    if (!checkDatabaseCommandOutsideTransaction(s)) return true;
    const std::string& dbname = stmt->databaseName;
    if (dbname.empty()) {
        std::cout << "SQL syntax error: CREATE DATABASE name" << std::endl;
        return true;
    }

    // Parsing every PostgreSQL option is intentional: accepting the syntax
    // and then discarding its semantics creates a dangerously different
    // database.  Until the cluster catalog and template/tablespace machinery
    // exist, reject every option other than this server's fixed UTF-8
    // encoding before StorageEngine can create a directory.
    for (const auto& option : stmt->options) {
        if (option.first == "encoding") continue;
        std::cout << "ERROR: CREATE DATABASE option \"" << option.first
                  << "\" is not supported (SQLSTATE 0A000)" << std::endl;
        return true;
    }

    std::string charset = "utf8";
    auto it = stmt->options.find("encoding");
    if (it != stmt->options.end() && it->second.has_value()) {
        const std::string& rawEncoding = *it->second;
        const bool quotedEncoding = rawEncoding.size() >= 2 &&
            ((rawEncoding.front() == '\'' && rawEncoding.back() == '\'') ||
             (rawEncoding.front() == '"' && rawEncoding.back() == '"'));
        std::string encoding = stripQuotes(rawEncoding);
        std::string normalizedEncoding;
        normalizedEncoding.reserve(encoding.size());
        for (unsigned char c : encoding) {
            // PostgreSQL compares encoding names after discarding all
            // non-alphanumeric characters (so UTF-8, UTF_8, and UTF8 are
            // equivalent).
            if (std::isalnum(c)) {
                normalizedEncoding += static_cast<char>(std::tolower(c));
            }
        }
        int numericEncoding = -1;
        bool numericCode = false;
        if (!quotedEncoding) {
            try {
                size_t consumed = 0;
                const int parsed = std::stoi(encoding, &consumed, 10);
                numericCode = consumed == encoding.size();
                if (numericCode) numericEncoding = parsed;
            } catch (...) {
            }
        }
        if (normalizedEncoding == "utf8" ||
            normalizedEncoding == "unicode" ||
            (numericCode && numericEncoding == 6)) {
            charset = "utf8";
        } else {
            // Normalized names and aliases accepted by PostgreSQL 18 for
            // server encodings.  They are valid requests, but this storage
            // engine cannot honor them, so report feature-not-supported.
            static const std::set<std::string> serverEncodings = {
                "abc", "alt", "euccn", "eucjis2004", "eucjp", "euckr",
                "euctw", "iso88591", "iso885910", "iso885913",
                "iso885914", "iso885915", "iso885916", "iso88592",
                "iso88593", "iso88594", "iso88595", "iso88596",
                "iso88597", "iso88598", "iso88599", "koi8", "koi8r",
                "koi8u", "latin1", "latin10", "latin2", "latin3",
                "latin4", "latin5", "latin6", "latin7", "latin8",
                "latin9", "muleinternal", "sqlascii", "tcvn", "tcvn5712",
                "vscii", "win", "win1250", "win1251", "win1252",
                "win1253", "win1254", "win1255", "win1256", "win1257",
                "win1258", "win866", "win874", "windows1250",
                "windows1251", "windows1252", "windows1253", "windows1254",
                "windows1255", "windows1256", "windows1257", "windows1258",
                "windows866", "windows874"
            };
            if (serverEncodings.count(normalizedEncoding) != 0 ||
                (numericCode && numericEncoding >= 0 && numericEncoding <= 34)) {
                std::cout << "ERROR: database encoding \"" << encoding
                          << "\" is not supported; only UTF8 is available "
                             "(SQLSTATE 0A000)" << std::endl;
            } else {
                std::cout << "ERROR: encoding \"" << encoding
                          << "\" does not exist (SQLSTATE 42704)" << std::endl;
            }
            return true;
        }
    }
    DBStatus res = g_engine.createDatabase(dbname, charset);
    if (res == DBStatus::TABLE_ALREADY_EXISTS || res == DBStatus::ALREADY_EXISTS) {
        std::cout << "ERROR: database \"" << dbname
                  << "\" already exists (SQLSTATE 42P04)" << std::endl;
        return true;
    }
    if (res != DBStatus::OK) {
        std::cout << "ERROR: CREATE DATABASE failed (SQLSTATE "
                  << sqlstateForDBStatus(res) << ")" << std::endl;
        return true;
    }
    std::cout << "CREATE DATABASE succeeded" << std::endl;
    return false;
}

bool DdlExecutor::executeDropDatabase(const DropStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDatabaseCommandOutsideTransaction(s)) return true;
    if (stmt->objectNames.empty()) {
        std::cout << "SQL syntax error: DROP DATABASE name" << std::endl;
        return true;
    }
    std::string dbname = stmt->objectNames.front();
    if (dbname == s.currentDB) {
        std::cout << "ERROR: cannot drop the currently open database "
                     "(SQLSTATE 55006)" << std::endl;
        return true;
    }
    if (!reserveDatabaseDrop(dbname)) {
        std::cout << "ERROR: database \"" << dbname
                  << "\" is being accessed by other users (SQLSTATE 55006)"
                  << std::endl;
        return true;
    }
    struct DropReservationGuard {
        std::string db;
        ~DropReservationGuard() { releaseDatabaseDrop(db); }
    } reservation{dbname};
    DBStatus res = g_engine.dropDatabase(dbname);
    if (res == DBStatus::NOT_FOUND || res == DBStatus::DATABASE_NOT_FOUND) {
        if (stmt->ifExists) {
            {
                std::ostringstream diagnostic;
                diagnostic << "database \"" << dbname
                          << "\" does not exist, skipping";
                dbms::emitNotice(diagnostic.str());
            }
            return false;
        }
        std::cout << "ERROR: database \"" << dbname
                  << "\" does not exist (SQLSTATE 3D000)" << std::endl;
        return true;
    }
    if (res != DBStatus::OK) {
        std::cout << "ERROR: DROP DATABASE failed (SQLSTATE "
                  << sqlstateForDBStatus(res) << ")" << std::endl;
        return true;
    }
    std::cout << "DROP DATABASE succeeded" << std::endl;
    return false;
}

// ----------------------------------------------------------------------------
// CREATE / DROP SCHEMA
// ----------------------------------------------------------------------------

bool DdlExecutor::executeCreateRole(const CreateRoleStmt* stmt, Session& s) {
    if (!stmt || stmt->roleName.empty()) {
        std::cout << "SQL syntax error: role name is required" << std::endl;
        return true;
    }
    if (!checkAdmin(s)) return true;
    const std::string roleName = canonicalRoleName(stmt->roleName);
    if (roleName.empty()) {
        std::cout << "SQL syntax error: role name is required" << std::endl;
        return true;
    }
    if (roleExists(roleName)) {
        std::cout << "ERROR: role \"" << roleName << "\" already exists" << std::endl;
        return true;
    }

    dbms::PgAuthIdRow row;
    row.rolname = roleName;
    row.rolsuper = stmt->superuser;
    row.rolinherit = stmt->inherit;
    row.rolcreaterole = stmt->createrole;
    row.rolcreatedb = stmt->createdb;
    row.rolcanlogin = stmt->login;
    row.rolreplication = stmt->replication;
    row.rolbypassrls = stmt->bypassrls;
    row.rolconnlimit = stmt->connectionLimit;
    row.rolpassword = stmt->password.empty()
                          ? std::string()
                          : (stmt->password.rfind("SCRAM-SHA-256$", 0) == 0
                                 ? stmt->password
                                 : dbms::scram::makeRandomVerifier(stmt->password));
    row.rolvaliduntil = stmt->validUntil;
    authCatalog().createAuthId(row);

    for (const auto& membership : stmt->inRole) {
        // IN ROLE means the new role is a member of each existing role.
        const std::string parentRole = canonicalRoleName(membership.first);
        if (grantRoleToUser(parentRole, roleName, false, effectiveSessionRole(s)) != 0) {
            dropRole(roleName);
            std::cout << "ERROR: role \"" << parentRole << "\" does not exist"
                      << std::endl;
            return true;
        }
    }
    for (const auto& membership : stmt->roleMembers) {
        const std::string member = canonicalRoleName(membership.first);
        if (grantRoleToUser(roleName, member, false, effectiveSessionRole(s)) != 0) {
            dropRole(roleName);
            std::cout << "ERROR: role member \"" << member << "\" does not exist"
                      << std::endl;
            return true;
        }
    }
    persistAuthCatalog();
    std::cout << (stmt->isUser ? "CREATE USER" : (stmt->isGroup ? "CREATE GROUP" : "CREATE ROLE"))
              << " succeeded" << std::endl;
    return false;
}

bool DdlExecutor::executeAlterRole(const AlterObjectStmt* stmt, Session& s) {
    if (!stmt || stmt->objectName.empty()) {
        std::cout << "SQL syntax error: role name is required" << std::endl;
        return true;
    }
    if (!checkAdmin(s)) return true;

    const std::string roleName = canonicalRoleName(stmt->objectName);
    const auto current = authCatalog().getAuthIdByName(roleName);
    if (!current) {
        if (stmt->ifExists) {
            {
                std::ostringstream diagnostic;
                diagnostic << "role \"" << roleName << "\" does not exist, skipping";
                dbms::emitNotice(diagnostic.str());
            }
            return false;
        }
        std::cout << "ERROR: role \"" << roleName << "\" does not exist" << std::endl;
        return true;
    }

    auto updated = *current;
    const auto tokens = SQLParser::tokenize(stmt->subCommand);
    bool changed = false;
    for (size_t i = 0; i < tokens.size(); ++i) {
        const std::string option = toLower(tokens[i]);
        if (option == "with") continue;
        if (option == "rename" && i + 2 < tokens.size() &&
            toLower(tokens[i + 1]) == "to") {
            const std::string newName = canonicalRoleName(tokens[i + 2]);
            if (newName.empty() || authCatalog().getAuthIdByName(newName)) {
                std::cout << "ERROR: role \"" << newName << "\" already exists" << std::endl;
                return true;
            }
            updated.rolname = newName;
            i += 2;
            changed = true;
            continue;
        }
        if (option == "superuser") updated.rolsuper = true;
        else if (option == "nosuperuser") updated.rolsuper = false;
        else if (option == "createdb") updated.rolcreatedb = true;
        else if (option == "nocreatedb") updated.rolcreatedb = false;
        else if (option == "createrole") updated.rolcreaterole = true;
        else if (option == "nocreaterole") updated.rolcreaterole = false;
        else if (option == "inherit") updated.rolinherit = true;
        else if (option == "noinherit") updated.rolinherit = false;
        else if (option == "login") updated.rolcanlogin = true;
        else if (option == "nologin") updated.rolcanlogin = false;
        else if (option == "replication") updated.rolreplication = true;
        else if (option == "noreplication") updated.rolreplication = false;
        else if (option == "bypassrls") updated.rolbypassrls = true;
        else if (option == "nobypassrls") updated.rolbypassrls = false;
        else if (option == "connection" && i + 2 < tokens.size() &&
                 toLower(tokens[i + 1]) == "limit") {
            try {
                updated.rolconnlimit = std::stoi(tokens[i + 2]);
            } catch (...) {
                std::cout << "ERROR: invalid connection limit" << std::endl;
                return true;
            }
            if (updated.rolconnlimit < -1) {
                std::cout << "ERROR: connection limit must be -1 or greater" << std::endl;
                return true;
            }
            i += 2;
        } else if (option == "password" && i + 1 < tokens.size()) {
            const std::string password = stripQuotes(tokens[++i]);
            updated.rolpassword = toLower(password) == "null"
                                      ? std::string()
                                      : (password.rfind("SCRAM-SHA-256$", 0) == 0
                                             ? password
                                             : dbms::scram::makeRandomVerifier(password));
        } else if (option == "valid" && i + 2 < tokens.size() &&
                   toLower(tokens[i + 1]) == "until") {
            updated.rolvaliduntil = stripQuotes(tokens[i + 2]);
            i += 2;
        } else if (option == "encrypted" || option == "unencrypted") {
            // SCRAM is the only stored password format in this release.
        } else {
            std::cout << "ERROR: unsupported ALTER ROLE option: " << tokens[i] << std::endl;
            return true;
        }
        changed = true;
    }
    if (!changed || !authCatalog().updateAuthId(current->oid, updated)) {
        std::cout << "ERROR: ALTER ROLE failed" << std::endl;
        return true;
    }
    persistAuthCatalog();
    std::cout << "ALTER ROLE succeeded" << std::endl;
    return false;
}

bool DdlExecutor::executeAlterDefaultPrivileges(const AlterDefaultPrivilegesStmt* stmt,
                                                Session& s) {
    if (!stmt) {
        std::cout << "SQL syntax error: invalid ALTER DEFAULT PRIVILEGES statement" << std::endl;
        return true;
    }
    if (!checkDB(s)) return true;
    if (stmt->privileges.empty() || stmt->grantees.empty() || stmt->objectType.empty()) {
        std::cout << "SQL syntax error: ALTER DEFAULT PRIVILEGES requires privileges, object type, and grantee"
                  << std::endl;
        return true;
    }
    if (stmt->withGrantOption || stmt->grantOptionOnly) {
        std::cout << "ERROR: default privilege grant options are not supported yet" << std::endl;
        return true;
    }

    const std::string actor = effectiveSessionRole(s);
    const std::string owner = stmt->owner.empty()
                                  ? actor
                                  : canonicalRoleName(stmt->owner);
    if (owner.empty()) {
        std::cout << "ERROR: default privilege owner is required" << std::endl;
        return true;
    }
    if (owner != actor) {
        const auto actorAccount = authCatalog().getAuthIdByName(actor);
        if (!sessionIsAdmin(s) && (!actorAccount || !actorAccount->rolcreaterole)) {
            std::cout << "ERROR: permission denied to alter default privileges for role \""
                      << owner << "\"" << std::endl;
            return true;
        }
        if (!authCatalog().getAuthIdByName(owner)) {
            std::cout << "ERROR: role \"" << owner << "\" does not exist" << std::endl;
            return true;
        }
    }

    const std::string schema = stmt->schema.empty()
                                   ? "public"
                                   : canonicalRoleName(stmt->schema);
    if (!g_engine.schemaExists(s.currentDB, schema)) {
        std::cout << "ERROR: schema \"" << schema << "\" does not exist" << std::endl;
        return true;
    }

    std::string objectType = toLower(stripQuotes(trim(stmt->objectType)));
    if (objectType == "tables") objectType = "table";
    if (objectType != "table") {
        std::cout << "ERROR: ALTER DEFAULT PRIVILEGES currently supports TABLE/TABLES only"
                  << std::endl;
        return true;
    }

    using TablePrivilege = StorageEngine::TablePrivilege;
    std::vector<TablePrivilege> privileges;
    for (const auto& rawPrivilege : stmt->privileges) {
        const std::string privilege = toLower(stripQuotes(trim(rawPrivilege)));
        if (privilege == "select") privileges.push_back(TablePrivilege::Select);
        else if (privilege == "insert") privileges.push_back(TablePrivilege::Insert);
        else if (privilege == "update") privileges.push_back(TablePrivilege::Update);
        else if (privilege == "delete") privileges.push_back(TablePrivilege::Delete);
        else if (privilege == "truncate") privileges.push_back(TablePrivilege::Truncate);
        else if (privilege == "all") privileges.push_back(TablePrivilege::All);
        else {
            std::cout << "ERROR: invalid table privilege \"" << rawPrivilege << "\"" << std::endl;
            return true;
        }
    }

    const auto privilegeName = [](TablePrivilege privilege) {
        switch (privilege) {
            case TablePrivilege::Select: return std::string("select");
            case TablePrivilege::Insert: return std::string("insert");
            case TablePrivilege::Update: return std::string("update");
            case TablePrivilege::Delete: return std::string("delete");
            case TablePrivilege::Truncate: return std::string("truncate");
            case TablePrivilege::All: return std::string("all");
            default: return std::string();
        }
    };

    for (const auto privilege : privileges) {
        for (const auto& rawGrantee : stmt->grantees) {
            const std::string grantee = canonicalRoleName(rawGrantee);
            if (grantee.empty()) {
                std::cout << "ERROR: grantee name is required" << std::endl;
                return true;
            }
            if (stmt->revoke) {
                const std::vector<std::string> names =
                    privilege == TablePrivilege::All
                        ? std::vector<std::string>{"select", "insert", "update", "delete", "truncate", "all"}
                        : std::vector<std::string>{privilegeName(privilege)};
                for (const auto& name : names) {
                    g_engine.removeDefaultPrivilege(s.currentDB, owner, schema, objectType,
                                                    name, grantee);
                }
            } else {
                g_engine.addDefaultPrivilege(s.currentDB, owner, schema, objectType,
                                             privilegeName(privilege), grantee);
            }
        }
    }

    std::cout << "ALTER DEFAULT PRIVILEGES " << (stmt->revoke ? "revoked" : "granted")
              << " for role " << owner << " in schema " << schema << std::endl;
    return false;
}

// A query can read a materialized view through its backing table. TRUNCATE must
// check the SQL object's kind before it opens any physical table for writing.
static std::string resolveTruncateTarget(Session& session, const std::string& spelling,
                                         const CatalogManager& catalog,
                                         const std::vector<std::string>& searchPath) {
    CatalogManager::QualifiedName name;
    if (!CatalogManager::parseQualifiedName(spelling, name, true))
        throw DbError("42601", "invalid TRUNCATE table name");
    const auto& database = session.currentDB;
    const auto temporary = sessionTempSchemaName(session);
    if (name.schema == "pg_temp") name.schema = temporary;
    if (!name.schema.empty() && name.schema != temporary &&
        !catalog.getNamespaceByName(name.schema) && !g_engine.schemaExists(database, name.schema))
        throw DbError("3F000", "schema \"" + name.schema + "\" does not exist");
    std::vector<std::string> qualified;
    if (!name.schema.empty()) qualified.push_back(name.schema);
    for (const auto& schema : name.schema.empty() ? searchPath : qualified) {
        const auto ns = catalog.getNamespaceByName(schema);
        const auto relation = ns ? catalog.getClassByName(name.name, ns->oid) : std::nullopt;
        if (relation && relation->relkind != 'r' && relation->relkind != 'p')
            throw DbError("42809", "relation \"" + spelling + "\" is not a table");
        if (schema == temporary) {
            if (session.tempTables.count(name.name) || session.transientTempTables.count(name.name)) {
                const auto physical = tempTablePrefix(session, name.name);
                g_engine.noteTemporaryRelationAccess(database, physical);
                return physical;
            }
            continue;
        }
        if (schema == "pg_catalog") {
            if (relation) {
                requireWritableBuiltinRelation(schema, name.name);
                throw DbError("0A000", "truncating system catalogs is not supported");
            }
            continue;
        }
        const auto physical = schema == "public" ? name.name : schema + "__" + name.name;
        if (!session_temp::physicalPrefix(physical).empty()) continue;
        if (!relation && (g_engine.viewExists(database, physical) ||
            g_engine.viewExists(database, schema + "." + name.name) ||
            g_engine.resolveMaterializedView(database, schema, name.name)))
            throw DbError("42809", "relation \"" + spelling + "\" is not a table");
        if (g_engine.tableExists(database, physical)) return physical;
        if (schema == "public" && g_engine.tableExists(database, "public__" + name.name))
            return "public__" + name.name;
        if (relation) break;
    }
    throw DbError("42P01", "relation \"" + spelling + "\" does not exist");
}

bool DdlExecutor::executeTruncate(const TruncateStmt* stmt, Session& s) {
    if (!stmt || stmt->targets.empty()) {
        std::cout << "SQL syntax error: TRUNCATE requires at least one table" << std::endl;
        return true;
    }
    if (!checkDB(s)) return true;

    const bool standalone = !g_engine.inTransaction();
    const auto walMode = standalone ? StorageEngine::TruncateWalMode::Autocommit
                                    : StorageEngine::TruncateWalMode::Immediate;
    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    // Freeze catalog membership while discovering the group and taking its locks.
    if (!txn.begin(DdlTransaction::SnapshotTiming::BeforeChange)) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }
    const bool administrator = sessionIsAdmin(s);
    std::set<std::string> actorRoles, truncateGrants;
    if (!administrator) {
        const auto roles = authCatalog().inheritedPrivilegeRoleNames(effectiveSessionRole(s));
        actorRoles.insert(roles.begin(), roles.end());
        truncateGrants = g_engine.tableTruncateGrants(s.currentDB, actorRoles);
    }
    const auto checkTruncatePrivilege = [&](const std::string& name) {
        if (administrator || truncateGrants.count(name) ||
            actorRoles.count(g_engine.getTableSchema(s.currentDB, name).owner)) return;
        throw DbError("42501", "permission denied for table " + CatalogService::logicalName(name).name);
    };
    // Lock in a stable order, but dispatch statement triggers in the SQL
    // target order, including descendants and then referencing tables.
    std::vector<std::string> triggerOrder;
    std::set<std::string> targets, permissionChecked;
    std::optional<InheritanceTraversal> inheritance;
    // The database metadata lock freezes the catalog for the entire
    // discovery pass. Validate its generation once for the whole list.
    const auto catalogLease = g_engine.catalogService().acquire(s.currentDB);
    // PostgreSQL visits inheritance siblings and each round of new FK
    // dependents in OID order. Look up each OID once, outside the sort.
    const auto orderRelations = [&](std::vector<std::string>& names) {
        if (names.size() < 2) return;
        std::vector<std::pair<Oid, std::string>> keyed;
        keyed.reserve(names.size());
        for (auto& physical : names) {
            const auto name = CatalogService::logicalName(physical);
            const auto ns = catalogLease->getNamespaceByName(name.schema.empty() ? "public" : name.schema);
            const auto table = ns ? catalogLease->getClassByName(name.name, ns->oid) : std::nullopt;
            keyed.emplace_back(table ? table->oid : INVALID_OID, std::move(physical));
        }
        std::sort(keyed.begin(), keyed.end());
        for (size_t i = 0; i < names.size(); ++i) names[i] = std::move(keyed[i].second);
    };
    const auto searchPath = effectiveRelationSearchPath(&s);
    for (const auto& target : stmt->targets) {
        const auto name = resolveTruncateTarget(s, target.tableName, *catalogLease, searchPath);
        // A later explicit name still needs permission even if an earlier
        // parent already added it through inheritance.
        if (permissionChecked.insert(name).second) {
            checkTruncatePrivilege(name);
            checkPortalUse(s, name, "TRUNCATE");
        }
        if (!targets.insert(name).second) continue;
        triggerOrder.push_back(name);
        if (target.only) {
            if (g_engine.getTableSchema(s.currentDB, name).partitionType != TableSchema::PartitionType::None)
                throw DbError("42809", "cannot truncate only a partitioned table");
        } else {
            if (!inheritance)
                inheritance.emplace(inheritance_graph::read(g_engine.dbPath(s.currentDB) / ".inherits"));
            inheritance->includeDescendants(name, targets, &triggerOrder, orderRelations);
        }
    }
    const session_temp::RelationVisibility visible(&s);
    // Inheritance lists include session-local descendants. Like PostgreSQL,
    // a parent command must never clear another session's temporary table.
    for (auto it = targets.begin(); it != targets.end();) {
        if (!visible.includes(*it)) it = targets.erase(it);
        else ++it;
    }

    // An ordinary inheritance child does not inherit its parent's foreign keys.
    // Cascade through actual references, scanning each table's schema at most once.
    std::map<std::string, std::vector<std::string>> referencingTables;
    std::vector<std::pair<std::string, std::string>> unresolvedReferences;
    auto names = g_engine.getTableNames(s.currentDB);
    names.erase(std::remove_if(names.begin(), names.end(), [&visible](const auto& name) {
        return !visible.includes(name);
    }), names.end());
    const std::set<std::string> physicalNames(names.begin(), names.end());
    for (auto [candidate, reference] : g_engine.truncateForeignKeyReferences(s.currentDB, names, targets)) {
        if (!physicalNames.count(reference)) {
            if (reference.find('.') == std::string::npos) {
                unresolvedReferences.emplace_back(reference, candidate);
                continue;
            }
            reference = resolveTableName(s, reference);
        }
        if (stmt->cascade) {
            referencingTables[reference].push_back(candidate);
        } else if (targets.count(reference)) {
            std::cout << "ERROR: cannot truncate table because table \"" << candidate
                      << "\" references it; use CASCADE (SQLSTATE 0A000)" << std::endl;
            return true;
        }
    }
    if (stmt->cascade) {
        for (size_t next = 0; next < triggerOrder.size();) {
            std::vector<std::string> added;
            for (; next < triggerOrder.size(); ++next) {
                if (!targets.count(triggerOrder[next])) continue;
                const auto incoming = referencingTables.find(triggerOrder[next]);
                if (incoming == referencingTables.end()) continue;
                for (const auto& child : incoming->second)
                    if (targets.insert(child).second) added.push_back(child);
            }
            orderRelations(added);
            for (auto& child : added) {
                checkTruncatePrivilege(child);
                emitNotice("truncate cascades to table \"" +
                           CatalogService::logicalName(child).name + "\"");
                triggerOrder.push_back(std::move(child));
            }
        }
    }
    // Older files can contain a bare relation name without its original search path.
    if (!unresolvedReferences.empty()) {
        std::set<std::string> logicalNames;
        for (const auto& name : targets) logicalNames.insert(CatalogService::logicalName(name).name);
        for (const auto& [reference, owner] : unresolvedReferences) {
            if (!targets.count(owner) && logicalNames.count(reference)) {
                std::cout << "ERROR: ambiguous legacy foreign key target requires migration (SQLSTATE 0A000)" << std::endl;
                return true;
            }
        }
    }

    for (const auto& name : targets) {
        if (!g_engine.tableExists(s.currentDB, name)) {
            std::cout << "TRUNCATE found missing inherited table \"" << name << "\"" << std::endl;
            return true;
        }
    }

    std::vector<std::tuple<std::string, int64_t, Oid>> ownedSequencesToRestart;
    if (stmt->restartIdentity) {
        try {
            const auto& catalog = *catalogLease;
            std::set<std::string> plannedSequences;
            for (const auto& name : targets) {
                if (!administrator) {
                    const auto stored = g_engine.getTableSchema(s.currentDB, name);
                    if (!actorRoles.count(stored.owner) && std::any_of(stored.cols.begin(), stored.cols.end(),
                            [](const Column& col) { return col.isAutoIncrement && col.identitySequenceOid == 0; }))
                        throw DbError("42501", "must own the table to restart its legacy anonymous sequence");
                }
                const auto tableName = CatalogService::logicalName(name);
                const std::string schema = tableName.schema.empty() ? "public" : tableName.schema;
                const auto ns = catalog.getNamespaceByName(schema);
                const auto table = ns ? catalog.getClassByName(tableName.name, ns->oid) : std::nullopt;
                if (!table) continue; // Legacy anonymous identities remain below.
                for (const auto& dependency : catalog.findRefs(PgClassOid_Class, table->oid, -1)) {
                    if (dependency.classid != PgClassOid_Class || dependency.objsubid != 0 ||
                        dependency.refobjsubid <= 0 ||
                        (dependency.deptype != 'a' && dependency.deptype != 'i')) continue;
                    const auto sequence = catalog.getClass(dependency.objid);
                    if (!sequence || sequence->relkind != 'S') continue;
                    if (!administrator) {
                        const auto owner = authCatalog().getAuthId(sequence->relowner);
                        if (!owner || !actorRoles.count(owner->rolname))
                            throw DbError("42501", "must be owner of sequence " + sequence->relname);
                    }
                    const auto sequenceNamespace = catalog.getNamespace(sequence->relnamespace);
                    if (!sequenceNamespace) {
                        std::cout << "ERROR: owned sequence namespace is missing (SQLSTATE XX001)" << std::endl;
                        return true;
                    }
                    const std::string storageName = sequenceStorageName(sequenceNamespace->nspname, sequence->relname);
                    if (!plannedSequences.insert(storageName).second) continue;
                    SequenceInfo info;
                    if (g_engine.getSequenceInfo(s.currentDB, storageName, info) != DBStatus::OK) {
                        std::cout << "ERROR: cannot read owned sequence (SQLSTATE XX001)" << std::endl;
                        return true;
                    }
                    ownedSequencesToRestart.emplace_back(storageName, info.start, sequence->oid);
                }
            }
        } catch (const DbError&) {
            throw;
        } catch (const std::exception& error) {
            std::cout << "ERROR: cannot plan owned sequence restart: " << error.what()
                      << " (SQLSTATE XX001)" << std::endl;
            return true;
        }
    }

    // A synchronous trigger can run another TRUNCATE. Metadata locks
    // are reentrant, so they cannot detect reuse of an outer target.
    struct ActiveTruncate {
        const std::set<std::string>& relations;
        const ActiveTruncate*& head;
        const ActiveTruncate* parent;
        ~ActiveTruncate() { head = parent; }
    };
    static thread_local const ActiveTruncate* active = nullptr;
    for (auto outer = active; outer; outer = outer->parent) {
        for (const auto& name : targets) {
            if (outer->relations.count(name))
                throw DbError("55006", "cannot TRUNCATE \"" + CatalogService::logicalName(name).name +
                              "\" because it is being used by active queries in this session");
        }
    }
    const ActiveTruncate current{targets, active, active};
    active = &current;

    for (const auto& name : targets)
        if (!permissionChecked.count(name)) checkPortalUse(s, name, "TRUNCATE");

    // Acquire every target before copying rollback files or changing a heap.
    // A conflict on the last table leaves the earlier tables untouched.
    auto& locks = g_engine.getLockManager();
    for (const auto& name : targets) {
        if (!locks.lockMetadata(name))
            throw DbError(locks.lastTableLockWasDeadlock() ? "40P01" : "55P03",
                          "could not obtain lock on relation \"" + name + "\"");
    }

    // Read and validate one consistent set before any user code runs.
    // A trigger can write outside this group, so the table-only undo log
    // cannot cover a failed trigger or an interrupted statement.
    std::vector<StorageEngine::Trigger> definitions;
    if (!g_engine.tryGetAllTriggers(s.currentDB, definitions))
        throw DbError("XX001", "could not read TRUNCATE triggers");
    using Firings = std::vector<const StorageEngine::Trigger*>;
    std::map<std::string, Firings> before, after;
    for (const auto& trigger : definitions) {
        if (!trigger.enabled || trigger.event != "truncate" || !targets.count(trigger.tableName)) continue;
        if (trigger.forEachRow || !trigger.transitions.empty() ||
            (trigger.timing != "before" && trigger.timing != "after"))
            throw DbError("0A000", "invalid TRUNCATE trigger definition, recreate it FOR EACH STATEMENT");
        if (!g_engine.hasTriggerExecutor())
            throw DbError("0A000", "TRUNCATE trigger executor is unavailable");
        (trigger.timing == "before" ? before : after)[trigger.tableName].push_back(&trigger);
    }
    const auto fire = [&](auto& groups) {
        if (groups.empty()) return;
        for (const auto& name : triggerOrder) {
            const auto group = groups.find(name);
            if (group == groups.end()) continue;
            auto& triggers = group->second;
            std::sort(triggers.begin(), triggers.end(),
                      [](const auto* a, const auto* b) { return a->name < b->name; });
            for (const auto* trigger : triggers) g_engine.executeStatementTrigger(*trigger);
        }
    };

    bool tableUndo = false;
    if (standalone) {
        auto undo = StorageEngine::TruncateUndoResult::Unsupported;
        if (!stmt->restartIdentity && before.empty() && after.empty()) {
            undo = g_engine.beginStandaloneTruncateUndo(s.currentDB, targets);
        }
        tableUndo = undo == StorageEngine::TruncateUndoResult::Ready;
        if (undo == StorageEngine::TruncateUndoResult::Error ||
            (!tableUndo && !txn.enableSnapshotRollback())) {
            std::cout << "TRUNCATE could not save its rollback data" << std::endl;
            return true;
        }
    } else if (!txn.prepareSnapshot()) {
        std::cout << "TRUNCATE could not save its rollback data" << std::endl;
        return true;
    }
    if (!tableUndo) txn.markSnapshotDirty();
    fire(before);
    for (const auto& name : targets) {
        const DBStatus result = g_engine.truncateTable(s.currentDB, name, walMode);
        if (result != DBStatus::OK) {
            txn.rollback();
            throw DbError(sqlstateForDBStatus(result), "could not truncate table " + name);
        }
        if (stmt->restartIdentity) {
            const TableSchema table = g_engine.getTableSchema(s.currentDB, name);
            for (size_t i = 0; i < table.len(); ++i) {
                if (table.cols[i].isAutoIncrement && table.cols[i].identitySequenceOid == 0) {
                    g_engine.resetSequence(s.currentDB, name, table.cols[i].dataName, 1);
                }
            }
        }
        g_engine.bufferLogicalTruncate(s.currentDB, name);
    }
    for (const auto& [sequenceName, start, sequenceOid] : ownedSequencesToRestart) {
        const DBStatus status = g_engine.alterSequence(s.currentDB, sequenceName, true, start, false, 0);
        if (status != DBStatus::OK) {
            std::cout << "ERROR: cannot restart owned sequence (SQLSTATE "
                      << sqlstateForDBStatus(status) << ")" << std::endl;
            return true;
        }
        s.sequenceReservations->erase(sequenceOid);
    }
    fire(after);
    if (!txn.commit()) {
        std::cout << "TRUNCATE commit failed" << std::endl;
        return true;
    }

    std::cout << "TRUNCATE TABLE completed (" << targets.size() << " table(s))" << std::endl;
    log(s.username, "truncate table", getTime());
    return false;
}

bool DdlExecutor::executeDropRole(const DropStmt* stmt, Session& s) {
    if (!stmt || stmt->objectNames.empty()) {
        std::cout << "SQL syntax error: role name is required" << std::endl;
        return true;
    }
    if (!checkAdmin(s)) return true;
    for (const auto& rawName : stmt->objectNames) {
        const std::string roleName = canonicalRoleName(rawName);
        if (!roleExists(roleName)) {
            if (stmt->ifExists) {
                {
                    std::ostringstream diagnostic;
                    diagnostic << "role \"" << roleName << "\" does not exist, skipping";
                    dbms::emitNotice(diagnostic.str());
                }
                continue;
            }
            std::cout << "ERROR: role \"" << roleName << "\" does not exist" << std::endl;
            return true;
        }
        if (!dropRole(roleName)) {
            std::cout << "ERROR: could not drop role \"" << roleName << "\"" << std::endl;
            return true;
        }
    }
    std::cout << "DROP ROLE succeeded" << std::endl;
    return false;
}

namespace {
bool validNamespaceName(const std::string& name) {
    return !name.empty() && name.size() < MAX_TABLE_NAME_LEN &&
        name.find('\0') == std::string::npos && name.find('/') == std::string::npos &&
        name.find('\\') == std::string::npos && name != "." && name != "..";
}

}

SchemaNamespaceResult createSchemaNamespace(StorageEngine& engine,
    const std::string& database, const std::string& name, Session* sqlSession) try {
    if (!engine.databaseExists(database))
        return {DBStatus::DATABASE_NOT_FOUND, "database does not exist", {}};
    if (!validNamespaceName(name))
        return {DBStatus::INVALID_ARGUMENT, "invalid schema name", {}};
    if (engine.inTransaction() && engine.transactionDatabase() != database)
        return {DBStatus::INVALID_VALUE, "namespace operation belongs to another transaction database", {}};
    if (engine.isReadOnly()) throw DbError("25006", "cannot create schema in a read-only transaction");
    std::error_code markerError;
    const auto existingMarker = std::filesystem::symlink_status(
        engine.dbPath(database) / (".schema_" + name), markerError);
    if (markerError && markerError != std::errc::no_such_file_or_directory)
        return {DBStatus::IO_ERROR, "cannot inspect namespace marker", {}};
    if (std::filesystem::exists(existingMarker))
        return {DBStatus::TABLE_ALREADY_EXISTS, "schema already exists", {}};
    DdlTransaction txn(engine, database, sqlSession);
    txn.enableSnapshotRollback();
    if (!txn.begin())
        return {DBStatus::IO_ERROR, "namespace transaction begin failed", {}};
    // Publication and reentrant column/default synchronization must use one
    // actual engine-owned model. Cold acquire() intentionally does not cache
    // a pure lease; establish the mutable generation before retaining it.
    (void)engine.catalogService().get(database);
    const auto catalogOwner = engine.catalogService().acquire(database);
    auto& catalog = *catalogOwner;
    if (catalog.findNamespaceByName(name))
        return {DBStatus::TABLE_ALREADY_EXISTS, "schema already exists", {}};
    // Only an explicit SQL caller has a role owner. Native callers without
    // that context must not borrow another thread-local session's role.
    Oid namespaceOwner=INVALID_OID;
    if(sqlSession) {
        const auto role=authCatalog().getAuthIdByName(effectiveSessionRole(*sqlSession));
        if(role)namespaceOwner=role->oid;
    }
    // Persisting a new catalog or marker is covered by the same image.
    txn.markSnapshotDirty();
    const DBStatus marker = engine.createSchemaMarker(database, name);
    if (marker != DBStatus::OK) return {marker, "schema marker publication failed", {}};
    catalog.createNamespace(name, namespaceOwner);
    if (!catalog.persistAll())
        return {DBStatus::IO_ERROR, "schema catalog publication failed", {}};
    txn.recordCreate(DdlObjectKind::Schema, name);
    if (!txn.commit())
        return {DBStatus::IO_ERROR, "namespace transaction commit failed", {}};
    return {};
} catch (const DbError& error) {
    if (error.sqlState() == "58030")
        return {DBStatus::IO_ERROR, error.what(), {}};
    throw;
} catch (const std::bad_alloc&) {
    return {DBStatus::OUT_OF_MEMORY, "namespace allocation failed", {}};
} catch (const std::exception& error) {
    return {DBStatus::IO_ERROR, error.what(), {}};
}

namespace {
bool routineUsesType(const PgProcRow& proc, Oid type, Oid array);
}

SchemaNamespaceResult dropSchemaNamespace(StorageEngine& engine,
    const std::string& database, const std::string& name, bool cascade,
    Session* sqlSession) try {
    if (!engine.databaseExists(database))
        return {DBStatus::DATABASE_NOT_FOUND, "database does not exist", {}};
    if (!validNamespaceName(name))
        return {DBStatus::INVALID_ARGUMENT, "invalid schema name", {}};
    if (engine.inTransaction() && engine.transactionDatabase() != database)
        return {DBStatus::INVALID_VALUE, "namespace operation belongs to another transaction database", {}};
    if (engine.isReadOnly()) throw DbError("25006", "cannot drop schema in a read-only transaction");
    if (name == information_schema::schema)
        return {DBStatus::INVALID_VALUE, "cannot drop a system schema", {}};
    if (!engine.schemaExists(database, name)) {
        bool catalogExists = false;
        for (const auto& entry : engine.catalogService().metadataSnapshot(database).namespaces)
            catalogExists = catalogExists || entry.nspname == name;
        if (!catalogExists)
            return {DBStatus::TABLE_NOT_FOUND, "schema does not exist", {}};
    }
    DdlTransaction txn(engine, database, sqlSession);
    txn.enableSnapshotRollback();
    if (!txn.begin())
        return {DBStatus::IO_ERROR, "namespace transaction begin failed", {}};

    enum class Kind { Domain, Composite, Enum, Shell, Udt, Function,
                      TableFunction, Procedure, Collation };
    struct Auxiliary { Kind kind; std::string name; std::string schema; };
    std::vector<Auxiliary> auxiliary;
    // Enum sidecars store decoded names (schema + "." + name), not SQL.
    // Quotes, dots and case in either component must retain their actual
    // catalog namespace; reparsing these bytes can reject or steal an owner.
    const auto enumMetadata = engine.catalogService().metadataSnapshot(database);
    std::map<std::string, std::string> enumNamespaces;
    for (const auto& type : enumMetadata.types) {
        if (type.typtype != 'e') continue;
        const auto space = std::find_if(enumMetadata.namespaces.begin(), enumMetadata.namespaces.end(),
            [&](const auto& row) { return row.oid == type.typnamespace; });
        if (space == enumMetadata.namespaces.end())
            throw DbError("XX001", "enum has no namespace metadata");
        const auto physical = space->nspname == "public"
            ? type.typname : space->nspname + "." + type.typname;
        if (!enumNamespaces.emplace(physical, space->nspname).second)
            throw DbError("XX001", "ambiguous enum auxiliary namespace identity");
    }
    const auto belongs = [&](const std::string& spelling, bool enumName = false) {
        if (enumName) {
            const auto actual = enumNamespaces.find(spelling);
            if (actual != enumNamespaces.end()) return actual->second == name;
        }
        // Preserve legacy unregistered auxiliary objects and the existing
        // SQL-spelling contract for the other sidecar formats.
        CatalogManager::QualifiedName identity;
        if (!CatalogManager::parseQualifiedName(spelling, identity, true) ||
            identity.name.empty()) throw DbError("XX001", "invalid auxiliary namespace identity");
        return (identity.schema.empty() ? "public" : identity.schema) == name;
    };
    const auto add = [&](const std::vector<std::string>& names, Kind kind) {
        for (const auto& spelling : names)
            if (belongs(spelling, kind == Kind::Enum)) auxiliary.push_back({kind, spelling, {}});
    };
    std::vector<std::string> shells;
    DBStatus status = loadShellTypes(database, shells);
    if (status != DBStatus::OK) return {status, "shell-type preflight failed", {}};
    std::vector<UdtMeta> udts;
    status = loadUdtMeta(database, udts);
    if (status != DBStatus::OK) return {status, "UDT preflight failed", {}};
    add(engine.getDomainNames(database), Kind::Domain);
    // Composite names are decoded physical keys, not SQL spellings. New
    // records retain the producer's actual pair in the same atomic file.
    // Dotted V1 keys cannot distinguish public."s.t" from s.t; no prefix
    // or live-schema heuristic can safely authorize their destruction.
    for (const auto& physical : engine.getCompositeTypeNames(database)) {
        const auto composite=engine.getCompositeType(database,physical);
        if (composite.name.empty())
            throw DbError("XX001","composite auxiliary metadata disappeared");
        std::string owner=composite.schema;
        if (owner.empty()) {
            if (physical.find('.')!=std::string::npos)
                throw DbError("XX001","ambiguous legacy composite namespace identity");
            owner="public";
        } else if (!engine.schemaExists(database,owner))
            throw DbError("XX001","composite auxiliary namespace does not exist");
        if (owner==name) auxiliary.push_back({Kind::Composite,physical,{}});
    }
    add(engine.getEnumTypeNames(database), Kind::Enum);
    add(shells, Kind::Shell);
    for (const auto& value : udts)
        if (belongs(value.name)) auxiliary.push_back({Kind::Udt, value.name, {}});
    // Scalar functions already have separate canonical namespace directories.
    // A decoded public name containing a dot is not a joined namespace.
    for (const auto& function : engine.getUDFNames(database, name))
        auxiliary.push_back({Kind::Function, function, name});
    add(engine.getTVFNames(database), Kind::TableFunction);
    for (const auto& procedure : engine.getProcedureNames(database, name))
        auxiliary.push_back({Kind::Procedure, procedure, name});
    for (const auto& collation : engine.getCollationNames(database)) {
        const auto identity = CatalogService::logicalName(collation);
        if ((identity.schema.empty() ? "public" : identity.schema) == name)
            auxiliary.push_back({Kind::Collation, collation, {}});
    }

    (void)engine.catalogService().get(database);
    const auto catalogOwner = engine.catalogService().acquire(database);
    auto& catalog = *catalogOwner;
    const auto namespaceRow = catalog.getNamespaceByName(name);
    const bool markerExists = engine.schemaExists(database, name);
    if (!namespaceRow) {
        if (!markerExists && auxiliary.empty())
            return {DBStatus::TABLE_NOT_FOUND, "schema does not exist", {}};
        return {DBStatus::CORRUPTED_DATA, "storage namespace has no catalog identity", {}};
    }
    if (!markerExists)
        return {DBStatus::CORRUPTED_DATA, "catalog namespace has no physical marker", {}};
    if (!cascade && !auxiliary.empty())
        return {DBStatus::INVALID_VALUE, "schema has dependent auxiliary objects", {}};
    const Oid namespaceOid = namespaceRow->oid;
    const auto behavior = cascade ? CatalogManager::DropBehavior::Cascade
                                  : CatalogManager::DropBehavior::Restrict;
    auto plan = catalog.planDrop(PgClassOid_Namespace, namespaceOid, behavior);
    if (!plan.ok()) return {DBStatus::INVALID_VALUE, plan.error, {}};

    // Low-level createTable intentionally does not register pg_class. Its
    // unregistered physical names retain the documented plain/schema__name
    // contract. A registered relation's copied canonical catalog identity
    // always wins, so public."owner_schema__t" is never misclassified.
    std::map<std::string, std::string> registered;
    std::map<std::string, Oid> registeredRelations;
    for (const auto& relation : catalog.listClasses()) {
        if (relation.relkind != 'r' && relation.relkind != 'p') continue;
        const auto schema = catalog.getNamespace(relation.relnamespace);
        if (!schema) return {DBStatus::CORRUPTED_DATA, "relation namespace is missing", {}};
        const std::string physical = schema->nspname == "public"
            ? relation.relname : schema->nspname + "__" + relation.relname;
        if (!registered.emplace(physical, schema->nspname).second)
            return {DBStatus::CORRUPTED_DATA, "ambiguous physical relation namespace", {}};
        registeredRelations.emplace(physical, relation.oid);
    }
    std::set<std::string> materializedHeaps;
    for (const auto& view : engine.getMaterializedViewNames(database))
        materializedHeaps.insert(StorageEngine::materializedViewPrefix(view));
    std::vector<std::string> storageOnlyTables;
    for (const auto& tableName : engine.getTableNames(database)) {
        if (registered.count(tableName) || materializedHeaps.count(tableName)) continue;
        const TableSchema table = engine.getTableSchema(database, tableName);
        if (table.isTemporary) continue;
        const auto identity = CatalogService::logicalName(tableName);
        if ((identity.schema.empty() ? "public" : identity.schema) == name)
            storageOnlyTables.push_back(tableName);
    }
    if (!cascade && !storageOnlyTables.empty())
        return {DBStatus::INVALID_VALUE, "schema has dependent storage-only relations", {}};

    // Older catalogs do not encode attribute->type or domain->base edges.
    // Derive these real typed dependencies from the copied descriptor, not
    // a name prefix, and prepare the column work before removing any type.
    const auto metadata = catalog.metadataSnapshot();
    std::set<Oid> droppedTypes, droppedRelations;
    for (const auto& object : plan.objectsToDrop) {
        if (object.first == PgClassOid_Type) droppedTypes.insert(object.second);
        if (object.first == PgClassOid_Class) droppedRelations.insert(object.second);
    }
    if (sqlSession && PortalRelations::active()) {
        for (const auto& [physical, oid] : registeredRelations)
            if (droppedRelations.count(oid)) checkPortalUse(*sqlSession, physical, "DROP TABLE");
    }
    for (const auto& type : metadata.types) {
        if (type.typtype != 'c' || !droppedTypes.count(type.oid)) continue;
        const auto relation = catalog.getClass(type.typrelid);
        if (!relation || relation->relkind != 'c') continue;
        for (const auto& routine : metadata.routines) {
            if (routine.pronamespace != namespaceOid && routineUsesType(routine, type.oid, type.typarray))
                return {DBStatus::FEATURE_NOT_SUPPORTED, "cannot yet cascade a composite type to a routine in another schema", {}};
        }
    }
    std::vector<Oid> additionalDomains;
    bool expanded;
    do {
        expanded = false;
        for (const auto& type : metadata.types) {
            if (type.typtype != 'd' || !droppedTypes.count(type.typbasetype) ||
                droppedTypes.count(type.oid)) continue;
            droppedTypes.insert(type.oid);
            if (type.typarray) droppedTypes.insert(type.typarray);
            additionalDomains.push_back(type.oid);
            expanded = true;
        }
    } while (expanded);
    if (!cascade && !additionalDomains.empty())
        return {DBStatus::INVALID_VALUE, "schema has dependent domains", {}};
    for (auto it = additionalDomains.rbegin(); it != additionalDomains.rend(); ++it) {
        const auto type = catalog.getType(*it);
        const auto schema = type ? catalog.getNamespace(type->typnamespace) : std::nullopt;
        if (!schema) return {DBStatus::CORRUPTED_DATA, "dependent domain namespace is missing", {}};
        const std::string identity = domainQuotedIdentifier(schema->nspname) + "." +
            domainQuotedIdentifier(type->typname);
        if (engine.getDomain(database, identity).name.empty())
            return {DBStatus::CORRUPTED_DATA, "dependent domain has no physical metadata", {}};
        auxiliary.push_back({Kind::Domain, identity, {}});
    }
    // Derived domains precede their old-format parent types in the catalog
    // plan. Existing namespace/type objects are not duplicated.
    std::vector<std::pair<Oid, Oid>> extendedPlan;
    for (auto it = additionalDomains.rbegin(); it != additionalDomains.rend(); ++it)
        extendedPlan.emplace_back(PgClassOid_Type, *it);
    extendedPlan.insert(extendedPlan.end(), plan.objectsToDrop.begin(), plan.objectsToDrop.end());
    plan.objectsToDrop = std::move(extendedPlan);

    struct ColumnAction { std::string table, column; Oid relation; int16_t ordinal; };
    std::vector<ColumnAction> columns;
    std::set<std::pair<std::string, std::string>> columnIdentities;
    for (const auto& attribute : metadata.attributes) {
        if (attribute.attisdropped || !droppedTypes.count(attribute.atttypid) ||
            droppedRelations.count(attribute.attrelid)) continue;
        const auto relation = catalog.getClass(attribute.attrelid);
        if (!relation || (relation->relkind != 'r' && relation->relkind != 'p'))
            return {DBStatus::FEATURE_NOT_SUPPORTED, "dependent typed view column cannot be removed safely", {}};
        std::string physical;
        std::string error;
        if (!catalogTableStorageName(catalog, *relation, physical, error))
            return {DBStatus::CORRUPTED_DATA, error, {}};
        const auto table = engine.getTableSchema(database, physical);
        if (attribute.attnum <= 0 || std::none_of(table.cols.begin(), table.cols.end(),
                [&](const auto& column) { return column.dataName == attribute.attname; }))
            return {DBStatus::CORRUPTED_DATA, "dependent column has no physical field", {}};
        columns.push_back({physical, attribute.attname, attribute.attrelid, attribute.attnum});
        columnIdentities.emplace(physical, attribute.attname);
    }
    std::set<std::pair<std::string, std::string>> domainIdentities;
    for (const auto& object : auxiliary) {
        if (object.kind != Kind::Domain) continue;
        CatalogManager::QualifiedName domain;
        if (!CatalogManager::parseQualifiedName(object.name, domain, true))
            return {DBStatus::CORRUPTED_DATA, "invalid domain cleanup identity", {}};
        domainIdentities.emplace(domain.schema.empty() ? "public" : domain.schema, domain.name);
    }
    const std::set<std::string> removedStorageOnly(storageOnlyTables.begin(), storageOnlyTables.end());
    for (const auto& physical : engine.getTableNames(database)) {
        const auto registeredRelation = registeredRelations.find(physical);
        if (removedStorageOnly.count(physical) || materializedHeaps.count(physical) ||
            (registeredRelation != registeredRelations.end() && droppedRelations.count(registeredRelation->second)))
            continue;
        const auto table = engine.getTableSchema(database, physical);
        for (size_t i = 0; i < table.len(); ++i) {
            const auto& column = table.cols[i];
            if (column.domainName.empty()) continue;
            CatalogManager::QualifiedName domain;
            if (!CatalogManager::parseQualifiedName(stored_domain::name(column), domain, true))
                return {DBStatus::CORRUPTED_DATA, "invalid physical column domain identity", {}};
            if (!domainIdentities.count({domain.schema.empty() ? "public" : domain.schema, domain.name}) ||
                columnIdentities.count({physical, column.dataName})) continue;
            // A registered relation must corroborate its own domain columns
            // in pg_attribute. Low-level createTable explicitly need not
            // register a relation; preserve that contract while removing its
            // real physical dependent column, not the whole external table.
            if (registeredRelation != registeredRelations.end())
                return {DBStatus::CORRUPTED_DATA, "registered domain column lacks consistent catalog type identity", {}};
            columns.push_back({physical, column.dataName, INVALID_OID, static_cast<int16_t>(i + 1)});
            columnIdentities.emplace(physical, column.dataName);
        }
    }
    if (!cascade && !columns.empty())
        return {DBStatus::INVALID_VALUE, "schema has dependent typed columns", {}};
    std::sort(columns.begin(), columns.end(), [](const auto& left, const auto& right) {
        return left.table == right.table ? left.ordinal > right.ordinal : left.table < right.table;
    });

    // Every physical, auxiliary and catalog mutation is statement-atomic,
    // including outer transactions and their savepoints.
    txn.markSnapshotDirty();
    SchemaNamespaceResult result;
    for (const auto& column : columns) {
        detail::DdlRewriteScope rewriting(txn, engine, database, column.table);
        const auto columnStatus = engine.alterTableDropColumn(database, column.table, column.column);
        if (columnStatus != DBStatus::OK)
            return {columnStatus, "dependent column removal failed: " + column.table + "." + column.column, {}};
        if (column.relation == INVALID_OID) continue;
        const auto relation = catalog.getClass(column.relation);
        const auto schema = relation ? catalog.getNamespace(relation->relnamespace) : std::nullopt;
        if (!schema || !dropOwnedSequencesForColumn(catalog, database, column.table,
                domainQuotedIdentifier(schema->nspname) + "." + domainQuotedIdentifier(relation->relname),
                column.relation, column.ordinal, column.column, true, result.droppedSequences, engine) ||
            !catalog.dropColumnMetadata(column.relation, column.ordinal) ||
            !synchronizeTableAttributesInCatalog(database, column.table, nullptr, engine, column.relation))
            return {DBStatus::CORRUPTED_DATA, "dependent column catalog update failed", {}};
    }
    if (!executeSchemaPhysicalDropPlan(engine, catalog, database, plan, cascade,
            storageOnlyTables, result.droppedSequences, result.error)) {
        result.status = DBStatus::INVALID_VALUE;
        return result;
    }
    for (const auto& object : auxiliary) {
        DdlObjectKind ddlKind = DdlObjectKind::Type;
        switch (object.kind) {
            case Kind::Domain:
                status = engine.dropDomain(database, object.name);
                ddlKind = DdlObjectKind::Domain; break;
            case Kind::Composite: status = engine.dropCompositeType(database, object.name); break;
            case Kind::Enum: status = engine.dropEnumType(database, object.name); break;
            case Kind::Shell: status = removeShellType(database, object.name); break;
            case Kind::Udt: status = removeUdtMeta(database, object.name); break;
            case Kind::Function:
                status = engine.dropUDF(database, object.name, object.schema);
                ddlKind = DdlObjectKind::Function; break;
            case Kind::TableFunction:
                status = engine.dropTVF(database, object.name);
                ddlKind = DdlObjectKind::Function; break;
            case Kind::Procedure:
                status = engine.dropProcedure(database, object.name, object.schema);
                ddlKind = DdlObjectKind::Procedure; break;
            case Kind::Collation:
                status = engine.dropCollation(database, object.name);
                ddlKind = DdlObjectKind::Collation; break;
        }
        if (status != DBStatus::OK)
            return {status, "auxiliary cleanup failed: " + object.name, {}};
        txn.recordDrop(ddlKind, object.name, object.schema);
    }
    status = engine.dropSchemaMarker(database, name);
    if (status != DBStatus::OK) return {status, "schema marker removal failed", {}};
    if (!catalog.applyDropPlan(plan, &result.error)) {
        result.status = DBStatus::CORRUPTED_DATA; return result;
    }
    if (!catalog.persistAll()) return {DBStatus::IO_ERROR, "schema catalog publication failed", {}};
    txn.recordDrop(DdlObjectKind::Schema, name);
    for (const auto& sequence : result.droppedSequences)
        txn.recordDrop(DdlObjectKind::Sequence, sequence);
    if (!txn.commit()) return {DBStatus::IO_ERROR, "namespace transaction commit failed", {}};
    return result;
} catch (const DbError& error) {
    if (error.sqlState() == "58030")
        return {DBStatus::IO_ERROR, error.what(), {}};
    throw;
} catch (const std::bad_alloc&) {
    return {DBStatus::OUT_OF_MEMORY, "namespace allocation failed", {}};
} catch (const std::exception& error) {
    return {DBStatus::IO_ERROR, error.what(), {}};
}

bool DdlExecutor::executeCreateSchema(const CreateObjectStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s) || !checkDB(s)) return true;
    const auto result = createSchemaNamespace(g_engine, s.currentDB, stmt->objectName, &s);
    if (result.status == DBStatus::TABLE_ALREADY_EXISTS && stmt->ifNotExists) {
        {
            std::ostringstream diagnostic;
            diagnostic << "schema already exists, skipping";
            dbms::emitNotice(diagnostic.str());
        }
        return false;
    }
    if (result.status != DBStatus::OK) {
        std::cout << "ERROR: " << result.error << " (SQLSTATE "
                  << (result.status == DBStatus::TABLE_ALREADY_EXISTS ? "42P06"
                       : sqlstateForDBStatus(result.status)) << ")" << std::endl;
        return true;
    }
    std::cout << "CREATE SCHEMA succeeded" << std::endl;
    return false;
}

bool DdlExecutor::executeAlterSchema(const AlterObjectStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    const auto tokens = SQLParser::tokenize(stmt->subCommand);
    if (!tokens.empty() && SQLParser::toLower(tokens.front()) == "owner")
        throw DbError("0A000", "changing the owner of a schema is not supported");
    CatalogManager::QualifiedName oldName, newName;
    if (stmt->ifExists || stmt->only || !stmt->schema.empty() || tokens.size() != 3 ||
        SQLParser::toLower(tokens[0]) != "rename" || SQLParser::toLower(tokens[1]) != "to" ||
        !CatalogManager::parseQualifiedName(stmt->objectName, oldName, true) ||
        !CatalogManager::parseQualifiedName(tokens[2], newName, true) ||
        !oldName.schema.empty() || !newName.schema.empty())
        throw DbError("42601", "invalid ALTER SCHEMA RENAME syntax");
    if (!checkDB(s)) return true;
    if (!sessionIsAdmin(s))
        throw DbError("42501", "permission denied to rename schema");
    const auto result = renameSchemaNamespace(g_engine, s.currentDB, oldName.name, newName.name, &s);
    if (result.status != DBStatus::OK)
        throw DbError(result.status == DBStatus::TABLE_NOT_FOUND ? "3F000"
            : result.status == DBStatus::TABLE_ALREADY_EXISTS ? "42P06"
            : sqlstateForDBStatus(result.status), result.error);
    std::cout << "ALTER SCHEMA succeeded" << std::endl;
    return false;
}

bool DdlExecutor::executeDropSchema(const DropStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s) || !checkDB(s)) return true;
    if (stmt->objectNames.size() != 1) {
        std::cout << "ERROR: DROP SCHEMA requires one target" << std::endl;
        return true;
    }
    const std::string& name = stmt->objectNames.front();
    const auto result = dropSchemaNamespace(g_engine, s.currentDB, name, stmt->cascade, &s);
    if (result.status == DBStatus::TABLE_NOT_FOUND && stmt->ifExists) {
        {
            std::ostringstream diagnostic;
            diagnostic << "schema does not exist, skipping";
            dbms::emitNotice(diagnostic.str());
        }
        return false;
    }
    if (result.status != DBStatus::OK) {
        std::cout << "ERROR: " << result.error << " (SQLSTATE "
                  << (result.status == DBStatus::TABLE_NOT_FOUND ? "3F000"
                       : result.status == DBStatus::INVALID_VALUE ? "2BP01"
                       : sqlstateForDBStatus(result.status)) << ")" << std::endl;
        return true;
    }
    for (const auto& sequence : result.droppedSequences) {
        s.sequenceLastValues.erase(sequence);
        if (sequence.find('.') == std::string::npos)
            s.sequenceLastValues.erase("public." + sequence);
    }
    std::cout << "DROP SCHEMA succeeded" << std::endl;
    return false;
}

// ----------------------------------------------------------------------------
// CREATE / DROP TABLE
// ----------------------------------------------------------------------------

static bool isTriggerPseudoType(const ColumnDef& definition, const std::string& database) {
    CatalogManager::QualifiedName name;
    if (definition.isArray || !CatalogManager::parseQualifiedName(definition.typeName, name, true) || name.name != "trigger" ||
        (!name.schema.empty() && name.schema != "pg_catalog")) return false;
    if (database.empty()) return true;
    const auto metadata = g_engine.catalogService().get(database).metadataSnapshot();
    return resolveDeclaredTypeName(definition.typeName, &metadata, currentSession()).typeOid == PgTypeOid_Trigger;
}

bool DdlExecutor::columnDefToColumn(const ColumnDef& cd, const std::string& dbname,
                                    Column& col, std::string& error,
                                    const std::string& compatibilityMode) {
    error.clear();
    if (cd.name.empty() || cd.typeName.empty()) {
        error = "column name and type are required";
        return false;
    }
    if (isTriggerPseudoType(cd, dbname))
        throw DbError("42P16", "column \"" + cd.name + "\" has pseudo-type trigger");
    col = Column{};
    col.dataName = cd.name;
    col.isNull = cd.isNull;
    col.isPrimaryKey = cd.isPrimaryKey;
    col.isUnique = cd.isUnique;
    col.isArray = cd.isArray;
    col.defaultValue = storedColumnDefault(cd.defaultValue.get());

    col.isAutoIncrement = cd.isGeneratedIdentity;
    col.identityKind = cd.identityKind;
    col.generatedExpr = cd.generatedExpr;
    col.generatedKind = cd.generatedKind;

    if (cd.generatedKind == 'v') checkVirtualColumnType(dbname, cd.name, cd.typeName);
    std::string baseType = toLower(cd.typeName);
    const bool serialType = baseType == "smallserial" || baseType == "serial2" ||
        baseType == "serial" || baseType == "serial4" ||
        baseType == "bigserial" || baseType == "serial8";
    if (serialType && cd.isArray) {
        error = "array of serial is not implemented (SQLSTATE 0A000)";
        return false;
    }
    if (serialType && cd.defaultValue) {
        error = "multiple default values specified for serial column "
                "(SQLSTATE 42601)";
        return false;
    }
    const bool explicitNull = std::find(
        cd.constraints.begin(), cd.constraints.end(), "NULL") != cd.constraints.end();
    const bool explicitNotNull = std::find(
        cd.constraints.begin(), cd.constraints.end(), "NOT NULL") != cd.constraints.end();
    if (explicitNull && (serialType || explicitNotNull ||
                         cd.isPrimaryKey || cd.isGeneratedIdentity)) {
        error = "conflicting NULL/NOT NULL declarations for column "
                "(SQLSTATE 42601)";
        return false;
    }
    if (cd.isGeneratedIdentity && cd.defaultValue) {
        error = "identity column cannot also have a DEFAULT (SQLSTATE 42601)";
        return false;
    }
    const bool extended = compatibilityMode == "extended";
    if ((cd.isAutoIncrementExtension || cd.isUnsignedExtension) &&
        !extended) {
        error = cd.isAutoIncrementExtension
            ? "AUTO_INCREMENT is not PostgreSQL syntax; use GENERATED AS "
              "IDENTITY (SQLSTATE 42601)"
            : "UNSIGNED is not PostgreSQL syntax; use a CHECK constraint "
              "(SQLSTATE 42601)";
        return false;
    }
    const bool extensionIntegerType =
        baseType == "tinyint" || baseType == "smallint" ||
        baseType == "int2" || baseType == "int4" ||
        baseType == "int8" ||
        baseType == "int" || baseType == "integer" ||
        baseType == "bigint" || baseType == "long";
    if ((cd.isAutoIncrementExtension || cd.isUnsignedExtension) &&
        !extensionIntegerType) {
        error = "AUTO_INCREMENT and UNSIGNED require an integer column "
                "(SQLSTATE 42804)";
        return false;
    }
    std::string domainName;
    bool storageArray = cd.isArray;
    StorageEngine::DomainAncestry domain;
    std::vector<std::string> domainTypeMods;
    std::string enumTypeName;
    std::vector<std::string> enumValues;
    if (!dbname.empty()) {
        // NAME is a catalog type, not a SQL grammar alias. A user domain
        // with that spelling shadows it only when earlier in search_path.
        bool builtinName = false;
        std::string resolvedName;
        CatalogManager::QualifiedName requested;
        if (baseType.find("name") != std::string::npos &&
            CatalogManager::parseQualifiedName(cd.typeName, requested, true) &&
            toLower(requested.name) == "name") {
            const auto snapshot = g_engine.catalogService().metadataSnapshot(dbname);
            const auto declared = resolveDeclaredTypeName(cd.typeName, &snapshot, currentSession());
            builtinName = declared.typeOid == 19;
            if (!builtinName) resolvedName = declared.typeName;
        }
        if (builtinName) baseType = "name";
        else domain = g_engine.resolveDomainAncestry(dbname, resolvedName.empty() ? cd.typeName : resolvedName);
        if (!domain.name.empty()) {
            if (!cd.typeMods.empty()) {
                error = "domain modifiers are not supported (SQLSTATE 0A000)";
                return false;
            }
            domainName = domain.name;
            ColumnDef domainType = SQLParser::parseTypeSpecification(domain.baseType);
            if (cd.isArray) {
                if (domainType.isArray)
                    throw DbError("0A000", "arrays of domains over arrays are not supported");
                domainName += "[]";
            }
            if (domainType.isArray) {
                // The physical array belongs inside this domain, not to an
                // extra array-of-domain suffix on the column declaration.
                const auto snapshot = g_engine.catalogService().metadataSnapshot(dbname);
                const auto base = resolveDeclaredTypeName(domain.baseType, &snapshot, currentSession());
                const auto declared = resolveDeclaredTypeName(domain.name, &snapshot, currentSession());
                DatumMetadataFactory factory(snapshot);
                (void)factory.builtinArrayDomain(declared.typeOid, base.typeOid);
            }
            storageArray = cd.isArray || domainType.isArray;
            baseType = toLower(domainType.typeName);
            domainTypeMods = std::move(domainType.typeMods);
        }
        // Qualified/quoted built-in identities are resolved from copied
        // pg_catalog metadata, never by removing quotes from arbitrary types.
        CatalogManager::QualifiedName baseName;
        const std::string rawBase = domain.name.empty() ? cd.typeName :
            SQLParser::parseTypeSpecification(domain.baseType).typeName;
        if (CatalogManager::parseQualifiedName(rawBase, baseName, true) &&
            ((!baseName.schema.empty() && baseName.schema == "pg_catalog") ||
             (baseName.schema.empty() && !rawBase.empty() && rawBase.front() == '"'))) {
            const auto snapshot = g_engine.catalogService().metadataSnapshot(dbname);
            Oid catalogNamespace = INVALID_OID;
            for (const auto& ns : snapshot.namespaces)
                if (ns.nspname == "pg_catalog") catalogNamespace = ns.oid;
            for (const auto& type : snapshot.types)
                if (type.typnamespace == catalogNamespace && type.typname == baseName.name &&
                    type.typtype == 'b') {
                    baseType = ExprHelper::canonicalResultTypeName(type.typname);
                    break;
                }
        }
        // User enum storage omits the default namespace. Keep the qualified
        // identity on the column so public.name cannot rebind to OID 19.
        if (!resolvedName.empty() && domain.name.empty() &&
            CatalogManager::parseQualifiedName(resolvedName, requested, true)) {
            baseType = requested.schema + "." + requested.name;
        }
        auto et = builtinName ? StorageEngine::EnumType{} : g_engine.getEnumType(dbname,
            !resolvedName.empty() && domain.name.empty() && requested.schema == "public" ? requested.name : baseType);
        if (!et.name.empty()) {
            enumTypeName = baseType;
            enumValues = et.labels;
            baseType = "varchar"; // store enum values as strings
        }
    }
    // Normalize common aliases
    // DIV-06: MySQL/SQL Server aliases.  postgresql18 mode rejects them
    // with the canonical type in the error; extended mode keeps the legacy
    // silent mapping.
    {
        const bool alias = baseType == "tinyint" || baseType == "datetime" ||
                           baseType == "nvarchar" || baseType == "nchar" ||
                           baseType == "blob" || baseType == "binary" ||
                           baseType == "varbinary" || baseType == "double" ||
                           baseType == "long";
        if (alias && compatibilityMode != "extended") {
            std::string canonical;
            if (baseType == "tinyint" || baseType == "long") canonical = (baseType == "long") ? "bigint" : "smallint";
            else if (baseType == "datetime") canonical = "timestamp";
            else if (baseType == "nvarchar") canonical = "varchar";
            else if (baseType == "nchar") canonical = "char";
            else if (baseType == "double") canonical = "double precision";
            else canonical = "bytea";
            error = "type " + baseType + " does not exist; use " + canonical +
                    " (SQLSTATE 42704)";
            return false;
        }
        if (alias) {
            {
                std::ostringstream diagnostic;
                diagnostic << "type " << baseType << " mapped to "
                          << (baseType == "tinyint" ? "smallint"
                              : baseType == "datetime" ? "timestamp"
                              : baseType == "nvarchar" ? "varchar"
                              : baseType == "nchar" ? "char"
                              : baseType == "double" ? "double precision"
                              : baseType == "long" ? "bigint" : "bytea");
                dbms::emitNotice(diagnostic.str());
            }
        }
    }
    if (baseType == "int" || baseType == "integer") baseType = "int4";
    else if (baseType == "bigint") baseType = "int8";
    else if (baseType == "long") baseType = "int8";
    else if (baseType == "smallint") baseType = "int2";
    else if (baseType == "tinyint") baseType = "smallint";
    else if (baseType == "real") baseType = "float4";
    else if (baseType == "double" || baseType == "double precision") baseType = "float8";
    else if (baseType == "varchar" || baseType == "character varying" || baseType == "nvarchar") baseType = "varchar";
    else if (baseType == "char" || baseType == "character" || baseType == "nchar") baseType = "char";
    else if (baseType == "bool") baseType = "boolean";
    else if (baseType == "datetime") baseType = "timestamp";

    const auto& typeMods = cd.typeMods.empty() ? domainTypeMods : cd.typeMods;
    if ((baseType == "oid" || baseType == "name" || baseType == "pg_lsn" || stored_regtype_detail::scalarType(baseType)) &&
        !typeMods.empty()) {
        error = "type modifier is not allowed for type "+baseType+" (SQLSTATE 42601)";
        return false;
    }
    int typeMod1 = 0, typeMod2 = 0;
    if (!typeMods.empty()) {
        try {
            size_t consumed = 0;
            typeMod1 = std::stoi(typeMods[0], &consumed);
            if (consumed != typeMods[0].size()) throw std::invalid_argument("trailing type modifier");
        } catch (...) {
            error = "invalid type modifier '" + typeMods[0] + "'";
            return false;
        }
    }
    if (typeMods.size() > 1) {
        try {
            size_t consumed = 0;
            typeMod2 = std::stoi(typeMods[1], &consumed);
            if (consumed != typeMods[1].size()) throw std::invalid_argument("trailing type modifier");
        } catch (...) {
            error = "invalid type modifier '" + typeMods[1] + "'";
            return false;
        }
    }
    if ((baseType == "char" || baseType == "varchar") &&
        !typeMods.empty()) {
        const TypeModResult checked =
            TypeRegistry::instance().applyTypeMods(baseType, typeMods);
        if (!checked.ok()) {
            error = checked.error + " (SQLSTATE 22023)";
            return false;
        }
    }
    if (baseType == "bit" || baseType == "bit varying" ||
        baseType == "varbit") {
        constexpr int kMaxSupportedBitLength = 8388608;
        if (typeMods.size() > 1) {
            error = "invalid type modifier for " + baseType +
                    " (SQLSTATE 42601)";
            return false;
        }
        if (!typeMods.empty() &&
            (typeMod1 <= 0 || typeMod1 > kMaxSupportedBitLength)) {
            error = "length for type " + baseType +
                    " must be between 1 and " +
                    std::to_string(kMaxSupportedBitLength) +
                    " (SQLSTATE 22023)";
            return false;
        }
    }

    bool knownType = true;
    if (baseType == "smallserial" || baseType == "serial2") {
        col = makeIntColumn(cd.name, cd.isNull, 0, cd.isPrimaryKey);
        col.isAutoIncrement = true;
    } else if (baseType == "serial" || baseType == "serial4") {
        col = makeIntColumn(cd.name, cd.isNull, 2, cd.isPrimaryKey);
        col.isAutoIncrement = true;
    } else if (baseType == "bigserial" || baseType == "serial8") {
        col = makeIntColumn(cd.name, cd.isNull, 3, cd.isPrimaryKey);
        col.isAutoIncrement = true;
    } else if (baseType == "int2" || baseType == "smallint") {
        col = makeIntColumn(cd.name, cd.isNull, 0, cd.isPrimaryKey,
                            cd.isUnsignedExtension);
    } else if (baseType == "int4" || baseType == "integer" || baseType == "int") {
        col = makeIntColumn(cd.name, cd.isNull, 2, cd.isPrimaryKey,
                            cd.isUnsignedExtension);
    } else if (baseType == "int8" || baseType == "bigint") {
        col = makeIntColumn(cd.name, cd.isNull, 3, cd.isPrimaryKey,
                            cd.isUnsignedExtension);
    } else if (baseType == "varchar" || baseType == "character varying") {
        // The nominal heap width does not limit a logical TOAST value.
        const size_t len = typeMod1 > 0 ? static_cast<size_t>(typeMod1)
                                      : character_column::nominalVarcharBytes;
        col = makeVarCharColumn(cd.name, cd.isNull, len, cd.isPrimaryKey);
        if (enumTypeName.empty())
            col.typeMod = typeMods.empty() ? character_column::unboundedVarchar : typeMod1;
    } else if (baseType == "char" || baseType == "character") {
        size_t len = typeMod1 > 0 ? static_cast<size_t>(typeMod1) : 1;
        col = makeStringColumn(cd.name, cd.isNull, len, cd.isPrimaryKey);
        // SQL bpchar(n) counts characters; a fixed n-byte heap slot cannot
        // hold n multibyte UTF-8 characters.  Keep the declared character
        // width in dsize and use a varlena physical slot for new SQL columns.
        col.isVariableLength = true;
    } else if (baseType == "name") {
        error = TypeRegistry::instance().resolveColumnType(col, baseType, typeMods, storageArray);
        if (!error.empty()) return false;
        // The stored schema carries the element type and array flag separately.
        col.dataType = baseType;
    } else if (baseType == "oid") {
        if (storageArray) {
            error = "storing oid arrays is not supported (SQLSTATE 0A000)";
            return false;
        }
        col.dataName = cd.name;
        col.dataType = "oid";
        col.dsize = sizeof(Oid);
        col.isNull = cd.isNull;
        col.isPrimaryKey = cd.isPrimaryKey;
    } else if (stored_regtype_detail::scalarType(baseType)) {
        if (!typeMods.empty()) {
            error = "type modifier is not allowed for type "+baseType+" (SQLSTATE 42601)";
            return false;
        }
        col.dataName = cd.name;
        col.dataType = baseType;
        col.dsize = storageArray ? size_t(65535) : sizeof(uint32_t);
        col.isVariableLength = storageArray;
        col.isUnsigned = !storageArray;
        col.isNull = cd.isNull;
        col.isPrimaryKey = cd.isPrimaryKey;
    } else if (baseType == "text") {
        col = makeTextColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "boolean" || baseType == "bool") {
        col = makeBooleanColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "float4" || baseType == "real") {
        col = makeFloatColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "float8" || baseType == "double precision") {
        col = makeDoubleColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "numeric" || baseType == "decimal") {
        col = makeDecimalColumn(cd.name, cd.isNull, typeMod1 > 0 ? typeMod1 : 18,
                                typeMod2 > 0 ? typeMod2 : 2, cd.isPrimaryKey);
        col.typeMod = numeric_type_detail::pack(typeMods);
    } else if (baseType == "money") {
        col = makeMoneyColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "date") {
        col = makeDateColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "timestamp" || baseType == "datetime") {
        col = makeTimestampColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "timestamptz") {
        col = makeTimestamptzColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "time") {
        col = makeTimeColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "timetz") {
        if (storageArray) {
            col = makeTimeColumn(cd.name, cd.isNull, cd.isPrimaryKey);
            col.dataType = "timetz";
        } else {
            col = makeTimetzColumn(cd.name, cd.isNull, cd.isPrimaryKey);
        }
    } else if (baseType == "interval") {
        col = makeIntervalColumn(cd.name, cd.isNull, cd.isPrimaryKey);
        col.typeMod = interval_type_detail::modifiers(typeMods).packed();
    } else if (baseType == "json") {
        col = makeJsonColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "jsonb") {
        col = makeJsonbColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "xml") {
        col = makeXmlColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "uuid") {
        col = makeUuidColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "bytea" || baseType == "blob") {
        col = makeBlobColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "binary") {
        size_t len = typeMod1 > 0 ? static_cast<size_t>(typeMod1) : 1;
        col = makeBinaryColumn(cd.name, cd.isNull, len, cd.isPrimaryKey);
    } else if (baseType == "varbinary") {
        size_t len = typeMod1 > 0 ? static_cast<size_t>(typeMod1) : 255;
        col = makeVarBinaryColumn(cd.name, cd.isNull, len, cd.isPrimaryKey);
    } else if (baseType == "pg_lsn") {
        col = makePgLsnColumn(cd.name, cd.isNull, cd.isPrimaryKey);
        if (storageArray) col.dsize = 65535;
    } else if (baseType == "point") {
        col = makePointColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "inet") {
        col = makeINetColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "cidr") {
        col = makeCidrColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "int4range") {
        col = makeInt4RangeColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "int8range") {
        col = makeInt8RangeColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "numrange") {
        col = makeNumRangeColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "tsrange") {
        col = makeTsRangeColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "tstzrange") {
        col = makeTstzRangeColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "daterange") {
        col = makeDateRangeColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "tsvector") {
        col = makeTsVectorColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "tsquery") {
        col = makeTsQueryColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "line") {
        col = makeLineColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "lseg") {
        col = makeLsegColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "box") {
        col = makeBoxColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "path") {
        col = makePathColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "polygon") {
        col = makePolygonColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "circle") {
        col = makeCircleColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "macaddr") {
        col = makeMacAddrColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "macaddr8") {
        col = makeMacAddr8Column(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (baseType == "bit") {
        size_t len = typeMod1 > 0 ? static_cast<size_t>(typeMod1) : 1;
        col = makeBitColumn(cd.name, cd.isNull, len, cd.isPrimaryKey);
    } else if (baseType == "bit varying" || baseType == "varbit") {
        size_t len = typeMod1 > 0 ? static_cast<size_t>(typeMod1) : 0;
        col = makeVarBitColumn(cd.name, cd.isNull, len, cd.isPrimaryKey);
    } else if (baseType == "jsonpath") {
        col = makeJsonPathColumn(cd.name, cd.isNull, cd.isPrimaryKey);
    } else if (!dbname.empty() && g_engine.isCompositeType(dbname, baseType)) {
        // Column of a composite type: store the row literal as text and keep the
        // composite type name as dataType so INSERT/UPDATE can validate fields.
        col = makeVarCharColumn(cd.name, cd.isNull, 1024, cd.isPrimaryKey);
        col.dataType = baseType;
    } else {
        knownType = false;
    }

    if (!knownType) {
        error = "unknown type '" + cd.typeName + "' (SQLSTATE 42704)";
        return false;
    }

    // Temporal precision is declaration metadata, not a heap-slot width.
    // Keep the omitted -1 distinct from an explicit maximum precision of 6.
    if ((baseType == "time" || baseType == "timetz" || baseType == "timestamp" ||
         baseType == "timestamptz") && typeMods.size() == 1 &&
        typeMod1 >= 0 && typeMod1 <= 6)
        col.typeMod = typeMod1;

    // Factory functions replace the whole Column; restore metadata they don't set.
    col.defaultValue = storedColumnDefault(cd.defaultValue.get());
    col.defaultOrigin = cd.defaultValue ? Column::DefaultOrigin::Column : Column::DefaultOrigin::LegacyFrozen;
    col.generatedExpr = cd.generatedExpr;
    col.generatedKind = cd.generatedKind;
    col.isAutoIncrement = col.isAutoIncrement || cd.isGeneratedIdentity ||
                          cd.isAutoIncrementExtension;
    col.identityKind = cd.identityKind;
    if (cd.isGeneratedIdentity) {
        const bool integerIdentity = baseType == "int2" ||
                                     baseType == "int4" ||
                                     baseType == "int8";
        if (!integerIdentity || cd.isArray || !domainName.empty()) {
            error = "identity column type must be smallint, integer, or bigint "
                    "(SQLSTATE 22023)";
            return false;
        }
        col.isNull = false;
    }
    col.isUnique = cd.isUnique;
    col.isArray = storageArray;
    // New SQL scalar temporal columns use an explicit microsecond codec.
    // Existing schemas/native factories retain their legacy second layout.
    if (!col.isArray && (col.dataType == "time" || col.dataType == "timestamp" ||
                         col.dataType == "timestamptz")) {
        col.storageCodec = Column::StorageCodec::TemporalMicros;
        col.dsize = sizeof(int64_t);
    }
    col.enumValues = enumValues;
    // Keep the declared enum type as the column's persisted type identity.
    // The varchar factory above still supplies the variable-length physical
    // layout; replacing dataType with "varchar" made two independent enum
    // types with the same labels indistinguishable after CREATE TABLE.
    if (!enumTypeName.empty()) col.dataType = enumTypeName;
    col.domainName = domainName;
    if (stored_domain::inheritsDefault(col)) {
        if (!cd.defaultValue) {
            col.defaultOrigin = Column::DefaultOrigin::Domain;
            col.defaultValue = domain.hasDefault ? domain.defaultValue : "";
        }
        for (const auto& ancestor : domain.domains) {
            if (ancestor.checkExpr.empty()) continue;
            const auto rewritten = bindDomainCheck(dbname, ancestor.checkExpr,
                storageArray ? domain.baseType : baseType, cd.name);
            // Array-domain constraints are applied to the assigned owning
            // value by the storage/cast owner. Do not persist a second row
            // CHECK which can be deferred or rerun on unrelated updates.
            if (storageArray) continue;
            if (!col.checkExpr.empty()) col.checkExpr = "(" + col.checkExpr + ") AND (" + rewritten + ")";
            else col.checkExpr = rewritten;
        }
        if (!storageArray && !col.checkExpr.empty()) {
            col.checkExpr = annotateStoredDomainCheck(col.checkExpr);
            col.hasStoredDomainCheck = true;
        }
    }

    // Apply check constraints from column definition
    for (const auto& check : cd.checkExprs) {
        const auto expression = check->toString();
        col.checkExpr = col.checkExpr.empty() ? expression :
            "(" + col.checkExpr + ") AND (" + expression + ")";
    }
    if (!cd.checkNames.empty()) {
        col.checkConstraintName = cd.checkNames.front();
    }
    // COLLATE determined after the storage type is assigned above.
    if (!cd.collation.empty()) col.collation = cd.collation;
    if (cd.isGeneratedIdentity) {
        // Declaration conversion reports validation failures through its
        // existing bool/error contract, before any sequence is created.
        try { (void)identity_sequence::parameters(col, cd.identityOptions); }
        catch (const DbError& failure) { error = failure.what(); return false; }
    }
    return true;
}

ForeignKey DdlExecutor::tableConstraintToForeignKey(const TableConstraint& tc) {
    ForeignKey fk;
    fk.name = tc.name;
    fk.colNames = tc.columns;
    fk.refTable = tc.refTable;
    fk.refCols = tc.refColumns;
    fk.deleteSetColumns = tc.deleteSetColumns;
    fk.matchFull = tc.matchFull;
    fk.onDelete = tc.onDelete.empty() ? "noaction" : toLower(tc.onDelete);
    fk.onUpdate = tc.onUpdate.empty() ? "noaction" : toLower(tc.onUpdate);
    return fk;
}

// ----------------------------------------------------------------------------
// CREATE TABLE AS SELECT helper
// ----------------------------------------------------------------------------
static std::vector<std::string> splitSelectColumns(const std::string& cols) {
    std::vector<std::string> result;
    std::string item;
    int depth = 0;
    for (char c : cols) {
        if (c == '(') ++depth;
        else if (c == ')') --depth;
        if (c == ',' && depth == 0) {
            result.push_back(toLower(trim(item)));
            item.clear();
        } else {
            item += c;
        }
    }
    if (!trim(item).empty()) result.push_back(toLower(trim(item)));
    return result;
}

static bool parseSimpleSelect(const std::string& selectSql,
                              std::vector<std::string>& colNames,
                              std::string& srcTable,
                              std::vector<std::string>& conditions) {
    std::string sql = toLower(selectSql);
    size_t selectPos = sql.find("select");
    if (selectPos == std::string::npos) return false;
    size_t fromPos = sql.find(" from ");
    if (fromPos == std::string::npos) return false;

    std::string cols = trim(selectSql.substr(selectPos + 6, fromPos - selectPos - 6));
    if (cols == "*") {
        colNames.clear();
        colNames.push_back("*");
    } else {
        colNames = splitSelectColumns(cols);
    }

    std::string rest = trim(selectSql.substr(fromPos + 6));
    size_t wherePos = rest.find(' ');
    if (wherePos == std::string::npos) {
        srcTable = rest;
    } else {
        srcTable = rest.substr(0, wherePos);
        std::string afterTable = trim(rest.substr(wherePos));
        if (afterTable.size() > 6 && toLower(afterTable.substr(0, 6)) == "where ") {
            std::string condStr = trim(afterTable.substr(6));
            // Simple AND-split equality conditions: col = val
            size_t andPos = 0;
            while (andPos < condStr.size()) {
                size_t nextAnd = condStr.find(" AND ", andPos);
                std::string single = (nextAnd == std::string::npos)
                    ? trim(condStr.substr(andPos))
                    : trim(condStr.substr(andPos, nextAnd - andPos));
                if (!single.empty()) {
                    // Simple AND-split conditions: col op val (op = < > <= >= <> =)
                    size_t opPos = std::string::npos;
                    std::string op;
                    for (size_t i = 0; i + 1 < single.size(); ++i) {
                        char c = single[i];
                        if (c == '=' || c == '<' || c == '>' || c == '!') {
                            opPos = i;
                            if (i + 1 < single.size() &&
                                ((c == '<' && single[i + 1] == '>') ||
                                 (c == '<' && single[i + 1] == '=') ||
                                 (c == '>' && single[i + 1] == '='))) {
                                op = single.substr(i, 2);
                            } else {
                                op = std::string(1, c);
                            }
                            break;
                        }
                    }
                    if (!op.empty()) {
                        std::string cname = trim(single.substr(0, opPos));
                        std::string val = trim(single.substr(opPos + op.size()));
                        conditions.push_back(op + cname + " " + val);
                    }
                }
                if (nextAnd == std::string::npos) break;
                andPos = nextAnd + 5;
            }
        }
    }
    return true;
}

static dbms::Column makeColumnFromSource(const dbms::Column& src, const std::string& name) {
    dbms::Column col = src;
    col.dataName = name;
    // CTAS derives names and data types from query output; it does not clone
    // the source relation's column constraints or value-generation behavior.
    col.isNull = true;
    col.isPrimaryKey = false;
    col.isUnique = false;
    col.isAutoIncrement = false;
    col.identityKind = 0;
    col.identitySequenceOid = 0;
    col.defaultValue.clear();
    col.checkExpr.clear();
    col.checkConstraintName.clear();
    col.deferrable = false;
    col.initiallyDeferred = false;
    col.generatedExpr.clear();
    col.generatedKind = 0;
    return col;
}

static bool executeCreateTableAs(const CreateTableStmt* stmt, Session& s,
                                 const std::string& tname,
                                 DdlTransaction& transaction) {
    if (stmt->asSelect.empty()) return false; // not CTAS

    std::vector<std::string> selectCols;
    std::string srcTable;
    std::vector<std::string> conditions;
    if (!parseSimpleSelect(stmt->asSelect, selectCols, srcTable, conditions)) {
        std::cout << "CTAS: unable to parse SELECT clause" << std::endl;
        return true;
    }

    srcTable = resolveTableName(s, srcTable);
    if (!g_engine.tableExists(s.currentDB, srcTable)) {
        std::cout << "CTAS: source table not found" << std::endl;
        return true;
    }

    dbms::TableSchema srcTbl = g_engine.getTableSchema(s.currentDB, srcTable);
    dbms::TableSchema newTbl;
    newTbl.tablename = tname;
    newTbl.owner = effectiveSessionRole(s);
    newTbl.isTemporary = stmt->temp || stmt->localTemp;

    std::vector<size_t> selectedSourceColumns;
    if (selectCols.size() == 1 && selectCols[0] == "*") {
        for (size_t i = 0; i < srcTbl.len(); ++i) {
            newTbl.append(makeColumnFromSource(srcTbl.cols[i], srcTbl.cols[i].dataName));
            selectedSourceColumns.push_back(i);
        }
    } else {
        for (const auto& cname : selectCols) {
            bool found = false;
            for (size_t i = 0; i < srcTbl.len(); ++i) {
                if (toLower(srcTbl.cols[i].dataName) == cname) {
                    newTbl.append(makeColumnFromSource(srcTbl.cols[i], srcTbl.cols[i].dataName));
                    selectedSourceColumns.push_back(i);
                    found = true;
                    break;
                }
            }
            if (!found) {
                std::cout << "CTAS: column '" << cname << "' not found in source" << std::endl;
                return true;
            }
        }
    }

    transaction.markSnapshotDirty();
    DBStatus res = g_engine.createTable(s.currentDB, newTbl);
    if (res != DBStatus::OK) {
        std::cout << "CTAS: create table failed" << std::endl;
        return true;
    }
    // Record ownership as soon as the physical relation exists.  A source
    // scan or target INSERT failure below must remove the partially-built
    // table through the enclosing DDL transaction.
    transaction.recordCreate(DdlObjectKind::Table, tname);

    size_t inserted = 0;
    if (stmt->withData) {
        const auto parsedConditions =
            StorageEngine::parseConditions(conditions);
        std::vector<StorageEngine::SqlRow> sourceRows;
        const bool scanOk = g_engine.forEachVisibleRow(
            s.currentDB, srcTable, "SELECT",
            [&](uint32_t pageId, uint16_t slotId,
                const char* data, size_t length) {
                const int64_t rid =
                    StorageEngine::encodeRid(pageId, slotId);
                StorageEngine::bindNullRow(
                    &g_engine, s.currentDB, srcTable, rid, srcTbl.len());
                struct BindingGuard {
                    ~BindingGuard() { StorageEngine::unbindNullRow(); }
                } bindingGuard;

                const std::string row(data, length);
                for (const auto& condition : parsedConditions) {
                    if (!StorageEngine::evalConditionOnRow(
                            condition, row, srcTbl)) {
                        return;
                    }
                }

                StorageEngine::SqlRow values;
                for (const size_t sourceColumn : selectedSourceColumns) {
                    bool isNull = false;
                    std::string value = g_engine.extractColumnValue(
                        row, srcTbl, sourceColumn, s.currentDB, true,
                        &isNull);
                    const std::string& name =
                        srcTbl.cols[sourceColumn].dataName;
                    if (isNull) values[name] = std::nullopt;
                    else values[name] = std::move(value);
                }
                sourceRows.push_back(std::move(values));
            });
        if (!scanOk) {
            std::cout << "CTAS: source scan failed" << std::endl;
            return true;
        }
        for (const auto& row : sourceRows) {
            const DBStatus status =
                g_engine.insertRow(s.currentDB, tname, row);
            if (status != DBStatus::OK) {
                std::cout << "CTAS: row copy failed" << std::endl;
                return true;
            }
            ++inserted;
        }
    }

    std::cout << "CREATE TABLE AS succeeded: " << inserted << " rows" << std::endl;
    return false;
}

// Extract the sequence name from a DEFAULT expression that calls nextval('seqname'),
// allowing optional whitespace and an optional schema qualifier. Returns empty string
// if the expression is not a simple nextval literal call.
static std::string extractNextvalSequence(const std::string& expr) {
    std::string lower;
    lower.reserve(expr.size());
    for (char c : expr) lower += static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    size_t pos = lower.find("nextval");
    if (pos == std::string::npos) return "";
    pos += 7;
    while (pos < lower.size() && std::isspace(static_cast<unsigned char>(lower[pos]))) ++pos;
    if (pos >= lower.size() || lower[pos] != '(') return "";
    ++pos;
    while (pos < lower.size() && std::isspace(static_cast<unsigned char>(lower[pos]))) ++pos;
    if (pos >= lower.size() || expr[pos] != '\'') return "";
    ++pos;
    size_t end = expr.find('\'', pos);
    if (end == std::string::npos) return "";
    return expr.substr(pos, end - pos);
}

// Find all (table, column) pairs in the database whose default expression
// references nextval('seqname') (or schema-qualified variant).
static std::string canonicalSequenceReferenceName(
    const std::string& name) {
    CatalogManager::QualifiedName qualified;
    if (CatalogManager::parseQualifiedName(name, qualified, true) &&
        !qualified.name.empty()) {
        return sequenceStorageName(qualified.schema, qualified.name);
    }
    return name;
}

static std::string storedOwnedTableReference(
    const std::string& schema, const std::string& relation) {
    const auto needsQuoting = [](const std::string& part) {
        return part.find('.') != std::string::npos ||
            part.find('"') != std::string::npos ||
            std::any_of(part.begin(), part.end(),
                        [](unsigned char ch) {
                            return std::isspace(ch) != 0;
                        });
    };
    if (schema == "public" && !needsQuoting(relation)) {
        return relation;
    }
    if (!needsQuoting(schema) && !needsQuoting(relation)) {
        return schema + "." + relation;
    }
    return quoteSqlIdentifierPart(schema) + "." +
           quoteSqlIdentifierPart(relation);
}

static bool parseSequenceOwnedByReference(
    const std::string& reference, std::string& tableReference,
    std::string& columnName) {
    bool quoted = false;
    std::vector<size_t> dots;
    for (size_t i = 0; i < reference.size(); ++i) {
        if (reference[i] == '"') {
            if (quoted && i + 1 < reference.size() &&
                reference[i + 1] == '"') {
                ++i;
            } else {
                quoted = !quoted;
            }
        } else if (reference[i] == '.' && !quoted) {
            dots.push_back(i);
        }
    }
    if (quoted || dots.empty() || dots.size() > 2) return false;
    const size_t separator = dots.back();
    const std::string tableToken = reference.substr(0, separator);
    const std::string columnToken = reference.substr(separator + 1);
    CatalogManager::QualifiedName table;
    CatalogManager::QualifiedName column;
    if (tableToken.empty() || columnToken.empty() ||
        !CatalogManager::parseQualifiedName(tableToken, table, true) ||
        !CatalogManager::parseQualifiedName(columnToken, column, true) ||
        table.name.empty() || !column.schema.empty() ||
        column.name.empty()) {
        return false;
    }
    tableReference = tableToken;
    columnName = column.name;
    return true;
}

static std::vector<std::pair<std::string, std::string>> findDefaultNextvalDeps(
    const std::string& dbname, const std::string& seqname,
    StorageEngine& engine = g_engine) {
    const std::string canonicalTarget =
        canonicalSequenceReferenceName(seqname);
    std::vector<std::pair<std::string, std::string>> deps;
    CatalogManager& catalog = engine.catalogService().get(dbname);
    for (const auto& tname : engine.getTableNames(dbname)) {
        const auto logical = CatalogService::logicalName(tname);
        const auto relation = catalog.resolveRelationSnapshot(
            logical.name, {logical.schema.empty() ? "public" : logical.schema});
        dbms::TableSchema tbl = engine.getTableSchema(dbname, tname);
        for (size_t i = 0; i < tbl.len(); ++i) {
            const auto attribute = relation
                ? catalog.getAttribute(relation->oid, tbl.cols[i].dataName)
                : std::nullopt;
            // An owned default has an actual expression dependency graph.
            // In particular nextval('name'::text) is deliberately late bound
            // and must not acquire a dependency from this legacy name scan.
            if (attribute && catalog.getAttrdefForColumn(relation->oid, attribute->attnum)) continue;
            const std::string sequence =
                extractNextvalSequence(tbl.cols[i].defaultValue);
            if (!sequence.empty() &&
                canonicalSequenceReferenceName(sequence) ==
                    canonicalTarget) {
                deps.emplace_back(tname, tbl.cols[i].dataName);
            }
        }
    }
    return deps;
}

static std::string renameNextvalSequenceReference(const std::string& expression,
                                                  const std::string& oldName,
                                                  const std::string& newName) {
    std::string lowerExpression = expression;
    std::transform(lowerExpression.begin(), lowerExpression.end(), lowerExpression.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    const std::string referenced = extractNextvalSequence(expression);
    if (referenced.empty()) return expression;
    if (canonicalSequenceReferenceName(referenced) !=
        canonicalSequenceReferenceName(oldName)) return expression;

    std::string replacement = newName;
    if (referenced.rfind("public.", 0) == 0 &&
        newName.find('.') == std::string::npos) {
        replacement = "public." + newName;
    }
    const size_t nextvalPos = lowerExpression.find("nextval");
    const size_t literalStart = expression.find('\'', nextvalPos);
    if (literalStart == std::string::npos) return expression;
    const size_t literalEnd = expression.find('\'', literalStart + 1);
    if (literalEnd == std::string::npos) return expression;
    return expression.substr(0, literalStart + 1) + replacement +
           expression.substr(literalEnd);
}

// PostgreSQL's generated relation names share the 63-byte identifier budget
// between the table/column prefixes, retaining the full collision suffix.
static std::string serialSequenceRelationName(const std::string& table,
                                             const std::string& column,
                                             uint64_t suffix) {
    const std::string label = "seq" + (suffix == 0 ? "" : std::to_string(suffix));
    const size_t available = 63 - label.size() - 2;
    size_t tableBytes = table.size();
    size_t columnBytes = column.size();
    while (tableBytes + columnBytes > available) {
        if (tableBytes > columnBytes) --tableBytes;
        else --columnBytes;
    }
    const auto clipUtf8 = [](const std::string& text, size_t length) {
        while (length != 0 && length < text.size() &&
               (static_cast<unsigned char>(text[length]) & 0xc0) == 0x80)
            --length;
        return length;
    };
    tableBytes = clipUtf8(table, tableBytes);
    columnBytes = clipUtf8(column, columnBytes);
    return table.substr(0, tableBytes) + "_" + column.substr(0, columnBytes) + "_" + label;
}

static std::string serialNextvalDefault(const std::string& schema,
                                        const std::string& sequence) {
    const std::string reference = quoteSqlIdentifierPart(schema) + "." +
        quoteSqlIdentifierPart(sequence);
    std::string literal = "'";
    for (char ch : reference) {
        literal += ch;
        if (ch == '\'') literal += '\'';
    }
    return "pg_catalog.nextval(" + literal + "'::pg_catalog.regclass)";
}

static PendingIdentitySequence createIdentityColumnSequence(
    Session& session, DdlTransaction& txn, CatalogManager& catalog,
    const std::string& tableSchema, const std::string& tableName,
    Column& column, const std::vector<std::pair<std::string, std::string>>& options,
    const SequenceInfo* copied, bool tableUnlogged) {
    auto parsed = identity_sequence::parameters(column, options, copied, copied != nullptr);
    parsed.sequence.restartSpecified = parsed.restartSpecified;
    parsed.sequence.restartValueSpecified = parsed.restart.has_value();
    parsed.sequence.restart = parsed.restart.value_or(parsed.sequence.start);
    const bool temporary = tableSchema == sessionTempSchemaName(session);
    if (temporary && parsed.persistence != 0)
        throw DbError("42P16", "cannot set logged status of a temporary sequence");
    char persistence = temporary ? 't' : parsed.persistence != 0
        ? parsed.persistence : tableUnlogged ? 'u' : 'p';
    std::string sequenceSchema = tableSchema, sequenceName;
    if (parsed.name) {
        CatalogManager::QualifiedName qualified;
        if (!CatalogManager::parseQualifiedName(*parsed.name, qualified, true) || qualified.name.empty())
            throw DbError("42601", "invalid identity sequence name");
        sequenceName = qualified.name;
        if (!qualified.schema.empty()) sequenceSchema = qualified.schema;
        if (temporary && sequenceSchema != tableSchema)
            throw DbError("42P16", "cannot create temporary relation in non-temporary schema");
        // PostgreSQL's deferred internal OWNED BY is resolved relative to
        // the chosen sequence namespace. A different table schema does not
        // silently bind to a same-named relation in the sequence namespace.
        if (sequenceSchema != tableSchema)
            throw DbError("42P01", "identity sequence owner relation does not exist in sequence schema");
    }
    const auto ns = catalog.getNamespaceByName(sequenceSchema);
    if (!ns) throw DbError("3F000", "identity sequence schema does not exist");
    if (!parsed.name) {
        for (uint64_t suffix = 0;; ++suffix) {
            sequenceName = serialSequenceRelationName(tableName, column.dataName, suffix);
            if (!catalog.getClassByName(sequenceName, ns->oid) &&
                !g_engine.sequenceExists(session.currentDB, sequenceStorageName(sequenceSchema, sequenceName))) break;
            if (suffix == std::numeric_limits<uint64_t>::max())
                throw DbError("54000", "cannot choose identity sequence name");
        }
    } else if (catalog.getClassByName(sequenceName, ns->oid) ||
               g_engine.sequenceExists(session.currentDB, sequenceStorageName(sequenceSchema, sequenceName))) {
        throw DbError("42P07", "identity sequence name already exists");
    }
    if (parsed.requestedOwner && toLower(*parsed.requestedOwner) != "none") {
        std::string ownerTable, ownerColumn;
        if (!parseSequenceOwnedByReference(*parsed.requestedOwner, ownerTable, ownerColumn))
            throw DbError("42601", "invalid sequence OWNED BY reference");
        CatalogManager::QualifiedName qualified;
        if (!CatalogManager::parseQualifiedName(ownerTable, qualified, true))
            throw DbError("42601", "invalid sequence OWNED BY table");
        const auto ownerSchema = qualified.schema.empty() ? sequenceSchema : qualified.schema;
        const auto ownerNs = catalog.getNamespaceByName(ownerSchema);
        const auto owner = ownerNs ? catalog.getClassByName(qualified.name, ownerNs->oid) : std::nullopt;
        if (!owner) throw DbError("42P01", "sequence OWNED BY relation does not exist");
        if (!catalog.getAttribute(owner->oid, ownerColumn))
            throw DbError("42703", "sequence OWNED BY column does not exist");
        if (ownerSchema != sequenceSchema)
            throw DbError("55000", "sequence must be in same schema as owned table");
    }
    auto& info = parsed.sequence;
    info.ownedByTable = storedOwnedTableReference(tableSchema, tableName);
    info.ownedByColumn = column.dataName;
    info.ownedBySpecified = true;
    const auto storage = sequenceStorageName(sequenceSchema, sequenceName);
    txn.markSnapshotDirty();
    const auto status = g_engine.createSequence(session.currentDB, storage, info);
    if (status != DBStatus::OK)
        throw DbError(sqlstateForDBStatus(status), "could not create identity sequence");
    txn.recordCreate(DdlObjectKind::Sequence, storage);
    PgClassRow relation;
    relation.relname = sequenceName; relation.relnamespace = ns->oid;
    relation.relkind = 'S'; relation.relpersistence = persistence; relation.relnatts = 0;
    const auto oid = catalog.createClass(relation);
    if (oid == INVALID_OID) throw DbError("XX000", "identity sequence catalog publication failed");
    if (parsed.restartSpecified) {
        SequenceInfo restart;
        restart.restartSpecified = true; restart.restartValueSpecified = true;
        restart.restart = parsed.restart.value_or(info.start);
        if (g_engine.alterSequence(session.currentDB, storage, restart) != DBStatus::OK)
            throw DbError("58030", "could not initialize identity sequence restart");
    }
    column.identitySequenceOid = oid;
    return {column.dataName, oid};
}

static void attachIdentityColumnSequences(CatalogManager& catalog,
    Oid tableOid, const std::vector<PendingIdentitySequence>& pending) {
    for (const auto& sequence : pending) {
        const auto attribute = catalog.getAttribute(tableOid, sequence.column);
        if (!attribute) throw DbError("XX000", "identity owner attribute is missing");
        PgDependRow edge;
        edge.classid = PgClassOid_Class; edge.objid = sequence.oid; edge.objsubid = 0;
        edge.refclassid = PgClassOid_Class; edge.refobjid = tableOid;
        edge.refobjsubid = attribute->attnum; edge.deptype = 'i';
        catalog.addDepend(edge);
    }
    if (!catalog.persistAll()) throw DbError("58030", "could not persist identity sequence ownership");
}

bool DdlExecutor::executeCreateTable(const CreateTableStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    CatalogManager::QualifiedName targetName;
    if (!CatalogManager::parseQualifiedName(stmt->tableName, targetName, true)) {
        std::cout << "ERROR: invalid table name \"" << stmt->tableName << "\"" << std::endl;
        return true;
    }
    const bool temporary = stmt->temp || stmt->localTemp ||
        targetName.schema == "pg_temp";

    const bool outerTransaction = g_engine.inTransaction();
    const bool createsSerialSequence = std::any_of(
        stmt->columns.begin(), stmt->columns.end(), [](const ColumnDef& column) {
            const std::string type = toLower(column.typeName);
            return type == "smallserial" || type == "serial2" ||
                type == "serial" || type == "serial4" ||
                type == "bigserial" || type == "serial8";
        });
    DdlTransaction txn(s);
    // A nested CREATE SEQUENCE needs a physical snapshot. Capture it before
    // creating the table, not between table creation and sequence creation.
    const bool createsIdentitySequence = std::any_of(
        stmt->columns.begin(), stmt->columns.end(),
        [](const ColumnDef& column) { return column.isGeneratedIdentity; }) ||
        std::any_of(stmt->likeClauses.begin(), stmt->likeClauses.end(),
        [](const auto& clause) { return clause.includingIdentity; });
    if (!outerTransaction || createsSerialSequence || createsIdentitySequence ||
        temporary || !stmt->partitionOf.empty())
        txn.enableSnapshotRollback();
    const bool deferSnapshot = !outerTransaction && !temporary &&
        stmt->partitionOf.empty() && stmt->asSelect.empty();
    if (!txn.begin(deferSnapshot ? DdlTransaction::SnapshotTiming::BeforeChange
                                 : DdlTransaction::SnapshotTiming::AtBegin)) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }
    if (!stmt->onCommitValid || (stmt->onCommitSpecified && !temporary)) {
        std::cout << "ERROR: ON COMMIT is only supported for valid temporary tables" << std::endl;
        return true;
    }
    if (temporary) g_engine.noteTemporaryObjectAccess(s.currentDB);
    std::string targetSchema = targetName.schema;
    if (targetSchema.empty()) {
        std::vector<std::string> searchPath;
        std::string canonicalSearchPath;
        if (!dbms::parseSessionSearchPath(
                s.searchPath, searchPath, canonicalSearchPath)) {
            std::cout << "ERROR: invalid search_path" << std::endl;
            return true;
        }
        for (const auto& rawSchema : searchPath) {
            const std::string candidate =
                dbms::expandSessionSearchPathEntry(rawSchema, s.effectiveUser());
            if (candidate == "pg_temp" ||
                candidate.rfind("pg_temp_", 0) == 0) {
                continue;
            }
            if (isCatalogNamespace(candidate) || g_engine.schemaExists(s.currentDB, candidate)) {
                targetSchema = candidate;
                break;
            }
        }
        if (targetSchema.empty() && !temporary) {
            std::cout << "ERROR: no schema has been selected to create in "
                         "(SQLSTATE 3F000)" << std::endl;
            return true;
        }
    }
    if (temporary && !targetName.schema.empty() &&
        targetName.schema != "pg_temp") {
        if (!isCatalogNamespace(targetName.schema) && !g_engine.schemaExists(s.currentDB, targetName.schema)) {
            std::cout << "ERROR: schema \"" << targetName.schema
                      << "\" does not exist (SQLSTATE 3F000)" << std::endl;
        } else {
            std::cout << "ERROR: cannot create temporary relation in "
                         "non-temporary schema (SQLSTATE 42P16)"
                      << std::endl;
        }
        return true;
    }
    if (temporary) targetSchema = sessionTempSchemaName(s);
    if (!temporary && targetSchema == "pg_catalog")
        throw DbError("42501", "permission denied to create relation in pg_catalog");
    if (!temporary && !isCatalogNamespace(targetSchema) && !g_engine.schemaExists(s.currentDB, targetSchema)) {
        std::cout << "ERROR: schema \"" << targetSchema
                  << "\" does not exist (SQLSTATE 3F000)" << std::endl;
        return true;
    }
    CatalogManager* tableCatalog = nullptr;
    {
        try {
            tableCatalog = &g_engine.catalogService().get(s.currentDB);
            if (temporary && !tableCatalog->getTempNamespace(s.pid)) {
                txn.markSnapshotDirty();
                tableCatalog->createTempNamespace(s.pid);
            }
            const auto targetNamespace =
                tableCatalog->getNamespaceByName(targetSchema);
            if (!targetNamespace) {
                std::cout << "ERROR: schema \"" << targetSchema
                          << "\" has no catalog entry" << std::endl;
                return true;
            }
            if (tableCatalog->getClassByName(
                    targetName.name, targetNamespace->oid)) {
                if (stmt->ifNotExists) {
                    {
                        std::ostringstream diagnostic;
                        diagnostic << "relation \"" << stmt->tableName
                                  << "\" already exists, skipping";
                        dbms::emitNotice(diagnostic.str());
                    }
                    return false;
                }
                std::cout << "ERROR: relation \"" << stmt->tableName
                          << "\" already exists (SQLSTATE 42P07)"
                          << std::endl;
                return true;
            }
        } catch (const std::exception& error) {
            std::cout << "CREATE TABLE catalog preflight failed: "
                      << error.what() << std::endl;
            return true;
        }
    }
    const std::string unqualifiedStorageName = targetSchema == "public"
        ? targetName.name : targetSchema + "__" + targetName.name;
    const std::string tname = temporary
        ? tempTablePrefix(s, targetName.name)
        : unqualifiedStorageName;
    if (g_engine.tableExists(s.currentDB, tname) || g_engine.viewExists(s.currentDB, tname)) {
        if (stmt->ifNotExists) {
            {
                std::ostringstream diagnostic;
                diagnostic << "table \"" << tname << "\" already exists, skipping";
                dbms::emitNotice(diagnostic.str());
            }
            return false;
        }
        std::cout << "ERROR: relation \"" << tname
                  << "\" already exists (SQLSTATE 42P07)" << std::endl;
        return true;
    }

    if (temporary && !stmt->partitionOf.empty()) {
        std::cout << "CREATE TEMP TABLE PARTITION OF is not supported" << std::endl;
        return true;
    }
    const auto registerTemporaryTable = [&]() {
        if (!temporary) return;
        s.tempNamespaceCreated = true;
        s.tempTables.insert(targetName.name);
        s.tempTableOnCommit[targetName.name] = stmt->onCommit;
        if (g_engine.inTransaction()) {
            s.tempTablesCreatedInTransaction.insert(targetName.name);
        }
    };

    // CREATE TABLE child PARTITION OF parent ...
    if (!stmt->partitionOf.empty()) {
        std::string parent = resolveTableName(s, stmt->partitionOf);
        if (!g_engine.tableExists(s.currentDB, parent)) {
            std::cout << "Parent partitioned table " << stmt->partitionOf
                      << " not found" << std::endl;
            return true;
        }
        TableSchema parentSchema = g_engine.getTableSchema(s.currentDB, parent);
        if (parentSchema.partitionType == TableSchema::PartitionType::None) {
            std::cout << "Parent table " << stmt->partitionOf
                      << " is not partitioned" << std::endl;
            return true;
        }

        // A partition stores the parent's row layout but owns no partition
        // routing metadata of its own. attachPartition records the bound on
        // the parent and creates the parent's partition data fork.
        TableSchema child = parentSchema;
        child.tablename = tname;
        child.owner = effectiveSessionRole(s);
        child.isTemporary = temporary;
        child.partitionType = TableSchema::PartitionType::None;
        child.partitionKey.clear();
        child.rangePartitions.clear();
        child.rangePartitionLowerBounds.clear();
        child.listPartitions.clear();
        child.hashPartitions = 0;
        child.defaultPartitionName.clear();
        child.subPartitionType = TableSchema::PartitionType::None;
        child.subPartitionKey.clear();
        child.subHashPartitions = 0;

        txn.markSnapshotDirty();
        if (g_engine.createTable(s.currentDB, child) != DBStatus::OK) {
            std::cout << "CREATE TABLE partition failed" << std::endl;
            return true;
        }
        txn.recordCreate(DdlObjectKind::Table, tname);
        DBStatus attach = g_engine.attachPartition(
            s.currentDB, parent, tname, stmt->partitionBoundSpec);
        if (attach != DBStatus::OK) {
            txn.rollback();
            if (attach == DBStatus::FEATURE_NOT_SUPPORTED) {
                throw DbError(
                    "0A000",
                    "CREATE TABLE PARTITION OF is not supported because "
                    "partition relation storage mapping is not implemented");
            }
            std::cout << "CREATE TABLE partition attach failed" << std::endl;
            return true;
        }

        if (!temporary) {
            try {
                CatalogManager& cat = *tableCatalog;
                registerTableInCatalog(
                    cat, child, targetSchema, targetName.name);
                if (!updateTableHierarchyFlagsInCatalog(
                        cat, s.currentDB, parent) ||
                    !updateTableHierarchyFlagsInCatalog(
                        cat, s.currentDB, tname, true)) {
                    throw std::runtime_error(
                        "cannot update partition catalog flags");
                }
                if (!cat.persistAll()) {
                    throw std::runtime_error(
                        "cannot persist partition catalog");
                }
            } catch (const std::exception& e) {
                std::cout << "CREATE TABLE partition catalog registration failed: "
                          << e.what() << std::endl;
                return true;
            }
        }
        if (!temporary) {
            g_engine.applyDefaultPrivileges(s.currentDB, targetSchema, "table", tname,
                                            effectiveSessionRole(s));
        }
        registerTemporaryTable();
        if (!txn.commit()) return true;
        return false;
    }

    // CREATE TABLE ... AS SELECT ...
    if (!stmt->asSelect.empty()) {
        if (executeCreateTableAs(stmt, s, tname, txn)) return true;
        {
            try {
                CatalogManager& cat = *tableCatalog;
                registerTableInCatalog(
                    cat, g_engine.getTableSchema(s.currentDB, tname),
                    targetSchema, targetName.name);
                if (!cat.persistAll()) {
                    throw std::runtime_error("cannot persist CTAS catalog");
                }
            } catch (const std::exception& e) {
                std::cout << "CTAS catalog registration failed: "
                          << e.what() << std::endl;
                return true;
            }
        }
        registerTemporaryTable();
        if (!txn.commit()) return true;
        return false;
    }

    TableSchema tbl;
    tbl.tablename = tname;
    tbl.owner = effectiveSessionRole(s);
    tbl.isTemporary = temporary;
    tbl.isUnlogged = stmt->unlogged;
    tbl.tablespace = stmt->tablespace.empty() ? "pg_default" : stmt->tablespace;
    for (const auto& option : stmt->options) {
        if (option.first == "oids" && toLower(stripQuotes(option.second)) == "false") continue;
        // Preserve accepted syntax for these existing declarations. The
        // current automatic vacuum setting is instance-wide.
        if (option.first == "autovacuum_enabled" || option.first == "toast.autovacuum_enabled")
            continue;
        if (option.first != "fillfactor") {
            if (isExtendedCompatMode(s.compatibilityMode) &&
                !internalConstraintStorageOption(option.first)) continue;
            throw DbError("22023", "unrecognized storage parameter: " + option.first);
        }
        if (!stmt->partitionType.empty() && !isExtendedCompatMode(s.compatibilityMode))
            throw DbError("42809", "fillfactor is not supported on partitioned tables");
        if (tbl.storageParams.count(option.first) != 0)
            throw DbError("22023", "parameter \"fillfactor\" specified more than once");
        tbl.storageParams.emplace(option.first, normalizedTableFillfactor(option.second));
    }

    // CREATE TABLE ... (LIKE source [INCLUDING ...]) — copy source columns first.
    // Plain LIKE copies column definitions + NOT NULL + collation only. DEFAULTS,
    // CHECK constraints, identity and PK/UNIQUE are copied only with the matching
    // INCLUDING option (or INCLUDING ALL).
    std::vector<std::pair<std::string, std::string>> likeColumnComments;
    size_t copiedPrimaryKeyCount = 0;
    std::set<std::string> locallyDeclaredColumnNames;
    for (const auto& lc : stmt->likeClauses) {
        if (!lc.optionsValid) {
            std::cout << "ERROR: invalid CREATE TABLE LIKE option \""
                      << lc.invalidOption << "\"" << std::endl;
            return true;
        }
        std::string src = resolveTableName(s, lc.tableName);
        if (!g_engine.tableExists(s.currentDB, src)) {
            std::cout << "LIKE source table " << lc.tableName << " not found" << std::endl;
            return true;
        }
        if (lc.includingStatistics) {
            bool hasStatistics = false;
            std::string statisticsError;
            if (!likeSourceHasExtendedStatistics(
                    s.currentDB, src, hasStatistics, statisticsError)) {
                std::cout << "ERROR: cannot inspect LIKE source statistics: "
                          << statisticsError << std::endl;
                return true;
            }
            if (hasStatistics) {
                std::cout << "ERROR: LIKE INCLUDING STATISTICS is not supported "
                             "for a source with extended statistics"
                          << std::endl;
                return true;
            }
        }
        TableSchema srcSchema = g_engine.getTableSchema(s.currentDB, src);
        if (lc.includingIndexes) {
            bool hasUncopyableIndex = false;
            std::string indexError;
            if (!inspectLikeSourceIndexes(
                    s.currentDB, src, srcSchema,
                    hasUncopyableIndex, indexError)) {
                std::cout << "ERROR: cannot inspect LIKE source indexes: "
                          << indexError << std::endl;
                return true;
            }
            if (hasUncopyableIndex) {
                std::cout << "ERROR: LIKE INCLUDING INDEXES cannot clone one "
                             "or more standalone indexes or exclusion constraints"
                          << std::endl;
                return true;
            }
        }
        const size_t destinationOffset = tbl.len();
        for (size_t i = 0; i < srcSchema.len(); ++i) {
            if (!locallyDeclaredColumnNames.insert(
                    srcSchema.cols[i].dataName).second) {
                throw DbError("42701", "column \"" + srcSchema.cols[i].dataName + "\" specified more than once");
            }
            if (tbl.len() >= MAX_COLUMNS)
                throw DbError("54011", "tables can have at most " + std::to_string(MAX_COLUMNS) + " columns");
            Column c = srcSchema.cols[i];
            if (!lc.includingDefaults && c.defaultOrigin != Column::DefaultOrigin::Domain) {
                c.defaultValue.clear();
                c.defaultOrigin = stored_domain::inheritsDefault(c) ? Column::DefaultOrigin::Domain : Column::DefaultOrigin::LegacyFrozen;
            }
            if (!lc.includingConstraints) {
                c.checkExpr.clear();
                c.hasStoredDomainCheck = false;
                c.checkConstraintName.clear();
            }
            if (!lc.includingGenerated) {
                c.generatedExpr.clear();
                c.generatedKind = 0;
            } else if (c.generatedKind == 'v') {
                checkVirtualColumnType(s.currentDB, c.dataName,
                                       c.domainName.empty() ? c.dataType : c.domainName);
            }
            if (!lc.includingIdentity && c.identityKind != 0) {
                c.isAutoIncrement = false;
                c.identityKind = 0;
                c.identitySequenceOid = 0;
            }
            if (!lc.includingIndexes) {
                c.isPrimaryKey = false;
                c.isUnique = false;
            }
            tbl.append(c);
            if (lc.includingComments) {
                const std::string comment = g_engine.getColumnComment(
                    s.currentDB, src, c.dataName);
                if (!comment.empty()) {
                    likeColumnComments.emplace_back(c.dataName, comment);
                }
            }
        }
        if (lc.includingIndexes) {
            std::vector<size_t> sourcePrimaryKey = srcSchema.pkColIndices;
            if (sourcePrimaryKey.empty()) {
                for (size_t i = 0; i < srcSchema.len(); ++i) {
                    if (srcSchema.cols[i].isPrimaryKey) {
                        sourcePrimaryKey.push_back(i);
                    }
                }
            }
            if (!sourcePrimaryKey.empty() && ++copiedPrimaryKeyCount > 1) {
                std::cout << "ERROR: multiple primary keys for table are not allowed"
                          << std::endl;
                return true;
            }
            for (const size_t sourceIndex : sourcePrimaryKey) {
                if (sourceIndex >= srcSchema.len()) {
                    std::cout << "ERROR: LIKE source has invalid primary key metadata"
                              << std::endl;
                    return true;
                }
                const size_t targetIndex = destinationOffset + sourceIndex;
                tbl.pkColIndices.push_back(targetIndex);
                tbl.cols[targetIndex].isPrimaryKey = true;
                tbl.cols[targetIndex].isNull = false;
            }
            for (const auto& sourceUnique : srcSchema.uniqueConstraints) {
                std::vector<size_t> targetUnique;
                targetUnique.reserve(sourceUnique.size());
                for (const size_t sourceIndex : sourceUnique) {
                    if (sourceIndex >= srcSchema.len()) {
                        std::cout << "ERROR: LIKE source has invalid unique "
                                     "constraint metadata"
                                  << std::endl;
                        return true;
                    }
                    targetUnique.push_back(destinationOffset + sourceIndex);
                }
                tbl.uniqueConstraints.push_back(std::move(targetUnique));
                // LIKE chooses a fresh default constraint name for the target.
                tbl.uniqueConstraintNames.emplace_back();
            }
        }
        if (lc.includingConstraints) {
            tbl.additionalCheckConstraints.insert(
                tbl.additionalCheckConstraints.end(),
                srcSchema.additionalCheckConstraints.begin(),
                srcSchema.additionalCheckConstraints.end());
        }
    }

    // Convert locally declared columns before merging inheritance so a local
    // declaration with the same name as a parent column is merged instead of
    // being appended as a duplicate after the inheritance pass.
    for (const auto& cd : stmt->columns) {
        if(system_attributes::reserved(cd.name))throw DbError("42701","column name conflicts with a system column: "+cd.name);
        if (!locallyDeclaredColumnNames.insert(cd.name).second) {
            throw DbError("42701", "column \"" + cd.name + "\" specified more than once");
        }
        Column column;
        std::string typeError;
        if (!columnDefToColumn(cd, s.currentDB, column, typeError,
                              s.compatibilityMode)) {
            std::cout << "Invalid column type: " << typeError << std::endl;
            return true;
        }
        if (tbl.len() >= MAX_COLUMNS)
            throw DbError("54011", "tables can have at most " + std::to_string(MAX_COLUMNS) + " columns");
        tbl.append(column);
        for (size_t checkIndex = 1; checkIndex < cd.checkExprs.size();
             ++checkIndex) {
            CheckConstraint check;
            if (checkIndex < cd.checkNames.size()) {
                check.name = cd.checkNames[checkIndex];
            }
            check.expression = cd.checkExprs[checkIndex]->toString();
            tbl.additionalCheckConstraints.push_back(std::move(check));
        }
    }

    // CREATE TABLE ... INHERITS (parent, ...) — prepend inherited columns
    // (parent columns first, in declaration order, then this table's own;
    // same-named columns are not duplicated). The relationship is recorded
    // in <db>/.inherits so SELECT/UPDATE/DELETE can expand children.
    std::vector<std::string> inheritedParents;
    CatalogInheritanceColumns inheritanceCatalogColumns;
    if (!stmt->inherits.empty()) {
        const TableSchema localSchema = tbl;
        TableSchema merged = localSchema;
        merged.cols.clear();
        merged.fks.clear();
        merged.pkColIndices.clear();
        merged.uniqueConstraints.clear();
        merged.uniqueConstraintNames.clear();
        merged.additionalCheckConstraints.clear();

        std::map<std::string, size_t> mergedColumns;
        std::set<std::string> resolvedParents;
        std::set<std::string> inheritedColumnNames;
        std::set<std::string> localDefaultOverrides;
        for (size_t i = 0; i < localSchema.len(); ++i) {
            if (!localSchema.cols[i].defaultValue.empty()) {
                localDefaultOverrides.insert(localSchema.cols[i].dataName);
            }
        }
        std::vector<size_t> localColumnMap(
            localSchema.len(), std::numeric_limits<size_t>::max());
        std::string mergeError;
        const auto columnsHaveCompatibleTypes = [](const Column& left,
                                                   const Column& right) {
            const bool temporalScalar = !left.isArray && !right.isArray &&
                !left.isVariableLength && !right.isVariableLength &&
                (left.dataType == "time" || left.dataType == "timestamp" ||
                 left.dataType == "timestamptz");
            return left.dataType == right.dataType &&
                   (left.dsize == right.dsize || temporalScalar) &&
                   left.isVariableLength == right.isVariableLength &&
                   left.isUnsigned == right.isUnsigned &&
                   left.isArray == right.isArray &&
                   left.collation == right.collation &&
                   left.enumValues == right.enumValues &&
                   left.domainName == right.domainName;
        };
        auto mergeCheckConstraint = [&](Column& target,
                                        const Column& incoming) {
            if (incoming.checkExpr.empty()) return true;
            if (target.checkExpr.empty()) {
                target.checkExpr = incoming.checkExpr;
                target.hasStoredDomainCheck = incoming.hasStoredDomainCheck;
                target.checkConstraintName = incoming.checkConstraintName;
                target.deferrable = incoming.deferrable;
                target.initiallyDeferred = incoming.initiallyDeferred;
                return true;
            }
            if (!target.checkConstraintName.empty() &&
                target.checkConstraintName == incoming.checkConstraintName) {
                if (target.checkExpr != incoming.checkExpr ||
                    target.deferrable != incoming.deferrable ||
                    target.initiallyDeferred !=
                        incoming.initiallyDeferred) {
                    mergeError = "inherited CHECK constraint \"" +
                        target.checkConstraintName +
                        "\" has conflicting expressions";
                    return false;
                }
                return true;
            }
            CheckConstraint additional;
            additional.name = incoming.checkConstraintName;
            additional.expression = incoming.checkExpr;
            additional.deferrable = incoming.deferrable;
            additional.initiallyDeferred = incoming.initiallyDeferred;
            merged.additionalCheckConstraints.push_back(
                std::move(additional));
            return true;
        };
        std::map<std::string, std::string> generatedOrigins;
        std::set<std::string> localGenerationOverrides;
        for (const auto& column : localSchema.cols)
            if (column.generatedKind) localGenerationOverrides.insert(column.dataName);

        const auto boundGenerationIdentity = [&](const std::string& definition, const std::string& parent) {
            auto query = g_engine.prepareBoundQuery(s.currentDB, "SELECT (" + definition + ") FROM " + parent);
            const auto* select = dynamic_cast<const SelectStmt*>(query.ast.get());
            if (!select || select->selectList.size() != 1)
                throw DbError("XX001", "invalid inherited generation expression");
            return ExprHelper::preparedSortExpressionIdentity(select->selectList.front().expr.get(), query,
                [](const ColumnRefExpr& column) {
                    if (!column.binding) throw DbError("XX001", "unbound inherited generation column");
                    return std::to_string(column.binding->typeOid) + ":" + column.column;
                }, s.currentDB, &g_engine, false, select);
        };
        std::set<std::string> conflictingGenerationExpressions;
        const char* mergeState = "XX000";
        auto mergeColumn = [&](Column& target, const Column& incoming,
                               const std::string* parent) {
            const bool localDeclaration = parent == nullptr;
            if (!columnsHaveCompatibleTypes(target, incoming)) {
                mergeError = "inherited column \"" + incoming.dataName +
                    "\" has an incompatible type";
                return false;
            }
            const std::string& name = incoming.dataName;
            const bool inheritedGenerated = target.generatedKind != 0;
            if (!localDeclaration && target.generatedKind != incoming.generatedKind) {
                mergeState = "42804";
                mergeError = "inherited column " + quoteSqlIdentifierPart(name) + " has a generation conflict";
                return false;
            }
            if (localDeclaration) {
                if (incoming.generatedKind && target.generatedKind != incoming.generatedKind) {
                    mergeState = "42611";
                    mergeError = inheritedGenerated
                        ? "column " + quoteSqlIdentifierPart(name) + " inherits from generated column of different kind"
                        : "child column " + quoteSqlIdentifierPart(name) + " specifies generation expression";
                    return false;
                }
                if (inheritedGenerated && (incoming.isAutoIncrement || incoming.identityKind ||
                                           incoming.defaultOrigin == Column::DefaultOrigin::Column)) {
                    mergeState = "42611";
                    mergeError = "column " + quoteSqlIdentifierPart(name) + " inherits from generated column but specifies " +
                                 (incoming.identityKind ? "identity" : "default");
                    return false;
                }
                if (incoming.generatedKind) {
                    target.generatedExpr = incoming.generatedExpr;
                    conflictingGenerationExpressions.erase(name);
                }
            } else if (inheritedGenerated && target.generatedExpr != incoming.generatedExpr &&
                       !localGenerationOverrides.count(name) && !conflictingGenerationExpressions.count(name) &&
                       boundGenerationIdentity(target.generatedExpr, generatedOrigins.at(name)) !=
                           boundGenerationIdentity(incoming.generatedExpr, *parent)) {
                conflictingGenerationExpressions.insert(name);
            }
            target.isNull = target.isNull && incoming.isNull;
            if (!incoming.defaultValue.empty()) {
                if (localDeclaration || target.defaultValue.empty()) {
                    target.defaultValue = incoming.defaultValue;
                    target.defaultOrigin = incoming.defaultOrigin;
                } else if (target.defaultValue != incoming.defaultValue &&
                           localDefaultOverrides.count(
                               incoming.dataName) == 0) {
                    mergeError = "inherited column \"" + incoming.dataName +
                        "\" has conflicting default values";
                    return false;
                }
            }
            if (!mergeCheckConstraint(target, incoming)) return false;
            if (localDeclaration) {
                // PRIMARY KEY, UNIQUE and identity are local-only properties.
                target.isPrimaryKey = incoming.isPrimaryKey;
                target.isUnique = incoming.isUnique;
                target.isAutoIncrement = incoming.isAutoIncrement;
                target.identityKind = incoming.identityKind;
                target.identitySequenceOid = incoming.identitySequenceOid;
            }
            return true;
        };

        for (const auto& parentRaw : stmt->inherits) {
            const auto resolvedParent = resolveInheritanceParent(s, parentRaw, tname);
            if (!resolvedParent) return true;
            const auto& parent = *resolvedParent;
            if (!resolvedParents.insert(parent).second) {
                std::cout << "ERROR: relation \"" << parentRaw
                          << "\" would be inherited from more than once (SQLSTATE 42P07)"
                          << std::endl;
                return true;
            }
            inheritedParents.push_back(parent);
            TableSchema parentSchema = g_engine.getTableSchema(s.currentDB, parent);
            for (size_t i = 0; i < parentSchema.len(); ++i) {
                Column inherited = parentSchema.cols[i];
                auto& provenance =
                    inheritanceCatalogColumns[inherited.dataName];
                provenance.isLocal =
                    locallyDeclaredColumnNames.count(inherited.dataName) != 0;
                ++provenance.directParentCount;
                // These constraints are local to the parent. CHECK and
                // NOT NULL remain on the inherited column.
                inherited.isPrimaryKey = false;
                inherited.isUnique = false;
                inherited.isAutoIncrement = false;
                inherited.identityKind = 0;
                inherited.identitySequenceOid = 0;
                const auto existing = mergedColumns.find(inherited.dataName);
                inheritedColumnNames.insert(inherited.dataName);
                if (existing != mergedColumns.end()) {
                    if (!mergeColumn(
                            merged.cols[existing->second], inherited, &parentRaw)) {
                        return rejectDdlCommand(mergeState, mergeError);
                    }
                    continue;
                }
                if (merged.len() >= MAX_COLUMNS)
                    throw DbError("54011", "tables can have at most " + std::to_string(MAX_COLUMNS) + " columns");
                mergedColumns[inherited.dataName] = merged.len();
                if (inherited.generatedKind) generatedOrigins.emplace(inherited.dataName, parentRaw);
                merged.append(inherited);
            }
            merged.additionalCheckConstraints.insert(
                merged.additionalCheckConstraints.end(),
                parentSchema.additionalCheckConstraints.begin(),
                parentSchema.additionalCheckConstraints.end());
        }

        for (size_t i = 0; i < localSchema.len(); ++i) {
            const Column& local = localSchema.cols[i];
            const auto existing = mergedColumns.find(local.dataName);
            if (existing != mergedColumns.end()) {
                if (inheritedColumnNames.count(local.dataName) == 0) {
                    throw DbError("42701", "column \"" + local.dataName + "\" specified more than once");
                }
                if (!mergeColumn(
                        merged.cols[existing->second], local, nullptr)) {
                    return rejectDdlCommand(mergeState, mergeError);
                }
                localColumnMap[i] = existing->second;
                continue;
            }
            if (merged.len() >= MAX_COLUMNS)
                throw DbError("54011", "tables can have at most " + std::to_string(MAX_COLUMNS) + " columns");
            localColumnMap[i] = merged.len();
            mergedColumns[local.dataName] = merged.len();
            merged.append(local);
        }
        if (!conflictingGenerationExpressions.empty())
            return rejectDdlCommand("42611", "column " + quoteSqlIdentifierPart(*conflictingGenerationExpressions.begin()) +
                                              " inherits conflicting generation expressions");
        for (const size_t localIndex : localSchema.pkColIndices) {
            if (localIndex >= localColumnMap.size()) {
                std::cout << "ERROR: invalid local primary key metadata"
                          << std::endl;
                return true;
            }
            merged.pkColIndices.push_back(localColumnMap[localIndex]);
        }
        for (const auto& localUnique : localSchema.uniqueConstraints) {
            std::vector<size_t> remapped;
            for (const size_t localIndex : localUnique) {
                if (localIndex >= localColumnMap.size()) {
                    std::cout << "ERROR: invalid local unique constraint metadata"
                              << std::endl;
                    return true;
                }
                remapped.push_back(localColumnMap[localIndex]);
            }
            merged.uniqueConstraints.push_back(std::move(remapped));
        }
        merged.uniqueConstraintNames = localSchema.uniqueConstraintNames;
        for (size_t i = 0; i < localSchema.fkLen(); ++i) {
            merged.appendFK(localSchema.fks[i]);
        }
        merged.additionalCheckConstraints.insert(
            merged.additionalCheckConstraints.end(),
            localSchema.additionalCheckConstraints.begin(),
            localSchema.additionalCheckConstraints.end());
        // This is a new child heap: inherited SQL types need not inherit the
        // parent's physical units. Each parent's existing rows keep its codec.
        for (size_t i = 0; i < merged.len(); ++i) {
            auto& column = merged.cols[i];
            if (!column.isArray && (column.dataType == "time" ||
                column.dataType == "timestamp" || column.dataType == "timestamptz")) {
                column.storageCodec = Column::StorageCodec::TemporalMicros;
                column.dsize = sizeof(int64_t);
            } else if (!column.isArray && column.dataType == "timetz") {
                column.storageCodec = Column::StorageCodec::ZonedClock;
                column.dsize = TIMETZ_SIZE;
            }
        }
        tbl = merged;
    }

    // CREATE TABLE name OF composite_type — derive columns from the type's fields.
    if (!stmt->ofType.empty()) {
        StorageEngine::CompositeType ct = g_engine.getCompositeType(s.currentDB, stmt->ofType);
        if (ct.name.empty()) {
            ct = g_engine.getCompositeType(s.currentDB, toLower(stmt->ofType));
        }
        if (ct.name.empty()) {
            std::cout << "OF type " << stmt->ofType << " not found" << std::endl;
            return true;
        }
        for (const auto& f : ct.fields) {
            if (tbl.len() >= MAX_COLUMNS)
                throw DbError("54011", "tables can have at most " + std::to_string(MAX_COLUMNS) + " columns");
            ColumnDef cd;
            cd.name = f.first;
            cd.isNull = true;
            // Parse a stored field type string like "varchar(50)" / "numeric(10,2)" / "int".
            const std::string& ts = f.second;
            size_t lp = ts.find('(');
            if (lp != std::string::npos) {
                cd.typeName = trim(ts.substr(0, lp));
                size_t rp = ts.find(')', lp);
                std::string mods = ts.substr(lp + 1,
                    (rp == std::string::npos ? ts.size() : rp) - lp - 1);
                std::stringstream ms(mods);
                std::string m;
                while (std::getline(ms, m, ',')) {
                    m = trim(m);
                    if (!m.empty()) cd.typeMods.push_back(m);
                }
            } else {
                cd.typeName = trim(ts);
            }
            Column column;
            std::string typeError;
            if (!columnDefToColumn(cd, s.currentDB, column, typeError,
                            s.compatibilityMode)) {
                std::cout << "Invalid column type: " << typeError << std::endl;
                return true;
            }
            tbl.append(column);
        }
    }

    // CREATE sees all columns, including later ordinary declarations and merged parents.
    for (const auto& definition : stmt->columns) {
        if (!definition.generatedKind) continue;
        const auto column = std::find_if(tbl.cols.begin(), tbl.cols.end(),
            [&](const Column& item) { return item.dataName == definition.name; });
        if (column == tbl.cols.end())
            throw DbError("XX000", "generation declaration lost its target column");
        column->generatedExpr = bindGenerationExpression(definition.generatedExpr,
            definition.generatedKind, definition.name, tbl, targetSchema, targetName.name, s.currentDB);
    }

    // An inherited column may have been declared by an older server.
    for (const auto& column : tbl.cols) {
        if (column.generatedKind == 'v' && !locallyDeclaredColumnNames.count(column.dataName))
            checkVirtualColumnType(s.currentDB, column.dataName,
                                   column.domainName.empty() ? column.dataType : column.domainName);
    }

    // PARTITION BY (col) — wire partition metadata from AST to engine.
    if (!stmt->partitionBy.empty()) {
        auto* colRef = dynamic_cast<ColumnRefExpr*>(stmt->partitionBy[0].expr.get());
        if (colRef) tbl.partitionKey = colRef->column;
        std::string pt = toLower(stmt->partitionType);
        if (pt == "range") tbl.partitionType = TableSchema::PartitionType::Range;
        else if (pt == "list") tbl.partitionType = TableSchema::PartitionType::List;
        else if (pt == "hash") tbl.partitionType = TableSchema::PartitionType::Hash;
    }

    for(size_t i=0;i<tbl.len();++i)if(tbl.cols[i].generatedKind=='v' &&
        (tbl.cols[i].isPrimaryKey || tbl.cols[i].isUnique))
        throw DbError("0A000","indexes on virtual generated columns are not supported");

    // Inline PRIMARY KEY declarations and a copied key each already define
    // the table's one permitted primary key.  Without composite index metadata,
    // multiple inline flags represent multiple declarations rather than one
    // composite key.
    bool hasPrimaryKeyDefinition = !tbl.pkColIndices.empty();
    if (hasPrimaryKeyDefinition) {
        std::set<size_t> representedPrimaryColumns(
            tbl.pkColIndices.begin(), tbl.pkColIndices.end());
        for (size_t i = 0; i < tbl.len(); ++i) {
            if (tbl.cols[i].isPrimaryKey &&
                representedPrimaryColumns.count(i) == 0) {
                std::cout << "ERROR: multiple primary keys for table are not allowed"
                          << std::endl;
                return true;
            }
        }
    }
    if (!hasPrimaryKeyDefinition) {
        size_t inlinePrimaryKeys = 0;
        for (size_t i = 0; i < tbl.len(); ++i) {
            if (tbl.cols[i].isPrimaryKey) ++inlinePrimaryKeys;
        }
        if (inlinePrimaryKeys > 1) {
            std::cout << "ERROR: multiple primary keys for table are not allowed"
                      << std::endl;
            return true;
        }
        hasPrimaryKeyDefinition = inlinePrimaryKeys == 1;
    }

    // Keep implicit foreign-key names addressable by ALTER/DROP CONSTRAINT
    // and by DROP TABLE ... CASCADE.  PostgreSQL derives these from the
    // relation and referencing column, adding a suffix for collisions.
    std::set<std::string> usedConstraintNames;
    std::map<std::string, const TableConstraint*> unnamedForeignKeys;
    std::map<std::string, const TableConstraint*> unnamedDeferredUnique;
    for (const auto& constraint : stmt->constraints) {
        if (!constraint.name.empty()) {
            usedConstraintNames.insert(constraint.name);
        }
    }

    // Table-level constraints
    for (const auto& tc : stmt->constraints) {
        std::string t = toLower(tc.type);
        if (t == "primary key") {
            if (hasPrimaryKeyDefinition) {
                std::cout << "ERROR: multiple primary keys for table are not allowed"
                          << std::endl;
                return true;
            }
            if (tc.columns.empty()) {
                std::cout << "ERROR: PRIMARY KEY requires at least one column"
                          << std::endl;
                return true;
            }
            auto primaryColumns = resolveIndexKeyColumns(tbl, tc.columns, t);
            rejectVirtualKey(tbl,tc.columns,"indexes");
            tbl.pkColIndices = std::move(primaryColumns);
            for (const size_t columnIndex : tbl.pkColIndices) {
                tbl.cols[columnIndex].isPrimaryKey = true;
                tbl.cols[columnIndex].isNull = false;
            }
            hasPrimaryKeyDefinition = true;
        } else if (t == "unique") {
            if (tc.columns.empty()) {
                std::cout << "ERROR: UNIQUE requires at least one column"
                          << std::endl;
                return true;
            }
            auto idxs = resolveIndexKeyColumns(tbl, tc.columns, t);
            rejectVirtualKey(tbl,tc.columns,"indexes");
            tbl.uniqueConstraints.push_back(std::move(idxs));
            auto name = tc.name;
            if (name.empty()) {
                size_t suffix = 0;
                do {
                    name = generatedKeyName(targetName.name, tc.columns, "_key", suffix++);
                } while (!usedConstraintNames.insert(name).second);
                if (tc.deferrable) unnamedDeferredUnique.emplace(name, &tc);
            }
            tbl.uniqueConstraintNames.push_back(std::move(name));
        } else if (t == "foreign key") {
            rejectVirtualKey(tbl,tc.columns,"foreign keys");
            ForeignKey fk = tableConstraintToForeignKey(tc);
            // Store the relation selected by the creation-time search_path.
            // Re-resolving an unqualified name during a later DROP or DML
            // can bind to an unrelated relation after search_path changes.
            fk.refTable = resolveTableName(s, fk.refTable);
            if (fk.name.empty()) {
                size_t suffix = 0;
                do {
                    fk.name = generatedKeyName(targetName.name, tc.columns, "_fkey", suffix++);
                } while (!usedConstraintNames.insert(fk.name).second);
                unnamedForeignKeys.emplace(fk.name, &tc);
            }
            tbl.appendFK(fk);
        } else if (t == "check") {
            if (tbl.len() == 0 || !tc.checkExpr) {
                std::cout << "ERROR: CHECK constraint requires an expression"
                          << std::endl;
                return true;
            }
            const std::string expression = tc.checkExpr->toString();
            if (tbl.cols[0].checkExpr.empty()) {
                tbl.cols[0].checkExpr = expression;
                tbl.cols[0].hasStoredDomainCheck = false;
                tbl.cols[0].checkConstraintName = tc.name;
                tbl.cols[0].deferrable = tc.deferrable;
                tbl.cols[0].initiallyDeferred = tc.initiallyDeferred;
            } else {
                CheckConstraint check;
                check.name = tc.name;
                check.expression = expression;
                check.deferrable = tc.deferrable;
                check.initiallyDeferred = tc.initiallyDeferred;
                tbl.additionalCheckConstraints.push_back(std::move(check));
            }
        } else if (t == "exclude") {
            // Defer creation until the table exists; collect for later.
        }
    }

    std::string checkConstraintError;
    if (!normalizeNamedCheckConstraints(tbl, checkConstraintError)) {
        std::cout << "ERROR: " << checkConstraintError << std::endl;
        return true;
    }

    if (outerTransaction && !g_engine.hasTransactionBackup() &&
        !g_engine.beginCreateTableUndo(s.currentDB)) {
        throw DbError("58030", "could not prepare recovery for CREATE TABLE");
    }
    const DatabaseMetadataWrite metadataWrite(g_engine.dbPath(s.currentDB));
    if (!metadataWrite.acquired())
        throw DbError("55P03", "another backend is publishing database metadata");

    // Prepare the database-wide inheritance graph before creating any physical
    // relation.  Publishing it is deferred until the child exists, but an
    // unreadable/non-regular graph must fail without leaving a table behind.
    std::filesystem::path inheritancePath;
    std::string inheritanceMetadata;
    if (!inheritedParents.empty()) {
        inheritancePath = std::filesystem::path(g_engine.dbPath(s.currentDB)) /
            ".inherits";
        inheritance_graph::Image graph;
        try {
            graph = inheritance_graph::read(inheritancePath);
        } catch (const DbError& error) {
            std::cout << error.what() << std::endl;
            return true;
        }
        int32_t highest = 0;
        std::set<std::string> existingParents;
        for (const auto& edge : graph.edges) {
            if (edge.child != tname) continue;
            highest = std::max(highest, edge.sequence);
            existingParents.insert(edge.parent);
        }
        for (const auto& parent : inheritedParents) {
            if (!existingParents.insert(parent).second) continue;
            highest = inheritance_graph::nextSequence(highest);
            graph.edges.push_back({parent, tname, highest});
        }
        inheritanceMetadata = inheritance_graph::serialize(graph.edges);
    }

    // Duplicate names and invalid definitions can return without copying the
    // database. The automatic transaction has held its exclusive lock since
    // preflight. An identity sequence may be the first persistent change.
    std::set<std::string> checkedDefaults;
    for (const auto& definition : stmt->columns) {
        if (!definition.defaultValue) continue;
        const auto inserted = checkedDefaults.insert(storedColumnDefault(definition.defaultValue.get()));
        if (inserted.second) validateColumnDefaultInputs(*inserted.first, s.currentDB);
    }
    if (deferSnapshot && !txn.enableSnapshotRollback()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }
    std::vector<PendingIdentitySequence> identitySequences;
    for (size_t i = 0; i < tbl.len(); ++i) {
        auto& column = tbl.cols[i];
        if (column.identityKind == 0) continue;
        std::vector<std::pair<std::string, std::string>> options;
        for (const auto& definition : stmt->columns)
            if (definition.name == column.dataName) options = definition.identityOptions;
        std::optional<SequenceInfo> copied;
        if (column.identitySequenceOid != 0) {
            const auto sequence = tableCatalog->getClass(column.identitySequenceOid);
            const auto ns = sequence ? tableCatalog->getNamespace(sequence->relnamespace) : std::nullopt;
            if (!sequence || sequence->relkind != 'S' || !ns)
                throw DbError("XX001", "LIKE source identity sequence is missing");
            copied.emplace();
            if (g_engine.getSequenceInfo(s.currentDB,
                    sequenceStorageName(ns->nspname, sequence->relname), *copied) != DBStatus::OK)
                throw DbError("XX001", "LIKE source identity sequence cannot be read");
            column.identitySequenceOid = 0;
        }
        identitySequences.push_back(createIdentityColumnSequence(
            s, txn, *tableCatalog, targetSchema, targetName.name,
            column, options, copied ? &*copied : nullptr, tbl.isUnlogged));
    }

    std::vector<CreateObjectStmt> serialSequences;
    {
        const auto tableNamespace = tableCatalog->getNamespaceByName(targetSchema);
        std::set<std::string> reservedSequenceNames;
        for (const auto& definition : stmt->columns) {
            const std::string type = toLower(definition.typeName);
            if (type != "smallserial" && type != "serial2" &&
                type != "serial" && type != "serial4" &&
                type != "bigserial" && type != "serial8") continue;
            std::string sequenceName;
            for (uint64_t suffix = 0;; ++suffix) {
                sequenceName = serialSequenceRelationName(targetName.name, definition.name, suffix);
                if (!tableCatalog->getClassByName(sequenceName, tableNamespace->oid) &&
                    reservedSequenceNames.count(sequenceName) == 0 &&
                    !g_engine.sequenceExists(s.currentDB, sequenceStorageName(targetSchema, sequenceName)))
                    break;
                if (suffix == std::numeric_limits<uint64_t>::max()) {
                    std::cout << "ERROR: cannot choose serial sequence name (SQLSTATE 54000)" << std::endl;
                    return true;
                }
            }
            reservedSequenceNames.insert(sequenceName);
            for (size_t i = 0; i < tbl.len(); ++i) {
                if (tbl.cols[i].dataName != definition.name) continue;
                tbl.cols[i].isNull = false;
                tbl.cols[i].isAutoIncrement = false;
                tbl.cols[i].defaultValue = serialNextvalDefault(targetSchema, sequenceName);
                break;
            }
            CreateObjectStmt sequence(SqlCommand::CreateSequence);
            sequence.objectType = "SEQUENCE";
            sequence.objectName = quoteSqlIdentifierPart(targetSchema) + "." + quoteSqlIdentifierPart(sequenceName);
            sequence.options["ownedby"] = quoteSqlIdentifierPart(targetSchema) + "." +
                quoteSqlIdentifierPart(targetName.name) + "." + quoteSqlIdentifierPart(definition.name);
            sequence.options["maxvalue"] = (type == "smallserial" || type == "serial2")
                ? "32767" : ((type == "serial" || type == "serial4")
                    ? "2147483647" : "9223372036854775807");
            sequence.options["as"] = (type == "smallserial" || type == "serial2")
                ? "smallint" : ((type == "serial" || type == "serial4") ? "integer" : "bigint");
            serialSequences.push_back(std::move(sequence));
        }
    }

    txn.markSnapshotDirty();
    for(size_t i=0;i<tbl.len();++i)if(system_attributes::reserved(tbl.cols[i].dataName))
        throw DbError("42701","column name conflicts with a system column: "+tbl.cols[i].dataName);
    std::string createError, createState;
    DBStatus res = g_engine.createTable(s.currentDB, tbl, &createError, &createState);
    if (res != DBStatus::OK) {
        if (!createState.empty())
            std::cout << "ERROR: " << createError << " (SQLSTATE " << createState << ")" << std::endl;
        else
            std::cout << "CREATE TABLE failed" << std::endl;
        return true;
    }
    // Constraint metadata and catalog registration happen after the physical
    // relation exists.  Keep the relation in the rollback log immediately.
    txn.recordCreate(DdlObjectKind::Table, tname);

    if (!inheritedParents.empty() &&
        !index_file::writeAtomically(
            inheritancePath, inheritanceMetadata)) {
        std::cout << "Could not persist inheritance metadata" << std::endl;
        return true;
    }

    for (const auto& [columnName, comment] : likeColumnComments) {
        const DBStatus commentStatus = g_engine.commentOnColumn(
            s.currentDB, tname, columnName, comment);
        if (commentStatus != DBStatus::OK) {
            std::cout << "CREATE TABLE LIKE comment copy failed" << std::endl;
            return true;
        }
    }

    // The primary-key name is metadata, not an interchangeable label.  Keep
    // it alongside the other constraint metadata so DROP CONSTRAINT can
    // distinguish the real key from an unrelated or misspelled name.
    if (tbl.hasPrimaryKey()) {
        const auto nameSpace = tableCatalog->getNamespaceByName(targetSchema);
        std::string primaryKeyName = !temporary && nameSpace
            ? availablePrimaryKeyName(*tableCatalog, nameSpace->oid, targetName.name) : targetName.name + "_pkey";
        for (const auto& tc : stmt->constraints) {
            if (toLower(tc.type) == "primary key" && !tc.name.empty()) {
                primaryKeyName = tc.name;
                break;
            }
        }
        DBStatus primaryKeyMetadataStatus = g_engine.updateStorageParams(
            s.currentDB, tname,
            {{PRIMARY_KEY_CONSTRAINT_NAME_PARAM, primaryKeyName}});
        if (!alterStatusOk(primaryKeyMetadataStatus, "Constraint")) return true;
    }

    // Create exclusion constraints now that the table exists.
    for (const auto& tc : stmt->constraints) {
        if (toLower(tc.type) != "exclude") continue;
        StorageEngine::ExclusionConstraint ec;
        ec.name = tc.name;
        ec.tableName = tname;
        ec.accessMethod = tc.accessMethod.empty() ? "btree" : tc.accessMethod;
        for (const auto& e : tc.excludeElements) {
            ec.elements.push_back({e.first, toLower(e.second)});
        }
        ec.wherePredicate = tc.excludeWhere;
        DBStatus exclusionStatus = g_engine.createExclusionConstraint(s.currentDB, ec);
        if (exclusionStatus != DBStatus::OK) {
            std::cout << "CREATE TABLE exclusion constraint failed" << std::endl;
            return true;
        }
    }
    for (const auto& tc : stmt->constraints) {
        if (tc.name.empty()) continue;
        if (!alterStatusOk(persistConstraintMetadata(
                s.currentDB, tname, tc.name, !tc.notValid, tc.notValid,
                tc.deferrable, tc.initiallyDeferred), "Constraint")) return true;
    }
    for (const auto& [name, definition] : unnamedDeferredUnique) {
        if (!alterStatusOk(persistConstraintMetadata(s.currentDB, tname, name,
                true, false, true, definition->initiallyDeferred), "Constraint")) return true;
    }
    for (size_t i = 0; i < tbl.fkLen(); ++i) {
        const auto& fk = tbl.fks[i];
        if (fk.name.empty() || std::any_of(
                stmt->constraints.begin(), stmt->constraints.end(),
                [&](const TableConstraint& tc) { return tc.name == fk.name; })) {
            continue;
        }
        const auto entry = unnamedForeignKeys.find(fk.name);
        const auto* definition = entry == unnamedForeignKeys.end() ? nullptr : entry->second;
        const bool notValid = definition && definition->notValid;
        if (!alterStatusOk(persistConstraintMetadata(
                s.currentDB, tname, fk.name, !notValid, notValid,
                definition && definition->deferrable,
                definition && definition->initiallyDeferred),
                "Constraint")) return true;
    }
    if (!temporary) {
        g_engine.applyDefaultPrivileges(s.currentDB, targetSchema, "table", tname,
                                        effectiveSessionRole(s));
    }

    {
        try {
            CatalogManager& cat = *tableCatalog;
            std::map<std::string, int32_t> declaredVarcharMods;
            for (const auto& definition : stmt->columns) {
                int32_t modifier = -1;
                if (declaredColumnTypeMod(definition, modifier)) {
                    declaredVarcharMods[definition.name] = modifier;
                }
            }
            registerTableInCatalog(
                cat, tbl, targetSchema, targetName.name,
                inheritedParents.empty()
                    ? nullptr : &inheritanceCatalogColumns,
                &declaredVarcharMods);
            const auto tableRelation = cat.getClassByName(
                targetName.name,
                cat.getNamespaceByName(targetSchema)->oid);
            if (!tableRelation || tableRelation->relkind != 'r') {
                throw std::runtime_error("created table catalog row is missing");
            }
            if (!tbl.fks.empty() || !tbl.uniqueConstraints.empty() ||
                std::any_of(tbl.cols.begin(), tbl.cols.end(), [](const auto& c) { return c.isUnique; }))
                foreign_key_catalog::synchronize(g_engine, s.currentDB, cat, *tableRelation, tname);
            if (tbl.hasPrimaryKey()) index_catalog::synchronizePrimary(g_engine, s.currentDB, cat, *tableRelation, tname);
            attachIdentityColumnSequences(cat, tableRelation->oid, identitySequences);
            for (const auto& parent : inheritedParents) {
                if (!updateTableHierarchyFlagsInCatalog(
                        cat, s.currentDB, parent)) {
                    throw std::runtime_error(
                        "cannot update inheritance catalog flags");
                }
            }
            // DEFAULT nextval() references remain part of the physical table
            // definition and are handled by sequence DROP/RENAME scanning.
            // Modeling them as sequence -> table auto-dependencies would make
            // an ordinary DROP TABLE incorrectly delete an independent
            // sequence; pg_attrdef is not modeled as a separate catalog class.
            if (!cat.persistAll()) {
                throw std::runtime_error("cannot persist table catalog");
            }
        } catch (const DbError&) {
            throw;
        } catch (const std::exception& e) {
            std::cout << "CREATE TABLE catalog registration failed: "
                      << e.what() << std::endl;
            return true;
        }
    }

    // Ownership requires the real table/attribute catalog entries above.
    // Nested sequence creates belong to this enclosing DDL transaction.
    for (const auto& sequence : serialSequences) {
        if (executeCreateSequence(&sequence, s)) return true;
    }
    try {
        auto& catalog = g_engine.catalogService().get(s.currentDB);
        const auto nameSpace = catalog.getNamespaceByName(targetSchema);
        const auto relation = nameSpace ? catalog.getClassByName(targetName.name, nameSpace->oid) : std::nullopt;
        if (!relation) throw DbError("XX001", "created default owner has no catalog identity");
        const auto physical = g_engine.readPersistedSchemaForCatalog(s.currentDB, tname);
        if (!physical) throw DbError("XX001", "created default owner has no physical schema");
        // Registration already published the table. A fresh relation without
        // defaults has no pg_attrdef changes to publish a second time. Check
        // the stored schema so inherited and implicit defaults are included.
        if (std::any_of(physical->cols.begin(), physical->cols.end(), [](const Column& column) {
                return !column.generatedExpr.empty() || !column.defaultValue.empty();
            }) || !catalog.findAttrdefs(relation->oid).empty()) {
            std::set<std::string> declared;
            for (const auto& column : physical->cols) declared.insert(column.dataName);
            synchronizeDefaultObjects(catalog, s.currentDB, tname, relation->oid, *physical, g_engine, &s, declared);
            if (!catalog.persistAll()) throw DbError("58030", "could not persist column default objects");
        }
    } catch (const DbError& error) {
        std::cout << "ERROR: " << error.what() << " (SQLSTATE " << error.sqlState() << ")" << std::endl;
        return true;
    }
    registerTemporaryTable();
    if (!txn.commit()) return true;
    std::cout << "CREATE TABLE succeeded" << std::endl;
    return false;
}

struct PhysicalCascadeAction {
    enum class Kind { Table, Index, Sequence, View, MaterializedView, Default };

    Kind kind = Kind::Table;
    std::string name;
    std::string tableName;
    std::string accessMethod;
    std::string key;
};

static bool catalogTableStorageName(const CatalogManager& catalog,
                                    const PgClassRow& relation,
                                    std::string& storageName,
                                    std::string& error) {
    const auto relationNamespace =
        catalog.getNamespace(relation.relnamespace);
    if (!relationNamespace) {
        error = "relation namespace is missing";
        return false;
    }
    if (const Session* session = currentSession()) {
        if (relation.relpersistence == 't' &&
            relationNamespace->nspname == sessionTempSchemaName(*session) &&
            (session->tempTables.count(relation.relname) ||
             session->transientTempTables.count(relation.relname))) {
            storageName = tempTablePrefix(*session, relation.relname);
            return true;
        }
    }
    storageName = relationNamespace->nspname == "public"
        ? relation.relname
        : relationNamespace->nspname + "__" + relation.relname;
    return true;
}

static bool catalogViewStorageName(const CatalogManager& catalog,
                                   const PgClassRow& relation,
                                   std::string& storageName,
                                   std::string& error) {
    const auto relationNamespace =
        catalog.getNamespace(relation.relnamespace);
    if (!relationNamespace) {
        error = "relation namespace is missing";
        return false;
    }
    storageName = relationNamespace->nspname == "public"
        ? relation.relname
        : relationNamespace->nspname + "." + relation.relname;
    return true;
}

static bool catalogSequenceStorageName(const CatalogManager& catalog,
                                       const PgClassRow& relation,
                                       std::string& storageName,
                                       std::string& error) {
    const auto relationNamespace =
        catalog.getNamespace(relation.relnamespace);
    if (!relationNamespace) {
        error = "sequence namespace is missing";
        return false;
    }
    storageName = sequenceStorageName(
        relationNamespace->nspname, relation.relname);
    return true;
}

static std::string canonicalOwnedTableName(const std::string& name) {
    return name.rfind("public.", 0) == 0 ? name.substr(7) : name;
}

static bool updateOwnedSequenceNames(
    CatalogManager& catalog, const std::string& dbname, Oid tableOid,
    const std::string& oldTableName, const std::string& newTableName,
    int32_t renamedColumnNumber, const std::string& oldColumnName,
    const std::string& newColumnName) {
    const bool renamingColumn = renamedColumnNumber > 0;
    std::set<Oid> updatedSequences;
    for (const auto& dependency :
         catalog.findRefs(PgClassOid_Class, tableOid, -1)) {
        if (dependency.classid != PgClassOid_Class ||
            dependency.objsubid != 0 ||
            (dependency.deptype != 'a' && dependency.deptype != 'i')) {
            continue;
        }
        if (renamingColumn && dependency.refobjsubid > 0 &&
            dependency.refobjsubid != renamedColumnNumber) {
            continue;
        }
        const auto dependent = catalog.getClass(dependency.objid);
        if (!dependent || dependent->relkind != 'S' ||
            updatedSequences.count(dependent->oid) != 0) {
            continue;
        }

        std::string sequenceStorageName;
        std::string sequenceNameError;
        if (!catalogSequenceStorageName(
                catalog, *dependent, sequenceStorageName,
                sequenceNameError)) {
            std::cout << "owned sequence metadata update failed: "
                      << sequenceNameError << std::endl;
            return false;
        }
        SequenceInfo current;
        if (g_engine.getSequenceInfo(
                dbname, sequenceStorageName, current) != DBStatus::OK) {
            std::cout << "owned sequence metadata update failed: cannot read "
                      << sequenceStorageName << std::endl;
            return false;
        }

        // Current releases identify the owning column in pg_depend. Legacy
        // releases used zero for both true ownership and ordinary DEFAULT
        // references, so only trust such a row when the sequence file names
        // this table (and, for a column rename, this column).
        const bool explicitOwnership = dependency.refobjsubid > 0;
        const bool legacyOwnership =
            dependency.refobjsubid == 0 &&
            !current.ownedByTable.empty() &&
            canonicalOwnedTableName(current.ownedByTable) ==
                canonicalOwnedTableName(oldTableName);
        if (!explicitOwnership && !legacyOwnership) continue;

        if (renamingColumn) {
            if ((explicitOwnership &&
                 dependency.refobjsubid != renamedColumnNumber) ||
                (legacyOwnership &&
                 current.ownedByColumn != oldColumnName)) {
                continue;
            }
        }

        SequenceInfo update;
        update.ownedBySpecified = true;
        update.ownedByTable = renamingColumn
            ? canonicalOwnedTableName(oldTableName)
            : canonicalOwnedTableName(newTableName);
        update.ownedByColumn = renamingColumn
            ? newColumnName : current.ownedByColumn;
        if (update.ownedByColumn.empty() && explicitOwnership) {
            for (const auto& attribute :
                 catalog.findAttributesByNum(tableOid)) {
                if (attribute.attnum == dependency.refobjsubid) {
                    update.ownedByColumn = attribute.attname;
                    break;
                }
            }
        }
        if (update.ownedByColumn.empty() ||
            g_engine.alterSequence(
                dbname, sequenceStorageName, update) != DBStatus::OK) {
            std::cout << "owned sequence metadata update failed for "
                      << sequenceStorageName << std::endl;
            return false;
        }
        updatedSequences.insert(dependent->oid);
    }
    return true;
}

static bool updateOwnedSequenceTableNames(
    CatalogManager& catalog, const std::string& dbname, Oid tableOid,
    const std::string& oldTableName, const std::string& newTableName) {
    return updateOwnedSequenceNames(
        catalog, dbname, tableOid, oldTableName, newTableName,
        0, "", "");
}

static bool updateOwnedSequenceColumnNames(
    CatalogManager& catalog, const std::string& dbname, Oid tableOid,
    int32_t columnNumber, const std::string& tableName,
    const std::string& oldColumnName, const std::string& newColumnName) {
    return updateOwnedSequenceNames(
        catalog, dbname, tableOid, tableName, tableName,
        columnNumber, oldColumnName, newColumnName);
}

// Catalog CASCADE plans are dependency-complete, but catalog deletion alone
// is not enough: every file-backed dependent relation must be removed before
// the catalog plan is published.  Build the physical worklist first so an
// unresolvable index can fail closed without having changed storage.
static bool buildPhysicalCascadeActions(
    const CatalogManager& catalog,
    StorageEngine& engine,
    const std::string& dbname,
    Oid rootOid,
    const CatalogManager::DropPlan& plan,
    std::vector<PhysicalCascadeAction>& actions,
    std::string& error,
    Oid defaultRemovedWithColumn = INVALID_OID) {
    for (const auto& object : plan.objectsToDrop) {
        if (object.first == PgClassOid_Attrdef) {
            const auto definition = catalog.getAttrdef(object.second);
            if (!definition) { error = "dependent attribute default is missing"; return false; }
            // Its physical column was already removed by this DROP COLUMN;
            // the combined catalog plan still owns removal of the object.
            if (definition->oid == defaultRemovedWithColumn) continue;
            if (std::find(plan.objectsToDrop.begin(), plan.objectsToDrop.end(),
                std::make_pair(PgClassOid_Class, definition->adrelid)) != plan.objectsToDrop.end()) continue;
            const auto owner = catalog.getClass(definition->adrelid);
            const auto attributes = catalog.findAttributes(definition->adrelid);
            const auto attribute = std::find_if(attributes.begin(), attributes.end(),
                [&](const auto& row) { return row.attnum == definition->adnum; });
            if (!owner || attribute == attributes.end() || attribute->attgenerated) {
                error = "dependent default has no ordinary owning column"; return false;
            }
            std::string tableName;
            if (!catalogTableStorageName(catalog, *owner, tableName, error)) return false;
            const auto schema = engine.readPersistedSchemaForCatalog(dbname, tableName);
            bool found = false;
            if (schema) for (size_t i = 0; i < schema->len(); ++i) if (schema->cols[i].dataName == attribute->attname) {
                found = schema->cols[i].defaultValue == definition->expression;
                break;
            }
            if (!found) { error = "dependent default differs from its physical column"; return false; }
            actions.push_back({PhysicalCascadeAction::Kind::Default, attribute->attname, tableName, "", ""});
            continue;
        }
        if (object.first != PgClassOid_Class || object.second == rootOid) continue;

        const auto relation = catalog.getClass(object.second);
        if (!relation) {
            error = "dependent catalog relation is missing";
            return false;
        }
        const PgClassRow rel = *relation;

        if (rel.relkind == 'r' || rel.relkind == 'p') {
            std::string tableName;
            if (!catalogTableStorageName(
                    catalog, rel, tableName, error)) {
                return false;
            }
            actions.push_back({PhysicalCascadeAction::Kind::Table,
                               tableName, "", "", ""});
            continue;
        }
        if (rel.relkind == 'S') {
            std::string sequenceName;
            if (!catalogSequenceStorageName(
                    catalog, rel, sequenceName, error)) {
                return false;
            }
            actions.push_back({PhysicalCascadeAction::Kind::Sequence,
                               sequenceName, "", "", ""});
            continue;
        }
        if (rel.relkind == 'v' || rel.relkind == 'm') {
            std::string viewName;
            if (!catalogViewStorageName(
                    catalog, rel, viewName, error)) {
                return false;
            }
            const auto kind = rel.relkind == 'v'
                ? PhysicalCascadeAction::Kind::View
                : PhysicalCascadeAction::Kind::MaterializedView;
            actions.push_back({kind, viewName, "", "", ""});
            continue;
        }
        if (rel.relkind != 'i') continue;

        const auto registration = catalog.registeredIndex(rel.oid, {});
        if (registration && registration->primary) {
            // Removing the heap also removes its built-in primary index.
            const auto owner = std::make_pair(PgClassOid_Class, registration->table.oid);
            if (registration->table.oid != rootOid &&
                std::find(plan.objectsToDrop.begin(), plan.objectsToDrop.end(), owner) == plan.objectsToDrop.end()) {
                error = "primary index cannot be removed independently of its owning table";
                return false;
            }
            continue;
        }

        std::string tableName;
        for (const auto& dependency :
             catalog.findDepends(PgClassOid_Class, rel.oid)) {
            if (dependency.refclassid != PgClassOid_Class) continue;
            const auto referenced = catalog.getClass(dependency.refobjid);
            if (referenced && referenced->relkind == 'r') {
                if (!catalogTableStorageName(
                        catalog, *referenced, tableName, error)) {
                    return false;
                }
                break;
            }
        }
        if (tableName.empty()) {
            error = "dependent index has no owning table";
            return false;
        }

        bool resolved = false;
        auto named = engine.getNamedIndex(dbname, tableName, rel.relname);
        if (named) {
            actions.push_back({PhysicalCascadeAction::Kind::Index, rel.relname,
                               tableName, named->accessMethod, named->key});
            resolved = true;
        }
        if (!resolved) {
            for (const auto& composite : engine.getCompositeIndexes(dbname, tableName)) {
                if (composite.name == rel.relname) {
                    actions.push_back({PhysicalCascadeAction::Kind::Index, rel.relname,
                                       tableName, "composite", composite.name});
                    resolved = true;
                    break;
                }
            }
        }
        if (!resolved) {
            error = "dependent index has no physical metadata";
            return false;
        }
    }
    return true;
}

static bool dropPhysicalCascadeAction(StorageEngine& engine,
                                      const std::string& dbname,
                                      const PhysicalCascadeAction& action) {
    DBStatus status = DBStatus::INVALID_VALUE;
    if (action.kind == PhysicalCascadeAction::Kind::Table) {
        status = engine.dropTable(dbname, action.name);
    } else if (action.kind == PhysicalCascadeAction::Kind::Sequence) {
        status = engine.dropSequence(dbname, action.name);
    } else if (action.kind == PhysicalCascadeAction::Kind::View) {
        status = engine.dropView(dbname, action.name);
    } else if (action.kind ==
               PhysicalCascadeAction::Kind::MaterializedView) {
        status = engine.dropMaterializedView(dbname, action.name);
    } else if (action.kind == PhysicalCascadeAction::Kind::Default) {
        // The catalog plan removes the object afterwards. Synchronizing here
        // would delete it early and invalidate that already checked plan.
        return engine.alterTableDropDefault(dbname, action.tableName, action.name) == DBStatus::OK;
    } else {
        status = engine.dropIndexByAccessMethod(dbname, action.tableName,
                                                action.key, action.accessMethod);
    }
    // A missing physical file is already in the desired post-drop state; the
    // catalog plan still needs to remove its stale metadata.  Other failures
    // must abort and let DdlTransaction restore the snapshot.
    return status == DBStatus::OK || status == DBStatus::TABLE_NOT_FOUND;
}

static bool executeSchemaPhysicalDropPlan(
    StorageEngine& engine, CatalogManager& catalog, const std::string& dbname,
    const CatalogManager::DropPlan& catalogPlan, bool cascade,
    const std::vector<std::string>& storageOnlyTables,
    std::set<std::string>& droppedSequenceStorageNames,
    std::string& error) {
    std::vector<PhysicalCascadeAction> actions;
    if (!buildPhysicalCascadeActions(
            catalog, engine, dbname, INVALID_OID,
            catalogPlan, actions, error)) {
        return false;
    }

    for (const auto& table : storageOnlyTables)
        actions.push_back({PhysicalCascadeAction::Kind::Table, table, "", "", ""});

    std::set<std::string> droppedTableStorageNames;
    std::set<std::string> sequenceStorageNames;
    for (const auto& action : actions) {
        if (action.kind == PhysicalCascadeAction::Kind::Table) {
            droppedTableStorageNames.insert(action.name);
        } else if (action.kind == PhysicalCascadeAction::Kind::Sequence) {
            sequenceStorageNames.insert(action.name);
        }
    }

    // pg_depend does not yet include stored foreign-key constraints.  A
    // namespace CASCADE drops its tables but must only remove an external
    // child's FK, not the child relation itself.
    std::vector<std::pair<std::string, std::string>> foreignKeysToDrop;
    for (const auto& childName : engine.getTableNames(dbname)) {
        if (droppedTableStorageNames.count(childName) != 0) continue;
        const TableSchema child = engine.getTableSchema(dbname, childName);
        for (size_t i = 0; i < child.fkLen(); ++i) {
            const auto& fk = child.fks[i];
            bool referencesDroppedTable =
                droppedTableStorageNames.count(fk.refTable) != 0;
            if (!referencesDroppedTable && fk.refTable.find('.') !=
                    std::string::npos) {
                const auto dot = fk.refTable.find('.');
                const std::string physical = fk.refTable.substr(0, dot) ==
                        "public"
                    ? fk.refTable.substr(dot + 1)
                    : fk.refTable.substr(0, dot) + "__" +
                          fk.refTable.substr(dot + 1);
                referencesDroppedTable =
                    droppedTableStorageNames.count(physical) != 0;
            }
            if (!referencesDroppedTable && fk.refTable.find('.') ==
                    std::string::npos &&
                !engine.tableExists(dbname, fk.refTable)) {
                for (const auto& target : droppedTableStorageNames) {
                    if (CatalogService::logicalName(target).name ==
                        fk.refTable) {
                        error = "ambiguous legacy foreign key target on " +
                                childName;
                        return false;
                    }
                }
            }
            if (!referencesDroppedTable) continue;
            if (!cascade) {
                error = "foreign key in " + childName +
                        " depends on a table in the schema";
                return false;
            }
            if (fk.name.empty()) {
                error = "unnamed foreign key in " + childName +
                        " cannot be removed safely";
                return false;
            }
            foreignKeysToDrop.emplace_back(childName, fk.name);
        }
    }
    for (const auto& [childName, constraintName] : foreignKeysToDrop) {
        if (engine.alterTableDropConstraint(
                dbname, childName, constraintName) != DBStatus::OK ||
            engine.updateStorageParams(
                dbname, childName,
                {{constraintMetadataKey(constraintName, "validated"), ""},
                 {constraintMetadataKey(constraintName, "not_valid"), ""},
                 {constraintMetadataKey(constraintName, "deferrable"), ""},
                 {constraintMetadataKey(constraintName, "initially_deferred"), ""}})
                != DBStatus::OK) {
            error = "cannot remove foreign key " + constraintName +
                    " from " + childName;
            return false;
        }
    }

    // pg_attrdef is not modeled as a catalog class. Preserve its normal
    // dependency behavior explicitly for sequences reached through the
    // namespace plan, including defaults in other schemas.
    std::set<std::pair<std::string, std::string>> defaultsToClear;
    for (const auto& sequenceName : sequenceStorageNames) {
        for (const auto& dependency :
             findDefaultNextvalDeps(dbname, sequenceName, engine)) {
            if (droppedTableStorageNames.count(dependency.first) != 0) {
                continue;
            }
            if (!cascade) {
                error = "default on " + dependency.first + "." +
                        dependency.second + " depends on sequence " +
                        sequenceName;
                return false;
            }
            defaultsToClear.insert(dependency);
        }
    }

    std::set<std::string> changedDefaultTables;
    for (const auto& dependency : defaultsToClear) {
        if (engine.alterTableDropDefault(
                dbname, dependency.first,
                dependency.second) != DBStatus::OK) {
            error = "cannot clear default on " + dependency.first + "." +
                    dependency.second;
            return false;
        }
        changedDefaultTables.insert(dependency.first);
    }
    for (const auto& changedTable : changedDefaultTables) {
        if (!synchronizeTableAttributesInCatalog(dbname, changedTable, nullptr, engine)) {
            error = "cannot persist default removal for " + changedTable;
            return false;
        }
    }

    for (const auto& action : actions) {
        if (!dropPhysicalCascadeAction(engine, dbname, action)) {
            error = "cannot remove relation " + action.name;
            return false;
        }
        if (action.kind == PhysicalCascadeAction::Kind::Sequence) {
            droppedSequenceStorageNames.insert(action.name);
        }
    }
    return true;
}

// An OWNED BY dependency is automatic in PostgreSQL: dropping the owning
// column also drops the sequence, even under RESTRICT. A normal dependency
// on that sequence (represented here by a stored DEFAULT expression rather
// than pg_attrdef) still blocks RESTRICT and is removed only for CASCADE.
static bool dropOwnedSequencesForColumn(
    CatalogManager& catalog, const std::string& dbname,
    const std::string& physicalTableName,
    const std::string& logicalTableName, Oid tableOid,
    int32_t columnNumber, const std::string& columnName, bool cascade,
    std::set<std::string>& droppedSequenceStorageNames,
    StorageEngine& engine) {
    struct Target {
        Oid oid = INVALID_OID;
        std::string storageName;
        std::vector<std::pair<std::string, std::string>> defaultDependencies;
        CatalogManager::DropPlan catalogPlan;
    };

    std::vector<Target> targets;
    std::set<Oid> targetOids;
    std::set<std::string> targetStorageNames;
    const auto removedDefault = catalog.getAttrdefForColumn(tableOid, columnNumber);
    for (const auto& dependency :
         catalog.findRefs(PgClassOid_Class, tableOid, -1)) {
        if (dependency.classid != PgClassOid_Class ||
            dependency.objsubid != 0 || (dependency.deptype != 'a' && dependency.deptype != 'i')) {
            continue;
        }
        if (dependency.refobjsubid > 0 &&
            dependency.refobjsubid != columnNumber) {
            continue;
        }

        const auto dependent = catalog.getClass(dependency.objid);
        if (!dependent || dependent->relkind != 'S' ||
            targetOids.count(dependent->oid) != 0) {
            continue;
        }

        std::string storageName;
        std::string error;
        if (!catalogSequenceStorageName(
                catalog, *dependent, storageName, error)) {
            std::cout << "ALTER TABLE DROP COLUMN owned sequence planning failed: "
                      << error << std::endl;
            return false;
        }
        SequenceInfo sequenceInfo;
        if (engine.getSequenceInfo(
                dbname, storageName, sequenceInfo) != DBStatus::OK) {
            std::cout << "ALTER TABLE DROP COLUMN cannot read owned sequence "
                      << storageName << std::endl;
            return false;
        }

        // Current dependencies carry the owning attribute number. A zero
        // sub-id is accepted only for genuine legacy ownership corroborated
        // by the sequence file; old releases also emitted zero rows for
        // unrelated DEFAULT nextval() references.
        if (dependency.refobjsubid == 0 &&
            (sequenceInfo.ownedByTable.empty() ||
             canonicalOwnedTableName(sequenceInfo.ownedByTable) !=
                 canonicalOwnedTableName(logicalTableName) ||
             sequenceInfo.ownedByColumn != columnName)) {
            continue;
        }

        Target target;
        target.oid = dependent->oid;
        target.storageName = storageName;
        for (const auto& defaultDependency :
             findDefaultNextvalDeps(dbname, storageName, engine)) {
            if (defaultDependency.first == physicalTableName &&
                defaultDependency.second == columnName) {
                continue;
            }
            target.defaultDependencies.push_back(defaultDependency);
        }
        if (!cascade && !target.defaultDependencies.empty()) {
            const auto& blocker = target.defaultDependencies.front();
            std::cout << "ERROR: cannot drop column " << columnName
                      << " because default on " << blocker.first << "."
                      << blocker.second << " depends on owned sequence "
                      << storageName << std::endl;
            return false;
        }
        std::vector<std::pair<Oid, Oid>> roots{{PgClassOid_Class, target.oid}};
        if (removedDefault) roots.emplace_back(PgClassOid_Attrdef, removedDefault->oid);
        target.catalogPlan = catalog.planDrop(
            roots,
            cascade ? CatalogManager::DropBehavior::Cascade
                    : CatalogManager::DropBehavior::Restrict);
        if (!target.catalogPlan.ok()) {
            std::cout << "ERROR: " << target.catalogPlan.error << " (SQLSTATE 2BP01)" << std::endl;
            return false;
        }
        targetOids.insert(target.oid);
        targetStorageNames.insert(target.storageName);
        targets.push_back(std::move(target));
    }

    if (targets.empty()) return true;

    CatalogManager::DropPlan combinedCatalogPlan;
    std::set<std::pair<Oid, Oid>> plannedCatalogObjects;
    std::vector<PhysicalCascadeAction> physicalActions;
    for (const auto& target : targets) {
        for (const auto& object : target.catalogPlan.objectsToDrop) {
            if (plannedCatalogObjects.insert(object).second) {
                combinedCatalogPlan.objectsToDrop.push_back(object);
            }
        }

        std::vector<PhysicalCascadeAction> targetActions;
        std::string error;
        if (!buildPhysicalCascadeActions(
                catalog, engine, dbname, target.oid,
                target.catalogPlan, targetActions, error,
                removedDefault ? removedDefault->oid : INVALID_OID)) {
            std::cout << "ALTER TABLE DROP COLUMN dependency planning failed: "
                      << error << std::endl;
            return false;
        }
        for (auto& action : targetActions) {
            if (action.kind == PhysicalCascadeAction::Kind::Sequence &&
                targetStorageNames.count(action.name) != 0) {
                continue;
            }
            const auto duplicate = std::find_if(
                physicalActions.begin(), physicalActions.end(),
                [&](const PhysicalCascadeAction& existing) {
                    return existing.kind == action.kind &&
                           existing.name == action.name &&
                           existing.tableName == action.tableName &&
                           existing.accessMethod == action.accessMethod &&
                           existing.key == action.key;
                });
            if (duplicate == physicalActions.end()) {
                physicalActions.push_back(std::move(action));
            }
        }
    }

    std::set<std::pair<std::string, std::string>> clearedDefaults;
    std::set<std::string> changedDefaultTables;
    for (const auto& target : targets) {
        for (const auto& dependency : target.defaultDependencies) {
            if (!clearedDefaults.insert(dependency).second) continue;
            if (engine.alterTableDropDefault(
                    dbname, dependency.first,
                    dependency.second) != DBStatus::OK) {
                std::cout << "ALTER TABLE DROP COLUMN failed to clear default on "
                          << dependency.first << "." << dependency.second
                          << std::endl;
                return false;
            }
            changedDefaultTables.insert(dependency.first);
        }
    }
    for (const auto& changedTable : changedDefaultTables) {
        // Publish changes to the owner after the caller marks its removed
        // column. The heap already omits it at this point.
        if (changedTable == physicalTableName) continue;
        if (!synchronizeTableAttributesInCatalog(dbname, changedTable, nullptr, engine)) {
            std::cout << "ALTER TABLE DROP COLUMN default catalog update failed for "
                      << changedTable << std::endl;
            return false;
        }
    }

    for (const auto& action : physicalActions) {
        if (!dropPhysicalCascadeAction(engine, dbname, action)) {
            std::cout << "ALTER TABLE DROP COLUMN dependency cleanup failed for "
                      << action.name << std::endl;
            return false;
        }
        if (action.kind == PhysicalCascadeAction::Kind::Sequence) {
            droppedSequenceStorageNames.insert(action.name);
        }
    }
    for (const auto& target : targets) {
        if (engine.dropSequence(
                dbname, target.storageName) != DBStatus::OK) {
            std::cout << "ALTER TABLE DROP COLUMN failed to drop owned sequence "
                      << target.storageName << std::endl;
            return false;
        }
        droppedSequenceStorageNames.insert(target.storageName);
    }

    std::string catalogError;
    if (!catalog.applyDropPlan(combinedCatalogPlan, &catalogError)) {
        std::cout << "ALTER TABLE DROP COLUMN sequence catalog cleanup failed: "
                  << catalogError << std::endl;
        return false;
    }
    if (!catalog.persistAll()) {
        std::cout << "ALTER TABLE DROP COLUMN sequence catalog persistence failed"
                  << std::endl;
        return false;
    }
    return true;
}

// Keep the complete DROP group locked until the outer transaction finishes.
static bool failedToLockDropTarget(const std::string& table) {
    auto& locks = g_engine.getLockManager();
    if (locks.lockMetadata(table)) return false;
    return rejectDdlCommand(locks.lastTableLockWasDeadlock() ? "40P01" : "55P03",
                            "could not obtain lock on relation \"" + table + "\"");
}

static bool executeDropTableSingle(const DropStmt* stmt, Session& s,
                                  const std::set<std::string>& plannedTables = {}) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }

    if (stmt->objectNames.empty()) {
        std::cout << "SQL syntax error: DROP TABLE name" << std::endl;
        return true;
    }
    if (stmt->objectNames.size() != 1) {
        std::cout << "DROP TABLE with multiple targets is not supported"
                  << std::endl;
        return true;
    }
    const std::string logicalName = stmt->objectNames.front();
    CatalogManager::QualifiedName tableName;
    const bool validLogicalName =
        CatalogManager::parseQualifiedName(logicalName, tableName);
    const std::string tempLogicalName = validLogicalName
        ? tableName.name : logicalName;
    const bool droppingTemp =
        (tableName.schema.empty() || tableName.schema == "pg_temp" ||
         tableName.schema == sessionTempSchemaName(s)) &&
        s.tempTables.count(tempLogicalName) != 0;
    if (validLogicalName &&
        !tableName.schema.empty() &&
        !((tableName.schema == "pg_temp" || tableName.schema == sessionTempSchemaName(s)) &&
          (s.tempNamespaceCreated ||
           s.tempTables.count(tableName.name) != 0 ||
           s.transientTempTables.count(tableName.name) != 0)) &&
        !g_engine.schemaExists(s.currentDB, tableName.schema)) {
        if (stmt->ifExists) {
            {
                std::ostringstream diagnostic;
                diagnostic << "table \"" << logicalName
                          << "\" does not exist, skipping";
                dbms::emitNotice(diagnostic.str());
            }
            return false;
        }
        std::cout << "ERROR: schema \"" << tableName.schema
                  << "\" does not exist (SQLSTATE 3F000)" << std::endl;
        return true;
    }
    std::string tname = resolveTableName(s, logicalName);
    Oid resolvedCatalogOid = INVALID_OID;
    // Relation kinds share a namespace. Check the catalog before looking for
    // the heap file: a view has no table schema file, while a materialized
    // view may have a backing heap that must not be removed by DROP TABLE.
    // A session temp table takes precedence over a same-named catalog object.
    if (!droppingTemp) {
        try {
            std::vector<std::string> rawSearchPath;
            std::vector<std::string> catalogSearchPath;
            std::string canonicalSearchPath;
            if (!dbms::parseSessionSearchPath(
                    s.searchPath, rawSearchPath, canonicalSearchPath)) {
                rawSearchPath = {"public"};
            }
            for (const auto& rawSchema : rawSearchPath) {
                const std::string schema =
                    dbms::expandSessionSearchPathEntry(
                        rawSchema, s.effectiveUser());
                if (g_engine.schemaExists(s.currentDB, schema)) {
                    catalogSearchPath.push_back(schema);
                }
            }
            const auto relation =
                g_engine.catalogService().get(s.currentDB).resolveRelationSnapshot(
                    logicalName, catalogSearchPath);
            if (relation) resolvedCatalogOid = relation->oid;
            if (relation && relation->relkind != 'r' &&
                relation->relkind != 'p') {
                std::cout << "ERROR: \"" << logicalName
                          << "\" is not a table (SQLSTATE 42809)"
                          << std::endl;
                return true;
            }
        } catch (const std::exception& error) {
            std::cout << "DROP TABLE: catalog lookup failed: "
                      << error.what() << " (SQLSTATE XX001)"
                      << std::endl;
            return true;
        }
    }
    if (!g_engine.tableExists(s.currentDB, tname)) {
        if (stmt->ifExists) {
            {
                std::ostringstream diagnostic;
                diagnostic << "table \"" << tname << "\" does not exist, skipping";
                dbms::emitNotice(diagnostic.str());
            }
            return false;
        }
        // PG: DROP TABLE on a missing table reports
        // table "x" does not exist (SQLSTATE 42P01 via the wire
        // layer's relation mapping).
        std::cout << "ERROR:  table \"" << tname << "\" does not exist" << std::endl;
        return true;
    }

    checkPortalUse(s, tname, "DROP TABLE");
    if (plannedTables.empty() && failedToLockDropTarget(tname)) return true;
    const auto inheritance = inheritance_graph::read(g_engine.dbPath(s.currentDB) / ".inherits");
    std::vector<std::string> inheritanceParents;
    for (const auto& edge : inheritance.edges) {
        if (edge.child == tname) inheritanceParents.push_back(edge.parent);
        if (edge.parent != tname) continue;
        return rejectDdlCommand("2BP01", "cannot drop table \"" + logicalName +
                                "\" because table \"" + edge.child + "\" inherits from it");
    }

    // Foreign keys live in table storage metadata and are not necessarily
    // represented by pg_depend.  Do not let a catalog-only RESTRICT plan
    // remove a referenced relation while leaving a live child constraint.
    std::vector<std::pair<std::string, std::string>> foreignKeysToDrop;
    for (const auto& candidate : g_engine.getTableNames(s.currentDB)) {
        if (candidate == tname) continue;
        // A foreign key in another explicitly dropped table is internal to
        // this atomic target group; only surviving tables can block RESTRICT.
        if (plannedTables.count(candidate) != 0) continue;
        const TableSchema child =
            g_engine.getTableSchema(s.currentDB, candidate);
        for (size_t i = 0; i < child.fkLen(); ++i) {
            const std::string& storedReference = child.fks[i].refTable;
            const bool exactReference = storedReference == tname ||
                (storedReference.find('.') != std::string::npos &&
                 resolveTableName(s, storedReference) == tname);
            // Old schema files may contain a bare name.  Its original
            // search_path was not persisted, so fail conservatively rather
            // than delete a possibly referenced relation.
            const bool ambiguousLegacyReference = !exactReference &&
                storedReference.find('.') == std::string::npos &&
                !g_engine.tableExists(s.currentDB, storedReference) &&
                CatalogService::logicalName(tname).name == storedReference;
            if (!exactReference && !ambiguousLegacyReference) continue;
            if (stmt->cascade) {
                if (ambiguousLegacyReference) {
                    std::cout << "ERROR: ambiguous legacy foreign key target "
                                 "requires migration (SQLSTATE 0A000)"
                              << std::endl;
                    return true;
                }
                if (child.fks[i].name.empty()) {
                    std::cout << "ERROR: cannot drop unnamed foreign key "
                                 "constraint (SQLSTATE 0A000)" << std::endl;
                    return true;
                }
                foreignKeysToDrop.emplace_back(candidate, child.fks[i].name);
            } else {
                std::cout << "ERROR: cannot drop table \"" << logicalName
                          << "\" because foreign key in table \""
                          << candidate << "\" depends on it "
                             "(SQLSTATE 2BP01)" << std::endl;
                return true;
            }
        }
    }

    // Build the catalog-side CASCADE/RESTRICT plan before removing physical
    // storage. The legacy sequence-dependency migration below is the only
    // pre-plan mutation; it marks the snapshot dirty so a rejected plan
    // restores both disk and the live CatalogManager.
    CatalogManager* catalogManager = nullptr;
    CatalogManager::DropPlan catalogDropPlan;
    bool hasCatalogDropPlan = false;
    Oid catalogRootOid = INVALID_OID;
    const auto catalogQualifiedName = CatalogService::logicalName(tname);
    const std::string catalogLogicalName = catalogQualifiedName.schema.empty()
        ? catalogQualifiedName.name
        : (catalogQualifiedName.schema + "." + catalogQualifiedName.name);
    const std::string catalogLookupName = catalogQualifiedName.schema.empty()
        ? quoteSqlIdentifierPart(catalogQualifiedName.name)
        : quoteSqlIdentifierPart(catalogQualifiedName.schema) + "." +
              quoteSqlIdentifierPart(catalogQualifiedName.name);
    try {
        CatalogManager& cat = g_engine.catalogService().get(s.currentDB);
        catalogManager = &cat;
        const auto cls = resolvedCatalogOid != INVALID_OID
            ? cat.getClass(resolvedCatalogOid)
            : cat.resolveRelationSnapshot(catalogLookupName, {"public"});
        if (cls) {
            catalogRootOid = cls->oid;
            // Releases before this fix recorded an ordinary DEFAULT
            // nextval() as an auto-owned sequence dependency with a zero
            // referenced column. Distinguish those rows from genuine legacy
            // OWNED BY metadata by reading the sequence file before planning
            // the table drop, so an upgrade cannot silently delete an
            // independent sequence.
            const auto incomingDependencies = cat.findRefs(
                PgClassOid_Class, catalogRootOid, -1);
            for (const auto& dependency : incomingDependencies) {
                if (dependency.classid != PgClassOid_Class ||
                    dependency.objsubid != 0 ||
                    dependency.refobjsubid != 0 ||
                    dependency.deptype != 'a') {
                    continue;
                }
                const auto dependent =
                    cat.getClass(dependency.objid);
                if (!dependent || dependent->relkind != 'S') continue;

                std::string sequenceStorageName;
                std::string sequenceNameError;
                if (!catalogSequenceStorageName(
                        cat, *dependent, sequenceStorageName,
                        sequenceNameError)) {
                    std::cout << "DROP TABLE dependency migration failed: "
                              << sequenceNameError << std::endl;
                    return true;
                }
                SequenceInfo sequenceInfo;
                if (g_engine.getSequenceInfo(
                        s.currentDB, sequenceStorageName,
                        sequenceInfo) != DBStatus::OK) {
                    std::cout << "DROP TABLE dependency migration failed: cannot read sequence "
                              << sequenceStorageName << std::endl;
                    return true;
                }
                auto canonicalPublicName = [](const std::string& name) {
                    return name.rfind("public.", 0) == 0
                        ? name.substr(7) : name;
                };
                if (!sequenceInfo.ownedByTable.empty() &&
                    canonicalPublicName(sequenceInfo.ownedByTable) ==
                        canonicalPublicName(catalogLogicalName)) {
                    continue;
                }
                txn.markSnapshotDirty();
                if (!cat.removeDepend(
                        dependency.classid, dependency.objid,
                        dependency.objsubid, dependency.refclassid,
                        dependency.refobjid,
                        dependency.refobjsubid)) {
                    std::cout << "DROP TABLE dependency migration failed"
                              << std::endl;
                    return true;
                }
            }
            auto behavior = stmt->cascade
                                ? CatalogManager::DropBehavior::Cascade
                                : CatalogManager::DropBehavior::Restrict;
            catalogDropPlan = cat.planDrop(PgClassOid_Class, cls->oid, behavior);
            if (!catalogDropPlan.ok()) {
                std::cout << "ERROR: " << catalogDropPlan.error
                          << " (SQLSTATE 2BP01)" << std::endl;
                return true;
            }
            hasCatalogDropPlan = true;
        } else {
            {
                std::ostringstream diagnostic;
                diagnostic << "table \"" << tname
                          << "\" has no catalog entry; falling back to storage drop";
                dbms::emitNotice(diagnostic.str());
            }
        }
    } catch (const std::exception& e) {
        std::cerr << "WARNING: catalog drop check failed: " << e.what() << std::endl;
    }

    std::vector<PhysicalCascadeAction> physicalCascadeActions;
    if (hasCatalogDropPlan && catalogManager) {
        std::string error;
        if (!buildPhysicalCascadeActions(*catalogManager, g_engine, s.currentDB,
                                          catalogRootOid,
                                          catalogDropPlan, physicalCascadeActions, error)) {
            std::cout << "DROP TABLE dependency planning failed: " << error
                      << std::endl;
            return true;
        }
    }
    std::set<std::string> droppedSequenceStorageNames;
    for (const auto& action : physicalCascadeActions) {
        if (action.kind == PhysicalCascadeAction::Kind::Sequence) {
            droppedSequenceStorageNames.insert(action.name);
        }
    }

    // Defaults are stored in table metadata rather than as pg_attrdef catalog
    // objects, so the catalog plan cannot see their normal dependency on an
    // automatically dropped sequence. Defaults in tables that are themselves
    // being dropped need no action; every surviving reference blocks
    // RESTRICT and is cleared by CASCADE.
    std::set<std::string> droppedTableStorageNames{tname};
    for (const auto& action : physicalCascadeActions) {
        if (action.kind == PhysicalCascadeAction::Kind::Table) {
            checkPortalUse(s, action.name, "DROP TABLE");
            droppedTableStorageNames.insert(action.name);
        }
    }
    std::set<std::pair<std::string, std::string>> defaultsToClear;
    for (const auto& sequenceName : droppedSequenceStorageNames) {
        for (const auto& dependency :
             findDefaultNextvalDeps(s.currentDB, sequenceName)) {
            if (droppedTableStorageNames.count(dependency.first) != 0) {
                continue;
            }
            if (!stmt->cascade) {
                std::cout << "ERROR: cannot drop table " << logicalName
                          << " because default on " << dependency.first
                          << "." << dependency.second
                          << " depends on owned sequence " << sequenceName
                          << std::endl;
                return true;
            }
            defaultsToClear.insert(dependency);
        }
    }

    txn.markSnapshotDirty();
    for (const auto& [childTable, constraintName] : foreignKeysToDrop) {
        if (droppedTableStorageNames.count(childTable) != 0) continue;
        if (g_engine.alterTableDropConstraint(
                s.currentDB, childTable, constraintName) != DBStatus::OK ||
            g_engine.updateStorageParams(
                s.currentDB, childTable,
                {{constraintMetadataKey(constraintName, "validated"), ""},
                 {constraintMetadataKey(constraintName, "not_valid"), ""},
                 {constraintMetadataKey(constraintName, "deferrable"), ""},
                 {constraintMetadataKey(constraintName, "initially_deferred"), ""}})
                != DBStatus::OK) {
            std::cout << "DROP TABLE failed to remove foreign key \""
                      << constraintName << "\" from \"" << childTable
                      << "\"" << std::endl;
            return true;
        }
    }
    std::set<std::string> changedDefaultTables;
    for (const auto& dependency : defaultsToClear) {
        if (g_engine.alterTableDropDefault(
                s.currentDB, dependency.first,
                dependency.second) != DBStatus::OK) {
            std::cout << "DROP TABLE failed to clear default on "
                      << dependency.first << "." << dependency.second
                      << std::endl;
            return true;
        }
        changedDefaultTables.insert(dependency.first);
    }
    for (const auto& changedTable : changedDefaultTables) {
        if (!synchronizeTableAttributesInCatalog(
                s.currentDB, changedTable)) {
            std::cout << "DROP TABLE default catalog update failed for "
                      << changedTable << std::endl;
            return true;
        }
    }
    for (const auto& action : physicalCascadeActions) {
        // Table retirement checks ownership before unlinking its indexes.
        // Dropping them individually here would bypass that check.
        if (action.kind == PhysicalCascadeAction::Kind::Index &&
            droppedTableStorageNames.count(action.tableName) != 0) {
            continue;
        }
        if (!dropPhysicalCascadeAction(g_engine, s.currentDB, action)) {
            std::cout << "DROP TABLE dependency cleanup failed for "
                      << action.name << std::endl;
            return true;
        }
    }
    DBStatus res = g_engine.dropTable(s.currentDB, tname);
    if (res == DBStatus::LOCK_CONFLICT)
        return rejectDdlCommand("55P03", "could not obtain database metadata lock for " + tname);
    if (res != DBStatus::OK) {
        std::cout << "DROP TABLE failed" << std::endl;
        return true;
    }
    bool catalogChanged = false;
    if (catalogManager) {
        if (hasCatalogDropPlan) {
            std::string err;
            if (!catalogManager->applyDropPlan(catalogDropPlan, &err)) {
                std::cout << "DROP TABLE catalog cleanup failed: " << err << std::endl;
                return true;
            }
            catalogChanged = true;
        }
        for (const auto& parent : inheritanceParents) {
            if (!updateTableHierarchyFlagsInCatalog(
                    *catalogManager, s.currentDB, parent)) {
                std::cout << "DROP TABLE inheritance catalog update failed"
                          << std::endl;
                return true;
            }
            catalogChanged = true;
        }
        if (catalogChanged && !catalogManager->persistAll()) {
            std::cout << "DROP TABLE catalog persistence failed" << std::endl;
            return true;
        }
    }
    txn.recordDrop(DdlObjectKind::Table, tname);
    for (const auto& sequenceName : droppedSequenceStorageNames) {
        txn.recordDrop(DdlObjectKind::Sequence, sequenceName);
    }
    if (!txn.commit()) return true;
    for (const auto& sequenceName : droppedSequenceStorageNames) {
        s.sequenceLastValues.erase(sequenceName);
        if (sequenceName.find('.') == std::string::npos) {
            s.sequenceLastValues.erase("public." + sequenceName);
        }
    }
    if (droppingTemp) {
        s.tempTables.erase(tempLogicalName);
        s.tempTableOnCommit.erase(tempLogicalName);
        s.tempTablesCreatedInTransaction.erase(tempLogicalName);
    }
    std::cout << "DROP TABLE succeeded" << std::endl;
    return false;
}

struct DropTableTarget {
    std::string logical;
    std::string physical;
    bool initiallyPresent;
};

// A graph entry names storage. Resolve implicit descendants independently of
// search_path, including quoted catalog names and pre-upgrade public storage.
static std::string qualifiedInheritedName(Session& session, const std::string& physical) {
    for (const auto& name : session.tempTables)
        if (tempTablePrefix(session, name) == physical)
            return "pg_temp." + quoteSqlIdentifierPart(name);

    auto& catalog = g_engine.catalogService().get(session.currentDB);
    std::string result;
    const auto consider = [&](const std::string& schema, const std::string& name) {
        const auto space = catalog.getNamespaceByName(schema);
        if (!space) return;
        const auto relation = catalog.getClassByName(name, space->oid);
        if (!relation || relation->relpersistence == 't' ||
            (relation->relkind != 'r' && relation->relkind != 'p')) return;
        const auto qualified = quoteSqlIdentifierPart(schema) + "." + quoteSqlIdentifierPart(name);
        if (resolveTableName(session, qualified) != physical) return;
        if (!result.empty())
            throw DbError("XX001", "ambiguous storage name for inherited table: " + physical);
        result = qualified;
    };
    consider("public", physical);
    for (auto pos = physical.find("__"); pos != std::string::npos; pos = physical.find("__", pos + 1))
        consider(physical.substr(0, pos), physical.substr(pos + 2));
    if (!result.empty()) return result;
    // Legacy ordinary tables can predate registration in pg_class.
    if (physical.find("__") == std::string::npos && g_engine.tableExists(session.currentDB, physical))
        return "public." + quoteSqlIdentifierPart(physical);
    throw DbError("XX001", "cannot resolve inherited table storage: " + physical);
}

std::vector<std::string> additionalInheritedRelationNames(
    Session& session, const std::vector<std::string>& roots,
    const std::unordered_set<std::string>& resolved) {
    if (roots.empty()) return {};
    const auto graph = inheritance_graph::read(g_engine.dbPath(session.currentDB) / ".inherits");
    InheritanceTraversal traversal(graph);
    std::set<std::string> descendants;
    for (const auto& root : roots) traversal.includeDescendants(root, descendants);
    std::vector<std::string> result;
    result.reserve(descendants.size());
    for (const auto& name : descendants) {
        if (resolved.count(name)) continue;
        // All non-public and temporary storage names contain "__". The caller
        // binds the qualified name and checks the catalog identity under lock.
        if (name.find("__") == std::string::npos && g_engine.tableExists(session.currentDB, name))
            result.push_back("public." + quoteSqlIdentifierPart(name));
        else
            result.push_back(qualifiedInheritedName(session, name));
    }
    return result;
}

static void orderInheritedDrops(Session& session, bool cascade, std::vector<DropTableTarget>& targets,
                               std::set<std::string>& planned) {
    const auto graph = inheritance_graph::read(g_engine.dbPath(session.currentDB) / ".inherits");
    if (graph.edges.empty()) return;
    if (cascade) {
        std::set<std::string> expanded;
        InheritanceTraversal traversal(graph);
        for (const auto& target : targets)
            if (target.initiallyPresent) traversal.includeDescendants(target.physical, expanded);
        for (const auto& physical : expanded) {
            if (planned.count(physical)) continue;
            if (!g_engine.tableExists(session.currentDB, physical))
                throw DbError("XX001", "inherited table storage is missing: " + physical);
            targets.push_back({qualifiedInheritedName(session, physical), physical, true});
        }
        planned.insert(expanded.begin(), expanded.end());
    }
    // Visit children before parents even if SQL lists a parent first.
    std::map<std::string, size_t> positions;
    for (size_t i = 0; i < targets.size(); ++i) positions.emplace(targets[i].physical, i);
    std::vector<std::vector<size_t>> parents(targets.size());
    std::vector<size_t> children(targets.size());
    for (const auto& edge : graph.edges) {
        const auto parent = positions.find(edge.parent);
        const auto child = positions.find(edge.child);
        if (parent == positions.end() || child == positions.end()) continue;
        parents[child->second].push_back(parent->second);
        ++children[parent->second];
    }
    std::vector<size_t> ready;
    for (size_t i = 0; i < targets.size(); ++i)
        if (children[i] == 0) ready.push_back(i);
    for (size_t i = 0; i < ready.size(); ++i)
        for (const auto parent : parents[ready[i]])
            if (--children[parent] == 0) ready.push_back(parent);
    if (ready.size() != targets.size()) throw DbError("XX001", "cycle in stored table inheritance");
    std::vector<DropTableTarget> ordered;
    ordered.reserve(targets.size());
    for (const auto i : ready) ordered.push_back(std::move(targets[i]));
    targets = std::move(ordered);
}

bool DdlExecutor::executeDropTable(const DropStmt* stmt, Session& s) {
    if (!stmt || stmt->objectNames.empty() || (stmt->objectNames.size() == 1 && !stmt->cascade))
        return executeDropTableSingle(stmt, s);
    if (!checkAdmin(s) || !checkDB(s)) return true;

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }
    auto tempTables = s.tempTables;
    auto tempTableOnCommit = s.tempTableOnCommit;
    auto createdTempTables = s.tempTablesCreatedInTransaction;
    auto sequenceValues = s.sequenceLastValues;
    bool keepSessionChanges = false;
    const auto restoreSession = [&](Session*) {
        if (!keepSessionChanges) {
            s.tempTables = std::move(tempTables);
            s.tempTableOnCommit = std::move(tempTableOnCommit);
            s.tempTablesCreatedInTransaction = std::move(createdTempTables);
            s.sequenceLastValues = std::move(sequenceValues);
        }
    };
    std::unique_ptr<Session, decltype(restoreSession)> sessionGuard(&s, restoreSession);

    std::vector<DropTableTarget> targets;
    std::set<std::string> seen;
    for (const auto& logical : stmt->objectNames) {
        const std::string physical = resolveTableName(s, logical);
        if (seen.insert(physical).second)
            targets.push_back({logical, physical,
                g_engine.tableExists(s.currentDB, physical)});
    }
    // Resolve the whole list before checking the first open scan.
    if (!stmt->ifExists) {
        for (const auto& target : targets)
            if (!target.initiallyPresent && !g_engine.viewExists(s.currentDB, target.physical))
                return rejectDdlCommand("42P01", "table \"" + target.logical + "\" does not exist");
    }
    orderInheritedDrops(s, stmt->cascade, targets, seen);
    std::set<std::string> existing;
    for (const auto& target : targets)
        if (target.initiallyPresent) existing.insert(target.physical);
    for (const auto& physical : existing)
        if (failedToLockDropTarget(physical)) return true;
    // A later target failure must restore the whole list, including session
    // temporary-name and sequence state changed by an earlier successful drop.
    txn.markSnapshotDirty();
    for (const auto& target : targets) {
        // CASCADE can already have removed another explicitly listed table.
        if (target.initiallyPresent &&
            !g_engine.tableExists(s.currentDB, target.physical)) continue;
        DropStmt single(SqlCommand::DropTable);
        single.objectType = "TABLE";
        single.objectNames = {target.logical};
        single.ifExists = stmt->ifExists;
        single.cascade = stmt->cascade;
        if (executeDropTableSingle(&single, s, seen)) return true;
    }
    if (!txn.commit()) return true;
    keepSessionChanges = true;
    return false;
}

// ----------------------------------------------------------------------------
// CREATE INDEX
// ----------------------------------------------------------------------------

static std::optional<timestamp_truncation::IndexExpression> bindTimestampTruncationIndex(
    const std::string& source, const TableSchema& table,
    const std::string& database, const std::string& indexName) {
    const auto expression = GeneratedColumnProgram::parseDefinition(source);
    const auto* call = dynamic_cast<const FunctionCallExpr*>(expression.get());
    CatalogManager::QualifiedName name;
    if (!call || !CatalogManager::parseQualifiedName(call->funcName, name, true) ||
        name.name != "date_trunc") return {};
    const auto unsupported = [] {
        return DbError("0A000", "date_trunc index requires literal settings and a timestamp column");
    };
    if ((call->args.size() != 2 && call->args.size() != 3) || !call->namedArgs.empty() ||
        call->filter || call->distinct || call->hasOver || !call->orderBy.empty() ||
        !call->aggregateOrderKeys.empty())
        throw unsupported();
    auto* ref = dynamic_cast<ColumnRefExpr*>(call->args[1].get());
    if (!ref || ref->isWildcard) throw unsupported();
    const auto relation = CatalogService::logicalName(table.tablename);
    if ((!ref->table.empty() && ref->table != relation.name) ||
        (!ref->schema.empty() && ref->schema != (relation.schema.empty() ? "public" : relation.schema)))
        throw DbError("42P01", "missing FROM-clause entry for table \"" + ref->table + "\"");
    const auto column = std::find_if(table.cols.begin(), table.cols.end(),
        [&](const auto& field) { return field.dataName == ref->column; });
    if (column == table.cols.end()) throw DbError("42703", "column \"" + ref->column + "\" does not exist");
    if (column->generatedKind == 'v')
        throw DbError("0A000", "indexes on virtual generated columns are not supported");
    auto type = ExprHelper::canonicalResultTypeName(column->dataType);
    if (column->isArray) type += "[]";
    if (!column->domainName.empty()) type = column->domainName;
    ref->binding = QueryColumnBinding{0, 0, static_cast<size_t>(column - table.cols.begin()), type};
    ExprEvaluator resolver;
    resolver.setCurrentDB(database);
    const auto identity = resolver.scalarFunctionIdentity(call, &g_engine);
    if (resolver.scalarFunctionVolatility(call, &g_engine) != 'i' ||
        (call->args.size() == 3 && timestampCastUsesSessionSettings(type, "timestamptz")))
        throw DbError("42P17", "functions in index expression must be marked IMMUTABLE");
    if (identity.rfind("builtin", 0) != 0) throw unsupported();
    const auto text = [&](const Expr* input) {
        std::string type;
        if (const auto* cast = dynamic_cast<const CastExpr*>(input)) {
            if (!cast->typeMods.empty()) throw unsupported();
            type = cast->typeName;
            input = cast->operand.get();
        } else if (const auto* cast = dynamic_cast<const BinaryOpExpr*>(input); cast && cast->op == "::") {
            const auto* target = dynamic_cast<const LiteralExpr*>(cast->right.get());
            if (!target) throw unsupported();
            type = target->value;
            input = cast->left.get();
        }
        if (!type.empty() && ((type != "text" && type != "pg_catalog.text") ||
                             generatedTypeIsUserDefined(database, type) != false))
            throw unsupported();
        const auto* literal = dynamic_cast<const LiteralExpr*>(input);
        if (!literal || literal->arraySubquery || literal->value.size() < 2 ||
            literal->value.front() != '\'' || literal->value.back() != '\'' ||
            (!literal->typeName.empty() && literal->typeName != "text" && literal->typeName != "unknown"))
            throw unsupported();
        return resolver.eval(input, RowContext{}).value;
    };
    using namespace timestamp_truncation;
    IndexExpression result{text(call->args[0].get()), column->dataName, {}, indexName};
    if (call->args.size() == 3) result.zone = text(call->args[2].get());
    if (!result.matches(*column)) throw unsupported();
    const auto field = normalizeField(result.field);
    const auto unit = findUnit(field);
    if (!unit || *unit == Unit::Unsupported) {
        const std::string display = result.zone ? "timestamp with time zone" : "timestamp without time zone";
        throw DbError(unit ? "0A000" : "22023", "unit \"" + field +
            (unit ? "\" not supported for type " : "\" not recognized for type ") + display);
    }
    if (result.zone) zoneOffsetSeconds(&*result.zone, 0, false);
    return result;
}

bool DdlExecutor::executeCreateIndex(const CreateIndexStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!stmt->compatibilityShortcut.empty() &&
        !isExtendedCompatMode(s.compatibilityMode)) {
        const std::string canonical = stmt->compatibilityShortcut == "hash"
            ? "CREATE INDEX ... USING hash"
            : "CREATE INDEX ... USING gin (to_tsvector(col))";
        std::cout << "SQL syntax error: CREATE "
                  << (stmt->compatibilityShortcut == "hash" ? "HASH" : "FULLTEXT")
                  << " INDEX is not PostgreSQL syntax; use " << canonical
                  << " (SQLSTATE 42601)" << std::endl;
        return true;
    }
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    DdlTransaction txn(s);
    // Index creation publishes physical sidecars and catalog rows. Protect
    // the whole operation with the current-format snapshot boundary so an
    // outer ROLLBACK cannot leave one half of the index behind.
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }
    if (stmt->columns.empty()) {
        std::cout << "SQL syntax error: CREATE INDEX requires an index key" << std::endl;
        return true;
    }

    CatalogManager::QualifiedName tableName;
    if (CatalogManager::parseQualifiedName(stmt->tableName, tableName) &&
        !tableName.schema.empty() &&
        !(tableName.schema == "pg_temp" &&
          (s.tempNamespaceCreated ||
           s.tempTables.count(tableName.name) != 0 ||
           s.transientTempTables.count(tableName.name) != 0)) &&
        !g_engine.schemaExists(s.currentDB, tableName.schema)) {
        std::cout << "ERROR: schema \"" << tableName.schema
                  << "\" does not exist (SQLSTATE 3F000)" << std::endl;
        return true;
    }
    std::string tname = resolveTableName(s, stmt->tableName);
    if (!g_engine.tableExists(s.currentDB, tname)) {
        try {
            std::vector<std::string> rawSearchPath;
            std::vector<std::string> catalogSearchPath;
            std::string canonicalSearchPath;
            if (!dbms::parseSessionSearchPath(
                    s.searchPath, rawSearchPath, canonicalSearchPath)) {
                rawSearchPath = {"public"};
            }
            for (const auto& rawSchema : rawSearchPath) {
                const std::string schema =
                    dbms::expandSessionSearchPathEntry(
                        rawSchema, s.effectiveUser());
                if (g_engine.schemaExists(s.currentDB, schema)) {
                    catalogSearchPath.push_back(schema);
                }
            }
            const auto relation =
                g_engine.catalogService().get(s.currentDB).resolveRelationSnapshot(
                    stmt->tableName, catalogSearchPath);
            if (relation && relation->relkind != 'r' &&
                relation->relkind != 'p' && relation->relkind != 'm') {
                std::cout << "ERROR: cannot create index on relation \""
                          << stmt->tableName << "\" (SQLSTATE 42809)"
                          << std::endl;
                return true;
            }
        } catch (const std::exception& error) {
            std::cout << "CREATE INDEX: catalog lookup failed: "
                      << error.what() << " (SQLSTATE XX001)"
                      << std::endl;
            return true;
        }
        std::cout << "ERROR: relation \"" << stmt->tableName
                  << "\" does not exist (SQLSTATE 42P01)" << std::endl;
        return true;
    }

    const bool indexingSessionTemp =
        (tableName.schema.empty() || tableName.schema == "pg_temp") &&
        (s.tempTables.count(tableName.name) != 0 ||
         s.transientTempTables.count(tableName.name) != 0) &&
        tname == tempTablePrefix(s, tableName.name);
    txn.markSnapshotDirty();

    const std::vector<std::string> colnames = [&]() {
        std::vector<std::string> names;
        for (const auto& elem : stmt->columns) names.push_back(elem.column);
        return names;
    }();

    // PostgreSQL's unnamed index syntax (CREATE INDEX ON tbl (col)) derives
    // the index name from table and key columns. Generate the same shape and
    // append a numeric suffix when the derived name is already taken.
    auto namedIndexExists = [&](const std::string& candidate) {
        if (g_engine.getNamedIndex(s.currentDB, tname, candidate).has_value()) return true;
        if (indexingSessionTemp) {
            if (s.tempTables.count(candidate) != 0 ||
                s.transientTempTables.count(candidate) != 0) {
                return true;
            }
            std::set<std::string> tempNames(
                s.tempTables.begin(), s.tempTables.end());
            tempNames.insert(s.transientTempTables.begin(),
                             s.transientTempTables.end());
            for (const auto& logicalName : tempNames) {
                if (g_engine.getNamedIndex(
                        s.currentDB, tempTablePrefix(s, logicalName),
                        candidate)) {
                    return true;
                }
            }
            return false;
        }
        try {
            const auto tableName = CatalogService::logicalName(tname);
            const std::string schema = tableName.schema.empty() ? "public" : tableName.schema;
            auto& catalog = g_engine.catalogService().get(s.currentDB);
            const auto ns = catalog.getNamespaceByName(schema);
            return ns.has_value() && catalog.getClassByName(candidate, ns->oid).has_value();
        } catch (...) {
            std::cout << "CREATE INDEX failed: cannot inspect catalog metadata" << std::endl;
            std::string dummy;
            return true; // fail-closed on catalog errors
        }
    };
    std::string idxName = stmt->indexName;
    if (idxName.empty()) {
        std::string base = tname;
        for (const auto& cname : colnames) {
            if (!cname.empty()) base += "_" + cname;
        }
        base += "_idx";
        idxName = base;
        for (unsigned long suffix = 1; namedIndexExists(idxName); ++suffix) {
            idxName = base + std::to_string(suffix);
        }
    }
    if (namedIndexExists(idxName)) {
        if (stmt->ifNotExists) {
            {
                std::ostringstream diagnostic;
                diagnostic << "index \"" << idxName << "\" already exists, skipping";
                dbms::emitNotice(diagnostic.str());
            }
            return false;
        }
        std::cout << "ERROR: relation \"" << idxName
                  << "\" already exists (SQLSTATE 42P07)" << std::endl;
        return true;
    }

    const auto generatedIndexTarget=g_engine.getTableSchema(s.currentDB,tname);
    for(const auto& key:stmt->columns)
        if(generatedVirtualName(generatedIndexTarget,key.column) ||
           generatedVirtualReference(key.expr.get(),generatedIndexTarget))
            throw DbError("0A000","indexes on virtual generated columns are not supported");
    rejectVirtualKey(generatedIndexTarget,stmt->includeCols,"indexes");
    if(generatedVirtualReference(stmt->whereClause.get(),generatedIndexTarget))
        throw DbError("0A000","indexes on virtual generated columns are not supported");
    const auto whereCondition = stmt->predicateSql.empty() && stmt->whereClause
        ? stmt->whereClause->toString() : stmt->predicateSql;
    if (whereCondition.find_first_of("\r\n") != std::string::npos)
        throw DbError("0A000", "line breaks inside partial index predicate literals are not supported");
    std::vector<std::string> includeCols = stmt->includeCols;

    std::string indexExpression;
    std::string am = toLower(stmt->accessMethod);
    if (stmt->columns.size() == 1 && stmt->columns.front().expr) {
        const auto* stored = dynamic_cast<const LiteralExpr*>(stmt->columns.front().expr.get());
        // The parser preserves the expression's SQL text for binding.
        indexExpression = stored ? stored->value : stmt->columns.front().expr->toString();
        const auto left = indexExpression.find('(');
        const auto right = indexExpression.rfind(')');
        if (left != std::string::npos && right != std::string::npos && right > left + 1 &&
            generatedVirtualName(generatedIndexTarget, trim(indexExpression.substr(left + 1, right - left - 1))))
            throw DbError("0A000", "indexes on virtual generated columns are not supported");
        if (auto expression = bindTimestampTruncationIndex(
                indexExpression, generatedIndexTarget, s.currentDB, idxName)) {
            const auto ownerName = CatalogService::logicalName(tname);
            const auto owner = g_engine.catalogService().get(s.currentDB).resolveRelationSnapshot(
                ownerName.name, {ownerName.schema.empty() ? "public" : ownerName.schema});
            if ((!am.empty() && am != "btree") || stmt->unique || stmt->concurrently ||
                stmt->nullsNotDistinct || indexingSessionTemp ||
                generatedIndexTarget.partitionType != TableSchema::PartitionType::None ||
                (owner && owner->relispartition))
                throw DbError("0A000", "date_trunc index requires an ordinary non-unique B-tree build");
            const auto definitions = g_engine.getIndexMetadata(s.currentDB, tname);
            for (size_t suffix = 1; std::any_of(definitions.begin(), definitions.end(), [&](const auto& entry) {
                return entry.name == expression->key();
            }); ++suffix) expression->indexName = idxName + '-' + std::to_string(suffix);
            indexExpression = expression->key();
        }
    }
    DBStatus res;
    if (!stmt->options.empty() && !am.empty() && am != "brin")
        throw DbError("0A000", "storage parameters for this index access method are not implemented");
    if (!stmt->options.empty() && am.empty())
        throw DbError("0A000", "B-tree storage parameters are not implemented");
    if (stmt->unique) {
        const bool unsupportedMethod = !am.empty() && am != "btree";
        const bool unsupportedShape = stmt->concurrently || stmt->nullsNotDistinct ||
            std::any_of(
                stmt->columns.begin(), stmt->columns.end(),
                [&](const IndexElem& element) {
                    return element.column.empty() || element.expr != nullptr ||
                           !element.collation.empty() ||
                           !element.opclass.empty() ||
                           (!whereCondition.empty() && (!element.ascending || element.nullsFirst));
                });
        if (unsupportedMethod || unsupportedShape) {
            std::cout << "CREATE UNIQUE INDEX currently requires plain "
                         "B-tree columns without COLLATE, operator "
                         "classes, expressions, NULLS NOT DISTINCT, or "
                         "CONCURRENTLY, and default ordering for a partial index"
                      << std::endl;
            return true;
        }
    }
    std::string ordering;
    if (am.empty() || am == "btree") {
        for (const auto& key : stmt->columns) {
            if (!key.collation.empty() || !key.opclass.empty())
                throw DbError("0A000", "explicit index collations and operator classes are not supported");
            ordering += static_cast<char>('0' + (key.ascending ? 0 : 1) + (key.nullsFirst ? 2 : 0));
        }
        if (ordering.find_first_not_of('0') == std::string::npos) ordering.clear();
    }
    // The named tuple layout also supports exactly one key. Partial
    // uniqueness must coexist with another index on the same column.
    const bool namedBtree = colnames.size() > 1 || (stmt->unique && !whereCondition.empty());
    if (am.empty() || am == "btree") {
        if (!namedBtree) {
            res = g_engine.createIndex(s.currentDB, tname, colnames.front(), stmt->columns.front().ascending,
                                       includeCols, whereCondition, indexExpression,
                                       stmt->concurrently, stmt->unique);
        } else {
            res = g_engine.createCompositeIndex(s.currentDB, tname, colnames,
                                                idxName, includeCols,
                                                whereCondition,
                                                stmt->concurrently,
                                                stmt->unique);
        }
    } else if (am == "hash") {
        if (colnames.size() == 1) {
            res = g_engine.createHashIndex(s.currentDB, tname, colnames.front());
        } else {
            std::cout << "HASH index only supports single column" << std::endl;
            return true;
        }
    } else if (am == "fulltext") {
        if (stmt->unique || stmt->concurrently || colnames.size() != 1 ||
            colnames.front().empty() || stmt->columns.front().expr) {
            std::cout << "FULLTEXT index requires one plain non-unique column"
                      << std::endl;
            return true;
        }
        res = g_engine.createFullTextIndex(s.currentDB, tname,
                                           colnames.front());
    } else if (am == "bloom") {
        if (colnames.size() == 1) {
            res = g_engine.createBloomIndex(s.currentDB, tname, colnames.front());
        } else {
            std::cout << "BLOOM index only supports single column" << std::endl;
            return true;
        }
    } else if (am == "gin" || am == "gist" || am == "brin" || am == "spgist") {
        if (stmt->unique || colnames.size() != 1 || colnames.front().empty()) {
            std::cout << "CREATE INDEX access method requires one non-unique column" << std::endl;
            return true;
        }
        const auto& colname = colnames.front();
        if (am == "gin") res = g_engine.createGinIndex(s.currentDB, tname, colname);
        else if (am == "gist") res = g_engine.createGiSTIndex(s.currentDB, tname, colname);
        else if (am == "brin") {
            size_t pagesPerRange = 128; // PostgreSQL 18 BRIN default.
            for (const auto& option : stmt->options) {
                if (SQLParser::toLower(option.first) != "pages_per_range") {
                    if (SQLParser::toLower(option.first) == "autosummarize")
                        throw DbError("0A000", "BRIN autosummarize is not implemented");
                    throw DbError("22023", "unrecognized parameter \"" + option.first + "\"");
                }
                auto input = option.second;
                const bool quoted = input.size() >= 2 && input.front() == '\'' && input.back() == '\'';
                if (quoted)
                    input = input.substr(1, input.size()-2);
                else {
                    // PG defGetString renders an SQL integer as decimal;
                    // quoted strings retain parse_int's octal/hex syntax.
                    const size_t first = !input.empty() && (input.front() == '+' || input.front() == '-') ? 1 : 0;
                    if (first < input.size() && std::all_of(input.begin()+first, input.end(),
                            [](unsigned char c) { return c >= '0' && c <= '9'; })) {
                        size_t significant = first;
                        while (significant+1 < input.size() && input[significant] == '0') ++significant;
                        input.erase(first, significant-first);
                    }
                }
                const auto value = parseIntegerReloptionText(input);
                if (!value || *value < 1 || *value > 131072)
                    throw DbError("22023", "pages_per_range must be between 1 and 131072");
                pagesPerRange = static_cast<size_t>(*value);
            }
            res = g_engine.createBrinIndex(s.currentDB, tname, colname, pagesPerRange);
        }
        else res = g_engine.createSPGiSTIndex(s.currentDB, tname, colname);
    } else {
        std::cout << "Unsupported index access method: " << am << std::endl;
        return true;
    }

    if (stmt->unique && res == DBStatus::DUPLICATE_KEY) {
        std::cout << "ERROR: could not create unique index \"" << idxName
                  << "\" (SQLSTATE 23505)" << std::endl;
        return true;
    }
    if (stmt->unique && !whereCondition.empty() && res == DBStatus::FEATURE_NOT_SUPPORTED)
        throw DbError("0A000", "unique partial indexes require a supported integer or boolean predicate");
    if (res != DBStatus::OK) {
        std::cout << "CREATE INDEX failed" << std::endl;
        return true;
    }
    const std::string physicalMethod = namedBtree
        ? "composite" : (am.empty() ? "btree" : am);
    const std::string physicalKey = namedBtree
        ? idxName : (stmt->columns.front().expr ? indexExpression : colnames.front());
    auto discardCreatedIndex = [&]() {
        if (physicalMethod == "composite") g_engine.dropCompositeIndex(s.currentDB, tname, idxName);
        else if (physicalMethod == "hash") g_engine.dropHashIndex(s.currentDB, tname, physicalKey);
        else if (physicalMethod == "bloom") g_engine.dropBloomIndex(s.currentDB, tname, physicalKey);
        else if (physicalMethod == "gin") g_engine.dropGinIndex(s.currentDB, tname, physicalKey);
        else if (physicalMethod == "gist") g_engine.dropGiSTIndex(s.currentDB, tname, physicalKey);
        else if (physicalMethod == "brin") g_engine.dropBrinIndex(s.currentDB, tname, physicalKey);
        else if (physicalMethod == "spgist") g_engine.dropSPGiSTIndex(s.currentDB, tname, physicalKey);
        else if (physicalMethod == "fulltext") g_engine.dropFullTextIndex(s.currentDB, tname, physicalKey);
        else g_engine.dropIndex(s.currentDB, tname, physicalKey);
    };
    if (!g_engine.registerIndexName(s.currentDB, tname, idxName, physicalMethod, physicalKey, ordering)) {
        discardCreatedIndex();
        std::cout << "CREATE INDEX failed: cannot persist index metadata" << std::endl;
        return true;
    }

    // Temporary heaps have real session-namespace catalog identities too.
    // Publish the same ownership edge so DROP/rollback/namespace cleanup can
    // remove both the physical index and its catalog identity atomically.
    bool catalogRegistered = false;
    Oid catalogIndexOid = INVALID_OID;
    CatalogManager* catalogForCleanup = nullptr;
    try {
        dbms::CatalogManager& cat = g_engine.catalogService().get(s.currentDB);
        catalogForCleanup = &cat;
        auto qn = CatalogService::logicalName(tname);
        const auto ns = cat.getNamespaceByName(qn.schema.empty() ? "public" : qn.schema);
        const auto tbl = (ns ? cat.resolveRelationSnapshot(qn.name, {qn.schema.empty() ? "public" : qn.schema}) : std::nullopt);
        if (!ns || !tbl) {
            throw std::runtime_error("table has no catalog entry");
        }
        if (cat.getClassByName(idxName, ns->oid)) {
            throw std::runtime_error("index name already exists");
        }
        {
            // createClass() may grow CatalogManager's backing vector and
            // invalidate pointers returned by resolveRelation(). Copy the
            // referenced OID before mutating the catalog.
            const Oid tableOid = tbl->oid;
            PgClassRow idx;
            idx.relname = idxName;
            idx.relnamespace = ns->oid;
            idx.relkind = 'i';
            idx.relam = access_method_catalog::indexOid(physicalMethod);
            if (!idx.relam) throw std::runtime_error("index method has no catalog identity");
            idx.relpersistence = indexingSessionTemp ? 't' : tbl->relpersistence;
            idx.relnatts = static_cast<int16_t>(colnames.size());
            Oid idxOid = cat.createClass(idx);
            catalogIndexOid = idxOid;

            PgDependRow dep;
            dep.classid = PgClassOid_Class;
            dep.objid = idxOid;
            dep.objsubid = 0;
            dep.refclassid = PgClassOid_Class;
            dep.refobjid = tableOid;
            dep.refobjsubid = 0;
            dep.deptype = 'a';
            cat.addDepend(dep);
            index_catalog::registerExplicitAttributes(g_engine, s.currentDB, cat, idxOid);

            const auto currentTable = cat.getClass(tableOid);
            if (!currentTable) {
                throw std::runtime_error("indexed table catalog row disappeared");
            }
            PgClassRow updatedTable = *currentTable;
            updatedTable.relhasindex = true;
            if (!cat.updateClass(tableOid, updatedTable)) {
                throw std::runtime_error("cannot update indexed table catalog row");
            }
            if (!cat.persistAll()) {
                throw std::runtime_error("cannot persist index catalog");
            }
            catalogRegistered = true;
        }
    } catch (const std::exception& e) {
        std::cerr << "ERROR: catalog index registration failed: " << e.what() << std::endl;
    }
    if (!catalogRegistered) {
        if (catalogForCleanup && catalogIndexOid != INVALID_OID) {
            std::string error;
            if (!catalogForCleanup->dropObject(PgClassOid_Class, catalogIndexOid,
                                               CatalogManager::DropBehavior::Cascade,
                                               &error)) {
                std::cerr << "ERROR: failed to roll back catalog index: " << error << std::endl;
            }
        }
        discardCreatedIndex();
        if (!g_engine.unregisterIndexName(s.currentDB, tname, idxName)) {
            std::cerr << "ERROR: failed to remove index name mapping after catalog failure" << std::endl;
        }
        std::cout << "CREATE INDEX failed: cannot persist catalog metadata" << std::endl;
        return true;
    }

    txn.recordCreate(DdlObjectKind::Index, idxName, tname);
    if (!txn.commit()) return true;
    std::cout << "CREATE INDEX succeeded" << std::endl;
    return false;
}

bool DdlExecutor::executeReindexIndex(const std::string& spelling, Session& s) {
    if (!checkAdmin(s) || !checkDB(s)) return true;
    CatalogManager::QualifiedName requested;
    if (!CatalogManager::parseQualifiedName(spelling, requested, true) || requested.name.empty())
        throw DbError("42601", "invalid index name");

    const auto bind = [&] {
        auto name = requested;
        const auto catalog = g_engine.catalogService().acquire(s.currentDB);
        if (name.schema == "pg_temp") name.schema = sessionTempSchemaName(s);
        if (!name.schema.empty() && !catalog->getNamespaceByName(name.schema))
            throw DbError("3F000", "schema \"" + name.schema + "\" does not exist");
        const auto path = name.schema.empty() ? effectiveRelationSearchPath(&s)
                                              : std::vector<std::string>{name.schema};
        const auto relation = catalog->resolveRelationSnapshot(SQLParser::quoteIdentifier(name.name), path);
        if (!relation) throw DbError("42P01", "relation \"" + spelling + "\" does not exist");
        if (relation->relkind == 'I')
            throw DbError("0A000", "rebuilding a partitioned index is not supported");
        if (relation->relkind != 'i')
            throw DbError("42809", "\"" + spelling + "\" is not an index");
        const auto index = catalog->registeredIndex(relation->oid, {});
        if (!index) throw DbError("XX001", "index has no registered owning relation");
        if ((index->table.relkind != 'r' && index->table.relkind != 'm') ||
            index->table.relispartition || index->schema == "pg_catalog")
            throw DbError("0A000", "rebuilding this index is not supported");
        if (index->table.relpersistence == 't' && index->schema != sessionTempSchemaName(s))
            throw DbError("0A000", "cannot reindex a temporary table of another session");

        std::string physical, error;
        if (!catalogTableStorageName(*catalog, index->table, physical, error))
            throw DbError("XX001", error);
        if (index->table.relkind == 'm') physical = StorageEngine::materializedViewPrefix(physical);
        if (!g_engine.tableExists(s.currentDB, physical) && index->schema == "public" &&
            index->table.relkind == 'r') {
            const std::string legacy = "public__" + physical;
            if (!catalog->getClassByName(legacy, index->table.relnamespace) &&
                g_engine.tableExists(s.currentDB, legacy)) physical = legacy;
        }
        if (!g_engine.tableExists(s.currentDB, physical))
            throw DbError("XX001", "index owner storage is missing");

        StorageEngine::NamedIndexInfo target{relation->relname, "primary", {}, {}};
        if (!index->primary) {
            const auto named = g_engine.getNamedIndex(s.currentDB, physical, relation->relname);
            if (!named || !relation->relam ||
                access_method_catalog::indexOid(named->accessMethod) != relation->relam)
                throw DbError("XX001", "index definition does not match its catalog entry");
            target = *named;
        } else if (relation->relam != access_method_catalog::btreeOid) {
            throw DbError("XX001", "primary index access method does not match its catalog entry");
        }
        return StorageEngine::ReindexBinding{
            std::move(physical), std::move(target), index->table.oid, relation->oid};
    };
    const auto checkStatus = [&](DBStatus status) {
        if (status != DBStatus::OK)
            throw DbError(sqlstateForDBStatus(status), "could not rebuild index \"" + spelling + "\"");
    };

    if (const auto standalone = g_engine.tryStandaloneReindex(s.currentDB, bind)) {
        checkStatus(*standalone);
    } else {
        DdlTransaction txn(s);
        txn.enableSnapshotRollback();
        // In an explicit transaction or an expression rebuild, resolve the
        // target again under its own DDL fence before saving its undo image.
        if (!txn.begin(DdlTransaction::SnapshotTiming::BeforeChange))
            throw DbError("58030", "could not start index rebuild");
        const auto binding = bind();
        if (!txn.prepareSnapshot())
            throw DbError("58030", "could not prepare index rebuild rollback");
        txn.markSnapshotDirty();
        checkStatus(g_engine.reindexIndex(s.currentDB, binding.table, binding.target));
        if (!txn.commit()) return true;
    }
    std::cout << "Reindex succeeded" << std::endl;
    return false;
}

bool DdlExecutor::executeDropIndex(const DropStmt* stmt, Session& s) {
    if (!stmt) return true;
    if (!stmt->compatibilityShortcut.empty() &&
        !isExtendedCompatMode(s.compatibilityMode)) {
        std::cout << "SQL syntax error: DROP FULLTEXT INDEX is not PostgreSQL "
                     "syntax; use DROP INDEX (SQLSTATE 42601)" << std::endl;
        return true;
    }
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;
    if (stmt->objectNames.empty()) {
        std::cout << "SQL syntax error: DROP INDEX name" << std::endl;
        return true;
    }

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }

    CatalogManager& cat = g_engine.catalogService().get(s.currentDB);
    bool catalogChanged = false;
    for (const auto& rawName : stmt->objectNames) {
        CatalogManager::QualifiedName indexQn;
        if (!CatalogManager::parseQualifiedName(rawName, indexQn)) {
            std::cout << "SQL syntax error: invalid index name" << std::endl;
            return true;
        }
        std::string tempIndexOwner;
        const bool tempNamespaceActive =
            s.tempNamespaceCreated || !s.tempTables.empty() ||
            !s.transientTempTables.empty();
        if (indexQn.schema.empty() || indexQn.schema == "pg_temp") {
            std::set<std::string> tempNames(
                s.tempTables.begin(), s.tempTables.end());
            tempNames.insert(s.transientTempTables.begin(),
                             s.transientTempTables.end());
            for (const auto& logicalName : tempNames) {
                const std::string physicalName =
                    tempTablePrefix(s, logicalName);
                if (g_engine.getNamedIndex(
                        s.currentDB, physicalName, indexQn.name)) {
                    tempIndexOwner = physicalName;
                    break;
                }
            }
        }
        if (!indexQn.schema.empty() &&
            !(indexQn.schema == "pg_temp" && tempNamespaceActive) &&
            !g_engine.schemaExists(s.currentDB, indexQn.schema)) {
            if (stmt->ifExists) {
                {
                    std::ostringstream diagnostic;
                    diagnostic << "index \"" << rawName
                              << "\" does not exist, skipping";
                    dbms::emitNotice(diagnostic.str());
                }
                continue;
            }
            std::cout << "ERROR: schema \"" << indexQn.schema
                      << "\" does not exist (SQLSTATE 3F000)"
                      << std::endl;
            return true;
        }
        const std::string indexName = indexQn.name;
        std::vector<std::string> indexSearchPath;
        if (indexQn.schema.empty()) {
            std::vector<std::string> rawSearchPath;
            std::string canonicalSearchPath;
            if (!dbms::parseSessionSearchPath(
                    s.searchPath, rawSearchPath, canonicalSearchPath)) {
                rawSearchPath = {"public"};
            }
            for (const auto& rawSchema : rawSearchPath) {
                const std::string schema =
                    dbms::expandSessionSearchPathEntry(
                        rawSchema, s.effectiveUser());
                if (g_engine.schemaExists(s.currentDB, schema)) {
                    indexSearchPath.push_back(schema);
                }
            }
        } else {
            indexSearchPath.push_back(indexQn.schema);
        }
        std::optional<PgClassRow> indexRel;
        if (!tempIndexOwner.empty()) {
            const auto tempNamespace = cat.getTempNamespace(s.pid);
            if (tempNamespace)
                indexRel = cat.getClassByName(indexQn.name, tempNamespace->oid);
        } else {
            indexRel = cat.resolveRelationSnapshot(rawName, indexSearchPath);
        }
        if (indexRel && indexRel->relkind != 'i' &&
            indexRel->relkind != 'I') {
            std::cout << "ERROR: \"" << rawName
                      << "\" is not an index (SQLSTATE 42809)"
                      << std::endl;
            return true;
        }
        std::string tableName = tempIndexOwner;
        std::optional<StorageEngine::NamedIndexInfo> named;
        Oid indexOid = INVALID_OID;
        Oid tableOid = INVALID_OID;

        if (indexRel && indexRel->relkind == 'i') {
            indexOid = indexRel->oid;
            auto deps = cat.findDepends(PgClassOid_Class, indexOid);
            for (const auto& dep : deps) {
                if (dep.refclassid != PgClassOid_Class) continue;
                if (dep.deptype == 'i' && dep.refobjsubid == 0)
                    throw DbError("2BP01", "cannot drop index \"" + indexRel->relname + "\" required by a primary key");
                const auto ref = cat.getClass(dep.refobjid);
                if (ref && ref->relkind == 'r') {
                    const auto tableNamespace =
                        cat.getNamespace(ref->relnamespace);
                    if (!tableNamespace) {
                        std::cout << "DROP INDEX table namespace lookup failed"
                                  << std::endl;
                        return true;
                    }
                    tableName = !tempIndexOwner.empty()
                        ? tempIndexOwner
                        : (tableNamespace->nspname == "public"
                            ? ref->relname
                            : tableNamespace->nspname + "__" + ref->relname);
                    tableOid = ref->oid;
                    break;
                }
            }
        }

        if (!stmt->tableName.empty()) {
            const std::string requestedTable = resolveTableName(s, stmt->tableName);
            if (!tableName.empty() && tableName != requestedTable) {
                std::cout << "Index " << indexName << " is not on table " << requestedTable << std::endl;
                return true;
            }
            tableName = requestedTable;
        }

        if (tableName.empty()) {
            // Catalogs created before the name map may still be usable when
            // the caller supplies ON table; standard name-only syntax is
            // deliberately fail-closed if ownership cannot be proven.
            for (const auto& candidate : g_engine.getTableNames(s.currentDB)) {
                const auto candidateQn =
                    CatalogService::logicalName(candidate);
                const std::string candidateSchema =
                    candidateQn.schema.empty() ? "public"
                                               : candidateQn.schema;
                if (std::find(indexSearchPath.begin(),
                              indexSearchPath.end(), candidateSchema) ==
                    indexSearchPath.end()) {
                    continue;
                }
                if (g_engine.getNamedIndex(s.currentDB, candidate, indexName)) {
                    tableName = candidate;
                    break;
                }
            }
        }

        if (tableName.empty() || !g_engine.tableExists(s.currentDB, tableName)) {
            if (stmt->ifExists) {
                {
                    std::ostringstream diagnostic;
                    diagnostic << "index \"" << indexName << "\" does not exist, skipping";
                    dbms::emitNotice(diagnostic.str());
                }
                continue;
            }
            std::cout << "ERROR: index \"" << indexName
                      << "\" does not exist (SQLSTATE 42704)"
                      << std::endl;
            return true;
        }

        named = g_engine.getNamedIndex(s.currentDB, tableName, indexName);
        std::string method;
        std::string key;
        if (named) {
            method = named->accessMethod;
            key = named->key;
        } else if (!g_engine.getCompositeIndexes(s.currentDB, tableName).empty()) {
            for (const auto& composite : g_engine.getCompositeIndexes(s.currentDB, tableName)) {
                if (composite.name == indexName) { method = "composite"; key = indexName; break; }
            }
        }
        if (method.empty()) {
            // Transitional fallback for an index created by the old runtime:
            // its physical name was the indexed column rather than SQL name.
            for (const auto& col : g_engine.getIndexedColumns(s.currentDB, tableName)) {
                if (col == indexName) { method = "btree"; key = col; break; }
            }
            for (const auto& col : g_engine.getHashIndexedColumns(s.currentDB, tableName)) {
                if (col == indexName) { method = "hash"; key = col; break; }
            }
            for (const auto& col : g_engine.getGinIndexedColumns(s.currentDB, tableName)) {
                if (col == indexName) { method = "gin"; key = col; break; }
            }
            for (const auto& col : g_engine.getGiSTIndexedColumns(s.currentDB, tableName)) {
                if (col == indexName) { method = "gist"; key = col; break; }
            }
            for (const auto& col : g_engine.getBrinIndexedColumns(s.currentDB, tableName)) {
                if (col == indexName) { method = "brin"; key = col; break; }
            }
            for (const auto& col : g_engine.getSPGiSTIndexedColumns(s.currentDB, tableName)) {
                if (col == indexName) { method = "spgist"; key = col; break; }
            }
        }
        if (method.empty()) {
            if (stmt->ifExists) {
                {
                    std::ostringstream diagnostic;
                    diagnostic << "index \"" << indexName << "\" does not exist, skipping";
                    dbms::emitNotice(diagnostic.str());
                }
                continue;
            }
            std::cout << "ERROR: index \"" << indexName
                      << "\" does not exist (SQLSTATE 42704)"
                      << std::endl;
            return true;
        }

        txn.markSnapshotDirty();
        DBStatus status = g_engine.dropIndexByAccessMethod(s.currentDB, tableName,
                                                           key, method);
        if (status != DBStatus::OK) {
            std::cout << "DROP INDEX failed" << std::endl;
            return true;
        }
        if (named && !g_engine.unregisterIndexName(s.currentDB, tableName, indexName)) {
            std::cout << "DROP INDEX metadata cleanup failed" << std::endl;
            return true;
        }

        if (indexOid != INVALID_OID) {
            auto behavior = stmt->cascade ? CatalogManager::DropBehavior::Cascade
                                           : CatalogManager::DropBehavior::Restrict;
            std::string error;
            if (!cat.dropObject(PgClassOid_Class, indexOid, behavior, &error)) {
                std::cout << "ERROR: " << error << std::endl;
                return true;
            }
            catalogChanged = true;
        }
        if (tableOid == INVALID_OID) {
            const auto tableQn = CatalogService::logicalName(tableName);
            const std::string tableSchema = tableQn.schema.empty()
                ? "public" : tableQn.schema;
            const auto tableRelation = cat.resolveRelationSnapshot(
                tableQn.name, {tableSchema});
            if (tableRelation && tableRelation->relkind == 'r') {
                tableOid = tableRelation->oid;
            }
        }
        if (tableOid != INVALID_OID) {
            const bool hasRemainingIndex =
                storageTableHasIndex(s.currentDB, tableName);
            const auto tableRelation = cat.getClass(tableOid);
            if (!tableRelation) {
                std::cout << "DROP INDEX table catalog update failed"
                          << std::endl;
                return true;
            }
            PgClassRow updatedTable = *tableRelation;
            updatedTable.relhasindex = hasRemainingIndex;
            if (!cat.updateClass(tableOid, updatedTable)) {
                std::cout << "DROP INDEX table catalog update failed"
                          << std::endl;
                return true;
            }
            catalogChanged = true;
        }
        txn.recordDrop(DdlObjectKind::Index, indexName, tableName);
    }
    if (catalogChanged && !cat.persistAll()) {
        std::cout << "DROP INDEX catalog persistence failed" << std::endl;
        return true;
    }
    if (!txn.commit()) return true;
    std::cout << "DROP INDEX succeeded" << std::endl;
    return false;
}

// ----------------------------------------------------------------------------
// CREATE / DROP SEQUENCE
// ----------------------------------------------------------------------------

static std::vector<std::string> effectiveSequenceSearchPath(
    const Session& session) {
    std::vector<std::string> searchPath;
    std::string canonical;
    if (!dbms::parseSessionSearchPath(
            session.searchPath, searchPath, canonical)) {
        return {"public"};
    }
    for (auto& schema : searchPath) {
        schema = dbms::expandSessionSearchPathEntry(
            schema, session.effectiveUser());
        if (schema == "pg_temp") schema = sessionTempSchemaName(session);
    }
    if (session.tempNamespaceCreated &&
        std::find(searchPath.begin(), searchPath.end(), sessionTempSchemaName(session)) == searchPath.end()) {
        searchPath.insert(searchPath.begin(), sessionTempSchemaName(session));
    }
    return searchPath.empty() ? std::vector<std::string>{"public"}
                              : searchPath;
}

static std::string schemaNameForRelation(
    CatalogManager& catalog, const std::optional<PgClassRow>& relation) {
    if (!relation) return {};
    const auto relationNamespace =
        catalog.getNamespace(relation->relnamespace);
    return relationNamespace ? relationNamespace->nspname : std::string{};
}

static Oid resolveSequenceType(const CatalogManager& catalog, const Session& session,
                               const std::string& type) {
    // SQL keywords already name pg_catalog types. Only names that go
    // through namespace lookup need the database's declarations.
    if (declaredTypeKeyword(type))
        return resolveDeclaredTypeName(type, nullptr, &session).typeOid;
    const auto declarations = catalog.declarationSnapshot();
    return resolveDeclaredTypeName(type, declarations.get(), &session).typeOid;
}

bool DdlExecutor::executeCreateSequence(const CreateObjectStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }

    const std::string requestedName = stmt->schema.empty()
        ? stmt->objectName : stmt->schema + "." + stmt->objectName;
    CatalogManager::QualifiedName sequenceName;
    if (!CatalogManager::parseQualifiedName(
            requestedName, sequenceName)) {
        std::cout << "CREATE SEQUENCE has an invalid name" << std::endl;
        return true;
    }
    const std::string ownTempSchema = sessionTempSchemaName(s);
    const auto temporaryOption = stmt->options.find("temporary");
    const bool temporary =
        (temporaryOption != stmt->options.end() && temporaryOption->second == "true") ||
        sequenceName.schema == "pg_temp" || sequenceName.schema == ownTempSchema;
    std::string sequenceSchema = sequenceName.schema;
    if (temporary) {
        if (!sequenceSchema.empty() && sequenceSchema != "pg_temp" &&
            sequenceSchema != ownTempSchema) {
            if (!g_engine.schemaExists(s.currentDB, sequenceSchema)) {
                std::cout << "ERROR: schema \"" << sequenceSchema
                          << "\" does not exist (SQLSTATE 3F000)" << std::endl;
            } else {
                std::cout << "ERROR: cannot create temporary relation in "
                             "non-temporary schema (SQLSTATE 42P16)" << std::endl;
            }
            return true;
        }
        sequenceSchema = ownTempSchema;
        g_engine.noteTemporaryObjectAccess(s.currentDB);
    }
    if (sequenceSchema.empty()) {
        for (const auto& candidate : effectiveSequenceSearchPath(s)) {
            if (candidate == "pg_catalog" || candidate == "pg_temp" ||
                candidate.rfind("pg_temp_", 0) == 0) {
                continue;
            }
            if (g_engine.schemaExists(s.currentDB, candidate)) {
                sequenceSchema = candidate;
                break;
            }
        }
        if (sequenceSchema.empty()) {
            std::cout << "ERROR: no schema has been selected to create in "
                         "(SQLSTATE 3F000)" << std::endl;
            return true;
        }
    }
    const std::string seqname = sequenceStorageName(
        sequenceSchema, sequenceName.name);
    std::vector<std::pair<std::string,std::string>> options = stmt->sequenceOptions;
    if (!stmt->sequenceOptionsParsed) {
        for (const auto& option : stmt->options) {
            if (option.first == "temporary") continue;
            if (option.first == "cycle") options.emplace_back(option.second == "no" ? "nocycle" : "cycle", "");
            else options.push_back(option);
        }
    }
    dbms::SequenceInfo info;

    CatalogManager* sequenceCatalog = nullptr;
    Oid sequenceNamespaceOid = INVALID_OID;
    Oid ownedTableOid = INVALID_OID;
    int32_t ownedColumnNumber = 0;
    try {
        CatalogManager& catalog =
            g_engine.catalogService().get(s.currentDB);
        sequenceCatalog = &catalog;
        if (temporary && !catalog.getTempNamespace(s.pid)) {
            txn.markSnapshotDirty();
            catalog.createTempNamespace(s.pid);
        }
        const auto sequenceNamespace =
            catalog.getNamespaceByName(sequenceSchema);
        if (!sequenceNamespace) {
            std::cout << "ERROR: schema \"" << sequenceSchema
                      << "\" does not exist (SQLSTATE 3F000)"
                      << std::endl;
            return true;
        }
        sequenceNamespaceOid = sequenceNamespace->oid;
        // This flag also covers sequence-only sessions, so DISCARD and the
        // backend guard remove real catalog/file state on session cleanup.
        if (temporary) s.tempNamespaceCreated = true;
        const auto existing = catalog.getClassByName(
            sequenceName.name, sequenceNamespaceOid);
        if (existing) {
            if (stmt->ifNotExists &&
                (existing->relkind != 'S' ||
                 g_engine.sequenceExists(s.currentDB, seqname))) {
                dbms::emitStatementNotice({"NOTICE", "42P07",
                    "relation \"" + sequenceName.name + "\" already exists, skipping"});
                return false;
            }
            std::cout << "ERROR: relation \"" << requestedName
                      << "\" already exists (SQLSTATE 42P07)" << std::endl;
            return true;
        }
        if (g_engine.sequenceExists(s.currentDB, seqname)) {
            std::cout << "CREATE SEQUENCE failed: physical sequence already exists"
                      << std::endl;
            return true;
        }
        auto parameters = sequence_parameters::resolve(options,nullptr,[&](const std::string& type) {
            return resolveSequenceType(catalog, s, type);
        });
        info = std::move(parameters.effective);
        if (parameters.owner) {
            info.ownedBySpecified = true;
            if (toLower(*parameters.owner) != "none" &&
                !parseSequenceOwnedByReference(*parameters.owner,info.ownedByTable,info.ownedByColumn))
                throw DbError("42601","OWNED BY requires table.column or NONE");
        }
        if (!info.ownedByTable.empty()) {
            CatalogManager::QualifiedName ownerName;
            if (!CatalogManager::parseQualifiedName(
                    info.ownedByTable, ownerName) ||
                ownerName.name.empty()) {
                std::cout << "CREATE SEQUENCE OWNED BY target is invalid"
                          << std::endl;
                return true;
            }
            const std::string ownerSchema = ownerName.schema.empty()
                ? sequenceSchema : ownerName.schema;
            if (ownerSchema != sequenceSchema) {
                std::cout << "ERROR: sequence and owned table must be in the same schema"
                          << std::endl;
                return true;
            }
            const auto table = catalog.getClassByName(
                ownerName.name, sequenceNamespaceOid);
            const auto column = table && table->relkind == 'r'
                ? catalog.getAttribute(table->oid, info.ownedByColumn)
                : std::nullopt;
            if (!table || table->relkind != 'r' || !column) {
                std::cout << "CREATE SEQUENCE OWNED BY target does not exist"
                          << std::endl;
                return true;
            }
            ownedTableOid = table->oid;
            ownedColumnNumber = column->attnum;
            info.ownedByTable = storedOwnedTableReference(
                sequenceSchema, ownerName.name);
        }
    } catch (const DbError& error) {
        std::cout << "ERROR: " << error.message() << " (SQLSTATE " << error.sqlState() << ")" << std::endl;
        return true;
    } catch (const std::exception& error) {
        std::cout << "CREATE SEQUENCE catalog preflight failed: "
                  << error.what() << std::endl;
        return true;
    }

    txn.markSnapshotDirty();
    DBStatus res = g_engine.createSequence(s.currentDB, seqname, info);
    if (res != DBStatus::OK) {
        std::cout << "CREATE SEQUENCE failed" << std::endl;
        return true;
    }
    txn.recordCreate(DdlObjectKind::Sequence, seqname);

    try {
        PgClassRow sequence;
        sequence.relname = sequenceName.name;
        sequence.relnamespace = sequenceNamespaceOid;
        sequence.relkind = 'S';
        sequence.relpersistence = sequenceSchema == sessionTempSchemaName(s) ? 't' : 'p';
        sequence.relnatts = 0;
        const Oid sequenceOid = sequenceCatalog->createClass(sequence);

        if (ownedTableOid != INVALID_OID) {
            PgDependRow dependency;
            dependency.classid = PgClassOid_Class;
            dependency.objid = sequenceOid;
            dependency.objsubid = 0;
            dependency.refclassid = PgClassOid_Class;
            dependency.refobjid = ownedTableOid;
            dependency.refobjsubid = ownedColumnNumber;
            dependency.deptype = 'a';
            sequenceCatalog->addDepend(dependency);
        }
        if (!sequenceCatalog->persistAll()) {
            throw std::runtime_error("cannot persist sequence catalog");
        }
    } catch (const std::exception& error) {
        std::cout << "CREATE SEQUENCE catalog registration failed: "
                  << error.what() << std::endl;
        return true;
    }

    if (!txn.commit()) return true;
    std::cout << "CREATE SEQUENCE succeeded" << std::endl;
    return false;
}

bool DdlExecutor::executeAlterSequence(const AlterObjectStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }

    if (stmt->only) {
        std::cout << "SQL syntax error: ONLY is not valid for ALTER SEQUENCE"
                  << std::endl;
        return true;
    }

    const std::string requestedName = stmt->schema.empty()
        ? stmt->objectName : stmt->schema + "." + stmt->objectName;
    CatalogManager::QualifiedName sequenceName;
    if (!CatalogManager::parseQualifiedName(requestedName, sequenceName) ||
        sequenceName.name.empty()) {
        std::cout << "ALTER SEQUENCE has an invalid name" << std::endl;
        return true;
    }
    std::string sequenceSchema = sequenceName.schema;
    if (sequenceSchema.empty()) {
        CatalogManager& catalog =
            g_engine.catalogService().get(s.currentDB);
        sequenceSchema = schemaNameForRelation(
            catalog, catalog.resolveRelationSnapshot(
                         sequenceName.name,
                         effectiveSequenceSearchPath(s)));
        if (sequenceSchema.empty()) sequenceSchema = "public";
    }
    const std::string seqname = sequenceStorageName(
        sequenceSchema, sequenceName.name);
    dbms::SequenceInfo info;

    // Whitespace within a quoted option identifier is part of its name.
    // Reuse SQL token boundaries instead of splitting the utility text.
    const std::vector<std::string> tokens = SQLParser::tokenize(stmt->subCommand);

    if (tokens.empty()) {
        std::cout << "SQL syntax error: ALTER SEQUENCE requires an action"
                  << std::endl;
        return true;
    }

    const bool renameRequested = toLower(tokens[0]) == "rename";
    std::string newName;
    if (renameRequested) {
        if (tokens.size() != 3 || toLower(tokens[1]) != "to" || tokens[2].empty()) {
            std::cout << "SQL syntax error: ALTER SEQUENCE name RENAME TO new_name" << std::endl;
            return true;
        }
        CatalogManager::QualifiedName newSequenceName;
        if (!CatalogManager::parseQualifiedName(tokens[2], newSequenceName) ||
            newSequenceName.name.empty() || !newSequenceName.schema.empty()) {
            std::cout << "SQL syntax error: ALTER SEQUENCE RENAME target must be unqualified"
                      << std::endl;
            return true;
        }
        newName = newSequenceName.name;
    }

    std::vector<std::pair<std::string,std::string>> options = stmt->sequenceOptions;
    if (!renameRequested && !stmt->sequenceOptionsParsed) {
        size_t position = 0;
        if (!SQLParser::parseSequenceParameterList(tokens,position,options)) {
            std::cout << "ERROR: invalid ALTER SEQUENCE options (SQLSTATE 42601)" << std::endl;
            return true;
        }
    }

    CatalogManager* sequenceCatalog = nullptr;
    Oid sequenceOid = INVALID_OID;
    Oid sequenceNamespaceOid = INVALID_OID;
    Oid ownedTableOid = INVALID_OID;
    int32_t ownedColumnNumber = 0;
    try {
        CatalogManager& catalog =
            g_engine.catalogService().get(s.currentDB);
        sequenceCatalog = &catalog;
        const bool physicalExists =
            g_engine.sequenceExists(s.currentDB, seqname);
        const auto sequenceNamespace =
            catalog.getNamespaceByName(sequenceSchema);
        const auto sequence = sequenceNamespace
            ? catalog.getClassByName(
                  sequenceName.name, sequenceNamespace->oid)
            : std::nullopt;
        if (!sequence) {
            if (physicalExists) {
                std::cout << "ALTER SEQUENCE failed: sequence catalog entry is missing"
                          << std::endl;
                return true;
            }
            if (stmt->ifExists) {
                {
                    std::ostringstream diagnostic;
                    diagnostic << "sequence \"" << requestedName
                              << "\" does not exist, skipping";
                    dbms::emitNotice(diagnostic.str());
                }
                return !txn.commit();
            }
            std::cout << "ERROR: sequence \"" << requestedName
                      << "\" does not exist" << std::endl;
            return true;
        }
        if (sequence->relkind != 'S') {
            std::cout << "ERROR: relation \"" << requestedName
                      << "\" is not a sequence" << std::endl;
            return true;
        }
        if (!physicalExists) {
            std::cout << "ALTER SEQUENCE failed: physical sequence is missing"
                      << std::endl;
            return true;
        }
        sequenceOid = sequence->oid;
        sequenceNamespaceOid = sequence->relnamespace;

        if (renameRequested) {
            const auto collision =
                catalog.getClassByName(newName, sequenceNamespaceOid);
            const std::string newStorageName = sequenceStorageName(
                sequenceSchema, newName);
            if (collision ||
                g_engine.sequenceExists(s.currentDB, newStorageName)) {
                std::cout << "ERROR: relation \"" << newName
                          << "\" already exists" << std::endl;
                return true;
            }
        }

        if (!renameRequested) {
            SequenceInfo previous;
            if (g_engine.getSequenceInfo(s.currentDB,seqname,previous) != DBStatus::OK)
                throw DbError("XX001","sequence declaration cannot be read");
            auto parameters = sequence_parameters::resolve(options,&previous,[&](const std::string& type) {
                return resolveSequenceType(catalog, s, type);
            });
            info = std::move(parameters.request);
            if (parameters.owner) {
                info.ownedBySpecified = true;
                if (toLower(*parameters.owner) != "none" &&
                    !parseSequenceOwnedByReference(*parameters.owner,info.ownedByTable,info.ownedByColumn))
                    throw DbError("42601","OWNED BY requires table.column or NONE");
            }
        }

        if (info.ownedBySpecified && !info.ownedByTable.empty()) {
            CatalogManager::QualifiedName ownerName;
            if (!CatalogManager::parseQualifiedName(
                    info.ownedByTable, ownerName) ||
                ownerName.name.empty()) {
                std::cout << "ALTER SEQUENCE OWNED BY target is invalid"
                          << std::endl;
                return true;
            }
            const std::string ownerSchema = ownerName.schema.empty()
                ? sequenceSchema : ownerName.schema;
            if (ownerSchema != sequenceSchema) {
                std::cout << "ERROR: sequence and owned table must be in the same schema"
                          << std::endl;
                return true;
            }
            const auto table = catalog.getClassByName(
                ownerName.name, sequenceNamespaceOid);
            const auto column = table && table->relkind == 'r'
                ? catalog.getAttribute(table->oid, info.ownedByColumn)
                : std::nullopt;
            if (!table || table->relkind != 'r' || !column) {
                std::cout << "ALTER SEQUENCE OWNED BY target does not exist"
                          << std::endl;
                return true;
            }
            ownedTableOid = table->oid;
            ownedColumnNumber = column->attnum;
            info.ownedByTable = storedOwnedTableReference(
                sequenceSchema, ownerName.name);
        }
    } catch (const DbError& error) {
        std::cout << "ERROR: " << error.message() << " (SQLSTATE " << error.sqlState() << ")" << std::endl;
        return true;
    } catch (const std::exception& error) {
        std::cout << "ALTER SEQUENCE catalog preflight failed: "
                  << error.what() << std::endl;
        return true;
    }

    if (renameRequested) {
        const std::string newStorageName = sequenceStorageName(
            sequenceSchema, newName);
        const std::string newReferenceName =
            newStorageName.rfind("seqv2..", 0) == 0
                ? quoteSqlIdentifierPart(sequenceSchema) + "." +
                      quoteSqlIdentifierPart(newName)
                : newStorageName;
        const auto dependencies =
            findDefaultNextvalDeps(s.currentDB, seqname);
        txn.markSnapshotDirty();
        if (g_engine.renameSequence(
                s.currentDB, seqname, newStorageName) != DBStatus::OK) {
            std::cout << "ALTER SEQUENCE RENAME failed" << std::endl;
            return true;
        }
        if (!sequenceCatalog->renameClass(sequenceOid, newName)) {
            std::cout << "ALTER SEQUENCE RENAME catalog update failed"
                      << std::endl;
            return true;
        }
        for (const auto& [tableName, columnName] : dependencies) {
            const auto table =
                g_engine.getTableSchema(s.currentDB, tableName);
            size_t columnIndex = table.len();
            for (size_t i = 0; i < table.len(); ++i) {
                if (table.cols[i].dataName == columnName) {
                    columnIndex = i;
                    break;
                }
            }
            if (columnIndex >= table.len()) {
                std::cout << "ALTER SEQUENCE RENAME dependency update failed"
                          << std::endl;
                return true;
            }
            const std::string updatedDefault =
                renameNextvalSequenceReference(
                    table.cols[columnIndex].defaultValue,
                    seqname, newReferenceName);
            if (g_engine.alterTableSetDefault(
                    s.currentDB, tableName, columnName,
                    updatedDefault) != DBStatus::OK) {
                std::cout << "ALTER SEQUENCE RENAME dependency update failed"
                          << std::endl;
                return true;
            }
        }
        if (!sequenceCatalog->persistAll()) {
            std::cout << "ALTER SEQUENCE RENAME catalog persistence failed"
                      << std::endl;
            return true;
        }
        txn.recordUpdate(DdlObjectKind::Sequence, seqname, newStorageName);
        if (!txn.commit()) return true;

        auto moveSessionValue = [&](const std::string& oldKey,
                                    const std::string& newKey) {
            auto it = s.sequenceLastValues.find(oldKey);
            if (it == s.sequenceLastValues.end()) return;
            const int64_t value = it->second;
            s.sequenceLastValues.erase(it);
            s.sequenceLastValues[newKey] = value;
        };
        moveSessionValue(seqname, newStorageName);
        if (sequenceSchema == "public") {
            moveSessionValue("public." + sequenceName.name,
                             "public." + newName);
        }
        std::cout << "ALTER SEQUENCE succeeded" << std::endl;
        return false;
    }

    if (info.ownedBySpecified) {
        for (const auto& edge : sequenceCatalog->findDepends(PgClassOid_Class, sequenceOid, 0)) {
            if (edge.deptype == 'i') {
                // PostgreSQL clears the local cache before checking OWNED BY.
                s.sequenceReservations->erase(sequenceOid);
                std::cout << "ERROR: cannot change ownership of identity sequence "
                             "(SQLSTATE 0A000)" << std::endl;
                return true;
            }
        }
    }
    txn.markSnapshotDirty();
    const DBStatus alterStatus = g_engine.alterSequence(s.currentDB, seqname, info);
    if (alterStatus != DBStatus::OK) {
        std::cout << "ALTER SEQUENCE failed (SQLSTATE "
                  << sqlstateForDBStatus(alterStatus) << ")" << std::endl;
        return true;
    }

    // ALTER discards the issuing session's unused reservation even when
    // OWNED BY leaves the storage generation unchanged. Preserve currval.
    s.sequenceReservations->erase(sequenceOid);
    if (info.ownedBySpecified) {
        try {
            const auto oldDependencies = sequenceCatalog->findDepends(
                PgClassOid_Class, sequenceOid, 0);
            for (const auto& dependency : oldDependencies) {
                if (dependency.deptype == 'a' &&
                    !sequenceCatalog->removeDepend(
                        dependency.classid, dependency.objid,
                        dependency.objsubid, dependency.refclassid,
                        dependency.refobjid, dependency.refobjsubid)) {
                    throw std::runtime_error(
                        "cannot remove previous sequence ownership");
                }
            }
            if (ownedTableOid != INVALID_OID) {
                PgDependRow dependency;
                dependency.classid = PgClassOid_Class;
                dependency.objid = sequenceOid;
                dependency.objsubid = 0;
                dependency.refclassid = PgClassOid_Class;
                dependency.refobjid = ownedTableOid;
                dependency.refobjsubid = ownedColumnNumber;
                dependency.deptype = 'a';
                sequenceCatalog->addDepend(dependency);
            }
            if (!sequenceCatalog->persistAll()) {
                throw std::runtime_error(
                    "cannot persist sequence ownership catalog");
            }
        } catch (const std::exception& error) {
            std::cout << "ALTER SEQUENCE catalog update failed: "
                      << error.what() << std::endl;
            return true;
        }
    }

    txn.recordUpdate(DdlObjectKind::Sequence, seqname);
    if (!txn.commit()) return true;
    std::cout << "ALTER SEQUENCE succeeded" << std::endl;
    return false;
}

bool DdlExecutor::executeDropSequence(const DropStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }

    if (stmt->objectNames.empty()) {
        std::cout << "SQL syntax error: DROP SEQUENCE name" << std::endl;
        return true;
    }

    struct SequenceDropTarget {
        std::string requestedName;
        std::string schema;
        std::string relationName;
        std::string storageName;
        Oid oid = INVALID_OID;
        std::vector<std::pair<std::string, std::string>> defaultDependencies;
        CatalogManager::DropPlan catalogPlan;
    };

    CatalogManager* catalog = nullptr;
    std::vector<SequenceDropTarget> targets;
    std::set<std::string> targetStorageNames;
    try {
        catalog = &g_engine.catalogService().get(s.currentDB);
        for (const auto& requestedName : stmt->objectNames) {
            CatalogManager::QualifiedName qualifiedName;
            if (!CatalogManager::parseQualifiedName(
                    requestedName, qualifiedName) ||
                qualifiedName.name.empty()) {
                std::cout << "DROP SEQUENCE has an invalid name: "
                          << requestedName << std::endl;
                return true;
            }
            std::string schema = qualifiedName.schema;
            if (schema == "pg_temp") schema = sessionTempSchemaName(s);
            const bool ownTemporarySchema =
                schema == sessionTempSchemaName(s) && catalog->getTempNamespace(s.pid);
            if (!schema.empty() && !ownTemporarySchema &&
                !g_engine.schemaExists(s.currentDB, schema)) {
                if (stmt->ifExists) {
                    {
                        std::ostringstream diagnostic;
                        diagnostic << "sequence \"" << requestedName
                                  << "\" does not exist, skipping";
                        dbms::emitNotice(diagnostic.str());
                    }
                    continue;
                }
                std::cout << "ERROR: schema \"" << qualifiedName.schema
                          << "\" does not exist (SQLSTATE 3F000)"
                          << std::endl;
                return true;
            }
            std::optional<PgClassRow> resolvedRelation;
            if (schema.empty()) {
                resolvedRelation = catalog->resolveRelationSnapshot(
                    qualifiedName.name, effectiveSequenceSearchPath(s));
                schema = schemaNameForRelation(*catalog, resolvedRelation);
                if (schema.empty()) schema = "public";
            }
            const std::string storageName = sequenceStorageName(
                schema, qualifiedName.name);
            if (!targetStorageNames.insert(storageName).second) continue;

            const bool physicalExists =
                g_engine.sequenceExists(s.currentDB, storageName);
            const auto sequenceNamespace =
                catalog->getNamespaceByName(schema);
            const auto sequence = resolvedRelation
                ? resolvedRelation
                : (sequenceNamespace
                       ? catalog->getClassByName(
                             qualifiedName.name, sequenceNamespace->oid)
                       : std::nullopt);
            if (!sequence) {
                if (physicalExists) {
                    std::cout << "DROP SEQUENCE failed: sequence catalog entry is missing for \""
                              << requestedName << "\"" << std::endl;
                    return true;
                }
                if (stmt->ifExists) {
                    {
                        std::ostringstream diagnostic;
                        diagnostic << "sequence \"" << requestedName
                                  << "\" does not exist, skipping";
                        dbms::emitNotice(diagnostic.str());
                    }
                    continue;
                }
                std::cout << "ERROR: sequence \"" << requestedName
                          << "\" does not exist (SQLSTATE 42P01)"
                          << std::endl;
                return true;
            }
            if (sequence->relkind != 'S') {
                std::cout << "ERROR: relation \"" << requestedName
                          << "\" is not a sequence (SQLSTATE 42809)"
                          << std::endl;
                return true;
            }
            for (const auto& dependency : catalog->findDepends(PgClassOid_Class, sequence->oid, 0)) {
                if (dependency.deptype == 'i')
                    throw DbError("2BP01", "cannot drop identity sequence because its table column requires it");
            }
            if (!physicalExists) {
                std::cout << "DROP SEQUENCE failed: physical sequence is missing for \""
                          << requestedName << "\"" << std::endl;
                return true;
            }

            SequenceDropTarget target;
            target.requestedName = requestedName;
            target.schema = schema;
            target.relationName = qualifiedName.name;
            target.storageName = storageName;
            target.oid = sequence->oid;
            target.defaultDependencies =
                findDefaultNextvalDeps(s.currentDB, storageName);
            if (!stmt->cascade && !target.defaultDependencies.empty()) {
                std::cout << "ERROR: cannot drop sequence " << requestedName
                          << " because other objects depend on it (SQLSTATE 2BP01)"
                          << std::endl;
                return true;
            }
            target.catalogPlan = catalog->planDrop(
                PgClassOid_Class, target.oid,
                stmt->cascade ? CatalogManager::DropBehavior::Cascade
                              : CatalogManager::DropBehavior::Restrict);
            if (!target.catalogPlan.ok()) {
                std::cout << "ERROR: " << target.catalogPlan.error
                          << " (SQLSTATE 2BP01)" << std::endl;
                return true;
            }
            targets.push_back(std::move(target));
        }
    } catch (const std::exception& error) {
        std::cout << "DROP SEQUENCE catalog preflight failed: "
                  << error.what() << std::endl;
        return true;
    }

    if (targets.empty()) {
        if (!txn.commit()) return true;
        std::cout << "DROP SEQUENCE succeeded" << std::endl;
        return false;
    }

    CatalogManager::DropPlan combinedCatalogPlan;
    std::set<std::pair<Oid, Oid>> plannedCatalogObjects;
    std::vector<PhysicalCascadeAction> physicalCascadeActions;
    for (const auto& target : targets) {
        for (const auto& object : target.catalogPlan.objectsToDrop) {
            if (plannedCatalogObjects.insert(object).second) {
                combinedCatalogPlan.objectsToDrop.push_back(object);
            }
        }
        if (!stmt->cascade) continue;
        std::vector<PhysicalCascadeAction> targetActions;
        std::string error;
        if (!buildPhysicalCascadeActions(
                *catalog, g_engine, s.currentDB, target.oid,
                target.catalogPlan, targetActions, error)) {
            std::cout << "DROP SEQUENCE CASCADE planning failed: "
                      << error << std::endl;
            return true;
        }
        for (auto& action : targetActions) {
            if (action.kind == PhysicalCascadeAction::Kind::Sequence &&
                targetStorageNames.count(action.name) != 0) {
                continue;
            }
            const auto duplicate = std::find_if(
                physicalCascadeActions.begin(),
                physicalCascadeActions.end(),
                [&](const PhysicalCascadeAction& existing) {
                    return existing.kind == action.kind &&
                           existing.name == action.name &&
                           existing.tableName == action.tableName &&
                           existing.accessMethod == action.accessMethod &&
                           existing.key == action.key;
                });
            if (duplicate == physicalCascadeActions.end()) {
                physicalCascadeActions.push_back(std::move(action));
            }
        }
    }

    txn.markSnapshotDirty();
    std::set<std::pair<std::string, std::string>> clearedDefaults;
    for (const auto& target : targets) {
        for (const auto& dependency : target.defaultDependencies) {
            if (!clearedDefaults.insert(dependency).second) continue;
            if (g_engine.alterTableDropDefault(
                    s.currentDB, dependency.first,
                    dependency.second) != DBStatus::OK) {
                std::cout << "ERROR: failed to clear default on "
                          << dependency.first << "." << dependency.second
                          << std::endl;
                return true;
            }
        }
    }
    for (const auto& action : physicalCascadeActions) {
        if (!dropPhysicalCascadeAction(
                g_engine, s.currentDB, action)) {
            std::cout << "DROP SEQUENCE CASCADE physical cleanup failed for "
                      << action.name << std::endl;
            return true;
        }
    }
    for (const auto& target : targets) {
        if (g_engine.dropSequence(
                s.currentDB, target.storageName) != DBStatus::OK) {
            std::cout << "DROP SEQUENCE failed for "
                      << target.requestedName << std::endl;
            return true;
        }
        txn.recordDrop(DdlObjectKind::Sequence, target.storageName);
    }

    std::string catalogError;
    if (!catalog->applyDropPlan(combinedCatalogPlan, &catalogError)) {
        std::cout << "DROP SEQUENCE catalog cleanup failed: "
                  << catalogError << std::endl;
        return true;
    }
    if (!catalog->persistAll()) {
        std::cout << "DROP SEQUENCE catalog persistence failed"
                  << std::endl;
        return true;
    }
    if (!txn.commit()) return true;

    for (const auto& target : targets) {
        s.sequenceLastValues.erase(target.storageName);
        if (target.schema == "public") {
            s.sequenceLastValues.erase("public." + target.relationName);
        }
    }
    std::cout << "DROP SEQUENCE succeeded" << std::endl;
    return false;
}

// ----------------------------------------------------------------------------
// CREATE / DROP DOMAIN
// ----------------------------------------------------------------------------

bool DdlExecutor::executeCreateDomain(const CreateObjectStmt* stmt, Session& s) try {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    StorageEngine::DomainInfo info;
    CatalogManager::QualifiedName declared;
    const auto rawName = stmt->schema.empty() ? stmt->objectName : stmt->schema + "." + stmt->objectName;
    if (!CatalogManager::parseQualifiedName(rawName, declared, true))
        throw DbError("42601", "invalid domain name");
    const auto namespaceFacts=declarationNamespaceFacts(s.currentDB);
    if (declared.schema.empty()) {
        std::vector<std::string> path;
        std::string canonical;
        if (!parseSessionSearchPath(s.searchPath, path, canonical))
            throw DbError("22023","invalid search_path");
        for (const auto& entry : path) {
            const auto schema = expandSessionSearchPathEntry(entry, s.effectiveUser());
            if (schema != "pg_catalog" && schema != "pg_temp" && namespaceFacts.count(schema)) {
                declared.schema = schema;
                break;
            }
        }
        if (declared.schema.empty()) throw DbError("3F000", "no schema has been selected to create in");
    }
    if (!namespaceFacts.count(declared.schema))
        throw DbError("3F000", "schema does not exist: " + declared.schema);
    info.name = domainQuotedIdentifier(declared.schema) + "." + domainQuotedIdentifier(declared.name);
    auto it = stmt->options.find("base_type");
    if (it != stmt->options.end()) info.baseType = it->second;
    it = stmt->options.find("default");
    info.hasDefault = it != stmt->options.end();
    if (info.hasDefault) info.defaultValue = it->second;
    info.notNull = stmt->options.count("not_null") != 0;
    it = stmt->options.find("check");
    if (it != stmt->options.end()) info.checkExpr = it->second;
    it = stmt->options.find("constraint_name");
    if (it != stmt->options.end()) info.constraintName = it->second;
    ColumnDef baseDefinition = SQLParser::parseTypeSpecification(info.baseType);
    // Bind the immediate parent's real identity now, not against a future
    // search_path. Quoted type spellings remain distinct throughout ancestry.
    const auto parent = g_engine.resolveDomainAncestry(s.currentDB, baseDefinition.typeName);
    if (!parent.name.empty()) {
        if (parent.domains.size() >= 64)
            throw DbError("54001", "domain ancestry exceeds the supported depth of 64");
        if (baseDefinition.isArray || !baseDefinition.typeMods.empty())
            throw DbError("42601", "domain parent cannot have modifiers or array suffix");
        info.baseType = parent.name;
    }
    baseDefinition.name = "value";
    if (isTriggerPseudoType(baseDefinition, s.currentDB))
        throw DbError("42804", "\"trigger\" is not a valid base type for a domain");
    Column physical;
    std::string error;
    if (!columnDefToColumn(baseDefinition, s.currentDB, physical, error, s.compatibilityMode))
        throw DbError("42704", error);
    if (!info.checkExpr.empty())
        (void)bindDomainCheck(s.currentDB, info.checkExpr,
            physical.isArray ? (parent.name.empty() ? info.baseType : parent.baseType)
                             : physical.dataType, "value");

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }
    auto& catalog = g_engine.catalogService().get(s.currentDB);
    const auto ns = catalog.getNamespaceByName(declared.schema);
    if (!ns) throw DbError("3F000", "domain schema has no catalog identity");
    const Oid namespaceOid = ns->oid;
    if (const auto existing = catalog.getTypeByName(declared.name, namespaceOid)) {
        // createType moves an automatically generated array name out of
        // the way. Never displace a user declaration with a similar name.
        const auto owner = existing->typelem ? catalog.getType(existing->typelem) : std::nullopt;
        if (!owner || owner->typtype != 'd' || owner->typarray != existing->oid ||
            existing->typtype != 'b' || existing->typcategory != 'A' || physical.isArray)
            throw DbError("42710", "type already exists: " + info.name);
    }
    txn.markSnapshotDirty();
    Oid baseOid = INVALID_OID;
    if (!parent.name.empty()) {
        CatalogManager::QualifiedName parentName;
        CatalogManager::parseQualifiedName(parent.name, parentName);
        const auto parentNs = catalog.getNamespaceByName(parentName.schema.empty() ? "public" : parentName.schema);
        const auto parentType = parentNs ? catalog.getTypeByName(parentName.name, parentNs->oid) : std::nullopt;
        if (!parentType || parentType->typtype != 'd')
            throw DbError("XX001", "parent domain has no catalog identity");
        baseOid = parentType->oid;
    } else {
        baseOid = ensureTypeInCatalog(catalog, namespaceOid, physical);
        if (physical.isArray) {
            // The heap codec names an element. Follow the actual builtin
            // pair to the domain's whole-array base, never create a pair.
            const auto element = catalog.getType(baseOid);
            const auto array = element ? catalog.getType(element->typarray) : std::nullopt;
            const auto& builtins = CatalogManager::builtinTypeRows();
            const auto genuine = [&](const PgTypeRow& row) {
                return row.typnamespace == 11 && std::any_of(builtins.begin(), builtins.end(),
                    [&](const auto& builtin) { return builtin.oid == row.oid &&
                        builtin.typname == row.typname && builtin.typtype == row.typtype; });
            };
            if (!element || !array || !genuine(*element) || !genuine(*array) ||
                array->typelem != element->oid || array->typcategory != 'A' ||
                array->typlen != -1 || array->typbyval)
                throw DbError("0A000", "domain base requires an implemented builtin array declaration");
            baseOid = array->oid;
            // Anchor new array domain metadata to the identity selected now.
            // Later search_path changes must not turn its element into a
            // same-named user domain. Preserve the declared modifiers/dims.
            info.baseType = domainQuotedIdentifier("pg_catalog") + "." +
                domainQuotedIdentifier(element->typname);
            if (element->oid == 1186)
                info.baseType = interval_type_detail::render(info.baseType, baseDefinition.typeMods);
            else if (!baseDefinition.typeMods.empty()) {
                info.baseType += '(';
                for (size_t i = 0; i < baseDefinition.typeMods.size(); ++i)
                    info.baseType += (i ? "," : "") + baseDefinition.typeMods[i];
                info.baseType += ')';
            }
            const int32_t dimensions = baseDefinition.arrayDimensions > 0
                ? baseDefinition.arrayDimensions : 1;
            for (int32_t dimension = 0; dimension < dimensions; ++dimension)
                info.baseType += "[]";
        }
    }
    const auto base = catalog.getType(baseOid);
    if (!base) throw DbError("XX001", "domain base has no catalog identity");
    if (physical.isArray && info.hasDefault)
        validateArrayDomainDefaultLiteral(s.currentDB,
            parent.name.empty() ? info.baseType : parent.baseType, info.defaultValue);
    DBStatus res = g_engine.createDomain(s.currentDB, info);
    if (res == DBStatus::TABLE_ALREADY_EXISTS) {
        std::cout << "Domain " << info.name << " already exists" << std::endl;
        return true;
    }
    if (res != DBStatus::OK) {
        std::cout << "CREATE DOMAIN failed (SQLSTATE "
                  << sqlstateForDBStatus(res) << ")" << std::endl;
        return true;
    }
    PgTypeRow type = *base;
    type.oid = INVALID_OID;
    type.typname = declared.name;
    type.typnamespace = namespaceOid;
    type.typtype = 'd';
    type.typispreferred = false;
    type.typbasetype = baseOid;
    type.typnotnull = info.notNull;
    type.typelem = INVALID_OID;
    type.typarray = INVALID_OID;
    type.typmodin = INVALID_OID;
    type.typmodout = INVALID_OID;
    type.typndims = baseDefinition.isArray ?
        (baseDefinition.arrayDimensions > 0 ? baseDefinition.arrayDimensions : 1) : 0;
    type.typtypmod = -1;
    if (parent.name.empty()) {
        // Quoted/qualified declarations still use their real codec's typmod
        // input; their source spelling is not a different modifier owner.
        auto modifierDefinition = SQLParser::parseTypeSpecification(info.baseType);
        modifierDefinition.typeName = physical.dataType;
        (void)declaredColumnTypeMod(modifierDefinition, type.typtypmod);
    }
    catalog.createType(type);
    if (!catalog.persistAll()) throw DbError("58030", "could not persist domain catalog identity");
    txn.recordCreate(DdlObjectKind::Domain, info.name);
    if (!txn.commit()) return true;
    std::cout << "CREATE DOMAIN succeeded" << std::endl;
    return false;
} catch (const DbError& error) {
    // Storage I/O is an error result at this native DDL boundary, just like
    // createDomain's non-OK DBStatus. Keep its structured SQLSTATE in the
    // existing diagnostic bridge. Semantic/cancellation exceptions retain
    // their original typed propagation and transactional RAII unwinding.
    if (error.sqlState() != "58030") throw;
    std::cout << "ERROR: " << error.what() << std::endl;
    return true;
}

bool DdlExecutor::executeCreateCollation(const CreateObjectStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }

    if (stmt->objectName.empty()) {
        std::cout << "CREATE COLLATION requires a name" << std::endl;
        return true;
    }
    const std::string schemaName = stmt->schema.empty()
        ? "public" : stmt->schema;
    if (!g_engine.schemaExists(s.currentDB, schemaName)) {
        std::cout << "Schema " << schemaName << " does not exist" << std::endl;
        return true;
    }
    const std::string cname = schemaName == "public"
        ? stmt->objectName : schemaName + "__" + stmt->objectName;

    if (stmt->options.count("source") != 0) {
        std::cout << "CREATE COLLATION FROM is not supported" << std::endl;
        return true;
    }
    if (stmt->options.count("rules") != 0 ||
        stmt->options.count("version") != 0) {
        std::cout << "CREATE COLLATION rules/version options are not supported"
                  << std::endl;
        return true;
    }

    auto itProvider = stmt->options.find("provider");
    auto itLocale = stmt->options.find("locale");
    std::string provider = itProvider == stmt->options.end()
        ? "libc" : toLower(stripQuotes(itProvider->second));
    if (provider != "libc") {
        std::cout << "CREATE COLLATION currently supports only provider libc"
                  << std::endl;
        return true;
    }
    std::string locale = itLocale == stmt->options.end()
        ? "" : stripQuotes(itLocale->second);
    const auto itCollate = stmt->options.find("lc_collate");
    const auto itCtype = stmt->options.find("lc_ctype");
    const std::string lcCollate = itCollate == stmt->options.end()
        ? "" : stripQuotes(itCollate->second);
    const std::string lcCtype = itCtype == stmt->options.end()
        ? "" : stripQuotes(itCtype->second);
    const auto conflictsWithLocale = [&](const std::string& candidate) {
        return !candidate.empty() && !locale.empty() && candidate != locale;
    };
    if (conflictsWithLocale(lcCollate) || conflictsWithLocale(lcCtype) ||
        (!lcCollate.empty() && !lcCtype.empty() && lcCollate != lcCtype)) {
        std::cout << "CREATE COLLATION requires one representable locale"
                  << std::endl;
        return true;
    }
    if (locale.empty()) locale = !lcCollate.empty() ? lcCollate : lcCtype;
    if (locale.empty()) locale = "C";

    const auto deterministic = stmt->options.find("deterministic");
    if (deterministic != stmt->options.end()) {
        const std::string value = toLower(stripQuotes(deterministic->second));
        if (value != "true" && value != "on" && value != "1") {
            std::cout << "Nondeterministic collations are not supported"
                      << std::endl;
            return true;
        }
    }

    txn.markSnapshotDirty();
    const DBStatus res = g_engine.createCollation(s.currentDB, cname, provider, locale);
    if (res == DBStatus::TABLE_ALREADY_EXISTS) {
        if (stmt->ifNotExists) {
            if (!txn.commit()) return true;
            {
                std::ostringstream diagnostic;
                diagnostic << "collation " << cname
                          << " already exists, skipping";
                dbms::emitNotice(diagnostic.str());
            }
            return false;
        }
        std::cout << "Collation " << cname << " already exists" << std::endl;
        return true;
    }
    if (res != DBStatus::OK) {
        std::cout << "CREATE COLLATION failed (SQLSTATE "
                  << sqlstateForDBStatus(res) << ")" << std::endl;
        return true;
    }

    txn.recordCreate(DdlObjectKind::Collation, cname);
    if (!txn.commit()) return true;
    std::cout << "CREATE COLLATION succeeded" << std::endl;
    return false;
}

bool DdlExecutor::executeDropCollation(const DropStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }

    if (stmt->objectNames.empty()) {
        std::cout << "SQL syntax error: DROP COLLATION name" << std::endl;
        return true;
    }
    if (stmt->objectNames.size() != 1) {
        std::cout << "DROP COLLATION with multiple targets is not supported"
                  << std::endl;
        return true;
    }
    CatalogManager::QualifiedName qualifiedName;
    if (!CatalogManager::parseQualifiedName(
            stmt->objectNames.front(), qualifiedName) ||
        qualifiedName.name.empty()) {
        std::cout << "DROP COLLATION has an invalid name" << std::endl;
        return true;
    }
    const std::string schemaName = qualifiedName.schema.empty()
        ? "public" : qualifiedName.schema;
    const std::string cname = schemaName == "public"
        ? qualifiedName.name : schemaName + "__" + qualifiedName.name;
    txn.markSnapshotDirty();
    const DBStatus status = g_engine.dropCollation(s.currentDB, cname);
    if (status == DBStatus::TABLE_NOT_FOUND && stmt->ifExists) {
        if (!txn.commit()) return true;
        {
            std::ostringstream diagnostic;
            diagnostic << "collation " << cname
                      << " does not exist, skipping";
            dbms::emitNotice(diagnostic.str());
        }
        return false;
    }
    if (status != DBStatus::OK) {
        if (status == DBStatus::INVALID_VALUE) {
            if (stmt->cascade) {
                std::cout
                    << "DROP COLLATION CASCADE for dependent table columns "
                       "is not supported; no objects were dropped"
                    << std::endl;
            } else {
                std::cout << "Cannot drop collation " << cname
                          << " because a table column depends on it"
                          << std::endl;
            }
            return true;
        }
        std::cout << "DROP COLLATION failed (SQLSTATE "
                  << sqlstateForDBStatus(status) << ")" << std::endl;
        return true;
    }
    txn.recordDrop(DdlObjectKind::Collation, cname);
    if (!txn.commit()) return true;
    std::cout << "DROP COLLATION succeeded" << std::endl;
    return false;
}

bool DdlExecutor::executeDropDomain(const DropStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;
    if (stmt->objectNames.empty())
        throw DbError("42601", "DROP DOMAIN requires a name");
    // Multi-target DROP requires a dependency plan covering every target.
    // Reject it before opening a transaction or mutating either sidecar.
    if (stmt->objectNames.size() != 1)
        throw DbError("0A000", "multi-target DROP DOMAIN is not supported; no objects were dropped");
    const std::string& name = stmt->objectNames.front();
    std::string lookupName = name;
    bool arrayTarget = false;
    while (lookupName.size() >= 2 && lookupName.compare(lookupName.size()-2, 2, "[]") == 0) {
        lookupName.resize(lookupName.size()-2);
        arrayTarget = true;
    }
    const auto components = SQLParser::tokenize(lookupName);
    if (components.size() == 5 && components[1] == "." && components[3] == ".")
        throw DbError("0A000", "cross-database DROP DOMAIN references are not supported");
    CatalogManager::QualifiedName requested;
    if (!CatalogManager::parseQualifiedName(lookupName, requested, true) ||
        requested.name.empty())
        throw DbError("42601", "invalid DROP DOMAIN target");

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }

    const auto info = g_engine.getDomain(s.currentDB, lookupName);
    if (info.name.empty()) {
        if (stmt->ifExists) {
            if (!txn.commit()) return true;
            {
                std::ostringstream diagnostic;
                diagnostic << "domain does not exist, skipping";
                dbms::emitNotice(diagnostic.str());
            }
            return false;
        }
        throw DbError("42704", "domain does not exist: " + name);
    }
    if (arrayTarget) throw DbError("42809", "type is not a domain: " + name);
    CatalogManager::QualifiedName declared;
    CatalogManager::parseQualifiedName(info.name, declared, true);
    auto& catalog = g_engine.catalogService().get(s.currentDB);
    const auto ns = catalog.getNamespaceByName(declared.schema.empty() ? "public" : declared.schema);
    const auto type = ns ? catalog.getTypeByName(declared.name, ns->oid) : std::nullopt;
    const Oid domainOid = type ? type->oid : INVALID_OID;
    if (domainOid != INVALID_OID) {
        const auto snapshot = catalog.metadataSnapshot();
        bool dependent = false;
        for (const auto& child : snapshot.types) dependent = dependent || child.typbasetype == domainOid;
        for (const auto& attribute : snapshot.attributes)
            dependent = dependent || (!attribute.attisdropped &&
                (attribute.atttypid == domainOid || (type->typarray && attribute.atttypid == type->typarray)));
        if (dependent) throw DbError(stmt->cascade ? "0A000" : "2BP01",
            stmt->cascade ? "dependent domain CASCADE is not supported" : "cannot drop domain because objects depend on it");
    }
    txn.markSnapshotDirty();
    // The lookup selected a canonical SQL identity using the current path.
    // Retain it for both mutation and transaction bookkeeping.
    txn.recordDrop(DdlObjectKind::Domain, info.name);
    DBStatus res = g_engine.dropDomain(s.currentDB, info.name);
    if (res != DBStatus::OK) {
        std::cout << "DROP DOMAIN failed" << std::endl;
        return true;
    }
    if (domainOid != INVALID_OID && (!catalog.dropType(domainOid) || !catalog.persistAll()))
        throw DbError("58030", "could not remove domain catalog identity");
    if (!txn.commit()) return true;
    std::cout << "DROP DOMAIN succeeded" << std::endl;
    return false;
}

// ----------------------------------------------------------------------------
// CREATE / DROP TYPE
// ----------------------------------------------------------------------------

namespace {

std::pair<std::string, std::string> compositeOwner(const StorageEngine::CompositeType& type) {
    if (!type.schema.empty()) return {type.schema, type.localName};
    if (type.name.find('.') != std::string::npos)
        throw DbError("XX001", "ambiguous legacy composite namespace identity");
    return {"public", type.name};
}

bool routineUsesType(const PgProcRow& proc, Oid type, Oid array) {
    const auto matches = [=](Oid oid) { return oid == type || (array && oid == array); };
    return matches(proc.prorettype) ||
        std::any_of(proc.proargtypes.begin(), proc.proargtypes.end(), matches) ||
        std::any_of(proc.proallargtypes.begin(), proc.proallargtypes.end(), matches);
}

bool hasCompositeDependents(const CatalogManager::MetadataSnapshot& metadata,
    const PgTypeRow& type, bool includeRoutines) {
    return std::any_of(metadata.attributes.begin(), metadata.attributes.end(), [&](const auto& row) {
        return row.attrelid != type.typrelid && !row.attisdropped &&
            (row.atttypid == type.oid || (type.typarray && row.atttypid == type.typarray));
    }) || std::any_of(metadata.types.begin(), metadata.types.end(), [&](const auto& row) {
        return row.typbasetype == type.oid || (type.typarray && row.typbasetype == type.typarray);
    }) || (includeRoutines && std::any_of(metadata.routines.begin(), metadata.routines.end(), [&](const auto& row) {
        return routineUsesType(row, type.oid, type.typarray);
    }));
}

struct StoredShapeDependents {
    bool any = false;
    bool embedded = false;
    bool throughArray = false;
};

// Evaluate the whole set of affected columns against an index's physical
// definition. Ownership edges registered by CREATE INDEX are relation-level
// and by themselves say nothing about which values the index stores or uses.
static bool storedShapeLeavesIndexesUnchanged(StorageEngine& engine, CatalogManager& catalog,
    const std::string& database, const PgClassRow& relation, const TableSchema& table,
    const std::set<std::string>& changed) {
    const auto& physical = table.tablename;
    const auto unchanged = [&](const std::string& name) {
        return !changed.count(name) && std::any_of(table.cols.begin(), table.cols.end(),
            [&](const auto& field) { return field.dataName == name; });
    };
    std::optional<std::vector<PgAttributeRow>> unaffectedFields;
    const auto predicate = [&](const std::string& expression) {
        if (expression.empty()) return true;
        if (!unaffectedFields) {
            unaffectedFields = catalog.findUserAttributes(relation.oid);
            auto& fields = *unaffectedFields;
            fields.erase(std::remove_if(fields.begin(), fields.end(),
                [&](const auto& field) { return !unchanged(field.attname); }), fields.end());
        }
        // The catalog's exact predicate grammar accepts column references
        // and built-in comparisons/boolean operations only. An opaque call,
        // cast, or subquery might import the changed shape without naming a
        // column, so proof by a textual search would not be sufficient.
        try { (void)index_predicate::compile(expression, *unaffectedFields); }
        catch (const DbError& error) {
            if (error.sqlState() == "0A000") return false;
            throw;
        }
        return true;
    };
    using PhysicalKey = std::pair<std::string, std::string>; // method and stored key/name
    std::set<PhysicalKey> physicalKeys;
    const auto keyIsIndependent = [&](const StorageEngine::IndexMetadata& index) {
        if (!index.isExpression) return unchanged(index.name);
        // Storage only maintains these two expression index functions. Bind
        // their real input spelling, not a substring of the entire index.
        if (index.exprFunc != "UPPER" && index.exprFunc != "LOWER") return false;
        const auto open = index.name.find('(');
        const auto close = index.name.rfind(')');
        return open != std::string::npos && close == index.name.size() - 1 && close > open + 1 &&
            unchanged(trim(index.name.substr(open + 1, close - open - 1)));
    };
    for (const auto& index : engine.getIndexMetadata(database, physical)) {
        if (!keyIsIndependent(index) || !std::all_of(index.includeCols.begin(), index.includeCols.end(), unchanged) ||
            !predicate(index.whereCondition) || !physicalKeys.emplace("btree", index.name).second)
            return false;
    }
    for (const auto& index : engine.getCompositeIndexes(database, physical)) {
        if (index.columns.empty() || !std::all_of(index.columns.begin(), index.columns.end(), unchanged) ||
            !std::all_of(index.includeCols.begin(), index.includeCols.end(), unchanged) ||
            !predicate(index.whereCondition) || !physicalKeys.emplace("composite", index.name).second)
            return false;
    }
    using ListColumns = std::vector<std::string>(StorageEngine::*)(const std::string&, const std::string&) const;
    static constexpr std::pair<const char*, ListColumns> methods[] = {
        {"hash", &StorageEngine::getHashIndexedColumns}, {"bloom", &StorageEngine::getBloomIndexedColumns},
        {"gin", &StorageEngine::getGinIndexedColumns}, {"gist", &StorageEngine::getGiSTIndexedColumns},
        {"brin", &StorageEngine::getBrinIndexedColumns}, {"spgist", &StorageEngine::getSPGiSTIndexedColumns},
        {"fulltext", &StorageEngine::getFullTextIndexedColumns},
    };
    for (const auto& [method, list] : methods)
        for (const auto& key : (engine.*list)(database, physical))
            if (!unchanged(key) || !physicalKeys.emplace(method, key).second) return false;
    if (!engine.getExclusionConstraints(database, physical).empty()) return false;

    std::set<Oid> registered;
    for (const auto& index : catalog.registeredIndexes(relation.oid, {})) {
        registered.insert(index.index.oid);
        if (index.primary) continue; // its keys were checked on the actual table declaration
        const auto named = engine.getNamedIndex(database, physical, index.index.relname);
        if (!named || access_method_catalog::indexOid(named->accessMethod) != index.index.relam ||
            physicalKeys.erase({named->accessMethod, named->key}) != 1) return false;
    }
    if (!physicalKeys.empty()) return false;
    for (const auto& edge : catalog.findAllDependents(PgClassOid_Class, relation.oid)) {
        if (edge.classid != PgClassOid_Class) continue;
        const auto object = catalog.getClass(edge.objid);
        if (object && (object->relkind == 'I' || object->relkind == 'v' || object->relkind == 'm' ||
                       (object->relkind == 'i' && !registered.count(edge.objid)))) return false;
    }
    return true;
}

// Walk reverse type containment by catalog identity. An unused enclosing
// composite/array/domain isn't itself a stored value. A physical column in
// the closure is, even when its table currently has no rows.
StoredShapeDependents requireSafeCompositeLayoutChange(StorageEngine& engine, CatalogManager& catalog,
    const std::string& database, const CatalogManager::MetadataSnapshot& metadata,
    const PgTypeRow& type, bool onlyShapeEdits) {
    enum class ShapePath { Record, Array, Unsupported };
    std::unordered_map<Oid, std::vector<std::pair<Oid, ShapePath>>> enclosing;
    std::unordered_map<Oid, const PgTypeRow*> types;
    std::unordered_map<Oid, Oid> recordArrays;
    std::unordered_map<Oid, const PgClassRow*> relations;
    std::unordered_map<Oid, std::vector<const PgAttributeRow*>> consumers;
    for (const auto& relation : metadata.relations) relations.emplace(relation.oid, &relation);
    for (const auto& step : metadata.types) types.emplace(step.oid, &step);
    for (const auto& step : metadata.types) {
        if (step.typbasetype) enclosing[step.typbasetype].emplace_back(step.oid, ShapePath::Unsupported);
        if (step.typcategory == 'A' && step.typelem) {
            const auto element = types.find(step.typelem);
            const bool record = element != types.end() && isNamedRecordArray(step, *element->second);
            enclosing[step.typelem].emplace_back(step.oid, record ? ShapePath::Array : ShapePath::Unsupported);
            if (record) recordArrays.emplace(step.typelem, step.oid);
        }
    }
    for (const auto& attribute : metadata.attributes) {
        if (attribute.attnum <= 0 || attribute.attisdropped || !attribute.atttypid) continue;
        auto oid = attribute.atttypid;
        // Upgraded tables can still have the element OID plus attndims.
        if (attribute.attndims > 0)
            if (const auto array = recordArrays.find(oid); array != recordArrays.end()) oid = array->second;
        consumers[oid].push_back(&attribute);
    }
    std::array<std::unordered_set<Oid>, 3> seen;
    std::unordered_map<Oid, bool> ownedRecords;
    struct TableConsumers {
        const PgClassRow* relation;
        TableSchema schema;
        std::set<std::string> changed;
    };
    std::map<Oid, TableConsumers> tableConsumers;
    StoredShapeDependents stored;
    const auto unsupported = [&](const PgClassRow& relation, const std::string& column) {
        throw DbError("0A000", "cannot alter type \"" + type.typname + "\" because column \"" +
                      relation.relname + "." + column + "\" uses it");
    };
    std::vector<std::pair<Oid, ShapePath>> pending{{type.oid, ShapePath::Record}};
    while (!pending.empty()) {
        const auto [oid, path] = pending.back(); pending.pop_back();
        const bool supportedPath = path != ShapePath::Unsupported;
        if (!seen[static_cast<size_t>(path)].insert(oid).second) continue;
        // A relation can contain the same type both directly and through an
        // array or a domain. The supported path cannot mask the other path.
        if (const auto more = enclosing.find(oid); more != enclosing.end())
            for (const auto& [parent, edge] : more->second)
                pending.emplace_back(parent, supportedPath ? edge : ShapePath::Unsupported);
        if (const auto found = consumers.find(oid); found != consumers.end()) {
            for (const auto* column : found->second) {
                const auto owner = relations.find(column->attrelid);
                if (owner == relations.end()) throw DbError("XX001", "composite field owner is missing");
                const auto& relation = *owner->second;
                if (relation.relkind == 'c') {
                    if (relation.reltype) {
                        bool supported = supportedPath && onlyShapeEdits;
                        if (supported) {
                            const auto [entry, fresh] = ownedRecords.emplace(relation.oid, false);
                            if (fresh) {
                                const auto ns = catalog.getNamespace(relation.relnamespace);
                                if (ns) {
                                    const auto key = ns->nspname == "public" ? relation.relname :
                                        ns->nspname + "." + relation.relname;
                                    const auto declaration = engine.getCompositeType(database, key);
                                    entry->second = declaration.schema == ns->nspname &&
                                        declaration.localName == relation.relname;
                                }
                            }
                            supported = entry->second;
                        }
                        pending.emplace_back(relation.reltype, supported ? path : ShapePath::Unsupported);
                    }
                    continue;
                }
                if (onlyShapeEdits && supportedPath && relation.relkind == 'r' &&
                    relation.relpersistence == 'p' && !relation.relispartition && !relation.reloftype &&
                    !relation.relhassubclass && !column->attinhcount && !relation.relchecks &&
                    !relation.relhastriggers && !relation.relhasrules && !relation.relrowsecurity) {
                    // A heap column can project positions through named records. Do not
                    // reinterpret a stored key, saved expression, or a view
                    // which might depend on the old whole-record shape.
                    auto consumer = tableConsumers.find(relation.oid);
                    if (consumer == tableConsumers.end()) {
                        std::string physical, error;
                        if (!catalogTableStorageName(catalog, relation, physical, error))
                            throw DbError("XX001", error);
                        auto schema = engine.getTableSchema(database, physical);
                        if (schema.tablename != physical)
                            throw DbError("XX001", "stored composite table is missing");
                        consumer = tableConsumers.emplace(relation.oid,
                            TableConsumers{&relation, std::move(schema), {}}).first;
                    }
                    const auto& schema = consumer->second.schema;
                    const auto foundColumn = std::find_if(schema.cols.begin(), schema.cols.end(),
                        [&](const auto& c) { return c.dataName == column->attname; });
                    if (foundColumn == schema.cols.end())
                        throw DbError("XX001", "stored composite column is missing");
                    const auto ordinal = static_cast<size_t>(foundColumn - schema.cols.begin());
                    const auto contains = [&](const std::vector<size_t>& keys) {
                        return std::find(keys.begin(), keys.end(), ordinal) != keys.end();
                    };
                    const auto declaration = types.find(oid);
                    const bool arrayColumn = declaration != types.end() && declaration->second->typcategory == 'A';
                    const bool safe = foundColumn->isVariableLength && foundColumn->isArray == arrayColumn &&
                        foundColumn->domainName.empty() && !foundColumn->isPrimaryKey && !foundColumn->isUnique &&
                        !contains(schema.pkColIndices) &&
                        std::none_of(schema.uniqueConstraints.begin(), schema.uniqueConstraints.end(), contains) &&
                        schema.fks.empty() && schema.additionalCheckConstraints.empty() &&
                        schema.partitionType == TableSchema::PartitionType::None &&
                        std::none_of(schema.cols.begin(), schema.cols.end(), [](const auto& c) {
                            return !c.defaultValue.empty() || !c.generatedExpr.empty() || !c.checkExpr.empty();
                        });
                    if (safe) {
                        consumer->second.changed.insert(column->attname);
                        stored.any = true;
                        stored.embedded = stored.embedded || (path == ShapePath::Record && oid != type.oid);
                        stored.throughArray = stored.throughArray || path == ShapePath::Array;
                        continue;
                    }
                }
                // Ordinary tables (including TEMP), materialized views,
                // partitions and persisted index keys rely on this layout.
                // A logical view's SQL text can also construct the old shape.
                if (relation.relkind == 'r' || relation.relkind == 'p' || relation.relkind == 'm' ||
                    relation.relkind == 'f' ||
                    relation.relkind == 'i' || relation.relkind == 'I' || relation.relkind == 'v')
                    unsupported(relation, column->attname);
            }
        }
    }
    for (const auto& [owner, consumer] : tableConsumers) {
        (void)owner;
        if (!storedShapeLeavesIndexesUnchanged(engine, catalog, database, *consumer.relation,
                                               consumer.schema, consumer.changed))
            unsupported(*consumer.relation, *consumer.changed.begin());
    }
    return stored;
}

} // namespace

static void publishCompositeTypeCatalog(StorageEngine& engine, const Session& session,
    const StorageEngine::CompositeType& current, const std::map<std::string, std::string>& collations,
    const StorageEngine::CompositeType* previous = nullptr, const std::string& renamedAttribute = {},
    const std::string& newAttributeName = {}, DdlTransaction* alteration = nullptr,
    const std::function<void(const StorageEngine::CompositeType&)>& beforePublish = {},
    const std::set<std::string>& droppedAttributes = {}, bool onlyShapeEdits = false) {
    auto& catalog = engine.catalogService().get(session.currentDB);
    const auto [schema, name] = compositeOwner(current);
    const auto [oldSchema, oldName] = previous ? compositeOwner(*previous) : compositeOwner(current);
    const auto space = catalog.getNamespaceByName(schema);
    if (!space || oldSchema != schema) throw DbError("3F000", "composite type namespace does not exist");
    const auto oldType = catalog.getTypeByName(oldName, space->oid);
    const auto oldRelation = oldType ? catalog.getClass(oldType->typrelid) : std::nullopt;
    const auto oldArray = oldType ? catalog.getType(oldType->typarray) : std::nullopt;
    if (oldType && (!oldRelation || !oldArray || oldType->typtype != 'c' ||
        oldRelation->relkind != 'c' || oldRelation->reltype != oldType->oid ||
        oldRelation->relname != oldName || oldRelation->relnamespace != space->oid ||
        oldArray->typelem != oldType->oid || oldArray->typcategory != 'A' ||
        oldArray->typnamespace != space->oid))
        throw DbError(previous ? "XX001" : "42710", "conflicting composite type catalog identity");
    if (oldType && !previous) throw DbError("42710", "composite type already exists in the catalog");
    const auto typeConflict = catalog.getTypeByName(name, space->oid);
    const auto relationConflict = catalog.getClassByName(name, space->oid);
    if ((typeConflict && (!oldType || typeConflict->oid != oldType->oid)) ||
        (relationConflict && (!oldRelation || relationConflict->oid != oldRelation->oid)))
        throw DbError("42710", "composite type name conflicts with a catalog object");

    const auto metadata = catalog.metadataSnapshot(false);
    if (previous && !oldType && !previous->schema.empty())
        throw DbError("XX001", "composite type has no catalog identity");
    if (oldType && name != oldName && hasCompositeDependents(metadata, *oldType, true))
        throw DbError("0A000", "cannot yet rename a composite type with stored dependents");
    std::vector<PgAttributeRow> attributes;
    if (oldRelation) {
        for (const auto& attribute : metadata.attributes)
            if (attribute.attrelid == oldRelation->oid && attribute.attnum > 0)
                attributes.push_back(attribute);
        std::sort(attributes.begin(), attributes.end(), [](const auto& a, const auto& b) {
            return a.attnum < b.attnum;
        });
    }
    const auto attributeCount = attributes.size();
    const auto liveSlots = [](const auto& fields) {
        std::vector<uint16_t> slots;
        for (const auto& field : fields)
            if (!field.attisdropped) slots.push_back(static_cast<uint16_t>(field.attnum));
        return slots;
    };
    std::vector<uint16_t> oldSlots;
    if (oldType && (onlyShapeEdits || !current.slotLayouts.empty())) {
        oldSlots = liveSlots(attributes);
        if (!previous || oldSlots.size() != previous->fields.size() ||
            (!current.slotLayouts.empty() && current.slotLayouts.back() != oldSlots))
            throw DbError("XX001", "composite definition and recorded field positions disagree");
    }
    std::vector<ViewRenamePlan> viewRenames;
    if (oldType && !renamedAttribute.empty()) {
        size_t ordinal = 0;
        const auto found = std::find_if(attributes.begin(), attributes.end(), [&](const auto& field) {
            if (field.attisdropped) return false;
            if (field.attname == renamedAttribute) return true;
            ++ordinal;
            return false;
        });
        if (found == attributes.end()) throw DbError("XX001", "renamed composite attribute is missing");
        viewRenames = planCompositeFieldViewRenames(engine, catalog, session.currentDB, metadata,
                                                     oldType->oid, ordinal, renamedAttribute, newAttributeName);
    }
    std::set<std::string> names;
    std::set<int16_t> retained;
    ExpressionCollationLookup lookup;
    if (!collations.empty()) lookup = engine.freezeExpressionCollations(session.currentDB);
    for (const auto& [field, spelling] : current.fields) {
        if (!names.insert(field).second) throw DbError("42701", "duplicate composite attribute: " + field);
        const auto& oldField = field == newAttributeName ? renamedAttribute : field;
        const auto prior = std::find_if(attributes.begin(), attributes.begin() + attributeCount,
            [&](const auto& entry) {
                // DROP followed by ADD under the same name is a new slot,
                // even when the new field has exactly the same declaration.
                return !entry.attisdropped && entry.attname == oldField && !droppedAttributes.count(oldField);
            });
        const auto source = previous ? std::find_if(previous->fields.begin(), previous->fields.end(),
            [&](const auto& entry) { return entry.first == oldField && entry.second == spelling; }) : current.fields.end();
        if (prior != attributes.begin() + attributeCount && previous && source != previous->fields.end()) {
            prior->attname = field;
            retained.insert(prior->attnum);
            continue;
        }
        const auto binding = resolveDeclaredTypeName(spelling, &metadata, &session);
        const auto type = catalog.getType(binding.typeOid);
        if (!type || !type->typisdefined || type->typtype == 'p')
            throw DbError("42P16", "invalid composite field type: " + spelling);
        // Reject recursive named records through a composite, its array, or a
        // domain before the Datum descriptor recursively walks its fields.
        std::set<Oid> examined;
        std::vector<Oid> pending{type->oid};
        while (oldType && !pending.empty()) {
            const Oid oid = pending.back(); pending.pop_back();
            if (!oid || !examined.insert(oid).second) continue;
            if (oid == oldType->oid) throw DbError("42P16", "composite type cannot contain itself");
            const auto step = catalog.getType(oid);
            if (!step) throw DbError("XX001", "missing composite field type");
            pending.push_back(step->typbasetype);
            pending.push_back(step->typelem);
            if (step->typtype == 'c') for (const auto& attribute : metadata.attributes)
                if (attribute.attrelid == step->typrelid && !attribute.attisdropped && attribute.attnum > 0)
                    pending.push_back(attribute.atttypid);
        }
        auto definition = SQLParser::parseTypeSpecification(spelling);
        if (type->typnamespace == 11) {
            CatalogManager::QualifiedName declared;
            if (CatalogManager::parseQualifiedName(definition.typeName, declared, true) && declared.schema == "pg_catalog")
                definition.typeName = declared.name;
        }
        PgAttributeRow attr;
        attr.attname = field;
        attr.atttypid = type->oid;
        attr.attlen = type->typlen;
        attr.attbyval = type->typbyval;
        attr.attalign = type->typalign;
        attr.attstorage = type->typstorage;
        attr.attcollation = type->typcollation;
        if (const auto chosen = collations.find(field); chosen != collations.end()) {
            const auto resolved = lookup(chosen->second);
            if (!type->typcollation)
                throw DbError("42804", "collations are not supported by type " + spelling);
            const auto& known = collation_catalog::collations;
            const auto entry = std::find_if(known.begin(), known.end(), [&](const auto& candidate) {
                return resolved.identity == std::string("pg_catalog.") + candidate.name;
            });
            if (entry == known.end())
                throw DbError("0A000", "composite field collation has no catalog identity");
            attr.attcollation = entry->oid;
        }
        attr.attndims = definition.isArray ? 1 : 0;
        if (!declaredColumnTypeMod(definition, attr.atttypmod) && !definition.typeMods.empty())
            throw DbError("22023", "invalid composite field type modifier: " + spelling);
        if (prior != attributes.begin() + attributeCount) {
            attr.attnum = prior->attnum;
            *prior = attr;
        } else {
            if (attributes.size() >= 1600) throw DbError("54011", "too many composite attributes");
            attr.attnum = static_cast<int16_t>(attributes.size() + 1);
            attributes.push_back(attr);
        }
        retained.insert(attr.attnum);
    }
    for (auto& attr : attributes) {
        if (retained.count(attr.attnum) || attr.attisdropped) continue;
        attr.attisdropped = true;
        attr.atttypid = INVALID_OID;
        attr.attname = "........pg.dropped." + std::to_string(attr.attnum) + "........";
    }

    std::optional<StorageEngine::CompositeType> physical;
    if (oldType && name == oldName && renamedAttribute.empty()) {
        const auto stored = requireSafeCompositeLayoutChange(engine, catalog, session.currentDB, metadata, *oldType, onlyShapeEdits);
        if (stored.any || !current.previousWidths.empty() || !current.slotLayouts.empty()) {
            if (!previous || !beforePublish || current.schema.empty())
                throw DbError("0A000", "cannot update a stored composite without a named layout owner");
            physical = current;
            if (onlyShapeEdits && (!current.slotLayouts.empty() || stored.embedded || stored.throughArray ||
                                  (stored.any && !droppedAttributes.empty()))) {
                if (physical->slotLayouts.empty()) physical->slotLayouts.push_back(oldSlots);
                if (stored.embedded && !physical->embeddedLegacyGeneration)
                    physical->embeddedLegacyGeneration = static_cast<uint16_t>(physical->slotLayouts.size() - 1);
                if (stored.throughArray && !physical->arrayLegacyGeneration)
                    physical->arrayLegacyGeneration = static_cast<uint16_t>(physical->slotLayouts.size() - 1);
                physical->slotLayouts.push_back(liveSlots(attributes));
            } else if (onlyShapeEdits && droppedAttributes.empty()) {
                if (current.fields.size() <= previous->fields.size() ||
                    !std::equal(previous->fields.begin(), previous->fields.end(), current.fields.begin()))
                    throw DbError("XX001", "composite append did not retain its original prefix");
                physical->previousWidths.push_back(static_cast<uint16_t>(previous->fields.size()));
            } else {
                // No stored consumers reached this branch. A later column
                // must not treat a change of type as an old compatible layout.
                physical->previousWidths.clear();
                physical->slotLayouts.clear();
                physical->embeddedLegacyGeneration.reset();
                physical->arrayLegacyGeneration.reset();
            }
        }
    }
    if (beforePublish) beforePublish(physical ? *physical : current);

    PgClassRow relation = oldRelation.value_or(PgClassRow{});
    PgTypeRow type = oldType.value_or(PgTypeRow{});
    PgTypeRow array = oldArray.value_or(PgTypeRow{});
    if (!oldType) {
        relation.oid = catalog.allocateOid();
        type.oid = catalog.allocateOid();
        array.oid = catalog.allocateOid();
        if (const auto owner = authCatalog().getAuthIdByName(effectiveSessionRole(session)))
            relation.relowner = type.typowner = array.typowner = owner->oid;
    }
    relation.relname = type.typname = name;
    relation.relnamespace = type.typnamespace = array.typnamespace = space->oid;
    relation.relkind = 'c';
    relation.reltype = type.oid;
    type.typtype = 'c'; type.typcategory = 'C'; type.typalign = 'd'; type.typstorage = 'x';
    type.typrelid = relation.oid; type.typarray = array.oid;
    type.typinput = 2290; type.typoutput = 2291; type.typreceive = 2402; type.typsend = 2403;
    if (!oldArray || name != oldName) {
        array.typname = '_' + name;
        while (const auto collision = catalog.getTypeByName(array.typname, space->oid)) {
            if (collision->oid == array.oid) break;
            array.typname.insert(array.typname.begin(), '_');
        }
    }
    array.typcategory = 'A'; array.typelem = type.oid; array.typalign = 'd'; array.typstorage = 'x';
    array.typinput = 750; array.typoutput = 751; array.typreceive = 2400; array.typsend = 2401;
    if (oldType && name != oldName) {
        if (!catalog.updateClass(relation.oid, relation) || !catalog.updateType(type.oid, type) ||
            !catalog.updateType(array.oid, array)) throw DbError("58030", "could not update composite catalog identity");
    } else if (!oldType) {
        catalog.createClass(relation);
        catalog.createType(type);
        catalog.createType(array);
        catalog.addDepend({PgClassOid_Class, relation.oid, 0, PgClassOid_Type, type.oid, 0, 'i'});
        catalog.addDepend({PgClassOid_Type, array.oid, 0, PgClassOid_Type, type.oid, 0, 'i'});
    }
    for (auto& attr : attributes) attr.attrelid = relation.oid;
    if (!catalog.replaceAttributes(relation.oid, attributes) || !catalog.persistAll())
        throw DbError("58030", "could not save composite field catalog");
    if (!viewRenames.empty()) {
        if (!alteration) throw DbError("XX000", "composite field rename has no DDL owner");
        publishDependentViewRenames(catalog, session.currentDB, viewRenames, *alteration, engine);
    }
}

void updateCompositeTypeCatalog(StorageEngine& engine, const Session& session,
    const StorageEngine::CompositeType& current, const StorageEngine::CompositeType* previous,
    const std::string& renamedAttribute, const std::string& newAttributeName,
    DdlTransaction* alteration, const std::function<void(const StorageEngine::CompositeType&)>& beforePublish,
    const std::set<std::string>& droppedAttributes, bool onlyShapeEdits) {
    publishCompositeTypeCatalog(engine, session, current, {}, previous, renamedAttribute,
                                newAttributeName, alteration, beforePublish, droppedAttributes, onlyShapeEdits);
}

bool DdlExecutor::executeCreateType(const CreateObjectStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }

    if (stmt->objectName.empty()) {
        std::cout << "CREATE TYPE requires a type name" << std::endl;
        return true;
    }
    const std::string typeSchema = stmt->schema.empty()
        ? "public" : stmt->schema;
    if (!g_engine.schemaExists(s.currentDB, typeSchema)) {
        std::cout << "Schema " << typeSchema << " does not exist" << std::endl;
        return true;
    }
    const std::string typeName = typeSchema == "public"
        ? stmt->objectName : typeSchema + "." + stmt->objectName;
    bool typeExists = false;
    const DBStatus existenceStatus =
        anyTypeExists(s.currentDB, typeName, typeExists);
    if (existenceStatus != DBStatus::OK) {
        std::cout << "CREATE TYPE metadata lookup failed (SQLSTATE "
                  << sqlstateForDBStatus(existenceStatus) << ")"
                  << std::endl;
        return true;
    }
    if (typeExists) {
        if (stmt->ifNotExists) {
            if (!txn.commit()) return true;
            {
                std::ostringstream diagnostic;
                diagnostic << "type " << typeName
                          << " already exists, skipping";
                dbms::emitNotice(diagnostic.str());
            }
            return false;
        }
        std::cout << "Type " << typeName << " already exists" << std::endl;
        return true;
    }

    std::string typeKind = stmt->options.count("type_kind") ? stmt->options.at("type_kind") : "";
    if (typeKind == "enum") {
        StorageEngine::EnumType et;
        et.name = typeName;
        et.labels = stmt->enumLabels;
        if (et.labels.empty()) {
            std::cout << "CREATE TYPE AS ENUM requires at least one label" << std::endl;
            return true;
        }
        txn.markSnapshotDirty();
        DBStatus res = g_engine.createEnumType(s.currentDB, et);
        if (res != DBStatus::OK) {
            std::cout << "CREATE TYPE AS ENUM failed" << std::endl;
            return true;
        }
        try {
            CatalogManager& catalog =
                g_engine.catalogService().get(s.currentDB);
            const auto typeNamespace =
                catalog.getNamespaceByName(typeSchema);
            const auto conflict = typeNamespace
                ? catalog.getTypeByName(stmt->objectName, typeNamespace->oid) : std::nullopt;
            const auto element = conflict && conflict->typelem
                ? catalog.getType(conflict->typelem) : std::nullopt;
            const bool automaticArray = conflict && element &&
                conflict->typtype == 'b' && conflict->typcategory == 'A' &&
                element->typarray == conflict->oid;
            if (!typeNamespace || (conflict && !automaticArray)) {
                throw std::runtime_error(
                    "enum namespace/type catalog conflict");
            }
            PgTypeRow catalogType;
            catalogType.typname = stmt->objectName;
            catalogType.typnamespace = typeNamespace->oid;
            catalogType.typlen = 4;
            catalogType.typbyval = true;
            catalogType.typtype = 'e';
            catalogType.typcategory = 'E';
            if (const auto owner = authCatalog().getAuthIdByName(
                    effectiveSessionRole(s))) {
                catalogType.typowner = owner->oid;
            }
            const Oid typeOid = catalog.createType(catalogType);
            if (!catalog.replaceEnumLabels(typeOid, et.labels) ||
                !catalog.persistAll()) {
                throw std::runtime_error("cannot persist enum catalog rows");
            }
        } catch (const std::exception& error) {
            std::cout << "CREATE TYPE AS ENUM catalog registration failed: "
                      << error.what() << std::endl;
            return true;
        }
        txn.recordCreate(DdlObjectKind::Type, et.name);
        if (!txn.commit()) return true;
        std::cout << "CREATE TYPE AS ENUM succeeded" << std::endl;
        return false;
    }

    // Shell type (CREATE TYPE name)
    if (typeKind == "shell") {
        txn.markSnapshotDirty();
        const DBStatus status = recordShellType(s.currentDB, typeName);
        if (status != DBStatus::OK) {
            std::cout << "CREATE TYPE failed (SQLSTATE "
                      << sqlstateForDBStatus(status) << ")" << std::endl;
            return true;
        }
        txn.recordCreate(DdlObjectKind::Type, typeName);
        if (!txn.commit()) return true;
        std::cout << "CREATE TYPE succeeded" << std::endl;
        return false;
    }

    // Range type (CREATE TYPE name AS RANGE (...))
    if (typeKind == "range") {
        UdtMeta meta;
        meta.kind = "range";
        meta.name = typeName;
        for (const auto& kv : stmt->options) {
            if (kv.first.substr(0, 6) == "range_") {
                meta.attrs[kv.first.substr(6)] = kv.second;
            }
        }
        if (meta.attrs.count("subtype") == 0) {
            std::cout << "CREATE TYPE AS RANGE requires a subtype" << std::endl;
            return true;
        }
        txn.markSnapshotDirty();
        const DBStatus status = recordUdtMeta(s.currentDB, meta);
        if (status != DBStatus::OK) {
            std::cout << "CREATE TYPE failed (SQLSTATE "
                      << sqlstateForDBStatus(status) << ")" << std::endl;
            return true;
        }
        txn.recordCreate(DdlObjectKind::Type, typeName);
        if (!txn.commit()) return true;
        std::cout << "CREATE TYPE AS RANGE succeeded" << std::endl;
        return false;
    }

    // Base type (CREATE TYPE name (INPUT=..., OUTPUT=..., ...))
    if (typeKind == "base") {
        UdtMeta meta;
        meta.kind = "base";
        meta.name = typeName;
        for (const auto& kv : stmt->options) {
            if (kv.first.substr(0, 5) == "base_") {
                meta.attrs[kv.first.substr(5)] = kv.second;
            }
        }
        if (meta.attrs.count("input") == 0 || meta.attrs.count("output") == 0) {
            std::cout << "CREATE TYPE base requires INPUT and OUTPUT functions" << std::endl;
            return true;
        }
        txn.markSnapshotDirty();
        const DBStatus status = recordUdtMeta(s.currentDB, meta);
        if (status != DBStatus::OK) {
            std::cout << "CREATE TYPE failed (SQLSTATE "
                      << sqlstateForDBStatus(status) << ")" << std::endl;
            return true;
        }
        txn.recordCreate(DdlObjectKind::Type, typeName);
        if (!txn.commit()) return true;
        std::cout << "CREATE TYPE succeeded" << std::endl;
        return false;
    }

    const auto* declaration = dynamic_cast<const CreateCompositeTypeStmt*>(stmt);
    StorageEngine::CompositeType ct;
    ct.name = typeName;
    ct.schema = typeSchema;
    ct.localName = stmt->objectName;
    if (!declaration) {
        std::cout << "CREATE TYPE requires field list" << std::endl;
        return true;
    }
    ct.fields = declaration->fields;
    txn.markSnapshotDirty();
    DBStatus res = g_engine.createCompositeType(s.currentDB, ct);
    if (res != DBStatus::OK) {
        std::cout << "CREATE TYPE failed" << std::endl;
        return true;
    }
    publishCompositeTypeCatalog(g_engine, s, ct, declaration->collations);
    txn.recordCreate(DdlObjectKind::Type, ct.name);
    if (!txn.commit()) return true;
    std::cout << "CREATE TYPE succeeded" << std::endl;
    return false;
}

bool DdlExecutor::executeDropType(const DropStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }

    if (stmt->objectNames.empty()) {
        std::cout << "SQL syntax error: DROP TYPE name" << std::endl;
        return true;
    }
    if (stmt->objectNames.size() != 1) {
        std::cout << "DROP TYPE with multiple targets is not supported"
                  << std::endl;
        return true;
    }
    CatalogManager::QualifiedName qualifiedName;
    if (!CatalogManager::parseQualifiedName(
            stmt->objectNames.front(), qualifiedName, true) ||
        qualifiedName.name.empty()) {
        std::cout << "DROP TYPE has an invalid name" << std::endl;
        return true;
    }
    const std::string schemaName = qualifiedName.schema.empty()
        ? "public" : qualifiedName.schema;
    const std::string name = schemaName == "public"
        ? qualifiedName.name : schemaName + "." + qualifiedName.name;

    (void)g_engine.getCompositeTypeNames(s.currentDB); // checked before any destructive absence interpretation
    // A physical-key match is not proof of SQL namespace ownership.
    // In particular public."s.t" must survive a DROP TYPE s.t request.
    const auto composite=g_engine.getCompositeType(s.currentDB,name);
    if (!composite.name.empty()) {
        if (composite.schema.empty() && name.find('.')!=std::string::npos)
            throw DbError("XX001","ambiguous legacy composite namespace identity");
        const auto owner=composite.schema.empty()?std::string("public"):composite.schema;
        const auto local=composite.localName.empty()?composite.name:composite.localName;
        if (owner!=schemaName || local!=qualifiedName.name) {
            if (stmt->ifExists) {
                if (!txn.commit()) return true;
                std::cout << "NOTICE: type does not exist, skipping" << std::endl;
                return false;
            }
            throw DbError("42704","type does not exist: "+stmt->objectNames.front());
        }
    }

    // An implicit array is owned by its element even though it has a real
    // independent pg_type identity; DROP TYPE must not remove it by itself.
    (void)g_engine.catalogService().get(s.currentDB);
    const auto typeCatalogOwner = g_engine.catalogService().acquire(s.currentDB);
    const auto typeNamespace = typeCatalogOwner->getNamespaceByName(schemaName);
    const auto targetType = typeNamespace
        ? typeCatalogOwner->getTypeByName(qualifiedName.name, typeNamespace->oid) : std::nullopt;
    const auto elementType = targetType && targetType->typelem
        ? typeCatalogOwner->getType(targetType->typelem) : std::nullopt;
    if (targetType && elementType && targetType->typtype == 'b' &&
        targetType->typcategory == 'A' && elementType->typarray == targetType->oid)
        throw DbError("2BP01", "cannot drop an automatic array type independently of its element type");

    if (targetType && targetType->typtype == 'c' && targetType->typrelid) {
        const auto owner = typeCatalogOwner->getClass(targetType->typrelid);
        if (owner && owner->relkind == 'r' && owner->reltype == targetType->oid)
            throw DbError("2BP01", "cannot drop a table row type independently of its table");
    }

    const bool registeredComposite = targetType && targetType->typtype == 'c' && !composite.name.empty();
    std::vector<std::pair<std::string, PgProcRow>> compositeRoutines;
    if (registeredComposite) {
        const auto metadata = typeCatalogOwner->metadataSnapshot(false);
        if (hasCompositeDependents(metadata, *targetType, false))
            throw DbError(stmt->cascade ? "0A000" : "2BP01", "other types or columns depend on the composite type");
        for (const auto& routine : metadata.routines) {
            if (!routineUsesType(routine, targetType->oid, targetType->typarray)) continue;
            if (!stmt->cascade) throw DbError("2BP01", "a routine depends on the composite type");
            const auto owner = typeCatalogOwner->getNamespace(routine.pronamespace);
            if (!owner || routine.prokind != 'f' || !typeCatalogOwner->findRefs(PgClassOid_Proc, routine.oid, -1).empty())
                throw DbError("0A000", "cannot cascade to this dependent routine");
            compositeRoutines.emplace_back(owner->nspname, routine);
        }
        const auto relation = typeCatalogOwner->getClass(targetType->typrelid);
        const auto array = typeCatalogOwner->getType(targetType->typarray);
        if (!relation || relation->relkind != 'c' || relation->reltype != targetType->oid ||
            !array || array->typelem != targetType->oid)
            throw DbError("XX001", "invalid composite type catalog identity");
    }

    CatalogManager::DropPlan defaultPlan;
    std::set<std::pair<Oid, Oid>> defaultObjects;
    if (targetType) {
        std::vector<Oid> referencedTypes{targetType->oid};
        if (targetType->typarray) referencedTypes.push_back(targetType->typarray);
        for (const Oid referencedType : referencedTypes)
            for (const auto& dependency : typeCatalogOwner->findRefs(PgClassOid_Type, referencedType, -1)) {
                if (dependency.classid != PgClassOid_Attrdef) continue;
                if (!stmt->cascade) {
                    std::cout << "ERROR: cannot drop type because a column default depends on it (SQLSTATE 2BP01)" << std::endl;
                    return true;
                }
                const auto plan = typeCatalogOwner->planDrop(PgClassOid_Attrdef, dependency.objid,
                    CatalogManager::DropBehavior::Cascade);
                if (!plan.ok()) throw DbError("2BP01", plan.error);
                for (const auto& object : plan.objectsToDrop)
                    if (defaultObjects.insert(object).second) defaultPlan.objectsToDrop.push_back(object);
            }
    }
    std::vector<PhysicalCascadeAction> defaultActions;
    std::string defaultError;
    if (!buildPhysicalCascadeActions(*typeCatalogOwner, g_engine, s.currentDB,
            INVALID_OID, defaultPlan, defaultActions, defaultError))
        throw DbError("XX001", "cannot plan type default cleanup: " + defaultError);

    // Enum dependencies are represented in the physical table schemas.  A
    // previous DROP TYPE path removed only the enum sidecar and left those
    // columns behind with an undeclared type.  Preflight them before touching
    // any metadata; CASCADE delegates each column removal to the normal ALTER
    // TABLE path so indexes, owned sequences, catalog attribute numbers, and
    // the row layout use the same guarded implementation.
    struct TypeColumnDependency {
        std::string tableName;
        std::string columnName;
    };
    std::vector<TypeColumnDependency> enumDependencies;
    const StorageEngine::EnumType enumDefinition =
        g_engine.getEnumType(s.currentDB, name);
    if (!enumDefinition.name.empty()) {
        for (const auto& tableName :
             g_engine.getTableNames(s.currentDB)) {
            const TableSchema table =
                g_engine.getTableSchema(s.currentDB, tableName);
            if (table.len() == 0) {
                std::cout << "DROP TYPE dependency scan failed" << std::endl;
                return true;
            }
            for (size_t columnIndex = 0; columnIndex < table.len();
                 ++columnIndex) {
                const Column& column = table.cols[columnIndex];
                if (toLower(column.dataType) == toLower(name) &&
                    !column.enumValues.empty()) {
                    enumDependencies.push_back(
                        {tableName, column.dataName});
                }
            }
        }
    }
    if (!enumDependencies.empty() && !stmt->cascade) {
        const auto& blocker = enumDependencies.front();
        std::cout << "DROP TYPE failed: column " << blocker.tableName
                  << "." << blocker.columnName << " depends on type "
                  << name << "; use CASCADE" << std::endl;
        return true;
    }

    txn.markSnapshotDirty();
    for (const auto& [schema, routine] : compositeRoutines) {
        if (g_engine.dropUDFBySignature(s.currentDB, routine.proname, routine.proargtypes, schema) != DBStatus::OK ||
            !typeCatalogOwner->dropProc(routine.oid))
            throw DbError("58030", "could not drop dependent composite routine");
        txn.recordDrop(DdlObjectKind::Function, routine.proname, schema);
    }
    for (const auto& action : defaultActions)
        if (!dropPhysicalCascadeAction(g_engine, s.currentDB, action))
            throw DbError("58030", "could not clear a default depending on the type");
    if (!defaultPlan.objectsToDrop.empty() &&
        (!typeCatalogOwner->applyDropPlan(defaultPlan, &defaultError) || !typeCatalogOwner->persistAll()))
        throw DbError("58030", "could not publish type default cleanup: " + defaultError);
    for (const auto& dependency : enumDependencies) {
        const auto logicalTable =
            CatalogService::logicalName(dependency.tableName);
        AlterTableStmt alter;
        alter.tableName = logicalTable.schema.empty()
            ? logicalTable.name
            : logicalTable.schema + "." + logicalTable.name;
        AlterTableStmt::SubCmd dropColumn;
        dropColumn.action = AlterTableStmt::Action::DropColumn;
        dropColumn.name = dependency.columnName;
        dropColumn.options["cascade"] = "true";
        alter.subCommands.push_back(std::move(dropColumn));
        if (executeAlterTable(&alter, s)) {
            std::cout << "DROP TYPE CASCADE failed while dropping column "
                      << dependency.tableName << "."
                      << dependency.columnName << std::endl;
            return true;
        }
    }

    DBStatus res = g_engine.dropCompositeType(s.currentDB, name);
    if (res != DBStatus::OK && res != DBStatus::TABLE_NOT_FOUND) {
        std::cout << "DROP TYPE failed (SQLSTATE "
                  << sqlstateForDBStatus(res) << ")" << std::endl;
        return true;
    }
    if (res == DBStatus::TABLE_NOT_FOUND) {
        res = g_engine.dropEnumType(s.currentDB, name);
    }
    if (res != DBStatus::OK && res != DBStatus::TABLE_NOT_FOUND) {
        std::cout << "DROP TYPE failed (SQLSTATE "
                  << sqlstateForDBStatus(res) << ")" << std::endl;
        return true;
    }
    if (res == DBStatus::TABLE_NOT_FOUND) {
        res = removeUdtMeta(s.currentDB, name);
    }
    if (res != DBStatus::OK && res != DBStatus::TABLE_NOT_FOUND) {
        std::cout << "DROP TYPE failed (SQLSTATE "
                  << sqlstateForDBStatus(res) << ")" << std::endl;
        return true;
    }
    if (res == DBStatus::TABLE_NOT_FOUND) {
        res = removeShellType(s.currentDB, name);
    }
    if (res != DBStatus::OK && res != DBStatus::TABLE_NOT_FOUND) {
        std::cout << "DROP TYPE failed (SQLSTATE "
                  << sqlstateForDBStatus(res) << ")" << std::endl;
        return true;
    }
    if (res == DBStatus::TABLE_NOT_FOUND) {
        if (!stmt->ifExists) {
            std::cout << "DROP TYPE failed: type " << name
                      << " does not exist" << std::endl;
            return true;
        }
        if (!txn.commit()) return true;
        {
            std::ostringstream diagnostic;
            diagnostic << "type " << name
                      << " does not exist, skipping";
            dbms::emitNotice(diagnostic.str());
        }
        return false;
    }

    try {
        CatalogManager& catalog =
            g_engine.catalogService().get(s.currentDB);
        const auto typeNamespace =
            catalog.getNamespaceByName(schemaName);
        const auto catalogType = typeNamespace
            ? catalog.getTypeByName(qualifiedName.name,
                                     typeNamespace->oid)
            : std::nullopt;
        if (catalogType) {
            const Oid typeOid = catalogType->oid;
            if (registeredComposite && (!catalog.dropClass(catalogType->typrelid) ||
                !catalog.dropType(catalogType->typarray)))
                throw DbError("58030", "could not remove composite type descriptor");
            if (!catalog.dropType(typeOid) || !catalog.persistAll()) {
                std::cout << "DROP TYPE catalog cleanup failed" << std::endl;
                return true;
            }
        }
    } catch (const std::exception& error) {
        std::cout << "DROP TYPE catalog cleanup failed: "
                  << error.what() << std::endl;
        return true;
    }
    txn.recordDrop(DdlObjectKind::Type, name);
    if (!txn.commit()) return true;
    std::cout << "DROP TYPE succeeded" << std::endl;
    return false;
}

// A view stores parse-time dependencies, independently of execution demand.
// Use bound occurrence/column ordinals: aliases, repeated table occurrences,
// expanded stars and lexical children must never become name guesses here.
static ViewRelationDependencies boundViewRelationDependencies(
    const CatalogManager& catalog, const std::string& database, const PreparedQuery& prepared,
    const std::function<void(const ColumnRefExpr&)>& onColumn = {},
    StorageEngine& engine = g_engine,
    const std::function<void(const FunctionCallExpr&)>& onCall = {},
    const std::function<void(const BinaryOpExpr&)>& onField = {}) {
    ViewRelationDependencies dependencies;
    std::map<size_t, const PreparedQuery::SourceRange*> sources;
    std::map<size_t, std::vector<PgAttributeRow>> attributes;
    std::map<size_t, Oid> relations;
    std::map<size_t, std::vector<std::string>> originalNames;
    for (const auto& source : prepared.sourceRanges) {
        sources.emplace(source.ordinal, &source);
        if (source.mergedUsing || source.cteStatement || source.relationName.empty())
            continue;
        const auto schema = catalog.getNamespaceByName(source.relationSchema);
        const auto relation = schema
            ? catalog.getClassByName(source.relationName, schema->oid) : std::nullopt;
        if (!relation)
            throw DbError("XX001", "view source has no catalog relation identity");
        relations.emplace(source.ordinal, relation->oid);
        dependencies.emplace(relation->oid, 0);
        auto columns = catalog.findAttributesByNum(relation->oid);
        columns.erase(std::remove_if(columns.begin(), columns.end(),
            [](const auto& column) { return column.attnum <= 0 || column.attisdropped; }),
            columns.end());
        auto& names = originalNames[source.ordinal];
        for (const auto& field : source.columns) names.push_back(field.name);
        const size_t aliases = source.source ? source.source->columnAliases.size() : 0;
        if (aliases && columns.size() == source.columns.size()) {
            for (size_t column = 0; column < aliases; ++column)
                names[column] = columns[column].attname;
        } else if (aliases) {
            // A compiled catalog can expose a reordered subset. Recover its
            // unaliased descriptor with a pure source declaration: SELECT 1
            // reads no values and does not require a complete SELECT * shape.
            const auto declaration = engine.prepareBoundQuery(database,
                "SELECT 1 FROM " + domainQuotedIdentifier(source.relationSchema) + "." +
                    domainQuotedIdentifier(source.relationName), {}, true);
            const PreparedQuery::SourceRange* original = nullptr;
            for (const auto& range : declaration.sourceRanges)
                if (range.owner == declaration.ast.get() &&
                    range.relationSchema == source.relationSchema &&
                    range.relationName == source.relationName) original = &range;
            if (!original || original->columns.size() != source.columns.size())
                throw DbError("XX001", "view source declaration changed while binding aliases");
            for (size_t column = 0; column < names.size(); ++column)
                names[column] = original->columns[column].name;
        }
        attributes.emplace(source.ordinal, std::move(columns));
    }
    const auto columnDependency = [&](size_t source, size_t column) {
        const auto relation = relations.find(source);
        if (relation == relations.end()) return; // logical/merged source; its child/keys are visited
        const auto& columns = attributes.at(source);
        const auto& range = *sources.at(source);
        if (column >= range.columns.size())
            throw DbError("XX001", "view source column has no catalog identity");
        const auto found = std::find_if(columns.begin(), columns.end(), [&](const auto& field) {
            return field.attname == originalNames.at(source).at(column);
        });
        if (found == columns.end())
            throw DbError("XX001", "view source column has no catalog declaration");
        dependencies.emplace(relation->second, found->attnum);
    };
    const auto bindingDependency = [&](const QueryColumnBinding& binding) {
        if (!sources.count(binding.sourceOrdinal))
            throw DbError("XX001", "view column lost its bound source occurrence");
        columnDependency(binding.sourceOrdinal, binding.columnOrdinal);
    };

    // These include SELECT * / alias.* even though the original syntax has
    // no individual ColumnRefExpr for the expanded output cells.
    for (const auto& projection : prepared.projectionBindings)
        for (const auto& item : projection.second)
            if (item.column) bindingDependency(*item.column);

    const auto expression = [&](const Expr* root) {
        view_write::visitExpression(root, [&](const Expr& node) {
            if (const auto* column = dynamic_cast<const ColumnRefExpr*>(&node)) {
                if (column->binding) {
                    bindingDependency(*column->binding);
                    if (onColumn) onColumn(*column);
                }
            } else if (const auto* call = dynamic_cast<const FunctionCallExpr*>(&node)) {
                if (onCall) onCall(*call);
            } else if (onField) {
                if (const auto* field = dynamic_cast<const BinaryOpExpr*>(&node); field && field->compositeField)
                    onField(*field);
            }
        });
    };
    std::function<void(const FromItem*)> from = [&](const FromItem* item) {
        if (!item) return;
        expression(item->joinCondition.get());
        from(item->left.get()); from(item->right.get());
        if (item->type != FromItem::Type::Join) return;
        std::set<const FromItem*> descendants;
        std::function<void(const FromItem*)> collect = [&](const FromItem* child) {
            if (!child) return;
            descendants.insert(child);
            collect(child->left.get()); collect(child->right.get());
        };
        collect(item);
        // Binding has already resolved the precise USING/NATURAL keys.
        // Both inputs read each key even when no output projects that key.
        for (const auto& merged : prepared.sourceRanges) {
            if (!merged.mergedUsing || merged.source != item) continue;
            for (const auto& key : merged.columns)
                for (const auto& source : prepared.sourceRanges) {
                    if (source.mergedUsing || !descendants.count(source.source)) continue;
                    for (size_t column = 0; column < source.columns.size(); ++column)
                        if (source.columns[column].name == key.name)
                            columnDependency(source.ordinal, column);
                }
        }
    };
    // Query-local CTEs, derived tables, set operands and correlated/scalar
    // children belong to this preparation. Independently stored source
    // views keep their own graph; do not flatten their viewQuery into ours.
    for (const auto& output : prepared.statementOutputs) {
        const auto* select = dynamic_cast<const SelectStmt*>(output.first);
        if (!select)
            throw DbError("0A000", "view modifying-query dependencies are not implemented");
        for (const auto& item : select->selectList) expression(item.expr.get());
        from(select->fromClause.get());
        expression(select->whereClause.get());
        for (const auto& item : select->groupBy) expression(item.get());
        for (const auto& group : select->groupByElems)
            for (const auto& item : group.exprs) expression(item.get());
        expression(select->having.get());
        for (const auto& item : select->orderBy) expression(item.expr.get());
        for (const auto& item : select->distinctOn) expression(item.get());
        for (const auto& row : select->valuesRows)
            for (const auto& item : row) expression(item.get());
        for (const auto& definition : select->windowDefs) {
            for (const auto& item : definition.partitionBy) expression(item.get());
            for (const auto& item : definition.orderBy) expression(item.first.get());
            expression(definition.frameStart.get());
            expression(definition.frameEnd.get());
        }
        expression(select->limitExpr.get()); expression(select->offsetExpr.get());
    }
    return dependencies;
}

static std::string viewDefinitionQuery(std::string definition) {
    const auto protectedBytes = sqlProtectedBytes(definition);
    size_t end = definition.size();
    for (const auto* marker : {"\nBASE_TABLE:", "\nWITH_CHECK_OPTION:"}) {
        auto at = definition.find(marker);
        while (at != std::string::npos) {
            if (!protectedBytes[at + 1]) { end = std::min(end, at); break; }
            at = definition.find(marker, at + 1);
        }
    }
    definition.resize(end);
    return definition;
}

static std::optional<std::string> viewCheckOptionChange(
    const std::vector<ViewOption>& options, bool reset, bool creating) {
    if (reset) {
        for (const auto& option : options)
            if (option.value)
                throw DbError("42601", "RESET must not include values for parameters");
        for (const auto& option : options)
            if (option.nameSpace.empty() && option.name == "check_option")
                return std::string{};
        return std::nullopt;
    }
    // PostgreSQL validates namespaces as it builds the proposed options,
    // before checking values or duplicate parameters.
    for (const auto& option : options) {
        if (!option.nameSpace.empty() && (creating || option.nameSpace != "toast"))
            throw DbError("22023", "unrecognized parameter namespace \"" + option.nameSpace + "\"");
    }
    std::optional<std::string> result;
    for (const auto& option : options) {
        if (!option.nameSpace.empty()) continue;
        if (option.name == "security_barrier" || option.name == "security_invoker")
            throw DbError("0A000", "view option \"" + option.name + "\" is not supported");
        if (option.name != "check_option")
            throw DbError("22023", "unrecognized parameter \"" + option.name + "\"");
        if (result)
            throw DbError("22023", "parameter \"check_option\" specified more than once");
        const auto value = option.value.value_or("true");
        const auto mode = toLower(value);
        if (mode != "local" && mode != "cascaded")
            throw DbError("22023", "invalid value for enum option \"check_option\": " + value);
        result = value;
    }
    return result;
}

static void requireCheckableView(const CatalogManager& catalog, const PreparedQuery& query) {
    const auto reject = [] {
        return DbError("0A000", "WITH CHECK OPTION is supported only on automatically updatable views");
    };
    const auto* source = view_write::singleSource(query);
    if (!source || !view_write::supportsSource(catalog, *source))
        throw reject();
    const auto* select = static_cast<const SelectStmt*>(query.ast.get());
    const auto& projection = query.projectionBindings.at(select);
    if (std::none_of(projection.begin(), projection.end(),
            [&](const auto& item) { return view_write::directColumn(item, *source); }))
        throw reject();
}

static size_t storedViewCheckOptionOffset(const std::string& definition) {
    constexpr std::string_view marker = "\nWITH_CHECK_OPTION";
    const auto at = definition.rfind(marker);
    if (at == std::string::npos || sqlProtectedBytes(definition)[at + 1]) return std::string::npos;
    const auto value = at + marker.size();
    if (value == definition.size() || definition[value] == '\n' || definition[value] == ':')
        return at;
    return std::string::npos;
}

static std::string qualifyViewSources(const PreparedQuery& prepared,
    std::map<ViewEditSpan, std::string> edits = {}) {
    for (const auto& range : prepared.sourceRanges) {
        const auto* from = range.source;
        if (!from || from->type != FromItem::Type::Table || range.cteStatement ||
            range.relationName.empty() || range.relationSchema.empty() ||
            range.relationSchema.rfind("pg_temp_", 0) == 0) continue;
        CatalogManager::QualifiedName spelling;
        if (!CatalogManager::parseQualifiedName(from->tableName, spelling, true))
            throw DbError("XX000", "view source name has no bound identifier");
        if (!spelling.schema.empty()) continue;
        if (from->tableNameBegin >= prepared.source.size())
            throw DbError("XX000", "view source name has no source position");
        const auto prefix = SQLParser::quoteIdentifier(range.relationSchema) + ".";
        const auto [entry, inserted] = edits.emplace(
            ViewEditSpan{from->tableNameBegin, from->tableNameBegin}, prefix);
        if (!inserted && entry->second != prefix)
            throw DbError("XX000", "ambiguous view source position");
    }
    // Reopening a view must use the schemas chosen during CREATE. Edit only
    // bound relation tokens, leaving aliases, CTE names and literals intact.
    std::string definition = prepared.source;
    size_t previous = definition.size();
    for (auto edit = edits.rbegin(); edit != edits.rend(); ++edit) {
        const auto [begin, end] = edit->first;
        if (begin > end || end > previous)
            throw DbError("XX001", "view source edits overlap or lack source positions");
        definition.replace(begin, end - begin, edit->second);
        previous = begin;
    }
    return definition;
}

static std::optional<std::string> pinMovedViewWriteTarget(
    CatalogManager& catalog, const std::string& database, Oid view,
    const std::string& storageName) {
    auto definition = g_engine.getViewSQL(database, storageName);
    const auto query = viewDefinitionQuery(definition);
    constexpr std::string_view marker = "\nBASE_TABLE:";
    if (definition.compare(query.size(), marker.size(), marker) != 0) return std::nullopt;
    const auto start = query.size() + marker.size();
    const auto end = definition.find('\n', start);
    CatalogManager::QualifiedName stored;
    if (!CatalogManager::parseQualifiedName(definition.substr(start, end - start), stored, true))
        throw DbError("XX001", "view write target is invalid");
    if (!stored.schema.empty()) return std::nullopt;

    const auto prepared = g_engine.prepareBoundQuery(database, query, {}, true);
    const auto* select = dynamic_cast<const SelectStmt*>(prepared.ast.get());
    if (!select || !select->fromClause)
        throw DbError("XX001", "view write target is missing from its query");
    for (const auto& range : prepared.sourceRanges) {
        if (range.owner != select || range.source != select->fromClause.get() ||
            range.cteStatement || range.relationSchema.empty() || range.relationName != stored.name)
            continue;
        const auto space = catalog.getNamespaceByName(range.relationSchema);
        const auto base = space ? catalog.getClassByName(range.relationName, space->oid) : std::nullopt;
        if (base) {
            const auto edges = catalog.findDepends(PgClassOid_Class, view);
            if (std::any_of(edges.begin(), edges.end(), [&](const auto& edge) {
                    return edge.refclassid == PgClassOid_Class && edge.refobjid == base->oid;
                })) {
                // Older files can have an unqualified write target even
                // though the read query already names the original schema.
                definition.replace(start, end - start,
                    SQLParser::quoteIdentifier(range.relationSchema) + "." +
                    SQLParser::quoteIdentifier(range.relationName));
                return qualifyViewSources(prepared) + definition.substr(query.size());
            }
        }
    }
    throw DbError("0A000", "view write target does not match its recorded dependency");
}

static auto viewJoinKeys(const PreparedQuery& query) {
    std::map<size_t, std::set<std::string>> keys;
    for (const auto& source : query.sourceRanges) {
        if (!source.mergedUsing) continue;
        for (const auto& column : source.columns)
            keys[source.ordinal].insert(column.name);
    }
    return keys;
}

static bool mayReferenceSequence(const std::string& sql) {
    const auto normalized = SQLParser::toLower(sql);
    return normalized.find("nextval") != std::string::npos ||
        normalized.find("currval") != std::string::npos ||
        normalized.find("setval") != std::string::npos;
}

struct ViewSequenceArgument {
    Oid oid;
    ViewEditSpan span;
    bool byName;
};

// Explicit text casts are evaluated at runtime and have no object dependency.
static std::optional<ViewSequenceArgument> inspectViewSequenceArgument(
    const FunctionCallExpr& call, StorageEngine& engine, ExprEvaluator& resolver,
    const CatalogManager::MetadataSnapshot& catalog, const std::string& database, bool bindByName,
    const std::set<Oid>* moving = nullptr) {
    CatalogManager::QualifiedName routine;
    const auto spelling = call.schema.empty() ? call.funcName : call.schema + "." + call.funcName;
    if (call.args.empty() || !CatalogManager::parseQualifiedName(spelling, routine, true) ||
        (routine.name != "nextval" && routine.name != "currval" && routine.name != "setval"))
        return std::nullopt;

    const Expr* argument = call.args.front().get();
    const Expr* literal = argument;
    std::string castType;
    if (const auto* cast = dynamic_cast<const CastExpr*>(argument)) {
        literal = cast->operand.get();
        castType = cast->typeName;
    } else if (const auto* cast = dynamic_cast<const BinaryOpExpr*>(argument); cast && cast->op == "::") {
        const auto* type = dynamic_cast<const LiteralExpr*>(cast->right.get());
        if (!type) return std::nullopt;
        literal = cast->left.get();
        castType = type->value;
    }
    const auto input = column_default::stringLiteral(literal);
    if (!input || input->empty()) return std::nullopt;
    Oid oid = INVALID_OID;
    const auto [end, error] = std::from_chars(input->data(), input->data() + input->size(), oid);
    const bool numeric = error == std::errc{} && end == input->data() + input->size();
    if (!numeric && !bindByName) return std::nullopt;
    if (!castType.empty()) {
        const auto type = resolveDeclaredTypeName(castType, &catalog, currentSession());
        if (type.typeOid != 2205) return std::nullopt;
    }
    if (resolver.scalarFunctionIdentity(&call, &engine).rfind("builtin", 0) != 0)
        return std::nullopt;
    const PgClassRow* relation = nullptr;
    if (numeric) {
        const auto found = std::find_if(catalog.relations.begin(), catalog.relations.end(),
            [&](const auto& row) { return row.oid == oid; });
        if (found != catalog.relations.end()) relation = &*found;
    } else {
        const auto name = regclass_detail::parseName(*input, database);
        if (moving && name.schema.empty() &&
            std::any_of(catalog.relations.begin(), catalog.relations.end(), [&](const auto& row) {
                return moving->count(row.oid) && row.relname == name.name;
            }))
            throw DbError("0A000", "stored SQL has an unqualified sequence reference to the renamed schema");
        relation = regclass_detail::lookup(name, catalog, currentSession());
    }
    if (!relation || relation->relkind != 'S' || (moving && !moving->count(relation->oid)))
        return std::nullopt;
    return ViewSequenceArgument{relation->oid, {argument->sourceBegin, argument->sourceEnd}, !numeric};
}

static std::string storedSequenceArgument(Oid oid) {
    return "CAST('" + std::to_string(oid) + "' AS pg_catalog.regclass)";
}

struct LegacySequenceDefault {
    std::string table, column, definition;
};

static std::vector<LegacySequenceDefault> planLegacySequenceDefaults(
    StorageEngine& engine, CatalogManager& catalog, const std::string& database,
    const std::set<Oid>& sequences) {
    std::vector<LegacySequenceDefault> updates;
    if (sequences.empty()) return updates;
    std::optional<CatalogManager::MetadataSnapshot> metadata;
    ExprEvaluator resolver;
    resolver.setCurrentDB(database);
    for (const auto& table : engine.getTableNames(database)) {
        const auto definition = engine.getTableSchema(database, table);
        const auto name = CatalogService::logicalName(table);
        const auto schema = catalog.getNamespaceByName(name.schema.empty() ? "public" : name.schema);
        const auto relation = schema ? catalog.getClassByName(name.name, schema->oid) : std::nullopt;
        for (const auto& column : definition.cols) {
            if (column.defaultOrigin == Column::DefaultOrigin::Domain ||
                !mayReferenceSequence(column.defaultValue)) continue;
            const auto attribute = relation
                ? catalog.getAttribute(relation->oid, column.dataName) : std::nullopt;
            // SQL defaults with a catalog owner already store early-bound
            // OIDs and intentionally keep dynamic text references as text.
            if (attribute && catalog.getAttrdefForColumn(relation->oid, attribute->attnum)) continue;
            if (!metadata) metadata = catalog.metadataSnapshot(false);
            const auto prepared = engine.prepareBoundQuery(database, "SELECT " + column.defaultValue);
            std::map<ViewEditSpan, std::string> edits;
            (void)boundViewRelationDependencies(catalog, database, prepared, {}, engine,
                [&](const FunctionCallExpr& call) {
                    const auto moved = inspectViewSequenceArgument(
                        call, engine, resolver, *metadata, database, true, &sequences);
                    if (moved && moved->byName)
                        edits.emplace(moved->span, storedSequenceArgument(moved->oid));
                });
            if (!edits.empty())
                updates.push_back({table, column.dataName,
                    qualifyViewSources(prepared, std::move(edits)).substr(sizeof("SELECT ") - 1)});
        }
    }
    return updates;
}

static bool isViewProjectionStar(const Expr* expression) {
    if (const auto* column = dynamic_cast<const ColumnRefExpr*>(expression))
        return column->isWildcard;
    const auto* literal = dynamic_cast<const LiteralExpr*>(expression);
    return literal && literal->value == "*";
}

static ViewRelationDependencies inspectViewBindings(
    const CatalogManager& catalog, const std::string& database,
    const PreparedQuery& query, std::vector<ViewSourceBinding>& references,
    const std::function<void(const ColumnRefExpr&)>& onColumn = {},
    StorageEngine& engine = g_engine,
    const std::function<void(const FunctionCallExpr&)>& onCall = {},
    const std::function<void(const BinaryOpExpr&)>& onField = {}) {
    std::vector<std::pair<ViewEditSpan, ViewSourceBinding>> ordered;
    std::optional<CatalogManager::MetadataSnapshot> sequenceMetadata;
    if (mayReferenceSequence(query.source)) sequenceMetadata = catalog.metadataSnapshot(false);
    ExprEvaluator resolver;
    resolver.setCurrentDB(database);
    std::set<Oid> sequenceDependencies;
    auto dependencies = boundViewRelationDependencies(
        catalog, database, query, [&](const ColumnRefExpr& ref) {
            const auto& binding = *ref.binding;
            ordered.emplace_back(ViewEditSpan{ref.sourceBegin, ref.sourceEnd},
                ViewSourceBinding{binding.sourceOrdinal, binding.columnOrdinal, binding.scopeDepth});
            if (onColumn) onColumn(ref);
        }, engine, [&](const FunctionCallExpr& call) {
            if (sequenceMetadata) {
                const auto reference = inspectViewSequenceArgument(call, engine, resolver,
                    *sequenceMetadata, database, false);
                if (reference) sequenceDependencies.insert(reference->oid);
            }
            if (onCall) onCall(call);
        }, onField);
    for (const auto oid : sequenceDependencies) dependencies.emplace(oid, 0);
    for (const auto& [_, fields] : query.projectionBindings) {
        for (const auto& field : fields) {
            if (!field.column || !isViewProjectionStar(field.expression)) continue;
            const auto& binding = *field.column;
            ordered.emplace_back(ViewEditSpan{field.expression->sourceBegin, field.expression->sourceEnd},
                ViewSourceBinding{binding.sourceOrdinal, binding.columnOrdinal, binding.scopeDepth});
        }
    }
    // The cells from one star share a span and retain their projection order.
    std::stable_sort(ordered.begin(), ordered.end(), [](const auto& left, const auto& right) {
        return left.first < right.first;
    });
    references.reserve(ordered.size());
    for (const auto& site : ordered) references.push_back(site.second);
    return dependencies;
}

static size_t viewTableAliasPosition(const std::string& sql, const FromItem& item,
                                     const std::vector<bool>& protectedBytes) {
    const auto trivia = [&](size_t offset) {
        return protectedBytes[offset] || std::isspace(static_cast<unsigned char>(sql[offset]));
    };
    auto after = item.tableNameEnd;
    while (after < sql.size() && trivia(after)) ++after;
    if (!item.only)
        return after < sql.size() && sql[after] == '*' ? after + 1 : item.tableNameEnd;
    auto before = item.tableNameBegin;
    while (before > 0 && trivia(before - 1)) --before;
    if (before == 0 || sql[before - 1] != '(') return item.tableNameEnd;
    if (after == sql.size() || sql[after] != ')')
        throw DbError("0A000", "parenthesized view table reference is incomplete");
    return after + 1;
}

static std::vector<ViewRenamePlan> planViewSourceRename(
    CatalogManager& catalog, const std::string& database,
    const std::string& oldSchema, const std::string& oldName,
    const std::string& newSchema, const std::string& newName) {
    return planViewSourceRenames(g_engine, catalog, database,
        {{{oldSchema, oldName}, {newSchema, newName}}});
}

static std::vector<ViewRenamePlan> planViewSourceRenames(
    StorageEngine& engine, CatalogManager& catalog, const std::string& database,
    const ViewSourceRenames& renames, const std::set<Oid>& sequences) {
    std::set<Oid> views;
    for (const auto& [source, _] : renames) {
        const auto& [oldSchema, oldName] = source;
        const auto schema = catalog.getNamespaceByName(oldSchema);
        const auto relation = schema ? catalog.getClassByName(oldName, schema->oid) : std::nullopt;
        if (!relation) continue;
        for (const auto& edge : catalog.findAllDependents(PgClassOid_Class, relation->oid))
            if (edge.classid == PgClassOid_Class) views.insert(edge.objid);
    }

    std::optional<CatalogManager::MetadataSnapshot> sequenceMetadata;
    std::map<Oid, std::string> sequenceViews;
    if (!sequences.empty()) {
        sequenceMetadata = catalog.metadataSnapshot(false);
        for (const auto& view : sequenceMetadata->relations) {
            if (view.relkind != 'v') continue;
            std::string name, error;
            if (!catalogViewStorageName(catalog, view, name, error))
                throw DbError("XX001", error);
            if (!engine.viewExists(database, name)) continue; // compiled catalog views
            auto stored = engine.getViewSQL(database, name);
            if (mayReferenceSequence(stored)) sequenceViews.emplace(view.oid, std::move(stored));
        }
    }
    auto candidates = views;
    for (const auto& [oid, _] : sequenceViews) candidates.insert(oid);
    ExprEvaluator sequenceResolver;
    sequenceResolver.setCurrentDB(database);
    const auto quote = SQLParser::quoteIdentifier;
    std::vector<ViewRenamePlan> plans;
    for (const auto oid : candidates) {
        const auto view = catalog.getClass(oid);
        if (!view || view->relkind != 'v') continue;
        ViewRenamePlan plan;
        plan.oid = oid;
        std::string error;
        if (!catalogViewStorageName(catalog, *view, plan.name, error))
            throw DbError("XX001", error);
        const auto sequenceView = sequenceViews.find(oid);
        const auto stored = sequenceView == sequenceViews.end()
            ? engine.getViewSQL(database, plan.name) : sequenceView->second;
        plan.query = viewDefinitionQuery(stored);
        if (plan.query.empty()) throw DbError("XX001", "view definition is missing");
        auto suffix = stored.substr(plan.query.size());
        const auto prepared = engine.prepareBoundQuery(database, plan.query, {}, true);
        const auto* root = dynamic_cast<const SelectStmt*>(prepared.ast.get());
        std::map<ViewEditSpan, std::string> edits;
        const auto edit = [&](size_t begin, size_t end, const std::string& replacement) {
            if (begin >= end || end > plan.query.size())
                throw DbError("0A000", "view relation reference has no source position");
            const auto [entry, inserted] = edits.emplace(ViewEditSpan{begin, end}, replacement);
            if (!inserted && entry->second != replacement)
                throw DbError("0A000", "view relation reference rewrite is ambiguous");
        };
        std::map<std::string, size_t> usedNames;
        for (const auto& source : prepared.sourceRanges) ++usedNames[source.name];
        std::optional<std::vector<bool>> protectedBytes;
        std::map<size_t, std::string> qualifiers;
        for (const auto& source : prepared.sourceRanges) {
            const auto* item = source.source;
            if (!item || item->type != FromItem::Type::Table) continue;
            const auto moved = renames.find({source.relationSchema, source.relationName});
            if (moved == renames.end()) continue;
            const auto& [newSchema, newName] = moved->second;
            const auto target = quote(newSchema) + "." + quote(newName);
            auto end = item->tableNameEnd;
            auto replacement = target;
            if (item->alias.empty()) {
                // Keep a single relation qualifier on column references.
                // The FROM item identifies the schema, and a generated
                // alias distinguishes sources with the same bare name.
                auto qualifier = quote(newName);
                const auto occupied = usedNames.find(newName);
                if (occupied != usedNames.end() &&
                    (newName != source.relationName || occupied->second > 1)) {
                    if (item->tableNameBegin >= end || end > plan.query.size())
                        throw DbError("0A000", "view table alias has no source position");
                    auto alias = "__view_source_" + std::to_string(source.ordinal);
                    while (!usedNames.emplace(alias, 1).second) alias += '_';
                    qualifier = quote(alias);
                    if (!protectedBytes) protectedBytes = sqlProtectedBytes(plan.query);
                    end = viewTableAliasPosition(plan.query, *item, *protectedBytes);
                    replacement += plan.query.substr(item->tableNameEnd, end - item->tableNameEnd) +
                        " AS " + qualifier;
                } else if (newName != source.relationName) {
                    ++usedNames[newName];
                }
                qualifiers.emplace(source.ordinal, std::move(qualifier));
            }
            edit(item->tableNameBegin, end, replacement);
            if (root && item == root->fromClause.get() && suffix.rfind("\nBASE_TABLE:", 0) == 0) {
                constexpr size_t start = sizeof("\nBASE_TABLE:") - 1;
                const auto end = suffix.find('\n', start);
                suffix.replace(start, end == std::string::npos ? end : end - start,
                               newSchema == "public" ? quote(newName) : target);
            }
        }
        const auto updateQualifier = [&](const ColumnRefExpr& ref, size_t ordinal) {
            const auto qualifier = qualifiers.find(ordinal);
            if (ref.table.empty() || qualifier == qualifiers.end()) return;
            if (ref.sourceBegin >= ref.sourceEnd || ref.sourceEnd > plan.query.size())
                throw DbError("0A000", "view column qualifier has no source position");
            const auto tokens = SQLParser::tokenize(plan.query.substr(
                ref.sourceBegin, ref.sourceEnd - ref.sourceBegin));
            if (tokens.size() != (ref.schema.empty() ? 3U : 5U))
                throw DbError("0A000", "view column qualifier does not match its source");
            edit(ref.sourceBegin, ref.sourceEnd, qualifier->second + "." + tokens.back());
        };
        plan.dependencies = inspectViewBindings(catalog, database, prepared, plan.references,
            [&](const ColumnRefExpr& ref) { updateQualifier(ref, ref.binding->sourceOrdinal); },
            engine, [&](const FunctionCallExpr& call) {
                if (sequenceView == sequenceViews.end()) return;
                const auto moved = inspectViewSequenceArgument(
                    call, engine, sequenceResolver, *sequenceMetadata, database, true, &sequences);
                if (moved && moved->byName) {
                    edit(moved->span.first, moved->span.second, storedSequenceArgument(moved->oid));
                    plan.newSequenceDependencies.insert(moved->oid);
                }
            });
        for (const auto& projection : prepared.projectionBindings)
            for (const auto& field : projection.second) {
                const auto* star = dynamic_cast<const ColumnRefExpr*>(field.expression);
                if (star && star->isWildcard && field.column)
                    updateQualifier(*star, field.column->sourceOrdinal);
            }
        if (edits.empty() && !views.count(oid)) continue;
        for (const auto sequence : plan.newSequenceDependencies)
            plan.dependencies.emplace(sequence, 0);
        for (const auto& edge : catalog.findDepends(PgClassOid_Class, oid)) {
            if (edge.refclassid == PgClassOid_Class &&
                !plan.dependencies.count({edge.refobjid, edge.refobjsubid}))
                throw DbError("0A000", "view source no longer matches its recorded dependency");
        }
        if (edits.empty())
            throw DbError("0A000", "dependent view has no matching source reference");
        plan.output = prepared.output;
        plan.joinKeys = viewJoinKeys(prepared);
        size_t previous = plan.query.size();
        for (auto entry = edits.rbegin(); entry != edits.rend(); ++entry) {
            const auto [begin, end] = entry->first;
            if (end > previous)
                throw DbError("0A000", "view relation reference source ranges overlap");
            plan.query.replace(begin, end - begin, entry->second);
            previous = begin;
        }
        plan.changed = true;
        plan.definition = plan.query + suffix;
        plans.push_back(std::move(plan));
    }
    return plans;
}

static bool viewHasNamedJoin(const FromItem* source) {
    return source && source->type == FromItem::Type::Join &&
        (!source->usingCols.empty() || source->joinType.rfind("NATURAL", 0) == 0 ||
         viewHasNamedJoin(source->left.get()) || viewHasNamedJoin(source->right.get()));
}

static size_t viewColumnAliasInsertion(const std::string& sql, const FromItem& source,
                                       const std::vector<bool>& protectedBytes) {
    const auto beginning = viewTableAliasPosition(sql, source, protectedBytes);
    if (source.alias.empty()) return beginning;
    auto at = skipLeadingSqlTrivia(sql, beginning);
    const auto invalid = [] { return DbError("0A000", "view range alias has no matching source position"); };
    if (at >= sql.size()) throw invalid();
    const auto endOfName = [&](size_t position) {
        return position >= sql.size() || !(std::isalnum(static_cast<unsigned char>(sql[position])) ||
            static_cast<unsigned char>(sql[position]) >= 128 || sql[position] == '_' || sql[position] == '$');
    };
    if (SQLParser::toLower(sql.substr(at, 2)) == "as" && endOfName(at + 2))
        at = skipLeadingSqlTrivia(sql, at + 2);
    if (at >= sql.size() || sql.compare(at, source.alias.size(), source.alias) != 0)
        throw invalid();
    at += source.alias.size();
    if (source.columnAliases.empty()) return at;
    at = skipLeadingSqlTrivia(sql, at);
    if (at >= sql.size() || sql[at] != '(') throw invalid();
    for (++at; at < sql.size(); ++at)
        if (!protectedBytes[at] && sql[at] == ')') return at;
    throw invalid();
}

static std::vector<ViewRenamePlan> planDependentViewRenames(
    CatalogManager& catalog, const std::string& database,
    const PgClassRow& relation, const PgAttributeRow& attribute,
    const std::string& newName) {
    std::set<Oid> dependents;
    for (const auto& edge : catalog.findAllDependents(PgClassOid_Class, relation.oid))
        if (edge.classid == PgClassOid_Class) dependents.insert(edge.objid);
    if (dependents.empty()) return {};

    const auto schema = catalog.getNamespace(relation.relnamespace);
    if (!schema) throw DbError("XX001", "renamed relation has no namespace");
    std::vector<ViewRenamePlan> plans;
    const auto quote = SQLParser::quoteIdentifier;
    for (const auto oid : dependents) {
        const auto view = catalog.getClass(oid);
        if (!view || view->relkind != 'v') continue;
        ViewRenamePlan plan;
        std::string error;
        if (!catalogViewStorageName(catalog, *view, plan.name, error))
            throw DbError("XX001", error);
        const std::string stored = g_engine.getViewSQL(database, plan.name);
        plan.query = viewDefinitionQuery(stored);
        if (plan.query.empty()) throw DbError("XX001", "view definition is missing");

        const size_t definitionSuffix = plan.query.size();
        const auto prepared = g_engine.prepareBoundQuery(database, plan.query, {}, true);
        std::map<ViewEditSpan, std::string> edits;
        std::set<const Expr*> renamedReferences;
        const auto edit = [&](size_t begin, size_t end, const std::string& replacement) {
            if (begin > end || end > plan.query.size())
                throw DbError("0A000", "view column reference has no source position");
            const auto [entry, inserted] = edits.emplace(ViewEditSpan{begin, end}, replacement);
            if (!inserted && entry->second != replacement)
                throw DbError("0A000", "view column reference rewrite is ambiguous");
        };
        const auto conflictingInput = [&](const PreparedQuery::SourceRange& source) {
            return std::any_of(prepared.sourceRanges.begin(), prepared.sourceRanges.end(),
                [&](const auto& other) {
                    return other.ordinal != source.ordinal &&
                        std::any_of(other.columns.begin(), other.columns.end(),
                            [&](const auto& field) { return field.name == newName; });
                });
        };
        const auto renamedInput = [&](const PreparedQuery::SourceRange& source, size_t index) {
            const auto& column = source.columns.at(index);
            return source.relationSchema == schema->nspname &&
                source.relationName == relation.relname &&
                (column.physicalAttributeNumber == attribute.attnum ||
                 (column.physicalAttributeNumber == 0 && column.name == attribute.attname)) &&
                (!source.source || index >= source.source->columnAliases.size());
        };
        // USING and NATURAL resolve join keys by the visible input names.
        // Preserve those names at the affected FROM occurrence before binding
        // the unchanged join again. The underlying relation still uses the
        // new name, at the same column position.
        std::map<size_t, std::string> pinnedAliases;
        std::optional<std::vector<bool>> protectedBytes;
        for (const auto& source : prepared.sourceRanges) {
            const auto* select = dynamic_cast<const SelectStmt*>(source.owner);
            const auto* item = source.source;
            if (!select || !item || item->type != FromItem::Type::Table ||
                source.relationName != relation.relname || source.relationSchema != schema->nspname ||
                !viewHasNamedJoin(select->fromClause.get())) continue;
            size_t column = item->columnAliases.size();
            while (column < source.columns.size() && !renamedInput(source, column)) ++column;
            if (column == source.columns.size()) continue;
            std::string alias = source.name;
            if (item->alias.empty() && std::count_if(prepared.sourceRanges.begin(), prepared.sourceRanges.end(),
                    [&](const auto& other) { return other.owner == source.owner && other.name == source.name; }) > 1) {
                alias = "__view_source_" + std::to_string(source.ordinal);
                while (std::any_of(prepared.sourceRanges.begin(), prepared.sourceRanges.end(),
                    [&](const auto& other) { return other.name == alias; })) alias += '_';
            }
            std::string insertion = item->alias.empty() ? " AS " + quote(alias) : std::string{};
            insertion += item->columnAliases.empty() ? "(" : ", ";
            for (size_t index = item->columnAliases.size(); index <= column; ++index) {
                if (index != item->columnAliases.size()) insertion += ", ";
                insertion += quote(source.columns[index].name);
            }
            if (item->columnAliases.empty()) insertion += ')';
            if (!protectedBytes) protectedBytes = sqlProtectedBytes(plan.query);
            const auto at = viewColumnAliasInsertion(plan.query, *item, *protectedBytes);
            edit(at, at, insertion);
            pinnedAliases.emplace(source.ordinal, std::move(alias));
        }
        const auto renamedColumn = [&](const QueryColumnBinding& binding) {
            return !pinnedAliases.count(binding.sourceOrdinal) &&
                renamedInput(prepared.sourceRanges.at(binding.sourceOrdinal), binding.columnOrdinal);
        };
        const auto updateReference = [&](const ColumnRefExpr& ref) {
            const auto& binding = *ref.binding;
            const auto& source = prepared.sourceRanges.at(binding.sourceOrdinal);
            if (const auto pinned = pinnedAliases.find(source.ordinal); pinned != pinnedAliases.end()) {
                if (!ref.table.empty() && (!ref.schema.empty() || pinned->second != ref.table))
                    edit(ref.sourceBegin, ref.sourceEnd, quote(pinned->second) + "." + quote(ref.column));
                return;
            }
            const bool target = renamedColumn(binding);
            // A different unqualified input with the new name must keep its
            // binding even if the renamed table now exposes the same name.
            if (!target && (ref.column != newName || !ref.table.empty() || source.name.empty()))
                return;
            if (ref.sourceBegin >= ref.sourceEnd || ref.sourceEnd > plan.query.size())
                throw DbError("0A000", "view column reference has no source position");
            const bool needsQualifier = ref.table.empty() && !source.name.empty() &&
                (!target || conflictingInput(source));
            std::string replacement = quote(target ? newName : ref.column);
            if (needsQualifier) {
                replacement = quote(source.name) + "." + replacement;
                if (!source.schema.empty()) replacement = quote(source.schema) + "." + replacement;
            }
            // Only replace the leaf name in a qualified reference.
            const bool quoted = plan.query[ref.sourceEnd - 1] == '"';
            std::string original = quoted ? quote(ref.column) : ref.column;
            if (quoted && original.front() != '"') original = '"' + original + '"';
            const size_t length = original.size();
            if (length > ref.sourceEnd - ref.sourceBegin)
                throw DbError("0A000", "view column reference does not match its source");
            const size_t begin = ref.sourceEnd - length;
            const auto actual = plan.query.substr(begin, length);
            if ((quoted ? actual : SQLParser::toLower(actual)) != original)
                throw DbError("0A000", "view column reference does not match its source");
            edit(begin, ref.sourceEnd, replacement);
            if (target) renamedReferences.insert(&ref);
        };
        plan.dependencies = inspectViewBindings(catalog, database, prepared,
                                                plan.references, updateReference);
        // Older definitions still resolve unqualified source names at read
        // time. Do not rewrite a different relation if the current path
        // shadows the source recorded when the view was created.
        for (const auto& edge : catalog.findDepends(PgClassOid_Class, oid)) {
            if (edge.refclassid == PgClassOid_Class &&
                !plan.dependencies.count({edge.refobjid, edge.refobjsubid}))
                throw DbError("0A000", "view source no longer matches its recorded dependency");
        }
        for (const auto& statement : prepared.statementOutputs) {
            const auto* select = dynamic_cast<const SelectStmt*>(statement.first);
            if (!select) continue;
            for (const auto& target : select->selectList) {
                if (!target.alias.empty() || !renamedReferences.count(target.expr.get())) continue;
                const auto* column = static_cast<const ColumnRefExpr*>(target.expr.get());
                edit(target.sourceExpressionEnd, target.sourceExpressionEnd,
                     " AS " + quote(column->column));
            }
        }
        // Expand a star that exposes the changed input name. Keep each
        // original output label so a parent SELECT or CTE keeps its columns.
        for (const auto& [select, fields] : prepared.projectionBindings) {
            // A plain top-level star already gets its column labels from the
            // view catalog. Keeping it avoids adding expressions to hot reads.
            if (select == prepared.ast.get() && select->selectList.size() == 1 &&
                dynamic_cast<const LiteralExpr*>(select->selectList.front().expr.get()) &&
                select->fromClause && select->fromClause->type == FromItem::Type::Table &&
                select->fromClause->columnAliases.empty() && select->ctes.empty() &&
                !select->whereClause && select->groupBy.empty() && select->groupByElems.empty() &&
                !select->having && select->orderBy.empty() && select->distinctOn.empty() &&
                select->setOp == SetOp::None && !select->hasRowCountClause && select->locking.empty())
                continue;
            for (auto first = fields.begin(); first != fields.end();) {
                const auto* expression = first->expression;
                const auto last = std::find_if(first + 1, fields.end(), [&](const auto& field) {
                    return field.expression != expression;
                });
                if (isViewProjectionStar(expression) && std::any_of(first, last, [&](const auto& field) {
                        return field.column && renamedColumn(*field.column);
                    })) {
                    std::string replacement;
                    for (auto field = first; field != last; ++field) {
                        if (!field->column)
                            throw DbError("0A000", "view star has an unbound output column");
                        const auto& binding = *field->column;
                        const auto& source = prepared.sourceRanges.at(binding.sourceOrdinal);
                        const auto& column = source.columns.at(binding.columnOrdinal);
                        if (!replacement.empty()) replacement += ", ";
                        if (!source.mergedUsing && !source.name.empty()) {
                            if (!source.schema.empty()) replacement += quote(source.schema) + ".";
                            replacement += quote(source.name) + ".";
                        }
                        if (renamedColumn(binding)) replacement += quote(newName) + " AS " + quote(column.name);
                        else replacement += quote(column.name);
                    }
                    edit(expression->sourceBegin, expression->sourceEnd, replacement);
                } else if (const auto* star = dynamic_cast<const ColumnRefExpr*>(expression);
                           star && star->isWildcard && first->column) {
                    const auto pinned = pinnedAliases.find(first->column->sourceOrdinal);
                    if (pinned != pinnedAliases.end() && (!star->schema.empty() || pinned->second != star->table))
                        edit(star->sourceBegin, star->sourceEnd, quote(pinned->second) + ".*");
                }
                first = last;
            }
        }
        plan.output = prepared.output;
        plan.joinKeys = viewJoinKeys(prepared);
        size_t previous = plan.query.size();
        for (auto entry = edits.rbegin(); entry != edits.rend(); ++entry) {
            const auto [begin, end] = entry->first;
            if (end > previous)
                throw DbError("0A000", "view column reference source ranges overlap");
            plan.query.replace(begin, end - begin, entry->second);
            previous = begin;
        }
        plan.changed = !edits.empty();
        if (plan.changed) plan.definition = plan.query + stored.substr(definitionSuffix);
        plans.push_back(std::move(plan));
    }
    return plans;
}

static std::vector<ViewRenamePlan> planCompositeFieldViewRenames(
    StorageEngine& engine, CatalogManager& catalog, const std::string& database,
    const CatalogManager::MetadataSnapshot& metadata, Oid recordType, size_t ordinal,
    const std::string& oldName, const std::string& newName) {
    using Name = CatalogManager::QualifiedName;
    std::vector<ViewRenamePlan> plans;
    const auto isOldField = [&](const std::string& token) {
        Name field;
        return CatalogManager::parseQualifiedName(token, field, true) && field.schema.empty() && field.name == oldName;
    };
    for (const auto& view : metadata.relations) {
        if ((view.relkind != 'v' && view.relkind != 'm') || view.relnamespace == 11 ||
            information_schema::matches(catalog, view)) continue;
        ViewRenamePlan plan;
        plan.oid = view.oid;
        plan.materialized = view.relkind == 'm';
        std::string stored;
        if (plan.materialized) {
            const auto space = catalog.getNamespace(view.relnamespace);
            const auto resolved = space ? engine.resolveMaterializedView(database, space->nspname, view.relname) : std::nullopt;
            if (!resolved) throw DbError("XX001", "materialized view definition is missing");
            plan.name = resolved->storageName;
            stored = engine.getMaterializedViewSQL(database, plan.name);
        } else {
            std::string error;
            if (!catalogViewStorageName(catalog, view, plan.name, error)) throw DbError("XX001", error);
            stored = engine.getViewSQL(database, plan.name);
        }
        plan.query = viewDefinitionQuery(stored);
        if (plan.query.empty()) throw DbError("XX001", "view definition is missing");
        const auto tokens = SQLParser::tokenize(plan.query);
        bool candidate = false;
        for (size_t i = 1; i < tokens.size(); ++i)
            if (tokens[i-1] == "." && (tokens[i] == "*" || isOldField(tokens[i]))) { candidate = true; break; }
        if (!candidate) continue;

        const auto prepared = engine.prepareBoundQuery(database, plan.query, {}, true);
        std::map<ViewEditSpan, std::string> edits;
        std::set<ViewEditSpan> stars;
        std::set<const Expr*> changed;
        plan.dependencies = inspectViewBindings(catalog, database, prepared, plan.references, {}, engine, {},
            [&](const BinaryOpExpr& field) {
                const auto& binding = *field.compositeField;
                if (binding.recordOid != recordType || binding.ordinal != ordinal) return;
                const auto* token = field.right.get();
                if (token && token->sourceBegin == std::string::npos) {
                    stars.emplace(field.sourceBegin, field.sourceEnd);
                    return;
                }
                if (!token || token->sourceBegin >= token->sourceEnd || token->sourceEnd > plan.query.size() ||
                    !isOldField(plan.query.substr(token->sourceBegin, token->sourceEnd - token->sourceBegin)))
                    throw DbError("0A000", "cannot rename a composite field expanded by a stored view");
                edits.emplace(ViewEditSpan{token->sourceBegin, token->sourceEnd}, SQLParser::quoteIdentifier(newName));
                changed.insert(&field);
            });
        if (edits.empty() && stars.empty()) continue;
        for (const auto& edge : catalog.findDepends(PgClassOid_Class, plan.oid))
            if (edge.refclassid == PgClassOid_Class && !plan.dependencies.count({edge.refobjid, edge.refobjsubid}))
                throw DbError("0A000", "view source no longer matches its recorded dependency");
        std::map<ViewEditSpan, std::string> starFields;
        for (const auto& statement : prepared.statementOutputs) {
            const auto* select = dynamic_cast<const SelectStmt*>(statement.first);
            if (!select) continue;
            for (const auto& target : select->selectList) {
                const auto* expanded = dynamic_cast<const BinaryOpExpr*>(target.expr.get());
                if (expanded && expanded->compositeField && expanded->right &&
                    expanded->right->sourceBegin == std::string::npos) {
                    const ViewEditSpan span{expanded->sourceBegin, expanded->sourceEnd};
                    if (stars.count(span)) {
                        if (span.first >= span.second || span.second > plan.query.size() || target.alias.empty())
                            throw DbError("0A000", "expanded view field has no source position");
                        auto raw = plan.query.substr(span.first, span.second - span.first);
                        const auto protectedBytes = sqlProtectedBytes(raw);
                        size_t dot = raw.rfind('.');
                        while (dot != std::string::npos && protectedBytes[dot]) {
                            if (dot == 0) { dot = std::string::npos; break; }
                            dot = raw.rfind('.', dot - 1);
                        }
                        const auto star = dot == std::string::npos ? dot : skipLeadingSqlTrivia(raw, dot + 1);
                        if (star == std::string::npos || star + 1 != raw.size() || raw[star] != '*')
                            throw DbError("0A000", "expanded view field does not match its source");
                        auto& replacement = starFields[span];
                        if (!replacement.empty()) replacement += ", ";
                        const auto replaceName = expanded->compositeField->ordinal == ordinal &&
                            expanded->compositeField->recordOid == recordType;
                        const auto field = replaceName ? SQLParser::quoteIdentifier(newName) : target.alias;
                        replacement += raw.substr(0, dot + 1) + field + " AS " + target.alias;
                    }
                }
                if (!target.alias.empty() || !changed.count(target.expr.get())) continue;
                if (target.sourceExpressionEnd > plan.query.size())
                    throw DbError("0A000", "view field target has no source position");
                edits.emplace(ViewEditSpan{target.sourceExpressionEnd, target.sourceExpressionEnd},
                              " AS " + SQLParser::quoteIdentifier(oldName));
            }
        }
        for (const auto& span : stars) {
            const auto found = starFields.find(span);
            if (found == starFields.end())
                throw DbError("0A000", "cannot rename a composite field expanded outside a view projection");
            edits.emplace(span, std::move(found->second));
        }
        plan.output = prepared.output;
        plan.joinKeys = viewJoinKeys(prepared);
        const auto suffix = stored.substr(plan.query.size());
        size_t previous = plan.query.size();
        for (auto it = edits.rbegin(); it != edits.rend(); ++it) {
            const auto [begin, end] = it->first;
            if (end > previous) throw DbError("0A000", "view field reference positions overlap");
            plan.query.replace(begin, end - begin, it->second);
            previous = begin;
        }
        plan.changed = true;
        plan.definition = plan.query + suffix;
        plans.push_back(std::move(plan));
    }
    return plans;
}

static void publishDependentViewRenames(
    CatalogManager& catalog, const std::string& database,
    const std::vector<ViewRenamePlan>& plans, DdlTransaction& transaction,
    StorageEngine& engine) {
    // A view can use both the table and another changed view. Publish all
    // within the DDL snapshot before checking their new bindings together.
    bool updatedDependencies = false;
    for (const auto& plan : plans) {
        if (!plan.changed) continue;
        const bool exists = plan.materialized ? engine.isMaterializedView(database, plan.name) : engine.viewExists(database, plan.name);
        const auto path = plan.materialized ? engine.viewsDir(database) / (plan.name + ".mview") : engine.viewPath(database, plan.name);
        if (!exists || !index_file::writeAtomically(path, plan.definition))
            throw DbError("58030", "could not save the dependent view definition");
        transaction.recordUpdate(plan.materialized ? DdlObjectKind::MaterializedView : DdlObjectKind::View, plan.name);
    }
    for (const auto& plan : plans) {
        const auto updated = engine.prepareBoundQuery(database, plan.query, {}, true);
        std::vector<ViewSourceBinding> references;
        const auto dependencies = inspectViewBindings(catalog, database, updated, references, {}, engine);
        const auto sameType = [](const QueryOutputColumn& a, const QueryOutputColumn& b) {
            return a.type == b.type && a.typeOid == b.typeOid && a.typeMod == b.typeMod;
        };
        if (dependencies != plan.dependencies || references != plan.references ||
            viewJoinKeys(updated) != plan.joinKeys ||
            !std::equal(updated.output.begin(), updated.output.end(),
                        plan.output.begin(), plan.output.end(), sameType))
            throw DbError("0A000", "alter table changes the binding of a dependent view");
        for (const auto sequence : plan.newSequenceDependencies) {
            PgDependRow edge;
            edge.classid = PgClassOid_Class;
            edge.objid = plan.oid;
            edge.refclassid = PgClassOid_Class;
            edge.refobjid = sequence;
            edge.deptype = 'n';
            catalog.addDepend(edge);
            updatedDependencies = true;
        }
    }
    if (updatedDependencies && !catalog.persistAll())
        throw DbError("58030", "could not save view sequence dependencies");
}

static std::map<std::filesystem::path, std::string> planSchemaRenameGrants(
    StorageEngine& engine, const std::string& database,
    const std::string& oldName, const std::string& newName,
    const std::map<std::string, std::string>& sequenceGrants) {
    const auto path = engine.dbPath(database);
    std::map<std::filesystem::path, std::string> edits;
    for (const auto& file : {engine.permPath(database), path / ".grant_chain", path / ".default_privs"}) {
        std::error_code error;
        const auto status = std::filesystem::symlink_status(file, error);
        if (error == std::errc::no_such_file_or_directory ||
            status.type() == std::filesystem::file_type::not_found) continue;
        if (error || !std::filesystem::is_regular_file(status))
            throw DbError("58030", "cannot inspect schema privileges");
        std::ifstream input(file, std::ios::binary);
        if (!input) throw DbError("58030", "cannot read schema privileges");
        const bool isDefault = file.filename() == ".default_privs";
        const auto oldKey = isDefault ? oldName : "schema:" + oldName;
        const auto newKey = isDefault ? newName : "schema:" + newName;
        const bool spaces = std::any_of(newName.begin(), newName.end(),
            [](unsigned char c) { return std::isspace(c); });
        bool changed = false;
        std::string content;
        for (std::string line; std::getline(input, line);) {
            constexpr const char* whitespace = " \t\r\n\f\v";
            const auto principal = line.find_first_not_of(whitespace);
            const auto separator = line.find_first_of(whitespace, principal);
            const auto begin = line.find_first_not_of(whitespace, separator);
            if (begin != std::string::npos) {
                const auto end = line.find_first_of(whitespace, begin);
                const auto key = line.substr(begin, end - begin);
                const auto moved = isDefault ? sequenceGrants.end() : sequenceGrants.find(key);
                if (key == newKey || (!isDefault &&
                    (key.rfind(newName + "__", 0) == 0 ||
                     key.rfind("sequence:" + newName + ".", 0) == 0)))
                    throw DbError("42P06", "destination contains privileges for another object");
                if (spaces && (key == oldKey || moved != sequenceGrants.end() ||
                    (!isDefault && key.rfind(oldName + "__", 0) == 0)))
                    throw DbError("0A000", "schema name cannot be represented in stored privileges");
                if (key == oldKey || moved != sequenceGrants.end()) {
                    line.replace(begin, key.size(), key == oldKey ? newKey : moved->second);
                    changed = true;
                }
            }
            content += line;
            if (!input.eof()) content += '\n';
        }
        if (input.bad()) throw DbError("58030", "cannot read schema privileges");
        if (changed) edits.emplace(file, std::move(content));
    }
    return edits;
}

SchemaNamespaceResult renameSchemaNamespace(StorageEngine& engine,
    const std::string& database, const std::string& oldName,
    const std::string& newName, Session* sqlSession) {
    if (!engine.databaseExists(database))
        return {DBStatus::DATABASE_NOT_FOUND, "database does not exist", {}};
    if (!validNamespaceName(oldName) || !validNamespaceName(newName))
        return {DBStatus::INVALID_ARGUMENT, "invalid schema name", {}};
    if (engine.isReadOnly()) throw DbError("25006", "cannot rename a schema in a read-only transaction");
    if (engine.inTransaction() && engine.transactionDatabase() != database)
        throw DbError("25001", "schema rename belongs to another database transaction");

    DdlTransaction transaction(engine, database, sqlSession);
    if (!transaction.enableSnapshotRollback() || !transaction.begin())
        return {DBStatus::IO_ERROR, "schema rename transaction begin failed", {}};
    (void)engine.catalogService().get(database);
    const auto owner = engine.catalogService().acquire(database);
    auto& catalog = *owner;
    const auto schema = catalog.getNamespaceByName(oldName);
    if (!schema)
        return {DBStatus::TABLE_NOT_FOUND, "schema does not exist", {}};
    if (catalog.getNamespaceByName(newName) || engine.schemaExists(database, newName))
        return {DBStatus::TABLE_ALREADY_EXISTS, "destination schema already exists", {}};
    if (newName.rfind("pg_", 0) == 0)
        throw DbError("42939", "schema names beginning with pg_ are reserved");
    if (oldName == "public" || oldName == "information_schema" ||
        oldName.rfind("pg_", 0) == 0 || oldName.find("__") != std::string::npos ||
        newName.find("__") != std::string::npos)
        return {DBStatus::FEATURE_NOT_SUPPORTED, "schema name has a reserved physical layout", {}};
    if (!engine.schemaExists(database, oldName))
        return {DBStatus::CORRUPTED_DATA, "schema marker is missing", {}};

    const auto metadata = catalog.metadataSnapshot(false);
    ViewSourceRenames renames;
    std::map<std::string, std::string> tables, views;
    struct SequenceMove {
        std::string from, to;
        SequenceInfo ownership;
    };
    std::vector<SequenceMove> sequenceMoves;
    std::set<std::string> sequenceStorage;
    std::set<Oid> sequenceOids;
    std::map<std::string, std::string> sequenceGrants;
    std::set<Oid> rowTypes;
    std::set<Oid> materializedViews;
    for (const auto& relation : metadata.relations)
        if (relation.relkind == 'm') materializedViews.insert(relation.oid);
    const auto oldTablePrefix = oldName + "__";
    const auto newTablePrefix = newName + "__";
    const auto oldViewPrefix = oldName + ".";
    const auto newViewPrefix = newName + ".";
    for (const auto& relation : metadata.relations) {
        if (relation.relnamespace != schema->oid) continue;
        switch (relation.relkind) {
            case 'r': case 'p':
                tables.emplace(oldTablePrefix + relation.relname, newTablePrefix + relation.relname);
                break;
            case 'v':
                views.emplace(oldViewPrefix + relation.relname, newViewPrefix + relation.relname);
                break;
            case 'S': {
                SequenceMove plan{sequenceStorageName(oldName, relation.relname),
                    sequenceStorageName(newName, relation.relname), {}};
                if (engine.sequenceExists(database, plan.to))
                    return {DBStatus::TABLE_ALREADY_EXISTS, "destination sequence name is already occupied", {}};
                SequenceInfo info;
                const auto status = engine.getSequenceInfo(database, plan.from, info);
                if (status != DBStatus::OK) return {status, "cannot read schema sequence", {}};
                if (!info.ownedByTable.empty()) {
                    CatalogManager::QualifiedName table;
                    if (!CatalogManager::parseQualifiedName(info.ownedByTable, table) ||
                        (!table.schema.empty() && table.schema != oldName))
                        return {DBStatus::CORRUPTED_DATA, "schema sequence owner is invalid", {}};
                    const auto owner = catalog.getClassByName(table.name, schema->oid);
                    if (!owner || !catalog.getAttribute(owner->oid, info.ownedByColumn))
                        return {DBStatus::CORRUPTED_DATA, "schema sequence owner does not exist", {}};
                    plan.ownership.ownedBySpecified = true;
                    plan.ownership.ownedByTable = storedOwnedTableReference(newName, owner->relname);
                    plan.ownership.ownedByColumn = info.ownedByColumn;
                }
                sequenceStorage.insert(plan.from);
                sequenceOids.insert(relation.oid);
                sequenceGrants.emplace("sequence:" + oldViewPrefix + relation.relname,
                                       "sequence:" + newViewPrefix + relation.relname);
                sequenceGrants.emplace(
                    "sequence:" + SQLParser::quoteIdentifier(oldName) + "." + SQLParser::quoteIdentifier(relation.relname),
                    "sequence:" + SQLParser::quoteIdentifier(newName) + "." + SQLParser::quoteIdentifier(relation.relname));
                sequenceMoves.push_back(std::move(plan));
                continue;
            }
            case 'i': case 'I':
                continue;
            default:
                return {DBStatus::FEATURE_NOT_SUPPORTED, "schema contains an unsupported relation kind", {}};
        }
        renames.emplace(std::make_pair(oldName, relation.relname), std::make_pair(newName, relation.relname));
        if (relation.reltype) rowTypes.insert(relation.reltype);
        if (!materializedViews.empty()) {
            for (const auto& edge : catalog.findAllDependents(PgClassOid_Class, relation.oid))
                if (edge.classid == PgClassOid_Class && materializedViews.count(edge.objid))
                    return {DBStatus::FEATURE_NOT_SUPPORTED, "schema has a dependent materialized view", {}};
        }
    }
    for (const auto& name : engine.getTableNames(database)) {
        if (name.rfind(newTablePrefix, 0) == 0)
            return {DBStatus::TABLE_ALREADY_EXISTS, "destination table prefix is already occupied", {}};
        if (name.rfind(oldTablePrefix, 0) == 0 && !tables.count(name))
            return {DBStatus::FEATURE_NOT_SUPPORTED, "source table prefix contains an unregistered object", {}};
    }
    for (const auto& name : engine.getViewNames(database)) {
        if (name.rfind(newViewPrefix, 0) == 0)
            return {DBStatus::TABLE_ALREADY_EXISTS, "destination view prefix is already occupied", {}};
        if (name.rfind(oldViewPrefix, 0) == 0 && !views.count(name))
            return {DBStatus::FEATURE_NOT_SUPPORTED, "source view prefix contains an unregistered object", {}};
    }
    const auto hasSchemaPrefix = [](const std::vector<std::string>& names,
                                    const std::string& schemaName, const std::string& prefix) {
        return std::any_of(names.begin(), names.end(), [&](const auto& name) {
            CatalogManager::QualifiedName parsed;
            return name.rfind(prefix, 0) == 0 ||
                (CatalogManager::parseQualifiedName(name, parsed, true) && parsed.schema == schemaName);
        });
    };
    std::vector<std::string> shells;
    std::vector<UdtMeta> udts;
    if (loadShellTypes(database, shells) != DBStatus::OK || loadUdtMeta(database, udts) != DBStatus::OK)
        return {DBStatus::IO_ERROR, "cannot read auxiliary type definitions", {}};
    std::vector<std::string> udtNames;
    for (const auto& type : udts) udtNames.push_back(type.name);
    auto otherSequences = engine.getSequenceNames(database);
    otherSequences.erase(std::remove_if(otherSequences.begin(), otherSequences.end(),
        [&](const auto& name) { return sequenceStorage.count(name); }), otherSequences.end());
    const std::vector<std::vector<std::string>> auxiliaryNames{
        engine.getMaterializedViewNames(database), std::move(otherSequences),
        engine.getDomainNames(database), engine.getEnumTypeNames(database),
        engine.getCompositeTypeNames(database), engine.getTVFNames(database),
        std::move(shells), std::move(udtNames)
    };
    const auto collations = engine.getCollationNames(database);
    const auto hasAuxiliary = [&](const std::string& schemaName, const std::string& viewPrefix,
                                  const std::string& tablePrefix) {
        return !engine.getUDFNames(database, schemaName).empty() ||
            !engine.getProcedureNames(database, schemaName).empty() ||
            hasSchemaPrefix(collations, schemaName, tablePrefix) ||
            std::any_of(auxiliaryNames.begin(), auxiliaryNames.end(), [&](const auto& names) {
                return hasSchemaPrefix(names, schemaName, viewPrefix);
            });
    };
    if (hasAuxiliary(newName, newViewPrefix, newTablePrefix))
        return {DBStatus::TABLE_ALREADY_EXISTS, "destination contains another object's metadata", {}};
    if (hasAuxiliary(oldName, oldViewPrefix, oldTablePrefix) ||
        std::any_of(metadata.types.begin(), metadata.types.end(), [&](const auto& type) {
            return type.typnamespace == schema->oid && !rowTypes.count(type.oid) &&
                !rowTypes.count(type.typelem);
        }) || std::any_of(metadata.routines.begin(), metadata.routines.end(),
            [&](const auto& routine) { return routine.pronamespace == schema->oid; }))
        return {DBStatus::FEATURE_NOT_SUPPORTED, "schema contains unsupported auxiliary objects", {}};

    const auto grants = planSchemaRenameGrants(engine, database, oldName, newName, sequenceGrants);
    const auto sequenceDefaults = planLegacySequenceDefaults(engine, catalog, database, sequenceOids);
    auto viewPlans = planViewSourceRenames(engine, catalog, database, renames, sequenceOids);
    std::map<std::string, std::string> viewDefinitions;
    for (const auto& [from, _] : views) {
        auto definition = engine.getViewSQL(database, from);
        if (definition.empty())
            return {DBStatus::CORRUPTED_DATA, "schema view definition is missing", {}};
        viewDefinitions.emplace(from, std::move(definition));
    }

    transaction.markSnapshotDirty();
    const auto marker = engine.createSchemaMarker(database, newName);
    if (marker != DBStatus::OK) return {marker, "cannot publish destination schema marker", {}};
    for (const auto& [file, content] : grants)
        if (!index_file::writeAtomically(file, content))
            return {DBStatus::IO_ERROR, "cannot publish schema privileges", {}};
    for (const auto& [from, to] : tables) {
        const auto status = engine.alterTableRenameTable(database, from, to);
        if (status != DBStatus::OK) return {status, "cannot rename schema table", {}};
        transaction.recordUpdate(DdlObjectKind::Table, from, to);
    }
    for (const auto& sequence : sequenceMoves) {
        auto status = engine.renameSequence(database, sequence.from, sequence.to);
        if (status != DBStatus::OK) return {status, "cannot rename schema sequence", {}};
        if (sequence.ownership.ownedBySpecified) {
            status = engine.alterSequence(database, sequence.to, sequence.ownership);
            if (status != DBStatus::OK)
                return {status, "cannot update schema sequence ownership", {}};
        }
        transaction.recordUpdate(DdlObjectKind::Sequence, sequence.from, sequence.to);
    }
    for (const auto& value : sequenceDefaults) {
        const auto moved = tables.find(value.table);
        const auto& table = moved == tables.end() ? value.table : moved->second;
        const auto status = engine.alterTableSetDefault(database, table, value.column, value.definition);
        if (status != DBStatus::OK)
            return {status, "cannot update stored sequence default", {}};
    }
    for (const auto& [from, to] : views) {
        auto status = engine.createView(database, to, viewDefinitions.at(from));
        if (status != DBStatus::OK) return {status, "cannot publish moved view definition", {}};
        status = engine.dropView(database, from);
        if (status != DBStatus::OK) return {status, "cannot remove previous view definition", {}};
        transaction.recordUpdate(DdlObjectKind::View, from, to);
    }
    const auto removed = engine.dropSchemaMarker(database, oldName);
    if (removed != DBStatus::OK) return {removed, "cannot remove previous schema marker", {}};
    if (!catalog.renameNamespace(schema->oid, newName) || !catalog.persistAll())
        return {DBStatus::IO_ERROR, "cannot publish schema catalog", {}};
    for (auto& plan : viewPlans) {
        const auto renamed = views.find(plan.name);
        if (renamed != views.end()) plan.name = renamed->second;
    }
    publishDependentViewRenames(catalog, database, viewPlans, transaction, engine);
    transaction.recordUpdate(DdlObjectKind::Schema, oldName, newName);
    if (!transaction.commit()) return {DBStatus::IO_ERROR, "cannot commit schema rename", {}};
    return {};
}

static void dropColumnDependentViews(
    CatalogManager& catalog, const std::string& database, Oid relation,
    int32_t attribute, bool cascade, DdlTransaction& transaction) {
    std::map<Oid, ViewRelationDependencies> graph;
    for (const auto& view : catalog.listClasses()) {
        if (view.relkind != 'v') continue;
        // These catalog views have compiled sources and no stored user query.
        if (information_schema::matches(catalog, view)) continue;
        if (view.relnamespace == 11 &&
            (view.relname == "pg_stats" || view.relname == roles_catalog::name ||
             view.relname == publication_tables::name || view.relname == sequence_view::name)) continue;
        auto& dependencies = graph[view.oid];
        bool hasColumnIdentity = false;
        for (const auto& dependency : catalog.findDepends(PgClassOid_Class, view.oid)) {
            if (dependency.refclassid != PgClassOid_Class) continue;
            dependencies.emplace(dependency.refobjid, dependency.refobjsubid);
            hasColumnIdentity |= dependency.refobjsubid > 0;
        }
        if (hasColumnIdentity) continue;
        // Older CREATE VIEW persisted only a guessed whole-table edge (or
        // none for complex queries). Recover valid old definitions purely,
        // without executing data, publishing repairs on RESTRICT or treating
        // every column of a referenced table as used.
        std::string name, error;
        if (!catalogViewStorageName(catalog, view, name, error))
            throw DbError("XX001", error);
        const auto sql = viewDefinitionQuery(g_engine.getViewSQL(database, name));
        if (sql.empty()) throw DbError("XX001", "legacy view definition is missing");
        auto prepared = g_engine.prepareBoundQuery(database, sql, {}, true);
        if (view.relnatts > 0 && prepared.output.size() != static_cast<size_t>(view.relnatts)) {
            // An old SELECT * has a persisted output contract even though
            // its old dependency rows omitted the expanded column identities.
            // A later ADD must not turn that star into a dependency on the
            // appended column. Recover only an unambiguous, matching prefix
            // of one real source; never guess a join's historic expansion.
            const auto* select = dynamic_cast<const SelectStmt*>(prepared.ast.get());
            const auto* input = select ? select->fromClause.get() : nullptr;
            const Expr* target = select && select->selectList.size() == 1
                ? select->selectList.front().expr.get() : nullptr;
            const auto* literal = dynamic_cast<const LiteralExpr*>(target);
            const auto* qualified = dynamic_cast<const ColumnRefExpr*>(target);
            const bool star = (literal && literal->value == "*") ||
                (qualified && qualified->isWildcard);
            const PreparedQuery::SourceRange* source = nullptr;
            for (const auto& range : prepared.sourceRanges)
                if (range.source == input && !range.relationName.empty() && !range.cteStatement)
                    source = &range;
            const auto previous = catalog.findAttributesByNum(view.oid);
            const size_t width = static_cast<size_t>(view.relnatts);
            bool prefix = star && input && input->type == FromItem::Type::Table &&
                source && previous.size() == width && source->columns.size() > width;
            for (size_t column = 0; prefix && column < width; ++column) {
                const auto& field = source->columns[column];
                const bool array = field.type.size() >= 2 &&
                    field.type.compare(field.type.size() - 2, 2, "[]") == 0;
                prefix = previous[column].attnum == static_cast<int16_t>(column + 1) &&
                    previous[column].attname == field.name &&
                    viewOutputTypeOid(catalog, previous[column].atttypid,
                        previous[column].attndims > 0) ==
                    viewOutputTypeOid(catalog, field.typeOid, array) &&
                    previous[column].atttypmod == field.typeMod;
            }
            if (!prefix)
                throw DbError("0A000", "legacy view output changed; exact dependencies require view replacement");
            const std::string spelling = input->tableName;
            QueryRelationMetadata frozen{source->relationSchema, source->relationName,
                source->columns, {}};
            frozen.columns.resize(width);
            prepared = g_engine.prepareBoundQuery(database, sql, {}, true,
                [&](const std::string& requested) -> std::optional<QueryRelationMetadata> {
                    return requested == spelling ? std::optional<QueryRelationMetadata>(frozen) : std::nullopt;
                });
        }
        dependencies = boundViewRelationDependencies(catalog, database, prepared);
    }
    std::set<Oid> affected;
    for (const auto& view : graph)
        if (view.second.count({relation, attribute})) affected.insert(view.first);
    if (affected.empty()) return;
    if (!cascade)
        throw DbError("2BP01", "cannot drop column because a view depends on it");

    // Include legacy complex views whose old catalog had no parent edge.
    // Plans stay local until the complete closure/physical worklist is valid.
    bool changed;
    do {
        changed = false;
        for (const auto& view : graph) {
            if (affected.count(view.first)) continue;
            for (const auto& dependency : view.second)
                if (affected.count(dependency.first)) {
                    affected.insert(view.first); changed = true; break;
                }
        }
    } while (changed);
    CatalogManager::DropPlan plan;
    std::set<std::pair<Oid, Oid>> planned;
    std::set<Oid> visiting, visited;
    std::function<void(Oid)> visit = [&](Oid view) {
        if (visited.count(view)) return;
        if (!visiting.insert(view).second)
            throw DbError("2BP01", "view dependency cycle prevents column removal");
        for (Oid dependent : affected)
            for (const auto& edge : graph.at(dependent))
                if (edge.first == view) { visit(dependent); break; }
        const auto childPlan = catalog.planDrop(
            PgClassOid_Class, view, CatalogManager::DropBehavior::Cascade);
        if (!childPlan.ok()) throw DbError("2BP01", childPlan.error);
        for (const auto& object : childPlan.objectsToDrop)
            if (planned.insert(object).second) plan.objectsToDrop.push_back(object);
        visiting.erase(view); visited.insert(view);
    };
    for (Oid view : affected) visit(view);
    std::vector<PhysicalCascadeAction> actions;
    std::string error;
    if (!buildPhysicalCascadeActions(
            catalog, g_engine, database, INVALID_OID, plan, actions, error))
        throw DbError("XX001", error);
    transaction.markSnapshotDirty();
    for (const auto& action : actions)
        if (!dropPhysicalCascadeAction(g_engine, database, action))
            throw DbError("58030", "dependent view physical removal failed");
    if (!catalog.applyDropPlan(plan, &error) || !catalog.persistAll())
        throw DbError("58030", "dependent view catalog removal failed: " + error);
}

// ----------------------------------------------------------------------------
// CREATE VIEW
// ----------------------------------------------------------------------------

bool DdlExecutor::executeCreateView(const CreateViewStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }

    std::string viewname = stmt->viewName;
    std::string viewSql = stmt->selectSql;
    CatalogManager::QualifiedName qualifiedName;
    if (!CatalogManager::parseQualifiedName(viewname, qualifiedName, true) ||
        qualifiedName.name.empty()) {
        std::cout << "ERROR: invalid view name \"" << viewname << "\""
                  << std::endl;
        return true;
    }
    std::string schemaName = qualifiedName.schema;
    const auto ownTempSchema = sessionTempSchemaName(s);
    const bool temporary = stmt->temp || schemaName == "pg_temp" || schemaName == ownTempSchema;
    if (temporary) {
        if (!schemaName.empty() && schemaName != "pg_temp" && schemaName != ownTempSchema) {
            if (!g_engine.schemaExists(s.currentDB, schemaName))
                throw DbError("3F000", "schema does not exist: " + schemaName);
            throw DbError("42P16", "cannot create temporary relation in non-temporary schema");
        }
        g_engine.noteTemporaryObjectAccess(s.currentDB);
        schemaName = ownTempSchema;
    } else if (schemaName.empty()) {
        std::vector<std::string> searchPath;
        std::string canonicalSearchPath;
        if (!dbms::parseSessionSearchPath(
                s.searchPath, searchPath, canonicalSearchPath)) {
            searchPath = {"public"};
        }
        for (const auto& rawSchema : searchPath) {
            const std::string candidate =
                dbms::expandSessionSearchPathEntry(rawSchema, s.effectiveUser());
            if (candidate == "pg_catalog" || candidate == "pg_temp" ||
                candidate.rfind("pg_temp_", 0) == 0 ||
                (candidate != information_schema::schema && !g_engine.schemaExists(s.currentDB, candidate))) {
                continue;
            }
            schemaName = candidate;
            break;
        }
        if (schemaName.empty()) {
            std::cout << "ERROR: no schema has been selected to create in "
                         "(SQLSTATE 3F000)" << std::endl;
            return true;
        }
    }
    viewname = schemaName == "public" ? qualifiedName.name
                                         : schemaName + "." + qualifiedName.name;
    if (schemaName == information_schema::schema && information_schema::compiledView(qualifiedName.name)) {
        if (stmt->replace)
            std::cout << "ERROR: cannot replace a system view (SQLSTATE 2BP01)" << std::endl;
        else
            std::cout << "ERROR: relation \"" << viewname << "\" already exists (SQLSTATE 42P07)" << std::endl;
        return true;
    }
    if (!temporary && !g_engine.schemaExists(s.currentDB, schemaName)) {
        std::cout << "ERROR: schema \"" << schemaName
                  << "\" does not exist (SQLSTATE 3F000)" << std::endl;
        return true;
    }
    if (viewSql.empty()) {
        std::cout << "CREATE VIEW requires AS SELECT" << std::endl;
        return true;
    }

    // Detect base table for simple updatable views.
    std::string baseTable;
    std::string lview = toLower(viewSql);
    if (lview.substr(0, 6) == "select") {
        size_t fromPos = lview.find(" from ");
        if (fromPos != std::string::npos) {
            size_t wherePos = lview.find(" where ", fromPos);
            size_t orderPos = lview.find(" order by ", fromPos);
            size_t groupPos = lview.find(" group by ", fromPos);
            size_t endPos = std::min(wherePos != std::string::npos ? wherePos : viewSql.size(),
                                     std::min(orderPos != std::string::npos ? orderPos : viewSql.size(),
                                              groupPos != std::string::npos ? groupPos : viewSql.size()));
            std::string tablePart = trim(viewSql.substr(fromPos + 6, endPos - fromPos - 6));
            if (tablePart.find(' ') == std::string::npos && tablePart.find(',') == std::string::npos) {
                baseTable = tablePart;
            }
        }
    }

    const std::string physicalRelationName = schemaName == "public"
        ? qualifiedName.name
        : schemaName + "__" + qualifiedName.name;
    if (g_engine.tableExists(s.currentDB, physicalRelationName) ||
        g_engine.isMaterializedView(s.currentDB, viewname)) {
        if (stmt->replace) {
            std::cout << "ERROR: \"" << viewname
                      << "\" is not a view (SQLSTATE 42809)"
                      << std::endl;
        } else {
            std::cout << "ERROR: relation \"" << viewname
                      << "\" already exists (SQLSTATE 42P07)"
                      << std::endl;
        }
        return true;
    }

    if (!baseTable.empty()) {
        const auto resolvedBaseTable = resolveTableName(s, baseTable);
        if (!g_engine.tableExists(s.currentDB, resolvedBaseTable) &&
            !g_engine.viewExists(s.currentDB, baseTable) &&
            !g_engine.isMaterializedView(s.currentDB, baseTable)) {
            // A compiled catalog is a valid read source without a heap or
            // stored .view file. Whole-query binding below owns existence
            // validation; this heuristic only identifies a writable base.
            baseTable.clear();
        }
    }

    // A view's output contract comes from whole-query binding, not a first
    // row or textual projection guesses. This is pure even for empty input,
    // expressions, constants and volatile routines.
    QueryRowDescriptor output;
    ViewRelationDependencies viewDependencies;
    std::string checkOption = stmt->checkOption;
    try {
        auto prepared = g_engine.prepareBoundQuery(s.currentDB, viewSql, {}, true);
        if (!dynamic_cast<const SelectStmt*>(prepared.ast.get()))
            throw DbError("42601", "CREATE VIEW requires a query");
        auto& catalog = g_engine.catalogService().get(s.currentDB);
        const auto* view = dynamic_cast<const CreateViewWithOptionsStmt*>(stmt);
        if (!checkOption.empty() || (view && std::any_of(view->options.begin(), view->options.end(),
            [](const auto& option) { return option.name == "check_option"; })))
            requireCheckableView(catalog, prepared);
        if (view && !view->options.empty()) {
            auto options = view->options;
            if (!checkOption.empty()) options.push_back({{}, "check_option", checkOption});
            checkOption = viewCheckOptionChange(options, false, true).value_or(std::string{});
        }
        std::optional<CatalogManager::MetadataSnapshot> sequenceMetadata;
        if (mayReferenceSequence(viewSql)) sequenceMetadata = catalog.metadataSnapshot(false);
        ExprEvaluator resolver;
        resolver.setCurrentDB(s.currentDB);
        std::map<ViewEditSpan, std::string> sequenceEdits;
        std::set<Oid> sequenceDependencies;
        viewDependencies = boundViewRelationDependencies(catalog, s.currentDB, prepared,
            {}, g_engine, [&](const FunctionCallExpr& call) {
                if (!sequenceMetadata) return;
                const auto reference = inspectViewSequenceArgument(
                    call, g_engine, resolver, *sequenceMetadata, s.currentDB, true);
                if (!reference) return;
                sequenceDependencies.insert(reference->oid);
                if (reference->byName)
                    sequenceEdits.emplace(reference->span, storedSequenceArgument(reference->oid));
            });
        for (const auto sequence : sequenceDependencies) viewDependencies.emplace(sequence, 0);
        viewSql = qualifyViewSources(prepared, std::move(sequenceEdits));
        output = std::move(prepared.output);
        if (stmt->columnNames.size() > output.size())
            throw DbError("42601", "CREATE VIEW has more column names than columns");
        for (size_t column = 0; column < stmt->columnNames.size(); ++column) {
            CatalogManager::QualifiedName name;
            if (!CatalogManager::parseQualifiedName(stmt->columnNames[column], name, true) ||
                !name.schema.empty() || name.name.empty())
                throw DbError("42601", "invalid view column name");
            output[column].name = std::move(name.name);
        }
    } catch (const DbError& error) {
        std::cout << "CREATE VIEW: " << error.what() << std::endl;
        return true;
    }

    std::string storeSql = viewSql;
    if (!baseTable.empty() || !checkOption.empty()) storeSql += "\nBASE_TABLE:" + baseTable + "\n";
    if (!checkOption.empty()) storeSql += "WITH_CHECK_OPTION:" + checkOption + "\n";

    CatalogManager* catalog = nullptr;
    Oid existingViewOid = INVALID_OID;
    std::vector<PgAttributeRow> outputAttributes;
    try {
        catalog = &g_engine.catalogService().get(s.currentDB);
        outputAttributes = viewCatalogAttributes(*catalog, output);
        if (temporary && !catalog->getTempNamespace(s.pid)) {
            txn.markSnapshotDirty();
            catalog->createTempNamespace(s.pid);
        }
        const auto viewNamespace =
            catalog->getNamespaceByName(schemaName);
        if (!viewNamespace) {
            throw std::runtime_error("view schema has no catalog entry");
        }
        const auto existing = catalog->getClassByName(
            qualifiedName.name, viewNamespace->oid);
        if (existing) {
            if (existing->relkind != 'v') {
                if (stmt->replace) {
                    std::cout << "ERROR: \"" << viewname
                              << "\" is not a view (SQLSTATE 42809)"
                              << std::endl;
                } else {
                    std::cout << "ERROR: relation \"" << viewname
                              << "\" already exists (SQLSTATE 42P07)"
                              << std::endl;
                }
                return true;
            }
            if (!stmt->replace) {
                std::cout << "ERROR: relation \"" << viewname
                          << "\" already exists (SQLSTATE 42P07)"
                          << std::endl;
                return true;
            }
            existingViewOid = existing->oid;
            auto previous = catalog->findAttributesByNum(existingViewOid);
            if (previous.empty() && existing->relnatts == 0) {
                // Older expression/constant views could have no registered
                // descriptor. Recover their existing contract read-only;
                // never accept an incompatible replacement just for that.
                const auto oldQuery = g_engine.prepareBoundQuery(
                    s.currentDB, g_engine.getViewSQL(s.currentDB, viewname), {}, true);
                previous = viewCatalogAttributes(*catalog, oldQuery.output);
            } else if (previous.size() != static_cast<size_t>(existing->relnatts)) {
                throw DbError("XX001", "view catalog descriptor is incomplete");
            }
            validateViewReplacement(*catalog, previous, outputAttributes);
        }
        if (!existing && stmt->replace && g_engine.viewExists(s.currentDB, viewname)) {
            const auto oldQuery = g_engine.prepareBoundQuery(
                s.currentDB, g_engine.getViewSQL(s.currentDB, viewname), {}, true);
            validateViewReplacement(
                *catalog, viewCatalogAttributes(*catalog, oldQuery.output), outputAttributes);
        }
    } catch (const std::exception& error) {
        std::cout << "CREATE VIEW: catalog lookup failed: "
                  << error.what() << std::endl;
        return true;
    }

    const bool physicalViewExisted =
        g_engine.viewExists(s.currentDB, viewname);
    txn.markSnapshotDirty();
    if (stmt->replace && physicalViewExisted) {
        const DBStatus dropStatus =
            g_engine.dropView(s.currentDB, viewname);
        if (dropStatus != DBStatus::OK) {
            std::cout << "CREATE OR REPLACE VIEW: old definition removal failed"
                      << std::endl;
            return true;
        }
    }
    DBStatus res = g_engine.createView(s.currentDB, viewname, storeSql);
    if (res == DBStatus::TABLE_ALREADY_EXISTS) {
        std::cout << "ERROR: relation \"" << viewname
                  << "\" already exists (SQLSTATE 42P07)" << std::endl;
        return true;
    }
    if (res != DBStatus::OK) {
        std::cout << "CREATE VIEW failed (SQLSTATE "
                  << sqlstateForDBStatus(res) << ")" << std::endl;
        return true;
    }

    try {
        const Oid viewOid = registerViewInCatalog(
            *catalog, std::move(outputAttributes), schemaName, qualifiedName.name,
            effectiveSessionRole(s), temporary, existingViewOid);

        // CREATE OR REPLACE changes the referenced relation set. Preserve
        // the namespace dependency installed by createClass(), but remove
        // the old relation dependencies before publishing the new one.
        for (const auto& dependency :
             catalog->findDepends(PgClassOid_Class, viewOid)) {
            if (dependency.refclassid != PgClassOid_Class) continue;
            catalog->removeDepend(
                dependency.classid, dependency.objid, dependency.objsubid,
                dependency.refclassid, dependency.refobjid,
                dependency.refobjsubid);
        }
        for (const auto& referenced : viewDependencies) {
            if (referenced.first != viewOid) {
                PgDependRow dependency;
                dependency.classid = PgClassOid_Class;
                dependency.objid = viewOid;
                dependency.objsubid = 0;
                dependency.refclassid = PgClassOid_Class;
                dependency.refobjid = referenced.first;
                dependency.refobjsubid = referenced.second;
                dependency.deptype = 'n';
                catalog->addDepend(dependency);
            }
        }
        if (!catalog->persistAll()) {
            throw std::runtime_error("cannot persist view catalog");
        }
    } catch (const std::exception& error) {
        std::cout << "CREATE VIEW: catalog registration failed: "
                  << error.what() << std::endl;
        return true;
    }

    if (stmt->replace &&
        (physicalViewExisted || existingViewOid != INVALID_OID)) {
        txn.recordUpdate(DdlObjectKind::View, viewname);
    } else {
        txn.recordCreate(DdlObjectKind::View, viewname);
    }
    if (!txn.commit()) return true;
    if (temporary) s.tempNamespaceCreated = true;
    std::cout << "CREATE VIEW succeeded"
              << (baseTable.empty() ? "" : " (updatable)")
              << (checkOption.empty() ? "" : " [with check option " + checkOption + "]")
              << std::endl;
    return false;
}

// ----------------------------------------------------------------------------
// ALTER VIEW
// ----------------------------------------------------------------------------

bool DdlExecutor::executeAlterView(const AlterObjectStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkDB(s)) return true;
    try {
        CatalogManager::QualifiedName requested;
        if (stmt->only || !CatalogManager::parseQualifiedName(stmt->objectName, requested))
            throw DbError("42601", "invalid ALTER VIEW source name");
        const auto* optionChange = dynamic_cast<const AlterViewOptionsStmt*>(stmt);
        const auto tokens = SQLParser::tokenize(stmt->subCommand);
        if (tokens.empty() && !optionChange)
            throw DbError("42601", "ALTER VIEW requires a subcommand");
        const bool move = tokens.size() > 1 && toLower(tokens[0]) == "set" &&
            toLower(tokens[1]) == "schema";
        const bool rename = tokens.size() > 1 && toLower(tokens[0]) == "rename" &&
            toLower(tokens[1]) == "to";
        const bool renameColumn = tokens.size() == 5 && toLower(tokens[0]) == "rename" &&
            toLower(tokens[1]) == "column" && toLower(tokens[3]) == "to";
        if (!move && !rename && !renameColumn && !optionChange)
            throw DbError("0A000", "unsupported ALTER VIEW subcommand");
        CatalogManager::QualifiedName destination, oldColumn;
        if (!optionChange && ((!renameColumn && tokens.size() != 3) ||
            !CatalogManager::parseQualifiedName(tokens.back(), destination) ||
            !destination.schema.empty()))
            throw DbError("42601", "ALTER VIEW requires an unqualified destination name");
        if (renameColumn && (!CatalogManager::parseQualifiedName(tokens[2], oldColumn) ||
            !oldColumn.schema.empty()))
            throw DbError("42601", "ALTER VIEW requires an unqualified column name");

        const std::string schema = requested.schema == "pg_temp"
            ? activeTemporarySchema(&s) : requested.schema;
        const bool admin = sessionIsAdmin(s);
        const auto actor = effectiveSessionRole(s);
        const auto owns = [&](Oid ownerOid) {
            const auto owner = authCatalog().getAuthId(ownerOid);
            return owner && (actor == owner->rolname || userHasRole(actor, owner->rolname));
        };
        const auto schemaDenied = [](const std::string& name) {
            return DbError("42501", "permission denied for schema " + name);
        };
        const auto hasSchemaGrant = [&](const PgNamespaceRow& space, bool requireCreate) {
            const auto key = "schema:" + space.nspname;
            // Legacy permission files share table and schema spellings.
            // A table owner or table grant cannot authorize a schema change.
            if (g_engine.tableExists(s.currentDB, key)) return false;
            const auto grants = g_engine.getUserPermissions(s.currentDB, key, actor);
            return std::find(grants.begin(), grants.end(), "all") != grants.end() ||
                (!requireCreate && std::find(grants.begin(), grants.end(), "usage") != grants.end());
        };
        const auto canUse = [&](const PgNamespaceRow& space) {
            return admin || space.nspname == "public" || space.nspname == "pg_catalog" ||
                space.nspname == activeTemporarySchema(&s) || owns(space.nspowner) ||
                hasSchemaGrant(space, false);
        };
        const auto resolve = [&](CatalogManager& catalog) -> std::optional<PgClassRow> {
            if (requested.schema.empty()) {
                auto path = effectiveRelationSearchPath(&s);
                if (!admin) {
                    path.erase(std::remove_if(path.begin(), path.end(), [&](const std::string& name) {
                        const auto space = catalog.getNamespaceByName(name);
                        return !space || !canUse(*space);
                    }), path.end());
                }
                return catalog.resolveRelationSnapshot(stmt->objectName, path);
            }
            const auto space = catalog.getNamespaceByName(schema);
            if (space) {
                if (!canUse(*space)) throw schemaDenied(space->nspname);
                return catalog.getClassByName(requested.name, space->oid);
            }
            if (!stmt->ifExists)
                throw DbError("3F000", "schema \"" + requested.schema + "\" does not exist");
            return std::nullopt;
        };
        const auto skipMissing = [&]() {
            emitNotice("relation \"" + requested.name + "\" does not exist, skipping");
            return false;
        };
        // A missing IF EXISTS target can be skipped at lookup time. A
        // surviving target is resolved again under exclusive DDL ownership.
        if (stmt->ifExists &&
            !resolve(g_engine.catalogService().get(s.currentDB))) return skipMissing();

        const bool standalone = !g_engine.inTransaction();
        DdlTransaction txn(s);
        txn.enableSnapshotRollback();
        if (!txn.begin(DdlTransaction::SnapshotTiming::BeforeChange))
            throw DbError("58030", "could not start ALTER VIEW");
        auto& catalog = g_engine.catalogService().get(s.currentDB);
        const auto relation = resolve(catalog);
        if (!relation) {
            if (!stmt->ifExists)
                throw DbError("42P01", "relation \"" + stmt->objectName + "\" does not exist");
            if (!txn.commit()) return true;
            return skipMissing();
        }
        if (relation->relkind != 'v')
            throw DbError("42809", "\"" + requested.name + "\" is not a view");
        if (!admin && !owns(relation->relowner))
            throw DbError("42501", "must be owner of view " + requested.name);

        const auto space = catalog.getNamespace(relation->relnamespace);
        if (!space) throw DbError("XX001", "view namespace is missing");
        if (space->nspname == "pg_catalog" || information_schema::matches(catalog, *relation))
            throw DbError("42501", "permission denied: cannot change a system view");

        if (optionChange) {
            std::string view, error;
            if (!catalogViewStorageName(catalog, *relation, view, error))
                throw DbError("XX001", error);
            if (space->nspname == "public" && !g_engine.viewExists(s.currentDB, view) &&
                g_engine.viewExists(s.currentDB, "public." + view))
                view = "public." + view;
            std::string definition;
            std::optional<std::string> option;
            bool checked = false;
            for (const auto& change : optionChange->changes) {
                auto value = viewCheckOptionChange(change.options, change.reset, false);
                if (!value) continue;
                if (definition.empty()) {
                    definition = g_engine.getViewSQL(s.currentDB, view);
                    if (definition.empty()) throw DbError("58030", "could not read view definition");
                }
                if (!value->empty() && !checked) {
                    auto query = g_engine.prepareBoundQuery(
                        s.currentDB, viewDefinitionQuery(definition), {}, true);
                    requireCheckableView(catalog, query);
                    checked = true;
                }
                option = std::move(value);
            }
            if (!option) return !txn.commit();
            const auto previous = storedViewCheckOptionOffset(definition);
            if (previous == std::string::npos && option->empty()) return !txn.commit();
            auto updated = definition.substr(0, previous);
            if (updated.empty()) throw DbError("XX001", "view definition has no query");
            if (!option->empty() && viewDefinitionQuery(updated) == updated) {
                if (updated.back() != '\n') updated += '\n';
                updated += "BASE_TABLE:\n";
            }
            if (updated.back() != '\n') updated += '\n';
            if (!option->empty()) updated += "WITH_CHECK_OPTION:" + *option + "\n";
            if (definition == updated) return !txn.commit();

            if (!standalone || !g_engine.prepareViewChangeUndo(
                    s.currentDB, {view}, StorageEngine::ViewChange::Rename)) {
                if (!txn.prepareSnapshot())
                    throw DbError("58030", "could not save files before changing view options");
                txn.markSnapshotDirty();
            }
            if (!index_file::writeAtomically(g_engine.viewPath(s.currentDB, view), updated))
                throw DbError("58030", "could not save view options");
            txn.recordUpdate(DdlObjectKind::View, view);
            if (!txn.commit()) throw DbError("58030", "could not commit ALTER VIEW");
            return false;
        }

        if (renameColumn) {
            const auto attribute = catalog.getAttribute(relation->oid, oldColumn.name);
            if (!attribute || attribute->attisdropped || attribute->attnum <= 0)
                throw DbError("42703", "column \"" + oldColumn.name + "\" does not exist");
            if (catalog.getAttribute(relation->oid, destination.name))
                throw DbError("42701", "column \"" + destination.name + "\" of relation \"" +
                                      relation->relname + "\" already exists");

            std::string view, error;
            if (!catalogViewStorageName(catalog, *relation, view, error))
                throw DbError("XX001", error);
            const auto plans = planDependentViewRenames(catalog, s.currentDB, *relation, *attribute, destination.name);
            bool scopedUndo = false;
            if (standalone) {
                std::vector<std::string> changedViews;
                for (const auto& plan : plans)
                    if (plan.changed) changedViews.push_back(plan.name);
                scopedUndo = g_engine.prepareViewChangeUndo(s.currentDB, changedViews, StorageEngine::ViewChange::RenameColumn);
            }
            if (!scopedUndo) {
                if (!txn.prepareSnapshot())
                    throw DbError("58030", "could not save files before renaming view column");
                txn.markSnapshotDirty();
            }
            if (!catalog.renameAttribute(relation->oid, oldColumn.name, destination.name) ||
                !(scopedUndo ? catalog.persistViewAttributes() : catalog.persistAll()))
                throw DbError("58030", "could not save view column name");
            publishDependentViewRenames(catalog, s.currentDB, plans, txn);
            txn.recordUpdate(DdlObjectKind::View, view);
            if (!txn.commit()) throw DbError("58030", "could not commit ALTER VIEW");
            return false;
        }

        auto target = space;
        if (move) {
            const auto temporary = [](const std::string& name) {
                return name == "pg_temp" || name.rfind("pg_temp_", 0) == 0;
            };
            if (destination.name == "pg_temp")
                throw DbError("0A000", "cannot move objects into or out of temporary schemas");
            target = catalog.getNamespaceByName(destination.name);
            if (!target)
                throw DbError("3F000", "schema \"" + destination.name + "\" does not exist");
            if (temporary(space->nspname) || temporary(target->nspname))
                throw DbError("0A000", "cannot move objects into or out of temporary schemas");
            if (space->nspname == "pg_toast" || target->nspname == "pg_toast")
                throw DbError("0A000", "cannot move objects into or out of TOAST schema");
            if (target->nspname == "pg_catalog" || relation->reltype != INVALID_OID)
                throw DbError("0A000", "moving this kind of view is not supported");
        }
        // The current schema grant model stores CREATE in its ALL grant.
        if (!admin && !owns(target->nspowner) && !hasSchemaGrant(*target, true))
            throw schemaDenied(target->nspname);
        if (move && space->oid == target->oid) return !txn.commit();

        const auto& newName = move ? relation->relname : destination.name;
        const auto nameCollision = [&]() {
            return DbError("42P07", "relation \"" + newName + "\" already exists");
        };
        if (catalog.getClassByName(newName, target->oid)) throw nameCollision();
        if (catalog.getTypeByName(newName, target->oid))
            throw DbError("42710", "type \"" + newName + "\" already exists");

        const auto prefix = space->nspname == "public" ? std::string{} : space->nspname + ".";
        std::string from = prefix + relation->relname;
        if (prefix.empty() && !g_engine.viewExists(s.currentDB, from) &&
            g_engine.viewExists(s.currentDB, "public." + from)) from = "public." + from;
        const bool targetIsPublic = target->nspname == "public";
        const auto to = targetIsPublic ? newName : target->nspname + "." + newName;
        const auto tableName = targetIsPublic ? newName : target->nspname + "__" + newName;
        if (g_engine.tableExists(s.currentDB, tableName) || g_engine.isMaterializedView(s.currentDB, to) ||
            (targetIsPublic && g_engine.viewExists(s.currentDB, "public." + newName)))
            throw nameCollision();
        auto plans = planViewSourceRename(catalog, s.currentDB, space->nspname,
                                         relation->relname, target->nspname, newName);
        const auto definition = move ? pinMovedViewWriteTarget(catalog, s.currentDB, relation->oid, from)
                                     : std::nullopt;
        bool scopedUndo = false;
        const auto status = g_engine.renameView(s.currentDB, from, to, [&](bool changeTriggers) {
            if (standalone) {
                std::vector<std::string> changedViews{from, to};
                for (const auto& plan : plans) {
                    if (plan.changed) changedViews.push_back(plan.name);
                }
                scopedUndo = g_engine.prepareViewChangeUndo(s.currentDB, changedViews,
                    move ? StorageEngine::ViewChange::Move : StorageEngine::ViewChange::Rename, changeTriggers);
                if (scopedUndo) return;
            }
            if (!txn.prepareSnapshot())
                throw DbError("58030", "could not save files before renaming view");
            txn.markSnapshotDirty();
        });
        if (status == DBStatus::TABLE_ALREADY_EXISTS) throw nameCollision();
        if (status != DBStatus::OK)
            throw DbError(sqlstateForDBStatus(status), "could not rename view definition");
        if (definition && !index_file::writeAtomically(g_engine.viewPath(s.currentDB, to), *definition))
            throw DbError("58030", "could not save the moved view's write target");
        if (move) {
            auto moved = *relation;
            moved.relnamespace = target->oid;
            if (!catalog.updateClass(moved.oid, moved))
                throw DbError("XX001", "moved view is missing from the catalog");
            catalog.removeDepend(PgClassOid_Class, moved.oid, 0,
                                 PgClassOid_Namespace, space->oid, 0);
            PgDependRow edge;
            edge.classid = PgClassOid_Class;
            edge.objid = moved.oid;
            edge.refclassid = PgClassOid_Namespace;
            edge.refobjid = target->oid;
            edge.deptype = 'n';
            catalog.addDepend(edge);
        } else if (!catalog.renameClass(relation->oid, newName)) {
            throw DbError("XX001", "renamed view is missing from the catalog");
        }
        if (!(scopedUndo ? catalog.persistViewRelations(move) : catalog.persistAll()))
            throw DbError("58030", "could not save renamed view in the catalog");
        publishDependentViewRenames(catalog, s.currentDB, plans, txn);
        txn.recordUpdate(DdlObjectKind::View, from, to);
        if (txn.commit()) return false;
        if (scopedUndo) throw DbError("58030", "could not commit ALTER VIEW");
        return true;
    } catch (const DbError& error) {
        std::cout << "ERROR: " << error.what() << std::endl;
        return true;
    }
}

// ----------------------------------------------------------------------------
// DROP VIEW
// ----------------------------------------------------------------------------

bool DdlExecutor::executeDropView(const DropStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }
    if (stmt->objectNames.empty()) {
        std::cout << "SQL syntax error: DROP VIEW name" << std::endl;
        return true;
    }
    if (stmt->objectNames.size() != 1) {
        std::cout << "DROP VIEW with multiple targets is not supported"
                  << std::endl;
        return true;
    }

    const std::string& rawViewName = stmt->objectNames.front();
    CatalogManager::QualifiedName qualifiedView;
    if (!CatalogManager::parseQualifiedName(rawViewName, qualifiedView) ||
        qualifiedView.name.empty()) {
        std::cout << "ERROR: invalid view name" << std::endl;
        return true;
    }
    std::string viewName = qualifiedView.schema.empty()
        ? qualifiedView.name
        : qualifiedView.schema + "." + qualifiedView.name;
    const auto catalogSearchPath = effectiveRelationSearchPath(&s);
    const auto ownTempSchema = sessionTempSchemaName(s);
    if (qualifiedView.schema == "pg_temp")
        viewName = ownTempSchema + "." + qualifiedView.name;
    if (qualifiedView.schema.rfind("pg_temp_", 0) == 0 && qualifiedView.schema != ownTempSchema)
        throw DbError("0A000", "cannot access temporary relations of other sessions");
    CatalogManager* catalog = nullptr;
    std::optional<PgClassRow> relation;
    try {
        catalog = &g_engine.catalogService().get(s.currentDB);
        relation = catalog->resolveRelationSnapshot(qualifiedView.schema == "pg_temp" ?
            quoteSqlIdentifierPart(ownTempSchema) + "." + quoteSqlIdentifierPart(qualifiedView.name) : rawViewName, catalogSearchPath);
        if (relation && relation->relkind == 'v') {
            const auto namespaceRow =
                catalog->getNamespace(relation->relnamespace);
            if (namespaceRow) {
                const std::string prefix = namespaceRow->nspname == "public"
                    ? "" : namespaceRow->nspname + ".";
                const std::string candidate = prefix + relation->relname;
                if (g_engine.viewExists(s.currentDB, candidate)) {
                    viewName = candidate;
                } else if (namespaceRow->nspname == "public" &&
                           g_engine.viewExists(
                               s.currentDB, "public." + relation->relname)) {
                    viewName = "public." + relation->relname;
                }
            }
        }
    } catch (const std::exception& error) {
        std::cout << "DROP VIEW: catalog lookup failed: "
                  << error.what() << std::endl;
        return true;
    }

    if (relation && information_schema::matches(*catalog, *relation)) {
        std::cout << "ERROR: cannot drop a system view (SQLSTATE 2BP01)" << std::endl;
        return true;
    }
    const bool physicalExists =
        g_engine.viewExists(s.currentDB, viewName);
    if (relation && relation->relkind != 'v') {
        std::cout << "ERROR: \"" << viewName
                  << "\" is not a view (SQLSTATE 42809)"
                  << std::endl;
        return true;
    }
    if (!physicalExists && !relation) {
        if (stmt->ifExists) {
            {
                std::ostringstream diagnostic;
                diagnostic << "view \"" << viewName
                          << "\" does not exist, skipping";
                dbms::emitNotice(diagnostic.str());
            }
            return !txn.commit();
        }
        std::cout << "ERROR: view \"" << viewName
                  << "\" does not exist (SQLSTATE 42P01)"
                  << std::endl;
        return true;
    }

    CatalogManager::DropPlan catalogPlan;
    bool hasCatalogPlan = false;
    Oid viewOid = INVALID_OID;
    if (relation) {
        viewOid = relation->oid;
        const auto behavior = stmt->cascade
            ? CatalogManager::DropBehavior::Cascade
            : CatalogManager::DropBehavior::Restrict;
        catalogPlan = catalog->planDrop(
            PgClassOid_Class, viewOid, behavior);
        if (!catalogPlan.ok()) {
            std::cout << "ERROR: " << catalogPlan.error
                      << " (SQLSTATE 2BP01)" << std::endl;
            return true;
        }
        hasCatalogPlan = true;
    }

    std::vector<PhysicalCascadeAction> cascadeActions;
    if (stmt->cascade && hasCatalogPlan) {
        std::string error;
        if (!buildPhysicalCascadeActions(
                *catalog, g_engine, s.currentDB, viewOid,
                catalogPlan, cascadeActions, error)) {
            std::cout << "DROP VIEW CASCADE planning failed: "
                      << error << std::endl;
            return true;
        }
    }

    txn.markSnapshotDirty();
    for (const auto& action : cascadeActions) {
        if (!dropPhysicalCascadeAction(
                g_engine, s.currentDB, action)) {
            std::cout << "DROP VIEW CASCADE physical cleanup failed for "
                      << action.name << std::endl;
            return true;
        }
    }
    const DBStatus dropStatus =
        g_engine.dropView(s.currentDB, viewName);
    if (dropStatus != DBStatus::OK &&
        !(dropStatus == DBStatus::TABLE_NOT_FOUND && hasCatalogPlan)) {
        std::cout << "DROP VIEW physical cleanup failed" << std::endl;
        return true;
    }
    if (hasCatalogPlan) {
        std::string error;
        if (!catalog->applyDropPlan(catalogPlan, &error)) {
            std::cout << "DROP VIEW catalog cleanup failed: "
                      << error << std::endl;
            return true;
        }
        if (!catalog->persistAll()) {
            std::cout << "DROP VIEW catalog persistence failed" << std::endl;
            return true;
        }
    }

    txn.recordDrop(DdlObjectKind::View, viewName);
    if (!txn.commit()) return true;
    std::cout << "DROP VIEW succeeded" << std::endl;
    return false;
}

static std::shared_ptr<PreparedQuery> prepareMaterializedQuery(
    const std::string& sql, const Session& session) {
    auto query = std::make_shared<PreparedQuery>(
        g_engine.prepareBoundQuery(session.currentDB, sql, {}, true));
    if (!dynamic_cast<const SelectStmt*>(query->ast.get()) || query->output.empty())
        throw DbError("42601", "materialized view requires a query with output columns");
    return query;
}

static void readMaterializedRows(const std::shared_ptr<PreparedQuery>& query,
    const TableSchema& schema, const Session& session,
    const std::function<void(StorageEngine::SqlRow)>& consume) {
    auto plan = QueryPlanner::buildPreparedQueryPlan(&g_engine, session.currentDB,
        query, query->ast.get());
    auto cursor = QueryPlanner::makePreparedCursor(std::move(plan), query->output);
    std::vector<ExprValue> values;
    while (cursor->next(values)) {
        StorageEngine::SqlRow row;
        for (size_t pos = 0; pos < values.size(); ++pos) {
            auto& value = values[pos];
            std::optional<std::string> cell;
            if (!value.isNull) {
                cell = value.objectOid || !value.elementOids.empty()
                    ? stored_regtype_detail::storageText(value) : std::move(value.value);
            }
            row.emplace(schema.cols[pos].dataName, std::move(cell));
        }
        consume(std::move(row));
    }
}

// ----------------------------------------------------------------------------
// CREATE MATERIALIZED VIEW
// ----------------------------------------------------------------------------

bool DdlExecutor::executeCreateMaterializedView(const CreateViewStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin(DdlTransaction::SnapshotTiming::BeforeChange)) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }

    std::string viewname = stmt->viewName;
    std::string selectSql = stmt->selectSql;
    CatalogManager::QualifiedName qualifiedName;
    if (!CatalogManager::parseQualifiedName(viewname, qualifiedName, true) ||
        qualifiedName.name.empty()) {
        std::cout << "ERROR: invalid materialized-view name \""
                  << viewname << "\"" << std::endl;
        return true;
    }
    std::string schemaName = qualifiedName.schema;
    if (schemaName.empty()) {
        std::vector<std::string> searchPath;
        std::string canonicalSearchPath;
        if (!dbms::parseSessionSearchPath(
                s.searchPath, searchPath, canonicalSearchPath)) {
            searchPath = {"public"};
        }
        for (const auto& rawSchema : searchPath) {
            const std::string candidate =
                dbms::expandSessionSearchPathEntry(rawSchema, s.effectiveUser());
            if (candidate == "pg_catalog" || candidate == "pg_temp" ||
                candidate.rfind("pg_temp_", 0) == 0 ||
                !g_engine.schemaExists(s.currentDB, candidate)) {
                continue;
            }
            schemaName = candidate;
            break;
        }
        if (schemaName.empty()) {
            std::cout << "ERROR: no schema has been selected to create in "
                         "(SQLSTATE 3F000)" << std::endl;
            return true;
        }
    }
    viewname = schemaName == "public" ? qualifiedName.name
                                         : schemaName + "." + qualifiedName.name;
    if (!g_engine.schemaExists(s.currentDB, schemaName)) {
        std::cout << "ERROR: schema \"" << schemaName
                  << "\" does not exist (SQLSTATE 3F000)" << std::endl;
        return true;
    }
    if (selectSql.empty()) {
        std::cout << "CREATE MATERIALIZED VIEW requires AS SELECT" << std::endl;
        return true;
    }

    std::string backingTable = dbms::StorageEngine::materializedViewPrefix(viewname);
    TableSchema tbl;
    tbl.tablename = backingTable;
    tbl.owner = effectiveSessionRole(s);
    std::shared_ptr<PreparedQuery> query;
    ViewRelationDependencies dependencies;
    try {
        query = prepareMaterializedQuery(selectSql, s);
        auto& catalog = g_engine.catalogService().get(s.currentDB);
        const auto space = catalog.getNamespaceByName(schemaName);
        if (!space) throw DbError("3F000", "materialized view schema does not exist");
        if (catalog.getClassByName(qualifiedName.name, space->oid)) {
            const auto* view = dynamic_cast<const CreateViewWithOptionsStmt*>(stmt);
            const std::string message = "relation \"" + qualifiedName.name + "\" already exists";
            if (!view || !view->ifNotExists) throw DbError("42P07", message);
            if (!txn.commit()) return true;
            emitStatementNotice({"NOTICE", "42P07", message + ", skipping"});
            DmlResult result;
            result.available = true;
            result.metadataOnly = true;
            result.commandTag = "CREATE MATERIALIZED VIEW";
            publishLastDmlResult(std::move(result));
            return false;
        }
        auto output = query->output;
        if (stmt->columnNames.size() > output.size())
            throw DbError("42601", "CREATE MATERIALIZED VIEW has more column names than columns");
        for (size_t pos = 0; pos < stmt->columnNames.size(); ++pos) {
            CatalogManager::QualifiedName name;
            if (!CatalogManager::parseQualifiedName(stmt->columnNames[pos], name, true) ||
                !name.schema.empty() || name.name.empty())
                throw DbError("42601", "invalid materialized view column name");
            output[pos].name = std::move(name.name);
        }
        for (const auto& field : viewCatalogAttributes(catalog, output)) {
            auto column = SQLParser::parseTypeSpecification(type_display::format(
                g_engine, s.currentDB, field.atttypid, field.atttypmod, &s));
            column.name = field.attname;
            Column physical;
            std::string error;
            if (!columnDefToColumn(column, s.currentDB, physical, error, s.compatibilityMode))
                throw DbError("0A000", "cannot store materialized view column " + field.attname);
            tbl.append(std::move(physical));
        }
        dependencies = boundViewRelationDependencies(catalog, s.currentDB, *query);
        selectSql = qualifyViewSources(*query);
    } catch (const DbError& error) {
        std::cout << "CREATE MATERIALIZED VIEW: " << error.what() << std::endl;
        return true;
    }

    if (!txn.prepareMaterializedViewPopulation()) {
        std::cout << "ERROR: could not save data before creating materialized view (SQLSTATE 58030)" << std::endl;
        return true;
    }
    if (g_engine.tableExists(s.currentDB, backingTable)) {
        txn.markSnapshotDirty();
        g_engine.dropTable(s.currentDB, backingTable);
    }
    txn.markSnapshotDirty();
    DBStatus res = g_engine.createTable(s.currentDB, tbl);
    if (res != DBStatus::OK) {
        std::cout << "CREATE MATERIALIZED VIEW: failed to create backing table" << std::endl;
        return true;
    }

    size_t inserted = 0;
    if (stmt->withData) {
        try {
            readMaterializedRows(query, tbl, s, [&](StorageEngine::SqlRow row) {
                const auto status = txn.appendMaterializedViewRow(backingTable, row);
                if (status != DBStatus::OK)
                    throw DbError(sqlstateForDBStatus(status), "materialized view row copy failed");
                ++inserted;
            });
        } catch (const DbError& error) {
            std::cout << "CREATE MATERIALIZED VIEW: " << error.what() << std::endl;
            return true;
        }
    }

    // Save SQL to .mview file
    auto mviewDir = g_engine.viewsDir(s.currentDB);
    std::error_code metadataError;
    std::filesystem::create_directories(mviewDir, metadataError);
    if (metadataError) {
        std::cout << "CREATE MATERIALIZED VIEW: failed to create metadata directory"
                  << std::endl;
        return true;
    }
    auto mviewPath = mviewDir / (viewname + ".mview");
    if (!index_file::writeAtomically(mviewPath, selectSql)) {
        std::cout << "CREATE MATERIALIZED VIEW: failed to save metadata"
                  << std::endl;
        return true;
    }

    try {
        CatalogManager& catalog =
            g_engine.catalogService().get(s.currentDB);
        const Oid materializedViewOid = registerMaterializedViewInCatalog(
            catalog, tbl, schemaName, qualifiedName.name, stmt->withData);
        for (const auto& [source, column] : dependencies) {
            if (source == materializedViewOid || column != 0) continue;
            PgDependRow dependency;
            dependency.classid = PgClassOid_Class;
            dependency.objid = materializedViewOid;
            dependency.refclassid = PgClassOid_Class;
            dependency.refobjid = source;
            dependency.deptype = 'n';
            catalog.addDepend(dependency);
        }
        if (!catalog.persistAll()) {
            throw std::runtime_error("cannot persist materialized-view catalog");
        }
    } catch (const std::exception& error) {
        std::cout << "CREATE MATERIALIZED VIEW: catalog registration failed: "
                  << error.what() << std::endl;
        return true;
    }

    txn.recordCreate(DdlObjectKind::MaterializedView, viewname);
    if (!txn.commit()) return true;
    DmlResult result;
    result.available = true;
    result.metadataOnly = true;
    result.commandTag = stmt->withData
        ? "SELECT " + std::to_string(inserted)
        : "CREATE MATERIALIZED VIEW";
    publishLastDmlResult(std::move(result));
    std::cout << "CREATE MATERIALIZED VIEW succeeded: " << inserted << " rows" << std::endl;
    return false;
}

// ----------------------------------------------------------------------------
// REFRESH MATERIALIZED VIEW
// ----------------------------------------------------------------------------

bool DdlExecutor::executeRefreshMaterializedView(
    const RefreshMaterializedViewStmt* stmt, Session& s) {
    if (!stmt) return true;
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    const std::string requestedViewName = stmt->viewName;
    const auto materialized =
        resolveMaterializedViewForSession(s, requestedViewName);
    if (!materialized) {
        std::cout << "ERROR: relation \"" << requestedViewName
                  << "\" does not exist (SQLSTATE 42P01)" << std::endl;
        return true;
    }
    const std::string& viewName = materialized->storageName;
    // The old handler silently ran an ordinary destructive refresh after
    // stripping CONCURRENTLY. Until a snapshot-preserving two-version swap is
    // available, fail before opening a transaction or touching the backing
    // relation.
    if (stmt->concurrently) {
        std::cout << "ERROR: REFRESH MATERIALIZED VIEW CONCURRENTLY is not "
                     "supported (SQLSTATE 0A000)"
                  << std::endl;
        return true;
    }

    const std::string& backingTable = materialized->backingTable;
    if (!g_engine.tableExists(s.currentDB, backingTable)) {
        std::cout << "ERROR: materialized view \"" << viewName
                  << "\" has no backing relation (SQLSTATE XX001)"
                  << std::endl;
        return true;
    }
    const std::string selectSql =
        g_engine.getMaterializedViewSQL(s.currentDB, viewName);
    if (selectSql.empty()) {
        std::cout << "ERROR: materialized view \"" << viewName
                  << "\" has no stored query (SQLSTATE XX001)"
                  << std::endl;
        return true;
    }

    DdlTransaction transaction(s);
    transaction.enableSnapshotRollback();
    if (!transaction.begin(DdlTransaction::SnapshotTiming::BeforeChange)) {
        std::cout << "ERROR: REFRESH MATERIALIZED VIEW could not start its "
                     "atomic replacement (SQLSTATE 58030)"
                  << std::endl;
        return true;
    }

    const TableSchema backingSchema =
        g_engine.getTableSchema(s.currentDB, backingTable);
    std::shared_ptr<PreparedQuery> query;
    if (stmt->withData) {
        try {
            query = prepareMaterializedQuery(selectSql, s);
            auto& catalog = g_engine.catalogService().get(s.currentDB);
            const auto space = catalog.getNamespaceByName(materialized->schemaName);
            const auto relation = space ? catalog.getClassByName(materialized->relationName, space->oid)
                                        : std::nullopt;
            if (!relation || relation->relkind != 'm')
                throw DbError("XX001", "materialized-view catalog entry is missing");
            const auto previous = catalog.findUserAttributes(relation->oid);
            if (query->output.size() != previous.size() || previous.size() != backingSchema.len())
                throw DbError("42804", "stored materialized-view query no longer matches its row type");
            auto output = query->output;
            for (size_t pos = 0; pos < output.size(); ++pos)
                output[pos].name = previous[pos].attname;
            validateViewReplacement(catalog, previous, viewCatalogAttributes(catalog, output));
        } catch (const DbError& error) {
            const auto state = error.sqlState() == "42P16" ? "22023" : error.sqlState();
            std::cout << "ERROR: " << error.message() << " (SQLSTATE " << state << ")" << std::endl;
            return true;
        }
    }

    if (!transaction.prepareMaterializedViewPopulation()) {
        std::cout << "ERROR: could not save data before refreshing materialized view (SQLSTATE 58030)" << std::endl;
        return true;
    }
    std::vector<StorageEngine::SqlRow> replacement;
    if (query) {
        try {
            readMaterializedRows(query, backingSchema, s,
                [&](StorageEngine::SqlRow row) { replacement.push_back(std::move(row)); });
        } catch (const DbError& error) {
            std::cout << "ERROR: " << error.what() << std::endl;
            return true;
        }
    }

    transaction.markSnapshotDirty();
    DBStatus status =
        g_engine.truncateTable(s.currentDB, backingTable);
    if (status != DBStatus::OK) {
        std::cout << "ERROR: REFRESH MATERIALIZED VIEW could not replace its "
                     "backing relation (SQLSTATE "
                  << sqlstateForDBStatus(status) << ")" << std::endl;
        return true;
    }

    size_t inserted = 0;
    for (const auto& row : replacement) {
        status = transaction.appendMaterializedViewRow(backingTable, row);
        if (status != DBStatus::OK) {
            std::cout << "ERROR: REFRESH MATERIALIZED VIEW row copy failed "
                         "(SQLSTATE "
                      << sqlstateForDBStatus(status) << ")" << std::endl;
            return true;
        }
        ++inserted;
    }

    try {
        CatalogManager& catalog =
            g_engine.catalogService().get(s.currentDB);
        const auto namespaceRow =
            catalog.getNamespaceByName(materialized->schemaName);
        const auto relation = namespaceRow
            ? catalog.getClassByName(
                  materialized->relationName, namespaceRow->oid)
            : std::nullopt;
        if (!relation || relation->relkind != 'm') {
            std::cout << "ERROR: materialized-view catalog entry is missing "
                         "(SQLSTATE XX001)"
                      << std::endl;
            return true;
        }
        if (relation->relispopulated != stmt->withData) {
            PgClassRow updated = *relation;
            updated.relispopulated = stmt->withData;
            if (!catalog.updateClass(updated.oid, updated) ||
                !(catalog.persistViewRelations(false) || catalog.persistAll())) {
                std::cout << "ERROR: materialized-view catalog update failed "
                             "(SQLSTATE 58030)"
                          << std::endl;
                return true;
            }
        }
    } catch (const std::exception& error) {
        std::cout << "ERROR: materialized-view catalog update failed: "
                  << error.what() << " (SQLSTATE 58030)" << std::endl;
        return true;
    }

    transaction.recordUpdate(
        DdlObjectKind::MaterializedView, materialized->storageName);
    if (!transaction.commit()) return true;

    DmlResult result;
    result.available = true;
    result.metadataOnly = true;
    result.commandTag = "REFRESH MATERIALIZED VIEW";
    publishLastDmlResult(std::move(result));
    std::cout << "REFRESH MATERIALIZED VIEW succeeded: " << inserted
              << " rows" << std::endl;
    return false;
}

// ----------------------------------------------------------------------------
// DROP MATERIALIZED VIEW
// ----------------------------------------------------------------------------

bool DdlExecutor::executeDropMaterializedView(const DropStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }
    if (stmt->objectNames.empty()) {
        std::cout << "SQL syntax error: DROP MATERIALIZED VIEW name" << std::endl;
        return true;
    }

    struct DropTarget {
        std::string name;
        bool hasCatalogPlan = false;
        CatalogManager::DropPlan catalogPlan;
    };

    CatalogManager* catalog = nullptr;
    try {
        catalog = &g_engine.catalogService().get(s.currentDB);
    } catch (const std::exception& error) {
        std::cout << "DROP MATERIALIZED VIEW: catalog lookup failed: "
                  << error.what() << std::endl;
        return true;
    }

    std::vector<std::string> catalogSearchPath;
    std::vector<std::string> rawSearchPath;
    std::string canonicalSearchPath;
    if (!dbms::parseSessionSearchPath(
            s.searchPath, rawSearchPath, canonicalSearchPath)) {
        rawSearchPath = {"public"};
    }
    for (const auto& rawSchema : rawSearchPath) {
        const std::string schema = dbms::expandSessionSearchPathEntry(
            rawSchema, s.effectiveUser());
        if (g_engine.schemaExists(s.currentDB, schema)) {
            catalogSearchPath.push_back(schema);
        }
    }

    std::set<std::string> requestedNames;
    std::vector<DropTarget> targets;
    for (const std::string& rawName : stmt->objectNames) {
        CatalogManager::QualifiedName qualifiedName;
        if (!CatalogManager::parseQualifiedName(rawName, qualifiedName) ||
            qualifiedName.name.empty()) {
            std::cout << "ERROR: invalid materialized-view name \""
                      << rawName << "\"" << std::endl;
            return true;
        }
        const auto materialized =
            resolveMaterializedViewForSession(s, rawName);
        const std::string name = materialized ? materialized->storageName
            : (qualifiedName.schema.empty() ? qualifiedName.name
                                            : qualifiedName.schema + "." +
                                                  qualifiedName.name);
        if (name.empty() || !requestedNames.insert(name).second) {
            std::cout << "DROP MATERIALIZED VIEW: duplicate or empty name"
                      << std::endl;
            return true;
        }

        const auto relation =
            catalog->resolveRelationSnapshot(rawName, catalogSearchPath);
        const bool physicalExists =
            g_engine.isMaterializedView(s.currentDB, name);
        const bool catalogExists = relation && relation->relkind == 'm';
        if (relation && relation->relkind != 'm') {
            std::cout << "ERROR: \"" << name
                      << "\" is not a materialized view (SQLSTATE 42809)"
                      << std::endl;
            return true;
        }
        if (!physicalExists && !catalogExists) {
            if (stmt->ifExists) {
                {
                    std::ostringstream diagnostic;
                    diagnostic << "materialized view \"" << name
                              << "\" does not exist, skipping";
                    dbms::emitNotice(diagnostic.str());
                }
                continue;
            }
            std::cout << "ERROR: materialized view \"" << name
                      << "\" does not exist (SQLSTATE 42P01)"
                      << std::endl;
            return true;
        }

        DropTarget target;
        target.name = name;
        if (catalogExists) {
            const auto behavior = stmt->cascade
                ? CatalogManager::DropBehavior::Cascade
                : CatalogManager::DropBehavior::Restrict;
            target.catalogPlan = catalog->planDrop(
                PgClassOid_Class, relation->oid, behavior);
            if (!target.catalogPlan.ok()) {
                std::cout << "ERROR: " << target.catalogPlan.error
                          << std::endl;
                return true;
            }
            // Catalog dependencies are not enough to remove file-backed
            // dependents. Fail closed until such a plan has a physical
            // worklist instead of leaving orphaned relation files behind.
            if (target.catalogPlan.objectsToDrop.size() != 1) {
                std::cout
                    << "DROP MATERIALIZED VIEW CASCADE physical cleanup is not supported"
                    << std::endl;
                return true;
            }
            target.hasCatalogPlan = true;
        }
        targets.push_back(std::move(target));
    }

    if (targets.empty()) {
        return !txn.commit();
    }

    txn.markSnapshotDirty();
    for (const auto& target : targets) {
        const DBStatus status =
            g_engine.dropMaterializedView(s.currentDB, target.name);
        if (status != DBStatus::OK) {
            std::cout << "DROP MATERIALIZED VIEW physical cleanup failed"
                      << std::endl;
            return true;
        }
        if (target.hasCatalogPlan) {
            std::string error;
            if (!catalog->applyDropPlan(target.catalogPlan, &error)) {
                std::cout << "DROP MATERIALIZED VIEW catalog cleanup failed: "
                          << error << std::endl;
                return true;
            }
        }
        txn.recordDrop(DdlObjectKind::MaterializedView, target.name);
    }

    if (!catalog->persistAll()) {
        std::cout << "DROP MATERIALIZED VIEW catalog persistence failed"
                  << std::endl;
        return true;
    }
    if (!txn.commit()) return true;
    std::cout << "DROP MATERIALIZED VIEW succeeded" << std::endl;
    return false;
}

// ----------------------------------------------------------------------------
// CREATE TRIGGER
// ----------------------------------------------------------------------------

bool DdlExecutor::executeCreateTrigger(const CreateTriggerStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }

    if (stmt->triggerName.empty()) {
        std::cout << "SQL syntax error: CREATE TRIGGER name" << std::endl;
        return true;
    }
    if (stmt->events.empty()) {
        std::cout << "SQL syntax error: CREATE TRIGGER event missing" << std::endl;
        return true;
    }
    if (stmt->tableName.empty()) {
        std::cout << "SQL syntax error: CREATE TRIGGER requires ON table" << std::endl;
        return true;
    }

    std::string tname = resolveTableName(s, stmt->tableName);
    const bool isTable = g_engine.tableExists(s.currentDB, tname);
    const bool isView = g_engine.viewExists(s.currentDB, tname);
    if (!isTable && !isView) {
        std::cout << "Relation " << tname << " not found" << std::endl;
        return true;
    }

    dbms::StorageEngine::Trigger trg;
    trg.name = stmt->triggerName;
    trg.timing = toLower(stmt->timing);
    trg.event = toLower(stmt->events.front());
    trg.tableName = tname;
    trg.action = stmt->action;
    // Pin the visible routine when the trigger is created. Subsequent SET
    // ROLE or SET search_path must not redirect it to a namesake. Legacy
    // unqualified actions refer to public, including forward declarations.
    if (!stmt->functionName.empty()) {
        CatalogManager::QualifiedName name;
        if (!CatalogManager::parseQualifiedName(stmt->functionName, name, true))
            return rejectDdlCommand("42601", "invalid trigger function name");
        if (name.schema.empty()) {
            const auto start = stmt->functionName.size() + 1;
            if (trg.action.size() <= start || trg.action[start - 1] != '(' || trg.action.back() != ')')
                return rejectDdlCommand("42601", "invalid trigger function arguments");
            const auto arguments = ps_splitExecuteArgs(trg.action.substr(start, trg.action.size() - start - 1));
            for (const auto& schema : configuredFunctionNamespaces(&s)) {
                const auto overloads = g_engine.getUDFOverloads(s.currentDB, name.name, schema);
                if (std::none_of(overloads.begin(), overloads.end(), [&](const auto& routine) {
                    return routine.paramNames.size() == arguments.size();
                })) continue;
                if (schema != "public")
                    trg.action = SQLParser::quoteIdentifier(schema) + "." + trg.action;
                break;
            }
        }
    }
    if (stmt->whenCondition) trg.whenCondition = stmt->whenCondition->toString();
    trg.forEachRow = stmt->forEachRow;
    trg.transitions = stmt->transitionTableNames;

    if (trg.event == "truncate") {
        if (isView || trg.timing == "instead of")
            return rejectDdlCommand("42809", "TRUNCATE requires a table and a BEFORE or AFTER trigger");
        if (trg.forEachRow)
            return rejectDdlCommand("0A000", "TRUNCATE FOR EACH ROW triggers are not supported");
    }
    if (!trg.transitions.empty()) {
        if (isView)
            return rejectDdlCommand("42809", "triggers on views cannot have transition tables");
        if (trg.forEachRow) {
            const auto graph = inheritance_graph::read(
                std::filesystem::path(g_engine.dbPath(s.currentDB)) / ".inherits");
            if (std::any_of(graph.edges.begin(), graph.edges.end(),
                    [&](const auto& edge) { return edge.child == tname; }))
                return rejectDdlCommand("0A000",
                    "row triggers with transition tables are not supported on inheritance children");
        }
        if (trg.timing != "after")
            return rejectDdlCommand("42P17", "transition tables require an AFTER trigger");
        if (trg.event == "truncate")
            return rejectDdlCommand("0A000", "TRUNCATE triggers cannot have transition tables");
        if (trg.event == "update" && stmt->events.size() > 1)
            return rejectDdlCommand("0A000", "triggers with column lists cannot have transition tables");
        std::optional<std::string> oldName, newName;
        for (const auto& entry : trg.transitions) {
            const bool old = entry.rfind("old ", 0) == 0;
            const bool fresh = entry.rfind("new ", 0) == 0;
            CatalogManager::QualifiedName alias;
            if ((!old && !fresh) ||
                !CatalogManager::parseQualifiedName(entry.substr(4), alias, true) ||
                !alias.schema.empty())
                return rejectDdlCommand("42601", "invalid transition table alias");
            auto& name = old ? oldName : newName;
            if (old && trg.event != "delete" && trg.event != "update")
                return rejectDdlCommand("42P17", "OLD TABLE requires a DELETE or UPDATE trigger");
            if (fresh && trg.event != "insert" && trg.event != "update")
                return rejectDdlCommand("42P17", "NEW TABLE requires an INSERT or UPDATE trigger");
            if (name)
                return rejectDdlCommand("42P17", "the same transition table role cannot be specified twice");
            name = std::move(alias.name);
        }
        if (oldName && newName && *oldName == *newName)
            return rejectDdlCommand("42P17", "OLD TABLE and NEW TABLE aliases must be different");
    }

    // PostgreSQL only permits INSTEAD OF triggers on views, and they are
    // row-level triggers.  Enforce this at DDL time so the DML executor never
    // has to guess whether a stored trigger definition is valid.
    if (trg.timing == "instead of") {
        if (!isView) {
            std::cout << "INSTEAD OF triggers require a view" << std::endl;
            return true;
        }
        if (!trg.forEachRow) {
            std::cout << "INSTEAD OF triggers must be FOR EACH ROW" << std::endl;
            return true;
        }
        if (trg.event != "insert" && trg.event != "update" && trg.event != "delete") {
            std::cout << "INSTEAD OF triggers support INSERT, UPDATE, or DELETE" << std::endl;
            return true;
        }
    } else if (isView) {
        std::cout << "Only INSTEAD OF triggers are supported on views" << std::endl;
        return true;
    }

    txn.markSnapshotDirty();
    DBStatus res = g_engine.createTrigger(s.currentDB, trg);
    if (res != DBStatus::OK) {
        std::cout << "CREATE TRIGGER failed" << std::endl;
        return true;
    }

    txn.recordCreate(DdlObjectKind::Trigger, stmt->triggerName, tname);
    if (!synchronizeRelationTriggerFlagInCatalog(s.currentDB, tname)) {
        std::cout << "CREATE TRIGGER catalog update failed" << std::endl;
        return true;
    }
    if (!txn.commit()) return true;
    std::cout << "CREATE TRIGGER succeeded" << std::endl;
    return false;
}

bool DdlExecutor::executeDropTrigger(const DropStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;
    if (stmt->objectNames.size() != 1 || stmt->objectNames.front().empty() ||
        stmt->tableName.empty()) {
        std::cout << "SQL syntax error: DROP TRIGGER name ON table"
                  << std::endl;
        return true;
    }

    const std::string& triggerName = stmt->objectNames.front();
    const std::string tableName = resolveTableName(s, stmt->tableName);
    if (!g_engine.tableExists(s.currentDB, tableName) &&
        !g_engine.viewExists(s.currentDB, tableName)) {
        std::cout << "Relation " << tableName << " not found" << std::endl;
        return true;
    }

    std::vector<StorageEngine::Trigger> triggers;
    if (!g_engine.tryGetAllTriggers(s.currentDB, triggers)) {
        std::cout << "DROP TRIGGER metadata read failed" << std::endl;
        return true;
    }
    const bool existsOnRelation = std::any_of(
        triggers.begin(), triggers.end(),
        [&](const StorageEngine::Trigger& trigger) {
            return trigger.name == triggerName &&
                   trigger.tableName == tableName;
        });
    if (!existsOnRelation) {
        if (stmt->ifExists) {
            {
                std::ostringstream diagnostic;
                diagnostic << "trigger \"" << triggerName
                          << "\" for relation \"" << stmt->tableName
                          << "\" does not exist, skipping";
                dbms::emitNotice(diagnostic.str());
            }
            return false;
        }
        std::cout << "Trigger " << triggerName << " does not exist on relation "
                  << stmt->tableName << std::endl;
        return true;
    }

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }
    txn.markSnapshotDirty();
    const DBStatus status =
        g_engine.dropTrigger(s.currentDB, triggerName, tableName);
    if (status != DBStatus::OK) {
        std::cout << "DROP TRIGGER failed" << std::endl;
        return true;
    }
    txn.recordDrop(DdlObjectKind::Trigger, triggerName, tableName);
    if (!synchronizeRelationTriggerFlagInCatalog(s.currentDB, tableName)) {
        std::cout << "DROP TRIGGER catalog update failed" << std::endl;
        return true;
    }
    if (!txn.commit()) return true;
    std::cout << "DROP TRIGGER succeeded" << std::endl;
    return false;
}

// ----------------------------------------------------------------------------
// CREATE FUNCTION / PROCEDURE
// ----------------------------------------------------------------------------

bool DdlExecutor::executeCreateFunction(const CreateFunctionStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    DdlTransaction txn(s);
    if (!txn.enableSnapshotRollback()) {
        std::cout << "CREATE OR REPLACE FUNCTION could not create rollback "
                     "snapshot" << std::endl;
        return true;
    }
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }

    if (stmt->funcName.empty()) {
        std::cout << "SQL syntax error: CREATE FUNCTION name" << std::endl;
        return true;
    }
    if (stmt->body.empty()) {
        std::cout << "SQL syntax error: FUNCTION requires AS body" << std::endl;
        return true;
    }

    std::string functionSchema=stmt->schema;
    const auto namespaceFacts=declarationNamespaceFacts(s.currentDB);
    const auto namespaceExists=[&](const std::string& schema) {
        return namespaceFacts.count(schema)!=0;
    };
    if(functionSchema.empty()) {
        std::vector<std::string> path;
        std::string canonical;
        if(!parseSessionSearchPath(s.searchPath,path,canonical))
            throw DbError("22023","invalid search_path");
        // Creation follows the declared path, not callable lookup's
        // implicit pg_catalog. Keep the decoded namespace through actual
        // storage, replacement and the namespace-aware undo record.
        for(const auto& entry:path) {
            const auto candidate=expandSessionSearchPathEntry(entry,s.effectiveUser());
            if(namespaceExists(candidate)) {
                functionSchema=candidate;
                break;
            }
        }
        if(functionSchema.empty())
            throw DbError("3F000","no schema has been selected to create in");
    }
    // A native database can have real schema markers before catalog
    // bootstrap. Read those actual facts without inventing public after
    // DROP or initializing a new catalog merely to validate a declaration.
    if(!namespaceExists(functionSchema)) {
        throw DbError("3F000","schema \""+functionSchema+"\" does not exist");
    }

    DBStatus res;
    char provolatile = 'v';
    if (stmt->immutable) provolatile = 'i';
    else if (stmt->stable) provolatile = 's';
    else if (stmt->volatile_) provolatile = 'v';

    const std::string lang = stmt->language.empty()
        ? "sql" : toLower(stmt->language);
    if (lang != "sql" && lang != "plpgsql") {
        std::cout << "ERROR: function language " << lang
                  << " is not supported (SQLSTATE 0A000)" << std::endl;
        return true;
    }

    // Custom scalar declarations own their actual namespace at CREATE time.
    // Enum/composite getters consume decoded physical names (public is
    // compact); domains consume SQL identities. Neither lookup manufactures
    // catalog rows, including for legacy sidecar-only composites.
    std::map<std::string, StorageEngine::CompositeType> compositeDeclarations;
    std::map<std::string, std::string> resolvedCustomTypes;
    const auto customFunctionType = [&](const std::string& spelling) {
        if (const auto cached = resolvedCustomTypes.find(spelling); cached != resolvedCustomTypes.end())
            return cached->second;
        CatalogManager::QualifiedName requested;
        if (!CatalogManager::parseQualifiedName(spelling, requested, true))
            return std::string{};
        std::vector<std::string> schemas;
        if (!requested.schema.empty()) {
            if (!namespaceExists(requested.schema))
                throw DbError("3F000", "schema \"" + requested.schema + "\" does not exist");
            schemas.push_back(requested.schema);
        } else {
            std::string canonical;
            if (!parseSessionSearchPath(s.searchPath, schemas, canonical))
                throw DbError("22023", "invalid search_path");
            for (auto& schema : schemas)
                schema = expandSessionSearchPathEntry(schema, s.effectiveUser());
        }
        const auto quote = [](const std::string& name) {
            std::string result = "\"";
            for (const char byte : name) { result += byte; if (byte == '"') result += byte; }
            return result + '"';
        };
        for (auto schema : schemas) {
            if (schema == "pg_temp") schema = sessionTempSchemaName(s);
            if (!namespaceExists(schema)) continue;
            const std::string identity = quote(schema) + "." + quote(requested.name);
            const std::string physical = schema == "public"
                ? requested.name : schema + "." + requested.name;
            if (!g_engine.getDomain(s.currentDB, identity).name.empty() ||
                !g_engine.getEnumType(s.currentDB, physical).name.empty())
                return resolvedCustomTypes.emplace(spelling, identity).first->second;
            const auto composite=g_engine.getCompositeType(s.currentDB,physical);
            // V1 declarations retain their legacy non-destructive physical
            // lookup contract; they do not certify an unavailable owner.
            if (!composite.name.empty() && (composite.schema.empty() ||
                (composite.schema==schema && composite.localName==requested.name))) {
                compositeDeclarations.emplace(identity, composite);
                return resolvedCustomTypes.emplace(spelling, identity).first->second;
            }
        }
        return std::string{};
    };
    const bool tableFunction = toLower(stmt->returnType) == "table";
    const auto logPositionTypeName = [](const ColumnDef& definition) {
        CatalogManager::QualifiedName name;
        return CatalogManager::parseQualifiedName(definition.typeName, name, true) &&
            name.name == "pg_lsn" && (name.schema.empty() || name.schema == "pg_catalog");
    };
    const auto catalogText = [](const ColumnDef& definition) {
        CatalogManager::QualifiedName name;
        return CatalogManager::parseQualifiedName(definition.typeName, name, true) &&
            name.schema == "pg_catalog" && name.name == "text";
    };
    const auto triggerType = [](const ColumnDef& definition) {
        CatalogManager::QualifiedName name;
        return CatalogManager::parseQualifiedName(definition.typeName, name, true) &&
            (name.schema.empty() || name.schema == "pg_catalog") && name.name == "trigger";
    };
    const auto validateFunctionType = [&](const std::string& typeSpec,
                                          bool returnType) {
        if (trim(typeSpec).empty()) return false;
        ColumnDef definition = columnDefFromAlterType("value", typeSpec, true);
        if (logPositionTypeName(definition)) {
            // The existing table-function store only owns parameter names.
            // Preserve its earlier acceptance of actual custom declarations.
            return !definition.isArray &&
                (!tableFunction || !customFunctionType(definition.typeName).empty());
        }
        if (triggerType(definition))
            return returnType && !definition.isArray && definition.typeMods.empty();
        const std::string base = catalogText(definition) ? "text" : toLower(trim(definition.typeName));
        const std::string canonical =
            TypeRegistry::instance().normalizeTypeName(base);
        if (!canonical.empty()) {
            const TypeEntry* entry =
                TypeRegistry::instance().findType(canonical);
            if (!entry) return false;
            if (entry->category == TypeCategory::Pseudo) {
                return returnType && !definition.isArray && canonical == "void";
            }
            Column column;
            return TypeRegistry::instance().resolveColumnType(
                       column, canonical, definition.typeMods, definition.isArray).empty();
        }
        if (definition.isArray) return false; // no user-type array codec yet
        return !customFunctionType(definition.typeName).empty();
    };
    const auto canonicalFunctionType = [&](const std::string& typeSpec) {
        ColumnDef definition = columnDefFromAlterType("value", typeSpec, true);
        // A named type like pg_lsn can be shadowed. Resolve the original
        // declaration through the catalog before choosing a storage spelling.
        if (logPositionTypeName(definition) || catalogText(definition) || triggerType(definition)) return typeSpec;
        std::string base = toLower(trim(definition.typeName));
        const std::string canonical =
            TypeRegistry::instance().normalizeTypeName(base);
        if (!canonical.empty()) base = canonical;
        else if (const auto identity = customFunctionType(definition.typeName); !identity.empty())
            base = identity;
        if (!definition.typeMods.empty()) {
            base += '(';
            for (size_t i = 0; i < definition.typeMods.size(); ++i) {
                if (i) base += ',';
                base += trim(definition.typeMods[i]);
            }
            base += ')';
        }
        return base + (definition.isArray ? "[]" : "");
    };

    std::set<std::string> parameterNames;
    for (const auto& parameter : stmt->params) {
        if (!validateFunctionType(parameter.second, false)) {
            std::cout << "ERROR: function parameter type "
                      << parameter.second
                      << " is not supported (SQLSTATE 42704)" << std::endl;
            return true;
        }
        if (!parameter.first.empty() && !parameterNames.insert(parameter.first).second)
            throw DbError("42P13", "parameter name \"" + parameter.first + "\" used more than once");
    }

    bool replacedExisting = false;
    std::vector<uint32_t> functionInputs;
    if (tableFunction) {
        if(functionSchema!="public")throw DbError("0A000","namespaced table functions require a query host");
        if(lang!="sql")throw DbError("0A000","table-valued PL/pgSQL functions require a query host");
        const auto parameter=stmt->params.empty()?"":stmt->params.front().first;
        res=g_engine.createTVF(s.currentDB,stmt->funcName,parameter,stmt->body);
    } else {
        if(!validateFunctionType(stmt->returnType,true))
            throw DbError("42704","unsupported function return type: "+stmt->returnType);
        std::vector<std::string> declarations;
        declarations.reserve(stmt->params.size());
        for (const auto& parameter : stmt->params)
            declarations.push_back(canonicalFunctionType(parameter.second));
        const auto resultDeclaration = canonicalFunctionType(stmt->returnType);
        auto& catalog=g_engine.catalogService().get(s.currentDB);
        for (const auto& entry : compositeDeclarations) {
            const auto& composite = entry.second;
            const auto [schema, typeName] = compositeOwner(composite);
            const auto space = catalog.getNamespaceByName(schema);
            if (!space || !catalog.getTypeByName(typeName, space->oid)) {
                txn.markSnapshotDirty();
                updateCompositeTypeCatalog(g_engine, s, composite);
            }
        }
        const auto metadata=catalog.metadataSnapshot();
        const auto canonical=[&](const std::string& specification) {
            return resolveDeclaredTypeName(specification,&metadata,&s);
        };
        const auto storedType = [](const DeclaredTypeBinding& type) {
            return type.typeOid == pg_lsn::oid ? std::string("pg_catalog.pg_lsn") : type.typeName;
        };
        std::vector<std::string> names,types;
        for(size_t i=0;i<stmt->params.size();++i) {
            const auto declared=canonical(declarations[i]);
            names.push_back(stmt->params[i].first);types.push_back(storedType(declared));
            functionInputs.push_back(declared.typeOid);
        }
        const auto output=canonical(resultDeclaration);
        if (output.typeOid == PgTypeOid_Trigger) {
            if (lang != "plpgsql")
                throw DbError("42P13", "SQL functions cannot return type trigger");
            if (!functionInputs.empty())
                throw DbError("42P13", "trigger functions cannot have declared arguments");
        }
        const auto existing=g_engine.getUDFBySignature(s.currentDB,stmt->funcName,functionInputs,functionSchema);
        replacedExisting=!existing.expression.empty();
        if(replacedExisting && !stmt->replace)
            throw DbError("42723","function with the same input types already exists");
        if(replacedExisting) {
            if(existing.returnTypeOid!=output.typeOid)
                throw DbError("42P13","cannot change return type of existing function");
            for(size_t i=0;i<existing.paramNames.size();++i)
                if(!existing.paramNames[i].empty() && existing.paramNames[i]!=names[i])
                    throw DbError("42P13", "cannot change name of input parameter \"" +
                        existing.paramNames[i] + "\"");
        }
        if(g_engine.procedureExists(s.currentDB,stmt->funcName,functionSchema)) {
            std::vector<uint32_t> inputs;
            for(const auto& parameter:g_engine.getProcedureParams(s.currentDB,stmt->funcName,functionSchema))
                if(toLower(parameter.mode)!="out")inputs.push_back(canonical(parameter.type).typeOid);
            if(inputs==functionInputs)throw DbError("42723","routine with the same input types already exists");
        }
        const auto space=catalog.getNamespaceByName(functionSchema);
        if(!space)throw DbError("3F000","function namespace does not exist");
        PgProcRow row;
        if(existing.oid) {
            const auto stored=catalog.getProc(existing.oid);
            if (!stored || !identifiesScalarRoutine(*stored, space->oid, stmt->funcName, functionInputs))
                throw DbError("58030", "routine catalog identity mismatch");
            row=*stored;
        } else {
            for(const auto& candidate:catalog.getProcsByName(stmt->funcName,space->oid))
                if(candidate.proargtypes==functionInputs) {
                    if(candidate.prokind!='f')throw DbError("42723","routine signature already exists");
                    if(row.oid)throw DbError("58030","duplicate routine catalog signature");
                    row=candidate;
                }
        }
        row.proname=stmt->funcName;row.pronamespace=space->oid;row.prokind='f';
        row.prolang=lang=="plpgsql"?16393:14;row.prorettype=output.typeOid;
        row.pronargs=static_cast<int16_t>(functionInputs.size());row.proargtypes=functionInputs;
        row.proargnames=names;row.prosrc=stmt->body;row.provolatile=provolatile;row.proisstrict=stmt->strict;
        if(!row.proowner) {
            const auto owner=authCatalog().getAuthIdByName(effectiveSessionRole(s));
            if(owner)row.proowner=owner->oid;
        }
        txn.markSnapshotDirty();
        if(row.oid) {
            if(!catalog.updateProc(row))throw DbError("58030","cannot update routine catalog row");
        } else row.oid=catalog.createProc(row);
        res=g_engine.createUDF(s.currentDB,stmt->funcName,names,types,stmt->body,provolatile,lang,
            storedType(output),stmt->strict,stmt->replace,functionSchema,row.oid);
        // The function file is already durable. Publish its matching catalog
        // row while the transaction's rollback image still covers both.
        if (res == DBStatus::OK && !catalog.persistAll())
            throw DbError("58030", "could not publish function catalog definition");
    }

    if (res != DBStatus::OK) {
        std::cout << "CREATE FUNCTION failed (SQLSTATE "
                  << sqlstateForDBStatus(res) << ")" << std::endl;
        return true;
    }

    if (stmt->replace) txn.markSnapshotDirty();
    if (replacedExisting) {
        txn.recordUpdate(DdlObjectKind::Function, stmt->funcName,functionSchema);
    } else {
        if(tableFunction)
            txn.recordCreate(DdlObjectKind::Function,stmt->funcName,"");
        else txn.recordCreate(DdlObjectKind::Function,stmt->funcName,functionSchema,functionInputs);
    }
    if (!txn.commit()) return true;
    std::cout << "CREATE FUNCTION succeeded" << std::endl;
    return false;
}

bool DdlExecutor::executeAlterFunction(const AlterObjectStmt* stmt,Session& session) {
    if(!stmt)return rejectMalformedDdlAst();
    if(!checkAdmin(session) || !checkDB(session))return true;
    DdlTransaction transaction(session);
    if (!transaction.enableSnapshotRollback() ||
        !transaction.begin(DdlTransaction::SnapshotTiming::BeforeChange))
        throw DbError("58030", "cannot begin routine ALTER rollback owner");

    RoutineIdentitySpec identity{stmt->schema.empty()?stmt->objectName:stmt->schema+"."+stmt->objectName,stmt->routineInputTypes};
    auto target=resolveRoutineDdl(identity,session,false);
    if(!target || target->kind!=RoutineDdlTarget::Kind::Scalar)throw DbError("42883","function does not exist");
    const auto tokens=SQLParser::tokenize(stmt->subCommand);
    if(tokens.size()!=3)throw DbError("0A000","unsupported ALTER FUNCTION action");
    auto schema=target->schema,name=target->name;
    CatalogManager::QualifiedName destination;
    if(!CatalogManager::parseQualifiedName(tokens[2],destination,true) || !destination.schema.empty())
        throw DbError("42601","invalid routine destination");
    if(toLower(tokens[0])=="rename" && toLower(tokens[1])=="to")name=destination.name;
    else if(toLower(tokens[0])=="set" && toLower(tokens[1])=="schema")schema=destination.name;
    else throw DbError("0A000","unsupported ALTER FUNCTION action");
    if(!declarationNamespaceFacts(session.currentDB).count(schema))throw DbError("3F000","destination namespace does not exist");
    auto& catalog = g_engine.catalogService().get(session.currentDB);
    const auto space = catalog.getNamespaceByName(schema);
    if (!space) throw DbError("58030", "destination catalog namespace does not exist");
    PgProcRow row;
    if (target->scalar.oid) {
        const auto originalSpace = catalog.getNamespaceByName(target->schema);
        const auto stored = catalog.getProc(target->scalar.oid);
        if (!originalSpace || !stored ||
            !identifiesScalarRoutine(*stored, originalSpace->oid, target->name, target->inputs))
            throw DbError("58030", "routine catalog identity mismatch");
        row = *stored;
    }
    if (!transaction.prepareSnapshot())
        throw DbError("58030", "cannot prepare routine ALTER rollback");
    transaction.markSnapshotDirty();
    auto moved=g_engine.moveUDF(session.currentDB,target->name,target->inputs,target->schema,name,schema);
    // The catalog row may predate a successful replacement by an older
    // server. Preserve its identity and owner and publish the current file.
    row.proname = name;
    row.pronamespace = space->oid;
    row.proargtypes = moved.paramTypeOids;
    row.pronargs = static_cast<int16_t>(row.proargtypes.size());
    row.proargnames = moved.paramNames;
    row.prorettype = moved.returnTypeOid;
    row.prosrc = moved.expression;
    row.provolatile = moved.provolatile;
    row.proisstrict = moved.strict;
    row.prolang = moved.language == "plpgsql" ? 16393 : 14;
    if (row.oid) {
        if (!catalog.updateProc(row)) throw DbError("58030", "cannot update altered routine catalog row");
    } else {
        row.oid=catalog.createProc(row);
        const auto status=g_engine.createUDF(session.currentDB,name,moved.paramNames,moved.paramTypes,moved.expression,
            moved.provolatile,moved.language,moved.returnType,moved.strict,true,schema,row.oid);
        if(status!=DBStatus::OK)throw DbError(sqlstateForDBStatus(status),"cannot upgrade altered legacy routine");
    }
    if (!catalog.persistAll())
        throw DbError("58030", "could not publish altered function catalog definition");
    transaction.recordUpdate(DdlObjectKind::Function,name,schema);
    if(!transaction.commit())return true;
    std::cout<<"ALTER FUNCTION succeeded"<<std::endl;return false;
}

bool DdlExecutor::executeDropFunction(const DropStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if(!stmt->routineTargets.empty())return dropRoutineDdl(*stmt,s,false);
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    // The current function store is keyed by name, not by PostgreSQL's
    // (name, argument types) identity. Never drop a different overload just
    // because a signature was present in the statement.
    const auto& parts = stmt->objectNames;
    const bool bareName = parts.size() == 1;
    const bool zeroArgumentSignature =
        parts.size() == 3 && parts[1] == "(" && parts[2] == ")";
    if ((!bareName && !zeroArgumentSignature) || parts[0].empty()) {
        std::cout << "ERROR: DROP FUNCTION signatures or multiple targets "
                     "are not supported (SQLSTATE 0A000)" << std::endl;
        return true;
    }
    const std::string& name = parts[0];
    const auto target=resolveStoredRoutineDropTarget(name,s,true,false);
    const bool scalarExists = target.scalar;
    const bool tableFunctionExists = target.table;
    if (scalarExists && tableFunctionExists) {
        std::cout << "ERROR: function \"" << name
                  << "\" is ambiguous (SQLSTATE 42725)" << std::endl;
        return true;
    }
    bool signatureMatches = scalarExists || tableFunctionExists;
    if (zeroArgumentSignature && scalarExists) {
        const auto function = g_engine.getUDF(s.currentDB, target.name,target.schema);
        if (function.expression.empty()) {
            std::cout << "ERROR: function metadata is invalid (SQLSTATE 58030)"
                      << std::endl;
            return true;
        }
        signatureMatches = function.paramTypes.empty();
    } else if (zeroArgumentSignature && tableFunctionExists) {
        signatureMatches = g_engine.getTVFParam(s.currentDB, target.name).empty();
    }
    if (!signatureMatches) {
        if (stmt->ifExists) {
            {
                std::ostringstream diagnostic;
                diagnostic << "function \"" << name
                          << "\" does not exist, skipping";
                dbms::emitNotice(diagnostic.str());
            }
            return false;
        }
        std::cout << "ERROR: function \"" << name
                  << "\" does not exist (SQLSTATE 42883)" << std::endl;
        return true;
    }
    if (stmt->cascade) {
        std::cout << "ERROR: DROP FUNCTION CASCADE is not supported "
                     "(SQLSTATE 0A000)" << std::endl;
        return true;
    }

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DROP FUNCTION transaction begin failed" << std::endl;
        return true;
    }
    txn.markSnapshotDirty();
    const DBStatus status = scalarExists
        ? g_engine.dropUDF(s.currentDB, target.name,target.schema)
        : g_engine.dropTVF(s.currentDB, target.name);
    if (status != DBStatus::OK) {
        std::cout << "ERROR: DROP FUNCTION failed (SQLSTATE "
                  << sqlstateForDBStatus(status) << ")" << std::endl;
        return true;
    }
    txn.recordDrop(DdlObjectKind::Function, target.name,scalarExists?target.schema:"");
    if (!txn.commit()) return true;
    std::cout << "DROP FUNCTION succeeded" << std::endl;
    return false;
}

bool DdlExecutor::executeCreateProcedure(const CreateFunctionStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    DdlTransaction txn(s);
    if (stmt->replace && !txn.enableSnapshotRollback()) {
        std::cout << "CREATE OR REPLACE PROCEDURE could not create rollback "
                     "snapshot" << std::endl;
        return true;
    }
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }

    if (stmt->funcName.empty()) {
        std::cout << "SQL syntax error: CREATE PROCEDURE name" << std::endl;
        return true;
    }

    std::string procedureSchema=stmt->schema;
    const auto namespaces=declarationNamespaceFacts(s.currentDB);
    if(procedureSchema.empty()) {
        std::vector<std::string> path;std::string canonical;
        if(!parseSessionSearchPath(s.searchPath,path,canonical))throw DbError("22023","invalid search_path");
        for(const auto& entry:path) {
            const auto candidate=expandSessionSearchPathEntry(entry,s.effectiveUser());
            if(namespaces.count(candidate)){procedureSchema=candidate;break;}
        }
        if(procedureSchema.empty())throw DbError("3F000","no schema has been selected to create in");
    }
    if(!namespaces.count(procedureSchema))throw DbError("3F000","schema \""+procedureSchema+"\" does not exist");

    const std::string language = stmt->language.empty()
        ? "sql" : toLower(stmt->language);
    if (language != "sql") {
        std::cout << "ERROR: procedure language " << language
                  << " is not supported (SQLSTATE 0A000)" << std::endl;
        return true;
    }

    const auto canonicalProcedureType = [&](const std::string& typeSpec,
                                             bool* valid = nullptr) {
        ColumnDef definition = columnDefFromAlterType("value", typeSpec);
        std::string base = toLower(trim(definition.typeName));
        const std::string canonical =
            TypeRegistry::instance().normalizeTypeName(base);
        bool known = false;
        if (!canonical.empty()) {
            base = canonical;
            const TypeEntry* entry = TypeRegistry::instance().findType(base);
            Column column;
            known = entry && entry->category != TypeCategory::Pseudo &&
                TypeRegistry::instance().resolveColumnType(
                    column, base, definition.typeMods, false).empty();
        } else {
            known = !g_engine.getDomain(s.currentDB, base).name.empty() ||
                !g_engine.getEnumType(s.currentDB, base).name.empty() ||
                g_engine.isCompositeType(s.currentDB, base);
        }
        if (valid) *valid = known;
        if (!definition.typeMods.empty()) {
            base += '(';
            for (size_t i = 0; i < definition.typeMods.size(); ++i) {
                if (i) base += ',';
                base += trim(definition.typeMods[i]);
            }
            base += ')';
        }
        return base;
    };

    std::vector<dbms::StorageEngine::ProcParam> params;
    for (const auto& p : stmt->params) {
        bool valid = false;
        canonicalProcedureType(p.second, &valid);
        if (!valid) {
            std::cout << "ERROR: procedure parameter type " << p.second
                      << " is not supported (SQLSTATE 42704)" << std::endl;
            return true;
        }
        dbms::StorageEngine::ProcParam pp;
        pp.mode = "IN";
        pp.name = p.first;
        pp.type = p.second;
        params.push_back(pp);
    }

    const bool replacedExisting =
        stmt->replace && g_engine.procedureExists(s.currentDB, stmt->funcName,procedureSchema);
    if (replacedExisting) {
        const auto existingParams =
            g_engine.getProcedureParams(s.currentDB, stmt->funcName,procedureSchema);
        if (existingParams.size() != params.size()) {
            std::cout << "ERROR: CREATE OR REPLACE PROCEDURE cannot change "
                         "argument types (SQLSTATE 42P13)" << std::endl;
            return true;
        }
        for (size_t i = 0; i < params.size(); ++i) {
            if (canonicalProcedureType(existingParams[i].type) !=
                canonicalProcedureType(params[i].type)) {
                std::cout << "ERROR: CREATE OR REPLACE PROCEDURE cannot change "
                             "argument types (SQLSTATE 42P13)" << std::endl;
                return true;
            }
        }
    }

    std::vector<std::string> stmts;
    std::string splitError;
    if (!splitProcedureStatements(stmt->body, stmts, splitError)) {
        std::cout << "SQL syntax error: invalid PROCEDURE body: "
                  << splitError << " (SQLSTATE 42601)" << std::endl;
        return true;
    }
    if (stmts.empty()) {
        std::cout << "SQL syntax error: PROCEDURE body is empty" << std::endl;
        return true;
    }

    DBStatus res = g_engine.createProcedure(
        s.currentDB, stmt->funcName, params, stmts, stmt->replace,procedureSchema);
    if (res != DBStatus::OK) {
        std::cout << "CREATE PROCEDURE failed (SQLSTATE "
                  << sqlstateForDBStatus(res) << ")" << std::endl;
        return true;
    }

    if (stmt->replace) txn.markSnapshotDirty();
    if (replacedExisting) {
        txn.recordUpdate(DdlObjectKind::Procedure, stmt->funcName,procedureSchema);
    } else {
        txn.recordCreate(DdlObjectKind::Procedure, stmt->funcName,procedureSchema);
    }
    if (!txn.commit()) return true;
    std::cout << "CREATE PROCEDURE succeeded" << std::endl;
    return false;
}

bool DdlExecutor::executeDropProcedure(const DropStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    // Procedure storage currently uses only the name as its key. A nonempty
    // signature could name a different overload, so fail closed instead of
    // silently removing the stored procedure.
    const auto& parts = stmt->objectNames;
    const bool bareName = parts.size() == 1;
    const bool zeroArgumentSignature =
        parts.size() == 3 && parts[1] == "(" && parts[2] == ")";
    if ((!bareName && !zeroArgumentSignature) || parts[0].empty()) {
        std::cout << "ERROR: DROP PROCEDURE signatures or multiple targets "
                     "are not supported (SQLSTATE 0A000)" << std::endl;
        return true;
    }
    const std::string& name = parts[0];
    const auto target=resolveStoredRoutineDropTarget(name,s,false,true);
    bool exists = target.procedure;
    if (zeroArgumentSignature && exists) {
        exists = g_engine.getProcedureParams(s.currentDB, target.name,target.schema).empty();
    }
    if (!exists) {
        if (stmt->ifExists) {
            {
                std::ostringstream diagnostic;
                diagnostic << "procedure \"" << name
                          << "\" does not exist, skipping";
                dbms::emitNotice(diagnostic.str());
            }
            return false;
        }
        std::cout << "ERROR: procedure \"" << name
                  << "\" does not exist (SQLSTATE 42883)" << std::endl;
        return true;
    }
    if (stmt->cascade) {
        std::cout << "ERROR: DROP PROCEDURE CASCADE is not supported "
                     "(SQLSTATE 0A000)" << std::endl;
        return true;
    }

    DdlTransaction txn(s);
    txn.enableSnapshotRollback();
    if (!txn.begin()) {
        std::cout << "DROP PROCEDURE transaction begin failed" << std::endl;
        return true;
    }
    txn.markSnapshotDirty();
    const DBStatus status = g_engine.dropProcedure(s.currentDB, target.name,target.schema);
    if (status != DBStatus::OK) {
        std::cout << "ERROR: DROP PROCEDURE failed (SQLSTATE "
                  << sqlstateForDBStatus(status) << ")" << std::endl;
        return true;
    }
    txn.recordDrop(DdlObjectKind::Procedure, target.name,target.schema);
    if (!txn.commit()) return true;
    std::cout << "DROP PROCEDURE succeeded" << std::endl;
    return false;
}

bool DdlExecutor::executeDropRoutine(const DropStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if(!stmt->routineTargets.empty())return dropRoutineDdl(*stmt,s,true);
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    const auto& parts = stmt->objectNames;
    const bool bareName = parts.size() == 1;
    const bool zeroArgumentSignature =
        parts.size() == 3 && parts[1] == "(" && parts[2] == ")";
    if ((!bareName && !zeroArgumentSignature) || parts[0].empty()) {
        std::cout << "ERROR: DROP ROUTINE signatures or multiple targets "
                     "are not supported (SQLSTATE 0A000)" << std::endl;
        return true;
    }
    const std::string& name = parts[0];
    const auto resolved=resolveStoredRoutineDropTarget(name,s,true,true);
    const bool scalarExists = resolved.scalar;
    const bool tableFunctionExists = resolved.table;
    const bool procedureExists = resolved.procedure;
    bool scalarMatches = scalarExists;
    bool tableFunctionMatches = tableFunctionExists;
    bool procedureMatches = procedureExists;
    if (zeroArgumentSignature) {
        if (scalarExists) {
            const auto function = g_engine.getUDF(s.currentDB, resolved.name,resolved.schema);
            if (function.expression.empty()) {
                std::cout << "ERROR: function metadata is invalid "
                             "(SQLSTATE 58030)" << std::endl;
                return true;
            }
            scalarMatches = function.paramTypes.empty();
        }
        if (tableFunctionExists) {
            tableFunctionMatches =
                g_engine.getTVFParam(s.currentDB, resolved.name).empty();
        }
        if (procedureExists) {
            procedureMatches =
                g_engine.getProcedureParams(s.currentDB, resolved.name,resolved.schema).empty();
        }
    }
    const int matches = static_cast<int>(scalarMatches) +
        static_cast<int>(tableFunctionMatches) +
        static_cast<int>(procedureMatches);
    if (matches == 0) {
        if (stmt->ifExists) {
            {
                std::ostringstream diagnostic;
                diagnostic << "routine \"" << name
                          << "\" does not exist, skipping";
                dbms::emitNotice(diagnostic.str());
            }
            return false;
        }
        std::cout << "ERROR: routine \"" << name
                  << "\" does not exist (SQLSTATE 42883)" << std::endl;
        return true;
    }
    if (matches > 1) {
        std::cout << "ERROR: routine \"" << name
                  << "\" is ambiguous (SQLSTATE 42725)" << std::endl;
        return true;
    }

    DropStmt target(procedureMatches ? SqlCommand::DropProcedure
                                     : SqlCommand::DropFunction);
    target.objectNames = parts;
    target.cascade = stmt->cascade;
    if (procedureMatches) return executeDropProcedure(&target, s);
    return executeDropFunction(&target, s);
}

// ----------------------------------------------------------------------------
// CREATE POLICY
// ----------------------------------------------------------------------------

bool DdlExecutor::executeCreatePolicy(const CreatePolicyStmt* stmt, Session& s) {
    if (!stmt) return rejectMalformedDdlAst();
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    DdlTransaction txn(s);
    if (!txn.begin()) {
        std::cout << "DDL transaction begin failed" << std::endl;
        return true;
    }

    if (stmt->policyName.empty()) {
        std::cout << "SQL syntax error: CREATE POLICY name" << std::endl;
        return true;
    }
    if (stmt->tableName.empty()) {
        std::cout << "SQL syntax error: CREATE POLICY requires ON table" << std::endl;
        return true;
    }

    std::string tname = resolveTableName(s, stmt->tableName);
    if (!g_engine.tableExists(s.currentDB, tname)) {
        std::cout << "Table " << tname << " not found" << std::endl;
        return true;
    }

    dbms::StorageEngine::RowPolicy policy;
    policy.name = stmt->policyName;
    policy.permissive = stmt->permissive;
    policy.cmd = stmt->command.empty() ? "ALL" : stmt->command;
    policy.usingExpr = stmt->usingExpr;
    policy.withCheckExpr = stmt->withCheckExpr;
    policy.roles = stmt->roles;

    DBStatus res = g_engine.createPolicy(s.currentDB, tname, policy);
    if (res == DBStatus::TABLE_ALREADY_EXISTS) {
        std::cout << "Policy " << stmt->policyName << " already exists" << std::endl;
        return true;
    }
    if (res != DBStatus::OK) {
        std::cout << "CREATE POLICY failed" << std::endl;
        return true;
    }

    txn.recordCreate(DdlObjectKind::Policy, stmt->policyName, tname);
    if (!txn.commit()) return true;
    std::cout << "CREATE POLICY succeeded" << std::endl;
    return false;
}

// ----------------------------------------------------------------------------
// COMMENT ON
// ----------------------------------------------------------------------------

bool DdlExecutor::executeComment(const CommentStmt* stmt, Session& s) {
    if (!stmt) return true;
    if (!checkAdmin(s)) return true;
    if (!checkDB(s)) return true;

    const std::string objType = toLower(stmt->objectType);
    if (objType == "unknown" || objType == "function" ||
        objType == "procedure") {
        std::cout << "ERROR: COMMENT ON " << stmt->objectType
                  << " is not supported by the catalog object resolver "
                     "(SQLSTATE 0A000)" << std::endl;
        return true;
    }

    std::vector<std::string> searchPath;
    std::string canonicalSearchPath;
    if (!parseSessionSearchPath(
            s.searchPath, searchPath, canonicalSearchPath)) {
        std::cout << "ERROR: invalid search_path (SQLSTATE 22023)"
                  << std::endl;
        return true;
    }
    for (std::string& entry : searchPath) {
        entry = expandSessionSearchPathEntry(entry, s.effectiveUser());
    }
    if (std::find(searchPath.begin(), searchPath.end(), "pg_catalog") ==
        searchPath.end()) {
        searchPath.insert(searchPath.begin(), "pg_catalog");
    }
    if (searchPath.empty()) searchPath.push_back("public");

    DdlTransaction txn(s);
    bool useSnapshot = g_engine.hasTransactionBackup();
    if (useSnapshot) txn.enableSnapshotRollback();
    if (!txn.begin() || (!useSnapshot && !g_engine.beginCreateTableUndo(s.currentDB))) {
        std::cout << "DDL transaction begin failed (SQLSTATE 58030)" << std::endl;
        return true;
    }
    struct RestoreFailedComment {
        std::function<bool()> undo;
        ~RestoreFailedComment() {
            if (!undo) return;
            try {
                if (!undo()) (void)g_engine.rollbackTransaction();
            } catch (...) {
                try { (void)g_engine.rollbackTransaction(); } catch (...) {}
            }
        }
    } restore;
    const auto protectWrite = [&](bool compatibilityFile) {
        if (useSnapshot) {
            txn.markSnapshotDirty();
            return;
        }
        restore.undo = g_engine.prepareCommentUndo(s.currentDB, compatibilityFile);
        if (!restore.undo) {
            if (!txn.enableSnapshotRollback())
                throw DbError("58030", "could not save comment files before modifying them");
            useSnapshot = true;
            txn.markSnapshotDirty();
            return;
        }
        g_engine.registerDdlUndo(restore.undo);
    };

    // Temporary relations are currently session-owned storage objects and do
    // not yet have pg_class rows.  Retain their existing lifecycle-aware
    // sidecar path, but never use it as a fallback for a permanent relation
    // missing catalog identity.
    if (objType == "table" || objType == "column") {
        CatalogManager::QualifiedName temporaryName;
        if (CatalogManager::parseQualifiedName(
                stmt->objectName, temporaryName) &&
            !temporaryName.name.empty()) {
            const bool temporarySchema = temporaryName.schema.empty() ||
                temporaryName.schema == "pg_temp" ||
                temporaryName.schema.rfind("pg_temp_", 0) == 0;
            const bool sessionTemporary = temporarySchema &&
                (s.tempTables.count(temporaryName.name) != 0 ||
                 s.transientTempTables.count(temporaryName.name) != 0);
            if (sessionTemporary) {
                const std::string physicalName =
                    tempTablePrefix(s, temporaryName.name);
                protectWrite(true);
                const DBStatus status = objType == "table"
                    ? g_engine.commentOnTable(
                          s.currentDB, physicalName,
                          stmt->isNull ? std::string() : stmt->comment)
                    : g_engine.commentOnColumn(
                          s.currentDB, physicalName, stmt->columnName,
                          stmt->isNull ? std::string() : stmt->comment);
                if (status != DBStatus::OK) {
                    std::cout << "ERROR: COMMENT ON " << stmt->objectType
                              << " failed (SQLSTATE "
                              << sqlstateForDBStatus(status) << ')'
                              << std::endl;
                    return true;
                }
                txn.recordUpdate(
                    DdlObjectKind::Table, physicalName,
                    objType == "column" ? stmt->columnName : std::string());
                restore.undo = {};
                if (!txn.commit()) return true;
                std::cout << "COMMENT" << std::endl;
                return false;
            }
        }
    }

    Oid classOid = INVALID_OID;
    Oid objectOid = INVALID_OID;
    int32_t objectSubId = 0;
    DdlObjectKind ddlKind = DdlObjectKind::Table;
    std::string ddlName = stmt->objectName;
    std::string ddlExtra;
    std::string compatibilityStorageName;
    bool writeTableCompatibilityComment = false;
    bool writeColumnCompatibilityComment = false;

    CatalogManager* catalog = nullptr;
    try {
        catalog = &g_engine.catalogService().get(s.currentDB);
        if (objType == "table" || objType == "column" ||
            objType == "index" || objType == "view" ||
            objType == "materialized view" || objType == "sequence") {
            auto relation = catalog->resolveRelationSnapshot(
                stmt->objectName, searchPath);
            // Embedded callers and clusters created before catalog wiring can
            // legitimately have a durable heap without pg_class identity.
            // Promote only a proven heap target before accepting COMMENT;
            // never fall back to a name-only comment row.  The surrounding
            // database snapshot makes this migration atomic with the comment.
            if (!relation && (objType == "table" || objType == "column")) {
                const std::string physicalName =
                    resolveTableName(s, stmt->objectName);
                if (g_engine.tableExists(s.currentDB, physicalName)) {
                    const CatalogManager::QualifiedName logicalName =
                        CatalogService::logicalName(physicalName);
                    const std::string logicalSchema =
                        logicalName.schema.empty()
                            ? "public" : logicalName.schema;
                    const auto nameSpace =
                        catalog->getNamespaceByName(logicalSchema);
                    const TableSchema table = g_engine.getTableSchema(
                        s.currentDB, physicalName);
                    if (!nameSpace || table.len() == 0) {
                        std::cout << "ERROR: relation \""
                                  << stmt->objectName
                                  << "\" has incomplete catalog migration "
                                     "metadata (SQLSTATE XX001)"
                                  << std::endl;
                        return true;
                    }
                    // Legacy heap registration changes other catalog families.
                    if (!useSnapshot && !txn.enableSnapshotRollback())
                        throw DbError("58030", "could not save the legacy relation catalog before migration");
                    useSnapshot = true;
                    txn.markSnapshotDirty();
                    registerTableInCatalog(
                        *catalog, table, logicalSchema, logicalName.name);
                    relation = catalog->getClassByName(
                        logicalName.name, nameSpace->oid);
                }
            }
            if (!relation) {
                std::cout << "ERROR: relation \"" << stmt->objectName
                          << "\" does not exist (SQLSTATE 42P01)"
                          << std::endl;
                return true;
            }
            const char expectedKind = objType == "index" ? 'i'
                : objType == "view" ? 'v'
                : objType == "materialized view" ? 'm'
                : objType == "sequence" ? 'S' : 'r';
            if (relation->relkind != expectedKind && objType != "column") {
                std::cout << "ERROR: \"" << stmt->objectName
                          << "\" is not a " << objType
                          << " (SQLSTATE 42809)" << std::endl;
                return true;
            }
            if (objType == "column" &&
                relation->relkind != 'r' && relation->relkind != 'v' &&
                relation->relkind != 'm') {
                std::cout << "ERROR: \"" << stmt->objectName
                          << "\" has no columns (SQLSTATE 42809)"
                          << std::endl;
                return true;
            }

            classOid = PgClassOid_Class;
            objectOid = relation->oid;
            if (objType == "column") {
                const auto attribute = catalog->getAttribute(
                    relation->oid, stmt->columnName);
                if (!attribute) {
                    std::cout << "ERROR: column \"" << stmt->columnName
                              << "\" does not exist (SQLSTATE 42703)"
                              << std::endl;
                    return true;
                }
                objectSubId = attribute->attnum;
                ddlExtra = stmt->columnName;
            }

            const auto relationNamespace =
                catalog->getNamespace(relation->relnamespace);
            if (!relationNamespace) {
                std::cout << "ERROR: relation namespace metadata is corrupt "
                             "(SQLSTATE XX001)" << std::endl;
                return true;
            }
            compatibilityStorageName =
                relationNamespace->nspname == "public"
                    ? relation->relname
                    : relationNamespace->nspname + "__" + relation->relname;
            if (objType == "table") {
                ddlKind = DdlObjectKind::Table;
                writeTableCompatibilityComment = true;
            } else if (objType == "column") {
                ddlKind = relation->relkind == 'v'
                    ? DdlObjectKind::View
                    : relation->relkind == 'm'
                        ? DdlObjectKind::MaterializedView
                        : DdlObjectKind::Table;
                writeColumnCompatibilityComment = relation->relkind == 'r';
            } else if (objType == "index") {
                ddlKind = DdlObjectKind::Index;
            } else if (objType == "view") {
                ddlKind = DdlObjectKind::View;
            } else if (objType == "materialized view") {
                ddlKind = DdlObjectKind::MaterializedView;
            } else {
                ddlKind = DdlObjectKind::Sequence;
            }
        } else if (objType == "schema") {
            CatalogManager::QualifiedName schemaName;
            if (!CatalogManager::parseQualifiedName(
                    stmt->objectName, schemaName) ||
                !schemaName.schema.empty() || schemaName.name.empty()) {
                std::cout << "ERROR: invalid schema name (SQLSTATE 42601)"
                          << std::endl;
                return true;
            }
            const auto nameSpace =
                catalog->getNamespaceByName(schemaName.name);
            if (!nameSpace) {
                std::cout << "ERROR: schema \"" << schemaName.name
                          << "\" does not exist (SQLSTATE 3F000)"
                          << std::endl;
                return true;
            }
            classOid = PgClassOid_Namespace;
            objectOid = nameSpace->oid;
            ddlKind = DdlObjectKind::Schema;
            ddlName = schemaName.name;
        } else if (objType == "type") {
            CatalogManager::QualifiedName typeName;
            if (!CatalogManager::parseQualifiedName(
                    stmt->objectName, typeName) || typeName.name.empty()) {
                std::cout << "ERROR: invalid type name (SQLSTATE 42601)"
                          << std::endl;
                return true;
            }
            std::optional<PgTypeRow> type;
            if (!typeName.schema.empty()) {
                const auto nameSpace =
                    catalog->getNamespaceByName(typeName.schema);
                if (nameSpace) {
                    type = catalog->getTypeByName(
                        typeName.name, nameSpace->oid);
                }
            } else {
                for (const std::string& schema : searchPath) {
                    const auto nameSpace =
                        catalog->getNamespaceByName(schema);
                    if (!nameSpace) continue;
                    type = catalog->getTypeByName(
                        typeName.name, nameSpace->oid);
                    if (type) break;
                }
            }
            if (!type) {
                std::cout << "ERROR: type \"" << stmt->objectName
                          << "\" does not exist (SQLSTATE 42704)"
                          << std::endl;
                return true;
            }
            classOid = PgClassOid_Type;
            objectOid = type->oid;
            ddlKind = DdlObjectKind::Type;
        } else {
            std::cout << "ERROR: COMMENT ON " << stmt->objectType
                      << " is not supported (SQLSTATE 0A000)"
                      << std::endl;
            return true;
        }
    } catch (const std::exception& error) {
        std::cout << "ERROR: COMMENT catalog lookup failed: "
                  << error.what() << " (SQLSTATE XX000)" << std::endl;
        return true;
    }

    if (!catalog || classOid == INVALID_OID || objectOid == INVALID_OID) {
        std::cout << "ERROR: COMMENT target has no catalog identity "
                     "(SQLSTATE XX001)" << std::endl;
        return true;
    }

    protectWrite(writeTableCompatibilityComment || writeColumnCompatibilityComment);
    if (writeTableCompatibilityComment || writeColumnCompatibilityComment) {
        const std::string compatibilityComment =
            stmt->isNull ? std::string() : stmt->comment;
        const DBStatus status = writeTableCompatibilityComment
            ? g_engine.commentOnTable(
                  s.currentDB, compatibilityStorageName,
                  compatibilityComment)
            : g_engine.commentOnColumn(
                  s.currentDB, compatibilityStorageName,
                  stmt->columnName, compatibilityComment);
        if (status != DBStatus::OK) {
            std::cout << "ERROR: COMMENT compatibility metadata update failed "
                         "(SQLSTATE " << sqlstateForDBStatus(status) << ')'
                      << std::endl;
            return true;
        }
    }

    if (stmt->isNull || stmt->comment.empty()) {
        (void)catalog->removeDescription(
            objectOid, classOid, objectSubId);
    } else {
        catalog->setDescription(
            objectOid, classOid, objectSubId, stmt->comment);
    }
    if (!(useSnapshot ? catalog->persistAll() : catalog->persistDescriptions())) {
        std::cout << "ERROR: COMMENT catalog persistence failed "
                     "(SQLSTATE 58030)" << std::endl;
        return true;
    }
    txn.recordUpdate(ddlKind, ddlName, ddlExtra);
    restore.undo = {};
    if (!txn.commit()) return true;
    std::cout << "COMMENT" << std::endl;
    return false;
}

} // namespace dbms
