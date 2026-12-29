#include "permissions.h"

#include "commands/TableManage.h"
#include "commands/DdlTransaction.h"
#include "parser/parser.h"
#include "process/StatementNotice.h"
#include <algorithm>
#include <cctype>
#include <map>
#include <unordered_map>
#include "catalog/CatalogService.h"
#include "common/scram_sha256.h"
#include "common/DbError.h"
#include <filesystem>

#include <chrono>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <optional>
#include <sstream>
#include <unordered_set>

extern dbms::StorageEngine g_engine;

dbms::CatalogManager& authCatalog() {
    // This explicit cluster-catalog entry historically bootstraps only the
    // reserved directory/catalog, not a new user database or privileges.
    // Keep existing partial info catalogs and their role records unchanged.
    // Ordinary CatalogService::get never creates an absent database.
    const auto directory = g_engine.dbPath("info") / "pg_catalog";
    std::error_code error;
    std::filesystem::create_directories(directory, error);
    if (error || !std::filesystem::is_directory(directory, error) || error)
        throw dbms::DbError("58030", "cannot initialize reserved cluster catalog");
    return g_engine.catalogService().get("info");
}

void persistAuthCatalog() {
    authCatalog().persistAll();
}

// Physical restore can evict info after a lookup selects a generation.
// Keep one lease until the complete role check (including membership) ends.
// acquire() alone does not bootstrap the reserved directory or cache a cold model.
std::shared_ptr<const dbms::CatalogManager> readAuthCatalog() {
    auto& service = g_engine.catalogService();
    if (!service.has("info")) (void)authCatalog();
    return service.acquireReadOnly("info");
}

namespace {

std::optional<dbms::PgAuthIdRow> authByName(const std::string& name) {
    return readAuthCatalog()->getAuthIdByName(name);
}

enum class RoleSearch { Membership, InheritedPrivileges };

bool roleMemberRecursive(const dbms::CatalogManager& catalog, dbms::Oid memberOid, dbms::Oid roleOid,
                         std::unordered_set<dbms::Oid>& visited, RoleSearch search) {
    if (!visited.insert(memberOid).second) return false;
    for (const auto& membership : catalog.findAuthMemberships(memberOid)) {
        if (membership.roleid == roleOid) return true;
        // Membership and SET ROLE can cross a NOINHERIT role. Implicit
        // privileges stop there, after considering the direct edge above.
        if (search == RoleSearch::InheritedPrivileges) {
            const auto parent = catalog.getAuthId(membership.roleid);
            if (!parent || !parent->rolinherit) continue;
        }
        if (roleMemberRecursive(catalog, membership.roleid, roleOid, visited, search)) return true;
    }
    return false;
}

bool memberOf(const dbms::CatalogManager& catalog, dbms::Oid member, dbms::Oid role,
              RoleSearch search = RoleSearch::Membership) {
    std::unordered_set<dbms::Oid> visited;
    return roleMemberRecursive(catalog, member, role, visited, search);
}

bool adminViaRole(const dbms::CatalogManager& catalog, const dbms::PgAuthIdRow& member) {
    if (member.rolsuper) return true;
    if (!member.rolinherit) return false;
    const auto admin = catalog.getAuthIdByName("admin");
    return admin && memberOf(catalog, member.oid, admin->oid, RoleSearch::InheritedPrivileges);
}

bool parseValidUntil(const std::string& value,
                    std::chrono::system_clock::time_point& result) {
    if (value.empty() || value == "infinity") return false;
    std::string input = value;
    if (!input.empty() && input.back() == 'Z') input.pop_back();
    std::tm tm{};
    std::istringstream stream(input);
    stream >> std::get_time(&tm, "%Y-%m-%d %H:%M:%S");
    if (stream.fail()) {
        stream.clear();
        stream.str(input);
        stream >> std::get_time(&tm, "%Y-%m-%d");
    }
    if (stream.fail()) return false;
#if defined(_WIN32)
    const std::time_t seconds = _mkgmtime(&tm);
#else
    const std::time_t seconds = timegm(&tm);
#endif
    if (seconds == static_cast<std::time_t>(-1)) return false;
    result = std::chrono::system_clock::from_time_t(seconds);
    return true;
}

bool loginAllowed(const dbms::PgAuthIdRow& account) {
    if (!account.rolcanlogin) return false;
    if (account.rolvaliduntil.empty() || account.rolvaliduntil == "infinity") return true;
    std::chrono::system_clock::time_point expiry;
    if (!parseValidUntil(account.rolvaliduntil, expiry)) return false;
    return std::chrono::system_clock::now() < expiry;
}

} // namespace

bool roleExists(const std::string& roleName) {
    return authByName(roleName).has_value();
}

int createRole(const std::string& roleName) {
    if (roleExists(roleName)) return -1;
    dbms::PgAuthIdRow row;
    row.rolname = roleName;
    row.rolcanlogin = false;
    authCatalog().createAuthId(row);
    persistAuthCatalog();
    return 0;
}

bool dropRole(const std::string& roleName) {
    const auto role = authByName(roleName);
    if (!role) return false;
    const bool ok = authCatalog().dropAuthId(role->oid);
    if (ok) persistAuthCatalog();
    return ok;
}

namespace {

using dbms::DbError;
using dbms::Oid;
using dbms::PgAuthIdRow;
using dbms::PgAuthMembersRow;

struct MembershipCommand {
    std::vector<std::string> roles, recipients;
    std::string grantor;
    std::optional<bool> admin;
    bool cascade = false;
};

MembershipCommand parseMembershipCommand(const Session& session, const std::vector<std::string>& tokens,
                                         bool isGrant) {
    MembershipCommand command;
    size_t pos = 1;
    const size_t end = tokens.size() - (!tokens.empty() && tokens.back() == ";");
    const auto at = [&](const char* word) {
        return pos < end && dbms::SQLParser::toLower(tokens[pos]) == word;
    };
    const auto take = [&](const char* word) {
        if (!at(word)) return false;
        ++pos;
        return true;
    };
    const auto syntax = [&] {
        return DbError("42601", pos >= end ? "syntax error at end of input" :
                       "syntax error at or near \"" + tokens[pos] + "\"");
    };
    const auto identifier = [&](bool aliases) -> std::string {
        if (aliases) {
            if (take("current_role") || take("current_user")) return effectiveSessionRole(session);
            if (take("session_user")) return session.username;
        }
        if (pos >= end || at("to") || at("from") || at("with") || at("group") || at("user") ||
            at("current_role") || at("current_user") || at("session_user")) throw syntax();
        const auto& token = tokens[pos];
        dbms::CatalogManager::QualifiedName name;
        if (token.empty() || (token[0] != '"' && token[0] != '_' &&
            static_cast<unsigned char>(token[0]) < 128 && !std::isalpha(static_cast<unsigned char>(token[0]))) ||
            !dbms::CatalogManager::parseQualifiedName(token, name, true) ||
            !name.schema.empty() || name.name.empty()) throw syntax();
        ++pos;
        return name.name;
    };
    if (!isGrant && pos + 1 < end && dbms::SQLParser::toLower(tokens[pos + 1]) == "option") {
        if (!take("admin")) throw DbError("0A000", "only ADMIN OPTION can be revoked on a role");
        ++pos;
        if (!take("for")) throw syntax();
        command.admin = false;
    }
    do { command.roles.push_back(identifier(false)); } while (take(","));
    if (!take(isGrant ? "to" : "from")) throw syntax();
    do { command.recipients.push_back(identifier(true)); } while (take(","));
    if (isGrant && take("with")) {
        do {
            if (at("inherit") || at("set"))
                throw DbError("0A000", "per-membership INHERIT and SET options are not supported");
            if (!take("admin")) {
                if (pos + 1 < end)
                    throw DbError("42601", "unrecognized role option \"" + dbms::SQLParser::toLower(tokens[pos]) + "\"");
                throw syntax();
            }
            if (take("true") || take("option")) command.admin = true;
            else if (take("false")) command.admin = false;
            else throw syntax();
        } while (take(","));
    }
    if (take("granted")) {
        if (!take("by")) throw syntax();
        command.grantor = identifier(true);
    }
    if (!isGrant && !take("restrict")) command.cascade = take("cascade");
    if (pos != end) throw syntax();
    return command;
}

// Plan all grants for one role in memory. Multiple grantors can support
// the same membership. Removing one ADMIN edge invalidates delegated
// grants only after the last independent source of ADMIN has gone away.
class RoleGrants {
    using Key = std::pair<Oid, Oid>;
    std::vector<PgAuthMembersRow>& rows_;
    std::map<Key, size_t> grants_;
    std::unordered_map<Oid, std::vector<size_t>> delegated_;
    std::unordered_map<Oid, size_t> admins_;
    Oid role_;

public:
    RoleGrants(std::vector<PgAuthMembersRow>& rows, Oid role) : rows_(rows), role_(role) {
        for (size_t i = 0; i < rows.size(); ++i) {
            const auto& row = rows[i];
            if (row.roleid != role) continue;
            grants_.emplace(Key{row.member, row.grantor}, i);
            delegated_[row.grantor].push_back(i);
            if (row.admin_option) ++admins_[row.member];
        }
    }

    bool administrator(Oid member) const { return admins_.count(member) != 0; }

    // Follow incoming ADMIN grants to a root outside the proposed
    // recipients, so a grant cannot become its own source of authority.
    bool independentAdmin(Oid grantor, const std::unordered_set<Oid>& recipients,
                          const dbms::CatalogManager& catalog) const {
        std::unordered_set<Oid> seen = recipients;
        std::vector<Oid> pending{grantor};
        for (size_t i = 0; i < pending.size(); ++i) {
            Oid member = pending[i];
            if (!seen.insert(member).second) continue;
            const auto account = catalog.getAuthId(member);
            if (account && account->rolsuper) return true;
            for (auto it = grants_.lower_bound({member, 0});
                 it != grants_.end() && it->first.first == member; ++it) {
                if (rows_[it->second].admin_option) pending.push_back(it->first.second);
            }
        }
        return false;
    }

    bool grant(Oid member, Oid grantor, std::optional<bool> admin) {
        const auto [it, inserted] = grants_.emplace(Key{member, grantor}, rows_.size());
        if (inserted) {
            rows_.push_back({dbms::INVALID_OID, role_, member, grantor, admin.value_or(false)});
            return true;
        }
        auto& row = rows_[it->second];
        if (!admin || row.admin_option == *admin) return false;
        row.admin_option = *admin;
        return true;
    }

    bool revoke(Oid member, Oid grantor, bool adminOnly, bool cascade, bool& changed) {
        const auto it = grants_.find({member, grantor});
        if (it == grants_.end()) return false;
        std::vector<size_t> pending{it->second};
        for (size_t i = 0; i < pending.size(); ++i) {
            auto& row = rows_[pending[i]];
            if (row.roleid == dbms::INVALID_OID) continue;
            const bool hadAdmin = row.admin_option;
            if (i == 0 && adminOnly) {
                if (!hadAdmin) continue;
                row.admin_option = false;
            } else {
                row.roleid = dbms::INVALID_OID;
            }
            changed = true;
            if (!hadAdmin || --admins_.at(row.member) != 0) continue;
            const auto children = delegated_.find(row.member);
            if (children == delegated_.end()) continue;
            for (auto child : children->second) {
                if (rows_[child].roleid == dbms::INVALID_OID) continue;
                if (!cascade) throw DbError("2BP01", "dependent privileges exist");
                pending.push_back(child);
            }
        }
        return true;
    }
};

} // namespace

void executeRoleMembership(const Session& session, const std::vector<std::string>& tokens, bool isGrant) {
    const auto command = parseMembershipCommand(session, tokens, isGrant);
    if (g_engine.inTransaction() && g_engine.transactionDatabase() != "info")
        throw DbError("0A000", "role membership cannot join a transaction in another database");
    dbms::DdlTransaction transaction(g_engine, "info");
    if (!transaction.begin() || !g_engine.beginCreateTableUndo("info"))
        throw DbError("58030", "could not establish role membership transaction");
    if (g_engine.isReadOnly())
        throw DbError("25006", std::string("cannot execute ") + (isGrant ? "GRANT" : "REVOKE") +
                      " ROLE in a read-only transaction");

    const auto catalog = readAuthCatalog();
    const auto resolve = [&](const std::string& name) {
        const auto role = catalog->getAuthIdByName(name);
        if (!role) throw DbError("42704", "role \"" + name + "\" does not exist");
        return *role;
    };
    const auto actor = resolve(effectiveSessionRole(session));
    // PostgreSQL records superuser grants under its bootstrap role.
    // Locally initialized catalogs can have a different first user.
    constexpr Oid bootstrapOid = 10;
    const auto bootstrap = catalog->getAuthId(bootstrapOid);
    const bool hasBootstrap = bootstrap && bootstrap->rolsuper;
    std::vector<std::pair<Oid, std::string>> recipients;
    std::unordered_set<Oid> recipientIds;
    for (const auto& name : command.recipients) {
        const Oid id = resolve(name).oid;
        recipients.emplace_back(id, name);
        recipientIds.insert(id);
    }
    const auto explicitGrantor = command.grantor.empty() ? std::optional<PgAuthIdRow>{}
                                                         : std::optional<PgAuthIdRow>{resolve(command.grantor)};
    auto rows = catalog->authMembersSnapshot();
    std::unordered_map<Oid, std::vector<Oid>> parents;
    if (isGrant) {
        for (const auto& row : rows) parents[row.member].push_back(row.roleid);
    }
    std::vector<Oid> inherited;
    if (!actor.rolsuper) {
        for (const auto& name : catalog->inheritedPrivilegeRoleNames(actor.rolname))
            inherited.push_back(resolve(name).oid);
    }
    bool changed = false;
    std::unordered_set<Oid> revokedRoles;
    for (const auto& roleName : command.roles) {
        const auto role = resolve(roleName);
        // A repeated REVOKE target sees the same pre-statement tuples
        // (and missing-member warnings) in PostgreSQL 18.6. It cannot
        // update a membership tuple twice in the same command.
        const bool repeated = !isGrant && !revokedRoles.insert(role.oid).second;
        if (repeated) rows = catalog->authMembersSnapshot();
        RoleGrants grants(rows, role.oid);
        auto grantor = actor.rolsuper && hasBootstrap ? *bootstrap : actor;
        if (!actor.rolsuper) {
            const auto source = std::find_if(inherited.begin(), inherited.end(),
                [&](Oid id) { return grants.administrator(id); });
            // PostgreSQL checks raw membership for ADMIN, then needs an
            // inheritable path to select an implicit grantor.
            if (!role.rolsuper && source == inherited.end() && !explicitGrantor) {
                for (const auto& row : rows) {
                    if (row.roleid == role.oid && row.admin_option &&
                        memberOf(*catalog, actor.oid, row.member))
                        throw DbError("XX000", "no possible grantors");
                }
            }
            if (role.rolsuper || source == inherited.end())
                throw DbError("42501", std::string("permission denied to ") +
                              (isGrant ? "grant" : "revoke") + " role \"" + roleName + "\"");
            grantor = *catalog->getAuthId(*source);
        }
        if (explicitGrantor) {
            grantor = *explicitGrantor;
            if ((!actor.rolsuper && std::find(inherited.begin(), inherited.end(), grantor.oid) == inherited.end()) ||
                (isGrant && !(hasBootstrap ? grantor.oid == bootstrapOid : grantor.rolsuper) &&
                 !grants.administrator(grantor.oid)))
                throw DbError("42501", std::string("permission denied to ") +
                    (isGrant ? "grant privileges as" : "revoke privileges granted by") +
                    " role \"" + grantor.rolname + "\"");
        }
        if (isGrant) {
            // Every role is granted to the same recipient list. Any new
            // cycle must include an old path from a role to a recipient
            // (possibly zero hops), so search once per role, not per pair.
            std::unordered_set<Oid> ancestors{role.oid};
            std::vector<Oid> pending{role.oid};
            for (size_t i = 0; i < pending.size(); ++i) {
                const auto found = parents.find(pending[i]);
                if (found == parents.end()) continue;
                for (const auto parent : found->second)
                    if (ancestors.insert(parent).second) pending.push_back(parent);
            }
            for (const auto& [id, name] : recipients)
                if (ancestors.count(id))
                    throw DbError("0LP01", "role \"" + roleName + "\" is a member of role \"" + name + "\"");
            if (command.admin.value_or(false) && !grantor.rolsuper &&
                ((hasBootstrap && recipientIds.count(bootstrapOid)) ||
                 !grants.independentAdmin(grantor.oid, recipientIds, *catalog)))
                throw DbError("0LP01", "ADMIN option cannot be granted back to your own grantor");
        }
        bool roleChanged = false;
        for (const auto& [id, name] : recipients) {
            if (isGrant) {
                if (grants.grant(id, grantor.oid, command.admin)) {
                    changed = true;
                    continue;
                }
            } else if (grants.revoke(id, grantor.oid, command.admin.has_value(), command.cascade, roleChanged)) {
                continue;
            }
            dbms::emitStatementNotice({isGrant ? "NOTICE" : "WARNING", isGrant ? "00000" : "01000",
                "role \"" + name + "\" has " + (isGrant ? "already" : "not") +
                " been granted membership in role \"" + roleName + "\" by role \"" + grantor.rolname + "\""});
        }
        if (roleChanged) {
            if (repeated) throw DbError("XX000", "tuple already updated by self");
            changed = true;
        }
    }
    if (changed) {
        rows.erase(std::remove_if(rows.begin(), rows.end(),
            [](const auto& row) { return row.roleid == dbms::INVALID_OID; }), rows.end());
        auto& writer = authCatalog();
        g_engine.recordRoleMembershipUndo();
        writer.replaceAuthMembers(std::move(rows));
        if (!writer.persistAuthMembers())
            throw DbError("58030", "could not publish role memberships");
    }
    if (!transaction.commit()) throw DbError("58030", "could not commit role memberships");
}

int grantRoleToUser(const std::string& roleName, const std::string& username,
                    bool adminOption, const std::string& grantorName) {
    const auto role = authByName(roleName);
    const auto member = authByName(username);
    if (!role || !member) return -1;
    dbms::Oid grantorOid = role->oid;
    if (!grantorName.empty()) {
        const auto grantor = authByName(grantorName);
        if (!grantor) return -1;
        grantorOid = grantor->oid;
    }
    if (role->oid == member->oid || userIsMemberOfRole(roleName, username)) return -3;
    for (const auto& relation : authCatalog().findAuthMembers(role->oid)) {
        if (relation.member != member->oid) continue;
        if (!adminOption || relation.admin_option) return -2;
        auto upgraded = relation;
        upgraded.admin_option = true;
        upgraded.grantor = grantorOid;
        if (!authCatalog().updateAuthMember(relation.oid, upgraded)) return -1;
        persistAuthCatalog();
        return 0;
    }
    dbms::PgAuthMembersRow relation;
    relation.roleid = role->oid;
    relation.member = member->oid;
    relation.grantor = grantorOid;
    relation.admin_option = adminOption;
    authCatalog().addAuthMember(relation);
    persistAuthCatalog();
    return 0;
}

bool revokeRoleFromUser(const std::string& roleName, const std::string& username) {
    const auto role = authByName(roleName);
    const auto member = authByName(username);
    if (!role || !member) return false;
    const bool ok = authCatalog().removeAuthMember(role->oid, member->oid);
    if (ok) persistAuthCatalog();
    return ok;
}

bool revokeRoleAdminOption(const std::string& roleName, const std::string& username) {
    const auto role = authByName(roleName);
    const auto member = authByName(username);
    if (!role || !member) return false;
    for (const auto& relation : authCatalog().findAuthMembers(role->oid)) {
        if (relation.member != member->oid || !relation.admin_option) continue;
        auto updated = relation;
        updated.admin_option = false;
        const bool ok = authCatalog().updateAuthMember(relation.oid, updated);
        if (ok) persistAuthCatalog();
        return ok;
    }
    return false;
}

bool hasRoleAdminOption(const std::string& roleName, const std::string& grantorName) {
    const auto catalog = readAuthCatalog();
    const auto role = catalog->getAuthIdByName(roleName);
    const auto grantor = catalog->getAuthIdByName(grantorName);
    if (!role || !grantor) return false;
    for (const auto& relation : catalog->findAuthMembers(role->oid)) {
        if (relation.member == grantor->oid && relation.admin_option) return true;
    }
    return false;
}

std::vector<std::string> getUserRoles(const std::string& username) {
    std::vector<std::string> roles;
    const auto catalog = readAuthCatalog();
    const auto member = catalog->getAuthIdByName(username);
    if (!member) return roles;
    for (const auto& relation : catalog->findAuthMemberships(member->oid)) {
        const auto role = catalog->getAuthId(relation.roleid);
        if (role) roles.push_back(role->rolname);
    }
    return roles;
}

bool userIsMemberOfRole(const std::string& username, const std::string& roleName) {
    const auto catalog = readAuthCatalog();
    const auto member = catalog->getAuthIdByName(username);
    const auto role = catalog->getAuthIdByName(roleName);
    return member && role && memberOf(*catalog, member->oid, role->oid);
}

bool userHasRole(const std::string& username, const std::string& roleName) {
    const auto catalog = readAuthCatalog();
    const auto member = catalog->getAuthIdByName(username);
    if (!member || !member->rolinherit) return false;
    const auto role = catalog->getAuthIdByName(roleName);
    return role && memberOf(*catalog, member->oid, role->oid, RoleSearch::InheritedPrivileges);
}

bool userIsAdminViaRole(const std::string& username) {
    const auto catalog = readAuthCatalog();
    const auto member = catalog->getAuthIdByName(username);
    return member && adminViaRole(*catalog, *member);
}

bool canSetRole(const std::string& sessionUser, const std::string& targetRole) {
    const auto catalog = readAuthCatalog();
    const auto session = catalog->getAuthIdByName(sessionUser);
    const auto target = catalog->getAuthIdByName(targetRole);
    if (!session || !target) return false;
    if (session->rolsuper || session->oid == target->oid) return true;
    // Explicit SET ROLE follows membership itself; rolinherit only controls
    // automatic privilege inheritance and must not grant implicit SET ROLE.
    return memberOf(*catalog, session->oid, target->oid);
}

bool canAlterTableOwner(const std::string& sessionUser,
                        const std::string& effectiveRole,
                        const std::string& tableOwner,
                        const std::string& targetOwner) {
    const auto actor = authByName(effectiveRole);
    if (!actor || !roleExists(targetOwner)) return false;
    if (actor->rolsuper) return true;
    if (actor->rolname != tableOwner) return false;
    return canSetRole(sessionUser, targetOwner);
}

[[noreturn]] void denyTableAccess(const std::string& table) {
    // Pass SQLSTATE separately and report the SQL name, not the on-disk key.
    throw dbms::DbError("42501", "permission denied for table " +
        dbms::CatalogService::logicalName(table).name);
}

std::string effectiveSessionRole(const Session& session) {
    return session.effectiveUser();
}

bool sessionIsAdmin(const Session& session) {
    const std::string role = effectiveSessionRole(session);
    // Unit-level callers may intentionally use an unauthenticated synthetic
    // Session with permission=1. Network sessions always carry an auth user,
    // so SET ROLE correctly drops inherited administrator privileges there.
    if (session.authenticatedUser.empty()) {
        return session.permission == 1 || userIsAdminViaRole(role);
    }
    return permissionQuery(role) == 1;
}

int checkPasswordStrength(const std::string& password) {
    int score = 0;
    if (password.length() >= 6) score += 20;
    if (password.length() >= 8) score += 20;
    bool hasLower = false, hasUpper = false, hasDigit = false, hasSpecial = false;
    for (char c : password) {
        if (c >= 'a' && c <= 'z') hasLower = true;
        else if (c >= 'A' && c <= 'Z') hasUpper = true;
        else if (c >= '0' && c <= '9') hasDigit = true;
        else hasSpecial = true;
    }
    if (hasLower) score += 15;
    if (hasUpper) score += 15;
    if (hasDigit) score += 15;
    if (hasSpecial) score += 15;
    return score;
}

std::string passwordStrengthMessage(int score) {
    if (score >= 80) return "strong";
    if (score >= 50) return "medium";
    return "weak";
}

bool getStoredUserPassword(const std::string& username, std::string& storedPassword) {
    const auto account = authByName(username);
    if (!account || !loginAllowed(*account)) return false;
    storedPassword = account->rolpassword;
    return true;
}

bool verifyUserPassword(const std::string& username, const std::string& password) {
    std::string storedPassword;
    if (!getStoredUserPassword(username, storedPassword)) return false;
    return storedPassword.rfind("SCRAM-SHA-256$", 0) == 0 &&
           dbms::scram::verifyPassword(password, storedPassword);
}

int login(const std::string& username, const std::string& password) {
    if (verifyUserPassword(username, password)) {
        std::cout << "successfully login" << std::endl;
        return 1;
    }
    std::cout << "wrong username or password" << std::endl;
    return -1;
}

int permissionQuery(const std::string& username) {
    const auto catalog = readAuthCatalog();
    const auto account = catalog->getAuthIdByName(username);
    if (!account) return -1;
    return (account->rolname == "admin" || adminViaRole(*catalog, *account)) ? 1 : 0;
}

int createUser(const user& newUser) {
    if (roleExists(newUser.username)) return -1;
    const std::string verifier = newUser.password.rfind("SCRAM-SHA-256$", 0) == 0
                                     ? newUser.password
                                     : dbms::scram::makeRandomVerifier(newUser.password);
    dbms::PgAuthIdRow row;
    row.rolname = newUser.username;
    row.rolpassword = verifier;
    row.rolcanlogin = true;
    row.rolsuper = newUser.permission == "1" || newUser.permission == "admin";
    row.rolcreaterole = row.rolsuper;
    row.rolcreatedb = row.rolsuper;
    authCatalog().createAuthId(row);
    persistAuthCatalog();
    return 0;
}

bool renameUser(const std::string& oldName, const std::string& newName) {
    const auto account = authByName(oldName);
    if (!account || authByName(newName)) return false;
    auto updated = *account;
    updated.rolname = newName;
    const bool ok = authCatalog().updateAuthId(account->oid, updated);
    if (ok) persistAuthCatalog();
    return ok;
}

bool deleteUser(const std::string& username) {
    return dropRole(username);
}
