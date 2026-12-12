#include "parser/GroupingQueryShape.h"
#include "commands/CopyInputOrder.h"
#include "commands/AnalyzedRangeInput.h"
#include "catalog/pg_owned_catalog_query.h"
#include "common/InternalCharCodec.h"
#include "catalog/RelationSearchPath.h"
#include "catalog/type_catalog.h"
#include "catalog/SystemCatalogRows.h"
#include "expression/StoredRegtypeValue.h"
#include "common/OidInput.h"
#include "common/PgLsnCodec.h"
#include "common/PgNameCodec.h"
#include "NetworkServer.h"
#include "SimpleQueryResultScope.h"
#include "CopyQuery.h"
#include "common/version.h"
#include "common/DbError.h"
#include "types/numeric.h"
#include "common/CharacterColumn.h"
#include "common/SqlTrivia.h"
#include "common/SqlArrayText.h"
#include "common/SqlSyntax.h"
#include "common/Utf8.h"
#include "expression/BitwiseOperator.h"
#include "expression/LogarithmFunctions.h"
#include "expression/DegreeTrigonometry.h"
#include "expression/NumericScaleFunctions.h"
#include "expression/TrimFunctions.h"
#include "commands/DmlExecutor.h"
#include "commands/ViewWriteShape.h"
#include "commands/CopyRelation.h"
#include "executor/ExecutionPlan.h"
#include "parser/BetweenSyntax.h"
#include "parser/CompositeExpansionSyntax.h"
#include "parser/UpdateAssignmentTarget.h"
#include "TableManage.h"
#include "permissions.h"
#include "PostgresProtocol.h"
#include "Session.h"
#include "network/ConnectionPool.h"
#include "TLSWrapper.h"
#include "utils/pg_hba.h"
#include "common/scram_sha256.h"
#include "common/FeatureGate.h"
#include "common/NotificationManager.h"
#include "catalog/CatalogService.h"
#include "catalog/namespace_query.h"
#include "catalog/pg_stats_query.h"
#include "catalog/MaintenanceProgressView.h"
#include "catalog/pg_sequence_query.h"
#include "catalog/systables.h"
#include "expression/regtype_input.h"
#include "common/DateType.h"
#include "common/TemporalStorageCodec.h"
#include "common/ZonedClockInput.h"
#include "common/TimeZoneRules.h"
#include "common/BooleanCodec.h"
#include "common/WorkMemUtilityContext.h"
#include "common/TrackedSessionSettings.h"
#include "expression/SessionSettingProjection.h"
#include "transaction/StatementInterruptGuard.h"
#include "common/IntegerTextCodec.h"
#include "common/NetworkValue.h"
#include "common/GeometryValue.h"
#include "PostgresNumeric.h"
#include "types/bytea.h"
#include "types/money.h"
#include "types/xml.h"
#include "types/jsonb.h"
#include "types/tsvector.h"
#include "process/SqlStats.h"
#include "process/RuntimeStats.h"
#include "process/OutputCapture.h"
#include "process/StatementNotice.h"
#include "process/AdvisoryLockManager.h"
#include "utils/prepared_stmts.h"
#include "utils/interval.h"
#include "Config.h"
#include "parser/parser.h"
#include "expression/expr_helper.h"
#include "expression/ExprEvaluator.h"
#include "expression/aggregate_type.h"
#include "expression/function_namespace.h"
#include <netinet/tcp.h>

#include <algorithm>
#include <arpa/inet.h>
#include <cctype>
#include <chrono>
#include <charconv>
#include <cerrno>
#include <cmath>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <functional>
#include <iostream>
#include <limits>
#include <map>
#include <string_view>
#include <memory>
#include <mutex>
#include <poll.h>
#include <random>
#include <set>
#include <tuple>
#include <signal.h>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>
#include <sys/socket.h>
#include <sys/random.h>
#include <unistd.h>

// External globals from main.cpp
extern dbms::StorageEngine g_engine;
extern dbms::Config g_config;

// Forward declare execute() and logSlowQuery() from main.cpp
extern bool execute(const std::string& rawSql, Session& s);
extern std::string resolveTableName(Session& s, const std::string& name);
extern double g_slowQueryThresholdMs;
extern void logSlowQuery(const std::string& sql, double ms,
                         const std::string& username,
                         const std::string& dbname);

namespace dbms {

static ServerStats g_stats;

// Process list: active connections
static std::mutex g_processMutex;
static std::map<uint64_t, ProcessInfo> g_processList;
static std::set<std::string> g_droppingDatabases;
struct BackendKeyEntry {
    uint32_t secretKey = 0;
    std::weak_ptr<SessionInterruptState> interruptState;
};
static std::map<uint64_t, BackendKeyEntry> g_backendKeys;
static uint64_t g_nextProcessId = 1;
static std::mutex g_roleConnectionMutex;
static std::unordered_map<std::string, int> g_roleConnections;
static std::atomic<bool> g_serverStopRequested{false};
static volatile sig_atomic_t g_signalStopRequested = 0;
static std::atomic<int> g_listenFd{-1};
static std::mutex g_clientFdMutex;

static std::set<int> g_clientFds;

void registerClientFd(int fd) {
    std::lock_guard<std::mutex> lock(g_clientFdMutex);
    g_clientFds.insert(fd);
}

void unregisterClientFd(int fd) {
    std::lock_guard<std::mutex> lock(g_clientFdMutex);
    g_clientFds.erase(fd);
}

void shutdownActiveClients() {
    std::lock_guard<std::mutex> lock(g_clientFdMutex);
    for (const int fd : g_clientFds) {
        ::shutdown(fd, SHUT_RDWR);
    }
}

void serverSignalHandler(int) {
    g_signalStopRequested = 1;
}

struct ServerSignalGuard {
    struct sigaction oldTerm{};
    struct sigaction oldInt{};
    bool installed = false;

    bool install() {
        struct sigaction action{};
        action.sa_handler = serverSignalHandler;
        sigemptyset(&action.sa_mask);
        action.sa_flags = 0;
        if (::sigaction(SIGTERM, &action, &oldTerm) != 0 ||
            ::sigaction(SIGINT, &action, &oldInt) != 0) {
            return false;
        }
        installed = true;
        return true;
    }

    ~ServerSignalGuard() {
        if (!installed) return;
        ::sigaction(SIGTERM, &oldTerm, nullptr);
        ::sigaction(SIGINT, &oldInt, nullptr);
    }
};

ServerStats& getServerStats() {
    return g_stats;
}

uint32_t randomBackendSecret() {
    uint32_t secret = 0;
    while (secret == 0) {
        const ssize_t received = ::getrandom(&secret, sizeof(secret), 0);
        if (received == static_cast<ssize_t>(sizeof(secret))) continue;
        std::random_device device;
        secret = (static_cast<uint32_t>(device()) << 16) ^
                 static_cast<uint32_t>(device());
    }
    return secret;
}

BackendRegistration registerProcess(
    const std::string& user, const std::string& host, const std::string& db,
    const std::shared_ptr<SessionInterruptState>& interruptState) {
    std::lock_guard<std::mutex> lock(g_processMutex);
    if (g_droppingDatabases.count(db) != 0 || !g_engine.databaseExists(db)) {
        return {};
    }
    uint64_t pid = g_nextProcessId++;
    ProcessInfo info;
    info.id = pid;
    info.user = user;
    info.host = host;
    info.db = db;
    info.command = "Sleep";
    info.timeSec = 0.0;
    info.state = "idle";
    info.info = "";
    info.connectTime = std::chrono::steady_clock::now();
    g_processList[pid] = std::move(info);
    const uint32_t secretKey = randomBackendSecret();
    g_backendKeys[pid] = BackendKeyEntry{secretKey, interruptState};
    return BackendRegistration{pid, secretKey};
}

bool reserveDatabaseDrop(const std::string& db) {
    std::lock_guard<std::mutex> lock(g_processMutex);
    if (g_droppingDatabases.count(db) != 0) return false;
    for (const auto& [pid, process] : g_processList) {
        (void)pid;
        if (process.db == db) return false;
    }
    g_droppingDatabases.insert(db);
    return true;
}

void releaseDatabaseDrop(const std::string& db) {
    std::lock_guard<std::mutex> lock(g_processMutex);
    g_droppingDatabases.erase(db);
}

bool trySwitchProcessDb(uint64_t pid, const std::string& db) {
    std::lock_guard<std::mutex> lock(g_processMutex);
    if (g_droppingDatabases.count(db) != 0 ||
        (db != "information_schema" && !g_engine.databaseExists(db))) {
        return false;
    }
    const auto it = g_processList.find(pid);
    if (it != g_processList.end()) it->second.db = db;
    return true;
}

bool isServerTransportAllowed(bool tlsEnabled, bool allowPlaintext) {
    return tlsEnabled || allowPlaintext;
}

bool tryReserveConnectionSlot() {
    int active = g_stats.activeConnections.load(std::memory_order_relaxed);
    const int maximum = g_stats.maxConnections.load(std::memory_order_relaxed);
    while (active < maximum) {
        if (g_stats.activeConnections.compare_exchange_weak(
                active, active + 1, std::memory_order_acq_rel,
                std::memory_order_relaxed)) {
            return true;
        }
    }
    return false;
}

void releaseConnectionSlot() {
    int active = g_stats.activeConnections.load(std::memory_order_relaxed);
    while (active > 0) {
        if (g_stats.activeConnections.compare_exchange_weak(
                active, active - 1, std::memory_order_acq_rel,
                std::memory_order_relaxed)) {
            return;
        }
    }
}

bool tryReserveRoleConnection(const dbms::PgAuthIdRow& account) {
    if (account.rolsuper || account.rolconnlimit < 0) return true;
    std::lock_guard<std::mutex> lock(g_roleConnectionMutex);
    int& active = g_roleConnections[account.rolname];
    if (active >= account.rolconnlimit) return false;
    ++active;
    return true;
}

void releaseRoleConnection(const std::string& roleName) {
    std::lock_guard<std::mutex> lock(g_roleConnectionMutex);
    auto it = g_roleConnections.find(roleName);
    if (it == g_roleConnections.end()) return;
    if (--it->second <= 0) g_roleConnections.erase(it);
}

void updateProcessInfo(uint64_t pid, const std::string& command,
                       const std::string& state, const std::string& info) {
    std::lock_guard<std::mutex> lock(g_processMutex);
    auto it = g_processList.find(pid);
    if (it != g_processList.end()) {
        it->second.command = command;
        it->second.state = state;
        it->second.info = info;
        if (state == "active" || state == "executing")
            it->second.lastQuery = info;
    }
}

void updateProcessDb(uint64_t pid, const std::string& db) {
    std::lock_guard<std::mutex> lock(g_processMutex);
    auto it = g_processList.find(pid);
    if (it != g_processList.end()) {
        it->second.db = db;
    }
}

void unregisterProcess(uint64_t pid) {
    std::lock_guard<std::mutex> lock(g_processMutex);
    g_processList.erase(pid);
    g_backendKeys.erase(pid);
}

bool cancelBackend(uint64_t pid) {
    std::lock_guard<std::mutex> lock(g_processMutex);
    auto it = g_processList.find(pid);
    if (it == g_processList.end()) return false;
    it->second.cancelRequested = true;
    const auto key = g_backendKeys.find(pid);
    if (key != g_backendKeys.end()) {
        if (const auto state = key->second.interruptState.lock();
            state && state->queryActive.load(std::memory_order_acquire)) {
            state->cancelRequested.store(true, std::memory_order_release);
        }
    }
    return true;
}

bool terminateBackend(uint64_t pid) {
    std::lock_guard<std::mutex> lock(g_processMutex);
    auto it = g_processList.find(pid);
    if (it == g_processList.end()) return false;
    it->second.terminateRequested = true;
    const auto key = g_backendKeys.find(pid);
    if (key != g_backendKeys.end()) {
        if (const auto state = key->second.interruptState.lock()) {
            state->terminateRequested.store(true, std::memory_order_release);
        }
    }
    return true;
}

bool cancelBackend(uint32_t pid, uint32_t secretKey) {
    std::lock_guard<std::mutex> lock(g_processMutex);
    const auto key = g_backendKeys.find(pid);
    if (key == g_backendKeys.end() || key->second.secretKey != secretKey) {
        return false;
    }
    const auto state = key->second.interruptState.lock();
    if (!state || !state->queryActive.load(std::memory_order_acquire)) {
        return false;
    }
    state->timeoutRequested.store(false, std::memory_order_release);
    state->cancelRequested.store(true, std::memory_order_release);
    const auto process = g_processList.find(pid);
    if (process != g_processList.end()) process->second.cancelRequested = true;
    return true;
}

std::vector<ProcessInfo> getProcessList() {
    std::lock_guard<std::mutex> lock(g_processMutex);
    std::vector<ProcessInfo> result;
    auto now = std::chrono::steady_clock::now();
    for (auto& kv : g_processList) {
        ProcessInfo info = kv.second;
        auto elapsed = std::chrono::duration<double>(now - info.connectTime).count();
        info.timeSec = elapsed;
        result.push_back(std::move(info));
    }
    return result;
}

namespace {

std::string renderProtocolTimestamptzText(const std::string&, const Session&);

// Protocol analysis also resolves relations, routines and types through the
// current session. It runs outside Main's execution scope, and must not rely
// on a previous query/error leaving a thread-local session behind. Keep this
// ownership bounded even when a handler continues, throws, or rents a backend.
class ProtocolSessionScope {
public:
    explicit ProtocolSessionScope(Session& session) : previous_(currentSession()) {
        setCurrentSession(&session);
    }
    ~ProtocolSessionScope() { setCurrentSession(previous_); }
    ProtocolSessionScope(const ProtocolSessionScope&) = delete;
    ProtocolSessionScope& operator=(const ProtocolSessionScope&) = delete;
private:
    Session* previous_;
};

struct QueryNotice {
    std::string severity;
    std::string sqlState;
    std::string message;
};

struct QueryResult {
    bool error = false;
    std::string errorMessage;
    std::string sqlState = "XX000";
    bool resultSet = false;
    std::vector<std::string> columns;
    std::vector<std::string> columnTypes;
    std::vector<PgColumnDescription> columnDescriptions;
    std::vector<std::vector<std::string>> rows;
    std::vector<std::vector<bool>> nulls;
    std::vector<QueryNotice> notices;
    std::string commandTag;
    QueryRowDescriptor rowDescriptor;
    std::optional<PreparedQueryRows> typedRows;
    std::optional<QueryRowDescriptor> typedRowDescriptor;
};

struct ProtocolPortal {
    ProtocolPortal() = default;
    ProtocolPortal(std::string statementName, std::string query,
                   std::string sourceQuery,
                   std::vector<uint32_t> sourceParameterOids,
                   std::vector<uint16_t> formats)
        : statement(std::move(statementName)),
          sql(std::move(query)),
          preparedSql(std::move(sourceQuery)),
          parameterOids(std::move(sourceParameterOids)),
          resultFormats(std::move(formats)), defined(true) {}

    std::string statement;
    std::string sql;
    std::string preparedSql;
    std::vector<uint32_t> parameterOids;
    std::vector<uint16_t> resultFormats;
    std::optional<DbError> rowCountError;
    // Allocation precedes input conversion and plan acquisition. A failed
    // Bind can leave a real, undefined portal, never the replaced result.
    bool defined = false;
    QueryResult result;
    size_t rowOffset = 0;
    bool executed = false;
    bool completed = false;
};

std::string lowerAscii(std::string value) {
    std::transform(value.begin(), value.end(), value.begin(), [](unsigned char ch) {
        return static_cast<char>(std::tolower(ch));
    });
    return value;
}

bool splitStartupOptions(const std::string& raw,
                         std::vector<std::string>& arguments,
                         std::string& error) {
    std::string current;
    bool escaped = false;
    for (unsigned char ch : raw) {
        if (escaped) {
            current.push_back(static_cast<char>(ch));
            escaped = false;
        } else if (ch == '\\') {
            escaped = true;
        } else if (std::isspace(ch)) {
            if (!current.empty()) {
                arguments.push_back(std::move(current));
                current.clear();
            }
        } else {
            current.push_back(static_cast<char>(ch));
        }
    }
    if (escaped) {
        error = "invalid startup options: trailing backslash";
        return false;
    }
    if (!current.empty()) arguments.push_back(std::move(current));
    return true;
}

bool parseStartupOptionAssignments(
        const std::string& raw,
        std::vector<std::pair<std::string, std::string>>& assignments,
        std::string& error) {
    std::vector<std::string> arguments;
    if (!splitStartupOptions(raw, arguments, error)) return false;
    for (size_t i = 0; i < arguments.size(); ++i) {
        std::string assignment;
        if (arguments[i] == "-c") {
            if (++i == arguments.size()) {
                error = "invalid startup options: -c requires name=value";
                return false;
            }
            assignment = arguments[i];
        } else if (arguments[i].rfind("-c", 0) == 0 &&
                   arguments[i].size() > 2) {
            assignment = arguments[i].substr(2);
        } else if (arguments[i].rfind("--", 0) == 0 &&
                   arguments[i].size() > 2) {
            assignment = arguments[i].substr(2);
        } else {
            error = "invalid startup options: unsupported argument " +
                    arguments[i];
            return false;
        }
        const size_t equals = assignment.find('=');
        if (equals == std::string::npos || equals == 0) {
            error = "invalid startup options: expected name=value";
            return false;
        }
        assignments.emplace_back(assignment.substr(0, equals),
                                 assignment.substr(equals + 1));
    }
    return true;
}

bool applyStartupRuntimeParameter(Session& session,
                                  const std::string& rawName,
                                  const std::string& value,
                                  std::string& sqlState,
                                  std::string& error) {
    std::string name = lowerAscii(rawName);
    std::replace(name.begin(), name.end(), '-', '_');
    if (name == "application_name") {
        session.applicationName = value;
        return true;
    }
    if (name == "client_encoding") {
        std::string encoding = lowerAscii(value);
        encoding.erase(std::remove_if(encoding.begin(), encoding.end(),
                                      [](char ch) {
                                          return ch == '-' || ch == '_';
                                      }),
                       encoding.end());
        if (encoding != "utf8" && encoding != "unicode") {
            sqlState = "0A000";
            error = "client encoding \"" + value +
                    "\" is not supported; only UTF8 is available";
            return false;
        }
        session.clientEncoding = "UTF8";
        return true;
    }
    if (name == "search_path") {
        std::vector<std::string> entries;
        std::string canonical;
        if (!dbms::parseSessionSearchPath(value, entries, canonical)) {
            sqlState = "22023";
            error = "invalid value for parameter \"search_path\"";
            return false;
        }
        session.searchPath = std::move(canonical);
        return true;
    }
    if (name == "work_mem") {
        const auto parsed = parseWorkMemKb(value);
        if (!parsed) {
            sqlState = "22023";
            error = "invalid value for parameter \"work_mem\"";
            return false;
        }
        session.workMem.setStartup(*parsed);
        return true;
    }
    if (name == "lc_monetary") {
        if (!Money::localeAvailable(value)) {
            sqlState = "22023";
            error = "invalid value for parameter \"lc_monetary\": \"" +
                    value + "\"";
            return false;
        }
        session.lcMonetary = value;
        return true;
    }
    if (name == "timezone") {
        const std::string timezone = lowerAscii(value);
        if (timezone != "utc" && timezone != "gmt" && timezone != "z" &&
            timezone != "+00" && timezone != "+00:00" &&
            timezone != "-00" && timezone != "-00:00") {
            sqlState = "0A000";
            error = "startup TimeZone is not supported except for UTC";
            return false;
        }
        session.timezoneOffsetMinutes = 0;
        return true;
    }
    if (name == "datestyle") {
        std::string style = lowerAscii(value);
        style.erase(std::remove_if(style.begin(), style.end(),
                                   [](unsigned char ch) {
                                       return std::isspace(ch);
                                   }),
                    style.end());
        if (style != "iso,mdy") {
            sqlState = "0A000";
            error = "startup DateStyle is not supported except for ISO, MDY";
            return false;
        }
        return true;
    }
    if (name == "intervalstyle") {
        if (lowerAscii(value) != "postgres") {
            sqlState = "0A000";
            error = "startup IntervalStyle is not supported except for postgres";
            return false;
        }
        return true;
    }
    if (const auto parameter = findTimeoutParameter(name)) {
        if (*parameter == TimeoutParameter::Deadlock && !sessionIsAdmin(session)) {
            sqlState = "42501";
            error = "permission denied to set parameter \"" + rawName + "\"";
            return false;
        }
        const auto valueMs = parseTimeoutMs(value, timeoutMinimum(*parameter, name));
        if (!valueMs) {
            sqlState = "22023";
            error = "invalid value for parameter \"" + rawName + "\"";
            return false;
        }
        session.timeouts.setStartup(*parameter, *valueMs);
        return true;
    }
    sqlState = "42704";
    error = "unrecognized configuration parameter \"" + rawName + "\"";
    return false;
}

bool applyStartupParameters(const PgStartupMessage& startup,
                            Session& session,
                            std::string& sqlState,
                            std::string& error) {
    session.startupParameters = startup.parameters;
    const auto application = startup.parameters.find("application_name");
    if (application != startup.parameters.end()) {
        session.applicationName = application->second;
    }
    const auto encoding = startup.parameters.find("client_encoding");
    if (encoding != startup.parameters.end() &&
        !applyStartupRuntimeParameter(session, encoding->first,
                                      encoding->second, sqlState, error)) {
        return false;
    }

    const auto replication = startup.parameters.find("replication");
    if (replication != startup.parameters.end()) {
        const std::string mode = lowerAscii(replication->second);
        if (mode == "false" || mode == "off" || mode == "no" || mode == "0") {
            session.replicationMode = "false";
        } else if (mode == "true" || mode == "on" || mode == "yes" ||
                   mode == "1" || mode == "database") {
            session.replicationMode = mode == "database" ? "database" : "true";
            sqlState = "0A000";
            error = "replication protocol connections are not implemented";
            return false;
        } else {
            sqlState = "22023";
            error = "invalid value for parameter \"replication\": \"" +
                    replication->second + "\"";
            return false;
        }
    }

    static const std::set<std::string> special = {
        "user", "database", "options", "replication", "application_name",
        "client_encoding",
    };
    for (const auto& parameter : startup.parameters) {
        if (special.count(parameter.first)) continue;
        if (!applyStartupRuntimeParameter(session, parameter.first,
                                          parameter.second, sqlState, error)) {
            return false;
        }
    }

    const auto options = startup.parameters.find("options");
    if (options != startup.parameters.end()) {
        session.startupOptions = options->second;
        std::vector<std::pair<std::string, std::string>> assignments;
        if (!parseStartupOptionAssignments(options->second, assignments,
                                           error)) {
            sqlState = "42601";
            return false;
        }
        for (const auto& assignment : assignments) {
            if (!applyStartupRuntimeParameter(session, assignment.first,
                                              assignment.second, sqlState,
                                              error)) {
                return false;
            }
        }
    }
    session.defaultApplicationName = session.applicationName;
    session.defaultClientEncoding = session.clientEncoding;
    session.defaultSearchPath = session.searchPath;
    session.defaultTimeZone = session.timeZone;
    session.defaultLcMonetary = session.lcMonetary;
    return true;
}

std::map<std::string, std::string> mutableProtocolParameterStatuses(
        const Session& session,
        const std::string* previouslyReportedSuperuser = nullptr,
        const std::string* unchangedRoleFallback = nullptr) {
    const std::string effectiveRole = session.currentRole.empty()
                                          ? session.username
                                          : session.currentRole;
    // A metadata-only deferred transaction has not acquired database catalog
    // ownership. Reporting an unchanged role is an observation, not a reason
    // to acquire that ownership. The caller may reuse its already reported
    // value only while the effective role is unchanged.
    std::string superuser;
    if (previouslyReportedSuperuser) {
        superuser = *previouslyReportedSuperuser;
    } else {
        try {
            // Startup already bootstrapped the cluster catalog. A status
            // observation must not recreate its directory during a restore
            // rename gap, and must own its generation across peer eviction.
            const auto generation=g_engine.catalogService().acquire("info");
            const auto account = generation->getAuthIdByName(effectiveRole);
            superuser = account && account->rolsuper ? "on" : "off";
        } catch(const DbError& error) {
            // This is a wire observation, never an authorization decision.
            // A physical publication can temporarily evict the catalog while
            // owning its name. Only the same role may retain its last report;
            // other session GUCs must still be sent, and the next readable
            // publication is checked normally. Do not hide real I/O errors.
            const bool publicationConflict=error.sqlState()=="55P03" ||
                (error.sqlState()=="3D000" &&
                 !g_engine.catalogReadOwnership("info").mayReadCurrentFiles);
            if(!publicationConflict || !unchangedRoleFallback)throw;
            superuser=*unchangedRoleFallback;
        }
    }
    return {
        {"application_name", session.applicationName},
        {"client_encoding", session.clientEncoding},
        {"is_superuser", superuser},
        {"search_path", session.searchPath},
        {"lc_monetary", session.lcMonetary},
        {"session_authorization", session.username},
        {"TimeZone", session.timeZone},
    };
}

bool isIntegerParameterType(uint32_t typeOid) {
    return typeOid == 20 || typeOid == 21 || typeOid == 23 || typeOid == 26;
}

bool isNumericParameterType(uint32_t typeOid) {
    return typeOid == 700 || typeOid == 701 || typeOid == 1700;
}

std::string quoteProtocolText(const std::string& value, std::string& error) {
    if (value.find('\0') != std::string::npos) {
        error = "parameter contains a NUL byte";
        return {};
    }
    std::string literal;
    literal.reserve(value.size() + 2);
    literal.push_back('\'');
    for (char c : value) {
        if (c == '\'') literal.push_back('\'');
        literal.push_back(c);
    }
    literal.push_back('\'');
    return literal;
}

bool decodeBinaryUnsigned(const std::vector<uint8_t>& raw, size_t width, uint64_t& value) {
    if (raw.size() != width || width == 0 || width > sizeof(uint64_t)) return false;
    value = 0;
    for (uint8_t byte : raw) value = (value << 8) | byte;
    return true;
}

template <typename Floating>
std::string binaryFloatingParameterLiteral(Floating value, std::string& error) {
    if (std::isnan(value)) return "'NaN'";
    if (std::isinf(value)) return std::signbit(value) ? "'-Infinity'" : "'Infinity'";
    char buffer[64];
    const auto converted = std::to_chars(buffer, buffer + sizeof(buffer), value,
        std::chars_format::general, std::numeric_limits<Floating>::max_digits10);
    if (converted.ec != std::errc()) {
        error = "could not encode binary floating-point parameter";
        return {};
    }
    // Bind supplies the declared float OID's cast. Keep the input as text so
    // SQL integer/NUMERIC literal processing cannot lose -0 or re-interpret
    // non-finite spellings before that actual floating-point input function.
    return quoteProtocolText(std::string(buffer, converted.ptr), error);
}

// JSONB wire data is a version byte followed by JSON text, not our value
// tree's private storage. This shared receiver preserves input SQLSTATE.
std::string jsonbProtocolParameterText(const std::vector<uint8_t>& raw,bool binary,
                                     std::string& error,std::string& inputSqlState) {
    const auto invalid=[&](const char* state,const char* message) {
        inputSqlState=state;error=message;return std::string{};
    };
    if (binary && raw.empty())return invalid("08P01","insufficient data left in message");
    if (binary && raw.front()!=1)return invalid("XX000","unsupported jsonb version number");
    const std::string text(raw.begin()+(binary?1:0),raw.end());
    try {return JsonbValue::parse(text).toString();}
    catch(const DbError& failure) {inputSqlState=failure.sqlState();error=failure.what();return {};}
}

// interval_recv owns exactly sixteen network-order bytes. Preserve the
// three independent signed fields, including the two all-field infinities.
std::string intervalProtocolParameterText(const std::vector<uint8_t>& raw,
                                         std::string& error,
                                         std::string& inputSqlState) {
    if (raw.size() != 16) {
        inputSqlState = raw.size() < 16 ? "08P01" : "22P03";
        error = raw.size() < 16 ? "insufficient data left in message"
                               : "improper binary format in interval parameter";
        return {};
    }
    size_t offset = 0;
    const auto word = [&](size_t width) {
        uint64_t result = 0;
        while (width--) result = (result << 8) | raw[offset++];
        return result;
    };
    const uint64_t clock = word(8);
    const uint32_t dayBits = static_cast<uint32_t>(word(4));
    const uint32_t monthBits = static_cast<uint32_t>(word(4));
    const int64_t micros = clock <= uint64_t(INT64_MAX)
        ? static_cast<int64_t>(clock) : -1 - static_cast<int64_t>(~clock);
    const auto signedCalendar = [](uint32_t bits) -> int64_t {
        return bits <= uint32_t(INT32_MAX) ? static_cast<int64_t>(bits)
                                         : -1 - static_cast<int64_t>(~bits);
    };
    const int64_t days = signedCalendar(dayBits), months = signedCalendar(monthBits);
    if (micros == INT64_MAX && days == INT32_MAX && months == INT32_MAX)
        return "infinity";
    if (micros == INT64_MIN && days == INT32_MIN && months == INT32_MIN)
        return "-infinity";
    return formatIntervalInput(months, days, micros, true);
}

bool prepareNameParameter(std::string& value, bool binary, std::string& error,
                          std::string& inputSqlState) {
    if (!validUtf8(value)) {
        inputSqlState = "22021";
        error = "invalid byte sequence for encoding UTF8";
        return false;
    }
    if (binary && value.size() > pg_name::maxBytes) {
        inputSqlState = "42622";
        error = "identifier too long";
        return false;
    }
    value.resize(pg_name::clip(value).size());
    return true;
}

std::string binaryProtocolParameterLiteral(uint32_t typeOid,
                                           const std::vector<uint8_t>& raw,
                                           const std::string& moneyLocale,
                                           std::string& error,
                                           std::string& inputSqlState);

std::string binaryRangeParameterText(const analyzed_statistics::range_input::BuiltinRange& type,
                                     const std::vector<uint8_t>& raw, const std::string& moneyLocale,
                                     std::string& error, std::string& inputSqlState) {
    const auto invalid = [&](const char* state, const char* message) {
        inputSqlState = state;
        error = message;
        return std::string{};
    };
    constexpr uint8_t empty = 1, lowerInclusive = 2, upperInclusive = 4;
    constexpr uint8_t lowerUnbounded = 8, upperUnbounded = 16;
    if (raw.empty()) return invalid("08P01", "insufficient data left in message");
    const auto flags = raw.front();
    size_t offset = 1;
    const auto bound = [&]() {
        if (raw.size() - offset < 4)
            return invalid("08P01", "insufficient data left in message");
        uint32_t length = 0;
        for (size_t i = 0; i < 4; ++i) length = (length << 8) | raw[offset++];
        if (length > raw.size() - offset || length > INT32_MAX)
            return invalid("08P01", "insufficient data left in message");
        const auto first = raw.begin() + offset;
        offset += length;

        // A range passes a separate buffer to each subtype receiver.
        const size_t width = type.subtype == 23 || type.subtype == 1082 ? 4 : 8;
        if (length < width) return invalid("08P01", "insufficient data left in message");
        size_t used = width;
        if (type.subtype == 1700) {
            used += 2 * ((size_t{*first} << 8) | *(first + 1));
            if (used > length) return invalid("08P01", "insufficient data left in message");
        }
        const std::vector<uint8_t> data(first, first + used);
        if (type.subtype == 1082) {
            uint64_t bits = 0;
            decodeBinaryUnsigned(data, 4, bits);
            if (bits == uint32_t(INT32_MAX)) return std::string("infinity");
            if (bits == uint32_t(INT32_MIN)) return std::string("-infinity");
        }
        auto text = binaryProtocolParameterLiteral(type.subtype, data, moneyLocale, error, inputSqlState);
        if (!error.empty()) return std::string{};
        if (!text.empty() && text.front() == '\'') text = text.substr(1, text.size() - 2);
        return analyzed_statistics::range_input::quote(text);
    };
    const bool hasLower = !(flags & (empty | lowerUnbounded));
    const bool hasUpper = !(flags & (empty | upperUnbounded));
    const auto lower = hasLower ? bound() : std::string{};
    if (!error.empty()) return {};
    const auto upper = hasUpper ? bound() : std::string{};
    if (!error.empty()) return {};
    if (offset != raw.size()) return invalid("08P01", "invalid message format");
    if (flags & empty) return "empty";
    return std::string(hasLower && (flags & lowerInclusive) ? "[" : "(") + lower + ',' + upper +
        (hasUpper && (flags & upperInclusive) ? "]" : ")");
}

std::string binaryProtocolParameterLiteral(uint32_t typeOid,
                                           const std::vector<uint8_t>& raw,
                                           const std::string& moneyLocale,
                                           std::string& error,
                                           std::string& inputSqlState) {
    // Existing builtin arrays use PostgreSQL's dimension/element wire
    // envelope, not their text input codec. No user-type lookup or automatic
    // array catalog construction belongs to this finite binary receiver.
    namespace rangeInput = analyzed_statistics::range_input;
    const auto range = rangeInput::builtin(typeOid);
    if (range) {
        const auto value = binaryRangeParameterText(*range, raw, moneyLocale, error, inputSqlState);
        return error.empty() ? quoteProtocolText(value, error) : std::string{};
    }
    const auto rangeElement = rangeInput::builtinArrayElement(typeOid);
    const uint32_t arrayElement=rangeElement?rangeElement->oid:typeOid==3221?pg_lsn::oid:typeOid==1003?19:typeOid==1005?21:typeOid==1007?23:
        typeOid==1016?20:typeOid==1009?25:typeOid==1015?1043:typeOid==3807?3802:typeOid==1187?1186:typeOid==2211?2206:typeOid==2210?2205:0;
    if(arrayElement) {
        const auto invalid=[&](const char* state,const char* message) {
            inputSqlState=state;error=message;return std::string{};
        };
        size_t offset=0;
        const auto word=[&](uint32_t& output) {
            if(raw.size()-offset<4) {
                inputSqlState="08P01";error="insufficient data left in message";return false;
            }
            output=0;
            for(size_t byte=0;byte<4;++byte)output=(output<<8)|raw[offset++];
            return true;
        };
        const auto signedWord=[](uint32_t value)->int64_t {
            return value<=uint32_t(INT32_MAX)?int64_t(value):-1-int64_t(~value);
        };
        uint32_t dimensionCount=0,flags=0,element=0;
        if(!word(dimensionCount))return {};
        if(dimensionCount>uint32_t(INT32_MAX))return invalid("22P03","invalid number of array dimensions");
        if(dimensionCount>6)return invalid("54000","number of array dimensions exceeds the maximum allowed (6)");
        if(!word(flags))return {};
        if(flags>1)return invalid("22P03","invalid array flags");
        if(!word(element))return {};
        // PostgreSQL diagnoses a disagreement between stable builtin OIDs.
        // A non-builtin payload OID is not a portable identity: the declared
        // builtin array still owns the receiver, without loading that OID.
        if(element!=arrayElement && element<10000)
            return invalid("42804","binary data has an unexpected array element type");
        std::array<int64_t,6> lengths{},lowers{};
        for(size_t dimension=0;dimension<dimensionCount;++dimension) {
            uint32_t length=0,lower=0;
            if(!word(length) || !word(lower))return {};
            lengths[dimension]=signedWord(length);lowers[dimension]=signedWord(lower);
        }
        int64_t items=dimensionCount?1:0;
        for(size_t dimension=0;dimension<dimensionCount;++dimension) {
            if(lengths[dimension]<0 || items*lengths[dimension]>INT32_MAX)
                return invalid("54000","array size exceeds the maximum allowed");
            items*=lengths[dimension];
        }
        // Match the 64-bit PostgreSQL array datum-count allocation bound;
        // do not allocate from this count before consuming actual elements.
        if(items>134217727)return invalid("54000","array size exceeds the maximum allowed");
        for(size_t dimension=0;dimension<dimensionCount;++dimension)
            if(lowers[dimension]+lengths[dimension]>INT32_MAX)
                return invalid("54000","array lower bound is too large");
        if(!items) {
            if(offset!=raw.size())return invalid("22P03","invalid binary input length for array parameter");
            return quoteProtocolText("{}",error);
        }
        std::string text;
        if(std::any_of(lowers.begin(),lowers.begin()+dimensionCount,[](int64_t lower){return lower!=1;})) {
            for(size_t dimension=0;dimension<dimensionCount;++dimension)
                text+='['+std::to_string(lowers[dimension])+':'+
                    std::to_string(lowers[dimension]+lengths[dimension]-1)+']';
            text+='=';
        }
        const auto validText=[](const std::string& value) {
            for(size_t at=0;at<value.size();) {
                const uint8_t lead=static_cast<uint8_t>(value[at]);
                if(lead<0x80){if(!lead)return false;++at;continue;}
                const size_t count=(lead&0xe0)==0xc0?2:(lead&0xf0)==0xe0?3:(lead&0xf8)==0xf0?4:0;
                if(!count || count>value.size()-at)return false;
                uint32_t point=lead&((1U<<(7-count))-1);
                for(size_t next=1;next<count;++next) {
                    const uint8_t byte=static_cast<uint8_t>(value[at+next]);
                    if((byte&0xc0)!=0x80)return false;
                    point=(point<<6)|(byte&0x3f);
                }
                if((count==2 && point<0x80) || (count==3 && point<0x800) ||
                   (count==4 && point<0x10000) || point>0x10ffff ||
                   (point>=0xd800 && point<=0xdfff))return false;
                at+=count;
            }
            return true;
        };
        std::function<bool(size_t)> append=[&](size_t dimension) {
            text+='{';
            for(int64_t index=0;index<lengths[dimension];++index) {
                if(index)text+=',';
                if(dimension+1<dimensionCount) {
                    if(!append(dimension+1))return false;
                    continue;
                }
                uint32_t length=0;
                if(!word(length))return false;
                if(length==UINT32_MAX){text+="NULL";continue;}
                if(length>uint32_t(INT32_MAX) || length>raw.size()-offset) {
                    invalid("22P03","insufficient data left in array element");return false;
                }
                if (arrayElement == pg_lsn::oid) {
                    if (length < 8) { invalid("08P01", "insufficient data left in message"); return false; }
                    if (length > 8) { invalid("22P03", "improper binary format in array element"); return false; }
                    uint64_t position = 0;
                    for (size_t byte = 0; byte < length; ++byte)
                        position = (position << 8) | raw[offset++];
                    text += pg_lsn::format(position);
                    continue;
                }
                const std::vector<uint8_t> cell(raw.begin()+offset,raw.begin()+offset+length);
                offset+=length;
                if (rangeElement) {
                    auto value = binaryRangeParameterText(*rangeElement, cell, moneyLocale, error, inputSqlState);
                    if (!error.empty()) return false;
                    text += sql_array_text::quote(value);
                } else if(arrayElement==19 || arrayElement==25 || arrayElement==1043 || arrayElement==3802 || arrayElement==1186) {
                    std::string value=arrayElement==3802?
                        jsonbProtocolParameterText(cell,true,error,inputSqlState):arrayElement==1186?
                        intervalProtocolParameterText(cell,error,inputSqlState):std::string(cell.begin(),cell.end());
                    if(!error.empty())return false;
                    if (arrayElement == 19) {
                        if (!prepareNameParameter(value, true, error, inputSqlState)) return false;
                    } else if(!validText(value)){invalid("22021","invalid byte sequence for encoding UTF8");return false;}
                    text+='"';
                    for(char byte:value){if(byte=='"' || byte=='\\')text+='\\';text+=byte;}
                    text+='"';
                } else {
                    const size_t width=arrayElement==21?2:(arrayElement==23 || arrayElement==2206 || arrayElement==2205)?4:8;
                    if(length<width){invalid("08P01","insufficient data left in message");return false;}
                    if(length>width){invalid("22P03","improper binary format in array element");return false;}
                    const auto value=binaryProtocolParameterLiteral(arrayElement,cell,moneyLocale,error,inputSqlState);
                    if(!error.empty())return false;
                    text+=value;
                }
            }
            text+='}';return true;
        };
        if(!append(0))return {};
        if(offset!=raw.size())return invalid("22P03","invalid binary input length for array parameter");
        return quoteProtocolText(text,error);
    }
    if(typeOid==3614) {
        try {return quoteProtocolText(TsVectorValue::fromBinary(raw).toString(),error);}
        catch(const DbError& failure) {inputSqlState=failure.sqlState();error=failure.what();return {};}
    }
    if(typeOid==3802) {
        const auto value=jsonbProtocolParameterText(raw,true,error,inputSqlState);
        return error.empty()?quoteProtocolText(value,error):std::string{};
    }
    uint64_t bits = 0;
    if (geometryTypeNameForOid(typeOid)) {
        std::string value;
        if (!decodeGeometryBinary(typeOid, raw, value)) {
            error = "invalid binary input syntax for geometric type";
            return {};
        }
        return quoteProtocolText(value, error);
    }
    switch (typeOid) {
        case 19: {
            std::string value(raw.begin(), raw.end());
            return prepareNameParameter(value, true, error, inputSqlState)
                ? quoteProtocolText(value, error) : std::string{};
        }
        case 17:
            return quoteProtocolText(
                ByteaValue::fromBytes(std::string(raw.begin(), raw.end()))
                    .toString(),
                error);
        case 16:
            if (raw.size() != 1 || (raw[0] != 0 && raw[0] != 1)) {
                error = "invalid binary input syntax for type boolean";
                return {};
            }
            return raw[0] ? "TRUE" : "FALSE";
        case 18:
            if (raw.empty()) {
                inputSqlState = "08P01";
                error = "insufficient data left in message";
                return {};
            }
            if (raw.size() != 1) break;
            return quoteProtocolText(internalCharText(raw.front()), error);
        case 21:
            if (!decodeBinaryUnsigned(raw, 2, bits)) break;
            return std::to_string(static_cast<int16_t>(bits));
        case 23:
            if (!decodeBinaryUnsigned(raw, 4, bits)) break;
            return std::to_string(static_cast<int32_t>(bits));
        case 2205:
        case 2206:
            if (raw.size() < 4) {
                inputSqlState="08P01";error="insufficient data left in message";return {};
            }
            if (raw.size() > 4) {
                inputSqlState="22P03";error="improper binary format in object reference parameter";return {};
            }
            if (!decodeBinaryUnsigned(raw, 4, bits)) break;
            return std::to_string(bits);
        case 26:
            if (!decodeBinaryUnsigned(raw, 4, bits)) break;
            return std::to_string(bits);
        case 20:
            if (!decodeBinaryUnsigned(raw, 8, bits)) break;
            return std::to_string(static_cast<int64_t>(bits));
        case pg_lsn::oid:
            if (raw.size() < 8) {
                inputSqlState = "08P01";
                error = "insufficient data left in message";
                return {};
            }
            if (!decodeBinaryUnsigned(raw, 8, bits)) break;
            return quoteProtocolText(pg_lsn::format(bits), error);
        case 700: {
            if (!decodeBinaryUnsigned(raw, 4, bits)) break;
            uint32_t rawBits = static_cast<uint32_t>(bits);
            float number = 0;
            std::memcpy(&number, &rawBits, sizeof(number));
            return binaryFloatingParameterLiteral(number, error);
        }
        case 701: {
            if (!decodeBinaryUnsigned(raw, 8, bits)) break;
            double number = 0;
            std::memcpy(&number, &bits, sizeof(number));
            return binaryFloatingParameterLiteral(number, error);
        }
        case 790: {
            if (!decodeBinaryUnsigned(raw, 8, bits)) break;
            const int64_t minorUnits =
                bits <= static_cast<uint64_t>(
                            std::numeric_limits<int64_t>::max())
                    ? static_cast<int64_t>(bits)
                    : -1 - static_cast<int64_t>(~bits);
            return quoteProtocolText(
                Money(minorUnits).format(moneyLocale), error);
        }
        case 1082: {
            if (!decodeBinaryUnsigned(raw, 4, bits)) break;
            const int32_t days = static_cast<int32_t>(bits);
            const Date date = DISCONV(Date(2000, 1, 1).convert() + days);
            if (date.year == 0) break;
            return quoteProtocolText(str(date), error);
        }
        case 1083: {
            if (raw.size() < 8) {
                inputSqlState = "08P01";
                error = "insufficient data left in message";
                return {};
            }
            // Read the TIME datum first; range errors precede trailing-data
            // errors. Unsigned bits avoid implementation-defined negative
            // conversion, and every signed negative is above this bound.
            bits = 0;
            for (size_t i = 0; i < 8; ++i) bits = (bits << 8) | raw[i];
            if (bits > 86400000000ULL) {
                inputSqlState = "22008";
                error = "time out of range";
                return {};
            }
            if (raw.size() != 8) {
                inputSqlState = "22P03";
                error = "invalid binary input length for parameter type";
                return {};
            }
            char clock[32];
            std::snprintf(clock, sizeof(clock), "%02llu:%02llu:%02llu",
                static_cast<unsigned long long>(bits / 3600000000ULL),
                static_cast<unsigned long long>((bits / 60000000ULL) % 60),
                static_cast<unsigned long long>((bits / 1000000ULL) % 60));
            std::string value(clock);
            if (const auto fraction = bits % 1000000ULL) {
                auto digits = std::to_string(fraction);
                digits.insert(digits.begin(), 6 - digits.size(), '0');
                while (digits.back() == '0') digits.pop_back();
                value += "." + digits;
            }
            return quoteProtocolText(value, error);
        }
        case 1266: {
            using namespace temporal_storage_detail;
            if (raw.size() < 8) {
                inputSqlState = "08P01";
                error = "insufficient data left in message";
                return {};
            }
            bits = 0;
            for (size_t i = 0; i < 8; ++i) bits = (bits << 8) | raw[i];
            if (bits > static_cast<uint64_t>(MicrosPerDay)) {
                inputSqlState = "22008";
                error = "time out of range";
                return {};
            }
            if (raw.size() < 12) {
                inputSqlState = "08P01";
                error = "insufficient data left in message";
                return {};
            }
            uint32_t offsetBits = 0;
            for (size_t i = 8; i < 12; ++i) offsetBits = (offsetBits << 8) | raw[i];
            const auto offset = offsetBits <= INT32_MAX
                ? static_cast<int32_t>(offsetBits) : -1 - static_cast<int32_t>(~offsetBits);
            if (offset <= -ZonedClockOffsetLimit || offset >= ZonedClockOffsetLimit) {
                inputSqlState = "22009";
                error = "time zone displacement out of range";
                return {};
            }
            if (raw.size() > 12) {
                inputSqlState = "22P03";
                error = "invalid binary input length for parameter type";
                return {};
            }
            return quoteProtocolText(formatZonedClock({static_cast<int64_t>(bits), offset}), error);
        }
        case 1186: {
            const auto value = intervalProtocolParameterText(raw, error, inputSqlState);
            return error.empty() ? quoteProtocolText(value, error) : std::string{};
        }
        case 1114: case 1184: {
            if (!decodeBinaryUnsigned(raw, 8, bits)) break;
            const int64_t micros = bits <= static_cast<uint64_t>(INT64_MAX)
                ? static_cast<int64_t>(bits)
                : -1 - static_cast<int64_t>(std::numeric_limits<uint64_t>::max() - bits);
            if (micros == INT64_MAX)
                return quoteProtocolText("infinity", error);
            if (micros == INT64_MIN)
                return quoteProtocolText("-infinity", error);
            // Floor before the epoch so -1us is the preceding second plus
            // 999999us, not epoch+1us or a truncated whole-second datum.
            int64_t deltaSeconds = micros / 1000000;
            int64_t fraction = micros % 1000000;
            if (fraction < 0) { fraction += 1000000; --deltaSeconds; }
            const int64_t epoch = parseTimestampToSeconds("2000-01-01 00:00:00");
            const __int128 seconds = static_cast<__int128>(epoch) + deltaSeconds;
            if (seconds < std::numeric_limits<int64_t>::min() ||
                seconds > std::numeric_limits<int64_t>::max()) break;
            std::string formatted = formatTimestampSeconds(static_cast<int64_t>(seconds));
            if (formatted.empty()) break;
            if (fraction) {
                auto digits = std::to_string(fraction);
                digits.insert(digits.begin(), 6 - digits.size(), '0');
                while (digits.back() == '0') digits.pop_back();
                formatted += "." + digits;
            }
            // Binary timestamptz is already a UTC instant. Preserve that
            // offset when the typed parameter passes through text casting;
            // an unzoned clock would be reinterpreted in session TimeZone.
            return quoteProtocolText(typeOid == 1184 ? formatted + "+00" : formatted, error);
        }
        case 1700: {
            std::string numeric;
            if (!decodePostgresNumeric(raw, numeric)) break;
            return quoteProtocolText(numeric, error);
        }
        case 1560: case 1562: {
            if (raw.size() < 4 || !decodeBinaryUnsigned(
                    std::vector<uint8_t>(raw.begin(), raw.begin() + 4),
                    4, bits)) {
                break;
            }
            const int32_t bitLength = static_cast<int32_t>(bits);
            if (bitLength < 0 || bitLength > 8388608 ||
                raw.size() != 4 + (static_cast<size_t>(bitLength) + 7) / 8) {
                break;
            }
            std::string value;
            value.reserve(static_cast<size_t>(bitLength));
            for (int32_t bit = 0; bit < bitLength; ++bit) {
                const uint8_t byte = raw[4 + static_cast<size_t>(bit) / 8];
                value.push_back(
                    (byte & (1U << (7U - (static_cast<unsigned>(bit) & 7U))))
                        ? '1' : '0');
            }
            if (bitLength % 8 != 0 && !raw.empty()) {
                const unsigned unused = 8U -
                    (static_cast<unsigned>(bitLength) & 7U);
                const uint8_t mask = static_cast<uint8_t>((1U << unused) - 1U);
                if ((raw.back() & mask) != 0) break;
            }
            return "B'" + value + "'";
        }
        case 650: case 869: {
            if (raw.size() != 8 && raw.size() != 20) break;
            NetworkAddressValue address;
            address.family = raw[0];
            address.bits = raw[1];
            const bool cidr = typeOid == 650;
            const size_t addressLength = address.byteLength();
            if (addressLength == 0 || raw[2] != (cidr ? 1 : 0) ||
                raw[3] != addressLength || raw.size() != 4 + addressLength ||
                address.bits > address.maxBits()) {
                break;
            }
            std::copy(raw.begin() + 4, raw.end(), address.address.begin());
            if (cidr && address.hasHostBits()) break;
            return quoteProtocolText(address.toString(cidr), error);
        }
        case 829: case 774: {
            const size_t length = typeOid == 829 ? 6 : 8;
            if (raw.size() != length && !(typeOid==774 && raw.size()==6)) break;
            std::array<uint8_t,8> address{};
            std::copy(raw.begin(),raw.end(),address.begin());
            if (typeOid==774 && raw.size()==6) address=expandMacAddress48(address);
            return quoteProtocolText(formatMacAddress(address.data(), length), error);
        }
        case 2950: {
            if (raw.size() != 16) break;
            static constexpr char hex[] = "0123456789abcdef";
            std::string uuid;
            uuid.reserve(36);
            for (size_t i = 0; i < raw.size(); ++i) {
                if (i == 4 || i == 6 || i == 8 || i == 10) uuid.push_back('-');
                uuid.push_back(hex[raw[i] >> 4]);
                uuid.push_back(hex[raw[i] & 0x0f]);
            }
            return quoteProtocolText(uuid, error);
        }
        case 142: {
            const std::string value(raw.begin(), raw.end());
            if (!validateXml(value, XmlParseMode::Content).ok) {
                error = "invalid binary input syntax for type xml";
                return {};
            }
            return quoteProtocolText(value, error);
        }
        case 25: case 1042: case 1043:
            return quoteProtocolText(std::string(raw.begin(), raw.end()), error);
        default:
            error = "binary parameter type is not supported";
            return {};
    }
    error = "invalid binary input length for parameter type";
    return {};
}

std::string protocolParameterLiteral(uint32_t typeOid,
                                     const std::vector<uint8_t>& raw,
                                     bool binary,
                                     const Session& session,
                                     std::string& error,
                                     std::string& inputSqlState) {
    inputSqlState.clear();
    if (binary) {
        return binaryProtocolParameterLiteral(
            typeOid, raw, session.lcMonetary, error, inputSqlState);
    }
    std::string value(raw.begin(), raw.end());
    if (typeOid == 19) {
        return prepareNameParameter(value, false, error, inputSqlState)
            ? quoteProtocolText(value, error) : std::string{};
    }
    if (value.find('\0') != std::string::npos) {
        error = "parameter contains a NUL byte";
        return {};
    }
    if (typeOid == pg_lsn::oid) {
        try { return quoteProtocolText(pg_lsn::format(pg_lsn::require(value)), error); }
        catch (const DbError& failure) {
            inputSqlState = failure.sqlState();
            error = failure.message();
            return {};
        }
    }
    if(typeOid==3614) {
        try {return quoteProtocolText(TsVectorValue::parse(value).toString(),error);}
        catch(const DbError& failure) {inputSqlState=failure.sqlState();error=failure.what();return {};}
    }
    if(typeOid==3802) {
        const auto canonical=jsonbProtocolParameterText(raw,false,error,inputSqlState);
        return error.empty()?quoteProtocolText(canonical,error):std::string{};
    }
    if (typeOid == 1266) {
        using namespace temporal_storage_detail;
        const char* state = nullptr;
        const auto datum = parseZonedClockInput(value, &session, &state);
        if (!datum) {
            inputSqlState = state;
            error = "invalid time with time zone: '" + value + "'";
            return {};
        }
        return quoteProtocolText(formatZonedClock(*datum), error);
    }
    if (typeOid == 1083 || typeOid == 1183) {
        try {
            LiteralExpr input;
            input.typeName = typeOid == 1083 ? "time" : "time[]";
            input.value = quoteProtocolText(value, error);
            ExprEvaluator codec;
            value = codec.eval(&input, RowContext{}).value;
        } catch (const DbError& failure) {
            inputSqlState = failure.sqlState();
            error = failure.what();
            return {};
        }
        return quoteProtocolText(value, error);
    }
    if (typeOid == 16) {
        const auto parsed = parsePostgresBoolean(value);
        if (parsed) return *parsed ? "TRUE" : "FALSE";
        error = "invalid input syntax for type boolean";
        return {};
    }
    if (typeOid == 26) {
        try {
            return std::to_string(parseOidInput(value));
        } catch (const DbError& failure) {
            inputSqlState = failure.sqlState();
            error = failure.what();
            return {};
        }
    }
    if (isIntegerParameterType(typeOid)) {
        const unsigned width = typeOid == 21 ? 16 : typeOid == 23 ? 32 : 64;
        const auto parsed = parsePostgresIntegerText(value, width);
        if (parsed.error != IntegerTextError::None) {
            error = parsed.error == IntegerTextError::OutOfRange
                ? "integer parameter out of range" : "invalid input syntax for integer parameter";
            return {};
        }
        return std::to_string(parsed.value);
    }
    if (typeOid == 700 || typeOid == 701) {
        // These are typed input strings, not SQL arithmetic expressions.
        // The declared floating cast validates syntax/range at its width;
        // quoting also preserves -0 and prevents -1e1000 becoming unary SQL.
        return quoteProtocolText(value, error);
    }
    if (typeOid == 1700) {
        try {
            return quoteProtocolText(Numeric(value).toString(), error);
        } catch (const NumericRangeError&) {
            inputSqlState = "22003";
            error = "numeric parameter out of range";
        } catch (const std::invalid_argument&) {
            inputSqlState = "22P02";
            error = "invalid input syntax for numeric parameter";
        }
        return {};
    }
    if (typeOid == 1560 || typeOid == 1562) {
        try {
            ExprEvaluator codec;
            const auto binding=ExprEvaluator::resolveComparison("=","unknown","bit");
            value=codec.coerceComparison(binding,ExprValue("unknown",value),true).value;
        } catch (const DbError&) {
            error = "invalid input syntax for type bit";
            return {};
        }
        return "B'" + value + "'";
    }
    if (typeOid == 650 || typeOid == 869) {
        NetworkAddressValue address;
        const bool cidr = typeOid == 650;
        if (!parseNetworkAddress(value, address, cidr)) {
            error = std::string("invalid input syntax for type ") +
                    (cidr ? "cidr" : "inet");
            return {};
        }
        return quoteProtocolText(address.toString(cidr), error);
    }
    if (typeOid == 829 || typeOid == 774) {
        const size_t length = typeOid == 829 ? 6 : 8;
        std::array<uint8_t, 8> address{};
        MacAddressInputError failure;
        if (!parseMacAddress(value, length, address,&failure)) {
            inputSqlState=failure==MacAddressInputError::OutOfRange?"22003":"22P02";
            error = std::string("invalid input syntax for type ") +
                    (typeOid == 829 ? "macaddr" : "macaddr8");
            return {};
        }
        return quoteProtocolText(formatMacAddress(address.data(), length),
                                 error);
    }
    if (typeOid == 142) {
        if (!validateXml(value, XmlParseMode::Content).ok) {
            error = "invalid input syntax for type xml";
            return {};
        }
    }
    if (const char* geometryType = geometryTypeNameForOid(typeOid)) {
        std::string canonical;
        if (!normalizeGeometryText(value, geometryType, canonical, true)) {
            error = std::string("invalid input syntax for type ") + geometryType;
            return {};
        }
        return quoteProtocolText(canonical, error);
    }
    return quoteProtocolText(value, error);
}

// These types can be represented as SQL casts in the bare VALUES execution
// path.  Keeping the cast on a bound parameter preserves its declared type
// when VALUES chooses a common type across rows.
const char* valuesParameterCastType(uint32_t typeOid) {
    switch (typeOid) {
        case 16: return "boolean";
        case 18: return "\"char\"";
        case 19: return "pg_catalog.name";
        case 1003: return "pg_catalog.name[]";
        case 20: return "bigint";
        case 21: return "smallint";
        case 23: return "integer";
        case 25: return "text";
        case 700: return "real";
        case 701: return "double precision";
        case 1082: return "date";
        case 1114: return "timestamp";
        case 1184: return "timestamptz";
        case 1700: return "numeric";
        case pg_lsn::oid: return "pg_catalog.pg_lsn";
        case 3221: return "pg_catalog.pg_lsn[]";
        default: return nullptr;
    }
}

struct ProtocolParameterDeclaration {
    std::string sqlName;
    const PgTypeRow* enumType = nullptr;
    bool notNull = false;
};

ProtocolParameterDeclaration protocolParameterDeclaration(
        Oid oid, const CatalogManager::MetadataSnapshot& catalog) {
    const auto findType = [&](Oid id) -> const PgTypeRow& {
        const auto row = std::find_if(catalog.types.begin(), catalog.types.end(),
            [&](const PgTypeRow& type) { return type.oid == id; });
        if (row == catalog.types.end()) throw DbError("42704", "prepared parameter type does not exist");
        return *row;
    };
    const PgTypeRow* type = &findType(oid);
    const auto space = std::find_if(catalog.namespaces.begin(), catalog.namespaces.end(),
        [&](const PgNamespaceRow& row) { return row.oid == type->typnamespace; });
    if (space == catalog.namespaces.end()) throw DbError("XX001", "parameter type has no namespace");
    ProtocolParameterDeclaration declaration;
    declaration.sqlName = regtype_detail::quoted(space->nspname) + "." + regtype_detail::quoted(type->typname);
    for (size_t depth = 0; type->typtype == 'd'; ++depth) {
        if (depth >= 64 || !type->typbasetype) throw DbError("XX001", "invalid domain catalog ancestry");
        declaration.notNull |= type->typnotnull;
        type = &findType(type->typbasetype);
    }
    if (type->typtype == 'e') declaration.enumType = type;
    return declaration;
}

std::string protocolEnumParameterLiteral(const PgTypeRow& type, const std::vector<uint8_t>& bytes,
        const CatalogManager::MetadataSnapshot& catalog, const Session& session, std::string& error) {
    // Both formats transmit the exact label in the client encoding.
    std::string label(bytes.begin(), bytes.end());
    if (!validUtf8(label)) throw DbError("22021", "invalid byte sequence for encoding UTF8");
    if (label.size() > pg_name::maxBytes ||
        std::none_of(catalog.enumLabels.begin(), catalog.enumLabels.end(), [&](const PgEnumRow& row) {
            return row.enumtypid == type.oid && row.enumlabel == label;
        }))
        throw DbError("22P02", "invalid input value for enum " +
            regtype_detail::output(type.oid, catalog, &session) + ": \"" + label + "\"");
    return quoteProtocolText(label, error);
}

static const char* protocolParameterErrorSqlstate(
    const std::string& message) {
    if(message=="integer parameter out of range")return "22003";
    if (message.rfind("invalid binary input", 0) == 0 ||
        message == "invalid binary input length for parameter type") {
        return "22P03";  // invalid_binary_representation
    }
    if (message.rfind("invalid input syntax", 0) == 0 ||
        message.find("contains a NUL byte") != std::string::npos) {
        return "22P02";  // invalid_text_representation
    }
    return "0A000";      // unsupported type/format capability
}

std::string trimText(const std::string& value) {
    size_t first = 0;
    while (first < value.size() && std::isspace(static_cast<unsigned char>(value[first]))) ++first;
    size_t last = value.size();
    while (last > first && std::isspace(static_cast<unsigned char>(value[last - 1]))) --last;
    return value.substr(first, last - first);
}

size_t skipSqlTrivia(const std::string& sql, size_t pos) {
    return dbms::skipLeadingSqlTrivia(sql, pos);
}

size_t sqlCommandOffset(const std::string& sql) {
    return skipSqlTrivia(sql, 0);
}

bool readSqlKeyword(const std::string& sql, size_t& position,
                    std::string& keyword) {
    const size_t start = skipSqlTrivia(sql, position);
    if (start == std::string::npos || start >= sql.size() ||
        (!std::isalnum(static_cast<unsigned char>(sql[start])) &&
         sql[start] != '_')) {
        return false;
    }
    size_t end = start;
    while (end < sql.size() &&
           (std::isalnum(static_cast<unsigned char>(sql[end])) ||
            sql[end] == '_')) ++end;
    keyword = sql.substr(start, end - start);
    for (char& c : keyword) {
        c = static_cast<char>(
            std::tolower(static_cast<unsigned char>(c)));
    }
    position = end;
    return true;
}

std::string firstSqlKeyword(const std::string& sql) {
    size_t position = 0;
    std::string keyword;
    // PostgreSQL permits a parenthesized query expression as a complete
    // statement (including operands with their own ORDER/LIMIT clauses).
    // Such a statement has no lexical keyword at byte zero; skip its opening
    // query-expression parentheses before deciding that a Simple Query is
    // empty. The SQL parser remains responsible for validating the grammar.
    while (true) {
        position = skipSqlTrivia(sql, position);
        if (position == std::string::npos || position >= sql.size() ||
            sql[position] != '(') break;
        ++position;
    }
    if (!readSqlKeyword(sql, position, keyword)) return {};
    return keyword;
}

std::vector<std::string> splitSimpleQueryStatements(const std::string& sql) {
    std::vector<std::string> statements;
    size_t statementStart = 0;
    bool lineComment = false;
    int blockCommentDepth = 0;
    std::string dollarDelimiter;
    const auto identifierContinuation = [](unsigned char c) {
        return std::isalnum(c) || c == '_' || c == '$' || c >= 0x80;
    };

    for (size_t i = 0; i < sql.size(); ++i) {
        const char c = sql[i];
        if (lineComment) {
            if (c == '\n' || c == '\r') lineComment = false;
            continue;
        }
        if (blockCommentDepth > 0) {
            if (c == '/' && i + 1 < sql.size() && sql[i + 1] == '*') {
                ++blockCommentDepth;
                ++i;
            } else if (c == '*' && i + 1 < sql.size() && sql[i + 1] == '/') {
                --blockCommentDepth;
                ++i;
            }
            continue;
        }
        if (!dollarDelimiter.empty()) {
            if (sql.compare(i, dollarDelimiter.size(), dollarDelimiter) == 0) {
                i += dollarDelimiter.size() - 1;
                dollarDelimiter.clear();
            }
            continue;
        }
        if (c == '-' && i + 1 < sql.size() && sql[i + 1] == '-') {
            lineComment = true;
            ++i;
            continue;
        }
        if (c == '/' && i + 1 < sql.size() && sql[i + 1] == '*') {
            blockCommentDepth = 1;
            ++i;
            continue;
        }
        if (c == '\'' || c == '"') {
            i = dbms::sqlQuotedTokenEnd(sql, i) - 1;
            continue;
        }
        if (c == '$' &&
            (i == 0 || !identifierContinuation(static_cast<unsigned char>(sql[i - 1])))) {
            size_t end = i + 1;
            if (end < sql.size() &&
                (std::isalpha(static_cast<unsigned char>(sql[end])) ||
                 sql[end] == '_')) {
                while (end < sql.size() &&
                       (std::isalnum(static_cast<unsigned char>(sql[end])) ||
                        sql[end] == '_')) {
                    ++end;
                }
            }
            if (end < sql.size() && sql[end] == '$') {
                dollarDelimiter = sql.substr(i, end - i + 1);
                i = end;
                continue;
            }
        }
        if (c != ';') continue;
        const std::string statement = trimText(
            sql.substr(statementStart, i - statementStart));
        if (!SQLParser::tokenize(statement).empty()) statements.push_back(statement);
        statementStart = i + 1;
    }
    const std::string statement = trimText(sql.substr(statementStart));
    if (!SQLParser::tokenize(statement).empty()) statements.push_back(statement);
    return statements;
}

bool isTransactionControlStatement(const std::string& sql) {
    const std::string keyword = firstSqlKeyword(sql);
    if (keyword == "prepare") {
        size_t position = 0;
        std::string first;
        std::string second;
        return readSqlKeyword(sql, position, first) &&
               readSqlKeyword(sql, position, second) && second == "transaction";
    }
    return keyword == "begin" || keyword == "start" || keyword == "commit" ||
           keyword == "end" || keyword == "rollback" || keyword == "abort" ||
           keyword == "savepoint" || keyword == "release";
}

bool isStandaloneDiscardAllStatement(const std::string& sql) {
    if (firstSqlKeyword(sql) != "discard") return false;
    const auto tokens = SQLParser::tokenize(sql);
    return (tokens.size() == 2 ||
            (tokens.size() == 3 && tokens.back() == ";")) &&
           firstSqlKeyword(tokens[0]) == "discard" &&
           firstSqlKeyword(tokens[1]) == "all";
}

// Legacy SHARE/EXCLUSIVE spellings retain their established transaction
// behavior. The canonical ACCESS modes and omitted default mode require a
// transaction block; their full grammar remains the utility handler's job.
bool isStandaloneCanonicalLockTableStatement(const std::string& sql, const Session& session) {
    if (SQLParser::classify(sql) != SqlCommand::Lock) return false;
    if (!dbms::isExtendedCompatMode(session.compatibilityMode)) return true;
    auto tokens = SQLParser::tokenize(sql);
    if (!tokens.empty() && tokens.back() == ";") tokens.pop_back();
    if (!tokens.empty() && SQLParser::toLower(tokens.back()) == "nowait") tokens.pop_back();
    if (tokens.size() >= 3) {
        const size_t end = tokens.size();
        const auto beforeMode = SQLParser::toLower(tokens[end - 2]);
        if (SQLParser::toLower(tokens[end - 1]) == "mode" &&
            (beforeMode == "share" || beforeMode == "exclusive") &&
            SQLParser::toLower(tokens[end - 3]) == "in") return false;
    }
    return true;
}

// A first, independent mode utility must not mistake Parse/Bind's internal
// planning snapshot for a user BEGIN. Keep the supported value grammar
// deliberately narrow and preserve the explicit-block restriction in Main.
bool isStandaloneCompatibilityModeSetting(const std::string& sql) {
    auto tokens = SQLParser::tokenize(sql);
    if (!tokens.empty() && tokens.back() == ";") tokens.pop_back();
    if (tokens.empty() || SQLParser::toLower(tokens.front()) != "set") return false;
    size_t parameter = 1;
    if (parameter < tokens.size() &&
        SQLParser::toLower(tokens[parameter]) == "session") ++parameter;
    if (tokens.size() != parameter + 3 || tokens[parameter + 1] != "=") return false;
    const auto name = SQLParser::toLower(tokens[parameter]);
    const auto value = SQLParser::toLower(tokens[parameter + 2]);
    return (name == "compatibility_mode" || name == "\"compatibility_mode\"") &&
        (value == "postgresql18" || value == "extended");
}

std::vector<std::string> splitProtocolFields(const std::string& line) {
    std::vector<std::string> fields;
    // Double-quoted segments are single fields (multi-word column headers
    // such as a quoted "hello world" arrive as one cell from the producer).
    std::string field;
    bool inDq = false;
    for (size_t i = 0; i < line.size(); ++i) {
        const char c = line[i];
        if (c == 34) {
            if (inDq && i + 1 < line.size() && line[i + 1] == 34) {
                field += c;
                ++i;
            } else {
                inDq = !inDq;
            }
            continue;
        }
        if (!inDq && std::isspace(static_cast<unsigned char>(c))) {
            if (!field.empty()) { fields.push_back(field); field.clear(); }
            continue;
        }
        field += c;
    }
    if (!field.empty()) fields.push_back(field);
    return fields;
}

std::vector<std::string> outputLines(const std::string& output) {
    std::vector<std::string> lines;
    std::istringstream input(output);
    std::string line;
    while (std::getline(input, line)) {
        // Trim only the RIGHT side: a leading space is data (first cell
        // NULL renders as " val ..."), while trailing spaces are the
        // cell-separator artifact.
        const bool originallyEmpty = line.empty();
        while (!line.empty() &&
               isspace(static_cast<unsigned char>(line.back()))) line.pop_back();
        if (originallyEmpty) continue;
        // A line that was non-empty before trimming is real data: an
        // all-NULL row renders as a single space.  Keep it so the row
        // survives; only originally-empty lines (statement separators)
        // are dropped.
        if (line.empty()) line = " ";
        lines.push_back(std::move(line));
    }
    return lines;
}

std::string lowerProtocolText(std::string value) {
    for (char& c : value) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    return value;
}

bool startsWithSqlPhrase(const std::string& sql, const std::string& phrase) {
    size_t position = 0;
    std::istringstream expected(phrase);
    std::string expectedKeyword;
    while (expected >> expectedKeyword) {
        std::string actualKeyword;
        if (!readSqlKeyword(sql, position, actualKeyword) ||
            actualKeyword != lowerProtocolText(expectedKeyword)) {
            return false;
        }
    }
    if (position >= sql.size()) return true;
    return std::isspace(static_cast<unsigned char>(sql[position])) ||
           sql[position] == ';' ||
           (position + 1 < sql.size() &&
            ((sql[position] == '-' && sql[position + 1] == '-') ||
             (sql[position] == '/' && sql[position + 1] == '*')));
}

struct ProtocolPhysicalSource {
    TableSchema table;
    bool logicalView = false;
    Oid relationOid = INVALID_OID;
    std::vector<PgAttributeRow> attributes;
    struct Projection {
        std::optional<size_t> column;
        size_t itemIndex;
    };
    std::vector<Projection> projections;
    std::set<Oid> scalarEnumOids;
    std::set<Oid> namedRecordOids;
    std::map<Oid, Oid> namedRecordArrayOids;
};

class ProtocolSchemaColumnLookup {
public:
    ProtocolSchemaColumnLookup(const TableSchema& table, size_t lookups) : table_(table) {
        if (lookups <= 4 || table.len() <= 16) return;
        byName_.reserve(table.len());
        for (size_t i = 0; i < table.len(); ++i)
            byName_.try_emplace(table.cols[i].dataName, i);
    }

    std::optional<size_t> find(std::string_view name) const {
        if (!byName_.empty()) {
            const auto found = byName_.find(name);
            return found == byName_.end() ? std::nullopt : std::optional<size_t>{found->second};
        }
        for (size_t i = 0; i < table_.len(); ++i)
            if (table_.cols[i].dataName == name) return i;
        return std::nullopt;
    }

private:
    const TableSchema& table_;
    std::unordered_map<std::string_view, size_t> byName_;
};

bool hasDirectTableColumnAliases(const SelectStmt* select) {
    return select && select->fromClause && select->fromClause->type == FromItem::Type::Table &&
        !select->fromClause->columnAliases.empty();
}

ProtocolPhysicalSource protocolPhysicalSourceFromSyntax(const ParseResult& parsed, const Session& session,
                                                      bool describeWriteTarget = false) {
    ProtocolPhysicalSource result;
    if (!parsed.success || !parsed.stmt) return result;
    const Stmt* statement = parsed.stmt.get();
    const auto* with = dynamic_cast<const WithStmt*>(statement);
    if (with)
        statement = with->statement.get();
    const auto* select = dynamic_cast<const SelectStmt*>(statement);
    const std::vector<SelectItem>* projections = nullptr;
    std::string sourceName, sourceAlias;
    const ReturningOptions* images = nullptr;
    if (select) {
        if (select->setOp != SetOp::None || !select->fromClause ||
            select->fromClause->type != FromItem::Type::Table) return result;
        sourceName = select->fromClause->tableName;
        sourceAlias = select->fromClause->alias;
        projections = &select->selectList;
    } else if (const auto* insert = dynamic_cast<const InsertStmt*>(statement)) {
        sourceName = insert->tableName; projections = &insert->returning;
        images = &insert->returningOptions;
    } else if (const auto* update = dynamic_cast<const UpdateStmt*>(statement)) {
        sourceName = update->tableName; sourceAlias = update->alias;
        projections = &update->returning; images = &update->returningOptions;
    } else if (const auto* deletion = dynamic_cast<const DeleteStmt*>(statement)) {
        sourceName = deletion->tableName; sourceAlias = deletion->alias;
        projections = &deletion->returning; images = &deletion->returningOptions;
    } else if (const auto* merge = dynamic_cast<const MergeStmt*>(statement)) {
        sourceName = merge->targetTable; sourceAlias = merge->targetAlias;
        projections = &merge->returning; images = &merge->returningOptions;
    }
    if (!projections || projections->empty()) return result;
    // String/comment data and expression grammar (e.g. EXTRACT ... FROM)
    // never introduce a relation. Only the parser's actual range source can
    // request physical table-origin metadata for this legacy descriptor.
    CatalogManager::QualifiedName source;
    if (!CatalogManager::parseQualifiedName(sourceName, source, true)) return result;
    if (select && source.schema.empty()) {
        const auto shadowsPhysical = [&](const std::vector<SelectStmt::CTE>& definitions) {
            for (const auto& cte : definitions) {
                CatalogManager::QualifiedName name;
                if (CatalogManager::parseQualifiedName(cte.name, name, true) && name.name == source.name)
                    return true;
            }
            return false;
        };
        if (shadowsPhysical(select->ctes) || (with && shadowsPhysical(with->ctes))) return result;
    }
    // Resolve the actual SQL range from copied metadata, not a physical
    // temp filename, a result label, or a data scan. In particular do not
    // call the execution resolver: it notes temporary-relation access.
    const auto catalog = g_engine.catalogService().metadataSnapshot(session.currentDB, false);
    std::vector<std::string> schemas;
    if (!source.schema.empty()) {
        schemas.push_back(source.schema == "pg_temp"
            ? sessionTempSchemaName(session) : source.schema);
    } else if (source.name == "pg_type") {
        schemas = effectiveRelationSearchPath(&session);
    } else {
        schemas.push_back(sessionTempSchemaName(session));
        schemas.push_back("pg_catalog");
        std::vector<std::string> entries; std::string canonical;
        if (!parseSessionSearchPath(session.searchPath, entries, canonical)) entries = {"public"};
        for (const auto& entry : entries)
            schemas.push_back(expandSessionSearchPathEntry(entry, session.username));
    }
    std::string actualSchema;
    for (auto schema : schemas) {
        if (schema == "pg_temp") schema = sessionTempSchemaName(session);
        if (schema == "pg_catalog" && source.name == "pg_type") {
            if (describeWriteTarget) requireWritableBuiltinRelation(schema, source.name);
            return result;
        }
        Oid namespaceOid = INVALID_OID;
        for (const auto& name : catalog.namespaces)
            if (name.nspname == schema) { namespaceOid = name.oid; break; }
        if (namespaceOid == INVALID_OID) continue;
        for (const auto& relation : catalog.relations) {
            if (relation.relnamespace != namespaceOid || relation.relname != source.name) continue;
            // A nearer view/virtual relation shadows a farther physical
            // table; metadata lookup must follow the same namespace order.
            const bool materialized = select && relation.relkind == 'm';
            if (relation.relkind != 'r' && !materialized) {
                result.logicalView = select && relation.relkind == 'v';
                return result;
            }
            auto physical = schema == sessionTempSchemaName(session)
                ? tempTablePrefix(session, source.name)
                : schema == "public" ? source.name : schema + "__" + source.name;
            if (materialized) {
                const auto view = g_engine.resolveMaterializedView(session.currentDB, schema, source.name);
                if (!view) return result;
                physical = view->backingTable;
            }
            if (!g_engine.tableExists(session.currentDB, physical)) return result;
            result.table = g_engine.getTableSchema(session.currentDB, physical);
            result.relationOid = relation.oid; actualSchema = schema;
            std::unordered_map<Oid, const PgTypeRow*> types;
            const auto findType = [&](Oid oid) -> const PgTypeRow* {
                const auto [entry, inserted] = types.try_emplace(oid, nullptr);
                if (inserted) {
                    for (const auto& candidate : catalog.types)
                        if (candidate.oid == oid) { entry->second = &candidate; break; }
                }
                return entry->second;
            };
            for (const auto& attribute : catalog.attributes)
                if (attribute.attrelid == relation.oid && attribute.attnum > 0 && !attribute.attisdropped) {
                    auto valueAttribute = attribute;
                    std::set<Oid> ancestry;
                    for (;;) {
                        const auto* type = findType(valueAttribute.atttypid);
                        if (type && type->typtype == 'e') result.scalarEnumOids.insert(type->oid);
                        if (type && type->typtype == 'c') result.namedRecordOids.insert(type->oid);
                        if (type && type->oid >= OidGenerator::kFirstUserOid && ancestry.empty() &&
                            attribute.attndims > 0) {
                            // A legacy column may have the element OID.
                            const auto* element = type->typtype == 'c' ? type : findType(type->typelem);
                            const auto* array = element == type ? findType(type->typarray) : type;
                            if (element && array && isNamedRecordArray(*array, *element) &&
                                std::any_of(catalog.relations.begin(), catalog.relations.end(), [&](const auto& owner) {
                                    return owner.oid == element->typrelid && owner.reltype == element->oid &&
                                        owner.relkind == 'c';
                                }))
                                result.namedRecordArrayOids.emplace(type->oid, array->oid);
                        }
                        if (!type || type->typtype != 'd') break;
                        if (ancestry.size() >= 64 || !ancestry.insert(type->oid).second ||
                            type->typbasetype == INVALID_OID)
                            throw DbError("XX001", "invalid domain catalog ancestry");
                        if (valueAttribute.atttypmod < 0 && type->typtypmod >= 0)
                            valueAttribute.atttypmod = type->typtypmod;
                        valueAttribute.atttypid = type->typbasetype;
                    }
                    result.attributes.push_back(valueAttribute);
                }
            break;
        }
        if (result.relationOid != INVALID_OID) break;
    }
    // Native/legacy physical relations may lack catalog registration. They
    // can still provide type metadata, but never a fabricated relation OID.
    if (result.table.len() == 0 && source.schema.empty() &&
        g_engine.tableExists(session.currentDB, source.name))
        result.table = g_engine.getTableSchema(session.currentDB, source.name);
    if (result.table.len() == 0) return result;
    // The bound range owns renamed columns, including duplicate aliases.
    // Never reinterpret a local alias as a same-spelled physical column.
    if (hasDirectTableColumnAliases(select)) return result;
    std::string alias;
    CatalogManager::QualifiedName parsedAlias;
    if (CatalogManager::parseQualifiedName(sourceAlias, parsedAlias, true)) alias = parsedAlias.name;
    const auto imageAlias = [](bool aliased, const std::string& token, const char* fallback) {
        if (!aliased) return std::string(fallback);
        CatalogManager::QualifiedName decoded;
        return CatalogManager::parseQualifiedName(token, decoded, true)
            ? decoded.name : std::string{};
    };
    const auto ownsReference = [&](const ColumnRefExpr& reference) {
        if (reference.table.empty()) return reference.schema.empty();
        if (images && reference.schema.empty() &&
            (reference.table == imageAlias(images->oldAliased, images->oldAlias, "old") ||
             reference.table == imageAlias(images->newAliased, images->newAlias, "new"))) return true;
        if (!alias.empty()) return reference.schema.empty() && reference.table == alias;
        return reference.table == source.name &&
            (reference.schema.empty() || reference.schema == source.schema ||
             reference.schema == actualSchema ||
             (reference.schema == "pg_temp" && actualSchema == sessionTempSchemaName(session)));
    };
    // Projection provenance is positional. Output aliases, including aliases
    // colliding with another physical column, do not change a ColumnRef's
    // source. Computed expressions must not inherit that column's typmod/OID.
    const ProtocolSchemaColumnLookup findColumn(result.table, projections->size());
    for (size_t index = 0; index < projections->size(); ++index) {
        const auto& item = (*projections)[index];
        const auto* literal = dynamic_cast<const LiteralExpr*>(item.expr.get());
        const auto* column = dynamic_cast<const ColumnRefExpr*>(item.expr.get());
        if ((literal && literal->value == "*") ||
            (column && column->isWildcard && ownsReference(*column))) {
            for (size_t i = 0; i < result.table.len(); ++i)
                result.projections.push_back({i, index});
        } else if (column && ownsReference(*column)) {
            result.projections.push_back({findColumn.find(column->column), index});
        } else result.projections.push_back({std::nullopt, index});
    }
    return result;
}

ProtocolPhysicalSource protocolPhysicalSourceFromQuery(const std::string& sql, const Session& session,
                                                      bool describeWriteTarget = false) {
    SQLParser parser;
    return protocolPhysicalSourceFromSyntax(parser.parseForBinding(sql), session, describeWriteTarget);
}

std::string protocolPhysicalTypeName(const Column& column) {
    // Storage retains legacy codec spellings: four-byte "float" is REAL,
    // not SQL FLOAT (float8), and "double" is not an SQL catalog type name.
    // Read the declared layout, never the returned cell's spelling/value.
    std::string elementType = column.dataType;
    if (elementType == "float" && column.dsize == sizeof(float))
        elementType = "real";
    else if (elementType == "double" && column.dsize == sizeof(double))
        elementType = "double precision";
    // Storage schemas retain the element name and a separate array flag.
    // A protocol descriptor needs the declared array identity, independently
    // of row count, NULL/value bytes, SQL alias, and number of dimensions.
    return column.isArray
        ? ExprHelper::canonicalResultTypeName(elementType + "[]")
        : elementType;
}

int16_t protocolTypeSize(uint32_t typeOid, const Column& column) {
    if (column.isArray) return -1;
    static const auto lengths = [] {
        std::unordered_map<uint32_t, int16_t> result;
        for (const auto& type : CatalogManager::builtinTypeRows())
            if (type.typnamespace == 11) result.emplace(type.oid, type.typlen);
        return result;
    }();
    const auto declared = lengths.find(typeOid);
    if (declared != lengths.end()) return declared->second;
    return column.isVariableLength ? -1 : static_cast<int16_t>(column.dsize);
}

void applyBoundProtocolDescriptor(std::vector<PgColumnDescription>& columns,
                                  const QueryRowDescriptor& descriptor,
                                  const Session& session) {
    if (descriptor.empty()) return;
    if (descriptor.size() != columns.size())
        throw DbError("XX000", "protocol output width differs from its bound descriptor");
    static const auto builtinTypes = [] {
        std::unordered_map<Oid, PgTypeRow> result;
        for (const auto& type : CatalogManager::builtinTypeRows())
            if (type.typnamespace == 11) result.emplace(type.oid, type);
        return result;
    }();
    std::optional<CatalogManager::MetadataSnapshot> catalog;
    const auto findType = [&](Oid oid) -> const PgTypeRow* {
        const auto builtin = builtinTypes.find(oid);
        if (builtin != builtinTypes.end()) return &builtin->second;
        if (!catalog) catalog = g_engine.catalogService().metadataSnapshot(session.currentDB);
        const auto found = std::find_if(catalog->types.begin(), catalog->types.end(),
            [&](const auto& type) { return type.oid == oid; });
        return found == catalog->types.end() ? nullptr : &*found;
    };
    for (size_t i = 0; i < columns.size(); ++i) {
        const auto& field = descriptor[i];
        if (field.typeOid == INVALID_OID) continue;
        auto& column = columns[i];
        if (field.physicalRelationOid && field.physicalAttributeNumber > 0) {
            column.tableOid = field.physicalRelationOid;
            column.attributeNumber = field.physicalAttributeNumber;
        }
        column.typeOid = field.typeOid;
        column.typeModifier = field.typeMod;
        column.enumType = false;
        std::set<Oid> ancestry;
        for (;;) {
            const auto* type = findType(column.typeOid);
            if (!type) throw DbError("42704", "bound output type does not exist");
            column.typeSize = type->typlen;
            if (type->typtype != 'd') {
                column.enumType = type->typtype == 'e';
                break;
            }
            if (ancestry.size() >= 64 || !ancestry.insert(type->oid).second ||
                type->typbasetype == INVALID_OID)
                throw DbError("XX001", "invalid domain catalog ancestry");
            // Keep the existing wire representation of domains: the actual
            // catalog OID supplies its base and inherited modifier, without
            // resolving a spelling through the current search_path.
            if (column.typeModifier < 0 && type->typtypmod >= 0)
                column.typeModifier = type->typtypmod;
            column.typeOid = type->typbasetype;
        }
    }
}

// R151 remains paused: root enum and arrays whose ultimate array element is
// enum (including domain bases) keep their complete original wire path.
// Records/record[] do not inspect their nested field declarations here.
static bool pausedTopEnumWireFamily(const DatumType& root) noexcept {
    const auto next=[](const DatumType* type) noexcept -> const DatumType* {
        return type && type->kind==DatumKind::Array?type->arrayElement.get():nullptr;
    };
    const DatumType* current=&root;const DatumType* slow=&root;const DatumType* fast=&root;
    for(;;) {
        if(!current || !current->codecOid)return true; // cannot prove ordinary
        if(current->kind!=DatumKind::Array)
            return current->kind==DatumKind::Scalar && current->enumType;
        current=next(current);slow=next(slow);fast=next(next(fast));
        if(slow && fast && slow==fast)return true; // no new error/validation
    }
}
static void applyTypedResultCodecMetadata(std::vector<PgColumnDescription>& columns,
    const std::optional<QueryRowDescriptor>& declaration) {
    if(!declaration || declaration->size()!=columns.size() ||
       std::any_of(columns.begin(),columns.end(),[](const auto& column) {
           return column.formatCode<0 || column.formatCode>1;
       }))return;
    for(size_t i=0;i<columns.size();++i) {
        auto& column=columns[i];const auto& field=declaration->at(i);
        const auto& type=field.typeMetadata;
        const bool outputAnyArray=type && type->actualOid==2277 && type->codecOid==2277 &&
            type->kind==DatumKind::Array && type->hasBinaryOutput;
        // A genuine anyarray output resolves its element from each owned
        // value. Its new codec separately rejects the paused enum family.
        if(column.formatCode!=1 || !type || (!outputAnyArray && pausedTopEnumWireFamily(*type)))continue;
        const auto modifier=field.typeMod>=0?field.typeMod:type->effectiveTypeMod;
        // A new DataRow must not silently disagree with an earlier original
        // RowDescription. Unknown/mismatched declarations keep the old codec;
        // this sidecar never repairs OID/len/typmod or invents an array pair.
        if(column.typeOid!=type->codecOid || column.typeSize!=type->codecSize ||
           column.typeModifier!=modifier)continue;
        column.typeMetadata=type;
    }
}

int32_t protocolDeclaredTemporalPrecision(const Expr* expression, const Session& session,
    int32_t* requestedPrecision = nullptr, bool requireModifier = false,
    uint32_t* actualTypeOid = nullptr) {
    std::string spelling;
    if (const auto* cast = dynamic_cast<const CastExpr*>(expression)) {
        if (cast->implicit) return -1;
        spelling = cast->typeName;
        if (!cast->typeMods.empty()) {
            std::string arraySuffix;
            while (spelling.size() >= 2 && spelling.compare(spelling.size() - 2, 2, "[]") == 0) {
                spelling.resize(spelling.size() - 2);
                arraySuffix += "[]";
            }
            spelling += '(';
            for (size_t i = 0; i < cast->typeMods.size(); ++i)
                spelling += (i ? "," : "") + cast->typeMods[i];
            spelling += ')' + arraySuffix;
        }
    } else if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(expression);
               binary && binary->op == "::" && binary->right) {
        spelling = binary->right->toString();
    } else if (const auto* literal = dynamic_cast<const LiteralExpr*>(expression)) {
        spelling = literal->typeName;
    }
    if (spelling.empty()) return -1;
    try {
        const auto declaration = SQLParser::parseTypeSpecification(spelling);
        if (requireModifier && declaration.typeMods.empty()) return -1;
        CatalogManager::QualifiedName requested;
        if (!CatalogManager::parseQualifiedName(declaration.typeName, requested, true)) return -1;
        const bool timeName = requested.name == "time" || requested.name == "_time";
        const bool otherTemporalName = requested.name == "timetz" || requested.name == "_timetz" ||
            requested.name == "timestamp" || requested.name == "_timestamp" ||
            requested.name == "timestamptz" || requested.name == "_timestamptz";
        if (!timeName && !otherTemporalName) return -1;
        // Spelling only selects candidates: the actual scalar/array OID
        // owns precision. Never infer a user type from a familiar name.
        const auto catalog = regtype_detail::metadata(g_engine, session.currentDB);
        const auto declared = resolveDeclaredTypeName(spelling, &catalog, &session);
        const char* builtin = declared.typeOid == 1083 || declared.typeOid == 1183 ? "time" :
            declared.typeOid == 1266 || declared.typeOid == 1270 ? "timetz" :
            declared.typeOid == 1114 || declared.typeOid == 1115 ? "timestamp" :
            declared.typeOid == 1184 || declared.typeOid == 1185 ? "timestamptz" : nullptr;
        if (!builtin) return -1;
        if (declaration.typeMods.empty()) {
            if (actualTypeOid) *actualTypeOid = declared.typeOid;
            return -1; // A genuine bare temporal CAST owns unconstrained precision.
        }
        if (declaration.typeMods.size() != 1) return -1;
        const auto precision = parsePostgresIntegerText(declaration.typeMods.front(), 32);
        if (precision.error != IntegerTextError::None || precision.value < 0) return -1;
        const auto modifier = TypeRegistry::instance().applyTypeMods(
            builtin, {std::to_string(std::min<int64_t>(precision.value, 6))});
        if (!modifier.ok()) return -1;
        if (actualTypeOid) *actualTypeOid = declared.typeOid;
        if (requestedPrecision) *requestedPrecision = static_cast<int32_t>(precision.value);
        return modifier.typmod;
    } catch (const DbError& failure) {
        const auto& state = failure.sqlState();
        // Existing analysis owns invalid declarations. I/O, cancellation
        // and corrupt metadata must never become an unconstrained typmod.
        if (state == "42601" || state == "42704" || state == "3F000" || state == "22023")
            return -1;
        throw;
    }
}

// Several checks inspect the same raw syntax while handling one request.
// Keep their tree local, separate from the binder, transaction and portal state.
class ProtocolQuerySyntax {
    const std::string& sql_;
    mutable std::optional<ParseResult> parsed_;
public:
    explicit ProtocolQuerySyntax(const std::string& sql) : sql_(sql) {}
    const std::string& sql() const { return sql_; }
    const ParseResult& parse() const {
        if (!parsed_) {
            SQLParser parser;
            parsed_.emplace(parser.parseForBinding(sql_));
        }
        return *parsed_;
    }
};

std::vector<QueryNotice> protocolTemporalPrecisionNotices(const ProtocolQuerySyntax& syntax,
                                                     const Session& session) {
    std::vector<QueryNotice> notices;
    if (SQLParser::classify(syntax.sql()) != SqlCommand::Select) return notices;
    const auto& parsed = syntax.parse();
    const auto* select = parsed.isValid()
        ? dynamic_cast<const SelectStmt*>(parsed.stmt.get()) : nullptr;
    if (!select) return notices;
    // Only actual direct projection declarations own these notices. Do not
    // search text/comments, evaluate a datum, or guess an unresolved type.
    for (const auto& item : select->selectList) {
        int32_t precision = -1;
        uint32_t oid = 0;
        (void)protocolDeclaredTemporalPrecision(item.expr.get(), session, &precision, true, &oid);
        if (precision <= 6) continue;
        const bool timestamp = oid == 1114 || oid == 1115 || oid == 1184 || oid == 1185;
        const bool zoned = oid == 1266 || oid == 1270 || oid == 1184 || oid == 1185;
        notices.push_back(QueryNotice{"WARNING", "22023",
            std::string(timestamp ? "TIMESTAMP(" : "TIME(") + std::to_string(precision) + ")" +
            (zoned ? " WITH TIME ZONE" : "") + " precision reduced to maximum allowed, 6"});
    }
    return notices;
}

int32_t protocolDeclaredIntervalModifier(const Expr* expression, const Session& session, uint32_t outputOid) {
    if (!expression) return -1;
    try {
        ColumnDef declaration;
        if (const auto* cast = dynamic_cast<const CastExpr*>(expression)) {
            if (cast->implicit) return -1;
            declaration.typeName = cast->typeName;
            declaration.typeMods = cast->typeMods;
            while (declaration.typeName.size() >= 2 &&
                   declaration.typeName.compare(declaration.typeName.size()-2, 2, "[]") == 0) {
                declaration.typeName.resize(declaration.typeName.size()-2);
                declaration.isArray = true;
            }
        } else if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(expression);
                   binary && binary->op == "::" && binary->right) {
            declaration = SQLParser::parseTypeSpecification(binary->right->toString());
        } else if (const auto* literal = dynamic_cast<const LiteralExpr*>(expression);
                   literal && !literal->typeName.empty()) {
            declaration = SQLParser::parseTypeSpecification(literal->typeName);
        } else return -1;
        if (declaration.typeMods.empty()) return -1;
        CatalogManager::QualifiedName requested;
        if (!CatalogManager::parseQualifiedName(declaration.typeName, requested, true) ||
            (requested.name != "interval" && requested.name != "_interval")) return -1;
        // Resolve the original base identity, not a rewritten keyword type.
        // Qualified internal declarations carry semantic (mask, precision)
        // arguments that must not be rendered as a new SQL declaration.
        const auto catalog = regtype_detail::metadata(g_engine, session.currentDB);
        const auto declared = resolveDeclaredTypeName(declaration.typeName +
            (declaration.isArray ? "[]" : ""), &catalog, &session);
        if (declared.typeOid != outputOid) return -1;
        const auto modifier = TypeRegistry::instance().applyTypeMods("interval", declaration.typeMods);
        return modifier.ok() ? modifier.typmod : -1;
    } catch (const DbError& failure) {
        const auto& state = failure.sqlState();
        if (state == "42601" || state == "42704" || state == "3F000" || state == "22023")
            return -1; // Existing declaration analysis owns these errors.
        throw; // Never suppress I/O, cancellation or corrupt metadata.
    }
}

std::optional<int32_t> protocolDeclaredCastModifier(const Expr* expression, const Session& session,
                                                    uint32_t outputOid) {
    switch (outputOid) {
    case 1083: case 1183: case 1266: case 1270:
    case 1114: case 1115: case 1184: case 1185: {
        uint32_t actualOid = INVALID_OID;
        const int32_t precision = protocolDeclaredTemporalPrecision(expression, session, nullptr, false, &actualOid);
        if (actualOid == outputOid) return precision;
        return std::nullopt;
    }
    case 1186: case 1187: {
        const auto modifier = protocolDeclaredIntervalModifier(expression, session, outputOid);
        if (modifier >= 0) return modifier;
        return std::nullopt;
    }
    case 1042: case 1014: case 1043: case 1015:
    case 1560: case 1561: case 1562: case 1563:
    case 1700: case 1231:
        break;
    default:
        return std::nullopt;
    }
    try {
        ColumnDef declaration;
        if (const auto* cast = dynamic_cast<const CastExpr*>(expression)) {
            if (cast->implicit) return std::nullopt;
            declaration = SQLParser::parseTypeSpecification(cast->typeName);
            declaration.typeMods = cast->typeMods;
        } else if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(expression);
                   binary && binary->op == "::" && binary->right) {
            declaration = SQLParser::parseTypeSpecification(binary->right->toString());
        } else return std::nullopt;
        // SQL keywords own their length-one defaults; physical type names
        // (including qualified/quoted bit and bpchar) do not. Resolve the
        // actual catalog identity before interpreting a length modifier.
        const auto catalog = regtype_detail::metadata(g_engine, session.currentDB);
        const auto declared = resolveDeclaredTypeName(declaration.typeName +
            (declaration.isArray ? "[]" : ""), &catalog, &session);
        if (declared.typeOid != outputOid) return std::nullopt;
        if (outputOid == 1700 || outputOid == 1231) {
            const auto modifier = TypeRegistry::instance().applyTypeMods("numeric", declaration.typeMods);
            if (modifier.ok()) return modifier.typmod;
            return std::nullopt;
        }
        const bool character = outputOid == 1042 || outputOid == 1014 ||
                               outputOid == 1043 || outputOid == 1015;
        if (declaration.typeMods.empty()) {
            const auto syntax = lowerProtocolText(declaration.typeName);
            if (syntax == "char" || syntax == "character") return 5;
            if (syntax == "bit") return 1;
            return -1; // Authoritative unconstrained declaration, not absence.
        }
        if (declaration.typeMods.size() != 1) return std::nullopt;
        const auto length = parsePostgresIntegerText(declaration.typeMods.front(), 32);
        const int32_t header = character ? 4 : 0;
        if (length.error != IntegerTextError::None || length.value < 0 ||
            length.value > std::numeric_limits<int32_t>::max() - header)
            return std::nullopt; // Existing declaration analysis owns errors.
        return static_cast<int32_t>(length.value + header);
    } catch (const DbError& failure) {
        const auto& state = failure.sqlState();
        if (state == "42601" || state == "42704" || state == "3F000" || state == "22023")
            return std::nullopt;
        throw; // Never hide I/O, cancellation or corrupt metadata failures.
    }
}

void retainProtocolArrayConstructorModifiers(const std::string& sql,
    const Session& session,std::vector<PgColumnDescription>& columns,
    const std::vector<uint32_t>* parameterOids);

std::vector<QueryBindingDatum> protocolMetadataParameters(const Session& session,
    const std::vector<uint32_t>& parameterOids);

// A VALUES declaration owns modifiers independently of its values. Reuse
// the existing type binder, not a query plan, data length or cached portal.
// CASE/query children and other incremental query hosts keep their owners.
std::optional<QueryRowDescriptor> protocolValuesDeclaration(
    const std::string& sql,const Session& session,
    const std::vector<uint32_t>& parameterOids={},
    const QueryRowDescriptor* supplied=nullptr) {
    if(firstSqlKeyword(sql)!="values" || session.currentDB.empty())return std::nullopt;
    SQLParser parser;const auto parsed=parser.parseForBinding(sql);
    const auto* select=parsed.isValid()?dynamic_cast<const SelectStmt*>(parsed.stmt.get()):nullptr;
    if(!select || select->command!=SqlCommand::Values || !select->ctes.empty() ||
       select->fromClause || select->setOp!=SetOp::None || !select->orderBy.empty() ||
       select->whereClause || select->having || select->limit || select->offset ||
       !select->windowDefs.empty() || !select->locking.empty())return std::nullopt;
    std::function<bool(const Expr*)> scalar=[&](const Expr* value) {
        if(!value || value->preparedSubquery)return false;
        if(const auto* literal=dynamic_cast<const LiteralExpr*>(value)) {
            return !literal->parenthesizedQuery();
        }
        if(dynamic_cast<const ParameterExpr*>(value))return true;
        if(const auto* cast=dynamic_cast<const CastExpr*>(value))return scalar(cast->operand.get());
        if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(value))return scalar(unary->operand.get());
        if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(value))
            return scalar(binary->left.get()) && (binary->op=="::" || scalar(binary->right.get()));
        if(const auto* array=dynamic_cast<const ArrayExpr*>(value))
            return std::all_of(array->elements.begin(),array->elements.end(),[&](const auto& member){return scalar(member.get());});
        if(const auto* call=dynamic_cast<const FunctionCallExpr*>(value)) {
            if(call->hasOver || call->distinct || call->filter || call->setReturning ||
               !call->orderBy.empty() || !call->aggregateOrderKeys.empty())return false;
            return std::all_of(call->args.begin(),call->args.end(),[&](const auto& arg){return scalar(arg.get());}) &&
                std::all_of(call->namedArgs.begin(),call->namedArgs.end(),[&](const auto& arg){return scalar(arg.value.get());});
        }
        return false;
    };
    for(const auto& row:select->valuesRows)for(const auto& value:row)
        if(!scalar(value.get()))return std::nullopt;
    if(supplied)return *supplied;
    auto* previous=currentSession();setCurrentSession(const_cast<Session*>(&session));
    struct Restore {Session* previous;~Restore(){setCurrentSession(previous);}} restore{previous};
    try {
        return g_engine.prepareBoundQuery(session.currentDB,sql,
            protocolMetadataParameters(session,parameterOids)).output;
    } catch(const DbError& error) {
        // This optional declaration probe must not change the old input-
        // validation/error phase. The existing consumer still reports its
        // semantic errors. Never suppress I/O, cancellation or corruption.
        const auto& code=error.sqlState();
        if(code.rfind("22",0)==0 || code.rfind("42",0)==0 ||
           code=="3F000" || code=="0A000")return std::nullopt;
        throw;
    }
}

std::vector<PgColumnDescription> describeProtocolColumns(const QueryResult& result,
        const std::string& sql, const Session& session,
        const QueryRowDescriptor* preparedOutput = nullptr,
        const std::vector<const Expr*>* projectionExpressions = nullptr) {
    std::vector<PgColumnDescription> descriptions;
    descriptions.reserve(result.columns.size());
    std::optional<QueryRowDescriptor> physicalDeclaredOutput;

    const auto valuesDeclaration=protocolValuesDeclaration(sql,session,{},preparedOutput);
    if(valuesDeclaration && valuesDeclaration->size()!=result.columns.size())
        throw DbError("XX000","VALUES protocol result width differs from its declaration");
    SQLParser parser;
    const auto parsed = parser.parseForBinding(sql);
    const auto source = protocolPhysicalSourceFromSyntax(parsed, session);
    const auto& table = source.table;
    const auto relationOid = source.relationOid;
    const auto& catalogAttributes = source.attributes;
    // Match actual column names rather than compacted storage positions.
    // DROP COLUMN leaves holes in attnum, and older catalogs may be sparse.
    std::unordered_map<std::string_view, const PgAttributeRow*> attributesByName;
    if (result.columns.size() > 4 && catalogAttributes.size() > 16) {
        attributesByName.reserve(catalogAttributes.size());
        for (const auto& attribute : catalogAttributes)
            attributesByName.try_emplace(attribute.attname, &attribute);
    }
    const auto findAttribute = [&](std::string_view name) -> const PgAttributeRow* {
        if (!attributesByName.empty()) {
            const auto found = attributesByName.find(name);
            return found == attributesByName.end() ? nullptr : found->second;
        }
        for (const auto& attribute : catalogAttributes)
            if (attribute.attname == name) return &attribute;
        return nullptr;
    };
    // A legacy view's display/materialization adapter is not its declaration.
    // Bind the real query output read-only, or reuse the caller's typed
    // parameter descriptor. Never reinterpret an array as fallback TEXT.
    std::optional<PreparedQuery> viewDescriptor;
    const QueryRowDescriptor* viewOutput = nullptr;
    if (source.logicalView) {
        viewOutput = preparedOutput;
        if (!viewOutput) {
            viewDescriptor.emplace(g_engine.prepareBoundQuery(session.currentDB, sql, {}, true));
            attachPreparedProjectionOrigins(viewDescriptor->output, *viewDescriptor, session);
            viewOutput = &viewDescriptor->output;
        }
        if (viewOutput->size() != result.columns.size())
            throw DbError("XX000", "view protocol result width differs from its descriptor");
    }

    for (const auto& name : result.columns) {
        PgColumnDescription description;
        description.name = name;
        description.moneyLocale = session.lcMonetary;
        const size_t columnIndex = descriptions.size();
        const std::optional<size_t> physicalColumn =
            source.projections.size() == result.columns.size()
                ? source.projections[columnIndex].column : std::nullopt;
        const bool hasStructuredType =
            columnIndex < result.columnTypes.size() &&
            !result.columnTypes[columnIndex].empty();
        if (hasStructuredType) {
            Column expressionColumn;
            expressionColumn.dataType = result.columnTypes[columnIndex];
            expressionColumn.isVariableLength = true;
            const std::string typeName =
                lowerProtocolText(expressionColumn.dataType);
            description.typeOid = isByteaTypeName(typeName)
                                      ? 17
                                      : mapBuiltinTypeNameToOid(typeName);
            if (description.typeOid == INVALID_OID) description.typeOid = 25;
            description.typeSize = protocolTypeSize(description.typeOid, expressionColumn);
        }
        if (viewOutput) {
            const auto& field = (*viewOutput)[columnIndex];
            description.typeOid = field.typeOid != INVALID_OID
                ? field.typeOid : mapBuiltinTypeNameToOid(field.type);
            if (description.typeOid == INVALID_OID)
                throw DbError("XX000", "view protocol output has no declared type");
            Column declared;
            declared.dataType = field.type;
            declared.isVariableLength = true;
            description.typeSize = protocolTypeSize(description.typeOid, declared);
            description.typeModifier = field.typeMod;
        }
        if (physicalColumn && *physicalColumn < table.len()) {
            const Column& column = table.cols[*physicalColumn];
            const std::string physicalTypeName =
                lowerProtocolText(protocolPhysicalTypeName(column));
            // Some execution consumers still publish storage codec names in
            // columnTypes. Only a genuine direct physical projection may
            // translate those names; expression aliases must keep their type.
            const bool structuredFloatingMatchesPhysical = hasStructuredType &&
                !column.isArray && column.domainName.empty() &&
                ((column.dataType == "float" && column.dsize == sizeof(float)) ||
                 (column.dataType == "double" && column.dsize == sizeof(double))) &&
                (lowerProtocolText(result.columnTypes[columnIndex]) == column.dataType ||
                 ExprHelper::canonicalResultTypeName(result.columnTypes[columnIndex]) == physicalTypeName);
            const bool structuredMatchesPhysical = structuredFloatingMatchesPhysical || (hasStructuredType &&
                (!column.domainName.empty() || column.isArray || physicalTypeName == "bit" ||
                 physicalTypeName == "bit varying" ||
                 physicalTypeName == "character" ||
                 physicalTypeName == "char" ||
                 physicalTypeName == "bpchar" ||
                 physicalTypeName == "varchar" ||
                 physicalTypeName == "numeric" ||
                 physicalTypeName == "interval" ||
                 physicalTypeName == "inet" || physicalTypeName == "cidr" ||
                 physicalTypeName == "macaddr" ||
                 physicalTypeName == "macaddr8" ||
                 isGeometryTypeName(physicalTypeName)) &&
                // ARRAY-containing star projections publish canonical scalar
                // spellings too (character/character varying, not char/varchar).
                // Match the declared identity before preserving its typmod;
                // projection provenance above still excludes expressions.
                ExprHelper::canonicalResultTypeName(result.columnTypes[columnIndex]) ==
                    ExprHelper::canonicalResultTypeName(physicalTypeName));
            if (!hasStructuredType || structuredMatchesPhysical) {
                const std::string typeName = physicalTypeName;
                description.typeOid = isByteaTypeName(typeName)
                                          ? 17
                                          : mapBuiltinTypeNameToOid(typeName);
                if (description.typeOid == INVALID_OID) description.typeOid = 25;
                description.typeSize = protocolTypeSize(description.typeOid, column);
                const bool unconstrainedVarbit =
                    typeName == "bit varying" && column.dsize == 8388608;
                description.typeModifier =
                    !column.isArray && column.isVariableLength && column.dsize > 0 &&
                            !unconstrainedVarbit
                        ? static_cast<int32_t>(column.dsize + 4)
                        : -1;
                if (character_column::varying(column) && column.typeMod != -1)
                    description.typeModifier = character_column::protocolModifier(column);
                std::string bitBaseType = typeName;
                if (column.isArray && bitBaseType.size() >= 2 &&
                    bitBaseType.compare(bitBaseType.size() - 2, 2, "[]") == 0)
                    bitBaseType.resize(bitBaseType.size() - 2);
                if (bitBaseType == "bit" ||
                    ((bitBaseType == "bit varying" || bitBaseType == "varbit") &&
                     column.dsize != 8388608))
                    description.typeModifier = static_cast<int32_t>(column.dsize);
            }
            std::string temporalBaseType = physicalTypeName;
            if (column.isArray && temporalBaseType.size() >= 2 &&
                temporalBaseType.compare(temporalBaseType.size() - 2, 2, "[]") == 0)
                temporalBaseType.resize(temporalBaseType.size() - 2);
            const bool temporalPrecisionMatchesPhysical = column.domainName.empty() &&
                (temporalBaseType == "time" || temporalBaseType == "timetz" ||
                 temporalBaseType == "timestamp" || temporalBaseType == "timestamptz") &&
                (!hasStructuredType || ExprHelper::canonicalResultTypeName(result.columnTypes[columnIndex]) ==
                    ExprHelper::canonicalResultTypeName(physicalTypeName));
            // Only real column projections inherit declaration precision.
            // Preserve the authoritative logical OID/length rather than
            // leaking a TIME/TIMETZ storage width through the catalog path.
            if (temporalPrecisionMatchesPhysical)
                description.typeModifier = column.typeMod;
            description.tableOid = relationOid;
            description.attributeNumber = static_cast<uint16_t>(*physicalColumn + 1);
            if (const auto* found = findAttribute(column.dataName)) {
                const auto& attribute = *found;
                description.attributeNumber = static_cast<uint16_t>(attribute.attnum);
                if (!hasStructuredType || structuredMatchesPhysical) {
                    // Older/current project catalogs may publish the
                    // element OID plus attndims. Do not overwrite an
                    // authoritative schema array declaration with that
                    // scalar OID or its fixed element length.
                    if (!column.isArray && attribute.atttypid != INVALID_OID)
                        description.typeOid = attribute.atttypid;
                    if (!column.isArray && attribute.attlen != 0)
                        description.typeSize = attribute.attlen;
                    description.typeModifier = attribute.atttypmod;
                }
                if (temporalPrecisionMatchesPhysical)
                    description.typeModifier = column.typeMod;
                if (!column.isArray && (source.scalarEnumOids.count(attribute.atttypid) ||
                                        source.namedRecordOids.count(attribute.atttypid))) {
                    // Only this AST's genuine physical projection and
                    // matched catalog attribute can supply the identity.
                    // An output alias or type spelling cannot select it.
                    if (!physicalDeclaredOutput) physicalDeclaredOutput.emplace(result.columns.size());
                    auto& field = (*physicalDeclaredOutput)[columnIndex];
                    field.typeOid = attribute.atttypid;
                    field.typeMod = attribute.atttypmod;
                }
                if (column.isArray && column.domainName.empty()) {
                    const auto array = source.namedRecordArrayOids.find(attribute.atttypid);
                    if (array != source.namedRecordArrayOids.end()) {
                        if (!physicalDeclaredOutput) physicalDeclaredOutput.emplace(result.columns.size());
                        auto& field = (*physicalDeclaredOutput)[columnIndex];
                        field.typeOid = array->second;
                        field.typeMod = attribute.atttypmod;
                    }
                }
            }
        }
        if(valuesDeclaration) {
            const auto& field=(*valuesDeclaration)[columnIndex];
            // Only the matching actual identity can supply this modifier.
            // Do not borrow a different/custom type or repair its OID here.
            if(field.typeOid!=INVALID_OID && field.typeOid==description.typeOid)
                description.typeModifier=field.typeMod;
        }
        descriptions.push_back(std::move(description));
    }
    const auto applyCast = [&](size_t index, const Expr* expression) {
        auto& field = descriptions[index];
        if (expression && field.tableOid == INVALID_OID) {
            if (const auto modifier = protocolDeclaredCastModifier(expression, session, field.typeOid))
                field.typeModifier = *modifier;
        }
    };
    if (projectionExpressions) {
        // The caller already expanded stars against the visible source schema.
        for (size_t i = 0; i < descriptions.size(); ++i)
            applyCast(i, projectionExpressions->at(i));
    } else if (!descriptions.empty() && !valuesDeclaration) {
        const auto* select = parsed.isValid() ? dynamic_cast<const SelectStmt*>(parsed.stmt.get()) : nullptr;
        if (select && source.projections.size() == descriptions.size()) {
            for (size_t i = 0; i < descriptions.size(); ++i) {
                const auto& position = source.projections[i];
                if (!position.column)
                    applyCast(i, select->selectList[position.itemIndex].expr.get());
            }
        } else if (select && select->selectList.size() == descriptions.size()) {
            for (size_t i = 0; i < descriptions.size(); ++i)
                applyCast(i, select->selectList[i].expr.get());
        }
    }
    retainProtocolArrayConstructorModifiers(sql,session,descriptions,nullptr);
    if (physicalDeclaredOutput) applyBoundProtocolDescriptor(descriptions, *physicalDeclaredOutput, session);
    if (preparedOutput) applyBoundProtocolDescriptor(descriptions, *preparedOutput, session);
    else if (viewOutput) applyBoundProtocolDescriptor(descriptions, *viewOutput, session);
    else if (valuesDeclaration) applyBoundProtocolDescriptor(descriptions, *valuesDeclaration, session);
    return descriptions;
}

// Parse and Describe share the query host's genuine pure descriptor. Returning
// false means another existing consumer owns the shape, not an analysis error.
bool describePreparedSetResult(const ProtocolQuerySyntax& syntax, Session& session,
                               std::vector<PgColumnDescription>& columns) {
    SQLParser parser;
    const auto& sql = syntax.sql();
    const auto& probe = syntax.parse();
    if(!probe.isValid()) {
        int depth=0;
        for(const auto& token:SQLParser::tokenize(sql)) {
            if(token=="("){++depth;continue;}if(token==")"){--depth;continue;}
            const auto word=SQLParser::toLower(token);
            if(!depth && (word=="union" || word=="intersect" || word=="except"))
                throw DbError("42601",probe.error);
        }
    }
    const Stmt* statement = probe.isValid() ? probe.stmt.get() : nullptr;
    if (const auto* with = dynamic_cast<const WithStmt*>(statement))
        statement = with->statement.get();
    const auto* select = dynamic_cast<const SelectStmt*>(statement);
    if (!select) return false;
    std::function<bool(const SelectStmt*)> setQuery;
    std::function<bool(const Expr*)> setValue = [&](const Expr* value) {
        if (!value) return false;
        if (const auto* child = dynamic_cast<const SelectStmt*>(value->preparedSubquery.get()))
            return setQuery(child);
        if (const auto* literal = dynamic_cast<const LiteralExpr*>(value)) {
            // This is the parser's SQL-child grammar envelope, not arbitrary
            // string data or a search for UNION in rendered expression text.
            if (literal->parenthesizedQuery()) {
                const auto parsedChild=parser.parseForBinding(literal->value);
                return parsedChild.isValid() && setQuery(dynamic_cast<const SelectStmt*>(parsedChild.stmt.get()));
            }
        } else if (const auto* binary=dynamic_cast<const BinaryOpExpr*>(value))return setValue(binary->left.get()) || (binary->op!="::" && setValue(binary->right.get()));
        else if (const auto* quantified=dynamic_cast<const QuantifiedComparisonExpr*>(value))return setValue(quantified->left.get()) || setValue(quantified->right.get());
        else if (const auto* unary=dynamic_cast<const UnaryOpExpr*>(value))return setValue(unary->operand.get());
        else if (const auto* cast=dynamic_cast<const CastExpr*>(value))return setValue(cast->operand.get());
        else if (const auto* call=dynamic_cast<const FunctionCallExpr*>(value)) {
            for (const auto& arg:call->args)if(setValue(arg.get()))return true;
            for (const auto& arg:call->namedArgs)if(setValue(arg.value.get()))return true;
        } else if (const auto* conditional=dynamic_cast<const CaseExpr*>(value)) {
            if(setValue(conditional->switchExpr.get()) || setValue(conditional->elseExpr.get()))return true;
            for(const auto& arm:conditional->whenClauses)if(setValue(arm.first.get()) || setValue(arm.second.get()))return true;
        } else if(const auto* array=dynamic_cast<const ArrayExpr*>(value)) {
            for(const auto& cell:array->elements)if(setValue(cell.get()))return true;
        }
        return false;
    };
    const auto setSource = [&](const auto& visit, const FromItem* source) -> bool {
        if (!source) return false;
        if (source->type == FromItem::Type::Subquery)
            return setQuery(dynamic_cast<const SelectStmt*>(source->subquery.get()));
        if (source->type == FromItem::Type::Join)
            return visit(visit, source->left.get()) || visit(visit, source->right.get());
        return false;
    };
    setQuery = [&](const SelectStmt* query) {
        if(!query)return false;
        if(query->setOp!=SetOp::None)return true;
        for(const auto& item:query->selectList)if(setValue(item.expr.get()))return true;
        if (setValue(query->whereClause.get())) return true;
        if (std::any_of(query->ctes.begin(), query->ctes.end(), [](const auto& cte) {
                return cte.recursive || !dynamic_cast<const SelectStmt*>(cte.query.get());
            })) return false;
        for (const auto& cte : query->ctes)
            if (setQuery(static_cast<const SelectStmt*>(cte.query.get()))) return true;
        return setSource(setSource, query->fromClause.get());
    };
    if(!setQuery(select))return false;
    // The completed whole-tree binder owns common output types, UNKNOWN
    // input conversion and every branch namespace. Neither a left target
    // nor a source row is an authoritative set-query descriptor.
    auto prepared = g_engine.prepareBoundQuery(session.currentDB, sql);
    QueryResult shape;
    for (const auto& field : prepared.output) {
        shape.columns.push_back(field.name);
        shape.columnTypes.push_back(field.type);
    }
    columns = describeProtocolColumns(shape, std::string{}, session);
    // A set output has no physical origin. An enclosing SELECT may also
    // project ordinary source columns, whose bound origins are retained.
    if (select->setOp == SetOp::None)
        attachPreparedProjectionOrigins(prepared.output, prepared, session);
    applyBoundProtocolDescriptor(columns, prepared.output, session);
    // A zero-column SELECT still describes a row, including when no rows
    // survive the set operation.
    return true;
}

static bool protocolProjectionHasQueryChild(const Expr* value) {
    if (!value) return false;
    if (value->preparedSubquery) return true;
    if (const auto* literal = dynamic_cast<const LiteralExpr*>(value)) {
        // The binding parser marks the actual SQL-child envelope.
        return literal->parenthesizedQuery();
    }
    const auto queryChild = [](const ExprPtr& child) { return protocolProjectionHasQueryChild(child.get()); };
    if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(value))
        return queryChild(binary->left) || (binary->op != "::" && queryChild(binary->right));
    if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(value)) return queryChild(unary->operand);
    if (const auto* cast = dynamic_cast<const CastExpr*>(value)) return queryChild(cast->operand);
    if (const auto* call = dynamic_cast<const FunctionCallExpr*>(value)) {
        for (const auto& arg : call->args) if (queryChild(arg)) return true;
        for (const auto& arg : call->namedArgs) if (queryChild(arg.value)) return true;
    }
    if (const auto* conditional = dynamic_cast<const CaseExpr*>(value)) {
        if (queryChild(conditional->switchExpr) || queryChild(conditional->elseExpr)) return true;
        for (const auto& arm : conditional->whenClauses)
            if (queryChild(arm.first) || queryChild(arm.second)) return true;
    }
    if (const auto* array = dynamic_cast<const ArrayExpr*>(value))
        return std::any_of(array->elements.begin(), array->elements.end(), queryChild);
    if (const auto* row = dynamic_cast<const RowExpr*>(value))
        return std::any_of(row->elements.begin(), row->elements.end(), queryChild);
    return false;
}

bool describePreparedQueryHostResult(const ProtocolQuerySyntax& syntax, Session& session,
                                    std::vector<PgColumnDescription>& columns) {
    const auto& sql = syntax.sql();
    const auto& probe = syntax.parse();
    const auto* statement=probe.isValid()?dynamic_cast<const SelectStmt*>(probe.stmt.get()):nullptr;
    if(!statement || statement->fromClause)return false;
    const bool owned=std::any_of(statement->selectList.begin(),statement->selectList.end(),[&](const auto& target) {
        if (protocolProjectionHasQueryChild(target.expr.get())) return true;
        const auto* call=dynamic_cast<const FunctionCallExpr*>(target.expr.get());
        return call && g_engine.ownsPreparedSetReturningCall(session.currentDB,call);
    });
    if(!owned)return false;
    const auto prepared=g_engine.prepareBoundQuery(session.currentDB,sql);
    QueryResult shape;
    for(const auto& field:prepared.output){shape.columns.push_back(field.name);shape.columnTypes.push_back(field.type);}
    // Source-free expression outputs cannot borrow a child table's physical
    // attribute origin merely because their labels happen to match it.
    columns=describeProtocolColumns(shape,std::string{},session);
    applyBoundProtocolDescriptor(columns, prepared.output, session);
    return !columns.empty();
}

// Describe must not execute the statement: even a SELECT can call a function
// with side effects. Resolve statically knowable SELECT/RETURNING projections
// against the catalog and leave other query shapes to the execution path.
std::vector<QueryBindingDatum> protocolMetadataParameters(const Session& session,
    const std::vector<uint32_t>& parameterOids) {
    std::vector<QueryBindingDatum> parameters;
    std::optional<CatalogManager::MetadataSnapshot> catalog;
    std::function<std::string(uint32_t,std::set<uint32_t>)> typeName;
    typeName=[&](uint32_t oid,std::set<uint32_t> path)->std::string {
        if(!oid)return "unknown";
        if(const auto* builtin=valuesParameterCastType(oid))return builtin;
        if(!path.insert(oid).second || path.size()>64)throw DbError("XX001","invalid prepared parameter type ancestry");
        if(!catalog)catalog=g_engine.catalogService().metadataSnapshot(session.currentDB);
        for(const auto& type:catalog->types)if(type.oid==oid) {
            if(type.typelem && type.typcategory=='A' && type.typtype!='d')
                return typeName(type.typelem,std::move(path))+"[]";
            for(const auto& space:catalog->namespaces)if(space.oid==type.typnamespace) {
                if(space.nspname=="pg_catalog")return ExprHelper::canonicalResultTypeName(type.typname);
                const auto quote=[](const std::string& name) {
                    std::string result="\"";for(char c:name){result+=c;if(c=='\"')result+=c;}return result+'\"';
                };
                return quote(space.nspname)+"."+quote(type.typname);
            }
        }
        throw DbError("42704","prepared parameter type does not exist");
    };
    for(size_t i=0;i<parameterOids.size();++i) {
        QueryBindingDatum datum;
        datum.identity="protocol-parameter-"+std::to_string(i+1);
        datum.origin=ParameterOrigin::MetadataPlaceholder;
        datum.type=typeName(parameterOids[i],{});datum.position=i+1;
        parameters.push_back(std::move(datum));
    }
    return parameters;
}

// Recognize constructor-owned ordinary projections structurally. Independent
// CASE/planning, window and query-child hosts keep their existing owners.
unsigned int protocolArrayConstructorRole(const Expr* expression,size_t depth=0) {
    if (!expression) return 0U;
    if (depth>=128 || expression->preparedSubquery) return 2U;
    if (const auto* array=dynamic_cast<const ArrayExpr*>(expression)) {
        unsigned int role=1U;
        for (const auto& element:array->elements)
            role|=protocolArrayConstructorRole(element.get(),depth+1);
        return role;
    }
    if (const auto* cast=dynamic_cast<const CastExpr*>(expression))
        return protocolArrayConstructorRole(cast->operand.get(),depth+1);
    if (const auto* unary=dynamic_cast<const UnaryOpExpr*>(expression))
        return protocolArrayConstructorRole(unary->operand.get(),depth+1);
    if (const auto* binary=dynamic_cast<const BinaryOpExpr*>(expression))
        return protocolArrayConstructorRole(binary->left.get(),depth+1) |
            protocolArrayConstructorRole(binary->right.get(),depth+1);
    if (const auto* call=dynamic_cast<const FunctionCallExpr*>(expression)) {
        if (call->hasOver || call->setReturning || call->filter ||
            call->distinct || !call->orderBy.empty()) return 2U;
        unsigned int role=0U;
        for (const auto& argument:call->args)
            role|=protocolArrayConstructorRole(argument.get(),depth+1);
        for (const auto& argument:call->namedArgs)
            role|=protocolArrayConstructorRole(argument.value.get(),depth+1);
        return role;
    }
    if (dynamic_cast<const ColumnRefExpr*>(expression) ||
        dynamic_cast<const LiteralExpr*>(expression) ||
        dynamic_cast<const ParameterExpr*>(expression)) return 0U;
    return 2U;
}

void retainProtocolArrayConstructorModifiers(const std::string& sql,
    const Session& session,std::vector<PgColumnDescription>& columns,
    const std::vector<uint32_t>* parameterOids) {
    if (sql.empty() || columns.empty()) return;
    static const auto arrayOids=[] {
        std::set<uint32_t> result;
        for (const auto& type:CatalogManager::builtinTypeRows())
            if (type.typcategory=='A' && type.typelem) result.insert(type.oid);
        return result;
    }();
    if (std::none_of(columns.begin(),columns.end(),[&](const auto& column) {
        return arrayOids.count(column.typeOid);
    })) return;
    SQLParser parser;
    const auto parsed=parser.parseForBinding(sql);
    const auto* select=parsed.isValid()?dynamic_cast<const SelectStmt*>(parsed.stmt.get()):nullptr;
    if (!select || !select->ctes.empty() || select->setOp!=SetOp::None ||
        !select->valuesRows.empty()) return;
    std::vector<const FromItem*> sources{select->fromClause.get()};
    while (!sources.empty()) {
        const auto* source=sources.back();sources.pop_back();
        if (!source) continue;
        if (source->type==FromItem::Type::Join) {
            sources.push_back(source->right.get());
            sources.push_back(source->left.get());
            continue;
        }
        // Views, virtual catalogs and query children keep their existing
        // descriptor owners. Iteration also bounds the helper's stack use.
        if (source->type!=FromItem::Type::Table ||
            !g_engine.tableExists(session.currentDB,source->tableName)) return;
    }
    unsigned int role=0U;
    for (const auto& item:select->selectList)
        role|=protocolArrayConstructorRole(item.expr.get());
    if (!(role&1U) || (role&2U)) return;
    std::vector<QueryBindingDatum> parameters;
    if (parameterOids) {
        parameters=protocolMetadataParameters(session,*parameterOids);
    } else {
        size_t count=0;std::string error;
        if (!dbms::ps_analyzeDollarParams(sql,count,error) || count) return;
    }
    // No plan construction or row/routine invocation: the actual declaration
    // owns both typmod and expanded projection ordinals (including stars).
    const auto prepared=g_engine.prepareBoundQuery(session.currentDB,sql,parameters);
    const auto* bound=dynamic_cast<const SelectStmt*>(prepared.ast.get());
    const auto projections=prepared.projectionBindings.find(bound);
    if (prepared.output.size()!=columns.size() ||
        projections==prepared.projectionBindings.end() || projections->second.size()!=columns.size())
        throw DbError("XX000","ARRAY protocol output differs from its bound descriptor");
    for (size_t i=0;i<columns.size();++i) {
        const auto& field=prepared.output[i];
        if (protocolArrayConstructorRole(projections->second[i].expression)!=1U ||
            columns[i].tableOid!=INVALID_OID || !field.typeOid ||
            columns[i].typeOid!=field.typeOid || field.type.size()<2 ||
            field.type.compare(field.type.size()-2,2,"[]")!=0) continue;
        columns[i].typeModifier=field.typeMod;
    }
    applyBoundProtocolDescriptor(columns, prepared.output, session);
}

// A finite computed-output query host, separate from scalar-signature and
// wire-parameter inference. Source columns retain their existing origin owner.
bool conditionalResult(const Expr* value) {
    if (dynamic_cast<const CaseExpr*>(value)) return true;
    const auto* call = dynamic_cast<const FunctionCallExpr*>(value);
    return call && call->schema.empty() && SQLParser::toLower(call->funcName) == "coalesce";
}

bool describePreparedOrdinarySourceResult(const ProtocolQuerySyntax& syntax, Session& session,
    std::vector<PgColumnDescription>& columns) {
    const auto& sql = syntax.sql();
    const auto& parsed = syntax.parse();
    const auto* with=parsed.isValid()?dynamic_cast<const WithStmt*>(parsed.stmt.get()):nullptr;
    const auto* root=parsed.isValid()?dynamic_cast<const SelectStmt*>(
        with?with->statement.get():parsed.stmt.get()):nullptr;
    if(!root || root->selectList.size()!=1)return false;
    const auto routineName=[](const FunctionCallExpr* call) {
        CatalogManager::QualifiedName name;
        const auto spelling=call->schema.empty()?call->funcName:call->schema+"."+call->funcName;
        if(!CatalogManager::parseQualifiedName(spelling,name,true) ||
           (!name.schema.empty() && name.schema!="pg_catalog"))return std::string{};
        return name.name;
    };
    const auto aggregate=[&](const FunctionCallExpr* call) {
        const auto name=routineName(call);
        return name=="count" || name=="sum" || name=="avg" || name=="min" ||
            name=="max" || name=="bool_and" || name=="bool_or" || name=="every";
    };
    size_t expressionDepth=0;
    std::function<bool(const Expr*,bool)> ordinary=[&](const Expr* value,bool aggregateTarget) {
        if(!value)return true;
        if(expressionDepth>=128)return false;
        ++expressionDepth;
        struct Depth {size_t& value;~Depth(){--value;}} depth{expressionDepth};
        if(value->preparedSubquery || value->type==ExprType::Subquery)return false;
        if(const auto* call=dynamic_cast<const FunctionCallExpr*>(value)) {
            if(call->hasOver || call->setReturning || call->distinct || call->filter ||
               !call->orderBy.empty() || !call->namedArgs.empty())return false;
            if(aggregateTarget && aggregate(call) && call->args.size()!=1)return false;
            static const std::set<std::string> queryRoles={
                "count","sum","avg","min","max","bool_and","bool_or","every",
                "stddev","stddev_samp","stddev_pop","variance","var_samp","var_pop",
                "array_agg","string_agg","json_agg","jsonb_agg","json_object_agg",
                "jsonb_object_agg","bit_and","bit_or","bit_xor","xmlagg","mode",
                "rank","dense_rank","percentile_cont","percentile_disc","grouping",
                "row_number","percent_rank","cume_dist","ntile","lag","lead",
                "first_value","last_value","nth_value","unnest","generate_series",
                "pg_listening_channels","corr","covar_pop","covar_samp"};
            if(queryRoles.count(routineName(call)) && !(aggregateTarget && aggregate(call)))
                return false;
            for(const auto& argument:call->args) {
                // COUNT(*) owns a grammar star, not a wildcard projection or
                // a quoted datum. Keep its actual bound aggregate descriptor
                // when the source is derived; Describe must not read rows.
                const auto* star=dynamic_cast<const LiteralExpr*>(argument.get());
                const bool countStar=aggregateTarget && routineName(call)=="count" &&
                    call->args.size()==1 && star && star->value=="*" &&
                    star->typeName.empty() && !star->preparedSubquery;
                if(!countStar && !ordinary(argument.get(),false))return false;
            }
            return true;
        }
        if(const auto* column=dynamic_cast<const ColumnRefExpr*>(value))return !column->isWildcard;
        if(const auto* literal=dynamic_cast<const LiteralExpr*>(value)) {
            return literal->value != "*" && !literal->parenthesizedQuery();
        }
        if(const auto* cast=dynamic_cast<const CastExpr*>(value))return ordinary(cast->operand.get(),false);
        if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(value))return ordinary(unary->operand.get(),false);
        if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(value))
            return ordinary(binary->left.get(),false) && (binary->op=="::" || ordinary(binary->right.get(),false));
        // CASE, arrays, rows, quantified/SQL children and parameters retain
        // their existing preparation/demand owners at this finite boundary.
        return false;
    };
    std::function<bool(const SelectStmt*,bool,size_t)> supported=
        [&](const SelectStmt* query,bool outer,size_t depth) {
        if(!query || depth>128 || query->command!=SqlCommand::Select ||
           query->setOp!=SetOp::None || query->setOpLhs || query->setOpRhs ||
           !query->valuesRows.empty() || !query->groupBy.empty() ||
           !query->groupByElems.empty() || query->having || query->distinct ||
           !query->distinctOn.empty() || !query->windowDefs.empty() ||
           !query->locking.empty() || query->withTies || query->signedFetchCount ||
           query->selectList.empty())return false;
        for(const auto& cte:query->ctes)
            if(cte.recursive || !supported(dynamic_cast<const SelectStmt*>(cte.query.get()),false,depth+1))
                return false;
        if(query->fromClause) {
            const auto* source=query->fromClause.get();
            if(source->type==FromItem::Type::Subquery) {
                if(!supported(dynamic_cast<const SelectStmt*>(source->subquery.get()),false,depth+1))return false;
            } else if(source->type!=FromItem::Type::Table)return false;
        }
        for(const auto& target:query->selectList)
            if(!target.expr || !ordinary(target.expr.get(),outer))return false;
        if(!ordinary(query->whereClause.get(),false))return false;
        for(const auto& key:query->orderBy)
            if(!key.usingOp.empty() || !ordinary(key.expr.get(),false))return false;
        return true;
    };
    if(!supported(root,true,0))return false;
    std::function<bool(const Expr*)> computed=[&](const Expr* value) {
        if(dynamic_cast<const FunctionCallExpr*>(value))return true;
        if(const auto* literal=dynamic_cast<const LiteralExpr*>(value))return literal->value!="*";
        if(const auto* cast=dynamic_cast<const CastExpr*>(value))return computed(cast->operand.get());
        if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(value))return computed(unary->operand.get());
        if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(value);binary && binary->op=="::")
            return computed(binary->left.get());
        return false;
    };
    const auto* target=root->selectList.front().expr.get();
    const auto* targetCall=dynamic_cast<const FunctionCallExpr*>(target);
    if(with) {
        for(const auto& cte:with->ctes)
            if(cte.recursive || !supported(dynamic_cast<const SelectStmt*>(cte.query.get()),false,1))
                return false;
    }
    const bool host=with || !root->ctes.empty() || (root->fromClause &&
        root->fromClause->type==FromItem::Type::Subquery);
    if(!host && !(root->fromClause && targetCall && aggregate(targetCall)))return false;
    bool computedOutput=computed(target);
    if(!computedOutput && root->fromClause && dynamic_cast<const ColumnRefExpr*>(target)) {
        const auto* source=root->fromClause.get();
        const SelectStmt* child=nullptr;
        if(source->type==FromItem::Type::Subquery)
            child=dynamic_cast<const SelectStmt*>(source->subquery.get());
        else if(source->type==FromItem::Type::Table) {
            CatalogManager::QualifiedName relation;
            if(CatalogManager::parseQualifiedName(source->tableName,relation,true) && relation.schema.empty()) {
                for(const auto& cte:with?with->ctes:root->ctes) {
                    CatalogManager::QualifiedName name;
                    if(CatalogManager::parseQualifiedName(cte.name,name,true) && name.name==relation.name)
                        child=dynamic_cast<const SelectStmt*>(cte.query.get());
                }
            }
        }
        // Binding resolves implicit function labels, explicit aliases and
        // quoted names. An absent AS clause does not mean an unnamed result.
        computedOutput=child && child->selectList.size()==1 && computed(child->selectList.front().expr.get());
    }
    if(!computedOutput)return false;
    auto* previous=currentSession();setCurrentSession(&session);
    struct Restore {Session* previous;~Restore(){setCurrentSession(previous);}} restore{previous};
    // Pure whole binding only: no plan construction, constant planning,
    // producer opening, row demand or scalar/stored routine invocation.
    const auto prepared=g_engine.prepareBoundQuery(session.currentDB,sql,{},true);
    if(prepared.output.size()!=1)throw DbError("XX000","computed query output width differs from its descriptor");
    const auto& field=prepared.output.front();
    if (conditionalResult(target) && field.typeMetadata && field.typeMetadata->kind == DatumKind::Scalar &&
        field.typeOid && field.typeMetadata->actualOid == field.typeOid) {
        QueryResult shape;
        shape.columns.push_back(field.name);
        shape.columnTypes.push_back(field.type);
        columns = describeProtocolColumns(shape, sql, session, &prepared.output);
        return true;
    }
    const auto oid=mapBuiltinTypeNameToOid(field.type);
    // User/domain identities and their codecs retain their existing owners.
    // A same-spelled user type must never be relabeled as a physical builtin.
    if(!oid || (field.typeOid && field.typeOid!=oid))return false;
    QueryResult shape;shape.columns.push_back(field.name);shape.columnTypes.push_back(field.type);
    columns=describeProtocolColumns(shape,std::string{},session);
    if(columns.size()!=1)throw DbError("XX000","computed protocol output width differs from its descriptor");
    columns.front().typeOid=oid;
    columns.front().typeModifier=field.typeMod;
    Column declared;declared.dataType=field.type;declared.isVariableLength=true;
    columns.front().typeSize=protocolTypeSize(oid,declared);
    applyBoundProtocolDescriptor(columns, prepared.output, session);
    return true;
}

template<class Recipient>
void visitPreparedProjectionOrigins(size_t width, const PreparedQuery& query,
    const Session& session, Recipient receive) {
    using Origin = std::pair<uint32_t,uint16_t>;
    using Site = std::tuple<const PreparedQuery*,const Stmt*,size_t>;
    const Origin none{0,0};
    std::optional<CatalogManager::MetadataSnapshot> catalog;
    struct RelationOrigin {
        Oid oid = INVALID_OID;
        std::vector<const PgAttributeRow*> attributes;
    };
    // A single response can project the same relation hundreds of times,
    // through aliases, stars or subqueries. Index its live columns once in
    // this catalog snapshot; never retain addresses across two descriptions.
    std::map<std::pair<std::string_view, std::string_view>, RelationOrigin> relations;
    const auto relation = [&](const PreparedQuery::SourceRange& source,size_t ordinal) -> Origin {
        if (source.relationSchema.empty() || source.relationName.empty()) return none;
        const auto [entry, inserted] = relations.try_emplace(
            std::pair<std::string_view, std::string_view>{source.relationSchema, source.relationName});
        auto& [relationOid, attributes] = entry->second;
        if (inserted) {
            if (!catalog) catalog = g_engine.catalogService().metadataSnapshot(session.currentDB, false);
            Oid namespaceOid = INVALID_OID;
            for (const auto& space : catalog->namespaces)
                if (space.nspname == source.relationSchema) { namespaceOid = space.oid; break; }
            if (!namespaceOid) return none;
            for (const auto& table : catalog->relations)
                if (table.relnamespace == namespaceOid && table.relname == source.relationName) {
                    relationOid = table.oid; break;
                }
            if (relationOid) {
                for (const auto& attribute : catalog->attributes)
                    if (attribute.attrelid == relationOid && attribute.attnum > 0 && !attribute.attisdropped)
                        attributes.push_back(&attribute);
                std::sort(attributes.begin(), attributes.end(),
                    [](const auto* left, const auto* right) { return left->attnum < right->attnum; });
            }
        }
        if (!relationOid) return none;
        // Column aliases rename source.columns, but never change its actual
        // physical ordinal. Dropped attributes retain their real attnum gap.
        if(source.relationSchema=="pg_catalog" && ordinal<source.columns.size() &&
           (source.relationName=="pg_class" || source.relationName=="pg_attribute" ||
            source.relationName=="pg_type" || source.relationName=="pg_am" || source.relationName=="pg_constraint" ||
            source.columns[ordinal].physicalRelationOid==relationOid) &&
           source.columns[ordinal].physicalAttributeNumber>0) {
            const auto number=source.columns[ordinal].physicalAttributeNumber;
            for(const auto* attribute:attributes)if(attribute->attnum==number &&
                attribute->atttypid==source.columns[ordinal].typeOid)return {relationOid,uint16_t(number)};
            return none;
        }
        if (attributes.size() != source.columns.size() || ordinal >= attributes.size()) return none;
        return {relationOid,static_cast<uint16_t>(attributes[ordinal]->attnum)};
    };
    std::set<Site> path;
    std::function<Origin(const PreparedQuery&,const Stmt*,size_t)> output;
    std::function<Origin(const PreparedQuery&,const QueryColumnBinding&)> column;
    column = [&](const PreparedQuery& owner,const QueryColumnBinding& binding) -> Origin {
        if (binding.mergedUsing) {
            const auto found = owner.arrayUsingKeys.find({binding.sourceOrdinal,binding.columnOrdinal});
            if (found == owner.arrayUsingKeys.end() || !found->second.origin ||
                found->second.origin->sourceOrdinal >= binding.sourceOrdinal) return none;
            return column(owner,*found->second.origin);
        }
        // The binder normally registers ranges in ordinal order. Keep the
        // identity check for prepared consumers that reorder a range list.
        const auto first = owner.sourceRanges.begin();
        const auto last = owner.sourceRanges.end();
        const auto range = binding.sourceOrdinal < owner.sourceRanges.size() &&
                           first[binding.sourceOrdinal].ordinal == binding.sourceOrdinal
            ? first + binding.sourceOrdinal
            : std::find_if(first, last, [&](const auto& source) { return source.ordinal == binding.sourceOrdinal; });
        if (range == owner.sourceRanges.end() || range->mergedUsing ||
            binding.columnOrdinal >= range->columns.size()) return none;
        if (range->cteStatement)
            return output(owner,range->cteStatement,binding.columnOrdinal);
        if (range->source && range->source->type == FromItem::Type::Subquery)
            return output(owner,range->source->subquery.get(),binding.columnOrdinal);
        if (range->source && range->source->type != FromItem::Type::Table) return none;
        // A view has its own static relation origin in PostgreSQL. Its
        // independently prepared base query must not replace that identity.
        return relation(*range,binding.columnOrdinal);
    };
    output = [&](const PreparedQuery& owner,const Stmt* statement,size_t ordinal) -> Origin {
        if (!statement) return none;
        const Site site{&owner,statement,ordinal};
        if (!path.insert(site).second) return none; // recursive CTE origin
        struct Pop {
            std::set<Site>& path;
            Site site;
            ~Pop() { path.erase(site); }
        } pop{path,site};
        if (const auto* envelope = dynamic_cast<const WithStmt*>(statement))
            return output(owner,envelope->statement.get(),ordinal);
        const auto* select = dynamic_cast<const SelectStmt*>(statement);
        if (!select || select->setOp != SetOp::None || select->setOpLhs || select->setOpRhs) return none;
        const auto projections = owner.projectionBindings.find(select);
        if (projections == owner.projectionBindings.end() || ordinal >= projections->second.size()) return none;
        const auto& projection = projections->second[ordinal];
        // Only a genuine bound Var (including an expanded star) has origin;
        // window results, other computations and SQL-child values have none.
        return projection.column ? column(owner,*projection.column) : none;
    };
    for (size_t i = 0; i < width; ++i) {
        const auto origin = output(query,query.ast.get(),i);
        receive(i, origin.first, origin.second);
    }
}

void retainPreparedProjectionOrigins(std::vector<PgColumnDescription>& columns,
    const PreparedQuery& query, Session& session) {
    visitPreparedProjectionOrigins(columns.size(),query,session,[&](size_t i, uint32_t relation, uint16_t attribute) {
        columns[i].tableOid=relation;
        columns[i].attributeNumber=attribute;
    });
}

bool describePreparedWindowHostResult(const ProtocolQuerySyntax& syntax, Session& session,
    std::vector<PgColumnDescription>& columns, const std::vector<uint32_t>& parameterOids) {
    const auto& sql = syntax.sql();
    const auto& parsed = syntax.parse();
    const auto selectBody = [](const Stmt* statement) {
        if (const auto* envelope = dynamic_cast<const WithStmt*>(statement))
            statement = envelope->statement.get();
        return dynamic_cast<const SelectStmt*>(statement);
    };
    const auto* select = parsed.isValid() ? selectBody(parsed.stmt.get()) : nullptr;
    if (!select || !QueryPlanner::supportsPreparedSourceSelectPlan(*select)) return false;
    std::function<bool(const Expr*)> window = [&](const Expr* value) {
        if (!value || value->preparedSubquery) return false;
        if (const auto* call = dynamic_cast<const FunctionCallExpr*>(value)) {
            if (call->hasOver) return true;
            for (const auto& argument : call->args) if (window(argument.get())) return true;
            for (const auto& argument : call->namedArgs) if (window(argument.value.get())) return true;
            for (const auto& key : call->aggregateOrderKeys) if (window(key.expr.get())) return true;
            return window(call->filter.get());
        }
        if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(value)) return window(unary->operand.get());
        if (const auto* cast = dynamic_cast<const CastExpr*>(value)) return window(cast->operand.get());
        if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(value))
            return window(binary->left.get()) ||
                (binary->op != "::" && binary->op != "COLLATE" && window(binary->right.get()));
        if (const auto* quantified = dynamic_cast<const QuantifiedComparisonExpr*>(value))
            return window(quantified->left.get()) || window(quantified->right.get());
        if (const auto* conditional = dynamic_cast<const CaseExpr*>(value)) {
            if (window(conditional->switchExpr.get()) || window(conditional->elseExpr.get())) return true;
            for (const auto& arm : conditional->whenClauses)
                if (window(arm.first.get()) || window(arm.second.get())) return true;
        } else if (const auto* array = dynamic_cast<const ArrayExpr*>(value)) {
            for (const auto& field : array->elements) if (window(field.get())) return true;
        } else if (const auto* record = dynamic_cast<const RowExpr*>(value))
            for (const auto& field : record->elements) if (window(field.get())) return true;
        return false;
    };
    bool current = !select->windowDefs.empty();
    for (const auto& target : select->selectList) current = current || window(target.expr.get());
    for (const auto& key : select->orderBy) current = current || window(key.expr.get());
    if (!current) return false;
    ProtocolSessionScope scope(session);
    // Only the ordinary query's genuine static declaration is acquired.
    // No plan/constant planning, source opening, scalar call or row demand.
    const auto prepared = g_engine.prepareBoundQuery(session.currentDB, sql,
        protocolMetadataParameters(session, parameterOids));
    const auto* bound = selectBody(prepared.ast.get());
    if (!bound || !QueryPlanner::supportsPreparedSourceSelectPlan(*bound)) return false;
    QueryResult shape;
    for (const auto& field : prepared.output) {
        shape.columns.push_back(field.name);
        shape.columnTypes.push_back(field.type);
    }
    columns = describeProtocolColumns(shape, sql, session, &prepared.output);
    retainPreparedProjectionOrigins(columns, prepared, session);
    return !columns.empty();
}

bool describePreparedGroupedResult(const ProtocolQuerySyntax& querySyntax, Session& session,
    std::vector<PgColumnDescription>& columns, const std::vector<uint32_t>& parameterOids = {},
    std::vector<uint32_t>* inferredOids = nullptr) {
    const auto& sql = querySyntax.sql();
    const auto& parsed = querySyntax.parse();
    const auto* select = parsed.isValid() ? dynamic_cast<const SelectStmt*>(parsed.stmt.get()) : nullptr;
    if (!select) return false;
    const bool projectsGrouping = std::any_of(select->selectList.begin(), select->selectList.end(),
        [](const auto& item) {
            const auto* call = dynamic_cast<const FunctionCallExpr*>(item.expr.get());
            return call && call->schema.empty() && SQLParser::toLower(call->funcName) == "grouping";
        });
    if (!select->having && !projectsGrouping) return false;
    const auto prepared = g_engine.prepareBoundQuery(session.currentDB, sql,
        protocolMetadataParameters(session, parameterOids));
    if (select->having && inferredOids &&
        std::find(inferredOids->begin(), inferredOids->end(), 0) != inferredOids->end()) {
        std::vector<std::string> types(inferredOids->size());
        ps_inferBoundParameterTypes(prepared, types);
        for (size_t i = 0; i < types.size(); ++i)
            if (!(*inferredOids)[i] && types[i] == "boolean") (*inferredOids)[i] = 16;
    }
    QueryResult shape;
    for (const auto& field : prepared.output) {
        shape.columns.push_back(field.name);
        shape.columnTypes.push_back(field.type);
    }
    columns = describeProtocolColumns(shape, sql, session, &prepared.output);
    return !columns.empty();
}

bool describePreparedRecursiveCteResult(const ProtocolQuerySyntax& querySyntax,Session& session,
    std::vector<PgColumnDescription>& columns,const std::vector<uint32_t>& parameterOids = {}) {
    const auto& sql = querySyntax.sql();
    const auto& parsed = querySyntax.parse();
    if(!parsed.isValid())return false;
    const auto* select=dynamic_cast<const SelectStmt*>(parsed.stmt.get());
    const auto* with=dynamic_cast<const WithStmt*>(parsed.stmt.get());
    const auto* definitions=select?&select->ctes:with?&with->ctes:nullptr;
    if(!definitions || !std::any_of(definitions->begin(),definitions->end(),
        [](const auto& cte){return cte.recursive;}))return false;
    const auto prepared=g_engine.prepareBoundQuery(session.currentDB,sql,
        protocolMetadataParameters(session,parameterOids));
    QueryResult shape;
    for(const auto& field:prepared.output){shape.columns.push_back(field.name);shape.columnTypes.push_back(field.type);}
    columns=describeProtocolColumns(shape,std::string{},session);
    std::optional<CatalogManager::MetadataSnapshot> catalog;
    for(size_t i=0;i<columns.size();++i) {
        columns[i].typeModifier=prepared.output[i].typeMod;
        if(prepared.output[i].typeOid)columns[i].typeOid=prepared.output[i].typeOid;
        if(prepared.output[i].typeOid && !mapBuiltinTypeNameToOid(prepared.output[i].type)) {
            if(!catalog)catalog=g_engine.catalogService().metadataSnapshot(session.currentDB);
            std::set<Oid> ancestry;
            for(;;) {
                const auto found=std::find_if(catalog->types.begin(),catalog->types.end(),
                    [&](const auto& type){return type.oid==columns[i].typeOid;});
                if(found==catalog->types.end())throw DbError("42704","prepared output type does not exist");
                columns[i].typeSize=found->typlen;
                if(found->typtype!='d')break;
                if(ancestry.size()>=64 || !ancestry.insert(found->oid).second || !found->typbasetype)
                    throw DbError("XX001","invalid domain catalog ancestry");
                // Internal common-type analysis retains an identical domain;
                // PostgreSQL's wire descriptor instead exposes its base type.
                if(columns[i].typeModifier<0 && found->typtypmod>=0)
                    columns[i].typeModifier=found->typtypmod;
                columns[i].typeOid=found->typbasetype;
            }
        }
    }
    applyBoundProtocolDescriptor(columns, prepared.output, session);
    return !columns.empty();
}

bool describePreparedConflictPredicateResult(const ProtocolQuerySyntax& querySyntax, Session& session,
    std::vector<PgColumnDescription>& columns, const std::vector<uint32_t>& parameterOids = {}) {
    const auto& sql = querySyntax.sql();
    const auto& parsed = querySyntax.parse();
    const auto* insert = parsed.isValid() ? dynamic_cast<const InsertStmt*>(parsed.stmt.get()) : nullptr;
    if (!insert || !insert->conflictWhere) return false;
    const auto prepared = g_engine.prepareBoundQuery(session.currentDB, sql,
        protocolMetadataParameters(session, parameterOids));
    QueryResult shape;
    for (const auto& field : prepared.output) {
        shape.columns.push_back(field.name);
        shape.columnTypes.push_back(field.type);
    }
    columns = describeProtocolColumns(shape, sql, session, &prepared.output);
    return !columns.empty();
}

bool describePreparedExplainResult(const ProtocolQuerySyntax& syntax, Session& session,
        std::vector<PgColumnDescription>& columns,
        const std::vector<uint32_t>& parameterOids = {}) {
    const auto& sql = syntax.sql();
    if(SQLParser::classify(sql)!=SqlCommand::Explain)return false;
    const auto& probe = syntax.parse();
    if(!probe.isValid())throw DbError("42601",probe.error.empty()?"invalid EXPLAIN statement":probe.error);
    const auto* explain=dynamic_cast<const ExplainStmt*>(probe.stmt.get());
    // The retained plan publisher owns TEXT/JSON. XML/YAML renderers remain
    // separate unsupported consumers, not text relabeled as those formats.
    if(!explain || explain->xml || explain->yaml)return false;
    if (dynamic_cast<const ExecuteStmt*>(explain->query.get())) {
        // The plan has a fixed output schema. The EXECUTE owner resolves
        // its prepared statement and arguments when the command runs.
        QueryResult shape;
        shape.columns = {"QUERY PLAN"};
        shape.columnTypes = {explain->json ? "json" : "text"};
        columns = describeProtocolColumns(shape, std::string{}, session);
        return true;
    }
    // Genuine typed parameter sites, not substituted NULL SQL or a rendered
    // statement. Binding describes the whole tree but never plans constants,
    // invokes a routine, or constructs/opens its row providers.
    const auto parameters=protocolMetadataParameters(session,parameterOids);
    auto* previous=currentSession();setCurrentSession(&session);
    struct Restore {Session* previous;~Restore(){setCurrentSession(previous);}} restore{previous};
    const auto prepared=g_engine.prepareBoundQuery(session.currentDB,sql,parameters);
    QueryResult shape;
    for(const auto& field:prepared.output){shape.columns.push_back(field.name);shape.columnTypes.push_back(field.type);}
    columns=describeProtocolColumns(shape,std::string{},session);
    applyBoundProtocolDescriptor(columns, prepared.output, session);
    return !columns.empty();
}

// A known stored name with a missing signature cannot be published as a
// TEXT-shaped prepared statement. Admit only metadata-detected source-free
// cases and let the ordinary whole-query binder own the actual diagnostic.
// Only ordinary scalar SELECTs belong to this new admission boundary. The
// existing aggregate/group/window/set/query-child owners must not acquire
// the whole-query binder's additional shape requirements merely because an
// unrelated call is qualified or names a stored routine. Discover roles and
// name existence without executing a routine or guessing argument validity.
bool hasProtocolScalarSignatureCall(const Stmt* statement,const std::string& database,
                                   const std::string* sourceSql=nullptr,
                                   bool needsTableDescriptor=false) {
    const auto* select=dynamic_cast<const SelectStmt*>(statement);
    if(!select || select->command!=SqlCommand::Select || !select->ctes.empty() ||
       select->setOp!=SetOp::None || select->setOpLhs || select->setOpRhs ||
       !select->valuesRows.empty() || !select->groupBy.empty() ||
       !select->groupByElems.empty() || select->having || select->distinct ||
       !select->distinctOn.empty() || !select->windowDefs.empty() ||
       !select->locking.empty() || select->withTies)return false;
    bool candidate=false,tableDescriptor=false;
    bool boundProjectionSeen = false;
    std::shared_ptr<CatalogManager> routineTypes;
    DatumMetadataContextPtr recordTypes;
    const auto markRecordCast = [&](const std::string& spelling) {
        if (!sourceSql || database.empty()) return;
        CatalogManager::QualifiedName name;
        if (!CatalogManager::parseQualifiedName(spelling, name, true) || name.schema == "pg_catalog" ||
            (name.schema.empty() && spelling.find('"') == std::string::npos && mapBuiltinTypeNameToOid(name.name)))
            return;
        if (!recordTypes) recordTypes = g_engine.prepareDatumMetadataContext(database);
        const auto type = recordTypes->declaration(spelling, 0);
        if (type && type->kind == DatumKind::Record && type->actualOid == type->codecOid && type->actualOid != 2249)
            boundProjectionSeen = candidate = tableDescriptor = true;
    };
    const auto storedDescriptor = [&](const std::string& schema, const std::string& name) {
        const auto overloads = g_engine.getUDFOverloads(database, name, schema);
        if (needsTableDescriptor && !select->fromClause) for (const auto& routine : overloads) {
            if (!routine.returnTypeOid || routine.returnType.empty() || routine.returnType.front() != '"') continue;
            if (!routineTypes) routineTypes = g_engine.catalogService().acquire(database);
            const auto type = routineTypes->getType(routine.returnTypeOid);
            if (type && type->typtype == 'c') {
                // Preserve the same declaration in simple and extended
                // output. Whole binding, not this name probe, picks overload.
                boundProjectionSeen = true;
                break;
            }
        }
        return !overloads.empty();
    };
    std::function<bool(const Expr*)> ordinary=[&](const Expr* expression) {
        if(!expression)return true;
        if(expression->preparedSubquery || expression->type==ExprType::Subquery)return false;
        if(const auto* call=dynamic_cast<const FunctionCallExpr*>(expression)) {
            CatalogManager::QualifiedName name;
            const auto spelling=call->schema.empty()?call->funcName:call->schema+"."+call->funcName;
            const bool parsedName=CatalogManager::parseQualifiedName(spelling,name,true);
            const bool settingCall = parsedName && isSessionSettingFunction(SQLParser::toLower(name.name));
            const bool textCall = parsedName && name.name == "text";
            const bool typedArrayCall = parsedName &&
                (SQLParser::toLower(name.name) == "array_fill" || SQLParser::toLower(name.name) == "array_sort");
            const auto folded = SQLParser::toLower(name.name);
            const bool plannedMathCall = parsedName &&
                (isLogarithmScalarName(folded) || isDegreeTrigScalarName(folded) ||
                 folded=="date_bin" || folded=="date_trunc");
            const bool trimCall=parsedName && isTrimScalarName(folded);
            const bool scaleCall=parsedName && (folded=="starts_with" || folded=="ascii" || folded=="chr" || isNumericScaleScalarName(folded) || folded=="gcd" || folded=="lcm" || folded=="factorial");
            // These finite declared calls need whole-query transformation: FILTER's
            // names and boolean type precede the non-aggregate diagnostic.
            // Do not send it through the legacy name-only signature probe.
            if((call->hasOver || call->setReturning || call->distinct || call->filter ||
                !call->orderBy.empty()) && !trimCall && !scaleCall && !settingCall && !typedArrayCall && !textCall && !plannedMathCall)return false;
            if(parsedName && (name.schema.empty() || name.schema=="pg_catalog")) {
                // These are the established frontend aggregate/window/SRF
                // roles, not a second overload or function-validity resolver.
                static const std::set<std::string> queryRoles={
                    "count","sum","avg","min","max","bool_and","bool_or","every",
                    "stddev","stddev_samp","stddev_pop","variance","var_samp","var_pop",
                    "array_agg","string_agg","json_agg","jsonb_agg","bit_and","bit_or",
                    "xmlagg","rank","dense_rank","percentile_cont","grouping",
                    "row_number","percent_rank","cume_dist","ntile","lag","lead",
                    "first_value","last_value","nth_value","unnest","generate_series",
                    "pg_listening_channels"};
                if(queryRoles.count(name.name))return false;
            }
            if(call->sqlValue==FunctionCallExpr::SqlValue::None) {
                // Route only this finite family through real declaration
                // binding, including unknown parameters and invalid quoted
                // case. Folding here admits analysis; it never picks a callee.
                if (call->schema.empty() && name.name == "coalesce") boundProjectionSeen = true;
                if (call->schema.empty() && (name.name == "coalesce" || name.name == "pg_typeof"))
                    candidate = tableDescriptor = true;
                if (settingCall || typedArrayCall) candidate = true;
                if (typedArrayCall) tableDescriptor = true;
                if (textCall || trimCall) boundProjectionSeen = candidate = tableDescriptor = true;
                if(scaleCall || plannedMathCall || (parsedName && folded=="strpos"))candidate=true;
                // Parse/Describe may bind a genuine quoted SQL callee even
                // when no stored name exists. Do not apply this new entry to
                // the source-free wire-parameter inference caller: it has no
                // sourceSql and retains its existing signature owners.
                if(sourceSql && select->fromClause && call->schema.empty() &&
                   parsedName && name.schema.empty() &&
                   call->sourceBegin!=std::string::npos &&
                   call->sourceBegin<call->sourceEnd && call->sourceEnd<=sourceSql->size()) {
                    const auto origin=SQLParser::tokenize(sourceSql->substr(
                        call->sourceBegin,call->sourceEnd-call->sourceBegin));
                    if(origin.size()>=2 && origin[0].size()>=2 &&
                       origin[0].front()=='"' && origin[0].back()=='"' && origin[1]=="(") {
                        candidate=true;
                        tableDescriptor=true;
                    }
                }
                if (!call->schema.empty()) {
                    candidate = true;
                    if (needsTableDescriptor && parsedName && name.schema != "pg_catalog" &&
                        storedDescriptor(name.schema, name.name))
                        tableDescriptor = true;
                } else if(parsedName && name.schema.empty() && !database.empty()) {
                    // A known stored name requires real argument binding even
                    // when its arity/types are wrong. An unbound column probe
                    // cannot decide that signature or suppress Parse errors.
                    for(const auto& schema:functionNamespaceSearchPath(g_engine,database))
                        if(schema!="pg_catalog" && storedDescriptor(schema,name.name)) {
                            candidate=true;
                            tableDescriptor=true;
                            break;
                        }
                }
            }
            for(const auto& argument:call->args)if(!ordinary(argument.get()))return false;
            for(const auto& argument:call->namedArgs)if(!ordinary(argument.value.get()))return false;
            return true;
        }
        if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(expression)) {
            if(binary->op==".") {
                boundProjectionSeen = candidate = tableDescriptor = true;
                return ordinary(binary->left.get());
            }
            if (binary->op == "::")
                if (const auto* spelling = dynamic_cast<const LiteralExpr*>(binary->right.get()))
                    markRecordCast(spelling->value);
            return ordinary(binary->left.get()) && (binary->op=="::" || ordinary(binary->right.get()));
        }
        if(const auto* quantified=dynamic_cast<const QuantifiedComparisonExpr*>(expression))
            return ordinary(quantified->left.get()) && ordinary(quantified->right.get());
        if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(expression))return ordinary(unary->operand.get());
        if(const auto* cast=dynamic_cast<const CastExpr*>(expression)) {
            markRecordCast(cast->typeName);
            return ordinary(cast->operand.get());
        }
        if(const auto* conditional=dynamic_cast<const CaseExpr*>(expression)) {
            boundProjectionSeen = true;
            candidate = tableDescriptor = true;
            if(!ordinary(conditional->switchExpr.get()) || !ordinary(conditional->elseExpr.get()))return false;
            for(const auto& arm:conditional->whenClauses)
                if(!ordinary(arm.first.get()) || !ordinary(arm.second.get()))return false;
        }
        if(const auto* array=dynamic_cast<const ArrayExpr*>(expression))
            for(const auto& element:array->elements)if(!ordinary(element.get()))return false;
        if(const auto* row=dynamic_cast<const RowExpr*>(expression))
            for(const auto& element:row->elements)if(!ordinary(element.get()))return false;
        if(const auto* literal=dynamic_cast<const LiteralExpr*>(expression)) {
            // Initial parser SQL children are retained literal envelopes;
            // they are not preparedSubquery ASTs until the query host binds.
            // Leave that owner intact, and never inspect arbitrary string data.
            if (literal->parenthesizedQuery()) return false;
        }
        return true;
    };
    if(!ordinary(select->whereClause.get()))return false;
    boundProjectionSeen = false;
    for(const auto& target:select->selectList)if(!ordinary(target.expr.get()))return false;
    const bool boundProjection = boundProjectionSeen;
    if (select->fromClause && select->fromClause->type != FromItem::Type::Table && !boundProjection)
        return false;
    if (!select->fromClause && needsTableDescriptor && !boundProjection) return false;
    for(const auto& key:select->orderBy)if(!ordinary(key.expr.get()))return false;
    return needsTableDescriptor?tableDescriptor:candidate;
}

bool analyzePreparedOrderedAggregateOrExtremum(const ProtocolQuerySyntax& querySyntax, Session& session,
                                   const std::vector<uint32_t>& parameterOids,
                                   std::vector<PgColumnDescription>* columns = nullptr) {
    const auto& sql = querySyntax.sql();
    const auto& parsed = querySyntax.parse();
    const auto* select=parsed.isValid()?dynamic_cast<const SelectStmt*>(parsed.stmt.get()):nullptr;
    if (!select) return false;
    const bool global = select->groupBy.empty() && select->groupByElems.empty();
    std::function<bool(const Expr*)> ordered=[&](const Expr* value) {
        if(!value)return false;
        if(const auto* call=dynamic_cast<const FunctionCallExpr*>(value)) {
            if (bitwise::aggregateOperator(aggregate_type_detail::builtinName(call))) return true;
            if (!call->aggregateOrderKeys.empty() && (global || !columns)) return true;
            if (global) {
                const auto name = aggregate_type_detail::builtinName(call);
                if (name == "min" || name == "max" || bitwise::aggregateOperator(name)) return true;
            }
            for(const auto& argument:call->args)if(ordered(argument.get()))return true;
            for(const auto& argument:call->namedArgs)if(ordered(argument.value.get()))return true;
            if(ordered(call->filter.get()))return true;
            for(const auto& key:call->over.partitionBy)if(ordered(key.get()))return true;
            for(const auto& key:call->over.orderBy)if(ordered(key.first.get()))return true;
            return ordered(call->over.frameStart.get()) || ordered(call->over.frameEnd.get());
        }
        if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(value))
            return ordered(binary->left.get()) || ((binary->op!="::" && binary->op!="COLLATE") && ordered(binary->right.get()));
        if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(value))return ordered(unary->operand.get());
        if(const auto* cast=dynamic_cast<const CastExpr*>(value))return ordered(cast->operand.get());
        if(const auto* quantified=dynamic_cast<const QuantifiedComparisonExpr*>(value))
            return ordered(quantified->left.get()) || ordered(quantified->right.get());
        if(const auto* conditional=dynamic_cast<const CaseExpr*>(value)) {
            if(ordered(conditional->switchExpr.get()) || ordered(conditional->elseExpr.get()))return true;
            for(const auto& arm:conditional->whenClauses)
                if(ordered(arm.first.get()) || ordered(arm.second.get()))return true;
        }
        if(const auto* array=dynamic_cast<const ArrayExpr*>(value))
            for(const auto& item:array->elements)if(ordered(item.get()))return true;
        if(const auto* row=dynamic_cast<const RowExpr*>(value))
            for(const auto& item:row->elements)if(ordered(item.get()))return true;
        return false;
    };
    bool required=ordered(select->whereClause.get()) || ordered(select->having.get());
    for(const auto& item:select->selectList)required=required || ordered(item.expr.get());
    for(const auto& key:select->orderBy)required=required || ordered(key.expr.get());
    if(!required)return false;
    auto* previous=currentSession();setCurrentSession(&session);
    struct Restore {Session* previous;~Restore(){setCurrentSession(previous);}} restore{previous};
    // Actual structured keys own Parse analysis even for an unsupported
    // window role. Never publish a statement/ParseComplete before this error.
    const auto prepared = g_engine.prepareBoundQuery(session.currentDB, sql,
        protocolMetadataParameters(session, parameterOids));
    if (columns) {
        QueryResult shape;
        for (const auto& field : prepared.output) {
            shape.columns.push_back(field.name);
            shape.columnTypes.push_back(field.type);
        }
        *columns = describeProtocolColumns(shape, sql, session, &prepared.output);
        retainPreparedProjectionOrigins(*columns, prepared, session);
    }
    return true;
}

bool protocolHasReturningTransition(const Stmt* parsed);
void validatePreparedReturningNamespace(const std::string& sql,Session& session,const Stmt* parsed) {
    if(!protocolHasReturningTransition(parsed))return;
    auto* previous=currentSession();setCurrentSession(&session);
    struct Restore {Session* previous;~Restore(){setCurrentSession(previous);}} restore{previous};
    // This API examines actual names/stars only. Unsupported scopes fall
    // through in full; errors are pure ordinary namespace analysis before
    // ParseComplete, with no Bind/portal/constant-planning policy changes.
    (void)g_engine.validateReturningNamespace(session.currentDB,sql);
}

// Validate direct typed input at Parse, before the statement is published.
// Restrict this to a raw string leaf. A cast from a typed expression, a
// parameter or a subquery has its own execution and error ordering.
static void validateDirectZonedClockInput(const Expr* expr, Session& session) {
    if (!expr || expr->preparedSubquery) return;
    const LiteralExpr* leaf = nullptr;
    if (const auto* cast = dynamic_cast<const CastExpr*>(expr); cast && !cast->implicit)
        leaf = dynamic_cast<const LiteralExpr*>(cast->operand.get());
    else if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(expr); binary && binary->op == "::")
        leaf = dynamic_cast<const LiteralExpr*>(binary->left.get());
    else if (const auto* literal = dynamic_cast<const LiteralExpr*>(expr); literal && !literal->typeName.empty())
        leaf = literal;
    if (!leaf || leaf->preparedSubquery || leaf->parenthesizedQuery() ||
        (leaf != expr && !leaf->typeName.empty()) || leaf->value.size() < 2 ||
        leaf->value.front() != '\'' || leaf->value.back() != '\'') return;
    uint32_t oid = 0;
    protocolDeclaredTemporalPrecision(expr, session, nullptr, false, &oid);
    if (oid != 1266) return;
    LiteralExpr raw;
    raw.value = leaf->value;
    const auto value = ExprEvaluator().eval(&raw, RowContext{});
    const char* state = nullptr;
    if (!temporal_storage_detail::parseZonedClockInput(value.value, &session, &state))
        throw DbError(state, "invalid time with time zone: '" + value.value + "'");
}

void validatePreparedStoredSignatures(const ProtocolQuerySyntax& querySyntax,Session& session,
                                     const std::vector<uint32_t>& parameterOids) {
    const auto& sql = querySyntax.sql();
    const auto& parsed = querySyntax.parse();
    validatePreparedReturningNamespace(sql,session,parsed.isValid()?parsed.stmt.get():nullptr);
    const auto* select=parsed.isValid()?dynamic_cast<const SelectStmt*>(parsed.stmt.get()):nullptr;
    if(!select)return;
    auto* previous=currentSession();setCurrentSession(&session);
    struct Restore {Session* previous;~Restore(){setCurrentSession(previous);}} restore{previous};
    if (!select->fromClause && select->ctes.empty() && select->setOp == SetOp::None) {
        for (const auto& item : select->selectList)
            validateDirectZonedClockInput(item.expr.get(), session);
        for (const auto& row : select->valuesRows)
            for (const auto& value : row) validateDirectZonedClockInput(value.get(), session);
    }
    // Multi-row literal VALUES needs a single type for each column.
    // Reject incompatible declarations and invalid UNKNOWN input before
    // publishing a statement. Keep expressions and parameters with their
    // existing owners and never evaluate a user expression during Parse.
    const bool literalRows = select->command == SqlCommand::Values &&
        select->valuesRows.size() > 1 && select->ctes.empty() && !select->fromClause &&
        select->setOp == SetOp::None && select->orderBy.empty() && !select->hasRowCountClause &&
        std::all_of(select->valuesRows.begin(), select->valuesRows.end(), [](const auto& row) {
            return std::all_of(row.begin(), row.end(), [](const auto& value) {
                const auto* literal = dynamic_cast<const LiteralExpr*>(value.get());
                return literal && !literal->preparedSubquery && !literal->parenthesizedQuery();
            });
        });
    // A qualified interval type takes a field mask. Resolve the actual
    // declaration in the binder before returning ParseComplete, even when
    // the client only asks for Describe and never sends an input value.
    const auto intervalDeclaration = [](const Expr* expr) {
        const auto* cast = dynamic_cast<const CastExpr*>(expr);
        if (!cast || cast->implicit || cast->typeMods.empty()) return false;
        CatalogManager::QualifiedName type;
        return CatalogManager::parseQualifiedName(cast->typeName, type, true) &&
            (type.name == "interval" || type.name == "_interval");
    };
    const bool intervalTarget = !select->fromClause && select->ctes.empty() &&
        select->setOp == SetOp::None &&
        (std::any_of(select->selectList.begin(), select->selectList.end(),
                     [&](const auto& item) { return intervalDeclaration(item.expr.get()); }) ||
         std::any_of(select->valuesRows.begin(), select->valuesRows.end(), [&](const auto& row) {
             return std::any_of(row.begin(), row.end(),
                 [&](const auto& value) { return intervalDeclaration(value.get()); });
         }));
    if(literalRows || intervalTarget || hasExpandedValues(*select) || hasProtocolScalarSignatureCall(select,session.currentDB,&sql)) {
        // This runs before ParseComplete and statement publication. Failure
        // cannot leave a named object behind or be hidden by Describe TEXT.
        (void)g_engine.prepareBoundQuery(session.currentDB,sql,protocolMetadataParameters(session,parameterOids));
        return;
    }
    if(select->fromClause)return;
    ExprEvaluator resolver;resolver.setCurrentDB(session.currentDB);
    std::function<bool(const Expr*)> missing=[&](const Expr* value) {
        if(!value)return false;
        if(const auto* call=dynamic_cast<const FunctionCallExpr*>(value)) {
            if(call->schema.empty()) {
                bool storedName=false;
                CatalogManager::QualifiedName name;
                if(CatalogManager::parseQualifiedName(call->funcName,name,true) && name.schema.empty())
                    for(const auto& schema:functionNamespaceSearchPath(g_engine,session.currentDB))
                        if(schema!="pg_catalog" && g_engine.udfExists(session.currentDB,name.name,schema))
                            storedName=true;
                // An unbound $n is not an UNKNOWN argument. Use the supplied
                // OIDs before choosing among this stored name and builtins.
                if(storedName && !parameterOids.empty())return true;
                if(!resolver.hasScalarFunction(call,&g_engine) && storedName)return true;
            }
            for(const auto& arg:call->args)if(missing(arg.get()))return true;
            for(const auto& arg:call->namedArgs)if(missing(arg.value.get()))return true;
        } else if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(value))
            return missing(binary->left.get()) || (binary->op!="::" && missing(binary->right.get()));
        else if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(value))return missing(unary->operand.get());
        else if(const auto* cast=dynamic_cast<const CastExpr*>(value))return missing(cast->operand.get());
        else if(const auto* conditional=dynamic_cast<const CaseExpr*>(value)) {
            if(missing(conditional->switchExpr.get()) || missing(conditional->elseExpr.get()))return true;
            for(const auto& arm:conditional->whenClauses)if(missing(arm.first.get()) || missing(arm.second.get()))return true;
        }
        return false;
    };
    bool candidate=missing(select->whereClause.get());
    for(const auto& item:select->selectList)candidate=candidate || missing(item.expr.get());
    for(const auto& item:select->orderBy)candidate=candidate || missing(item.expr.get());
    if(!candidate)return;
    (void)g_engine.prepareBoundQuery(session.currentDB,sql,protocolMetadataParameters(session,parameterOids));
}

// Derive expression input codecs from the ordinary metadata
// binder. Source spans identify wire parameters; values and routines are
// never executed. Explicit wire OIDs keep ownership of their declarations.
void inferProtocolExpressionParameters(const ProtocolQuerySyntax& querySyntax,Session& session,
                                       std::vector<uint32_t>& parameterOids) {
    // Binding the selected expression also checks its Parse-time
    // validation, even with no unknown parameters. Do this before emitting
    // ParseComplete; metadata preparation never executes its routines/rows.
    const auto& sql = querySyntax.sql();
    const auto& parsed = querySyntax.parse();
    // The VALUES clause parser supplies its syntax diagnostic structurally.
    // Reject it at this existing metadata phase; malformed counts must not
    // become a successful retained declaration or reach row execution.
    if(!parsed.isValid() && parsed.sqlState=="42601" &&
       (parsed.rowCountSyntaxError || SQLParser::classify(sql)==SqlCommand::Values))
        throw DbError(parsed.sqlState,parsed.error);
    const auto* root = parsed.isValid() ? dynamic_cast<const SelectStmt*>(parsed.stmt.get()) : nullptr;
    if (!root) return;
    const bool columnAliases = hasDirectTableColumnAliases(root);
    bool queryCountClauses=false;
    std::function<void(const Expr*)> observe;
    std::function<void(const Expr*)> expression;
    std::function<void(const Stmt*)> statement;
    std::function<void(const FromItem*)> source;
    expression=[&](const Expr* value) {
        if(!value)return;
        observe(value);
        if(value->preparedSubquery)statement(value->preparedSubquery.get());
        if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(value)) {
            expression(binary->left.get());if(binary->op!="::")expression(binary->right.get());
        } else if(const auto* cast=dynamic_cast<const CastExpr*>(value))expression(cast->operand.get());
        else if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(value))expression(unary->operand.get());
        else if(const auto* call=dynamic_cast<const FunctionCallExpr*>(value)) {
            for(const auto& argument:call->args)expression(argument.get());
            for(const auto& argument:call->namedArgs)expression(argument.value.get());
            for(const auto& key:call->aggregateOrderKeys)expression(key.expr.get());
            expression(call->filter.get());
        } else if(const auto* conditional=dynamic_cast<const CaseExpr*>(value)) {
            expression(conditional->switchExpr.get());expression(conditional->elseExpr.get());
            for(const auto& arm:conditional->whenClauses){expression(arm.first.get());expression(arm.second.get());}
        } else if(const auto* array=dynamic_cast<const ArrayExpr*>(value))
            for(const auto& member:array->elements)expression(member.get());
        else if(const auto* row=dynamic_cast<const RowExpr*>(value))
            for(const auto& member:row->elements)expression(member.get());
        else if(const auto* quantified=dynamic_cast<const QuantifiedComparisonExpr*>(value)) {
            expression(quantified->left.get());expression(quantified->right.get());
        }
    };
    source=[&](const FromItem* value) {
        if(!value)return;
        source(value->left.get());source(value->right.get());expression(value->joinCondition.get());
        if(value->subquery)statement(value->subquery.get());
    };
    statement=[&](const Stmt* value) {
        const auto* select=dynamic_cast<const SelectStmt*>(value);if(!select)return;
        queryCountClauses=queryCountClauses ||
            ((select->command==SqlCommand::Values || select->setOp!=SetOp::None) && select->hasRowCountClause);
        for(const auto& cte:select->ctes)statement(cte.query.get());
        statement(select->setOpLhs.get());statement(select->setOpRhs.get());source(select->fromClause.get());
        for(const auto& item:select->selectList)expression(item.expr.get());
        expression(select->whereClause.get());expression(select->having.get());
        expression(select->limitExpr.get());expression(select->offsetExpr.get());
        for(const auto& key:select->groupBy)expression(key.get());
        for(const auto& key:select->orderBy)expression(key.expr.get());
        for(const auto& row:select->valuesRows)for(const auto& member:row)expression(member.get());
    };
    bool concatenation=false;
    bool regex=false;
    bool bitwiseInput=false;
    bool arraySubquery=false;
    observe=[&](const Expr* value) {
        if (const auto* literal = dynamic_cast<const LiteralExpr*>(value))
            arraySubquery = arraySubquery || literal->arraySubquery;
        if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(value))
            bitwiseInput = bitwiseInput || unary->op == "~";
        if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(value)) {
            const auto& op = binary->op;
            bitwiseInput = bitwiseInput || bitwise::binary(op);
            concatenation = concatenation || op == "||";
            regex = regex || op == "~" || op == "~*" || op == "!~" || op == "!~*";
        }
    };
    statement(parsed.stmt.get());
    const bool inferArrayInput = arraySubquery &&
        std::find(parameterOids.begin(), parameterOids.end(), 0) != parameterOids.end();
    if(!concatenation && !queryCountClauses && !regex && !bitwiseInput && !inferArrayInput && !columnAliases)return;
    auto* previous=currentSession();setCurrentSession(&session);
    struct Restore {Session* previous;~Restore(){setCurrentSession(previous);}} restore{previous};
    const auto prepared=g_engine.prepareBoundQuery(session.currentDB,sql,
        protocolMetadataParameters(session,parameterOids));
    if(queryCountClauses || regex || bitwiseInput || inferArrayInput || columnAliases) {
        // Ordinary metadata binding selects each input declaration from its
        // real expression context. Occurrence slots are not wire positions:
        // recover $n only through the binder's original source provenance.
        auto inferred=parameterOids;
        for(const auto& use:prepared.uses) {
            if(use.slot>=prepared.parameters.size() || use.begin>use.end || use.end>prepared.source.size())
                throw DbError("XX000","expression parameter has no source provenance");
            const auto spelling=prepared.source.substr(use.begin,use.end-use.begin);
            if(spelling.size()<2 || spelling.front()!='$' ||
               !std::all_of(spelling.begin()+1,spelling.end(),[](unsigned char c){return std::isdigit(c);}))continue;
            const auto position=std::stoul(spelling.substr(1));
            if(!position || position>inferred.size())throw DbError("42P02","invalid expression parameter");
            if(inferred[position-1])continue;
            const auto oid=mapBuiltinTypeNameToOid(ExprHelper::canonicalResultTypeName(prepared.parameters[use.slot].typeName));
            if(oid && oid!=705)inferred[position-1]=oid;
        }
        if(inferred!=parameterOids) {
            (void)g_engine.prepareBoundQuery(session.currentDB,sql,protocolMetadataParameters(session,inferred));
            parameterOids=std::move(inferred);
        }
    }
    if(!concatenation)return;
    struct Input {size_t begin,position;uint32_t oid;};
    std::vector<Input> selected;
    const auto capture=[&](const Expr* input,std::string target) {
        if(const auto* cast=dynamic_cast<const CastExpr*>(input)) {
            if(!cast->implicit)return;
            target=cast->typeName;input=cast->operand.get();
        }
        const auto* parameter=dynamic_cast<const ParameterExpr*>(input);
        if(!parameter || parameter->origin!=ParameterOrigin::MetadataPlaceholder)return;
        const auto canonical=ExprHelper::canonicalResultTypeName(target);
        const auto oid=mapBuiltinTypeNameToOid(canonical);
        if(!oid || oid==705)return; // do not invent a catalog OID for a custom input
        const auto use=std::find_if(prepared.uses.begin(),prepared.uses.end(),[&](const auto& use) {
            return use.slot==parameter->slot && use.begin==parameter->sourceBegin && use.end==parameter->sourceEnd;
        });
        if(use==prepared.uses.end())throw DbError("XX000","concat parameter has no source provenance");
        const auto spelling=prepared.source.substr(use->begin,use->end-use->begin);
        if(spelling.size()<2 || spelling.front()!='$' ||
           !std::all_of(spelling.begin()+1,spelling.end(),[](unsigned char c){return std::isdigit(c);}))
            throw DbError("XX000","invalid concat parameter provenance");
        const auto position=std::stoul(spelling.substr(1));
        if(!position || position>parameterOids.size())throw DbError("42P02","invalid concat parameter");
        if(!parameterOids[position-1])selected.push_back({use->begin,position,oid});
    };
    observe=[&](const Expr* value) {
        const auto* binary=dynamic_cast<const BinaryOpExpr*>(value);
        if(!binary || binary->op!="||")return;
        if(binary->arrayConcat) {
            capture(binary->left.get(),binary->arrayConcat->leftType);
            capture(binary->right.get(),binary->arrayConcat->rightType);
        } else {
            const auto output=ExprHelper::inferParsedInputType(binary,{},session.currentDB,&g_engine);
            if(output=="text" || output=="bytea" || output=="bit varying" || output=="jsonb" || output=="tsvector") {
                capture(binary->left.get(),output);capture(binary->right.get(),output);
            }
        }
    };
    statement(prepared.ast.get());
    std::stable_sort(selected.begin(),selected.end(),[](const auto& left,const auto& right){return left.begin<right.begin;});
    auto inferred=parameterOids;
    for(const auto& input:selected)if(!inferred[input.position-1])inferred[input.position-1]=input.oid;
    if(inferred==parameterOids)return;
    // The final shared declarations are validated together before publishing;
    // a failed preparation cannot partially mutate the retained statement.
    (void)g_engine.prepareBoundQuery(session.currentDB,sql,protocolMetadataParameters(session,inferred));
    parameterOids=std::move(inferred);
}

void inferProtocolWholeScalarParameters(const ProtocolQuerySyntax& querySyntax,Session& session,
                                       std::vector<uint32_t>& parameterOids) {
    if(std::find(parameterOids.begin(),parameterOids.end(),0)==parameterOids.end())return;
    const auto& sql = querySyntax.sql();
    const auto& parsed = querySyntax.parse();
    const auto* select=parsed.isValid()?dynamic_cast<const SelectStmt*>(parsed.stmt.get()):nullptr;
    if(!select || select->fromClause || select->whereClause || select->selectList.size()!=1 ||
       !select->orderBy.empty() || select->limit.has_value() || select->offset.has_value() ||
       select->signedFetchCount.has_value() || select->fetchFirst || select->withTies ||
       !hasProtocolScalarSignatureCall(select,session.currentDB))return;
    const auto* call=dynamic_cast<const FunctionCallExpr*>(select->selectList.front().expr.get());
    if(!call)return;
    // This finite boundary does not pretend to unify parameter constraints
    // across independent expressions or explicit casts.
    CatalogManager::QualifiedName functionName;
    const bool parsedName = CatalogManager::parseQualifiedName(call->funcName, functionName, true);
    const bool namedSort = parsedName && functionName.name == "array_sort";
    const bool plannedMath = parsedName &&
        (isLogarithmScalarName(functionName.name) || isDegreeTrigScalarName(functionName.name) ||
         functionName.name=="date_bin" || functionName.name=="date_trunc");
    if ((!namedSort && !call->namedArgs.empty()) || (call->args.empty() && call->namedArgs.empty())) return;
    const auto belowCasts = [](const Expr* value) -> const Expr* {
        for (;;) {
            if (const auto* cast = dynamic_cast<const CastExpr*>(value)) value = cast->operand.get();
            else if (const auto* cast = dynamic_cast<const BinaryOpExpr*>(value); cast && cast->op == "::")
                value = cast->left.get();
            else return value;
        }
    };
    const bool allowsLiteralInputs = parsedName &&
        (isSessionSettingFunction(functionName.name) || functionName.name == "array_fill" ||
         namedSort || plannedMath);
    if (plannedMath) {
        bool hasParameter = false;
        for (const auto& argument : call->args) {
            const auto* input = belowCasts(argument.get());
            if (dynamic_cast<const ParameterExpr*>(input)) hasParameter = true;
            else if (!dynamic_cast<const LiteralExpr*>(input)) return;
        }
        if (!hasParameter) return;
    } else if (!allowsLiteralInputs) {
        for (const auto& argument : call->args)
            if (!dynamic_cast<const ParameterExpr*>(argument.get())) return;
    } else if (std::none_of(call->args.begin(), call->args.end(), [](const auto& argument) {
                   return dynamic_cast<const ParameterExpr*>(argument.get()) != nullptr;
               }) &&
               std::none_of(call->namedArgs.begin(), call->namedArgs.end(), [](const auto& argument) {
                   return dynamic_cast<const ParameterExpr*>(argument.value.get()) != nullptr;
               })) {
        return;
    }
    auto* previous=currentSession();setCurrentSession(&session);
    struct Restore {Session* previous;~Restore(){setCurrentSession(previous);}} restore{previous};
    auto prepared=g_engine.prepareBoundQuery(session.currentDB,sql,
        protocolMetadataParameters(session,parameterOids));
    auto* boundSelect=dynamic_cast<SelectStmt*>(prepared.ast.get());
    auto* boundCall=boundSelect?dynamic_cast<FunctionCallExpr*>(boundSelect->selectList.front().expr.get()):nullptr;
    if(!boundCall)throw DbError("XX000","scalar parameter query lost its call");
    ExprEvaluator declarations;declarations.setCurrentDB(session.currentDB);
    declarations.bindScalarFunctions(boundCall,&g_engine); // declaration binding only
    auto inferred=parameterOids;
    const auto catalog=regtype_detail::metadata(g_engine,session.currentDB);
    for(const auto& argument:boundCall->args) {
        const auto* cast=dynamic_cast<const CastExpr*>(argument.get());
        const auto* parameter=dynamic_cast<const ParameterExpr*>(
            plannedMath ? belowCasts(argument.get()) : cast?cast->operand.get():argument.get());
        if (!parameter) {
            if (allowsLiteralInputs) continue;
            throw DbError("XX000", "scalar parameter lost its source");
        }
        const auto use=std::find_if(prepared.uses.begin(),prepared.uses.end(),[&](const auto& use) {
            return use.slot==parameter->slot && use.begin==parameter->sourceBegin &&
                   use.end==parameter->sourceEnd;
        });
        if(use==prepared.uses.end())throw DbError("XX000","scalar parameter has no source provenance");
        const auto spelling=prepared.source.substr(use->begin,use->end-use->begin);
        if(spelling.size()<2 || spelling.front()!='$' ||
           !std::all_of(spelling.begin()+1,spelling.end(),[](unsigned char c){return std::isdigit(c);}))
            throw DbError("XX000","invalid scalar parameter provenance");
        const auto position=std::stoul(spelling.substr(1));
        if(!position || position>parameterOids.size())throw DbError("42P02","invalid scalar parameter");
        if(parameterOids[position-1])continue; // explicitly supplied OIDs own their inputs
        // A math overload can insert a widening cast around an explicit
        // cast. The wire parameter must use the inner, analyzed declaration.
        const auto type=plannedMath && !parameter->declaredType.empty() &&
            ExprHelper::canonicalResultTypeName(parameter->declaredType)!="unknown"
            ? parameter->declaredType : cast?cast->typeName:parameter->declaredType;
        if(type.empty() || ExprHelper::canonicalResultTypeName(type)=="unknown")return;
        const auto oid=resolveDeclaredTypeName(type,&catalog,&session).typeOid;
        if(!oid || oid==705)continue;
        if(inferred[position-1] && inferred[position-1]!=oid)
            throw DbError("42P08","inconsistent types deduced for parameter "+spelling);
        inferred[position-1]=oid;
    }
    if(std::find(inferred.begin(),inferred.end(),0)!=inferred.end())
        throw DbError("42P18","could not determine data type of scalar parameter");
    // Validate the final shared wire declarations before publishing any of
    // them. A failed inference cannot leave partially typed retained state.
    (void)g_engine.prepareBoundQuery(session.currentDB,sql,protocolMetadataParameters(session,inferred));
    parameterOids=std::move(inferred);
}

// Scalar arithmetic and the finite declared functions own signatures at Parse,
// before a named
// statement is published. Reuse the metadata binder with real parameter OIDs;
// do not substitute NULL SQL or evaluate inputs to discover operand types.
void validatePreparedScalarArithmetic(const ProtocolQuerySyntax& querySyntax,Session& session,
                                      std::vector<uint32_t>& parameterOids) {
    const auto& sql = querySyntax.sql();
    const auto& parsed = querySyntax.parse();
    if(!parsed.isValid())return;
    std::function<bool(const Expr*)> contains=[&](const Expr* expression) {
        if(!expression || expression->preparedSubquery)return false;
        if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(expression)) {
            static const std::set<std::string> operators={"+","-","*","/","%","^"};
            return operators.count(binary->op) || contains(binary->left.get()) ||
                (binary->op!="::" && contains(binary->right.get()));
        }
        if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(expression))return contains(unary->operand.get());
        if(const auto* cast=dynamic_cast<const CastExpr*>(expression))return contains(cast->operand.get());
        if(const auto* conditional=dynamic_cast<const CaseExpr*>(expression)) {
            if(contains(conditional->switchExpr.get()) || contains(conditional->elseExpr.get()))return true;
            for(const auto& arm:conditional->whenClauses)
                if(contains(arm.first.get()) || contains(arm.second.get()))return true;
        }
        if(const auto* call=dynamic_cast<const FunctionCallExpr*>(expression)) {
            static const std::set<std::string> declarations={
                "char_length","character_length","octet_length","bit_length","ascii","chr","starts_with","strpos","gcd","lcm","factorial","array_position","array_positions"};
            CatalogManager::QualifiedName name;
            if(CatalogManager::parseQualifiedName(call->funcName,name,true) &&
               name.schema.empty() && (declarations.count(name.name) || isTrimScalarName(SQLParser::toLower(name.name)) ||
                   isNumericScaleScalarName(SQLParser::toLower(name.name)) || isSessionSettingFunction(SQLParser::toLower(name.name)) ||
                   SQLParser::toLower(name.name)=="starts_with" || SQLParser::toLower(name.name)=="ascii" || SQLParser::toLower(name.name)=="chr" || SQLParser::toLower(name.name)=="strpos"))return true;
            for(const auto& argument:call->args)if(contains(argument.get()))return true;
            for(const auto& argument:call->namedArgs)if(contains(argument.value.get()))return true;
            return contains(call->filter.get());
        }
        if(const auto* array=dynamic_cast<const ArrayExpr*>(expression))
            for(const auto& element:array->elements)if(contains(element.get()))return true;
        if(const auto* row=dynamic_cast<const RowExpr*>(expression))
            for(const auto& element:row->elements)if(contains(element.get()))return true;
        return false;
    };
    bool candidate=false;
    if(const auto* select=dynamic_cast<const SelectStmt*>(parsed.stmt.get())) {
        // Query children, joins and CTE/set/window graphs retain their own
        // preparation owners; this entry covers ordinary scalar projections.
        if(!select->ctes.empty() || select->setOp!=SetOp::None || !select->windowDefs.empty() ||
           (select->fromClause && select->fromClause->type!=FromItem::Type::Table))return;
        candidate=contains(select->whereClause.get()) || contains(select->having.get());
        for(const auto& item:select->selectList)candidate=candidate || contains(item.expr.get());
        for(const auto& item:select->orderBy)candidate=candidate || contains(item.expr.get());
        for(const auto& item:select->groupBy)candidate=candidate || contains(item.get());
    } else if(const auto* insert=dynamic_cast<const InsertStmt*>(parsed.stmt.get())) {
        if(insert->selectSource || !insert->conflictAction.empty())return;
        for(const auto& row:insert->values)for(const auto& value:row)candidate=candidate || contains(value.get());
        for(const auto& item:insert->returning)candidate=candidate || contains(item.expr.get());
    } else if(const auto* update=dynamic_cast<const UpdateStmt*>(parsed.stmt.get())) {
        if(update->fromClause || !update->whereCurrentOf.empty())return;
        candidate=contains(update->whereClause.get());
        for(const auto& assignment:update->setClauses)candidate=candidate || contains(assignment.second.get());
        for(const auto& item:update->returning)candidate=candidate || contains(item.expr.get());
    }
    if(!candidate)return;
    auto* previous=currentSession();setCurrentSession(&session);
    struct Restore {Session* previous;~Restore(){setCurrentSession(previous);}} restore{previous};
    const auto prepared = g_engine.prepareBoundQuery(session.currentDB,sql,
        protocolMetadataParameters(session,parameterOids));
    if (prepared.walArithmeticParameters.empty()) return;
    auto inferred = parameterOids;
    for (const auto& use : prepared.uses) {
        if (!prepared.walArithmeticParameters.count(use.slot)) continue;
        const auto token = std::string_view(prepared.source).substr(use.begin, use.end - use.begin);
        size_t position = 0;
        if (token.size() < 2 || token.front() != '$')
            throw DbError("XX000", "WAL arithmetic parameter has no source position");
        const auto parsedPosition = std::from_chars(token.data() + 1, token.data() + token.size(), position);
        if (parsedPosition.ec != std::errc{} || parsedPosition.ptr != token.data() + token.size() ||
            position == 0 || position > inferred.size())
            throw DbError("42P02", "invalid WAL arithmetic parameter");
        if (parameterOids[position - 1] != 0) continue;
        const auto oid = mapBuiltinTypeNameToOid(prepared.parameters.at(use.slot).typeName);
        if (oid != pg_lsn::oid && oid != 1700)
            throw DbError("XX000", "WAL arithmetic parameter has no declared type");
        inferred[position - 1] = oid;
    }
    (void)g_engine.prepareBoundQuery(session.currentDB,sql,protocolMetadataParameters(session,inferred));
    parameterOids = std::move(inferred);
}

// An ordinary INSERT/UPDATE text input to an actual composite column is a
// field conversion during analysis, even for an UPDATE with no output or no
// matching rows. This accepts no Bind payload and opens no data row.
void validatePreparedRecordTextAssignments(const ProtocolQuerySyntax& syntax, Session& session,
                                             const std::vector<uint32_t>& parameterOids) {
    if (!parameterOids.empty() || session.currentDB.empty()) return;
    const auto* statement = syntax.parse().stmt.get();
    const auto input = [](const Expr* expr) {
        if (!expr || expr->preparedSubquery) return false;
        if (const auto* literal = dynamic_cast<const LiteralExpr*>(expr))
            return !literal->value.empty() && literal->value.front() == '\'';
        if (dynamic_cast<const CastExpr*>(expr)) return true;
        const auto* cast = dynamic_cast<const BinaryOpExpr*>(expr);
        return cast && cast->op == "::";
    };
    const std::string* table = nullptr;
    std::set<std::string> names;
    std::set<size_t> positions;
    const auto remember = [&](const std::string& spelling) {
        CatalogManager::QualifiedName column;
        if (CatalogManager::parseQualifiedName(spelling, column, true) && column.schema.empty())
            names.insert(column.name);
    };
    if (const auto* insert = dynamic_cast<const InsertStmt*>(statement)) {
        if (insert->values.empty() || insert->selectSource || !insert->conflictAction.empty()) return;
        table = &insert->tableName;
        for (const auto& row : insert->values) for (size_t i = 0; i < row.size(); ++i) {
            if (!input(row[i].get())) continue;
            if (insert->columns.empty()) positions.insert(i);
            else if (i < insert->columns.size()) remember(insert->columns[i]);
        }
    } else if (const auto* update = dynamic_cast<const UpdateStmt*>(statement)) {
        if (update->fromClause || !update->whereCurrentOf.empty()) return;
        table = &update->tableName;
        for (const auto& [spelling, value] : update->setClauses) if (input(value.get())) {
            const auto path = update_target_detail::path(spelling);
            remember(path.empty() ? spelling : path.front());
        }
    }
    if (!table || (names.empty() && positions.empty())) return;
    CatalogManager::QualifiedName target;
    if (!CatalogManager::parseQualifiedName(*table, target, true)) return;
    auto path = target.schema.empty() ? effectiveRelationSearchPath(&session)
        : std::vector<std::string>{target.schema == "pg_temp" ? sessionTempSchemaName(session) : target.schema};
    auto catalog = g_engine.catalogService().acquire(session.currentDB);
    const auto relation = catalog->resolveRelationSnapshot(target.name, path);
    if (!relation || relation->relkind != 'r') return;
    const auto attributes = catalog->findAttributesByNum(relation->oid);
    size_t ordinal = 0;
    for (const auto& column : attributes) {
        if (column.attnum < 1 || column.attisdropped) continue;
        const bool assigned = names.count(column.attname) || positions.count(ordinal);
        ++ordinal;
        if (!assigned) continue;
        const auto type = catalog->getType(column.atttypid);
        if (!type || type->typtype != 'c') continue;
        ProtocolSessionScope scope(session);
        (void)g_engine.prepareBoundQuery(session.currentDB, syntax.sql());
        return;
    }
}

// Bind integer comparisons and length-qualified network-to-character casts
// before ParseComplete. Only the real column declarations are inspected.
void validatePreparedColumnInputs(const ProtocolQuerySyntax& querySyntax,Session& session,
                                   const std::vector<uint32_t>& parameterOids) {
    const auto& sql = querySyntax.sql();
    const auto& parsed = querySyntax.parse();
    const auto* select=parsed.isValid()?dynamic_cast<const SelectStmt*>(parsed.stmt.get()):nullptr;
    if(!select || !select->fromClause || select->fromClause->type!=FromItem::Type::Table ||
       !select->ctes.empty() || select->setOp!=SetOp::None || !select->groupBy.empty() ||
       !select->groupByElems.empty() || select->having || !select->windowDefs.empty() ||
       !select->locking.empty() || !select->distinctOn.empty())return;
    const auto physical=protocolPhysicalSourceFromQuery(sql,session);
    if(!physical.table.len())return;
    const auto unknown=[](const Expr* value) {
        const auto* literal=dynamic_cast<const LiteralExpr*>(value);
        return literal && !literal->preparedSubquery && literal->typeName.empty() &&
            ExprHelper::inferValuesResultType(literal->value)=="unknown";
    };
    const auto columnType = [&](const Expr* value) -> std::string {
        const auto* column = dynamic_cast<const ColumnRefExpr*>(value);
        if (column) for (const auto& field : physical.table.cols) {
            if (field.dataName == column->column && !field.isArray)
                return ExprHelper::canonicalResultTypeName(field.dataType);
        }
        return {};
    };
    const auto integerColumn = [&](const Expr* value) {
        const auto type = columnType(value);
        return type == "smallint" || type == "integer" || type == "bigint";
    };
    const auto networkCharacterModifier = [&](const Expr* operand, const std::string& spelling) {
        const auto input = columnType(operand);
        if (input != "inet" && input != "cidr") return false;
        const auto type = ExprHelper::canonicalResultTypeName(SQLParser::parseTypeSpecification(spelling).typeName);
        return type == "text" || type == "character varying" || type == "character";
    };
    std::function<bool(const Expr*)> contains=[&](const Expr* value) {
        if(!value || value->preparedSubquery)return false;
        if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(value)) {
            if (binary->op == "::")
                if (const auto* target = dynamic_cast<const LiteralExpr*>(binary->right.get());
                    target && target->value.find('(') != std::string::npos &&
                    networkCharacterModifier(binary->left.get(), target->value)) return true;
            static const std::set<std::string> comparisons={"=","<>","!=","<",">","<=",">=","IS DISTINCT FROM","IS NOT DISTINCT FROM"};
            if(comparisons.count(binary->op) &&
               ((integerColumn(binary->left.get()) && unknown(binary->right.get())) ||
                (unknown(binary->left.get()) && integerColumn(binary->right.get()))))return true;
            return contains(binary->left.get()) || (binary->op!="::" && contains(binary->right.get()));
        }
        if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(value))return contains(unary->operand.get());
        if(const auto* cast=dynamic_cast<const CastExpr*>(value))
            return (!cast->typeMods.empty() && networkCharacterModifier(cast->operand.get(),cast->typeName)) ||
                contains(cast->operand.get());
        if(const auto* call=dynamic_cast<const FunctionCallExpr*>(value)) {
            if(call->args.size()==3 && betweenSyntax(*call)) {
                const bool integers=std::any_of(call->args.begin(),call->args.end(),[&](const auto& arg) {
                    const auto type=ExprHelper::canonicalResultTypeName(ExprHelper::inferParsedInputType(arg.get()));
                    return integerColumn(arg.get()) || type=="smallint" || type=="integer" || type=="bigint";
                });
                // A routine result can be INTEGER although this syntax-only
                // probe cannot infer it. Let the real metadata binder own that
                // case; never call a function/provider to discover its type.
                if(integers || std::any_of(call->args.begin(),call->args.end(),[&](const auto& arg) {return unknown(arg.get());}))
                    return true;
            }
            for(const auto& arg:call->args)if(contains(arg.get()))return true;
            for(const auto& arg:call->namedArgs)if(contains(arg.value.get()))return true;
            return contains(call->filter.get());
        }
        if(const auto* conditional=dynamic_cast<const CaseExpr*>(value)) {
            if(contains(conditional->switchExpr.get()) || contains(conditional->elseExpr.get()))return true;
            for(const auto& arm:conditional->whenClauses)if(contains(arm.first.get()) || contains(arm.second.get()))return true;
        }
        return false;
    };
    bool candidate=contains(select->whereClause.get());
    for(const auto& target:select->selectList)candidate=candidate || contains(target.expr.get());
    for(const auto& key:select->orderBy)candidate=candidate || contains(key.expr.get());
    if(!candidate)return;
    std::vector<QueryBindingDatum> parameters;
    for(size_t i=0;i<parameterOids.size();++i) {
        const auto* type=valuesParameterCastType(parameterOids[i]);
        if(parameterOids[i] && !type)return; // retain the existing custom-type owner
        QueryBindingDatum datum;datum.identity="protocol-parameter-"+std::to_string(i+1);
        datum.origin=ParameterOrigin::MetadataPlaceholder;
        datum.position=i+1;datum.type=type?type:"unknown";parameters.push_back(std::move(datum));
    }
    (void)g_engine.prepareBoundQuery(session.currentDB,sql,parameters);
}

// A genuine BIT-column/parameter comparison has its operator at Parse, when
// only the declared OIDs are available. Bind's SQL rendering is not a new
// UNKNOWN literal declaration, even when its bytes happen to look like bits.
void validatePreparedBitScalarParameters(const ProtocolQuerySyntax& querySyntax, Session& session,
                                        const std::vector<uint32_t>& parameterOids) {
    if (parameterOids.empty()) return;
    const auto& sql = querySyntax.sql();
    const auto& parsed = querySyntax.parse();
    const auto* select = parsed.isValid() ? dynamic_cast<const SelectStmt*>(parsed.stmt.get()) : nullptr;
    if (!select || !select->fromClause || select->fromClause->type != FromItem::Type::Table ||
        !select->ctes.empty() || select->setOp != SetOp::None || !select->groupBy.empty() ||
        !select->groupByElems.empty() || select->having || !select->windowDefs.empty() ||
        !select->locking.empty() || !select->distinctOn.empty()) return;
    const auto physical = protocolPhysicalSourceFromQuery(sql, session);
    const auto bitColumn = [&](const Expr* node) {
        const auto* column = dynamic_cast<const ColumnRefExpr*>(node);
        if (!column) return false;
        for (size_t i = 0; i < physical.table.len(); ++i) {
            const auto& descriptor = physical.table.cols[i];
            if (descriptor.dataName == column->column && !descriptor.isArray &&
                (descriptor.dataType == "bit" || descriptor.dataType == "bit varying")) return true;
        }
        return false;
    };
    const auto parameter = [](const Expr* node) {
        return dynamic_cast<const ParameterExpr*>(node) != nullptr;
    };
    std::function<bool(const Expr*)> contains = [&](const Expr* node) {
        if (!node || node->preparedSubquery) return false;
        if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(node)) {
            static const std::set<std::string> comparisons = {"=","<>","!=","<",">","<=",">=",
                "IS DISTINCT FROM","IS NOT DISTINCT FROM"};
            if (comparisons.count(binary->op) &&
                ((bitColumn(binary->left.get()) && parameter(binary->right.get())) ||
                 (parameter(binary->left.get()) && bitColumn(binary->right.get())))) return true;
            return contains(binary->left.get()) || (binary->op != "::" && contains(binary->right.get()));
        }
        if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(node)) return contains(unary->operand.get());
        if (const auto* cast = dynamic_cast<const CastExpr*>(node)) return contains(cast->operand.get());
        if (const auto* call = dynamic_cast<const FunctionCallExpr*>(node)) {
            for (const auto& input : call->args) if (contains(input.get())) return true;
            for (const auto& input : call->namedArgs) if (contains(input.value.get())) return true;
            return contains(call->filter.get());
        }
        if (const auto* conditional = dynamic_cast<const CaseExpr*>(node)) {
            if (contains(conditional->switchExpr.get()) || contains(conditional->elseExpr.get())) return true;
            for (const auto& arm : conditional->whenClauses)
                if (contains(arm.first.get()) || contains(arm.second.get())) return true;
        }
        return false;
    };
    bool owned = contains(select->whereClause.get());
    for (const auto& target : select->selectList) owned = owned || contains(target.expr.get());
    for (const auto& key : select->orderBy) owned = owned || contains(key.expr.get());
    if (!owned) return;
    std::vector<QueryBindingDatum> parameters;
    for (size_t i = 0; i < parameterOids.size(); ++i) {
        const auto oid = parameterOids[i]; const char* type = valuesParameterCastType(oid);
        if (oid == 1560) type = "bit";
        if (oid == 1562) type = "bit varying";
        if (oid && !type) return; // an existing actual custom-type owner is not guessed
        QueryBindingDatum datum; datum.identity = "protocol-parameter-" + std::to_string(i+1);
        datum.origin = ParameterOrigin::MetadataPlaceholder;
        datum.position = i+1; datum.type = type ? type : "unknown";
        parameters.push_back(std::move(datum));
    }
    (void)g_engine.prepareBoundQuery(session.currentDB, sql, parameters);
}

// Infer shared parameter declarations before the ordinary Bind path renders
// their values as SQL. Physical OID predicates retain the table's actual type.
bool prepareProtocolRangeParameters(const ProtocolQuerySyntax& querySyntax, Session& session,
                               std::vector<uint32_t>& parameterOids,
                               std::vector<PgColumnDescription>* columns = nullptr) {
    const auto& sql = querySyntax.sql();
    const auto& parsed = querySyntax.parse();
    const auto* select = parsed.success ? dynamic_cast<const SelectStmt*>(parsed.stmt.get()) : nullptr;
    if (!select || !select->ctes.empty() || select->setOp != SetOp::None || select->setOpRhs) return false;
    if (select->fromClause) {
        if (select->fromClause->type != FromItem::Type::Table || !select->whereClause ||
            !select->groupBy.empty() || !select->groupByElems.empty() || select->having ||
            !select->windowDefs.empty() || !select->locking.empty() || parameterOids.empty() ||
            (!columns && std::find(parameterOids.begin(), parameterOids.end(), 0) == parameterOids.end()))
            return false;
        const auto physical = protocolPhysicalSourceFromQuery(sql, session);
        const auto oidColumn = [&](const Expr* node) {
            const auto* ref = dynamic_cast<const ColumnRefExpr*>(node);
            return ref && std::any_of(physical.table.cols.begin(), physical.table.cols.end(), [&](const Column& column) {
                return column.dataName == ref->column && column.dataType == "oid" &&
                    !column.isArray && column.domainName.empty();
            });
        };
        const auto parameter = [](const Expr* node) { return dynamic_cast<const ParameterExpr*>(node) != nullptr; };
        const std::function<bool(const Expr*)> hasOidBound = [&](const Expr* node) {
            if (!node || node->preparedSubquery) return false;
            if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(node)) {
                if (binary->op == "AND")
                    return hasOidBound(binary->left.get()) || hasOidBound(binary->right.get());
                if (binary->op == "<" || binary->op == "<=" || binary->op == ">" || binary->op == ">=")
                    return (oidColumn(binary->left.get()) && parameter(binary->right.get())) ||
                           (parameter(binary->left.get()) && oidColumn(binary->right.get()));
            }
            const auto* call = dynamic_cast<const FunctionCallExpr*>(node);
            return call && call->args.size() == 3 && betweenSyntax(*call) && oidColumn(call->args[0].get()) &&
                (parameter(call->args[1].get()) || parameter(call->args[2].get()));
        };
        if (!hasOidBound(select->whereClause.get())) return false;
    } else {
        if (select->selectList.size() != 1) return false;
        const auto* range = dynamic_cast<const FunctionCallExpr*>(select->selectList.front().expr.get());
        if (!range || range->args.size() != 3 || !betweenSyntax(*range)) return false;
        bool bitRange = false, integerRange = false;
        for (const auto& input : range->args) {
            const auto type = ExprHelper::canonicalResultTypeName(ExprHelper::inferParsedInputType(input.get(), {}));
            bitRange = bitRange || type == "bit" || type == "bit varying";
            integerRange = integerRange || type == "smallint" || type == "integer" || type == "bigint";
        }
        for (const auto oid : parameterOids) bitRange = bitRange || oid == 1560 || oid == 1562;
        for (const auto oid : parameterOids) integerRange = integerRange || oid == 21 || oid == 23 || oid == 20;
        if (!bitRange && !integerRange) return false;
    }
    std::vector<QueryBindingDatum> parameters;
    for (size_t i = 0; i < parameterOids.size(); ++i) {
        QueryBindingDatum input;
        input.identity = "range-protocol-parameter-" + std::to_string(i + 1);
        input.origin = ParameterOrigin::MetadataPlaceholder;
        input.position = i + 1;
        if (parameterOids[i] == 1560) input.type = "bit";
        else if (parameterOids[i] == 1562) input.type = "bit varying";
        else if (select->fromClause && parameterOids[i] == 26) input.type = "oid";
        else if (const auto* type = valuesParameterCastType(parameterOids[i])) input.type = type;
        else if (!parameterOids[i]) input.type = "unknown";
        else return false;
        parameters.push_back(std::move(input));
    }
    auto* previous = currentSession(); setCurrentSession(&session);
    struct Restore {Session* previous; ~Restore() {setCurrentSession(previous);}} restore{previous};
    const auto prepared = g_engine.prepareBoundQuery(session.currentDB, sql, parameters);
    if (std::find(parameterOids.begin(), parameterOids.end(), 0) != parameterOids.end()) {
        // The binder already resolved each shared input's type. Its cells
        // follow occurrence order, so use the original $n to find the wire slot.
        for (const auto& use : prepared.uses) {
            if (use.slot >= prepared.parameters.size() || use.begin >= use.end || use.end > prepared.source.size())
                throw DbError("XX000", "range parameter has no source provenance");
            const auto spelling = std::string_view(prepared.source).substr(use.begin, use.end - use.begin);
            size_t position = 0;
            const auto end = spelling.data() + spelling.size();
            const auto parsed = std::from_chars(spelling.data() + 1, end, position);
            if (spelling.front() != '$' || parsed.ptr != end || parsed.ec != std::errc{})
                throw DbError("XX000", "invalid range parameter provenance");
            if (!position || position > parameterOids.size()) throw DbError("42P02", "invalid range parameter");
            if (parameterOids[position - 1]) continue;
            const auto type = ExprHelper::canonicalResultTypeName(prepared.parameters[use.slot].typeName);
            const auto oid = mapBuiltinTypeNameToOid(type);
            if (oid != INVALID_OID && oid != 705) parameterOids[position - 1] = oid;
        }
    }
    if (std::find(parameterOids.begin(), parameterOids.end(), 0) != parameterOids.end())
        throw DbError("42P18", "could not determine data type of range parameter");
    if (columns) {
        QueryResult shape;
        for (const auto& field : prepared.output) {shape.columns.push_back(field.name); shape.columnTypes.push_back(field.type);}
        *columns = describeProtocolColumns(shape, std::string{}, session);
        applyBoundProtocolDescriptor(*columns, prepared.output, session);
        if (select->fromClause && std::any_of(prepared.output.begin(), prepared.output.end(),
                [](const auto& field) { return field.typeOid == 26; })) {
            visitPreparedProjectionOrigins(columns->size(), prepared, session,
                [&](size_t i, uint32_t relation, uint16_t attribute) {
                    if (prepared.output[i].typeOid == 26) {
                        (*columns)[i].tableOid = relation;
                        (*columns)[i].attributeNumber = attribute;
                    }
                });
        }
    }
    return true;
}

struct ProtocolRowCounts {
    const ParameterExpr* offset = nullptr;
    const ParameterExpr* limit = nullptr;
    bool withTies = false;
    bool evaluatesCounts = true;
};

ProtocolRowCounts protocolRowCounts(const ProtocolQuerySyntax& syntax) {
    const auto& parsed = syntax.parse();
    if (!parsed.isValid()) return {};
    const auto* explain = dynamic_cast<const ExplainStmt*>(parsed.stmt.get());
    const auto* select = dynamic_cast<const SelectStmt*>(explain ? explain->query.get() : parsed.stmt.get());
    // VALUES and set operations already have a dynamic row count executor.
    if (!select || select->command != SqlCommand::Select || select->setOp != SetOp::None ||
        select->setOpLhs || select->setOpRhs) return {};
    return {dynamic_cast<const ParameterExpr*>(select->offsetExpr.get()),
        dynamic_cast<const ParameterExpr*>(select->limitExpr.get()), select->withTies, !explain || explain->analyze};
}

void inferProtocolCountAndSampleParameters(const ProtocolQuerySyntax& syntax, Session& session,
                                          std::vector<uint32_t>& oids) {
    const auto counts = protocolRowCounts(syntax);
    if (oids.empty() || (!counts.offset && !counts.limit && !SQLParser::hasTableSampleClause(syntax.sql()))) return;
    auto* previous = currentSession(); setCurrentSession(&session);
    struct Restore { Session* previous; ~Restore() { setCurrentSession(previous); } } restore{previous};
    const auto prepared = g_engine.prepareBoundQuery(session.currentDB, syntax.sql(),
        protocolMetadataParameters(session, oids));
    if (std::find(oids.begin(), oids.end(), 0) == oids.end()) return;
    std::vector<std::string> types(oids.size());
    ps_inferBoundParameterTypes(prepared, types);
    auto inferred = oids;
    for (size_t i = 0; i < types.size(); ++i) {
        if (inferred[i] || types[i].empty()) continue;
        const auto oid = mapBuiltinTypeNameToOid(ExprHelper::canonicalResultTypeName(types[i]));
        if (oid != INVALID_OID && oid != 705) inferred[i] = oid;
    }
    if (std::find(inferred.begin(), inferred.end(), 0) != inferred.end())
        throw DbError("42P18", "could not determine data type of query parameter");
    oids = std::move(inferred);
}

// A window's ORDER BY type owns the declaration of a bare RANGE offset.
// Ask the ordinary metadata binder before publishing the parameter OID;
// this does not create a plan, read a Bind value or open a window source.
void inferProtocolIntervalFrameParameters(const ProtocolQuerySyntax& syntax, Session& session,
                                           std::vector<uint32_t>& oids) {
    if (std::find(oids.begin(), oids.end(), 0) == oids.end()) return;
    const auto frameParameter = [](const WindowDef& window) {
        return window.frameMode == "range" && (dynamic_cast<const ParameterExpr*>(window.frameStart.get()) ||
                                                dynamic_cast<const ParameterExpr*>(window.frameEnd.get()));
    };
    const auto hasFrame = [&](const auto& visit, const Expr* expr) -> bool {
        if (const auto* call = dynamic_cast<const FunctionCallExpr*>(expr)) {
            if (call->hasOver && frameParameter(call->over)) return true;
            for (const auto& arg : call->args) if (visit(visit, arg.get())) return true;
            for (const auto& arg : call->namedArgs) if (visit(visit, arg.value.get())) return true;
        } else if (const auto* cast = dynamic_cast<const CastExpr*>(expr)) return visit(visit, cast->operand.get());
        else if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(expr)) return visit(visit, unary->operand.get());
        else if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(expr))
            return visit(visit, binary->left.get()) || (binary->op != "::" && visit(visit, binary->right.get()));
        else if (const auto* branch = dynamic_cast<const CaseExpr*>(expr)) {
            if (visit(visit, branch->switchExpr.get()) || visit(visit, branch->elseExpr.get())) return true;
            for (const auto& arm : branch->whenClauses)
                if (visit(visit, arm.first.get()) || visit(visit, arm.second.get())) return true;
        } else if (const auto* row = dynamic_cast<const RowExpr*>(expr)) {
            for (const auto& cell : row->elements) if (visit(visit, cell.get())) return true;
        } else if (const auto* array = dynamic_cast<const ArrayExpr*>(expr)) {
            for (const auto& cell : array->elements) if (visit(visit, cell.get())) return true;
        }
        return false;
    };
    const auto hasSelect = [&](const auto& visit, const Stmt* statement) -> bool {
        if (const auto* with = dynamic_cast<const WithStmt*>(statement)) {
            for (const auto& cte : with->ctes) if (visit(visit, cte.query.get())) return true;
            return visit(visit, with->statement.get());
        }
        const auto* select = dynamic_cast<const SelectStmt*>(statement);
        if (!select) return false;
        for (const auto& window : select->windowDefs) if (frameParameter(window)) return true;
        for (const auto& target : select->selectList) if (hasFrame(hasFrame, target.expr.get())) return true;
        for (const auto& key : select->orderBy) if (hasFrame(hasFrame, key.expr.get())) return true;
        for (const auto& cte : select->ctes) if (visit(visit, cte.query.get())) return true;
        const auto hasSource = [&](const auto& descend, const FromItem* from) -> bool {
            return from && (visit(visit, from->subquery.get()) || descend(descend, from->left.get()) ||
                            descend(descend, from->right.get()));
        };
        return hasSource(hasSource, select->fromClause.get()) || visit(visit, select->setOpLhs.get()) ||
            visit(visit, select->setOpRhs.get());
    };
    const auto& parsed = syntax.parse();
    if (!parsed.isValid() || !hasSelect(hasSelect, parsed.stmt.get())) return;
    ProtocolSessionScope scope(session);
    const auto prepared=g_engine.prepareBoundQuery(session.currentDB,syntax.sql(),
        protocolMetadataParameters(session,oids));
    std::vector<std::string> types(oids.size());
    ps_inferBoundParameterTypes(prepared,types);
    for (size_t i=0;i<oids.size();++i)
        if (!oids[i] && ExprHelper::canonicalResultTypeName(types[i])=="interval") oids[i]=1186;
}

std::string lowerProtocolRowCounts(const ProtocolQuerySyntax& syntax, const ProtocolRowCounts& counts,
    const std::vector<uint32_t>& oids, const std::vector<std::string>& decoded,
    std::optional<DbError>& error) {
    auto sql = syntax.sql();
    std::vector<std::tuple<size_t, size_t, std::string>> changes;
    const auto lower = [&](const ParameterExpr* parameter, bool offset) {
        if (!parameter) return;
        const auto index = parameter->slot;
        const auto oid = oids.at(index);
        auto value = decoded.at(index);
        if (parameter->sourceBegin >= parameter->sourceEnd || parameter->sourceEnd > sql.size())
            throw DbError("XX000", "row count parameter has no source provenance");
        if (value != "NULL") {
            if (isNumericParameterType(oid)) {
                // Convert only already-decoded scalar data. Never evaluate the
                // SELECT or any expression supplied by the client at Bind.
                const auto type = oid == 1700 ? "numeric" : oid == 700 ? "real" : "double precision";
                LiteralExpr input;
                input.typeName = type;
                input.value = value.front() == '\'' ? value : "'" + value + "'";
                ExprEvaluator evaluator;
                RowContext row;
                // Input decoding belongs to Bind. A subsequent bigint
                // conversion error belongs to the executing row count.
                row.setParameters({evaluator.eval(&input, row)});
                try {
                    CastExpr cast;
                    cast.typeName = "bigint";
                    cast.operand = std::make_unique<ParameterExpr>();
                    value = evaluator.eval(&cast, row).value;
                } catch (const DbError& failure) {
                    if (counts.evaluatesCounts && !error) error = failure;
                    value = "0";
                }
            } else if (!isIntegerParameterType(oid)) {
                // Catalog-owned conversions still follow the existing value path.
                return;
            }
            if (!value.empty() && value.front() == '-') {
                if (counts.evaluatesCounts && !error) error.emplace(offset ? "2201X" : "2201W",
                    offset ? "OFFSET must not be negative" : "LIMIT must not be negative");
                value = "0";
            }
        } else if (!offset && counts.withTies) {
            // A bound NULL count is unbounded. Remove WITH TIES from this
            // expanded query only, so it cannot become the disallowed raw
            // FETCH NULL WITH TIES spelling.
            size_t position = parameter->sourceEnd;
            size_t suffix = position;
            for (const auto* expected : {"row", "with", "ties"}) {
                position = skipLeadingSqlTrivia(sql, position);
                if (position >= sql.size()) throw DbError("XX000", "row count lost its FETCH suffix");
                const size_t start = position;
                while (position < sql.size() && std::isalpha(static_cast<unsigned char>(sql[position]))) ++position;
                const auto word = SQLParser::toLower(sql.substr(start, position - start));
                if (word == "with") suffix = start;
                if (word != expected && !(word == "rows" && std::string_view(expected) == "row"))
                    throw DbError("XX000", "row count lost its FETCH suffix");
            }
            changes.emplace_back(suffix, position, "ONLY");
        }
        changes.emplace_back(parameter->sourceBegin, parameter->sourceEnd, " " + value + " ");
    };
    lower(counts.offset, true);
    lower(counts.limit, false);
    std::sort(changes.rbegin(), changes.rend());
    for (const auto& [begin, end, value] : changes) sql.replace(begin, end - begin, value);
    return sql;
}

bool protocolConstantBitBetween(const Stmt& statement,Session& session) {
    const auto* select = dynamic_cast<const SelectStmt*>(&statement);
    if (!select || select->command != SqlCommand::Select || select->fromClause ||
        !select->ctes.empty() || select->setOpLhs || select->setOpRhs || select->setOp != SetOp::None ||
        !select->valuesRows.empty() || !select->groupBy.empty() || !select->groupByElems.empty() ||
        select->whereClause || select->having || !select->orderBy.empty() || !select->distinctOn.empty() ||
        !select->windowDefs.empty() || !select->locking.empty() || select->withTies || select->limit || select->offset ||
        select->selectList.size() != 1) return false;
    const auto* range = dynamic_cast<const FunctionCallExpr*>(select->selectList.front().expr.get());
    if (!range || !range->schema.empty() || range->args.size() != 3 || range->hasOver || range->filter ||
        !range->namedArgs.empty() || range->distinct) return false;
    const auto name = SQLParser::toLower(range->funcName);
    if (name != "between" && name != "not between") return false;
    const auto catalog=regtype_detail::metadata(g_engine,session.currentDB);
    const auto primitiveType = [&](const std::string& type) {
        static const std::set<Oid> types = {16,20,21,23,25,1560,1562};
        try {
            // Resolve the actual immutable primitive identity; generated
            // qualified casts are not routines or user-domain callbacks.
            return types.count(resolveDeclaredTypeName(type,&catalog,&session).typeOid);
        } catch(const DbError&) {return size_t(0);}
    };
    std::function<bool(const Expr*)> primitive = [&](const Expr* input) {
        if (!input || input->preparedSubquery) return false;
        if (const auto* literal = dynamic_cast<const LiteralExpr*>(input)) {
            if (!literal->typeName.empty() || !SQLParser::lexicalError(literal->value).empty()) return false;
            const auto tokens = SQLParser::tokenize(literal->value);
            if (tokens.size() != 1) return false;
            const auto value = SQLParser::toLower(tokens.front());
            return value == "null" || value == "true" || value == "false" ||
                (!value.empty() && (value.front() == '\'' ||
                 (value.size() > 2 && (value.front() == 'b' || value.front() == 'x') && value[1] == '\''))) ||
                (!value.empty() && value.find_first_not_of("0123456789.+-") == std::string::npos);
        }
        if (const auto* cast = dynamic_cast<const CastExpr*>(input))
            return primitiveType(cast->typeName) && primitive(cast->operand.get());
        if (const auto* cast = dynamic_cast<const BinaryOpExpr*>(input); cast && cast->op == "::") {
            const auto* target = dynamic_cast<const LiteralExpr*>(cast->right.get());
            return target && primitiveType(target->value) && primitive(cast->left.get());
        }
        // No parameters, functions, columns, operators or SQL children are
        // evaluated merely to admit this finite primitive constant receiver.
        return false;
    };
    return std::all_of(range->args.begin(), range->args.end(), [&](const auto& input) {return primitive(input.get());});
}

bool describePreparedBitNegation(const ProtocolQuerySyntax& querySyntax,Session& session,
    std::vector<PgColumnDescription>& columns,const std::vector<uint32_t>& parameterOids) {
    const auto& sql = querySyntax.sql();
    const auto& parsed = querySyntax.parse();
    const auto* select=parsed.isValid()?dynamic_cast<const SelectStmt*>(parsed.stmt.get()):nullptr;
    if(!select || !select->fromClause || select->fromClause->type!=FromItem::Type::Table ||
       select->selectList.size()!=1 || !select->ctes.empty() || select->setOp!=SetOp::None ||
       !select->groupBy.empty() || !select->groupByElems.empty() || select->having ||
       !select->windowDefs.empty() || !select->locking.empty())return false;
    const auto* unary=dynamic_cast<const UnaryOpExpr*>(select->selectList.front().expr.get());
    if(!unary || unary->op!="~")return false;
    std::function<bool(const Expr*)> syntax=[&](const Expr* value) {
        if(!value || value->preparedSubquery)return false;
        if(dynamic_cast<const ColumnRefExpr*>(value) || dynamic_cast<const LiteralExpr*>(value) ||
           dynamic_cast<const ParameterExpr*>(value))return true;
        if(const auto* cast=dynamic_cast<const CastExpr*>(value))return syntax(cast->operand.get());
        if(const auto* child=dynamic_cast<const UnaryOpExpr*>(value))return child->op=="~" && syntax(child->operand.get());
        if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(value)) {
            static const std::set<std::string> operators={"::","||","&","|","#","<<",">>"};
            return operators.count(binary->op) && syntax(binary->left.get()) && syntax(binary->right.get());
        }
        return false;
    };
    if(!syntax(unary->operand.get()))return false;
    auto* previous=currentSession();setCurrentSession(&session);
    struct Restore {Session* previous;~Restore(){setCurrentSession(previous);}} restore{previous};
    const auto prepared=g_engine.prepareBoundQuery(session.currentDB,sql,
        protocolMetadataParameters(session,parameterOids));
    const auto* bound=static_cast<const SelectStmt*>(prepared.ast.get());
    const auto* target=dynamic_cast<const UnaryOpExpr*>(bound->selectList.front().expr.get());
    if(!target)return false;
    const auto input=ExprHelper::inferParsedInputType(target->operand.get(),{},session.currentDB,&g_engine);
    if(input!="bit" && input!="bit varying")return false;
    QueryResult shape;
    for(const auto& field:prepared.output){shape.columns.push_back(field.name);shape.columnTypes.push_back(field.type);}
    columns=describeProtocolColumns(shape,sql,session,&prepared.output);
    return !columns.empty();
}

bool describePreparedNamespaceCatalog(const ProtocolQuerySyntax& querySyntax,Session& session,
    std::vector<PgColumnDescription>& columns,const std::vector<uint32_t>& parameterOids) {
    const auto& sql = querySyntax.sql();
    const auto& parsed = querySyntax.parse();
    if(!parsed.success || !namespaceCatalogSourceCandidate(parsed.stmt.get()))return false;
    auto* previous=currentSession();setCurrentSession(&session);
    struct Restore {Session* previous;~Restore(){setCurrentSession(previous);}} restore{previous};
    const auto query=g_engine.prepareBoundQuery(session.currentDB,sql,
        protocolMetadataParameters(session,parameterOids));
    if(!ownsNamespaceCatalogSource(query))return false;
    QueryResult shape;
    for(const auto& field:query.output) {shape.columns.push_back(field.name);shape.columnTypes.push_back(field.type);}
    columns=describeProtocolColumns(shape,sql,session,&query.output);
    return !columns.empty();
}

bool describePreparedPgStatsCatalog(const ProtocolQuerySyntax& syntax,Session& session,
    std::vector<PgColumnDescription>& columns,const std::vector<uint32_t>& parameterOids) {
    const auto& sql = syntax.sql();
    // Admission only: every supported spelling of this fixed ASCII catalog
    // name contains these bytes. The parsed/bound source remains authority.
    constexpr char name[]="pg_stats";
    if(std::search(sql.begin(),sql.end(),name,name+sizeof(name)-1,
        [](unsigned char c,char expected){return (c>='A'&&c<='Z'?c+('a'-'A'):c)==expected;})==sql.end())return false;
    const auto& parsed = syntax.parse();
    if(!parsed.success || !pgStatsCatalogSourceCandidate(parsed.stmt.get()))return false;
    auto* previous=currentSession();setCurrentSession(&session);
    struct Restore {Session* previous;~Restore(){setCurrentSession(previous);}} restore{previous};
    const auto query=g_engine.prepareBoundQuery(session.currentDB,sql,
        protocolMetadataParameters(session,parameterOids));
    if(!ownsPgStatsCatalogSource(query))return false;
    QueryResult shape;
    for(const auto& field:query.output) {shape.columns.push_back(field.name);shape.columnTypes.push_back(field.type);}
    columns=describeProtocolColumns(shape,sql,session,&query.output);
    retainPreparedProjectionOrigins(columns,query,session);
    return !columns.empty();
}

bool describePreparedPgSequenceCatalog(const ProtocolQuerySyntax& syntax,Session& session,
    std::vector<PgColumnDescription>& columns,const std::vector<uint32_t>& parameterOids) {
    const auto& sql = syntax.sql();
    // Admission only: every supported spelling of this fixed ASCII catalog
    // name contains these bytes. The parsed/bound source remains authority.
    constexpr char name[]="pg_sequence";
    if(std::search(sql.begin(),sql.end(),name,name+sizeof(name)-1,
        [](unsigned char c,char expected){return (c>='A'&&c<='Z'?c+('a'-'A'):c)==expected;})==sql.end())return false;
    const auto& parsed = syntax.parse();
    if(!parsed.success || !pgSequenceCatalogSourceCandidate(parsed.stmt.get()))return false;
    auto* previous=currentSession();setCurrentSession(&session);
    struct Restore {Session* previous;~Restore(){setCurrentSession(previous);}} restore{previous};
    const auto query=g_engine.prepareBoundQuery(session.currentDB,sql,
        protocolMetadataParameters(session,parameterOids));
    if(!ownsPgSequenceCatalogSource(query))return false;
    QueryResult shape;
    for(const auto& field:query.output) {shape.columns.push_back(field.name);shape.columnTypes.push_back(field.type);}
    columns=describeProtocolColumns(shape,sql,session,&query.output);
    retainPreparedProjectionOrigins(columns,query,session);
    return !columns.empty();
}


bool describePreparedOwnedCatalog(const ProtocolQuerySyntax& syntax,Session& session,
    std::vector<PgColumnDescription>& columns,const std::vector<uint32_t>& parameterOids,
    bool useExecutionDescriptor = false) {
    const auto& sql = syntax.sql();
    if (!mentionsPgOwnedCatalog(sql)) return false;
    const auto& parsed = syntax.parse();
    if(!parsed.success || !pgOwnedCatalogSourceCandidate(parsed.stmt.get()))return false;
    if (useExecutionDescriptor) {
        const auto* select = dynamic_cast<const SelectStmt*>(parsed.stmt.get());
        CatalogManager::QualifiedName name;
        // A direct reference to the system view has no user-table origin.
        // Its execution already returns the bound names and types, so an
        // ordinary query need not bind this same projection twice.
        if (select && select->ctes.empty() && select->setOp == SetOp::None &&
            select->fromClause && select->fromClause->type == FromItem::Type::Table &&
            CatalogManager::parseQualifiedName(select->fromClause->tableName, name, true) &&
            name.schema == "pg_catalog" && name.name == "pg_settings" &&
            std::all_of(select->selectList.begin(), select->selectList.end(),
                [](const auto& target) {
                    const auto* column = dynamic_cast<const ColumnRefExpr*>(target.expr.get());
                    return column && !column->isWildcard;
                })) return true;
    }
    auto* previous=currentSession();setCurrentSession(&session);
    struct Restore {Session* previous;~Restore(){setCurrentSession(previous);}} restore{previous};
    const auto query=g_engine.prepareBoundQuery(session.currentDB,sql,
        protocolMetadataParameters(session,parameterOids));
    if(!ownsPgOwnedCatalogSource(query))return false;
    QueryResult shape;
    for(const auto& field:query.output) {shape.columns.push_back(field.name);shape.columnTypes.push_back(field.type);}
    columns=describeProtocolColumns(shape,sql,session,&query.output);
    retainPreparedProjectionOrigins(columns,query,session);
    return !columns.empty();
}

bool describePreparedDerivedIntegerJoin(const ProtocolQuerySyntax& syntax, Session& session,
    std::vector<PgColumnDescription>& columns) {
    const auto& parsed = syntax.parse();
    const auto* select = parsed.isValid() ? dynamic_cast<const SelectStmt*>(parsed.stmt.get()) : nullptr;
    if (!select || !select->ctes.empty() || select->selectList.empty() ||
        !QueryPlanner::supportsPreparedSourceSelectPlan(*select)) return false;
    const auto* join = select->fromClause.get();
    if (!join || join->type != FromItem::Type::Join || !join->left || !join->right) return false;
    const auto* equality = dynamic_cast<const BinaryOpExpr*>(join->joinCondition.get());
    if (!equality || equality->op != "=" ||
        !dynamic_cast<const ColumnRefExpr*>(equality->left.get()) ||
        !dynamic_cast<const ColumnRefExpr*>(equality->right.get())) return false;
    const auto tableOrDerived = [](const FromItem& input) {
        if (input.type == FromItem::Type::Table) return true;
        const auto* child = dynamic_cast<const SelectStmt*>(input.subquery.get());
        return input.type == FromItem::Type::Subquery && child && child->ctes.empty() &&
            child->fromClause && child->fromClause->type == FromItem::Type::Table &&
            QueryPlanner::supportsPreparedSourceSelectPlan(*child);
    };
    if ((join->left->type != FromItem::Type::Subquery && join->right->type != FromItem::Type::Subquery) ||
        !tableOrDerived(*join->left) || !tableOrDerived(*join->right) ||
        !std::all_of(select->selectList.begin(), select->selectList.end(), [](const auto& target) {
            return dynamic_cast<const ColumnRefExpr*>(target.expr.get()) != nullptr;
        })) return false;

    auto* previous = currentSession();
    setCurrentSession(&session);
    struct Restore { Session* previous; ~Restore() { setCurrentSession(previous); } } restore{previous};
    // Describe only needs the bound output. A cast in either source can
    // fail when read, so do not create an executing plan here.
    const auto query = g_engine.prepareBoundQuery(session.currentDB, syntax.sql(), {}, true);
    const auto* root = static_cast<const SelectStmt*>(query.ast.get());
    const auto& source = *root->fromClause;
    const PreparedQuery::SourceRange* left = nullptr;
    const PreparedQuery::SourceRange* right = nullptr;
    for (const auto& range : query.sourceRanges) {
        if (range.source == source.left.get()) left = &range;
        if (range.source == source.right.get()) right = &range;
    }
    if (!left || !right || !PreparedJoinKeyFilter::prepareIntegerEquality(
            query, source.joinCondition.get(), {left->ordinal}, {right->ordinal})) return false;
    QueryResult shape;
    for (const auto& field : query.output) {
        shape.columns.push_back(field.name);
        shape.columnTypes.push_back(field.type);
    }
    columns = describeProtocolColumns(shape, std::string{}, session, &query.output);
    retainPreparedProjectionOrigins(columns, query, session);
    return !columns.empty();
}

// Quantified comparisons and ARRAY subqueries need the whole-query binder.
// Reuse pure preparation/planning before Describe so
// missing names, operand types and constant-plan failures cannot arrive after
// a fabricated RowDescription. No cursor/source is opened here.
bool describePreparedMultirowExpression(const ProtocolQuerySyntax& querySyntax, Session& session,
    std::vector<PgColumnDescription>& columns,const std::vector<uint32_t>& parameterOids) {
    const auto& sql = querySyntax.sql();
    const auto& parsed = querySyntax.parse();
    SQLParser parser;
    if(!parsed.isValid() || !dynamic_cast<const SelectStmt*>(parsed.stmt.get()))return false;
    std::function<bool(const Expr*)> value;
    std::function<bool(const Stmt*)> statement;
    std::function<bool(const FromItem*)> source;
    value=[&](const Expr* expression) {
        if(!expression)return false;
        if(dynamic_cast<const QuantifiedComparisonExpr*>(expression))return true;
        if (const auto* literal = dynamic_cast<const LiteralExpr*>(expression); literal && literal->arraySubquery)
            return true;
        if(expression->preparedSubquery)return statement(expression->preparedSubquery.get());
        if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(expression))
            return value(binary->left.get()) || (binary->op!="::" && value(binary->right.get()));
        if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(expression))return value(unary->operand.get());
        if(const auto* cast=dynamic_cast<const CastExpr*>(expression))return value(cast->operand.get());
        if(const auto* call=dynamic_cast<const FunctionCallExpr*>(expression)) {
            for(const auto& arg:call->args)if(value(arg.get()))return true;
            for(const auto& arg:call->namedArgs)if(value(arg.value.get()))return true;
            if(value(call->filter.get()))return true;
            for(const auto& key:call->aggregateOrderKeys)if(value(key.expr.get()))return true;
            for(const auto& item:call->over.partitionBy)if(value(item.get()))return true;
            for(const auto& key:call->over.orderBy)if(value(key.first.get()))return true;
            if(value(call->over.frameStart.get()) || value(call->over.frameEnd.get()))return true;
        }
        if(const auto* conditional=dynamic_cast<const CaseExpr*>(expression)) {
            if(value(conditional->switchExpr.get()) || value(conditional->elseExpr.get()))return true;
            for(const auto& arm:conditional->whenClauses)if(value(arm.first.get()) || value(arm.second.get()))return true;
        }
        if(const auto* array=dynamic_cast<const ArrayExpr*>(expression))
            for(const auto& item:array->elements)if(value(item.get()))return true;
        if(const auto* row=dynamic_cast<const RowExpr*>(expression))
            for(const auto& item:row->elements)if(value(item.get()))return true;
        if(const auto* literal=dynamic_cast<const LiteralExpr*>(expression);literal && literal->typeName.empty()) {
            if (literal->queryHead == LiteralExpr::QueryHead::Table) return true;
            if (literal->parenthesizedQuery()) {
                const auto child=parser.parseForBinding(literal->value.substr(1,literal->value.size()-2));
                if(child.isValid() && statement(child.stmt.get()))return true;
            }
        }
        return false;
    };
    source=[&](const FromItem* item) {
        if(!item)return false;
        return value(item->joinCondition.get()) || source(item->left.get()) || source(item->right.get()) ||
            (item->type==FromItem::Type::Subquery && statement(item->subquery.get()));
    };
    statement=[&](const Stmt* node) {
        const auto* select=dynamic_cast<const SelectStmt*>(node);if(!select)return false;
        if(value(select->whereClause.get()) || value(select->having.get()) || source(select->fromClause.get()))return true;
        for(const auto& item:select->selectList)if(value(item.expr.get()))return true;
        for(const auto& key:select->orderBy)if(value(key.expr.get()))return true;
        for(const auto& item:select->groupBy)if(value(item.get()))return true;
        for(const auto& group:select->groupByElems)for(const auto& item:group.exprs)if(value(item.get()))return true;
        for(const auto& row:select->valuesRows)for(const auto& item:row)if(value(item.get()))return true;
        for(const auto& cte:select->ctes)if(statement(cte.query.get()))return true;
        return statement(select->setOpLhs.get()) || statement(select->setOpRhs.get());
    };
    if(!statement(parsed.stmt.get()))return false;
    auto* previous=currentSession();setCurrentSession(&session);
    struct Restore {Session* previous;~Restore(){setCurrentSession(previous);}} restore{previous};
    auto prepared=std::make_shared<PreparedQuery>(g_engine.prepareBoundQuery(session.currentDB,sql,
        protocolMetadataParameters(session,parameterOids)));
    try {
        // Constructing a plan performs immutable expression planning, not
        // execution. Session-host-only graphs retain their existing owner.
        (void)QueryPlanner::buildPreparedQueryPlan(&g_engine,session.currentDB,prepared,prepared->ast.get(),{});
    } catch(const DbError& error) {
        if(error.sqlState()!="0A000")throw;
    }
    QueryResult shape;
    for(const auto& field:prepared->output){shape.columns.push_back(field.name);shape.columnTypes.push_back(field.type);}
    columns=describeProtocolColumns(shape,sql,session,&prepared->output);
    return !columns.empty();
}

// A closed logical VALUES tree has no physical attribute provenance. Its
// genuine binder supplies the entire declaration, including recursive ROW and
// array metadata. No source/plan/value is opened to discover a descriptor.
// Physical sources, SQL children, parameters and paused root enum wire shapes
// retain their existing descriptor owners.
bool describePreparedLogicalValuesResult(const std::string& sql,Session& session,
    std::vector<PgColumnDescription>& columns) {
    if(session.currentDB.empty())return false;
    // A metadata-only adapter must not invent cells for an unbound SQL $n.
    // Quoted identifiers/string data retain their token delimiters here.
    for(const auto& token:SQLParser::tokenize(sql))
        if(token.size()>1 && token.front()=='$' &&
           std::all_of(token.begin()+1,token.end(),[](unsigned char c){return std::isdigit(c);}))
            return false;
    SQLParser parser;const auto parsed=parser.parseForBinding(sql);
    const auto* root=parsed.isValid()?dynamic_cast<const SelectStmt*>(parsed.stmt.get()):nullptr;
    if(!root)return false;
    using Names=std::set<std::string>;
    bool valuesSeen=false;
    std::vector<const FunctionCallExpr*> calls;
    const auto localName=[](const std::string& spelling) {
        CatalogManager::QualifiedName name;
        return CatalogManager::parseQualifiedName(spelling,name,true) && name.schema.empty()
            ?name.name:std::string{};
    };
    std::function<bool(const Expr*,bool,size_t)> value;
    value=[&](const Expr* expression,bool hasSource,size_t depth) {
        if(!expression)return true;
        if(depth>128 || expression->preparedSubquery || expression->type==ExprType::Subquery ||
           dynamic_cast<const ParameterExpr*>(expression))return false;
        const auto child=[&](const Expr* node){return value(node,hasSource,depth+1);};
        if(const auto* literal=dynamic_cast<const LiteralExpr*>(expression)) {
            if (literal->parenthesizedQuery()) return false;
            return literal->value!="*" || hasSource;
        }
        if(dynamic_cast<const ColumnRefExpr*>(expression))return hasSource;
        if(const auto* cast=dynamic_cast<const CastExpr*>(expression))return child(cast->operand.get());
        if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(expression))return child(unary->operand.get());
        if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(expression))
            return child(binary->left.get()) &&
                (binary->op=="::" || binary->op=="[:]" || binary->op=="." || child(binary->right.get()));
        if(const auto* array=dynamic_cast<const ArrayExpr*>(expression))
            return std::all_of(array->elements.begin(),array->elements.end(),[&](const auto& member){return child(member.get());});
        if(const auto* record=dynamic_cast<const RowExpr*>(expression))
            return record->constructor && std::all_of(record->elements.begin(),record->elements.end(),
                [&](const auto& field){return child(field.get());});
        if(const auto* conditional=dynamic_cast<const CaseExpr*>(expression)) {
            if(!child(conditional->switchExpr.get()) || !child(conditional->elseExpr.get()))return false;
            return std::all_of(conditional->whenClauses.begin(),conditional->whenClauses.end(),
                [&](const auto& arm){return child(arm.first.get()) && child(arm.second.get());});
        }
        if(const auto* call=dynamic_cast<const FunctionCallExpr*>(expression)) {
            if(call->hasOver || call->setReturning || call->distinct || call->filter ||
               !call->orderBy.empty() || !call->aggregateOrderKeys.empty())return false;
            calls.push_back(call);
            return std::all_of(call->args.begin(),call->args.end(),[&](const auto& argument){return child(argument.get());}) &&
                std::all_of(call->namedArgs.begin(),call->namedArgs.end(),[&](const auto& argument){return child(argument.value.get());});
        }
        return false;
    };
    std::function<bool(const SelectStmt*,const Names&,size_t)> query;
    query=[&](const SelectStmt* statement,const Names& inherited,size_t depth) {
        if(!statement || depth>128 ||
           (statement->command!=SqlCommand::Select && statement->command!=SqlCommand::Values) ||
           statement->setOp!=SetOp::None || statement->setOpLhs || statement->setOpRhs ||
           !statement->groupBy.empty() || !statement->groupByElems.empty() || statement->having ||
           statement->distinct || !statement->distinctOn.empty() || !statement->windowDefs.empty() ||
           !statement->locking.empty())return false;
        Names visible=inherited;
        Names declared;
        for(const auto& cte:statement->ctes) {
            const auto name=localName(cte.name);
            if(name.empty() || cte.recursive || !declared.insert(name).second ||
               !query(dynamic_cast<const SelectStmt*>(cte.query.get()),visible,depth+1))return false;
            visible.insert(name);
        }
        std::function<bool(const FromItem*)> source=[&](const FromItem* input) {
            if(!input)return false;
            if(input->type==FromItem::Type::Table) {
                const auto name=localName(input->tableName);
                return !name.empty() && visible.count(name);
            }
            if(input->type==FromItem::Type::Subquery)
                return query(dynamic_cast<const SelectStmt*>(input->subquery.get()),visible,depth+1);
            return input->type==FromItem::Type::Join && source(input->left.get()) && source(input->right.get()) &&
                value(input->joinCondition.get(),true,0);
        };
        const bool hasSource=bool(statement->fromClause);
        if(hasSource && !source(statement->fromClause.get()))return false;
        if(statement->command==SqlCommand::Values) {
            if(hasSource || statement->valuesRows.empty())return false;
            valuesSeen=true;
            for(const auto& row:statement->valuesRows)for(const auto& cell:row)
                if(!cell || !value(cell.get(),false,0))return false;
        } else {
            if(statement->selectList.empty())return false;
            for(const auto& target:statement->selectList)
                if(!target.expr || !value(target.expr.get(),hasSource,0))return false;
        }
        if(!value(statement->whereClause.get(),hasSource,0) ||
           !value(statement->limitExpr.get(),false,0) || !value(statement->offsetExpr.get(),false,0))return false;
        for(const auto& key:statement->orderBy)
            if(!value(key.expr.get(),hasSource || statement->command==SqlCommand::Values,0))return false;
        return true;
    };
    if(!query(root,{},0) || !valuesSeen)return false;
    ProtocolSessionScope scope(session);
    try {
        // This is ordinary binding only. In particular, no Core admission,
        // plan construction, constant planning, output sampling or provider
        // invocation is performed at this descriptor boundary.
        const auto prepared=g_engine.prepareBoundQuery(session.currentDB,sql,{},true);
        if(!prepared.parameters.empty() || !prepared.uses.empty())return false;
        calls.clear();valuesSeen=false;
        if(!query(dynamic_cast<const SelectStmt*>(prepared.ast.get()),{},0) || !valuesSeen)return false;
        for(const auto& range:prepared.sourceRanges) {
            if(!range.source) {
                const auto* owner=dynamic_cast<const SelectStmt*>(range.owner);
                if(!owner || owner->command!=SqlCommand::Values)return false;
            } else if(range.source->type==FromItem::Type::Table) {
                if(!range.cteStatement)return false;
            } else if(range.source->type!=FromItem::Type::Subquery)return false;
        }
        ExprEvaluator evaluator;evaluator.setCurrentDB(session.currentDB);
        for(const auto* call:calls)
            if(!evaluator.hasScalarFunction(call,&g_engine))return false;
        if(prepared.output.empty())return false;
        for(const auto& field:prepared.output)
            if(!field.typeMetadata || !field.typeOid || pausedTopEnumWireFamily(*field.typeMetadata))return false;
        QueryResult shape;
        for(const auto& field:prepared.output) {
            shape.columns.push_back(field.name);shape.columnTypes.push_back(field.type);
        }
        // All actual leaves proved above are VALUES, so SQL origin is zero.
        // Passing an empty physical-source envelope cannot erase a real heap
        // origin because this adapter rejects every such source before bind.
        columns=describeProtocolColumns(shape,std::string{},session,&prepared.output);
        return !columns.empty();
    } catch(const DbError& error) {
        // Optional metadata discovery leaves existing unsupported/input-error
        // consumers in charge. Cancellation, I/O and corruption stay primary.
        const auto& code=error.sqlState();
        if(code.rfind("22",0)==0 || code.rfind("42",0)==0 || code=="3F000" || code=="0A000")return false;
        throw;
    }
}

bool protocolHasReturningTransition(const Stmt* parsed) {
    const Stmt* statement=parsed;
    while(const auto* envelope=dynamic_cast<const WithStmt*>(statement))statement=envelope->statement.get();
    const std::vector<SelectItem>* items=nullptr;const ReturningOptions* images=nullptr;
    if(const auto* insert=dynamic_cast<const InsertStmt*>(statement)){items=&insert->returning;images=&insert->returningOptions;}
    else if(const auto* update=dynamic_cast<const UpdateStmt*>(statement)){items=&update->returning;images=&update->returningOptions;}
    else if(const auto* remove=dynamic_cast<const DeleteStmt*>(statement)){items=&remove->returning;images=&remove->returningOptions;}
    else if(const auto* merge=dynamic_cast<const MergeStmt*>(statement)){items=&merge->returning;images=&merge->returningOptions;}
    if(!items || items->empty())return false;
    bool transition=images->oldAliased || images->newAliased;
    std::function<void(const Expr*)> probe=[&](const Expr* value) {
        if(!value || transition)return;
        if(const auto* column=dynamic_cast<const ColumnRefExpr*>(value))
            transition=column->table=="old" || column->table=="new";
        else if(const auto* unary=dynamic_cast<const UnaryOpExpr*>(value))probe(unary->operand.get());
        else if(const auto* binary=dynamic_cast<const BinaryOpExpr*>(value)){probe(binary->left.get());probe(binary->right.get());}
        else if(const auto* cast=dynamic_cast<const CastExpr*>(value))probe(cast->operand.get());
        else if(const auto* call=dynamic_cast<const FunctionCallExpr*>(value)) {
            for(const auto& item:call->args)probe(item.get());
            for(const auto& item:call->namedArgs)probe(item.value.get());
        } else if(const auto* conditional=dynamic_cast<const CaseExpr*>(value)) {
            probe(conditional->switchExpr.get());probe(conditional->elseExpr.get());
            for(const auto& arm:conditional->whenClauses){probe(arm.first.get());probe(arm.second.get());}
        } else if(const auto* array=dynamic_cast<const ArrayExpr*>(value))for(const auto& item:array->elements)probe(item.get());
        else if(const auto* row=dynamic_cast<const RowExpr*>(value))for(const auto& item:row->elements)probe(item.get());
    };
    for(const auto& item:*items)probe(item.expr.get());
    return transition;
}

static bool protocolMergeReturning(const Stmt* statement) {
    const auto* merge = dynamic_cast<const MergeStmt*>(statement);
    return merge && !merge->returning.empty();
}

static bool protocolReturnsModifiedRows(const Stmt* statement) {
    while (const auto* with = dynamic_cast<const WithStmt*>(statement)) statement = with->statement.get();
    if (const auto* insert = dynamic_cast<const InsertStmt*>(statement)) return !insert->returning.empty();
    if (const auto* update = dynamic_cast<const UpdateStmt*>(statement)) return !update->returning.empty();
    if (const auto* remove = dynamic_cast<const DeleteStmt*>(statement)) return !remove->returning.empty();
    return protocolMergeReturning(statement);
}

bool describePreparedReturningDeclaration(const std::string& sql,Session& session,const Stmt* parsed,
    std::vector<PgColumnDescription>& columns,const std::vector<uint32_t>& parameterOids) {
    if (!protocolReturnsModifiedRows(parsed)) return false;
    // Use the original SQL so that CTEs and joined sources keep their namespaces.
    if(std::any_of(parameterOids.begin(),parameterOids.end(),[](uint32_t oid){return !oid;}))return false;
    auto* previous=currentSession();setCurrentSession(&session);
    struct Restore {Session* previous;~Restore(){setCurrentSession(previous);}} restore{previous};
    try {
        std::vector<QueryReturningOrigin> origins;
        const auto declared=g_engine.prepareReturningDeclaration(session.currentDB,sql,
            protocolMetadataParameters(session,parameterOids),&origins);
        if(declared.empty() || origins.size()!=declared.size())return false;
        for(const auto& field:declared)
            if(!field.typeMetadata || pausedTopEnumWireFamily(*field.typeMetadata))return false;
        std::vector<PgColumnDescription> output;output.reserve(declared.size());
        for(size_t i=0;i<declared.size();++i) {
            const auto& field=declared[i];const auto& type=*field.typeMetadata;
            PgColumnDescription column;column.name=field.name;
            column.tableOid=origins[i].relationOid;column.attributeNumber=origins[i].attributeNumber;
            column.typeOid=type.codecOid;column.typeSize=type.codecSize;
            column.typeModifier=field.typeMod>=0?field.typeMod:type.effectiveTypeMod;
            column.moneyLocale=session.lcMonetary;column.typeMetadata=field.typeMetadata;
            output.push_back(std::move(column));
        }
        columns=std::move(output);return true;
    } catch(const DbError& error) {
        const auto& code=error.sqlState();
        if(code.rfind("22",0)==0 || code.rfind("42",0)==0 || code=="3F000" || code=="0A000")return false;
        throw; // cancellation, I/O and corruption remain primary
    }
}

static bool mentionsMaintenanceProgress(const std::string& sql) {
    constexpr std::string_view needle = "pg_stat_progress_";
    return std::search(sql.begin(), sql.end(), needle.begin(), needle.end(),
        [](unsigned char a, char b) { return std::tolower(a) == b; }) != sql.end();
}

bool isMaintenanceProgressQuery(const std::string& sql) {
    if (!mentionsMaintenanceProgress(sql)) return false;
    SQLParser parser;
    const auto parsed = parser.parseForBinding(sql);
    const auto* select = parsed.success ? dynamic_cast<const SelectStmt*>(parsed.stmt.get()) : nullptr;
    maintenance_progress_view::Kind kind;
    std::string name;
    return maintenance_progress_view::source(select, kind, name);
}

bool describeMaintenanceProgress(const ProtocolQuerySyntax& syntax, std::vector<PgColumnDescription>& columns) {
    if (!mentionsMaintenanceProgress(syntax.sql())) return false;
    const auto& parsed = syntax.parse();
    const auto* select = parsed.success ? dynamic_cast<const SelectStmt*>(parsed.stmt.get()) : nullptr;
    maintenance_progress_view::Kind kind;
    std::string name;
    if (!maintenance_progress_view::source(select, kind, name)) return false;
    const auto projection = maintenance_progress_view::projection(*select, kind, name);
    const auto& fields = maintenance_progress_view::fields(kind);
    std::vector<PgColumnDescription> output;
    for (const auto& item : projection) {
        PgColumnDescription column;
        column.name = item.name;
        const auto& type = fields[item.index].second;
        if (type == "integer") { column.typeOid = 23; column.typeSize = 4; }
        else if (type == "oid") { column.typeOid = 26; column.typeSize = 4; }
        else if (type == "name") { column.typeOid = 19; column.typeSize = 64; }
        else if (type == "text") { column.typeOid = 25; column.typeSize = -1; }
        else if (type == "bigint") { column.typeOid = 20; column.typeSize = 8; }
        else if (type == "double precision") { column.typeOid = 701; column.typeSize = 8; }
        else throw DbError("XX000", "unknown progress field type");
        output.push_back(std::move(column));
    }
    columns = std::move(output);
    return true;
}

struct ProtocolSessionSettingQuery {
    ParseResult syntax;
    SessionSettingProjection projection;
    std::vector<uint32_t> parameterOids;
};

static std::optional<ProtocolSessionSettingQuery> protocolSessionSettingQuery(
        const std::string& sql, std::vector<uint32_t> parameterOids) {
    if (!mayContainSettingProjection(sql)) return std::nullopt;
    SQLParser parser;
    try {
        auto syntax = parser.parseForBinding(sql);
        if (!syntax.isValid()) return std::nullopt;
        auto projection = findSessionSettingProjection(syntax.stmt.get(), sql);
        if (projection && (projection->syntaxError ||
                           inferSessionSettingProjectionParameters(*projection, parameterOids)))
            return ProtocolSessionSettingQuery{std::move(syntax), std::move(*projection),
                                               std::move(parameterOids)};
    } catch (const DbError&) {
        // Retain the ordinary analysis phase for statements we cannot prove.
    }
    return std::nullopt;
}

static PgColumnDescription sessionSettingProtocolColumn(const SessionSettingProjection& query) {
    if (query.syntaxError) throw DbError("42601", sessionSettingSyntaxError);
    PgColumnDescription column;
    column.name = query.column;
    column.typeOid = 25;
    column.typeSize = -1;
    return column;
}

static bool protocolUsesNestedOrdinaryView(const SelectStmt& root, const Session& session) {
    if (root.ctes.empty() && (!root.fromClause || root.fromClause->type == FromItem::Type::Table))
        return false;
    if (!QueryPlanner::supportsPreparedSourceSelectPlan(root)) return false;

    std::shared_ptr<CatalogManager> catalog;
    using Names = std::set<std::string>;
    std::function<bool(const SelectStmt&, Names)> query;
    const std::function<bool(const FromItem*, const Names&)> from =
        [&](const FromItem* source, const Names& ctes) {
            if (!source) return false;
            if (source->type == FromItem::Type::Join)
                return from(source->left.get(), ctes) || from(source->right.get(), ctes);
            if (source->type == FromItem::Type::Subquery) {
                const auto* subquery = dynamic_cast<const SelectStmt*>(source->subquery.get());
                return subquery && query(*subquery, ctes);
            }
            if (source->type != FromItem::Type::Table) return false;
            CatalogManager::QualifiedName name;
            if (!CatalogManager::parseQualifiedName(source->tableName, name, true) ||
                (name.schema.empty() && ctes.count(name.name))) return false;
            auto path = name.schema.empty() ? effectiveRelationSearchPath(&session)
                : std::vector<std::string>{name.schema == "pg_temp" ? sessionTempSchemaName(session) : name.schema};
            if (!catalog) catalog = g_engine.catalogService().acquire(session.currentDB);
            const auto relation = catalog->resolveRelationSnapshot(SQLParser::quoteIdentifier(name.name), path);
            // Compiled system catalog views have their own descriptor owners.
            return relation && relation->relkind == 'v' && relation->relnamespace != 11;
        };
    query = [&](const SelectStmt& select, Names ctes) {
        // A view may be the only source of a read-only WITH definition or a
        // derived SELECT. Its columns still reach the outer result descriptor.
        for (const auto& definition : select.ctes) {
            const auto* child = dynamic_cast<const SelectStmt*>(definition.query.get());
            CatalogManager::QualifiedName name;
            if (!child || definition.recursive ||
                !CatalogManager::parseQualifiedName(definition.name, name, true)) return false;
            if (query(*child, ctes)) return true;
            ctes.insert(std::move(name.name));
        }
        return from(select.fromClause.get(), ctes);
    };
    return query(root, {});
}

static bool describeBoundSourceProjection(const ProtocolQuerySyntax& syntax, Session& session,
    std::vector<PgColumnDescription>& columns, const std::vector<uint32_t>& parameterOids,
    bool functionSource) {
    ProtocolSessionScope scope(session);
    const auto prepared = g_engine.prepareBoundQuery(session.currentDB, syntax.sql(),
        protocolMetadataParameters(session, parameterOids), true);
    if (!functionSource && std::all_of(prepared.output.begin(), prepared.output.end(),
            [](const auto& field) { return field.typeOid != INVALID_OID; })) {
        // The bound descriptor already owns the names and types. Do not
        // reopen a legacy source descriptor or reinterpret its output.
        columns.clear();
        columns.reserve(prepared.output.size());
        for (const auto& field : prepared.output) {
            auto& column = columns.emplace_back();
            column.name = field.name;
            column.moneyLocale = session.lcMonetary;
        }
        applyBoundProtocolDescriptor(columns, prepared.output, session);
    } else {
        QueryResult shape;
        for (const auto& field : prepared.output) {
            shape.columns.push_back(field.name);
            shape.columnTypes.push_back(field.type);
        }
        columns = describeProtocolColumns(shape, syntax.sql(), session, &prepared.output);
    }
    retainPreparedProjectionOrigins(columns, prepared, session);
    return functionSource || !columns.empty();
}

bool describePreparedResultShape(const ProtocolQuerySyntax& syntax, Session& session,
                            std::vector<PgColumnDescription>& columns,
                            const std::vector<uint32_t>& parameterOids = {}) {
    const auto& sql = syntax.sql();
    if (const auto setting = protocolSessionSettingQuery(sql, parameterOids)) {
        columns = {sessionSettingProtocolColumn(setting->projection)};
        return true;
    }
    if (const auto* execute = dynamic_cast<const ExecuteStmt*>(syntax.parse().stmt.get())) {
        const auto statement = session.preparedStmts.find(execute->name);
        const auto types = session.preparedStmtParameterOids.find(execute->name);
        if (statement != session.preparedStmts.end() && types != session.preparedStmtParameterOids.end()) {
            const ProtocolQuerySyntax body(statement->second);
            const auto* root = body.parse().stmt.get();
            const auto* select = dynamic_cast<const SelectStmt*>(root);
            if (protocolReturnsModifiedRows(root) || view_write::targetsView(session, root) ||
                (select && SQLParser::hasTableSampleClause(body.sql())) ||
                (select && select->fromClause &&
                    (protocolPhysicalSourceFromQuery(body.sql(), session).logicalView ||
                     protocolUsesNestedOrdinaryView(*select, session))))
                return describePreparedResultShape(body, session, columns, types->second);
        }
    }
    const auto describeBoundResult = [&](bool retainOrigins, bool mixedTimeGrouping = false) {
        ProtocolSessionScope scope(session);
        const auto prepared = g_engine.prepareBoundQuery(session.currentDB, sql,
            protocolMetadataParameters(session, parameterOids), true);
        if (mixedTimeGrouping) {
            const auto* select = dynamic_cast<const SelectStmt*>(prepared.ast.get());
            if (!select || !groupingUsesTimestampComparison(*select, true) ||
                !QueryPlanner::supportsPreparedSourceSelectPlan(*select)) return false;
        }
        if (retainOrigins && std::any_of(prepared.output.begin(), prepared.output.end(), [](const auto& field) {
                return field.typeMetadata && field.typeMetadata->kind != DatumKind::Scalar;
            })) return false;
        QueryResult shape;
        for (const auto& field : prepared.output) {
            shape.columns.push_back(field.name);
            shape.columnTypes.push_back(field.type);
        }
        columns = describeProtocolColumns(shape, sql, session, &prepared.output);
        if (retainOrigins) retainPreparedProjectionOrigins(columns, prepared, session);
        return !columns.empty();
    };
    const auto* statement = syntax.parse().stmt.get();
    const auto* rootSelect = dynamic_cast<const SelectStmt*>(statement);
    if (rootSelect && std::any_of(rootSelect->ctes.begin(),rootSelect->ctes.end(),[](const auto& cte) {
            return cte.query && cte.query->command == SqlCommand::Merge;
        })) {
        // The prepared SELECT already owns the output of the MERGE CTE.
        // Describe binds that shape without running the write producer.
        describeBoundResult(false);
        return true;
    }
    if (usesComposedGrouping(rootSelect) || (rootSelect && !rootSelect->distinctOn.empty())) {
        // This SELECT has a typed grouped stream. Bind its descriptor also
        // for empty output and for a grouped query in a derived source.
        if (hasDirectTableColumnAliases(rootSelect))
            return describeBoundSourceProjection(syntax, session, columns, parameterOids, false);
        describeBoundResult(false);
        return true;
    }
    if (rootSelect && SQLParser::hasTableSampleClause(sql)) return describeBoundResult(true);
    if (rootSelect && groupingUsesTimestampComparison(*rootSelect, false) && describeBoundResult(false, true))
        return true;
    if (rootSelect && hasExpandedValues(*rootSelect)) {
        // The bound width, including a zero-width VALUES row, owns Describe.
        describeBoundResult(false);
        return true;
    }
    const auto namedRowProjection = [](const SelectItem& item) {
        const Expr* operand = nullptr;
        std::string type;
        if (const auto* cast = dynamic_cast<const CastExpr*>(item.expr.get())) {
            operand = cast->operand.get(); type = cast->typeName;
        } else if (const auto* cast = dynamic_cast<const BinaryOpExpr*>(item.expr.get()); cast && cast->op == "::") {
            operand = cast->left.get();
            if (const auto* spelling = dynamic_cast<const LiteralExpr*>(cast->right.get())) type = spelling->value;
        }
        const auto* row = dynamic_cast<const RowExpr*>(operand);
        CatalogManager::QualifiedName name;
        return row && row->constructor && CatalogManager::parseQualifiedName(type, name, true) &&
            name.schema != "pg_catalog" && (!name.schema.empty() || !mapBuiltinTypeNameToOid(name.name));
    };
    // The legacy text shape does not know a ROW cast's catalog type. Bind
    // the descriptor without executing its fields or changing portal policy.
    if (rootSelect && std::any_of(rootSelect->selectList.begin(), rootSelect->selectList.end(), namedRowProjection))
        return describeBoundResult(false);
    if ((dynamic_cast<const WithStmt*>(statement) || (rootSelect && !rootSelect->ctes.empty())) &&
        view_write::targetsView(session, statement))
        return describeBoundResult(false);
    if (describePreparedReturningDeclaration(sql, session, statement, columns, parameterOids)) return true;
    if (describeMaintenanceProgress(syntax, columns)) return true;
    if (describePreparedWindowHostResult(syntax,session,columns,parameterOids)) return true;
    // Array constructors can draw their element type and modifier from
    // either side of a join, including an empty or null-extended side.
    const bool joinedArray = rootSelect && rootSelect->fromClause &&
        rootSelect->fromClause->type == FromItem::Type::Join &&
        std::any_of(rootSelect->selectList.begin(), rootSelect->selectList.end(),
            [](const auto& item) { return dynamic_cast<const ArrayExpr*>(item.expr.get()) != nullptr; });
    if (joinedArray || hasDirectTableColumnAliases(rootSelect))
        return describeBoundSourceProjection(syntax, session, columns, parameterOids, false);
    if(describePreparedMultirowExpression(syntax,session,columns,parameterOids))return true;
    if(describePreparedPgStatsCatalog(syntax,session,columns,parameterOids))return true;
    if(describePreparedOwnedCatalog(syntax,session,columns,parameterOids))return true;
    if(describePreparedPgSequenceCatalog(syntax,session,columns,parameterOids))return true;
    if(describePreparedNamespaceCatalog(syntax,session,columns,parameterOids))return true;
    if (describePreparedBitNegation(syntax,session,columns,parameterOids)) return true;
    if (parameterOids.empty() && describePreparedDerivedIntegerJoin(syntax,session,columns)) return true;
    if (analyzePreparedOrderedAggregateOrExtremum(syntax, session, parameterOids, &columns)) return true;
    if (describePreparedGroupedResult(syntax, session, columns, parameterOids)) return true;
    if (describePreparedConflictPredicateResult(syntax, session, columns, parameterOids)) return true;
    if(describePreparedRecursiveCteResult(syntax,session,columns,parameterOids))return true;
    // ORDER BY can consume a different column than the one being returned.
    // Describe an ordinary derived SELECT from its bound output, without opening it.
    const auto* with = dynamic_cast<const WithStmt*>(statement);
    const auto* sorted = with ? dynamic_cast<const SelectStmt*>(with->statement.get()) : rootSelect;
    if (sorted && !sorted->orderBy.empty() && sorted->fromClause) {
        const auto& definitions = with ? with->ctes : sorted->ctes;
        const bool derived = sorted->fromClause->type == FromItem::Type::Subquery ||
            (sorted->fromClause->type == FromItem::Type::Table && !definitions.empty());
        if (derived && QueryPlanner::supportsPreparedSourceSelectPlan(*sorted) &&
            std::all_of(definitions.begin(), definitions.end(), [](const auto& cte) {
                return !cte.recursive && dynamic_cast<const SelectStmt*>(cte.query.get());
            }) && describeBoundResult(true)) return true;
    }
    auto betweenParameterOids = parameterOids;
    if (prepareProtocolRangeParameters(syntax, session, betweenParameterOids, &columns)) return true;
    if(describePreparedExplainResult(syntax,session,columns,parameterOids))return true;
    if (parameterOids.empty() && describePreparedSetResult(syntax, session, columns))
        return true;
    SQLParser parser;
    ParseResult parsed = parser.parse(sql);
    if (!parsed.isValid()) return false;
    // Some returning expressions still require full view analysis. Use the
    // execution binder for those view writes when the declaration is unavailable.
    const auto* insert = dynamic_cast<const InsertStmt*>(statement);
    const auto* update = dynamic_cast<const UpdateStmt*>(statement);
    const auto* remove = dynamic_cast<const DeleteStmt*>(statement);
    if (((insert && !insert->returning.empty()) || (update && !update->returning.empty()) ||
         (remove && !remove->returning.empty())) &&
        view_write::targetsView(session, statement))
        return describeBoundResult(false);
    if (const auto* shown = dynamic_cast<const SetStmt*>(parsed.stmt.get())) {
        const auto name = SQLParser::toLower(shown->name);
        if (shown->isShow && (name == "transaction_isolation" ||
                              name == "max_parallel_workers_per_gather" ||
                              name == "application_name" || name == "client_encoding" ||
                              name == "search_path" || name == "lc_monetary" ||
                              name == "work_mem" || findTimeoutParameter(name))) {
            // These scalar GUCs have a fixed text schema. Describe must not
            // execute SHOW, sample its value, or infer columns from stdout.
            QueryResult shape;
            shape.columns = {name};
            shape.columnTypes = {"text"};
            columns = describeProtocolColumns(shape, sql, session);
            return !columns.empty();
        }
    }
    const auto* select = dynamic_cast<const SelectStmt*>(parsed.stmt.get());
    const bool functionSource = hasTableFunctionSource(select);
    const bool nestedView = select && !functionSource && protocolUsesNestedOrdinaryView(*select, session);
    const bool queryChildProjection = rootSelect && rootSelect->fromClause &&
        std::any_of(rootSelect->selectList.begin(), rootSelect->selectList.end(), [](const auto& target) {
            return protocolProjectionHasQueryChild(target.expr.get());
        }) && QueryPlanner::supportsPreparedSourceSelectPlan(*rootSelect);
    if (select && (functionSource || nestedView || queryChildProjection ||
                   protocolPhysicalSourceFromQuery(sql, session).logicalView))
        return describeBoundSourceProjection(syntax, session, columns, parameterOids, functionSource);
    if (select && !parameterOids.empty() &&
        std::all_of(parameterOids.begin(), parameterOids.end(),
            [](uint32_t oid) { return oid != 0; })) {
        // An expression containing a declared parameter (e.g. sqrt($1))
        // cannot infer its overload from the unbound "$1" text. Use the
        // existing whole-query binder with genuine typed metadata cells;
        // Describe must not evaluate a value, call a function or read rows.
        // Arrays and catalog types need the same real OID descriptor, not
        // the fallback's unbound UNKNOWN sites and builtin result guesses.
        const auto parameters=protocolMetadataParameters(session,parameterOids);
        auto* previous=currentSession();setCurrentSession(&session);
        struct Restore {Session* previous;~Restore(){setCurrentSession(previous);}} restore{previous};
        const auto prepared = g_engine.prepareBoundQuery(session.currentDB, sql, parameters);
        QueryResult shape;
        for (const auto& field : prepared.output) {
            shape.columns.push_back(field.name);
            shape.columnTypes.push_back(field.type);
        }
        columns = describeProtocolColumns(shape, sql, session, &prepared.output);
        return !columns.empty();
    }
    // The binding parser retains the original quoted names and source spans.
    // Reuse its cached AST, including conditional expressions inside a cast.
    if (select && hasProtocolScalarSignatureCall(statement, session.currentDB, &sql, true)) {
        auto* previous=currentSession();setCurrentSession(&session);
        struct Restore {Session* previous;~Restore(){setCurrentSession(previous);}} restore{previous};
        const auto prepared=g_engine.prepareBoundQuery(session.currentDB,sql,
            protocolMetadataParameters(session,parameterOids));
        QueryResult shape;
        for(const auto& field:prepared.output) {
            shape.columns.push_back(field.name);
            shape.columnTypes.push_back(field.type);
        }
        columns=describeProtocolColumns(shape,sql,session,&prepared.output);
        // This binder owns a SELECT result, even when (ROW()).* expands to
        // no columns. An empty RowDescription is distinct from NoData.
        return true;
    }
    if (select && !select->fromClause && parameterOids.empty()) {
        // Query-host providers publish their genuine whole-bound static
        // descriptor. Describe neither reads their backend rows nor guesses
        // an element type from a scalar callback/fallback TEXT result.
        if(describePreparedQueryHostResult(syntax,session,columns))return true;
    }
    if(parameterOids.empty() && describePreparedOrdinarySourceResult(syntax,session,columns))return true;
    if(parameterOids.empty() && describePreparedLogicalValuesResult(sql,session,columns))return true;
    if (select && select->command == SqlCommand::Values) {
        if (select->valuesRows.empty() ||
            select->valuesRows.front().empty()) return false;
        const size_t width = select->valuesRows.front().size();
        QueryResult shape;
        std::vector<std::vector<std::string>> inputTypes(width);
        std::vector<uint32_t> directParameterOids(width, 0);
        for (const auto& row : select->valuesRows) {
            if (row.size() != width) return false;
            for (size_t i = 0; i < width; ++i) {
                if (!row[i]) return false;
                const std::string expression = row[i]->toString();
                if (expression.empty()) return false;
                const auto* literal =
                    dynamic_cast<const LiteralExpr*>(row[i].get());
                std::string typeName = literal && !literal->typeName.empty()
                    ? ExprHelper::canonicalResultTypeName(ExprHelper::declaredTypeInput(
                        literal->typeName,session.currentDB,&g_engine))
                    : ExprHelper::inferValuesResultType(expression);
                if (expression.size() > 1 && expression.front() == '$' &&
                    std::all_of(expression.begin() + 1, expression.end(),
                                [](unsigned char ch) {
                                    return std::isdigit(ch);
                                })) {
                    const unsigned long index = std::stoul(expression.substr(1));
                    if (index == 0 || index > parameterOids.size()) return false;
                    const uint32_t parameterOid = parameterOids[index - 1];
                    if (const char* castType =
                            valuesParameterCastType(parameterOid)) {
                        typeName = castType;
                    } else if (select->valuesRows.size() > 1) {
                        return false;
                    }
                    if (select->valuesRows.size() == 1)
                        directParameterOids[i] = parameterOid;
                }
                inputTypes[i].push_back(std::move(typeName));
            }
        }
        for (size_t i = 0; i < width; ++i) {
            std::string typeName;
            std::string error;
            if (!ExprHelper::resolveValuesResultType(
                    inputTypes[i], typeName, error)) return false;
            shape.columns.push_back("column" + std::to_string(i + 1));
            shape.columnTypes.push_back(std::move(typeName));
        }
        const auto declaration=protocolValuesDeclaration(sql,session,parameterOids);
        columns = describeProtocolColumns(shape, sql, session,
            declaration?&*declaration:nullptr);
        if (select->valuesRows.size() == 1) {
            for (size_t i = 0; i < columns.size(); ++i) {
                if (directParameterOids[i] == 0) continue;
                columns[i].typeOid = directParameterOids[i];
                columns[i].typeSize =
                    protocolTypeSize(columns[i].typeOid, Column{});
            }
        }
        if (declaration) applyBoundProtocolDescriptor(columns, *declaration, session);
        return !columns.empty();
    }
    const std::vector<SelectItem>* projections = nullptr;
    std::string sourceName;
    std::string sourceAlias;
    if (select) {
        if (!select->ctes.empty() || select->setOp != SetOp::None ||
            !select->valuesRows.empty()) return false;
        projections = &select->selectList;
        if (select->fromClause) {
            if (select->fromClause->type != FromItem::Type::Table) return false;
            sourceName = select->fromClause->tableName;
            sourceAlias = select->fromClause->alias;
        }
    } else if (const auto* insert =
                   dynamic_cast<const InsertStmt*>(parsed.stmt.get())) {
        if (insert->returning.empty() ||
            insert->returningOptions.oldAliased ||
            insert->returningOptions.newAliased) return false;
        projections = &insert->returning;
        sourceName = insert->tableName;
    } else if (const auto* update =
                   dynamic_cast<const UpdateStmt*>(parsed.stmt.get())) {
        if (update->returning.empty() || update->fromClause ||
            update->returningOptions.oldAliased ||
            update->returningOptions.newAliased) return false;
        projections = &update->returning;
        sourceName = update->tableName;
        sourceAlias = update->alias;
    } else if (const auto* deletion =
                   dynamic_cast<const DeleteStmt*>(parsed.stmt.get())) {
        if (deletion->returning.empty() || deletion->usingClause ||
            deletion->returningOptions.oldAliased ||
            deletion->returningOptions.newAliased) return false;
        projections = &deletion->returning;
        sourceName = deletion->tableName;
        sourceAlias = deletion->alias;
    } else if (const auto* merge =
                   dynamic_cast<const MergeStmt*>(parsed.stmt.get())) {
        if (merge->returning.empty() ||
            merge->returningOptions.oldAliased ||
            merge->returningOptions.newAliased) return false;
        projections = &merge->returning;
        sourceName = merge->targetTable;
        sourceAlias = merge->targetAlias;
    } else {
        return false;
    }
    if (!projections || projections->empty()) return false;
    const auto outputAlias = [](const std::string& token) {
        CatalogManager::QualifiedName name;
        if (CatalogManager::parseQualifiedName(token, name, true) && name.schema.empty()) {
            return name.name;
        }
        return token;
    };
    // FROM aliases retain source SQL quoting, while ColumnRef components
    // have already been decoded/folded by the parser. Canonicalize once.
    sourceAlias = outputAlias(sourceAlias);
    std::string relation;
    TableSchema schema;
    std::map<std::string, std::string> typeHints;
    bool virtualPgClass = false;
    bool virtualPgStatActivity = false;
    if (!sourceName.empty()) {
        CatalogManager::QualifiedName target;
        if (!select && CatalogManager::parseQualifiedName(sourceName, target, true) &&
            target.name == "pg_type")
            (void)protocolPhysicalSourceFromQuery(sql, session, true);
        relation = resolveTableName(session, sourceName);
        if (g_engine.tableExists(session.currentDB, relation)) {
            schema = g_engine.getTableSchema(session.currentDB, relation);
        } else {
            CatalogManager::QualifiedName name;
            virtualPgClass = select &&
                CatalogManager::parseQualifiedName(sourceName, name, true) &&
                name.name == "pg_class" &&
                (name.schema.empty() || name.schema == "pg_catalog");
            CatalogManager::QualifiedName activityName;
            const bool namesPgStatActivity = select &&
                CatalogManager::parseQualifiedName(sourceName, activityName, true) &&
                activityName.name == "pg_stat_activity" &&
                (activityName.schema.empty() ||
                 activityName.schema == "pg_catalog");
            virtualPgStatActivity = namesPgStatActivity &&
                (activityName.schema == "pg_catalog" ||
                 (!g_engine.tableExists(session.currentDB, relation) &&
                  !g_engine.viewExists(session.currentDB, relation)));
            if (!virtualPgClass && !virtualPgStatActivity) return false;

            // Match each virtual catalog's supported typed execution shape
            // without executing SELECT (Describe must never acquire rows or
            // cause side effects). pg_stat_activity exposes its implemented subset.
            const std::vector<std::pair<std::string, std::string>> fields =
                virtualPgClass
                    ? std::vector<std::pair<std::string, std::string>>{
                          {"oid", "oid"}, {"relname", "name"},
                          {"relnamespace", "oid"}, {"relkind", "\"char\""},
                          {"relnatts", "smallint"},
                          {"relpersistence", "\"char\""},
                          {"relowner", "oid"}}
                    : std::vector<std::pair<std::string, std::string>>{
                          {"pid", "integer"}, {"datname", "name"},
                          {"usename", "name"}, {"state", "text"},
                          {"query", "text"}};
            for (const auto& field : fields) {
                Column column;
                column.dataName = field.first;
                column.dataType = field.second;
                schema.append(std::move(column));
            }
            relation = virtualPgClass ? "pg_class"
                : "pg_stat_activity";
        }
    }
    bool typeHintsReady = false;
    const auto prepareTypeHints = [&] {
        if (typeHintsReady) return;
        typeHintsReady = true;
        for (size_t i = 0; i < schema.len(); ++i) {
            const Column& column = schema.cols[i];
            const auto declaredType = protocolPhysicalTypeName(column);
            typeHints[column.dataName] = declaredType;
            typeHints[relation + "." + column.dataName] = declaredType;
            if (virtualPgClass && sourceAlias.empty())
                typeHints["pg_catalog.pg_class." + column.dataName] = declaredType;
            if (virtualPgStatActivity && sourceAlias.empty())
                typeHints["pg_catalog.pg_stat_activity." + column.dataName] =
                    declaredType;
            if (!sourceAlias.empty()) {
                typeHints[sourceAlias + "." + column.dataName] =
                    declaredType;
            }
        }
    };

    QueryResult shape;
    std::vector<std::string> outputNames;
    std::vector<uint32_t> directParameterOids;
    std::vector<const Expr*> projectionExpressions;
    const auto appendPhysicalColumns = [&]() {
        for (size_t i = 0; i < schema.len(); ++i) {
            shape.columns.push_back(schema.cols[i].dataName);
            shape.columnTypes.push_back(protocolPhysicalTypeName(schema.cols[i]));
            outputNames.push_back(schema.cols[i].dataName);
            directParameterOids.push_back(0);
            projectionExpressions.push_back(nullptr);
        }
    };
    CatalogManager::QualifiedName qualifiedSource;
    const bool parsedSource = CatalogManager::parseQualifiedName(sourceName, qualifiedSource, true);
    const auto qualifierMatches = [&](const ColumnRefExpr& reference) {
        if (reference.table.empty()) return reference.schema.empty();
        if (!sourceAlias.empty())
            return reference.schema.empty() && reference.table == sourceAlias;
        if (!parsedSource) return false;
        if (reference.table != qualifiedSource.name && reference.table != relation) return false;
        if (reference.schema.empty()) return true;
        return reference.schema == qualifiedSource.schema ||
               (qualifiedSource.schema.empty() && reference.schema == "public") ||
               ((virtualPgClass || virtualPgStatActivity) &&
                reference.schema == "pg_catalog");
    };
    const ProtocolSchemaColumnLookup findColumn(schema, projections->size());
    for (const auto& item : *projections) {
        if (!item.expr) return false;
        const auto* literal = dynamic_cast<const LiteralExpr*>(item.expr.get());
        const auto* reference = dynamic_cast<const ColumnRefExpr*>(item.expr.get());
        if ((literal && literal->value == "*") ||
            (reference && reference->isWildcard)) {
            if (relation.empty()) return false;
            if (virtualPgStatActivity) return false;
            if (reference && !qualifierMatches(*reference)) {
                ProtocolSessionScope scope(session);
                (void)g_engine.prepareBoundQuery(session.currentDB, sql,
                    protocolMetadataParameters(session, parameterOids), true);
            }
            appendPhysicalColumns();
            continue;
        }
        if (reference && !relation.empty()) {
            if (!qualifierMatches(*reference)) return false;
            const auto index = findColumn.find(reference->column);
            if (!index) return false;
            const auto& physical = schema.cols[*index];
            shape.columns.push_back(physical.dataName);
            shape.columnTypes.push_back(protocolPhysicalTypeName(physical));
            outputNames.push_back(item.alias.empty() ? reference->column : outputAlias(item.alias));
            directParameterOids.push_back(0);
            projectionExpressions.push_back(nullptr);
            continue;
        }
        prepareTypeHints();
        const std::string expression = item.expr->toString();
        if (expression.empty()) return false;
        // Use a synthetic lookup key: an expression aliased to a physical
        // column must not inherit that column's table OID/attribute number.
        shape.columns.push_back("\x1f" "expression_" +
                                std::to_string(shape.columns.size()));
        const std::string inferredType =
            literal && !literal->typeName.empty()
                ? ExprHelper::canonicalResultTypeName(ExprHelper::declaredTypeInput(
                    literal->typeName,session.currentDB,&g_engine))
                : ExprHelper::inferParsedResultType(item.expr.get(), typeHints,
                                                  session.currentDB, &g_engine);
        shape.columnTypes.push_back(inferredType);
        std::string outputName = item.alias.empty() ? std::string{} : outputAlias(item.alias);
        if (outputName.empty() && virtualPgClass) {
            const Expr* operand = item.expr.get();
            while (operand) {
                if (const auto* cast = dynamic_cast<const CastExpr*>(operand)) {
                    operand = cast->operand.get();
                } else if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(operand);
                           binary && binary->op == "::") {
                    operand = binary->left.get();
                } else break;
            }
            if (const auto* column = dynamic_cast<const ColumnRefExpr*>(operand))
                outputName = column->column;
        }
        if (outputName.empty()) {
            const auto* call =
                dynamic_cast<const FunctionCallExpr*>(item.expr.get());
            const auto* cast = dynamic_cast<const CastExpr*>(item.expr.get());
            const auto* binary =
                dynamic_cast<const BinaryOpExpr*>(item.expr.get());
            if (call) {
                CatalogManager::QualifiedName callee;
                outputName = CatalogManager::parseQualifiedName(call->funcName, callee, true)
                    ? callee.name : lowerProtocolText(call->funcName);
            } else if (cast || (binary && binary->op == "::") ||
                       (literal && !literal->typeName.empty())) {
                outputName = ExprHelper::projectionLabel(item.expr.get(),
                    [&](const std::string& declaration) {
                        return ExprHelper::declaredTypeInput(declaration,session.currentDB,&g_engine);
                    }).first;
            } else if (const auto* conditional=dynamic_cast<const CaseExpr*>(item.expr.get())) {
                outputName = ExprHelper::projectionLabel(conditional,
                    [&](const std::string& declaration) {
                        return ExprHelper::declaredTypeInput(declaration,session.currentDB,&g_engine);
                    }).first;
            } else if (reference && relation.empty() &&
                       (inferredType == "name" || inferredType == "date" ||
                        inferredType == "timestamp" ||
                        inferredType == "timestamptz") &&
                       (lowerProtocolText(reference->column) == "current_user" ||
                        lowerProtocolText(reference->column) == "session_user" ||
                        lowerProtocolText(reference->column) == "user" ||
                        lowerProtocolText(reference->column) == "current_date" ||
                        lowerProtocolText(reference->column) == "current_timestamp" ||
                        lowerProtocolText(reference->column) == "localtimestamp")) {
                outputName = lowerProtocolText(reference->column);
            } else {
                outputName = "?column?";
            }
        }
        outputNames.push_back(std::move(outputName));
        uint32_t parameterOid = 0;
        if (expression.size() > 1 && expression.front() == '$' &&
            std::all_of(expression.begin() + 1, expression.end(),
                        [](unsigned char ch) { return std::isdigit(ch); })) {
            const unsigned long index = std::stoul(expression.substr(1));
            if (index > 0 && index <= parameterOids.size())
                parameterOid = parameterOids[index - 1];
        }
        directParameterOids.push_back(parameterOid);
        projectionExpressions.push_back(item.expr.get());
    }
    if (shape.columns.empty()) {
        columns.clear();
        return select && !relation.empty() && schema.len() == 0;
    }
    const std::string descriptionSql =
        (virtualPgStatActivity)
            ? "SELECT 1"
            : sql;
    columns = describeProtocolColumns(shape, descriptionSql, session, nullptr, &projectionExpressions);
    for (size_t i = 0; i < columns.size(); ++i) {
        columns[i].name = outputNames[i];
        if (directParameterOids[i] != 0) {
            columns[i].typeOid = directParameterOids[i];
            columns[i].typeSize = protocolTypeSize(columns[i].typeOid, Column{});
        }
    }
    return true;
}

bool describePreparedResult(const ProtocolQuerySyntax& syntax,Session& session,
    std::vector<PgColumnDescription>& columns,const std::vector<uint32_t>& parameterOids = {}) {
    if (!describePreparedResultShape(syntax,session,columns,parameterOids)) return false;
    if (!parameterOids.empty())
        retainProtocolArrayConstructorModifiers(syntax.sql(),session,columns,&parameterOids);
    return true;
}

std::string commandTagFor(const std::string& sql, const std::vector<std::string>& lines,
                          size_t rowCount) {
    std::string keyword = firstSqlKeyword(sql);
    if (keyword == "grant" || keyword == "revoke") {
        const auto tokens = SQLParser::tokenize(sql);
        const bool objectPrivileges = std::any_of(tokens.begin(), tokens.end(),
            [](const auto& token) { return SQLParser::toLower(token) == "on"; });
        if (keyword == "grant") return objectPrivileges ? "GRANT" : "GRANT ROLE";
        return objectPrivileges ? "REVOKE" : "REVOKE ROLE";
    }
    if (startsWithSqlPhrase(sql, "alter default privileges")) return "ALTER DEFAULT PRIVILEGES";
    if (startsWithSqlPhrase(sql, "alter schema")) return "ALTER SCHEMA";
    if (startsWithSqlPhrase(sql, "alter view")) return "ALTER VIEW";
    if (startsWithSqlPhrase(sql, "set constraints")) return "SET CONSTRAINTS";
    if (keyword == "create") {
        SQLParser parser;
        const auto parsed = parser.parseForBinding(sql);
        // Persistence modifiers and trivia do not name the created object.
        if (parsed.isValid() &&
            parsed.stmt->command == SqlCommand::CreateSequence) return "CREATE SEQUENCE";
        const auto* view = parsed.isValid()
            ? dynamic_cast<const CreateViewStmt*>(parsed.stmt.get()) : nullptr;
        // TEMP/TEMPORARY, OR REPLACE and trivia are syntax, not the object
        // named in CommandComplete. Materialized/CTAS tags retain their owner.
        if (view && !view->materialized) return "CREATE VIEW";
    }
    if (startsWithSqlPhrase(sql, "prepare transaction")) {
        return "PREPARE TRANSACTION";
    }
    if (startsWithSqlPhrase(sql, "commit prepared")) {
        return "COMMIT PREPARED";
    }
    if (startsWithSqlPhrase(sql, "rollback prepared")) {
        return "ROLLBACK PREPARED";
    }
    if (keyword == "deallocate" && (startsWithSqlPhrase(sql, "deallocate all") ||
                                    startsWithSqlPhrase(sql, "deallocate prepare all")))
        return "DEALLOCATE ALL";
    if (startsWithSqlPhrase(sql, "discard all")) {
        return "DISCARD ALL";
    }
    if (startsWithSqlPhrase(sql, "discard sequences")) {
        return "DISCARD SEQUENCES";
    }
    if (startsWithSqlPhrase(sql, "discard temp") ||
        startsWithSqlPhrase(sql, "discard temporary")) {
        return "DISCARD TEMP";
    }
    if (startsWithSqlPhrase(sql, "drop materialized view")) {
        return "DROP MATERIALIZED VIEW";
    }
    if (startsWithSqlPhrase(sql, "create unique index")) {
        return "CREATE INDEX";
    }
    if (startsWithSqlPhrase(sql, "create temp table") ||
        startsWithSqlPhrase(sql, "create temporary table")) {
        return "CREATE TABLE";
    }
    if (startsWithSqlPhrase(sql, "create unlogged table")) {
        return "CREATE TABLE";
    }
    if (startsWithSqlPhrase(sql, "create or replace view")) {
        return "CREATE VIEW";
    }
    if (startsWithSqlPhrase(sql, "create or replace function")) {
        return "CREATE FUNCTION";
    }
    if (startsWithSqlPhrase(sql, "create or replace procedure")) {
        return "CREATE PROCEDURE";
    }
    const auto mutationCount = [](const std::string& line,
                                  const std::string& prefix)
        -> std::optional<std::string> {
        if (line.rfind(prefix, 0) != 0) return std::nullopt;
        const size_t begin = prefix.size();
        size_t end = begin;
        while (end < line.size() &&
               std::isdigit(static_cast<unsigned char>(line[end]))) {
            ++end;
        }
        if (end == begin || end >= line.size() || line[end] != ' ')
            return std::nullopt;
        return line.substr(begin, end - begin);
    };
    if (keyword == "insert") {
        for (const auto& line : lines) {
            if (line.rfind("INSERT ", 0) == 0) return line;
            if (line.rfind("INSTEAD OF INSERT trigger executed on view ", 0) == 0) {
                const auto count = line.rfind(" (");
                if (count != std::string::npos) {
                    if (const auto rows = mutationCount(line, line.substr(0, count + 2)))
                        return "INSERT 0 " + *rows;
                }
            }

            // The legacy executor reports successful VALUES/SELECT inserts as
            // "N row(s) inserted". Normalize that output to PostgreSQL's
            // command tag so simple-query clients observe the real count.
            for (const std::string suffix : {" row(s) inserted", " rows inserted",
                                              " row(s) replaced"}) {
                if (line.size() <= suffix.size() ||
                    line.compare(line.size() - suffix.size(), suffix.size(), suffix) != 0) {
                    continue;
                }
                const std::string count = line.substr(0, line.size() - suffix.size());
                if (!count.empty() && std::all_of(count.begin(), count.end(),
                                                  [](unsigned char c) { return std::isdigit(c); })) {
                    return "INSERT 0 " + count;
                }
            }
        }
        return "INSERT 0 0";
    }
    if (keyword == "update") {
        for (const auto& line : lines) {
            if (line.rfind("UPDATE ", 0) == 0) return line;
            if (const auto count = mutationCount(line, "Update done ("))
                return "UPDATE " + *count;
        }
        return "UPDATE 0";
    }
    if (keyword == "delete") {
        for (const auto& line : lines) {
            if (const auto count = mutationCount(line, "Delete done ("))
                return "DELETE " + *count;
        }
        return "DELETE 0";
    }
    if (keyword == "select" || keyword == "table" || keyword == "show" || keyword == "values" || keyword == "with") {
        return (keyword == "show") ? "SHOW" : "SELECT " + std::to_string(rowCount);
    }
    if (keyword == "begin") return "BEGIN";
    if (keyword == "start") return "START TRANSACTION";
    if (keyword == "commit" || keyword == "end") return "COMMIT";
    if (keyword == "rollback" || keyword == "abort") return "ROLLBACK";
    if (keyword == "set") return "SET";
    if (keyword == "truncate") return "TRUNCATE TABLE";
    if (keyword == "lock") return "LOCK TABLE";
    if (keyword == "create" || keyword == "alter" || keyword == "drop") {
        std::vector<std::string> words = splitProtocolFields(trimText(sql));
        if (words.size() >= 2) {
            std::string tag = words[0] + " " + words[1];
            for (char& c : tag) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
            return tag;
        }
    }
    std::string tag = keyword;
    for (char& c : tag) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
    return tag.empty() ? "OK" : tag;
}

namespace {
// Analyze actual WHERE expressions, including on empty inputs. A substring
// from the first WHERE to end-of-statement crosses CTE/derived query scopes
// and mistakes a following LATERAL (...) for an undefined function. Shared
// SQL tokens retain quoted/dollar literals and discard comments; parenthesis
// depth bounds each predicate before its expression AST is inspected.
std::string whereUnknownFunctionError(const std::string& sql,
                                       Session& session) {
    static const char* known[] = {
        "length", "char_length", "character_length", "octet_length",
        "bit_length", "upper", "lower", "initcap", "btrim", "ltrim",
        "rtrim", "reverse", "left", "right", "lpad", "rpad",
        "repeat", "ascii", "chr", "md5", "sha256", "hash",
        "abs", "ceil", "ceiling", "floor", "round", "trunc",
        "sqrt", "exp", "ln", "log", "power", "pow", "sign",
        "width_bucket", "substring", "substr", "translate", "replace",
        "split_part", "concat", "concat_ws", "coalesce", "nullif",
        "greatest", "least", "to_char", "to_date", "to_number",
        "to_timestamp", "date_trunc", "date_bin", "date_part", "extract",
        "age", "justify_days", "justify_hours", "now", "current_date",
        "current_time", "current_timestamp", "random", "mod", "cbrt",
        "sin", "cos", "tan", "asin", "acos", "atan", "atan2", "cot",
        "sind", "cosd", "tand", "asind", "acosd", "atand", "atan2d", "cotd",
        "degrees", "radians", "pi", "sinh", "cosh", "tanh",
        "asinh", "acosh", "atanh", "div", "count", "sum", "avg",
        "min", "max", "string_agg", "array_agg", "bool_and", "bool_or",
        "every", "stddev", "variance", "position", "trim", "overlay",
        "starts_with", "encode", "decode", "format", "uuid", "gen_random_uuid",
        "uuidv4", "uuidv7", "uuid_extract_version", "uuid_extract_timestamp",
        "unnest", "array_lower", "array_upper", "array_length", "cardinality",
        "row_number", "rank", "dense_rank", "ntile", "lag", "lead",
        "first_value", "last_value", "nth_value",
        "pg_notify", "pg_notification_queue_usage", "pg_listening_channels",
        "xml_is_well_formed", "xml_is_well_formed_content",
        "xml_is_well_formed_document", "xml_is_document", "xmlconcat",
        "xmlcomment"
    };
    ExprEvaluator functionResolver;
    functionResolver.setCurrentDB(session.currentDB);
    const auto tokens = SQLParser::tokenize(sql);
    std::vector<int> depths;
    int depth = 0;
    for (const auto& token : tokens) {
        depths.push_back(depth);
        if (token == "(") ++depth;
        else if (token == ")") --depth;
    }
    for (size_t where = 0; where < tokens.size(); ++where) {
        if (SQLParser::toLower(tokens[where]) != "where") continue;
        const int ownerDepth = depths[where];
        size_t end = where + 1;
        for (; end < tokens.size(); ++end) {
            if (depths[end] < ownerDepth ||
                (tokens[end] == ")" && depths[end] == ownerDepth)) break;
            if (depths[end] != ownerDepth) continue;
            const auto word = SQLParser::toLower(tokens[end]);
            if (word == ";" || word == "group" || word == "order" ||
                word == "having" || word == "limit" || word == "offset" ||
                word == "fetch" || word == "for" || word == "window" ||
                word == "union" || word == "intersect" || word == "except" ||
                word == "returning") break;
        }
        std::string predicate = "select 1 where ";
        for (size_t i = where + 1; i < end; ++i) predicate += tokens[i] + " ";
        SQLParser parser;
        const auto parsed = parser.parse(predicate);
        const auto* select = parsed.success
            ? dynamic_cast<const SelectStmt*>(parsed.stmt.get()) : nullptr;
        if (!select || !select->whereClause) continue; // execution owns syntax errors

        const FunctionCallExpr* missing = nullptr;
        std::function<void(const Expr*)> visit = [&](const Expr* expr) {
            if (!expr || missing) return;
            if (const auto* call = dynamic_cast<const FunctionCallExpr*>(expr)) {
                const auto name = SQLParser::toLower(call->funcName);
                bool supported = name == "exists" || name == "in" ||
                    name == "not in" || name == "between" || name == "not between" ||
                    name == "any" || name == "all" ||
                    // An unqualified GROUPING expression belongs to the
                    // grouping binder, including in an aggregate FILTER.
                    (call->schema.empty() && name == "grouping");
                for (const auto* builtin : known) supported |= name == builtin;
                supported |= functionResolver.hasScalarFunction(call);
                if (!supported) { missing = call; return; }
                for (const auto& arg : call->args) visit(arg.get());
                for (const auto& arg : call->namedArgs) visit(arg.value.get());
                visit(call->filter.get());
            } else if (const auto* unary = dynamic_cast<const UnaryOpExpr*>(expr)) {
                visit(unary->operand.get());
            } else if (const auto* binary = dynamic_cast<const BinaryOpExpr*>(expr)) {
                visit(binary->left.get()); visit(binary->right.get());
            } else if (const auto* quantified = dynamic_cast<const QuantifiedComparisonExpr*>(expr)) {
                visit(quantified->left.get()); visit(quantified->right.get());
            } else if (const auto* cast = dynamic_cast<const CastExpr*>(expr)) {
                visit(cast->operand.get());
            } else if (const auto* conditional = dynamic_cast<const CaseExpr*>(expr)) {
                visit(conditional->switchExpr.get());
                for (const auto& arm : conditional->whenClauses) {
                    visit(arm.first.get()); visit(arm.second.get());
                }
                visit(conditional->elseExpr.get());
            } else if (const auto* array = dynamic_cast<const ArrayExpr*>(expr)) {
                for (const auto& element : array->elements) visit(element.get());
            } else if (const auto* row = dynamic_cast<const RowExpr*>(expr)) {
                for (const auto& element : row->elements) visit(element.get());
            }
        };
        visit(select->whereClause.get());
        if (!missing) continue;

        // Preserve the existing first-argument diagnostic for a simple FROM
        // relation, without treating quoted identifiers or literals as names.
        std::string table;
        for (size_t i = where; i-- > 0;) {
            if (depths[i] != ownerDepth) continue;
            const auto word = SQLParser::toLower(tokens[i]);
            if (word == "select" || word == ";") break;
            if ((word == "from" || word == "update") && i + 1 < where) {
                table = tokens[i + 1];
                for (size_t part = i + 2; part + 1 < where && tokens[part] == "."; part += 2)
                    table += "." + tokens[part + 1];
                break;
            }
        }
        std::string type = "unknown";
        const auto* arg = missing->args.empty() ? nullptr
            : dynamic_cast<const ColumnRefExpr*>(missing->args.front().get());
        if (arg && !table.empty() && table != "(") {
            std::string physical;
            try {
                physical = ::resolveTableName(session, table);
            } catch (const DbError& error) {
                if (error.sqlState() != "55000") throw;
                // Analysis needs a materialized view's column types, not
                // permission to scan it. Undefined functions must be rejected
                // before the executor's unpopulated-view access gate.
                CatalogManager::QualifiedName name;
                if (!CatalogManager::parseQualifiedName(table, name, true)) throw;
                std::vector<std::string> schemas;
                if (!name.schema.empty()) schemas.push_back(name.schema);
                else {
                    std::string canonical;
                    if (!parseSessionSearchPath(session.searchPath, schemas, canonical))
                        schemas = {"public"};
                }
                for (const auto& entry : schemas) {
                    const auto schemaName = expandSessionSearchPathEntry(entry, session.username);
                    if (const auto view = g_engine.resolveMaterializedView(
                            session.currentDB, schemaName, name.name)) {
                        physical = view->backingTable;
                        break;
                    }
                }
                if (physical.empty()) throw;
            }
            const TableSchema schema = g_engine.getTableSchema(session.currentDB, physical);
            for (size_t i = 0; i < schema.len(); ++i) {
                if (schema.cols[i].dataName != arg->column) continue;
                const auto dt = SQLParser::toLower(schema.cols[i].dataType);
                if (dt.find("int") != std::string::npos) type = "integer";
                else if (dt.find("varchar") != std::string::npos ||
                         dt.find("character varying") != std::string::npos)
                    type = "character varying";
                else if (dt.find("char") != std::string::npos) type = "character";
                else if (dt.find("text") != std::string::npos) type = "text";
                else if (dt.find("numeric") != std::string::npos ||
                         dt.find("decimal") != std::string::npos) type = "numeric";
                break;
            }
        }
        return "function " + SQLParser::toLower(missing->funcName) +
            "(" + type + ") does not exist";
    }
    return "";
}
}  // namespace

enum class CopyWireDirection { None, FromStdin, ToStdout };

struct CopyColumnFlags {
    bool all = false;
    std::vector<std::string> names;
    std::vector<bool> selected;

    bool contains(size_t index) const {
        return all || (!selected.empty() && selected[index]);
    }
};

enum class CopyVerbosity { Default, Verbose, Silent };

struct CopyWirePlan {
    bool matched = false;
    bool wire = false;
    CopyWireDirection direction = CopyWireDirection::None;
    std::optional<std::string> querySql;
    std::string relation;
    std::string physicalTable;
    bool systemPgType = false;
    std::vector<std::string> requestedColumns;
    std::vector<size_t> columnIndexes;
    bool csv = false;
    bool header = false;
    bool matchHeader = false;
    CopyColumnFlags forceQuote;
    CopyColumnFlags forceNotNull;
    CopyColumnFlags forceNull;
    std::vector<std::string> columnNames;
    char delimiter = '\t';
    char quote = '"';
    char escape = '"';
    std::string nullMarker = "\\N";
    std::optional<std::string> defaultMarker;
    bool ignoreConversionErrors = false;
    uint64_t rejectLimit = 0;
    CopyVerbosity verbosity = CopyVerbosity::Default;
    std::string sqlState;
    std::string error;
};

namespace {

constexpr size_t kMaxCopyRecordBytes = 16 * 1024 * 1024;

struct CopyToken {
    enum class Kind {
        End,
        Word,
        String,
        LeftParen,
        RightParen,
        Comma,
        Dot,
        Equal,
        Sign,
        Star,
        Semicolon,
        Invalid,
    } kind = Kind::End;
    std::string text;
    bool quoted = false;
};

class CopySqlScanner {
public:
    explicit CopySqlScanner(const std::string& sql) : sql_(sql) {}

    CopyToken next() {
        if (held_) {
            CopyToken token = std::move(*held_);
            held_.reset();
            return token;
        }
        if (!skipSpaceAndComments()) {
            return {CopyToken::Kind::Invalid,
                    "unterminated comment in COPY statement", false};
        }
        if (offset_ == sql_.size()) return {};
        const char ch = sql_[offset_++];
        switch (ch) {
            case '(': return {CopyToken::Kind::LeftParen, "(", false};
            case ')': return {CopyToken::Kind::RightParen, ")", false};
            case ',': return {CopyToken::Kind::Comma, ",", false};
            case '.': return {CopyToken::Kind::Dot, ".", false};
            case '=': return {CopyToken::Kind::Equal, "=", false};
            case '+': case '-': return {CopyToken::Kind::Sign, std::string(1, ch), false};
            case '*': return {CopyToken::Kind::Star, "*", false};
            case ';': return {CopyToken::Kind::Semicolon, ";", false};
            case '"': return quotedToken('"', CopyToken::Kind::Word);
            case '\'': return quotedToken('\'', CopyToken::Kind::String);
            default: break;
        }
        if ((ch == 'E' || ch == 'e') && offset_ < sql_.size() && sql_[offset_] == '\'') {
            const size_t begin = offset_ - 1;
            ++offset_;
            const auto literal = quotedToken('\'', CopyToken::Kind::String, true);
            if (literal.kind == CopyToken::Kind::Invalid) return literal;
            const auto tokens = SQLParser::tokenize(sql_.substr(begin, offset_ - begin));
            if (tokens.size() == 1 && !tokens[0].empty() && tokens[0].front() == '\'') {
                CopySqlScanner normalized(tokens[0]);
                return normalized.next();
            }
            return {CopyToken::Kind::Invalid, "invalid COPY escape string", false};
        }
        if (std::isalnum(static_cast<unsigned char>(ch)) || ch == '_' ||
            ch == '$') {
            const size_t begin = offset_ - 1;
            while (offset_ < sql_.size()) {
                const unsigned char current =
                    static_cast<unsigned char>(sql_[offset_]);
                if (!std::isalnum(current) && current != '_' &&
                    current != '$') {
                    break;
                }
                ++offset_;
            }
            std::string text = sql_.substr(begin, offset_ - begin);
            std::transform(text.begin(), text.end(), text.begin(),
                           [](unsigned char value) {
                               return static_cast<char>(std::tolower(value));
                           });
            return {CopyToken::Kind::Word, std::move(text), false};
        }
        return {CopyToken::Kind::Invalid,
                std::string("unexpected character '") + ch +
                    "' in COPY statement",
                false};
    }

    CopyToken peek() {
        CopyToken token = next();
        held_ = token;
        return token;
    }

    // The opening parenthesis has already been consumed. Let the ordinary
    // query lexer protect literals, quoted identifiers, and comments.
    std::optional<std::string> readQuery() {
        const auto protectedBytes = sqlProtectedBytes(sql_);
        size_t depth = 1;
        for (size_t i = offset_; i < sql_.size(); ++i) {
            if (protectedBytes[i]) continue;
            if (sql_[i] == ';') return std::nullopt;
            if (sql_[i] == '(') ++depth;
            if (sql_[i] == ')' && --depth == 0) {
                auto query = sql_.substr(offset_, i - offset_);
                offset_ = i + 1;
                return query;
            }
        }
        return std::nullopt;
    }

private:
    bool skipSpaceAndComments() {
        while (offset_ < sql_.size()) {
            if (std::isspace(static_cast<unsigned char>(sql_[offset_]))) {
                ++offset_;
                continue;
            }
            if (offset_ + 1 < sql_.size() &&
                sql_[offset_] == '-' && sql_[offset_ + 1] == '-') {
                offset_ += 2;
                while (offset_ < sql_.size() && sql_[offset_] != '\n' &&
                       sql_[offset_] != '\r') {
                    ++offset_;
                }
                continue;
            }
            if (offset_ + 1 < sql_.size() &&
                sql_[offset_] == '/' && sql_[offset_ + 1] == '*') {
                offset_ += 2;
                size_t depth = 1;
                while (offset_ < sql_.size() && depth != 0) {
                    if (offset_ + 1 < sql_.size() &&
                        sql_[offset_] == '/' && sql_[offset_ + 1] == '*') {
                        ++depth;
                        offset_ += 2;
                    } else if (offset_ + 1 < sql_.size() &&
                               sql_[offset_] == '*' &&
                               sql_[offset_ + 1] == '/') {
                        --depth;
                        offset_ += 2;
                    } else {
                        ++offset_;
                    }
                }
                if (depth != 0) return false;
                continue;
            }
            break;
        }
        return true;
    }

    CopyToken quotedToken(char quote, CopyToken::Kind kind, bool escaped = false) {
        std::string text;
        while (offset_ < sql_.size()) {
            const char ch = sql_[offset_++];
            if (escaped && ch == '\\' && offset_ < sql_.size()) {
                ++offset_;
                continue;
            }
            if (ch != quote) {
                text.push_back(ch);
                continue;
            }
            if (offset_ < sql_.size() && sql_[offset_] == quote) {
                text.push_back(quote);
                ++offset_;
                continue;
            }
            return {kind, std::move(text), true};
        }
        return {CopyToken::Kind::Invalid,
                quote == '\'' ? "unterminated COPY string literal"
                               : "unterminated quoted COPY identifier",
                false};
    }

    const std::string& sql_;
    size_t offset_ = 0;
    std::optional<CopyToken> held_;
};

bool copyKeyword(const CopyToken& token, const std::string& keyword) {
    return token.kind == CopyToken::Kind::Word && !token.quoted &&
           token.text == keyword;
}

void copyError(CopyWirePlan& plan, std::string sqlState,
               std::string message) {
    plan.sqlState = std::move(sqlState);
    plan.error = std::move(message);
}

void copyUnsupported(CopyWirePlan& plan, const std::string& feature) {
    copyError(plan, "0A000",
              "COPY " + feature + " is not supported by the wire protocol");
}

bool parseCopyOptionValue(CopySqlScanner& scanner, CopyToken& value,
                          CopyWirePlan& plan, bool allowSign) {
    if (scanner.peek().kind == CopyToken::Kind::Equal) (void)scanner.next();
    value = scanner.next();
    if (allowSign && value.kind == CopyToken::Kind::Sign) {
        const auto sign = std::move(value.text);
        value = scanner.next();
        if (value.kind != CopyToken::Kind::Word || value.quoted) {
            copyError(plan, "42601", "COPY REJECT_LIMIT requires a number after the sign");
            return false;
        }
        value.text.insert(0, sign);
    }
    if (value.kind == CopyToken::Kind::Word ||
        value.kind == CopyToken::Kind::String) {
        return true;
    }
    copyError(plan, "42601", "COPY option requires a value");
    return false;
}

bool parseCopyColumns(CopySqlScanner& scanner, std::vector<std::string>& columns, CopyWirePlan& plan) {
    while (true) {
        auto column = scanner.next();
        if (column.kind != CopyToken::Kind::Word) break;
        columns.push_back(std::move(column.text));
        const auto separator = scanner.next().kind;
        if (separator == CopyToken::Kind::RightParen) return true;
        if (separator != CopyToken::Kind::Comma) break;
    }
    copyError(plan, "42601", "malformed COPY column list");
    return false;
}

bool parseCopyTable(CopySqlScanner& scanner, CopyToken token, CopyWirePlan& plan) {
    if (copyKeyword(token, "only")) token = scanner.next();
    if (token.kind != CopyToken::Kind::Word) {
        copyError(plan, "42601", "COPY requires a relation name");
        return false;
    }
    plan.relation = token.quoted ? SQLParser::quoteIdentifier(token.text) : token.text;
    if (scanner.peek().kind == CopyToken::Kind::Dot) {
        (void)scanner.next();
        const CopyToken table = scanner.next();
        if (table.kind != CopyToken::Kind::Word) {
            copyError(plan, "42601", "malformed qualified relation name in COPY");
            return false;
        }
        plan.relation += "." + (table.quoted ? SQLParser::quoteIdentifier(table.text) : table.text);
        if (scanner.peek().kind == CopyToken::Kind::Dot) {
            copyUnsupported(plan, "three-part relation names");
            return false;
        }
    }

    if (scanner.peek().kind == CopyToken::Kind::LeftParen) {
        (void)scanner.next();
        return parseCopyColumns(scanner, plan.requestedColumns, plan);
    }
    return true;
}


CopyWirePlan parseCopyWirePlan(const std::string& sql) {
    CopyWirePlan plan;
    CopySqlScanner scanner(sql);
    CopyToken token = scanner.next();
    if (!copyKeyword(token, "copy")) return plan;
    plan.matched = true;

    token = scanner.next();
    if (copyKeyword(token, "binary")) {
        copyUnsupported(plan, "BINARY");
        return plan;
    }
    if (token.kind == CopyToken::Kind::LeftParen) {
        plan.querySql = scanner.readQuery();
        if (!plan.querySql || skipLeadingSqlTrivia(*plan.querySql) >= plan.querySql->size()) {
            copyError(plan, "42601", "COPY requires a single parenthesized query");
            return plan;
        }
    } else if (!parseCopyTable(scanner, std::move(token), plan)) {
        return plan;
    }

    token = scanner.next();
    if (copyKeyword(token, "freeze")) {
        copyUnsupported(plan, "FREEZE");
        return plan;
    }
    const bool from = copyKeyword(token, "from");
    const bool to = copyKeyword(token, "to");
    if (!from && !to) {
        copyError(plan, "42601", "COPY requires FROM or TO");
        return plan;
    }
    if (plan.querySql && !to) {
        copyError(plan, "42601", "COPY with a query requires TO");
        return plan;
    }
    token = scanner.next();
    if (copyKeyword(token, "program")) {
        copyUnsupported(plan, "PROGRAM");
        return plan;
    }
    if (token.kind == CopyToken::Kind::String) {
        if (plan.querySql) {
            copyUnsupported(plan, "query export to server files");
            return plan;
        }
        // Server-side file COPY remains owned by the SQL executor.  Do not
        // reinterpret it as a wire operation, but fail closed on option
        // syntax that the legacy file executor would otherwise ignore.
        token = scanner.next();
        if (token.kind == CopyToken::Kind::Semicolon) token = scanner.next();
        if (token.kind != CopyToken::Kind::End) {
            copyUnsupported(plan, "server-side file options");
        }
        return plan;
    }
    if (from && copyKeyword(token, "stdin")) {
        plan.direction = CopyWireDirection::FromStdin;
    } else if (to && copyKeyword(token, "stdout")) {
        plan.direction = CopyWireDirection::ToStdout;
    } else if (copyKeyword(token, "stdin") || copyKeyword(token, "stdout")) {
        copyError(plan, "42601", "COPY direction does not match STDIN/STDOUT");
        return plan;
    } else {
        copyError(plan, "42601", "COPY requires a file, PROGRAM, STDIN, or STDOUT");
        return plan;
    }
    plan.wire = true;

    token = scanner.next();
    if (token.kind == CopyToken::Kind::End ||
        token.kind == CopyToken::Kind::Semicolon) {
        if (token.kind == CopyToken::Kind::Semicolon &&
            scanner.next().kind != CopyToken::Kind::End) {
            copyError(plan, "42601", "trailing input after COPY statement");
        }
        return plan;
    }
    if (copyKeyword(token, "where")) {
        copyUnsupported(plan, "WHERE");
        return plan;
    }
    if (copyKeyword(token, "with")) token = scanner.next();
    if (copyKeyword(token, "csv")) {
        plan.csv = true;
        plan.delimiter = ',';
        plan.nullMarker.clear();
        token = scanner.next();
        if (copyKeyword(token, "header")) {
            plan.header = true;
            token = scanner.next();
        }
        if (token.kind == CopyToken::Kind::Semicolon) token = scanner.next();
        if (token.kind != CopyToken::Kind::End) copyUnsupported(plan, "legacy option syntax");
        return plan;
    }
    if (token.kind != CopyToken::Kind::LeftParen) {
        copyUnsupported(plan, "legacy option syntax");
        return plan;
    }

    std::set<std::string> seenOptions;
    while (true) {
        token = scanner.next();
        if (token.kind == CopyToken::Kind::RightParen) break;
        if (token.kind != CopyToken::Kind::Word || token.quoted) {
            copyError(plan, "42601", "malformed COPY option list");
            return plan;
        }
        const std::string option = token.text;
        if (!seenOptions.insert(option).second) {
            copyError(plan, "42601", "COPY option \"" + option +
                                      "\" specified more than once");
            return plan;
        }
        const bool force = option == "force_quote" || option == "force_not_null" || option == "force_null";
        if (option == "binary" || option == "csv" || option == "freeze" ||
            option == "oids" || (option.rfind("force_", 0) == 0 && !force) ||
            (from && option == "force_quote")) {
            copyUnsupported(plan, option);
            return plan;
        }

        CopyToken value;
        if (force) {
            auto& flags = option == "force_quote" ? plan.forceQuote :
                option == "force_null" ? plan.forceNull : plan.forceNotNull;
            const auto list = scanner.next();
            if (list.kind == CopyToken::Kind::Star) flags.all = true;
            else if (list.kind != CopyToken::Kind::LeftParen) {
                copyError(plan, "42601", "COPY " + option + " requires a column list or *");
                return plan;
            } else if (!parseCopyColumns(scanner, flags.names, plan)) return plan;
        } else if (option == "header" && (scanner.peek().kind == CopyToken::Kind::Comma ||
                                          scanner.peek().kind == CopyToken::Kind::RightParen)) {
            plan.header = true;
        } else if (!parseCopyOptionValue(scanner, value, plan, option == "reject_limit")) return plan;
        else if (option == "header") {
            if (lowerAscii(value.text) == "match") {
                if (to) {
                    copyError(plan, "0A000", "COPY TO does not support HEADER MATCH");
                    return plan;
                }
                plan.header = plan.matchHeader = true;
            } else {
                const auto header = parsePostgresBoolean(value.text);
                if (!header) {
                    copyError(plan, "22023", "COPY HEADER requires a boolean value or MATCH");
                    return plan;
                }
                plan.header = *header;
            }
        } else if (option == "format") {
            std::string format = lowerAscii(value.text);
            if (format == "csv") plan.csv = true;
            else if (format != "text") {
                copyUnsupported(plan, "FORMAT " + value.text);
                return plan;
            }
        } else if (option == "delimiter" || option == "quote" || option == "escape") {
            if (value.text.size() != 1 || value.text[0] == '\0' ||
                static_cast<unsigned char>(value.text[0]) >= 0x80) {
                copyError(plan, "0A000", "COPY " + option + " must be one byte");
                return plan;
            }
            if (option == "delimiter" && (value.text[0] == '\n' || value.text[0] == '\r')) {
                copyError(plan, "22023", "COPY delimiter cannot be a newline or carriage return");
                return plan;
            }
            if (option == "delimiter") plan.delimiter = value.text[0];
            else if (option == "quote") plan.quote = value.text[0];
            else plan.escape = value.text[0];
        } else if (option == "null") {
            if (value.text.size() > 1024 ||
                value.text.find('\0') != std::string::npos ||
                value.text.find('\r') != std::string::npos ||
                value.text.find('\n') != std::string::npos) {
                copyError(plan, "22023", "invalid COPY null marker");
                return plan;
            }
            plan.nullMarker = value.text;
        } else if (option == "default") {
            if (to) {
                copyError(plan, "0A000", "COPY DEFAULT requires COPY FROM");
                return plan;
            }
            if (!validUtf8(value.text)) {
                copyError(plan, "22021", "invalid UTF8 in COPY default marker");
                return plan;
            }
            if (value.text.find_first_of("\r\n") != std::string::npos) {
                copyError(plan, "22023", "invalid COPY default marker");
                return plan;
            }
            plan.defaultMarker = std::move(value.text);
        } else if (option == "on_error") {
            const auto action = lowerAscii(value.text);
            if (to || (action != "ignore" && action != "stop")) {
                copyError(plan, "22023", to ? "COPY ON_ERROR cannot be used with COPY TO" :
                    "COPY ON_ERROR requires STOP or IGNORE");
                return plan;
            }
            plan.ignoreConversionErrors = action == "ignore";
        } else if (option == "reject_limit") {
            if (to) {
                copyError(plan, "22023", "COPY REJECT_LIMIT cannot be used with COPY TO");
                return plan;
            }
            const auto limit = parsePostgresIntegerText(value.text, 64);
            if (limit.error == IntegerTextError::OutOfRange) {
                copyError(plan, "22003", "COPY REJECT_LIMIT is out of range for bigint");
                return plan;
            }
            if (limit.error == IntegerTextError::InvalidSyntax) {
                copyError(plan, "22P02", "COPY REJECT_LIMIT requires a positive bigint");
                return plan;
            }
            if (limit.value <= 0) {
                copyError(plan, "22023", "COPY REJECT_LIMIT must be greater than zero");
                return plan;
            }
            plan.rejectLimit = static_cast<uint64_t>(limit.value);
        } else if (option == "log_verbosity") {
            const auto verbosity = lowerAscii(value.text);
            if (verbosity == "verbose") plan.verbosity = CopyVerbosity::Verbose;
            else if (verbosity == "silent") plan.verbosity = CopyVerbosity::Silent;
            else if (verbosity != "default") {
                copyError(plan, "22023", "COPY LOG_VERBOSITY requires DEFAULT, VERBOSE or SILENT");
                return plan;
            }
        } else if (option == "encoding") {
            std::string encoding = lowerAscii(value.text);
            encoding.erase(std::remove_if(
                encoding.begin(), encoding.end(), [](char ch) {
                    return ch == '-' || ch == '_';
                }), encoding.end());
            if (encoding != "utf8" && encoding != "unicode") {
                copyUnsupported(plan, "ENCODING " + value.text);
                return plan;
            }
        } else {
            copyUnsupported(plan, "option " + option);
            return plan;
        }

        token = scanner.next();
        if (token.kind == CopyToken::Kind::RightParen) break;
        if (token.kind != CopyToken::Kind::Comma) {
            copyError(plan, "42601", "malformed COPY option list");
            return plan;
        }
    }
    if (plan.rejectLimit != 0 && !plan.ignoreConversionErrors) {
        copyError(plan, "22023", "COPY REJECT_LIMIT requires ON_ERROR IGNORE");
        return plan;
    }
    if (plan.csv) {
        if (!seenOptions.count("delimiter")) plan.delimiter = ',';
        if (!seenOptions.count("null")) plan.nullMarker.clear();
        if (!seenOptions.count("escape")) plan.escape = plan.quote;
        if (plan.delimiter == plan.quote || plan.nullMarker.find(plan.quote) != std::string::npos) {
            copyError(plan, "22023", "CSV quote character conflicts with the delimiter or null marker");
            return plan;
        }
        if (to && (seenOptions.count("force_null") || seenOptions.count("force_not_null"))) {
            copyError(plan, "22023", "COPY FORCE_NULL and FORCE_NOT_NULL require COPY FROM");
            return plan;
        }
    } else if (seenOptions.count("quote") || seenOptions.count("escape") ||
               seenOptions.count("force_quote") || seenOptions.count("force_null") ||
               seenOptions.count("force_not_null") || (from && seenOptions.count("header"))) {
        copyError(plan, "0A000", "COPY option requires CSV format");
        return plan;
    } else if (plan.delimiter == '\\') {
        copyError(plan, "22023", "COPY text delimiter cannot be a backslash");
        return plan;
    }
    if (plan.nullMarker.find(plan.delimiter) != std::string::npos) {
        copyError(plan, "22023", "COPY null marker cannot contain the delimiter");
        return plan;
    }
    if (plan.defaultMarker &&
        (*plan.defaultMarker == plan.nullMarker || plan.defaultMarker->find(plan.delimiter) != std::string::npos ||
         (plan.csv && plan.defaultMarker->find(plan.quote) != std::string::npos))) {
        copyError(plan, "0A000", "COPY default marker conflicts with NULL, DELIMITER or QUOTE");
        return plan;
    }
    token = scanner.next();
    if (token.kind == CopyToken::Kind::Semicolon) token = scanner.next();
    if (token.kind != CopyToken::Kind::End) {
        copyError(plan, "42601", "trailing input after COPY options");
    }
    return plan;
}

bool validateCopySystemPgType(CopyWirePlan& plan) {
    const auto& descriptor = ownedTypeCatalogDescriptor();
    std::set<size_t> selected;
    for (const auto& requested : plan.requestedColumns) {
        const auto column = std::find_if(descriptor.begin(), descriptor.end(),
            [&](const auto& field) { return field.name == requested; });
        if (column == descriptor.end()) {
            if (system_catalog::unownedColumn("pg_type", descriptor, requested))
                copyUnsupported(plan, "on unimplemented pg_type column \"" + requested + "\"");
            else
                copyError(plan, "42703", "column \"" + requested + "\" does not exist");
            return false;
        }
        const size_t index = static_cast<size_t>(column - descriptor.begin());
        if (!selected.insert(index).second) {
            copyError(plan, "42701", "column \"" + requested + "\" specified more than once");
            return false;
        }
        plan.columnIndexes.push_back(index);
    }
    if (plan.direction == CopyWireDirection::FromStdin) {
        copyUnsupported(plan, "FROM on pg_catalog.pg_type");
        return false;
    }
    if (plan.columnIndexes.empty()) {
        copyUnsupported(plan, "TO with the complete pg_type schema");
        return false;
    }
    for (const size_t index : plan.columnIndexes) {
        if (descriptor[index].type == "regproc") {
            copyUnsupported(plan, "TO on pg_type procedure-reference columns");
            return false;
        }
    }
    return true;
}

bool validateCopyWirePlan(CopyWirePlan& plan, Session& session, TableSchema& table) {
    if (!plan.error.empty() || !plan.wire) return plan.error.empty();
    auto relation = resolveCopyRelation(g_engine, session, plan.relation, resolveTableName);
    plan.systemPgType = relation.systemPgType;
    if (plan.systemPgType) return validateCopySystemPgType(plan);
    plan.physicalTable = std::move(relation.physicalName);
    if (!g_engine.tableExists(session.currentDB, plan.physicalTable)) {
        copyError(plan, "42P01",
                  "relation \"" + plan.relation + "\" does not exist");
        return false;
    }
    table = g_engine.getTableSchema(session.currentDB, plan.physicalTable);
    if (table.partitionType != TableSchema::PartitionType::None) {
        copyUnsupported(plan, "partitioned relations");
        return false;
    }
    if (plan.direction == CopyWireDirection::FromStdin &&
        g_engine.rlsAppliesTo(session.currentDB, plan.physicalTable)) {
        copyUnsupported(plan, "FROM on row-security-enabled relations");
        return false;
    }

    std::set<size_t> selected;
    if (plan.requestedColumns.empty()) {
        for (size_t index = 0; index < table.len(); ++index) {
            if (plan.direction == CopyWireDirection::FromStdin &&
                !table.cols[index].generatedExpr.empty()) {
                continue;
            }
            plan.columnIndexes.push_back(index);
        }
    } else {
        for (const auto& requested : plan.requestedColumns) {
            size_t found = table.len();
            for (size_t index = 0; index < table.len(); ++index) {
                if (table.cols[index].dataName == requested) {
                    found = index;
                    break;
                }
            }
            if (found == table.len()) {
                copyError(plan, "42703",
                          "column \"" + requested + "\" does not exist");
                return false;
            }
            if (!selected.insert(found).second) {
                copyError(plan, "42701",
                          "column \"" + requested + "\" specified more than once");
                return false;
            }
            if (plan.direction == CopyWireDirection::FromStdin &&
                !table.cols[found].generatedExpr.empty()) {
                copyError(plan, "428C9",
                          "cannot copy into generated column \"" + requested + "\"");
                return false;
            }
            plan.columnIndexes.push_back(found);
        }
    }
    if (plan.columnIndexes.empty()) {
        copyUnsupported(plan, "relations without writable/output columns");
        return false;
    }
    if (plan.columnIndexes.size() >
        static_cast<size_t>(std::numeric_limits<uint16_t>::max())) {
        copyError(plan, "54000", "too many columns for COPY protocol response");
        return false;
    }

    std::vector<std::string> columns;
    columns.reserve(plan.columnIndexes.size());
    for (const size_t index : plan.columnIndexes) {
        columns.push_back(table.cols[index].dataName);
    }
    const bool temporary = relation.temporary;
    const auto privilege = plan.direction == CopyWireDirection::FromStdin
        ? StorageEngine::TablePrivilege::Insert
        : StorageEngine::TablePrivilege::Select;
    if (!sessionIsAdmin(session) && !temporary &&
        !g_engine.hasColumnPermission(
            session.currentDB, plan.physicalTable,
            effectiveSessionRole(session), privilege, columns)) {
        copyError(plan, "42501",
                  "permission denied for table " + plan.relation);
        return false;
    }
    if (plan.direction == CopyWireDirection::FromStdin &&
        g_engine.inTransaction() && g_engine.isReadOnly() && !temporary) {
        copyError(plan, "25006",
                  "cannot execute COPY FROM in a read-only transaction");
        return false;
    }
    if (plan.direction == CopyWireDirection::FromStdin) {
        std::vector<StorageEngine::Trigger> before;
        std::vector<StorageEngine::Trigger> after;
        if (!g_engine.tryGetTriggers(session.currentDB, plan.physicalTable,
                                     "before", "insert", before) ||
            !g_engine.tryGetTriggers(session.currentDB, plan.physicalTable,
                                     "after", "insert", after)) {
            copyError(plan, "XX001", "could not read COPY target triggers");
            return false;
        }
        const auto unsupportedStatementTrigger = [](const auto& trigger) {
            return trigger.enabled && !trigger.forEachRow;
        };
        if (std::any_of(before.begin(), before.end(),
                        unsupportedStatementTrigger) ||
            std::any_of(after.begin(), after.end(),
                        unsupportedStatementTrigger)) {
            copyUnsupported(plan, "FROM with statement-level triggers");
            return false;
        }
    }
    return true;
}

bool decodeCopyTextField(const std::string& raw, std::string& value,
                         std::string& error) {
    value.clear();
    value.reserve(raw.size());
    const auto hexDigit = [](char ch) -> int {
        if (ch >= '0' && ch <= '9') return ch - '0';
        if (ch >= 'a' && ch <= 'f') return ch - 'a' + 10;
        if (ch >= 'A' && ch <= 'F') return ch - 'A' + 10;
        return -1;
    };
    for (size_t offset = 0; offset < raw.size(); ++offset) {
        const char ch = raw[offset];
        if (ch != '\\') {
            if (ch == '\0') {
                error = "COPY text data contains a NUL byte";
                return false;
            }
            value.push_back(ch);
            continue;
        }
        if (++offset == raw.size()) {
            error = "unterminated COPY backslash escape";
            return false;
        }
        const char escaped = raw[offset];
        switch (escaped) {
            case 'b': value.push_back('\b'); break;
            case 'f': value.push_back('\f'); break;
            case 'n': value.push_back('\n'); break;
            case 'r': value.push_back('\r'); break;
            case 't': value.push_back('\t'); break;
            case 'v': value.push_back('\v'); break;
            case 'x': {
                int result = 0;
                size_t digits = 0;
                while (digits < 2 && offset + 1 < raw.size()) {
                    const int digit = hexDigit(raw[offset + 1]);
                    if (digit < 0) break;
                    result = result * 16 + digit;
                    ++offset;
                    ++digits;
                }
                if (digits == 0 || result == 0) {
                    error = "invalid COPY hexadecimal escape";
                    return false;
                }
                value.push_back(static_cast<char>(result));
                break;
            }
            default:
                if (escaped >= '0' && escaped <= '7') {
                    int result = escaped - '0';
                    size_t digits = 1;
                    while (digits < 3 && offset + 1 < raw.size() &&
                           raw[offset + 1] >= '0' &&
                           raw[offset + 1] <= '7') {
                        result = result * 8 + (raw[++offset] - '0');
                        ++digits;
                    }
                    if (result == 0 || result > 255) {
                        error = "invalid COPY octal escape";
                        return false;
                    }
                    value.push_back(static_cast<char>(result));
                } else {
                    value.push_back(escaped);
                }
                break;
        }
    }
    if (!validUtf8(value)) {
        error = "invalid byte sequence for encoding UTF8 in COPY data";
        return false;
    }
    return true;
}

struct CopyInputField {
    std::optional<std::string> value;
    bool useDefault = false;
};
using CopyFields = std::vector<CopyInputField>;

bool hasCopyDefaultMarker(const CopyFields& fields) {
    return std::any_of(fields.begin(), fields.end(), [](const auto& field) {
        return field.useDefault;
    });
}

bool decodeCopyTextRecord(
        std::string record, const CopyWirePlan& plan,
        CopyFields& fields,
        std::string& error) {
    if (!record.empty() && record.back() == '\r') record.pop_back();
    std::vector<std::string> rawFields;
    std::string field;
    bool escaped = false;
    for (const char ch : record) {
        if (escaped) {
            field.push_back(ch);
            escaped = false;
            continue;
        }
        if (ch == '\\') {
            field.push_back(ch);
            escaped = true;
            continue;
        }
        if (ch == plan.delimiter) {
            rawFields.push_back(std::move(field));
            field.clear();
            continue;
        }
        if (ch == '\0') {
            error = "COPY text data contains a NUL byte";
            return false;
        }
        field.push_back(ch);
    }
    rawFields.push_back(std::move(field));
    const auto expected = plan.columnIndexes.size();
    const bool shortMarkedRecord = rawFields.size() < expected && plan.defaultMarker &&
        std::find(rawFields.begin(), rawFields.end(), *plan.defaultMarker) != rawFields.end();
    if (rawFields.size() > expected ||
        (rawFields.size() < expected && !shortMarkedRecord && !plan.ignoreConversionErrors)) {
        error = "COPY row has " + std::to_string(rawFields.size()) +
                " fields but expected " +
                std::to_string(plan.columnIndexes.size());
        return false;
    }
    fields.clear();
    fields.reserve(rawFields.size());
    for (const auto& raw : rawFields) {
        if (raw == plan.nullMarker) {
            fields.push_back({std::nullopt});
            continue;
        }
        if (plan.defaultMarker && raw == *plan.defaultMarker) {
            fields.push_back({std::nullopt, true});
            continue;
        }
        std::string decoded;
        if (!decodeCopyTextField(raw, decoded, error)) return false;
        fields.push_back({std::move(decoded)});
    }
    return true;
}

void appendCopyTextField(std::string& encoded, const std::string& value, char delimiter) {
    for (const unsigned char byte : value) {
        switch (byte) {
            case '\b': encoded += "\\b"; break;
            case '\f': encoded += "\\f"; break;
            case '\n': encoded += "\\n"; break;
            case '\r': encoded += "\\r"; break;
            case '\t': encoded += "\\t"; break;
            case '\v': encoded += "\\v"; break;
            case '\\': encoded += "\\\\"; break;
            case 0:
                encoded += "\\000";
                break;
            default:
                if (byte == static_cast<unsigned char>(delimiter)) encoded.push_back('\\');
                encoded.push_back(static_cast<char>(byte));
                break;
        }
    }
}

void appendCopyOutputField(std::string& output, const std::string& value,
        bool isNull, const CopyWirePlan& plan, bool singleColumn, bool forceQuote = false) {
    if (isNull) {
        output += plan.nullMarker;
        return;
    }
    if (!plan.csv) {
        appendCopyTextField(output, value, plan.delimiter);
        return;
    }
    if (!forceQuote && value != plan.nullMarker && !(singleColumn && value == "\\.") &&
        std::none_of(value.begin(), value.end(), [&](char ch) {
            return ch == plan.delimiter || ch == plan.quote || ch == '\r' || ch == '\n';
        })) {
        output += value;
        return;
    }
    output.push_back(plan.quote);
    for (char ch : value) {
        if (ch == plan.quote || ch == plan.escape) output.push_back(plan.escape);
        output.push_back(ch);
    }
    output.push_back(plan.quote);
}

bool bindCopyColumnOptions(CopyWirePlan& plan, const TableSchema& table,
        const PreparedQueryCursor* cursor) {
    const bool outputHeader = plan.header && plan.direction == CopyWireDirection::ToStdout;
    if (!outputHeader && !plan.matchHeader && plan.forceQuote.names.empty() &&
        plan.forceNotNull.names.empty() && plan.forceNull.names.empty()) return true;
    const auto& types = ownedTypeCatalogDescriptor();
    if (cursor) {
        for (const auto& column : cursor->descriptor()) plan.columnNames.push_back(column.name);
    } else {
        for (const auto index : plan.columnIndexes)
            plan.columnNames.push_back(plan.systemPgType ? types[index].name : table.cols[index].dataName);
    }
    const auto bindFlags = [&](CopyColumnFlags& flags, const std::string& option) {
        if (flags.names.empty()) return true;
        flags.selected.resize(plan.columnNames.size());
        for (const auto& column : flags.names) {
            const auto selected = std::find(plan.columnNames.begin(), plan.columnNames.end(), column);
            if (selected == plan.columnNames.end()) {
                bool exists = false;
                if (plan.systemPgType) {
                    exists = std::any_of(types.begin(), types.end(), [&](const auto& item) { return item.name == column; });
                } else if (!cursor) {
                    for (size_t i = 0; i < table.len(); ++i) exists |= table.cols[i].dataName == column;
                }
                copyError(plan, exists ? "42P10" : "42703", "COPY " + option + " column \"" + column + "\" is not selected");
                return false;
            }
            const auto index = static_cast<size_t>(selected - plan.columnNames.begin());
            if (flags.selected[index]) {
                copyError(plan, "42701", "COPY " + option + " column \"" + column + "\" specified more than once");
                return false;
            }
            flags.selected[index] = true;
        }
        return true;
    };
    return bindFlags(plan.forceQuote, "FORCE_QUOTE") &&
           bindFlags(plan.forceNotNull, "FORCE_NOT_NULL") && bindFlags(plan.forceNull, "FORCE_NULL");
}

// Decode CSV records independently of CopyData boundaries. A pending quote,
// escape or carriage return may need the first byte of the next payload.
class CopyCsvInput {
public:
    explicit CopyCsvInput(const CopyWirePlan& plan) : plan_(plan), header_(plan.header) {
        fields_.reserve(plan.columnIndexes.size());
    }

    template<class Insert>
    void consume(const std::vector<uint8_t>& bytes, Insert&& insert) {
        for (const char ch : bytes) {
            if (pendingCr_) {
                pendingCr_ = false;
                endLine(ch == '\n' ? Eol::CrLf : Eol::Cr, insert);
                if (ch == '\n') continue;
            }
            if (pendingEscape_) {
                pendingEscape_ = false;
                if (ch == plan_.quote || ch == plan_.escape) {
                    countByte();
                    field_.push_back(ch);
                    continue;
                }
                settleEscape();
            }
            if (!inQuote_ && ch == '\n') {
                endLine(Eol::Lf, insert);
                continue;
            }
            if (!inQuote_ && ch == '\r') {
                pendingCr_ = true;
                continue;
            }

            if (plan_.verbosity == CopyVerbosity::Verbose && inQuote_ &&
                ch == (eol_ == Eol::Lf ? '\n' : '\r')) {
                ++lineNumber_;
            }
            countByte();
            if (inQuote_ && ch == plan_.escape) {
                pendingEscape_ = true;
            } else if (ch == plan_.quote) {
                inQuote_ = !inQuote_;
                quoted_ = true;
            } else if (!inQuote_ && ch == plan_.delimiter) {
                endField();
            } else {
                field_.push_back(ch);
            }
        }
    }

    template<class Insert>
    void finish(Insert&& insert) {
        if (pendingCr_) {
            endLine(Eol::Cr, insert);
        } else {
            if (pendingEscape_) settleEscape();
            if (inQuote_ && (!header_ || plan_.matchHeader))
                throw DbError("22P04", "unterminated CSV quoted field");
            if (recordBytes_ != 0 || (header_ && plan_.matchHeader)) endRecord(insert);
        }
    }

private:
    enum class Eol { Unknown, Lf, Cr, CrLf };

    void countByte() {
        if (++recordBytes_ > kMaxCopyRecordBytes)
            throw DbError("54000", "COPY input row exceeds 16 MiB limit");
    }

    void settleEscape() {
        if (plan_.escape == plan_.quote) inQuote_ = false;
        else field_.push_back(plan_.escape);
    }

    void endField() {
        if (!validUtf8(field_)) throw DbError("22021", "invalid byte sequence for encoding UTF8 in CSV data");
        if (!header_ || plan_.matchHeader) {
            const size_t index = fields_.size();
            if (index == plan_.columnIndexes.size())
                throw DbError("22P04", "extra data after last expected CSV column");
            const bool isNull = field_ == plan_.nullMarker &&
                (quoted_ ? (!header_ && plan_.forceNull.contains(index))
                         : (header_ || !plan_.forceNotNull.contains(index)));
            if (isNull) fields_.push_back({std::nullopt});
            else if (!header_ && !quoted_ && plan_.defaultMarker && field_ == *plan_.defaultMarker)
                fields_.push_back({std::nullopt, true});
            else fields_.push_back({std::move(field_)});
        }
        field_.clear();
        quoted_ = false;
    }

    template<class Insert>
    void endLine(Eol eol, Insert& insert) {
        if (eol_ != Eol::Unknown && eol_ != eol)
            throw DbError("22P04", "inconsistent line endings in CSV data");
        eol_ = eol;
        endRecord(insert);
    }

    template<class Insert>
    void endRecord(Insert& insert) {
        endField();
        if (!header_ || plan_.matchHeader) {
            if (fields_.size() != plan_.columnIndexes.size() &&
                (header_ || (!plan_.ignoreConversionErrors &&
                    (!plan_.defaultMarker || !hasCopyDefaultMarker(fields_))))) {
                throw DbError("22P04", "missing data for expected CSV column");
            }
        }
        if (header_ && plan_.matchHeader &&
            !std::equal(fields_.begin(), fields_.end(), plan_.columnNames.begin(),
                [](const auto& field, const auto& column) { return field.value == column; }))
            throw DbError("22P04", "CSV header does not match selected column names");
        ++lineNumber_;
        if (!header_) insert(fields_, lineNumber_);
        header_ = false;
        fields_.clear();
        recordBytes_ = 0;
    }

    const CopyWirePlan& plan_;
    bool header_;
    bool inQuote_ = false;
    bool quoted_ = false;
    bool pendingEscape_ = false;
    bool pendingCr_ = false;
    size_t recordBytes_ = 0;
    uint64_t lineNumber_ = 0;
    Eol eol_ = Eol::Unknown;
    CopyFields fields_;
    std::string field_;
};

struct CopyStreamResult {
    bool transportOk = true;
    bool success = false;
    bool syncConsumed = false;
    bool errorSent = false;
    size_t rows = 0;
    uint64_t rejectedRows = 0;
    std::string sqlState;
    std::string error;
};

std::string copyInputPreview(const std::string& value) {
    constexpr size_t maxBytes = 100;
    if (value.size() <= maxBytes) return value;
    size_t end = maxBytes;
    while ((static_cast<unsigned char>(value[end]) & 0xc0) == 0x80) --end;
    return value.substr(0, end) + "...";
}

class CopyInterruptGuard {
public:
    explicit CopyInterruptGuard(
        Session& session,
        std::chrono::steady_clock::time_point deadline =
            std::chrono::steady_clock::time_point::max())
        : session_(session), state_(session.interruptState) {
        dbms::setCurrentSession(&session_);
        g_engine.setRLSUser(effectiveSessionRole(session_));
        state_->cancelRequested.store(false, std::memory_order_release);
        state_->timeoutRequested.store(false, std::memory_order_release);
        state_->queryActive.store(true, std::memory_order_release);
        dbms::setCurrentQueryInterruptState(state_);
        g_engine.getLockManager().setInterruptHandler([state = state_]() {
            if (state->terminateRequested.load(std::memory_order_acquire)) {
                throw DbError(
                    "57P01",
                    "terminating connection due to administrator command");
            }
            if (state->cancelRequested.load(std::memory_order_acquire)) {
                if (state->timeoutRequested.load(std::memory_order_acquire)) {
                    throw DbError(
                        "57014",
                        "canceling statement due to statement timeout");
                }
                throw DbError("57014", "canceling COPY due to user request");
            }
        });
        if (deadline != std::chrono::steady_clock::time_point::max()) {
            timeoutThread_ = std::thread([this, deadline]() {
                std::unique_lock<std::mutex> lock(timeoutMutex_);
                const bool completed = timeoutCv_.wait_until(
                    lock, deadline, [this]() { return complete_; });
                if (!completed && state_->queryActive.load(
                                      std::memory_order_acquire)) {
                    state_->timeoutRequested.store(
                        true, std::memory_order_release);
                    state_->cancelRequested.store(
                        true, std::memory_order_release);
                }
            });
        }
    }

    ~CopyInterruptGuard() {
        stopTimer();
        g_engine.getLockManager().clearInterruptHandler();
        dbms::setCurrentQueryInterruptState(nullptr);
        state_->queryActive.store(false, std::memory_order_release);
        state_->cancelRequested.store(false, std::memory_order_release);
        state_->timeoutRequested.store(false, std::memory_order_release);
    }

    void suspendForCleanup() {
        stopTimer();
        state_->queryActive.store(false, std::memory_order_release);
        state_->cancelRequested.store(false, std::memory_order_release);
        state_->timeoutRequested.store(false, std::memory_order_release);
    }

private:
    void stopTimer() {
        {
            std::lock_guard<std::mutex> lock(timeoutMutex_);
            complete_ = true;
        }
        timeoutCv_.notify_all();
        if (timeoutThread_.joinable()) timeoutThread_.join();
    }

    Session& session_;
    std::shared_ptr<SessionInterruptState> state_;
    std::mutex timeoutMutex_;
    std::condition_variable timeoutCv_;
    bool complete_ = false;
    std::thread timeoutThread_;
};

CopyStreamResult receiveCopyIn(PostgresProtocol& protocol,
                               const CopyWirePlan& plan,
                               Session& session,
                               const std::function<bool()>& abortBeforeError,
                               std::chrono::steady_clock::time_point deadline,
                               CopyInterruptGuard& interruptGuard,
                               const TableSchema& table) {
    CopyStreamResult result;
    std::string pending;
    std::optional<CopyCsvInput> csv;
    if (plan.csv) csv.emplace(plan);
    std::vector<StorageEngine::CopyInputOrder::Field> copyColumns;
    copyColumns.reserve(plan.columnIndexes.size());
    bool hasNumericInput = false;
    for (const size_t index : plan.columnIndexes) {
        const Column& column = table.cols[index];
        hasNumericInput |= column.dataType == "numeric";
        const uint32_t oid = column.isArray ? 0 : mapBuiltinTypeNameToOid(column.dataType);
        const unsigned bits = oid == 21 ? 16 : oid == 23 ? 32 : oid == 20 ? 64 : 0;
        copyColumns.push_back({index, bits});
    }
    const bool hasDomains = std::any_of(table.cols.begin(), table.cols.end(),
        [](const auto& column) { return !column.domainName.empty(); });
    std::map<size_t, std::string> copyTableChecks;
    // beginCopyBoundary installed one savepoint for the entire stream.
    // Conversion rejects return OK before inserting a tuple. Every other
    // insertion failure aborts COPY, so a per-row savepoint would only
    // copy the growing set of transaction locks for each successive row.
    StorageEngine::InsertBatchSchema batchSchema(/*statementHandlesFailure=*/true);
    const auto checkCopyInterrupt = [&]() {
        if (deadline != std::chrono::steady_clock::time_point::max() &&
            std::chrono::steady_clock::now() >= deadline) {
            throw DbError(
                "57014",
                "canceling statement due to statement timeout");
        }
        dbms::checkForQueryInterrupt();
    };

    const auto fail = [&](std::string state, std::string message) {
        if (!result.error.empty()) return;
        result.sqlState = std::move(state);
        result.error = std::move(message);
        // Interrupt cleanup itself must be allowed to release the failed
        // statement's locks and undo state.
        session.interruptState->timeoutRequested.store(
            false, std::memory_order_release);
        session.interruptState->cancelRequested.store(
            false, std::memory_order_release);
        interruptGuard.suspendForCleanup();
        // The frontend may stop sending CopyData as soon as it sees this
        // error. Release aborted transaction resources before responding,
        // not after waiting for CopyDone or Sync from that frontend.
        if (!abortBeforeError()) {
            protocol.sendNoticeResponse(
                "COPY transaction cleanup could not be completed",
                "WARNING", "XX000");
        }
        result.errorSent = protocol.sendErrorResponse(
            "ERROR", result.sqlState, result.error);
        if (!result.errorSent) result.transportOk = false;
        pending.clear();
    };
    const auto insertFields = [&](CopyFields& fields, uint64_t lineNumber) {
        const bool orderedInput = hasDomains || hasNumericInput || plan.ignoreConversionErrors ||
            (plan.defaultMarker && hasCopyDefaultMarker(fields));
        StorageEngine::SqlRow values;
        for (size_t field = 0; field < fields.size(); ++field) {
            const Column& column = table.cols[copyColumns[field].index];
            if (fields[field].useDefault) {
                if (column.defaultValue.empty() && !column.isAutoIncrement)
                    throw DbError("22P04", "COPY default marker used for column \"" + column.dataName +
                        "\" without a default value");
                // An omitted key uses the same expression and conversion as
                // INSERT. A present key with no value still means SQL NULL.
                continue;
            }
            auto value = std::move(fields[field].value);
            const unsigned bits = copyColumns[field].integerBits;
            if (!orderedInput && value && bits != 0) {
                const auto parsed = parsePostgresIntegerText(*value, bits);
                if (parsed.error == IntegerTextError::InvalidSyntax) {
                    throw DbError("22P02", "invalid input syntax for type " +
                        column.dataType + ": \"" + *value + "\"");
                }
                if (parsed.error == IntegerTextError::OutOfRange) {
                    throw DbError("22003", "value out of range for type " +
                        column.dataType + ": \"" + *value + "\"");
                }
                *value = std::to_string(parsed.value);
            }
            values[column.dataName] = std::move(value);
        }
        // COPY FROM accepts explicit identity values, including for ALWAYS.
        // Omitted keys still invoke the target column's generator.
        std::optional<size_t> rejectedField;
        const StorageEngine::CopyInputOrder order{copyColumns, fields.size(),
            plan.ignoreConversionErrors ? &rejectedField : nullptr,
            hasDomains ? &copyTableChecks : nullptr};
        const auto sendRejectedNotice = [&] {
            if (!rejectedField || plan.verbosity != CopyVerbosity::Verbose) return;
            const auto& column = table.cols[copyColumns[*rejectedField].index].dataName;
            const auto& value = values.at(column);
            if (!protocol.sendNoticeResponse(
                    "skipping row due to data type incompatibility at line " +
                    std::to_string(lineNumber) + " for column \"" + column + "\": " +
                    (value ? "\"" + copyInputPreview(*value) + "\"" : "null input"))) {
                result.transportOk = false;
                throw DbError("08006", "could not send COPY notice");
            }
        };
        DBStatus status;
        try {
            status = g_engine.insertRow(
                session.currentDB, plan.physicalTable, values, nullptr,
                StorageEngine::IdentityOverride::System, nullptr, false, nullptr, nullptr,
                orderedInput ? &order : nullptr, nullptr, &batchSchema);
        } catch (...) {
            sendRejectedNotice();
            throw;
        }
        sendRejectedNotice();
        if (status != DBStatus::OK) {
            throw DbError(sqlstateForDBStatus(status),
                "COPY FROM failed while inserting row " + std::to_string(result.rows + 1));
        }
        if (rejectedField) {
            ++result.rejectedRows;
            if (plan.rejectLimit != 0 && result.rejectedRows > plan.rejectLimit) {
                throw DbError("22P02", "skipped more than REJECT_LIMIT (" +
                    std::to_string(plan.rejectLimit) + ") rows due to data type incompatibility");
            }
            return;
        }
        if (!batchSchema.rowSuppressed()) ++result.rows;
    };
    const auto handleInput = [&](auto&& read) {
        try {
            checkCopyInterrupt();
            read();
        } catch (const DbError& error) {
            fail(error.sqlState(), error.message());
        } catch (const std::exception& error) {
            fail("XX000", error.what());
        }
    };
    uint64_t textLineNumber = 0;
    const auto insertRecord = [&](std::string record) {
        handleInput([&] {
            CopyFields fields;
            std::string decodeError;
            if (!decodeCopyTextRecord(std::move(record), plan, fields, decodeError))
                throw DbError("22P04", std::move(decodeError));
            insertFields(fields, ++textLineNumber);
        });
    };
    const auto insertCsv = [&](CopyFields& fields, uint64_t lineNumber) {
        checkCopyInterrupt();
        insertFields(fields, lineNumber);
    };

    while (result.transportOk) {
        PgFrontendMessage message;
        std::string protocolError;
        bool partialMessage = false;
        const auto interrupt = session.interruptState;
        const ProtocolMessageReadResult readResult =
            protocol.readMessageUntil(
                message, protocolError, deadline,
                [interrupt]() {
                    return interrupt->terminateRequested.load(
                               std::memory_order_acquire) ||
                           interrupt->cancelRequested.load(
                               std::memory_order_acquire);
                },
                partialMessage);
        if (readResult != ProtocolMessageReadResult::Complete) {
            if (readResult == ProtocolMessageReadResult::TimedOut ||
                readResult == ProtocolMessageReadResult::Interrupted) {
                const bool terminated = interrupt->terminateRequested.load(
                    std::memory_order_acquire);
                const bool timedOut =
                    readResult == ProtocolMessageReadResult::TimedOut ||
                    interrupt->timeoutRequested.load(
                        std::memory_order_acquire) ||
                    (deadline != std::chrono::steady_clock::time_point::max() &&
                     std::chrono::steady_clock::now() >= deadline);
                fail(terminated ? "57P01" : "57014",
                     terminated
                         ? "terminating connection due to administrator command"
                         : timedOut
                             ? "canceling statement due to statement timeout"
                             : "canceling COPY due to user request");
                // Consumed a prefix of the frontend frame; after reporting the
                // timeout/cancel, close instead of misreading its remainder
                // as a new PostgreSQL message.
                if (partialMessage) result.transportOk = false;
                return result;
            }
            result.transportOk = false;
            result.error = protocolError;
            return result;
        }
        if (message.type == 'd') {
            if (!result.error.empty()) continue;
            if (csv) {
                handleInput([&] { csv->consume(message.payload, insertCsv); });
                continue;
            }
            for (const uint8_t byte : message.payload) {
                if (!result.error.empty()) break;
                if (byte == '\n') {
                    insertRecord(std::move(pending));
                    pending.clear();
                    continue;
                }
                if (pending.size() == kMaxCopyRecordBytes) {
                    fail("54000", "COPY input row exceeds 16 MiB limit");
                    break;
                }
                pending.push_back(static_cast<char>(byte));
            }
            continue;
        }
        if (message.type == 'c') {
            if (!message.payload.empty()) {
                fail("08P01", "malformed CopyDone message");
            } else if (result.error.empty() && csv) {
                handleInput([&] { csv->finish(insertCsv); });
            } else if (result.error.empty() && !pending.empty()) {
                insertRecord(std::move(pending));
            }
            result.success = result.error.empty();
            return result;
        }
        if (message.type == 'f') {
            size_t offset = 0;
            std::string reason;
            if (!PostgresProtocol::readCString(
                    message.payload, offset, reason) ||
                offset != message.payload.size()) {
                fail("08P01", "malformed CopyFail message");
            } else {
                fail("57014", "COPY from stdin failed: " + reason);
            }
            return result;
        }
        if (message.type == 'S') {
            if (!message.payload.empty()) {
                fail("08P01", "malformed Sync message during COPY");
            } else if (result.error.empty()) {
                fail("08P01", "Sync received before CopyDone or CopyFail");
            }
            result.syncConsumed = true;
            return result;
        }
        if (message.type == 'H' && message.payload.empty()) continue;
        if (message.type == 'X') {
            result.transportOk = false;
            result.error = "client terminated connection during COPY";
            return result;
        }
        fail("08P01", "unexpected frontend message during COPY FROM");
    }
    return result;
}

CopyStreamResult sendCopyOut(PostgresProtocol& protocol,
                             const CopyWirePlan& plan,
                             Session& session,
                             std::chrono::steady_clock::time_point deadline,
                             const TableSchema& table,
                             PreparedQueryCursor* queryCursor) {
    CopyStreamResult result;
    const auto checkCopyInterrupt = [&]() {
        if (deadline != std::chrono::steady_clock::time_point::max() &&
            std::chrono::steady_clock::now() >= deadline) {
            throw DbError(
                "57014",
                "canceling statement due to statement timeout");
        }
        dbms::checkForQueryInterrupt();
    };
    const auto sendRecord = [&](std::string& output, bool header = false) {
        output.push_back('\n');
        if (output.size() > kMaxCopyRecordBytes) {
            result.sqlState = "54000";
            result.error = "COPY output row exceeds 16 MiB limit";
            return;
        }
        const auto interrupt = session.interruptState;
        const ProtocolMessageWriteResult writeResult = protocol.sendCopyDataUntil(
            output, deadline, [interrupt]() {
                return interrupt->terminateRequested.load(std::memory_order_acquire) ||
                       interrupt->cancelRequested.load(std::memory_order_acquire);
            });
        if (writeResult != ProtocolMessageWriteResult::Complete) {
            if (writeResult == ProtocolMessageWriteResult::TimedOut ||
                interrupt->timeoutRequested.load(std::memory_order_acquire)) {
                result.sqlState = "57014";
                result.error = "canceling statement due to statement timeout";
            } else if (writeResult == ProtocolMessageWriteResult::Interrupted) {
                const bool terminated = interrupt->terminateRequested.load(std::memory_order_acquire);
                result.sqlState = terminated ? "57P01" : "57014";
                result.error = terminated ? "terminating connection due to administrator command"
                                          : "canceling COPY due to user request";
            }
            result.transportOk = false;
            return;
        }
        if (!header) ++result.rows;
    };
    const size_t width = queryCursor ? queryCursor->descriptor().size() : plan.columnIndexes.size();
    const auto appendField = [&](std::string& output, size_t index, const std::string& value, bool isNull) {
        if (index != 0) output.push_back(plan.delimiter);
        appendCopyOutputField(output, value, isNull, plan, width == 1,
            plan.forceQuote.contains(index));
    };
    try {
        std::string output;
        if (plan.header) {
            checkCopyInterrupt();
            for (size_t i = 0; i < plan.columnNames.size(); ++i) {
                if (i != 0) output.push_back(plan.delimiter);
                appendCopyOutputField(output, plan.columnNames[i], false, plan, width == 1);
            }
            sendRecord(output, true);
            if (!result.transportOk || !result.error.empty()) return result;
        }
        if (queryCursor) {
            const auto& columns = queryCursor->descriptor();
            std::vector<ExprValue> row;
            while (result.transportOk && result.error.empty() && queryCursor->next(row)) {
                checkCopyInterrupt();
                output.clear();
                for (size_t i = 0; i < columns.size(); ++i) {
                    auto& cell = row[i];
                    if (!cell.isNull) {
                        if (columns[i].typeOid == 1184) {
                            cell.value = renderProtocolTimestamptzText(cell.value, session);
                        } else if (const char* geometry = geometryTypeNameForOid(columns[i].typeOid)) {
                            std::string text;
                            if (!normalizeGeometryText(cell.value, geometry, text, true))
                                throw DbError("XX000", "COPY query produced an invalid geometry value");
                            cell.value = std::move(text);
                        }
                    }
                    appendField(output, i, cell.value, cell.isNull);
                }
                sendRecord(output);
            }
            queryCursor->close();
        } else if (plan.systemPgType) {
            const auto metadata = g_engine.catalogService().metadataSnapshot(session.currentDB, false);
            for (const auto& row : metadata.types) {
                if (!result.transportOk || !result.error.empty()) break;
                checkCopyInterrupt();
                const auto cells = ownedTypeCatalogCells(row);
                output.clear();
                for (size_t selected = 0; selected < plan.columnIndexes.size(); ++selected) {
                    const auto& cell = cells[plan.columnIndexes[selected]];
                    appendField(output, selected, cell.value, cell.isNull);
                }
                sendRecord(output);
            }
        } else if (!g_engine.forEachVisibleRow(
            session.currentDB, plan.physicalTable, "SELECT",
            [&](uint32_t pageId, uint16_t slotId, const char* data,
                size_t length) {
                if (!result.transportOk || !result.error.empty()) return;
                checkCopyInterrupt();
                const int64_t rid = StorageEngine::encodeRid(pageId, slotId);
                StorageEngine::bindNullRow(
                    &g_engine, session.currentDB, plan.physicalTable, rid,
                    table.len());
                struct NullBindingGuard {
                    ~NullBindingGuard() { StorageEngine::unbindNullRow(); }
                } nullBindingGuard;
                const std::string row(data, length);
                output.clear();
                for (size_t selected = 0;
                     selected < plan.columnIndexes.size(); ++selected) {
                    const size_t column = plan.columnIndexes[selected];
                    bool isNull = false;
                    std::string value = g_engine.extractColumnValue(
                        row, table, column, session.currentDB, true, &isNull);
                    if(!isNull && table.cols[column].generatedKind!='v' &&
                       dbms::stored_regtype_detail::columnType(table.cols[column].dataType)) {
                        const auto catalog=dbms::regtype_detail::metadata(g_engine,session.currentDB);
                        value=dbms::stored_regtype_detail::output(value,table.cols[column].isArray,catalog,&session,table.cols[column].dataType);
                    }
                    appendField(output, selected, value, isNull);
                }
                sendRecord(output);
            }) && result.error.empty() && result.transportOk) {
            result.sqlState = "XX001";
            result.error = "COPY TO could not read the relation";
        }
        if (result.error.empty() && result.transportOk)
            checkCopyInterrupt();
    } catch (const DbError& error) {
        result.sqlState = error.sqlState();
        result.error = error.message();
    } catch (const std::exception& error) {
        result.sqlState = "XX000";
        result.error = error.what();
    }
    if (result.transportOk && result.error.empty()) {
        const auto interrupt = session.interruptState;
        const ProtocolMessageWriteResult writeResult =
            protocol.sendCopyDoneUntil(deadline, [interrupt]() {
                return interrupt->terminateRequested.load(
                           std::memory_order_acquire) ||
                       interrupt->cancelRequested.load(
                           std::memory_order_acquire);
            });
        result.transportOk =
            writeResult == ProtocolMessageWriteResult::Complete;
        result.success = result.transportOk;
        if (!result.transportOk &&
            (writeResult == ProtocolMessageWriteResult::TimedOut ||
             interrupt->timeoutRequested.load(std::memory_order_acquire))) {
            result.sqlState = "57014";
            result.error = "canceling statement due to statement timeout";
        }
    }
    return result;
}

} // namespace

QueryResult executeProtocolQuery(const std::string& sql, Session& session,
                                 int statementTimeoutOverrideMs = -1,
                                 bool emitTimeDeclarationNotices = true,
                                 bool retainOrdinarySourceDeclaration = true,
                                 bool captureTyped = false) {
    QueryResult result;
    ScopedDiagnosticCapture diagnostics([&result](StatementDiagnostic diagnostic) {
        result.notices.push_back(QueryNotice{std::move(diagnostic.severity),
            std::move(diagnostic.sqlState), std::move(diagnostic.message)});
    });
    dbms::clearLastDmlResult();
    // Stored-NULL row bindings must not leak across statements (a sort
    // rebind from the previous statement would poison extraction here).
    dbms::StorageEngine::unbindNullRow();
    std::string trimmed = trimText(sql);
    if (trimmed.empty()) {
        result.commandTag.clear();
        return result;
    }
    if (statementTimeoutOverrideMs == 0) {
        result.error = true;
        result.sqlState = "57014";
        result.errorMessage =
            "canceling statement due to statement timeout";
        return result;
    }

    bool executionError = false;
    std::vector<PgColumnDescription> explainColumns;
    std::vector<PgColumnDescription> ordinarySourceColumns;
    bool structuredError = false;
    bool statementCommitError = false;
    std::string outputText;
    auto start = std::chrono::steady_clock::now();
    StatementInterruptGuard interruptGuard(session.interruptState, g_engine.getLockManager());
    interruptGuard.startTimer(statementTimeoutOverrideMs >= 0
        ? statementTimeoutOverrideMs : session.timeouts.get(TimeoutParameter::Statement));
    {
        std::ostringstream output;
        dbms::ScopedOutputCapture capture(output);
        std::vector<dbms::StatementNotice> statementNotices;
        dbms::ScopedStatementNoticeCapture noticeCapture(statementNotices, output);
        try {
            const ProtocolQuerySyntax syntax(sql);
            const bool sessionSetting = protocolSessionSettingQuery(sql, {}).has_value();
            if (!sessionSetting && emitTimeDeclarationNotices) {
                const auto notices = protocolTemporalPrecisionNotices(syntax, session);
                result.notices.insert(result.notices.end(), notices.begin(), notices.end());
            }
            // Bind EXPLAIN's actual output and inner input types before any
            // analyzed effects; keep this descriptor through execution.
            const bool typedExplain = !sessionSetting && describePreparedExplainResult(syntax, session, explainColumns);
            // Catalog/type analysis can itself throw a structured error.
            // Keep it inside the same protocol exception boundary as execution
            // so a metadata failure never terminates the client connection.
            // A direct INSERT SELECT has a whole-statement metadata consumer
            // in DmlExecutor. Its projection input conversions can precede
            // WHERE name analysis; scanning WHERE in isolation here changes
            // the first error. Identify this grammar by strict AST only, and
            // leave raw WITH envelopes and all other statements unchanged.
            bool typedInsertSelect = false;
            if (SQLParser::classify(sql) == SqlCommand::Insert) {
                const auto& parsed = syntax.parse();
                const auto* insert = parsed.success
                    ? dynamic_cast<const InsertStmt*>(parsed.stmt.get()) : nullptr;
                typedInsertSelect = insert && insert->selectSource;
            }
            if (!sessionSetting && !typedInsertSelect && !typedExplain) {
                const auto functionError = whereUnknownFunctionError(sql, session);
                if (!functionError.empty()) throw DbError("42883", functionError);
            }
            // Retain the same finite computed declaration for Simple Query
            // and genuinely parameter-free portals. The legacy value carrier
            // loses derived computed typmods. Bind before execution effects,
            // and retain the original portal parameter owner after expansion.
            if (!sessionSetting && retainOrdinarySourceDeclaration && !typedExplain) {
                const auto* statement = SQLParser::classify(sql) == SqlCommand::Merge
                    ? syntax.parse().stmt.get() : nullptr;
                if (protocolMergeReturning(statement)) {
                    (void)describePreparedReturningDeclaration(sql, session, statement, ordinarySourceColumns, {});
                } else if (!describeMaintenanceProgress(syntax,ordinarySourceColumns))
                if (!describePreparedPgStatsCatalog(syntax,session,ordinarySourceColumns,{}))
                    if (!describePreparedOwnedCatalog(syntax,session,ordinarySourceColumns,{},true))
                    if (!describePreparedPgSequenceCatalog(syntax,session,ordinarySourceColumns,{}))
                    if (!describePreparedWindowHostResult(syntax, session, ordinarySourceColumns, {}))
                        (void)describePreparedOrdinarySourceResult(syntax, session, ordinarySourceColumns);
            }
            ScopedTypedResultCapture captureTypedScope(captureTyped);
            executionError = execute(sql, session);
        } catch (const dbms::StatementCommitError& e) {
            executionError = true;
            structuredError = true;
            statementCommitError = true;
            result.sqlState = e.sqlState();
            result.errorMessage = e.message();
        } catch (const dbms::DbError& e) {
            executionError = true;
            structuredError = true;
            result.sqlState = e.sqlState();
            result.errorMessage = e.message();
        } catch (const std::exception& e) {
            executionError = true;
            result.errorMessage = e.what();
        } catch (...) {
            executionError = true;
            result.errorMessage = "unhandled executor exception";
        }
        outputText = output.str();
        for (auto& notice : statementNotices) {
            result.notices.push_back(QueryNotice{std::move(notice.severity),
                std::move(notice.sqlState), std::move(notice.message)});
        }
    }
    // Keep the declaration fixed, but preserve the existing post-execution
    // session context used by wire codecs; this is not catalog reanalysis.
    for (auto& column : ordinarySourceColumns) column.moneyLocale = session.lcMonetary;
    dbms::DmlResult structuredDml = dbms::takeLastDmlResult();
    auto end = std::chrono::steady_clock::now();
    double elapsedMs = std::chrono::duration<double, std::milli>(end - start).count();
    if (elapsedMs > g_slowQueryThresholdMs) {
        logSlowQuery(sql, elapsedMs, session.username, session.currentDB);
    }
    dbms::recordSqlStat(sql, elapsedMs, session.currentDB);

    auto lines = outputLines(outputText);
    // Diagnostics use a typed channel. Row bytes are never messages, and
    // multiline diagnostic payloads must not be split into result rows.
    if (executionError || (!lines.empty() && lines.front().rfind("ERROR:", 0) == 0)) {
        result.error = true;
        if (result.errorMessage.empty()) {
            if (lines.empty()) {
                result.errorMessage = "query failed";
            } else {
                // A command can print its success tag before a pre-commit
                // hook rejects the transaction (for example a full NOTIFY
                // queue).  Prefer the explicit error line over earlier
                // informational output instead of exposing the SQL/tag as
                // an XX000 error message.
                const auto errorLine = std::find_if(
                    lines.begin(), lines.end(), [](const std::string& line) {
                        return line.rfind("ERROR:", 0) == 0 ||
                               line.rfind("SQL syntax error:", 0) == 0 ||
                               line.rfind("SQL error:", 0) == 0;
                    });
                std::string msg = errorLine == lines.end()
                    ? lines.front() : *errorLine;
                // Strip the CLI's severity prefix so the wire carries the bare
                // message like PG: "ERROR: x" -> "x", "SQL syntax error: y"
                // -> "y".  substr(6) used to mangle the latter to "ntax error".
                static const char* prefixes[] = { "ERROR:", "SQL syntax error:", "SQL error:" };
                bool stripped = false;
                for (const char* pre : prefixes) {
                    size_t n = std::strlen(pre);
                    if (msg.compare(0, n, pre) == 0) {
                        msg = trimText(msg.substr(n));
                        stripped = true;
                        break;
                    }
                }
                if (!stripped) msg = trimText(msg);
                // PG wording for missing relations: the CLI reports
                // "Table X not exist"; the wire rewrites it to PG's
                // relation "x" does not exist so clients see the same
                // message shape as reference PG.
                if (msg.rfind("Table ", 0) == 0 &&
                    msg.find(" not exist") != std::string::npos) {
                    std::string rel = msg.substr(6, msg.size() - 6 - 10);
                    for (auto& ch : rel)
                        ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
                    msg = "relation \"" + rel + "\" does not exist";
                }
                result.errorMessage = msg;
            }
        }
        std::string embeddedSqlState;
        const size_t stateMarker = result.errorMessage.find("(SQLSTATE ");
        if (stateMarker != std::string::npos &&
            stateMarker + 15 < result.errorMessage.size()) {
            const std::string candidate =
                result.errorMessage.substr(stateMarker + 10, 5);
            const bool valid = std::all_of(
                candidate.begin(), candidate.end(), [](unsigned char c) {
                    return std::isdigit(c) || (c >= 'A' && c <= 'Z');
                });
            if (valid && result.errorMessage[stateMarker + 15] == ')') {
                embeddedSqlState = candidate;
            }
        }
        if (structuredError) {
            // The executor's explicit code takes precedence over all legacy
            // wording heuristics, even if the message happens to match one.
        } else if (!embeddedSqlState.empty()) {
            // Legacy handlers that have not yet migrated to DbError still
            // declare an exact SQLSTATE in their diagnostic. Honor any valid
            // five-character code instead of maintaining an incomplete list.
            result.sqlState = embeddedSqlState;
        } else if (result.errorMessage.find(
                       "aggregate functions are not allowed in GROUP BY") !=
                   std::string::npos) {
            // 42803: grouping column references an aggregate.
            result.sqlState = "42803";
        } else if (result.errorMessage.find("does not exist") !=
                           std::string::npos &&
                       (result.errorMessage.rfind("relation ", 0) == 0 ||
                        result.errorMessage.rfind("table ", 0) == 0)) {
            // 42P01: undefined table/relation reference (SELECT uses
            // "relation", DROP TABLE uses "table").
            result.sqlState = "42P01";
        } else if (result.errorMessage.find("operator is not unique") !=
                       std::string::npos ||
                   result.errorMessage.find("(SQLSTATE 42725)") !=
                       std::string::npos) {
            // 42725: ambiguous operator or function resolution.
            result.sqlState = "42725";
        } else if (result.errorMessage.find("invalid input syntax") != std::string::npos) {
            // 22P02: strict type-coercion failures (checked before the generic
            // "syntax" branch below, which would otherwise also match).
            result.sqlState = "22P02";
        } else if (result.errorMessage.find("syntax") != std::string::npos ||
                   result.errorMessage.find("(SQLSTATE 42601)") !=
                       std::string::npos) {
            result.sqlState = "42601";
        } else if (result.errorMessage.find(
                       "more than one row returned by a subquery used as an expression")
                   != std::string::npos) {
            result.sqlState = "21000";
        } else if (result.errorMessage.find("feature not supported") !=
                       std::string::npos ||
                   result.errorMessage.find("(SQLSTATE 0A000)") !=
                       std::string::npos) {
            // DIV-14: capability gate refusals carry their own SQLSTATE.
            result.sqlState = "0A000";
        } else if (result.errorMessage.find(
                       "unrecognized configuration parameter") !=
                       std::string::npos ||
                   result.errorMessage.find("(SQLSTATE 42704)") !=
                       std::string::npos) {
            // DIV-06/DIV-12: unknown type or parameter errors.
            result.sqlState = "42704";
        } else if (result.errorMessage.find("division by zero") !=
                       std::string::npos ||
                   result.errorMessage.find("(SQLSTATE 22012)") !=
                       std::string::npos) {
            result.sqlState = "22012";
        } else if (result.errorMessage.find("invalid input syntax") !=
                       std::string::npos ||
                   result.errorMessage.find("(SQLSTATE 22P02)") !=
                       std::string::npos) {
            result.sqlState = "22P02";
        } else if (result.errorMessage.find("(SQLSTATE 42883)") !=
                       std::string::npos ||
                   (result.errorMessage.find("function ") !=
                        std::string::npos &&
                    result.errorMessage.find(" does not exist") !=
                        std::string::npos)) {
            // Undefined function (PG 42883).
            result.sqlState = "42883";
        } else if (result.errorMessage.find("(SQLSTATE 25001)") !=
                   std::string::npos) {
            result.sqlState = "25001";
        } else if (result.errorMessage.find("(SQLSTATE 25006)") !=
                   std::string::npos) {
            result.sqlState = "25006";
        } else if (result.errorMessage.find("(SQLSTATE 25P01)") !=
                   std::string::npos) {
            result.sqlState = "25P01";
        } else if (result.errorMessage.find("(SQLSTATE 22023)") !=
                   std::string::npos) {
            result.sqlState = "22023";
        } else if (result.errorMessage.find("(SQLSTATE 22P04)") !=
                   std::string::npos) {
            result.sqlState = "22P04";
        } else if (result.errorMessage.find("(SQLSTATE 23505)") !=
                   std::string::npos) {
            result.sqlState = "23505";
        } else if (result.errorMessage.find("(SQLSTATE 23514)") !=
                   std::string::npos) {
            result.sqlState = "23514";
        } else if (result.errorMessage.find("(SQLSTATE 23503)") !=
                   std::string::npos) {
            result.sqlState = "23503";
        } else if (result.errorMessage.find("(SQLSTATE 23P01)") !=
                   std::string::npos) {
            result.sqlState = "23P01";
        } else if (result.errorMessage.find("(SQLSTATE 54000)") !=
                   std::string::npos) {
            result.sqlState = "54000";
        } else {
            result.sqlState = "XX000";
        }
        if(structuredError && structuredDml.available && structuredDml.runtimeErrorMetadata &&
            (!structuredDml.columns.empty() || SimpleQueryResultScope::active())) {
            result.resultSet=true;
            result.columns=structuredDml.columns;result.columnTypes=structuredDml.columnTypes;
            result.rowDescriptor=structuredDml.rowDescriptor;
            result.typedRows=structuredDml.typedRows;
            result.typedRowDescriptor=structuredDml.typedRowDescriptor;
            if (!structuredDml.metadataOnly) {
                result.rows=structuredDml.rows;result.nulls=structuredDml.nulls;
            }
            result.commandTag.clear();
            result.columnDescriptions=ordinarySourceColumns.empty()
                ? describeProtocolColumns(result,sql,session) : ordinarySourceColumns;
            if (SimpleQueryResultScope::active() ||
                std::any_of(result.rowDescriptor.begin(), result.rowDescriptor.end(), [](const auto& field) {
                    return field.typeMetadata && field.typeMetadata->kind == DatumKind::Array &&
                        field.typeMetadata->actualOid != field.typeMetadata->codecOid;
                }))
                applyBoundProtocolDescriptor(result.columnDescriptions, result.rowDescriptor, session);
        }
        if (statementCommitError && structuredDml.available &&
            !structuredDml.metadataOnly) {
            // PostgreSQL already delivered RETURNING before the implicit
            // commit recheck failed. Keep typed cells/NULLs, suppress the
            // success tag, and emit the error after these rows.
            result.resultSet = true;
            result.columns = structuredDml.columns;
            result.columnTypes = structuredDml.columnTypes;
            result.rowDescriptor = structuredDml.rowDescriptor;
            result.typedRows = structuredDml.typedRows;
            result.typedRowDescriptor = structuredDml.typedRowDescriptor;
            result.rows = structuredDml.rows;
            result.nulls = structuredDml.nulls;
            result.columnDescriptions = describeProtocolColumns(result, sql, session);
            result.commandTag.clear();
        }
        dbms::recordQueryExecution(sql, elapsedMs, session.currentDB, false,
                                  result.rows.size());
        return result;
    }

    // This role comes from the completed actual mutation, never SQL text or
    // the width/cardinality of a possible SELECT/RETURNING rowset. In
    // particular a WITH envelope does not change its primary command's role.
    if (structuredDml.available && structuredDml.commandOnly) {
        result.commandTag = structuredDml.commandTag;
        dbms::recordQueryExecution(sql, elapsedMs, session.currentDB, true, 0);
        return result;
    }

    if (structuredDml.available && !structuredDml.metadataOnly) {
        result.resultSet = true;
        result.columns = structuredDml.columns;
        result.columnTypes = structuredDml.columnTypes;
        result.rowDescriptor = structuredDml.rowDescriptor;
        result.typedRows = std::move(structuredDml.typedRows);
        result.typedRowDescriptor = std::move(structuredDml.typedRowDescriptor);
        result.rows = structuredDml.rows;
        result.nulls = structuredDml.nulls;
        result.columnDescriptions = ordinarySourceColumns.empty()
            ? describeProtocolColumns(result, sql, session,
                result.rowDescriptor.empty() ? nullptr : &result.rowDescriptor)
            : ordinarySourceColumns;
        applyBoundProtocolDescriptor(result.columnDescriptions, result.rowDescriptor, session);
        result.commandTag = structuredDml.commandTag;
        dbms::recordQueryExecution(sql, elapsedMs, session.currentDB, true,
                                   result.rows.size());
        return result;
    }

    const std::string keyword = firstSqlKeyword(sql);
    result.resultSet = keyword == "select" || keyword == "table" || keyword == "show" || keyword == "values" ||
                       keyword == "with" || keyword == "explain";
    if (result.resultSet && !lines.empty()) {
        if (keyword == "explain") {
            result.columns = {"QUERY PLAN"};
            if(!explainColumns.empty()) {
                result.columnTypes={explainColumns.front().typeOid==114?"json":
                    explainColumns.front().typeOid==142?"xml":"text"};
            }
            if(!explainColumns.empty() && explainColumns.front().typeOid==114) {
                // JSON is one complete renderer-produced datum, not several
                // CLI lines mislabeled as independent JSON values.
                std::string document;
                for(const auto& line:lines){if(!document.empty())document+='\n';document+=line;}
                result.rows.push_back({std::move(document)});
            } else for (const auto& line : lines) result.rows.push_back({line});
        } else {
            result.columns = splitProtocolFields(lines.front());
            if (structuredDml.available && structuredDml.metadataOnly) {
                if (!structuredDml.columns.empty())
                    result.columns = structuredDml.columns;
                result.columnTypes = structuredDml.columnTypes;
                result.rowDescriptor = structuredDml.rowDescriptor;
            }
            for (size_t i = 1; i < lines.size(); ++i) {
                // The legacy executor prints one column as the complete line.
                // Splitting it on whitespace corrupts timestamp/time-like
                // values that legitimately contain spaces.
                if (result.columns.size() == 1) {
                    // An all-NULL single-cell row survives as a single
                    // space; the empty string is the NULL representation.
                    std::string cell = lines[i];
                    if (cell == " ") cell.clear();
                    result.rows.push_back({cell});
                }
                else {
                    // The CLI renders cells as "v1 v2 ... " with single
                    // spaces; an empty cell yields a doubled space (or a
                    // leading space when the first cell is NULL).  Split on
                    // single spaces and drop only the trailing artifact so
                    // empty cells survive as empty fields.
                    std::vector<std::string> fields;
                    {
                        // Quote-aware single-space split: a double-quoted
                        // segment (multi-word data cell like "BASE TABLE")
                        // stays one field; empty cells (doubled spaces)
                        // survive as empty fields.
                        const std::string& raw = lines[i];
                        bool inDq = false;
                        std::string field;
                        for (size_t ci = 0; ci < raw.size(); ++ci) {
                            const char c = raw[ci];
                            if (c == 34) { inDq = !inDq; continue; }
                            if (!inDq && c == ' ') {
                                fields.push_back(field);
                                field.clear();
                                continue;
                            }
                            field += c;
                        }
                        fields.push_back(field);
                    }
                    if (!fields.empty() && fields.back().empty() &&
                        fields.size() > result.columns.size())
                        fields.pop_back();
                    fields.resize(result.columns.size());
                    result.rows.push_back(std::move(fields));
                }
            }
        }
        result.columnDescriptions = !explainColumns.empty()
            ? explainColumns : !ordinarySourceColumns.empty()
                ? ordinarySourceColumns : describeProtocolColumns(result, sql, session);
        applyBoundProtocolDescriptor(result.columnDescriptions, result.rowDescriptor, session);
    }
    result.commandTag =
        structuredDml.available && structuredDml.metadataOnly &&
                !structuredDml.commandTag.empty()
            ? structuredDml.commandTag
            : commandTagFor(sql, lines, result.rows.size());
    dbms::recordQueryExecution(sql, elapsedMs, session.currentDB, true,
                               result.rows.size());
    return result;
}

bool isTransactionRecoveryCommand(const std::string& sql) {
    const std::string keyword = firstSqlKeyword(sql);
    // PREPARE TRANSACTION completion is a separate two-phase command and is
    // not a local recovery operation. In particular, do not rewrite
    // COMMIT/ROLLBACK PREPARED as an ordinary COMMIT/ROLLBACK while a backend
    // is in the failed-transaction state.
    if (startsWithSqlPhrase(sql, "commit prepared") ||
        startsWithSqlPhrase(sql, "rollback prepared")) {
        return false;
    }
    return keyword == "commit" || keyword == "end" || keyword == "rollback" ||
           keyword == "abort";
}

// PostgreSQL treats COMMIT in an aborted transaction as a rollback.  Preserve
// the chain option while routing it through the normal rollback executor so
// session-local objects, undo records, WAL and locks are all cleaned up by one
// transaction boundary.
std::string rollbackCommandForAbortedTransaction(const std::string& sql) {
    const size_t start = sqlCommandOffset(sql);
    const std::string statementSql = start == std::string::npos ? sql : sql.substr(start);
    SQLParser parser;
    auto parsed = parser.parse(statementSql);
    const auto* transaction = parsed.success
        ? dynamic_cast<const TransactionStmt*>(parsed.stmt.get()) : nullptr;
    // Parse the complete command before rewriting it. Keyword-prefix
    // matching must not erase an invalid suffix or accept COMMIT PREPARED
    // as an ordinary ending while the connection is failed.
    if (!transaction || (transaction->kind != TransactionStmt::Kind::Commit &&
                         transaction->kind != TransactionStmt::Kind::End)) {
        return statementSql;
    }
    if (!transaction->chainSpecified) return "ROLLBACK";
    return transaction->chain ? "ROLLBACK AND CHAIN" : "ROLLBACK AND NO CHAIN";
}

QueryResult transactionAbortedResult() {
    QueryResult result;
    result.error = true;
    result.sqlState = "25P02";
    result.errorMessage = "current transaction is aborted, commands ignored until end of transaction block";
    return result;
}

std::string messageCString(const PgFrontendMessage& message, size_t offset = 0) {
    std::string value;
    if (!PostgresProtocol::readCString(message.payload, offset, value)) return {};
    return value;
}

bool parseScramAttributes(const std::string& message,
                          std::map<char, std::string>& attributes,
                          bool allowEmptyUser = false) {
    attributes.clear();
    size_t begin = 0;
    while (begin <= message.size()) {
        const size_t end = message.find(',', begin);
        const std::string part = message.substr(begin, end == std::string::npos
                                                          ? std::string::npos
                                                          : end - begin);
        if (part.size() < 2 || part[1] != '=' || part[0] < 'a' || part[0] > 'z' ||
            (part.size() == 2 && !(allowEmptyUser && part[0] == 'n')) ||
            attributes.count(part[0]) != 0) {
            return false;
        }
        attributes.emplace(part[0], part.substr(2));
        if (end == std::string::npos) break;
        begin = end + 1;
    }
    return true;
}

std::string unescapeScramName(const std::string& value) {
    std::string result;
    result.reserve(value.size());
    for (size_t i = 0; i < value.size(); ++i) {
        if (value[i] != '=') {
            result.push_back(value[i]);
            continue;
        }
        if (i + 2 >= value.size()) return {};
        const std::string escape = value.substr(i, 3);
        if (escape == "=2C") result.push_back(',');
        else if (escape == "=3D") result.push_back('=');
        else return {};
        i += 2;
    }
    return result;
}

bool readSaslInitialResponse(const PgFrontendMessage& message,
                             std::string& mechanism, std::string& initialResponse) {
    if (message.type != 'p') return false;
    size_t offset = 0;
    if (!PostgresProtocol::readCString(message.payload, offset, mechanism) ||
        offset + 4 > message.payload.size()) {
        return false;
    }
    const int32_t responseLength = PostgresProtocol::readInt32(message.payload, offset);
    offset += 4;
    if (responseLength < -1 ||
        (responseLength >= 0 &&
         static_cast<size_t>(responseLength) != message.payload.size() - offset)) {
        return false;
    }
    if (responseLength == -1) {
        initialResponse.clear();
    } else {
        initialResponse.assign(reinterpret_cast<const char*>(message.payload.data() + offset),
                               static_cast<size_t>(responseLength));
    }
    return true;
}

std::string randomScramNonceSuffix() {
    std::random_device random;
    return std::to_string(random()) + std::to_string(random());
}

bool authenticateScram(PostgresProtocol& protocol, const std::string& username,
                       const std::string& storedPassword, std::string& error) {
    dbms::scram::Verifier verifier;
    if (!dbms::scram::parseVerifier(storedPassword, verifier)) {
        error = "invalid SCRAM verifier";
        protocol.sendErrorResponse("FATAL", "XX000", error);
        return false;
    }
    if (!protocol.sendAuthenticationSasl({"SCRAM-SHA-256"})) return false;

    PgFrontendMessage initialMessage;
    if (!protocol.readMessage(initialMessage, error)) return false;
    std::string mechanism;
    std::string initialResponse;
    if (!readSaslInitialResponse(initialMessage, mechanism, initialResponse) ||
        mechanism != "SCRAM-SHA-256" || initialResponse.rfind("n,,", 0) != 0) {
        error = "malformed SCRAM client-first message";
        protocol.sendErrorResponse("FATAL", "08P01", error);
        return false;
    }

    const std::string clientFirstBare = initialResponse.substr(3);
    std::map<char, std::string> firstAttributes;
    // libpq leaves the SCRAM username empty. The StartupMessage user has
    // already selected the verifier and the proof covers the original bytes.
    if (!parseScramAttributes(clientFirstBare, firstAttributes, /*allowEmptyUser=*/true) ||
        firstAttributes.count('n') == 0 || firstAttributes.count('r') == 0 ||
        firstAttributes['r'].empty()) {
        error = "malformed SCRAM client-first attributes";
        protocol.sendErrorResponse("FATAL", "08P01", error);
        return false;
    }
    const auto& scramName = firstAttributes.at('n');
    if (!scramName.empty() && unescapeScramName(scramName) != username) {
        error = "SCRAM username does not match startup user";
        protocol.sendErrorResponse("FATAL", "28P01", "password authentication failed");
        return false;
    }
    const std::string clientNonce = firstAttributes['r'];
    if (clientNonce.find(',') != std::string::npos || clientNonce.find('=') != std::string::npos) {
        error = "invalid SCRAM client nonce";
        protocol.sendErrorResponse("FATAL", "08P01", error);
        return false;
    }
    const std::string serverNonce = clientNonce + randomScramNonceSuffix();
    const std::string serverFirst = "r=" + serverNonce + ",s=" +
                                    dbms::scram::base64Encode(verifier.salt) + ",i=" +
                                    std::to_string(verifier.iterations);
    if (!protocol.sendAuthenticationSaslContinue(serverFirst)) return false;

    PgFrontendMessage finalMessage;
    if (!protocol.readMessage(finalMessage, error) || finalMessage.type != 'p') {
        error = "expected SCRAM client-final message";
        protocol.sendErrorResponse("FATAL", "08P01", error);
        return false;
    }
    const std::string clientFinal(reinterpret_cast<const char*>(finalMessage.payload.data()),
                                  finalMessage.payload.size());
    std::map<char, std::string> finalAttributes;
    if (!parseScramAttributes(clientFinal, finalAttributes) ||
        finalAttributes.count('c') == 0 || finalAttributes.count('r') == 0 ||
        finalAttributes.count('p') == 0 || finalAttributes['c'] != "biws" ||
        finalAttributes['r'] != serverNonce || finalAttributes['p'].empty()) {
        error = "malformed SCRAM client-final message";
        protocol.sendErrorResponse("FATAL", "08P01", error);
        return false;
    }
    const size_t proofOffset = clientFinal.rfind(",p=");
    if (proofOffset == std::string::npos) {
        error = "malformed SCRAM proof";
        protocol.sendErrorResponse("FATAL", "08P01", error);
        return false;
    }
    const std::string clientFinalWithoutProof = clientFinal.substr(0, proofOffset);
    const std::string authMessage = clientFirstBare + "," + serverFirst + "," +
                                    clientFinalWithoutProof;
    std::string serverSignature;
    if (!dbms::scram::verifyClientProof(verifier, authMessage, finalAttributes['p'],
                                        serverSignature)) {
        error = "password authentication failed";
        protocol.sendErrorResponse("FATAL", "28P01", error);
        return false;
    }
    return protocol.sendAuthenticationSaslFinal("v=" + serverSignature) &&
           protocol.sendAuthenticationOk();
}

bool readRawExact(int fd, void* destination, size_t length) {
    auto* bytes = static_cast<uint8_t*>(destination);
    size_t received = 0;
    while (received < length) {
        ssize_t n = ::recv(fd, bytes + received, length - received, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        received += static_cast<size_t>(n);
    }
    return true;
}

bool writeRawAll(int fd, const void* data, size_t length) {
    const auto* bytes = static_cast<const uint8_t*>(data);
    size_t written = 0;
    while (written < length) {
        ssize_t n = ::send(fd, bytes + written, length - written, MSG_NOSIGNAL);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        written += static_cast<size_t>(n);
    }
    return true;
}

uint32_t rawUInt32(const uint8_t* bytes) {
    return (static_cast<uint32_t>(bytes[0]) << 24) |
           (static_cast<uint32_t>(bytes[1]) << 16) |
           (static_cast<uint32_t>(bytes[2]) << 8) |
           static_cast<uint32_t>(bytes[3]);
}

// PostgreSQL clients send SSLRequest before the StartupMessage. The server
// must answer on the raw socket before wrapping that same descriptor in TLS.
bool establishClientTransport(int clientFd, TLSServerContext& tlsContext,
                              bool allowPlaintext, SecureSocket& socket,
                              bool& cancelRequest) {
    cancelRequest = false;
    uint8_t header[8]{};
    // MSG_PEEK may return a short prefix when TCP segmentation delivers the
    // startup packet in multiple reads. Keep peeking from offset zero until
    // the complete 8-byte discriminator is available; do not consume it.
    while (true) {
        ssize_t peeked = ::recv(clientFd, header, sizeof(header), MSG_PEEK);
        if (peeked <= 0) return false;
        if (peeked == static_cast<ssize_t>(sizeof(header))) break;
    }
    const uint32_t length = rawUInt32(header);
    const uint32_t code = rawUInt32(header + 4);
    constexpr uint32_t sslRequestCode = 80877103;
    constexpr uint32_t cancelRequestCode = 80877102;

    if (length == 8 && code == sslRequestCode) {
        uint8_t request[8]{};
        if (!readRawExact(clientFd, request, sizeof(request))) return false;
        if (!tlsContext.enabled()) {
            const char response = 'N';
            if (!writeRawAll(clientFd, &response, 1)) return false;
            if (!allowPlaintext) return false;
            socket = SecureSocket(clientFd);
            return true;
        }
        const char response = 'S';
        if (!writeRawAll(clientFd, &response, 1)) return false;
        socket = SecureSocket(clientFd, tlsContext.ctx());
        return socket.handshake();
    }
    if (length == 16 && code == cancelRequestCode) {
        uint8_t request[16]{};
        if (!readRawExact(clientFd, request, sizeof(request))) return false;
        cancelRequest = true;
        (void)cancelBackend(rawUInt32(request + 8), rawUInt32(request + 12));
        return false;
    }
    if (tlsContext.enabled()) return false;
    if (!allowPlaintext) return false;
    socket = SecureSocket(clientFd);
    return true;
}

// Render protocol presentation only. DmlResult/heap row images keep their
// original UTC datums, while RETURNING may bypass Main's SELECT formatter.
std::string renderProtocolTimestamptzText(
    const std::string& value, const Session& session) {
    if (value == "infinity" || value == "-infinity") return value;
    const size_t timeStart = value.find(' ');
    if (timeStart == std::string::npos) return value;
    std::string whole = value, fraction;
    const size_t dot = whole.find('.', timeStart + 1);
    if (dot != std::string::npos) {
        size_t end = dot + 1;
        while (end < whole.size() &&
               std::isdigit(static_cast<unsigned char>(whole[end]))) ++end;
        if (end == dot + 1) return value;
        fraction = whole.substr(dot, end - dot);
        whole.erase(dot, end - dot);
        while (!fraction.empty() && fraction.back() == '0') fraction.pop_back();
        if (fraction == ".") fraction.clear();
    }
    // A zone-less internal TIMESTAMPTZ row image denotes UTC, not the
    // session's local input timezone. Explicit offsets remain authoritative.
    const int64_t utcSeconds = parseTimestampToSeconds(whole);
    if (utcSeconds == 0 || isInfiniteTimestamp(utcSeconds)) return value;
    int offset = session.timezoneOffsetMinutes;
    if (const auto named = dbms::ianaTimezoneOffsetMinutes(session.timeZone, utcSeconds))
        offset = *named;
    std::string rendered = formatTimestampWithTz(utcSeconds, offset);
    // Do not turn a binary-compatible boundary datum into an unsupported
    // civil date merely because presentation crosses the formatter's range.
    if (rendered.empty() || parseTimestampToSeconds(rendered) != utcSeconds)
        return value;
    if (!fraction.empty()) {
        const size_t renderedTime = rendered.find(' ');
        const size_t sign = renderedTime == std::string::npos
            ? std::string::npos : rendered.find_first_of("+-", renderedTime + 1);
        if (sign == std::string::npos) return value;
        rendered.insert(sign, fraction);
    }
    return rendered;
}

static void renderProtocolTimestamptzRows(QueryResult& result, const Session& session) {
    if (!result.resultSet || result.columnDescriptions.size() != result.columns.size())
        return;
    for (size_t rowIndex = 0; rowIndex < result.rows.size(); ++rowIndex) {
        auto& row = result.rows[rowIndex];
        for (size_t i = 0; i < row.size() && i < result.columnDescriptions.size(); ++i) {
            const bool isNull = rowIndex < result.nulls.size() && i < result.nulls[rowIndex].size()
                ? result.nulls[rowIndex][i] : row[i] == "NULL";
            if (!isNull && result.columnDescriptions[i].typeOid == 1184)
                row[i] = renderProtocolTimestamptzText(row[i], session);
        }
    }
}

bool appendResultRow(PostgresProtocol::DataRowBatch& batch, const QueryResult& result, size_t rowIndex) {
    static const std::vector<bool> noNullBitmap;
    const auto& nulls = rowIndex < result.nulls.size() ? result.nulls[rowIndex] : noNullBitmap;
    const auto* typed = result.typedRows && rowIndex < result.typedRows->size()
        ? &result.typedRows->at(rowIndex) : nullptr;
    return batch.append(result.rows[rowIndex], nulls, typed);
}

void sendQueryResult(PostgresProtocol& protocol, const QueryResult& result,
                     char transactionStatus, bool sendReady = true) {
    for (const auto& notice : result.notices) {
        protocol.sendNoticeResponse(notice.message, notice.severity,
                                    notice.sqlState);
    }
    if (!result.error && result.commandTag.empty() && !result.resultSet) {
        protocol.sendEmptyQueryResponse();
        if (sendReady) protocol.sendReadyForQuery(transactionStatus);
        return;
    }
    if (result.resultSet) {
        std::vector<PgColumnDescription> columns = result.columnDescriptions;
        if (columns.size() != result.columns.size()) {
            columns.clear();
            columns.reserve(result.columns.size());
            for (const auto& name : result.columns) columns.push_back(PgColumnDescription{name});
        }
        protocol.sendRowDescription(columns);
        PostgresProtocol::DataRowBatch batch(protocol, columns);
        for (size_t rowIndex = 0; rowIndex < result.rows.size(); ++rowIndex)
            appendResultRow(batch, result, rowIndex);
        batch.flush();
    }
    if (result.error) {
        protocol.sendErrorResponse("ERROR", result.sqlState, trimText(result.errorMessage));
        if (sendReady) protocol.sendReadyForQuery(transactionStatus);
        return;
    }
    protocol.sendCommandComplete(result.commandTag);
    if (sendReady) protocol.sendReadyForQuery(transactionStatus);
}

bool sendPendingNotifications(PostgresProtocol& protocol,
                              uint64_t backendId) {
    for (const auto& notification :
         notificationManager().takePending(backendId)) {
        if (!protocol.sendNotificationResponse(
                notification.senderPid, notification.channel,
                notification.payload)) {
            return false;
        }
    }
    return true;
}

void handleClient(SecureSocket socket, std::string clientHost, CopyQueryFactory openCopyQuery) {
    g_stats.totalConnections++;
    PostgresProtocol protocol(socket);
    PgStartupMessage startup;
    std::string protocolError;
    if (!protocol.readStartup(startup, protocolError)) {
        protocol.sendErrorResponse("FATAL", "08P01", protocolError);
        return;
    }

    const auto userIt = startup.parameters.find("user");
    const std::string username = userIt == startup.parameters.end() ? "" : userIt->second;
    if (username.empty()) {
        protocol.sendErrorResponse("FATAL", "28000", "startup packet is missing user");
        return;
    }

    const char* configuredHba = std::getenv("DBMS_PG_HBA");
    const std::string hbaPath = configuredHba && *configuredHba ? configuredHba : "pg_hba.conf";
    const auto hbaRecords = PgHbaFile::parse(hbaPath);
    std::string clientIp = clientHost;
    const size_t portSeparator = clientIp.rfind(':');
    if (portSeparator != std::string::npos) clientIp.resize(portSeparator);
    const HbaMethod authMethod = PgHbaFile::match(
        hbaRecords, socket.tlsOK ? "hostssl" : "hostnossl",
        startup.parameters.count("database") ? startup.parameters.at("database") : username,
        username, clientIp,
        [](const std::string& member, const std::string& role) {
            return userIsMemberOfRole(member, role);
        });
    if (hbaRecords.empty() || authMethod == HbaMethod::Reject) {
        protocol.sendErrorResponse("FATAL", "28000",
                                   "no pg_hba.conf entry for host " + clientIp +
                                   ", user " + username);
        return;
    }

    bool authenticationCompleted = false;
    if (authMethod == HbaMethod::Trust) {
        std::string ignoredPassword;
        if (!getStoredUserPassword(username, ignoredPassword)) {
            protocol.sendErrorResponse("FATAL", "28000", "role does not exist or cannot log in");
            return;
        }
        authenticationCompleted = protocol.sendAuthenticationOk();
    } else {
        std::string storedPassword;
        if (!getStoredUserPassword(username, storedPassword)) {
            protocol.sendErrorResponse("FATAL", "28P01", "password authentication failed");
            return;
        }
        if (authMethod == HbaMethod::ScramSha256 ||
            (authMethod == HbaMethod::Md5 && storedPassword.rfind("SCRAM-SHA-256$", 0) == 0)) {
            authenticationCompleted = authenticateScram(protocol, username, storedPassword,
                                                        protocolError);
        } else if (authMethod == HbaMethod::Password) {
            if (!protocol.sendAuthenticationCleartextPassword()) return;
            PgFrontendMessage passwordMessage;
            if (!protocol.readMessage(passwordMessage, protocolError) || passwordMessage.type != 'p') {
                protocol.sendErrorResponse("FATAL", "08P01", "expected PasswordMessage");
                return;
            }
            const std::string password = messageCString(passwordMessage);
            if (password.empty() || !verifyUserPassword(username, password)) {
                protocol.sendErrorResponse("FATAL", "28P01", "password authentication failed");
                return;
            }
            authenticationCompleted = protocol.sendAuthenticationOk();
        } else {
            protocol.sendErrorResponse("FATAL", "0A000",
                                       "pg_hba authentication method is not implemented");
            return;
        }
    }
    if (!authenticationCompleted) return;
    constexpr uint32_t supportedProtocolVersion = 0x00030000;
    if ((startup.protocolVersion & 0xffffU) != 0 ||
        !startup.unsupportedProtocolOptions.empty()) {
        if (!protocol.sendNegotiateProtocolVersion(
                supportedProtocolVersion,
                startup.unsupportedProtocolOptions)) {
            return;
        }
    }

    Session session;
    session.compatibilityMode = dbms::defaultCompatibilityMode();
    struct BackendSessionGuard {
        Session* session;
        ~BackendSessionGuard() {
            // Restore/abort the live transaction before removing session
            // objects, so its undo cannot recreate already cleaned temp data.
            g_engine.endBackendSession();
            if (session) {
                if (session->advisoryOwnerId != 0)
                    advisoryLockManager().releaseAll(
                        session->advisoryOwnerId);
                notificationManager().disconnect(session->pid);
                if (session->tempNamespaceCreated) {
                    g_engine.dropSessionTemporaryObjects(session->currentDB, session->pid);
                }
                for (const auto& name : session->tempTables) {
                    g_engine.dropTable(session->currentDB,
                                       tempTablePrefix(*session, name));
                }
                for (const auto& name : session->transientTempTables) {
                    g_engine.dropTable(session->currentDB,
                                       tempTablePrefix(*session, name));
                }
                session->tempTables.clear();
                session->transientTempTables.clear();
            }
        }
    } backendSessionGuard{&session};
    session.username = username;
    session.permission = permissionQuery(username);
    session.authenticatedUser = username;
    session.authenticatedPermission = session.permission;
    auto dbIt = startup.parameters.find("database");
    session.currentDB = (dbIt == startup.parameters.end() || dbIt->second.empty())
                            ? username : dbIt->second;
    session.originalRole = username;
    session.timeouts.refreshDefaults(g_engine.getLockManager());
    std::string startupSqlState = "22023";
    std::string startupError;
    if (!applyStartupParameters(startup, session, startupSqlState,
                                startupError)) {
        protocol.sendErrorResponse("FATAL", startupSqlState, startupError);
        return;
    }
    g_engine.getLockManager().setResourceNamespace(session.currentDB);
    session.timeouts.syncLocks(g_engine.getLockManager());

    if (!g_engine.databaseExists(session.currentDB)) {
        protocol.sendErrorResponse("FATAL", "3D000", "database \"" + session.currentDB + "\" does not exist");
        return;
    }

    const auto account = authCatalog().getAuthIdByName(username);
    if (!account || !tryReserveRoleConnection(*account)) {
        protocol.sendErrorResponse("FATAL", "53300", "too many connections for role \"" + username + "\"");
        return;
    }
    struct RoleConnectionGuard {
        std::string roleName;
        ~RoleConnectionGuard() { releaseRoleConnection(roleName); }
    } roleConnectionGuard{username};

    const BackendRegistration registration = registerProcess(
        username, clientHost, session.currentDB, session.interruptState);
    if (registration.pid == 0) {
        const bool exists = g_engine.databaseExists(session.currentDB);
        protocol.sendErrorResponse(
            "FATAL", exists ? "55006" : "3D000",
            exists ? "database is being dropped"
                   : "database \"" + session.currentDB + "\" does not exist");
        return;
    }
    const uint64_t pid = registration.pid;
    session.pid = pid;
    if (!protocol.sendParameterStatus(
            "server_version", std::string("18.0 DBMS-C++ ") + DBMS_VERSION_STRING) ||
        !protocol.sendParameterStatus("server_encoding", "UTF8") ||
        !protocol.sendParameterStatus("client_encoding", session.clientEncoding) ||
        !protocol.sendParameterStatus("application_name", session.applicationName) ||
        !protocol.sendParameterStatus("DateStyle", "ISO, MDY") ||
        !protocol.sendParameterStatus("IntervalStyle", "postgres") ||
        !protocol.sendParameterStatus("is_superuser", account->rolsuper ? "on" : "off") ||
        !protocol.sendParameterStatus("session_authorization", username) ||
        !protocol.sendParameterStatus("default_transaction_read_only", "off") ||
        !protocol.sendParameterStatus("in_hot_standby", "off") ||
        !protocol.sendParameterStatus("integer_datetimes", "on") ||
        !protocol.sendParameterStatus("standard_conforming_strings", "on") ||
        !protocol.sendParameterStatus("scram_iterations", std::to_string(
            dbms::scram::kDefaultIterations)) ||
        !protocol.sendParameterStatus("search_path", session.searchPath) ||
        !protocol.sendParameterStatus("TimeZone", "UTC") ||
        !protocol.sendBackendKeyData(static_cast<uint32_t>(pid), registration.secretKey) ||
        !protocol.sendReadyForQuery()) {
        unregisterProcess(pid);
        return;
    }
    const std::string startupSuperuser=account->rolsuper?"on":"off";
    auto reportedParameterStatuses =
        mutableProtocolParameterStatuses(session,&startupSuperuser);
    std::string reportedEffectiveRole = session.currentRole.empty()
        ? session.username : session.currentRole;
    const auto sendChangedParameterStatuses = [&]() -> bool {
        const std::string effectiveRole = session.currentRole.empty()
            ? session.username : session.currentRole;
        const auto priorSuperuser = reportedParameterStatuses.find("is_superuser");
        const std::string* sameRoleSuperuser=effectiveRole==reportedEffectiveRole &&
            priorSuperuser!=reportedParameterStatuses.end()?&priorSuperuser->second:nullptr;
        const std::string* unchangedSuperuser =
            (g_engine.databaseTransactionOwnershipDeferred() ||
             session.failedTransactionBlock)?sameRoleSuperuser:nullptr;
        std::map<std::string,std::string> current;
        try {
            current=mutableProtocolParameterStatuses(session,unchangedSuperuser,sameRoleSuperuser);
        } catch(const DbError& error) {
            // A footer metadata failure must not escape the client thread and
            // terminate the whole server or replace an already-sent primary
            // SQL error. An unreportable changed identity closes this client;
            // it must never inherit another role's cached status.
            std::cerr<<"protocol ParameterStatus metadata unavailable (SQLSTATE "
                     <<error.sqlState()<<")"<<std::endl;
            return false;
        } catch(const std::exception&) {
            std::cerr<<"protocol ParameterStatus metadata unavailable"<<std::endl;
            return false;
        }
        for (const auto& parameter : current) {
            const auto previous = reportedParameterStatuses.find(
                parameter.first);
            if (previous != reportedParameterStatuses.end() &&
                previous->second == parameter.second) {
                continue;
            }
            if (!protocol.sendParameterStatus(parameter.first,
                                              parameter.second)) {
                return false;
            }
        }
        reportedParameterStatuses = current;
        reportedEffectiveRole = effectiveRole;
        return true;
    };

    // ---- Pooled backend contexts (PgBouncer-style) ------------------
    // Session mode: one backend rented for the client's whole lifetime,
    // discarded on disconnect (temp tables die with it — same as an
    // unpooled backend). Transaction/statement mode: a backend is rented
    // while a transaction/statement runs and returned between statements,
    // so idle clients do not hold backend resources. Known limitation
    // (shared with PgBouncer's transaction mode): session-level state
    // such as PREPARE ... names does not travel across rentals.
    auto& pool = ConnectionPool::instance();
    const bool sessionMode = pool.mode() == ConnectionPool::Mode::Session;
    std::shared_ptr<BackendContext> backend;
    if (sessionMode) {
        backend = pool.acquire(username, session.currentDB);
        if (backend) {
            // The client's freshly authenticated session is authoritative;
            // the backend slot only tracks the rental for accounting.
            backend->session = session;
        }
    }
    struct BackendRelease {
        ConnectionPool& pool;
        std::shared_ptr<BackendContext>& backend;
        bool sessionMode;
        std::shared_ptr<BackendContext>& held;
        ~BackendRelease() {
            if (held) {
                if (sessionMode) pool.discard(held);
                else {
                    ConnectionPool::resetForReuse(*held);
                    pool.release(held);
                }
            }
        }
    } backendRelease{pool, backend, sessionMode, backend};
    bool transactionFailed = false;
    bool extendedQueryError = false;
    bool extendedImplicitTransaction = false;
    bool extendedQueryTimeoutActive = false;
    std::chrono::steady_clock::time_point extendedQueryDeadline{};
    const auto clearExtendedQueryTimeout = [&]() {
        extendedQueryTimeoutActive = false;
    };
    const auto startExtendedQueryTimeout = [&]() {
        if (extendedQueryTimeoutActive || session.timeouts.get(TimeoutParameter::Statement) <= 0)
            return;
        extendedQueryTimeoutActive = true;
        extendedQueryDeadline = std::chrono::steady_clock::now() +
            std::chrono::milliseconds(session.timeouts.get(TimeoutParameter::Statement));
    };
    const auto remainingExtendedQueryTimeoutMs = [&]() -> int {
        if (!extendedQueryTimeoutActive) return -1;
        const auto now = std::chrono::steady_clock::now();
        if (now >= extendedQueryDeadline) return 0;
        const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(
            extendedQueryDeadline - now).count();
        return static_cast<int>(std::min<int64_t>(
            remaining, std::numeric_limits<int>::max()));
    };
    const auto extendedQueryTimeoutExpired = [&]() {
        return extendedQueryTimeoutActive &&
            std::chrono::steady_clock::now() >= extendedQueryDeadline;
    };
    // Parse/Bind can own a snapshot without having entered an implicit
    // transaction block through Execute. DISCARD ALL distinguishes these.
    bool extendedImplicitExecuted = false;
    // Connection-local extended-query state. In transaction/statement pool
    // modes these do not travel across backend rentals (PgBouncer has the
    // same restriction for session-level features).
    std::map<std::string, ProtocolPortal> portals;
    const auto readyStatus = [&]() -> char {
        if (transactionFailed) return 'E';
        return g_engine.inTransaction() ? 'T' : 'I';
    };
    const auto updateProcessIdle = [&]() {
        const char status = readyStatus();
        const std::string state = status == 'E'
            ? "idle in transaction (aborted)"
            : status == 'T' ? "idle in transaction" : "idle";
        updateProcessInfo(pid, "Idle", state, "");
    };
    const auto abortActiveTransaction = [&]() -> bool {
        // Short-rent pooling may have executed on a now-returned Session.
        // Snapshot restoration must use this connection's live state.
        ProtocolSessionScope sessionScope(session);
        const auto recovery = g_engine.latestUserSavepoint();
        if (recovery) {
            if (g_engine.rollbackToSavepoint(*recovery) != DBStatus::OK)
                return false;
            session.searchPathTransaction.rollback(*recovery,session.searchPath);
            session.workMem.rollback(*recovery);
            session.timeouts.rollback(*recovery, g_engine.getLockManager());
            (void)notificationManager().rollbackToSavepoint(
                session.pid, *recovery);
            if (session.advisoryOwnerId != 0) {
                advisoryLockManager().rollbackToSavepoint(
                    session.advisoryOwnerId, *recovery);
            }
            return true;
        }
        if (g_engine.inTransaction()) {
            (void)g_engine.rollbackTransaction();
        }
        if (g_engine.inTransaction()) return false;
        session.searchPathTransaction.finish(session.searchPath,false);
        session.workMem.finish(false);
        session.timeouts.finish(false, g_engine.getLockManager());
        notificationManager().rollbackTransaction(session.pid);
        if (session.advisoryOwnerId != 0) {
            advisoryLockManager().releaseTransaction(session.advisoryOwnerId);
        }
        return true;
    };
    const auto sendExtendedProtocolError = [&](const std::string& sqlState,
                                                const std::string& errorMessage) -> bool {
        clearExtendedQueryTimeout();
        // Parse, Bind, Describe, and wire validation can fail before
        // executeForProtocol runs. They must use the same abort boundary,
        // before ErrorResponse, not defer lock/undo cleanup until Sync.
        if (g_engine.inTransaction()) {
            (void)abortActiveTransaction();
            transactionFailed = true;
        }
        session.failedTransactionBlock = transactionFailed;
        extendedQueryError = true;
        return protocol.sendErrorResponse("ERROR", sqlState, errorMessage);
    };
    const auto executeForProtocol = [&](const std::string& sql,
                                        bool typeDeclarationsAnalyzed = false,
                                        bool retainOrdinarySourceDeclaration = true,
                                        bool captureTyped = false) -> QueryResult {
        // Portal objects live in this connection loop rather than Session.
        // Mirror their count while a command executes so a database-context
        // replacement cannot leave a portal bound to the previous database.
        session.openProtocolPortals = portals.size();
        session.failedTransactionBlock = transactionFailed;
        std::string lexicalState;
        const std::string lexicalError = SQLParser::lexicalError(sql, &lexicalState);
        if (!lexicalError.empty()) {
            if (g_engine.inTransaction()) {
                (void)abortActiveTransaction();
                transactionFailed = true;
                session.failedTransactionBlock = true;
            }
            QueryResult error;
            error.error = true;
            error.sqlState = lexicalState;
            error.errorMessage = lexicalError;
            return error;
        }
        if (transactionFailed && !isTransactionRecoveryCommand(sql)) {
            // PostgreSQL reports raw syntax errors even in an aborted
            // block. A valid BEGIN still receives 25P02, and must not
            // restart the transaction or emit a nested-BEGIN warning.
            const std::string keyword = firstSqlKeyword(sql);
            if (keyword == "begin" || keyword == "start" ||
                (keyword == "set" && SQLParser::isSetTransactionStatement(sql))) {
                const size_t offset = sqlCommandOffset(sql);
                SQLParser parser;
                auto parsed = parser.parse(offset == std::string::npos ? sql : sql.substr(offset));
                if (!parsed.success) {
                    QueryResult error;
                    error.error = true;
                    error.sqlState = "42601";
                    error.errorMessage = parsed.error;
                    return error;
                }
            }
            return transactionAbortedResult();
        }
        const bool wasInTransaction = g_engine.inTransaction();
        bool repeatedTransactionStart = false;
        if (wasInTransaction && !extendedImplicitTransaction &&
            (firstSqlKeyword(sql) == "begin" || startsWithSqlPhrase(sql, "start transaction"))) {
            const size_t offset = sqlCommandOffset(sql);
            SQLParser parser;
            auto parsed = parser.parse(offset == std::string::npos ? sql : sql.substr(offset));
            const auto* transaction = parsed.success
                ? dynamic_cast<const TransactionStmt*>(parsed.stmt.get()) : nullptr;
            repeatedTransactionStart = transaction &&
                (transaction->kind == TransactionStmt::Kind::Begin ||
                 transaction->kind == TransactionStmt::Kind::Start);
        }
        if (isTransactionRecoveryCommand(sql)) {
            SQLParser parser;
            auto parsed = parser.parse(sql);
            const auto* transaction = parsed.success
                ? dynamic_cast<const TransactionStmt*>(parsed.stmt.get()) : nullptr;
            if (transaction && transaction->chain &&
                !transactionFailed && (!wasInTransaction || extendedImplicitTransaction)) {
                if (wasInTransaction) (void)abortActiveTransaction();
                QueryResult error;
                error.error = true;
                error.sqlState = "25P01";
                error.errorMessage = "AND CHAIN can only be used in transaction blocks";
                return error;
            }
        }
        const std::string effectiveSql = transactionFailed
                                             ? rollbackCommandForAbortedTransaction(sql)
                                             : sql;
        // Short-rent pooling: borrow a backend for the statement, run on
        // its session state, then hand it back. Between statements this
        // client holds no backend at all.
        std::shared_ptr<BackendContext> rented;
        Session* execSession = &session;
        if (!sessionMode) {
            rented = pool.acquire(username, session.currentDB);
            if (rented) {
                rented->session = session;  // project client state onto backend
                execSession = &rented->session;
            }
        }
        QueryResult result;
        {
            // Parse/Bind can open a transaction for planning alone. A
            // completed Execute also gives SET LOCAL a SQL block to continue.
            ScopedWorkMemUtilityContext settingsContext(
                wasInTransaction && !extendedImplicitTransaction,
                extendedImplicitTransaction && extendedImplicitExecuted);
            try {
                result = executeProtocolQuery(
                    effectiveSql, *execSession,
                    remainingExtendedQueryTimeoutMs(), !typeDeclarationsAnalyzed,
                    retainOrdinarySourceDeclaration, captureTyped);
            } catch (const DbError& error) {
                // Legacy receivers can still need to bind a result
                // descriptor while assembling the response. Report a
                // failure through the connection's usual abort handling.
                result.error = true;
                result.sqlState = error.sqlState();
                result.errorMessage = error.message();
            }
        }
        if (!result.error && (!wasInTransaction || extendedImplicitTransaction) &&
            SQLParser::isSetTransactionStatement(sql)) {
            SQLParser parser;
            const auto parsed = parser.parse(sql);
            if (parsed.success) {
                result.notices.erase(std::remove_if(result.notices.begin(), result.notices.end(),
                    [](const QueryNotice& notice) {
                        return notice.severity == "WARNING" && notice.sqlState == "01000";
                    }), result.notices.end());
                result.notices.push_back(QueryNotice{"WARNING", "25P01",
                    "SET TRANSACTION can only be used in transaction blocks"});
            }
        }
        if (repeatedTransactionStart) {
            // This diagnostic derives from validated statement/block state,
            // not captured output, and precedes a SET-option error as in PG.
            result.notices.push_back(QueryNotice{
                "WARNING", "25001", "there is already a transaction in progress"});
        }
        if (!sessionMode && rented) {
            session = rented->session;      // carry back GUC/DB changes
            const bool statementEndsTran =
                !g_engine.inTransaction() && !wasInTransaction;
            (void)statementEndsTran;
            ConnectionPool::resetForReuse(*rented);
            pool.release(rented);
            rented.reset();
        }
        if (result.error && (wasInTransaction || g_engine.inTransaction())) {
            // Only a transaction-ending command may return idle on error.
            // Ordinary DML may internally roll back the engine after a lock
            // failure, but the SQL connection must stay failed until ROLLBACK.
            // An implicit statement whose physical rollback failed is also
            // still a live failed block. Do not report it as healthy or read
            // unrelated catalog state while its recovery owner is pending.
            const std::string keyword = firstSqlKeyword(sql);
            const bool transactionEnding =
                (keyword == "commit" && !startsWithSqlPhrase(sql, "commit prepared")) ||
                keyword == "end" || startsWithSqlPhrase(sql, "prepare transaction");
            if (!transactionEnding) {
                // Abort the active user subtransaction now, before sending
                // ErrorResponse. Its locks must not block other backends
                // while this connection waits for an explicit ROLLBACK TO.
                // Keep the recovery point and the protocol's failed state.
                (void)abortActiveTransaction();
            }
            transactionFailed = !transactionEnding || g_engine.inTransaction();
        } else if (!result.error && isTransactionRecoveryCommand(sql)) {
            transactionFailed = false;
        }
        session.failedTransactionBlock = transactionFailed;
        if (!result.error && (firstSqlKeyword(sql) == "begin" ||
                              startsWithSqlPhrase(sql, "start transaction"))) {
            // A user BEGIN inside an extended-query implicit transaction
            // promotes the block; Sync must no longer end it automatically.
            extendedImplicitTransaction = false;
            extendedImplicitExecuted = false;
        }
        // Capture each statement before a later SET in a buffered Simple
        // Query batch can change the connection timezone. Not during Parse.
        renderProtocolTimestamptzRows(result, session);
        return result;
    };
    const auto prepareExtendedQuerySnapshot = [&](const std::string& sql,
                                                    bool sessionSetting) -> bool {
        // Parse analysis and Bind planning may take the first snapshot
        // before Execute. Keep an implicit block alive until Sync.
        // Existing failed blocks must not be silently restarted here.
        if (transactionFailed) return true;
        try {
            bool databaseIndependent = sessionSetting;
            if (!databaseIndependent) {
                SQLParser parser;
                const auto parsed = parser.parseForBinding(sql);
                databaseIndependent = parsed.isValid() && SQLParser::isDatabaseIndependentQuery(*parsed.stmt);
            }
            if (!g_engine.inTransaction()) {
                std::unique_ptr<StorageEngine::DatabaseIndependentBeginScope> deferredBegin;
                if (databaseIndependent)
                    deferredBegin = std::make_unique<StorageEngine::DatabaseIndependentBeginScope>(g_engine);
                const QueryResult begin = executeForProtocol("BEGIN");
                if (begin.error) {
                    sendExtendedProtocolError(begin.sqlState, begin.errorMessage);
                    return false;
                }
                extendedImplicitTransaction = true;
                extendedImplicitExecuted = false;
            }
            if (!databaseIndependent) {
                const auto status = g_engine.ensureDatabaseTransactionOwnership();
                if (status != DBStatus::OK)
                    throw DbError(sqlstateForDBStatus(status), "could not acquire database transaction ownership");
            }
            g_engine.noteQuerySnapshot();
            return true;
        } catch (const DbError& error) {
            sendExtendedProtocolError(error.sqlState(), error.message());
        } catch (const std::exception& error) {
            sendExtendedProtocolError("XX000", error.what());
        }
        return false;
    };
    struct CopyStatementBoundary {
        bool startedTransaction = false;
        bool savepointCreated = false;
        bool originallyInTransaction = false;
        std::string savepoint;
    };
    const auto beginCopyBoundary = [&](CopyStatementBoundary& boundary,
                                       QueryResult& error) -> bool {
        boundary.originallyInTransaction = g_engine.inTransaction();
        if (!boundary.originallyInTransaction) {
            QueryResult begin = executeForProtocol("BEGIN");
            if (begin.error) {
                error = std::move(begin);
                return false;
            }
            boundary.startedTransaction = true;
        }
        static std::atomic<uint64_t> sequence{0};
        boundary.savepoint = "__dbms_wire_copy_" +
            std::to_string(session.pid) + "_" +
            std::to_string(sequence.fetch_add(1));
        dbms::setCurrentSession(&session);
        try {
            const DBStatus status = g_engine.createStatementSavepoint(
                boundary.savepoint);
            if (status != DBStatus::OK) {
                error.error = true;
                error.sqlState = sqlstateForDBStatus(status);
                error.errorMessage = "could not create COPY statement savepoint";
            } else {
                boundary.savepointCreated = true;
                if (!notificationManager().savepoint(session.pid, boundary.savepoint)) {
                    notificationManager().beginTransaction(session.pid);
                    (void)notificationManager().savepoint(session.pid, boundary.savepoint);
                }
                if (session.advisoryOwnerId != 0) {
                    advisoryLockManager().savepoint(
                        session.advisoryOwnerId, boundary.savepoint);
                }
            }
        } catch (const DbError& failure) {
            error.error = true;
            error.sqlState = failure.sqlState();
            error.errorMessage = failure.message();
        } catch (const std::exception& failure) {
            error.error = true;
            error.sqlState = "XX000";
            error.errorMessage = failure.what();
        }
        if (error.error) {
            if (boundary.startedTransaction) {
                (void)executeForProtocol("ROLLBACK");
            }
            return false;
        }
        return true;
    };
    const auto finishCopyBoundary = [&](CopyStatementBoundary& boundary,
                                        bool success,
                                        QueryResult& error) -> bool {
        if (!success) {
            if (boundary.savepointCreated) {
                QueryResult rollback = executeForProtocol(
                    "ROLLBACK TO SAVEPOINT " + boundary.savepoint);
                if (rollback.error && !error.error) error = std::move(rollback);
                QueryResult release = executeForProtocol(
                    "RELEASE SAVEPOINT " + boundary.savepoint);
                if (release.error && !error.error) error = std::move(release);
            }
            if (boundary.startedTransaction) {
                QueryResult rollback = executeForProtocol("ROLLBACK");
                if (rollback.error && !error.error) error = std::move(rollback);
            }
            return !error.error;
        }
        if (boundary.savepointCreated) {
            QueryResult release = executeForProtocol(
                "RELEASE SAVEPOINT " + boundary.savepoint);
            if (release.error) {
                error = std::move(release);
                if (boundary.startedTransaction) {
                    (void)executeForProtocol("ROLLBACK");
                }
                return false;
            }
        }
        if (boundary.startedTransaction) {
            QueryResult commit = executeForProtocol("COMMIT");
            if (commit.error) {
                error = std::move(commit);
                if (transactionFailed || g_engine.inTransaction()) {
                    (void)executeForProtocol("ROLLBACK");
                }
                return false;
            }
        }
        return true;
    };
    struct CopyExecutionOutcome {
        bool connectionOk = true;
        bool success = false;
        bool syncConsumed = false;
        bool failedInExistingTransaction = false;
    };
    const auto executeCopyWire = [&](CopyWirePlan plan)
        -> CopyExecutionOutcome {
        CopyExecutionOutcome outcome;
        const auto copyDeadline = extendedQueryTimeoutActive
            ? extendedQueryDeadline
            : session.timeouts.get(TimeoutParameter::Statement) > 0
                ? std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(session.timeouts.get(TimeoutParameter::Statement))
                : std::chrono::steady_clock::time_point::max();
        outcome.failedInExistingTransaction = g_engine.inTransaction();
        if (transactionFailed) {
            const QueryResult error = transactionAbortedResult();
            outcome.connectionOk = protocol.sendErrorResponse(
                "ERROR", error.sqlState, trimText(error.errorMessage));
            return outcome;
        }
        CopyStatementBoundary boundary;
        boundary.originallyInTransaction = outcome.failedInExistingTransaction;
        const auto abortCopyTransaction = [&]() -> bool {
            if (boundary.originallyInTransaction) transactionFailed = true;
            bool cleaned = false;
            try {
                cleaned = abortActiveTransaction();
            } catch (...) {
                // Preserve the original COPY error and let the statement
                // boundary attempt its remaining cleanup after input drains.
            }
            if (cleaned) {
                // User rollback or top-level abort removed the internal COPY
                // guard. Do not issue recovery SQL for that vanished guard.
                boundary.savepointCreated = false;
                boundary.startedTransaction = false;
            }
            return cleaned;
        };
        QueryResult boundaryError;
        if (!beginCopyBoundary(boundary, boundaryError)) {
            (void)abortCopyTransaction();
            outcome.connectionOk = protocol.sendErrorResponse(
                "ERROR", boundaryError.sqlState,
                trimText(boundaryError.errorMessage));
            return outcome;
        }
        outcome.failedInExistingTransaction =
            boundary.originallyInTransaction;

        // The statement boundary owns the database before binding column
        // positions. Use that same schema until the COPY finishes.
        TableSchema table;
        std::optional<CopyInterruptGuard> queryInterrupt;
        std::shared_ptr<PreparedQueryCursor> queryCursor;
        size_t columnCount = 0;
        bool planValid = false;
        try {
            if (plan.querySql) {
                queryInterrupt.emplace(session, copyDeadline);
                if (!openCopyQuery)
                    throw DbError("0A000", "COPY query execution is not available");
                queryCursor = openCopyQuery(session, *plan.querySql);
                columnCount = queryCursor->descriptor().size();
                if (columnCount > std::numeric_limits<uint16_t>::max())
                    throw DbError("54000", "too many columns for COPY protocol response");
                dbms::checkForQueryInterrupt();
                planValid = true;
            } else {
                planValid = validateCopyWirePlan(plan, session, table);
                columnCount = plan.columnIndexes.size();
            }
            if (planValid) planValid = bindCopyColumnOptions(plan, table, queryCursor.get());
        } catch (const DbError& error) {
            copyError(plan, error.sqlState(), error.message());
        } catch (const std::exception& error) {
            copyError(plan, "XX000", error.what());
        }
        if (!planValid) {
            queryCursor.reset();
            queryInterrupt.reset();
            (void)abortCopyTransaction();
            outcome.connectionOk = protocol.sendErrorResponse(
                "ERROR", plan.sqlState.empty() ? "XX000" : plan.sqlState,
                plan.error);
            return outcome;
        }
        const std::vector<uint16_t> formats(columnCount, 0);
        if (plan.direction == CopyWireDirection::FromStdin) {
            CopyStreamResult stream;
            bool responseSent = false;
            {
                CopyInterruptGuard interruptGuard(session, copyDeadline);
                responseSent = protocol.sendCopyInResponse(0, formats);
                if (responseSent) stream = receiveCopyIn(
                    protocol, plan, session, abortCopyTransaction,
                    copyDeadline, interruptGuard, table);
            }
            if (!responseSent) {
                QueryResult ignored;
                (void)finishCopyBoundary(boundary, false, ignored);
                outcome.connectionOk = false;
                return outcome;
            }
            outcome.connectionOk = stream.transportOk;
            outcome.syncConsumed = stream.syncConsumed;
            QueryResult finishError;
            const bool finished = finishCopyBoundary(
                boundary, stream.success, finishError);
            if (!outcome.connectionOk) return outcome;
            if (!stream.success) {
                if (!stream.errorSent) {
                    (void)abortCopyTransaction();
                    outcome.connectionOk = protocol.sendErrorResponse(
                        "ERROR",
                        stream.sqlState.empty() ? "XX000" : stream.sqlState,
                        stream.error.empty() ? "COPY FROM failed"
                                             : stream.error);
                }
                if (!finished && !finishError.errorMessage.empty()) {
                    protocol.sendNoticeResponse(
                        "COPY rollback failed: " +
                            trimText(finishError.errorMessage),
                        "WARNING", "XX000");
                }
                return outcome;
            }
            if (!finished) {
                (void)abortCopyTransaction();
                outcome.connectionOk = protocol.sendErrorResponse(
                    "ERROR", finishError.sqlState,
                    trimText(finishError.errorMessage));
                return outcome;
            }
            if (stream.rejectedRows != 0 && plan.verbosity != CopyVerbosity::Silent) {
                if (!protocol.sendNoticeResponse(std::to_string(stream.rejectedRows) +
                        (stream.rejectedRows == 1 ? " row was skipped" : " rows were skipped") +
                        " due to data type incompatibility")) {
                    outcome.connectionOk = false;
                    return outcome;
                }
            }
            outcome.success = protocol.sendCommandComplete(
                "COPY " + std::to_string(stream.rows));
            outcome.connectionOk = outcome.success;
            return outcome;
        }

        CopyStreamResult stream;
        bool responseSent = false;
        {
            if (!queryInterrupt) queryInterrupt.emplace(session, copyDeadline);
            responseSent = protocol.sendCopyOutResponse(0, formats);
            if (responseSent) stream = sendCopyOut(
                protocol, plan, session, copyDeadline, table, queryCursor.get());
            queryCursor.reset();
            queryInterrupt.reset();
        }
        if (!responseSent) {
            QueryResult ignored;
            (void)finishCopyBoundary(boundary, false, ignored);
            outcome.connectionOk = false;
            return outcome;
        }
        QueryResult finishError;
        const bool finished = finishCopyBoundary(
            boundary, stream.success, finishError);
        outcome.connectionOk = stream.transportOk;
        if (!outcome.connectionOk) return outcome;
        if (!stream.success) {
            (void)abortCopyTransaction();
            // COPY TO may already have filled the peer's receive window. Do
            // not re-enter an unbounded blocking write while reporting a
            // timeout or another mid-stream error; send opportunistically,
            // then close if the client still cannot drain the response.
            outcome.connectionOk = protocol.sendErrorResponseUntil(
                "ERROR", stream.sqlState.empty() ? "XX000" : stream.sqlState,
                stream.error.empty() ? "COPY TO failed" : stream.error,
                std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(100));
            return outcome;
        }
        if (!finished) {
            (void)abortCopyTransaction();
            outcome.connectionOk = protocol.sendErrorResponse(
                "ERROR", finishError.sqlState,
                trimText(finishError.errorMessage));
            return outcome;
        }
        outcome.success = protocol.sendCommandComplete(
            "COPY " + std::to_string(stream.rows));
        outcome.connectionOk = outcome.success;
        return outcome;
    };
    const auto finishExtendedImplicitTransaction = [&](bool failed) -> QueryResult {
        QueryResult endResult;
        if (extendedImplicitTransaction) {
            endResult = executeForProtocol(failed ? "ROLLBACK" : "COMMIT");
            extendedImplicitTransaction = false;
            portals.clear();
            if (endResult.error && (transactionFailed || g_engine.inTransaction())) {
                // Once the statement has failed, its deadline must not block
                // protocol-owned rollback cleanup.
                clearExtendedQueryTimeout();
                (void)executeForProtocol("ROLLBACK");
            }
        }
        extendedImplicitExecuted = false;
        return endResult;
    };
    const auto finishExtendedSync = [&]() -> bool {
        const QueryResult endResult = finishExtendedImplicitTransaction(extendedQueryError);
        if (endResult.error) {
            if (!protocol.sendErrorResponse(
                    "ERROR", endResult.sqlState,
                    trimText(endResult.errorMessage))) return false;
        } else if (!g_engine.inTransaction()) {
            portals.clear();
        }
        if (!sendPendingNotifications(protocol, session.pid)) return false;
        if (!sendChangedParameterStatuses()) return false;
        if (!protocol.sendReadyForQuery(readyStatus())) return false;
        // PostgreSQL cancels an extended-protocol statement timeout only
        // after the Sync response has completed.
        clearExtendedQueryTimeout();
        extendedQueryError = false;
        return true;
    };
    while (true) {
        // Includes Parse/Bind/Describe, their snapshot/rollback boundaries,
        // Sync and timeout handling. Main temporarily installs a rented
        // execution session when needed and restores this connection owner.
        ProtocolSessionScope sessionScope(session);
        if (extendedQueryError) clearExtendedQueryTimeout();
        if (extendedQueryTimeoutExpired()) {
            if (!sendExtendedProtocolError(
                    "57014", "canceling statement due to statement timeout"))
                break;
            continue;
        }
        if (!socket.hasBufferedInput()) {
            pollfd descriptor{};
            descriptor.fd = socket.fd;
            descriptor.events = POLLIN;
            int ready = 0;
            do {
                const int pollTimeoutMs = extendedQueryTimeoutActive
                    ? std::min(100, std::max(
                          1, remainingExtendedQueryTimeoutMs()))
                    : 100;
                ready = ::poll(&descriptor, 1, pollTimeoutMs);
            } while (ready < 0 && errno == EINTR);
            if (ready < 0) break;
            if (ready == 0) {
                if (!sendPendingNotifications(protocol, session.pid)) break;
                continue;
            }
            if ((descriptor.revents & (POLLERR | POLLHUP | POLLNVAL)) != 0 &&
                (descriptor.revents & POLLIN) == 0) {
                break;
            }
        }
        PgFrontendMessage message;
        if (!protocol.readMessage(message, protocolError)) break;
        session.timeouts.refreshDefaults(g_engine.getLockManager());
        if (!extendedQueryError &&
            (message.type == 'P' || message.type == 'B' ||
             message.type == 'D' || message.type == 'E')) {
            // Start at message arrival, before notification processing or
            // Parse/Bind/Describe work can consume the statement's budget.
            startExtendedQueryTimeout();
        }
        if (!sendPendingNotifications(protocol, session.pid)) break;
        if (message.type == 'X') {
            if (!message.payload.empty()) {
                protocol.sendErrorResponse("FATAL", "08P01",
                                           "malformed Terminate message");
            }
            break;
        }
        if (extendedQueryError && message.type != 'S') continue;
        if (extendedQueryTimeoutExpired()) {
            if (!sendExtendedProtocolError(
                    "57014", "canceling statement due to statement timeout"))
                break;
            // Sync itself is the other protocol boundary that cancels the
            // timeout, so continue processing it after reporting expiry.
            if (message.type != 'S') continue;
        }
        if (message.type == 'Q') {
            const SimpleQueryResultScope simpleQueryResult;
            // A simple-query message executes its statements under their own
            // per-statement timers, independent of a pending extended cycle.
            clearExtendedQueryTimeout();
            size_t queryOffset = 0;
            std::string sql;
            if (!PostgresProtocol::readCString(message.payload, queryOffset, sql) ||
                queryOffset != message.payload.size()) {
                protocol.sendErrorResponse("ERROR", "08P01", "malformed Query message");
                protocol.sendReadyForQuery(readyStatus());
                continue;
            }
            updateProcessInfo(pid, "Query", "active", trimText(sql));
            // A Simple Query invalidates the unnamed extended-query objects.
            session.preparedStmts.erase("");
            session.preparedStmtTypes.erase("");
            session.preparedStmtParameterOids.erase("");
            session.preparedStmtResultTypes.erase("");
            portals.erase("");
            if (!SQLParser::lexicalError(sql).empty()) {
                const QueryResult result = executeForProtocol(sql);
                (void)finishExtendedImplicitTransaction(true);
                updateProcessIdle();
                sendQueryResult(protocol, result, readyStatus());
                continue;
            }
            const std::vector<std::string> statements =
                splitSimpleQueryStatements(sql);
            if (statements.empty()) {
                const QueryResult completion = finishExtendedImplicitTransaction(false);
                updateProcessIdle();
                QueryResult empty;
                sendQueryResult(protocol, completion.error ? completion : empty, readyStatus());
                continue;
            }

            // PostgreSQL raw-parses the entire Query message before reaching
            // any statement. This proof-only pass has no catalog/binding or
            // execution dependency, so CREATE-then-use and analysis errors
            // retain their existing per-statement phase and transaction owner.
            std::optional<std::string> rawSyntaxError;
            SQLParser rawParser;
            for (const auto& statement : statements) {
                rawSyntaxError = rawParser.parseRawSyntax(statement);
                if (rawSyntaxError) break;
                const auto setting = protocolSessionSettingQuery(statement, {});
                if (setting && setting->projection.syntaxError) {
                    rawSyntaxError = sessionSettingSyntaxError;
                    break;
                }
            }
            if (rawSyntaxError) {
                // Match the existing Q lexical-error boundary, without
                // executing a prefix or introducing a new transaction.
                if (g_engine.inTransaction()) {
                    (void)abortActiveTransaction();
                    transactionFailed = true;
                    session.failedTransactionBlock = true;
                }
                QueryResult error;
                error.error = true;
                error.sqlState = "42601";
                error.errorMessage = *rawSyntaxError;
                (void)finishExtendedImplicitTransaction(true);
                updateProcessIdle();
                sendQueryResult(protocol,error,readyStatus());
                continue;
            }

            if (statements.size() == 1 &&
                (isStandaloneDiscardAllStatement(statements.front()) ||
                 isStandaloneCompatibilityModeSetting(statements.front())) &&
                extendedImplicitTransaction && !extendedImplicitExecuted &&
                !transactionFailed) {
                const QueryResult completion = finishExtendedImplicitTransaction(false);
                if (completion.error) {
                    updateProcessIdle();
                    sendQueryResult(protocol, completion, readyStatus());
                    continue;
                }
            }

            std::vector<CopyWirePlan> copyPlans;
            copyPlans.reserve(statements.size());
            bool hasWireCopy = false;
            bool hasCopyGateError = false;
            for (const auto& statement : statements) {
                CopyWirePlan plan = parseCopyWirePlan(statement);
                hasWireCopy = hasWireCopy || plan.wire;
                hasCopyGateError = hasCopyGateError ||
                    (plan.matched && !plan.error.empty());
                copyPlans.push_back(std::move(plan));
            }
            if (statements.size() > 1 &&
                (hasWireCopy || hasCopyGateError)) {
                const bool failedTransaction = g_engine.inTransaction();
                if (failedTransaction) {
                    (void)abortActiveTransaction();
                    transactionFailed = true;
                }
                protocol.sendErrorResponse(
                    "ERROR", "0A000",
                    "wire COPY cannot be combined with other statements in one Query message");
                (void)finishExtendedImplicitTransaction(true);
                updateProcessIdle();
                protocol.sendReadyForQuery(readyStatus());
                continue;
            }
            if (statements.size() == 1 && copyPlans.front().matched &&
                !copyPlans.front().error.empty()) {
                const bool failedTransaction = g_engine.inTransaction();
                if (failedTransaction) {
                    (void)abortActiveTransaction();
                    transactionFailed = true;
                }
                protocol.sendErrorResponse(
                    "ERROR", copyPlans.front().sqlState,
                    copyPlans.front().error);
                (void)finishExtendedImplicitTransaction(true);
                updateProcessIdle();
                protocol.sendReadyForQuery(readyStatus());
                continue;
            }
            if (statements.size() == 1 && copyPlans.front().wire) {
                CopyExecutionOutcome copy =
                    executeCopyWire(std::move(copyPlans.front()));
                if (!copy.connectionOk) break;
                if (!copy.success && copy.failedInExistingTransaction) {
                    transactionFailed = true;
                }
                const QueryResult completion = finishExtendedImplicitTransaction(!copy.success);
                if (completion.error && !protocol.sendErrorResponse(
                        "ERROR", completion.sqlState, trimText(completion.errorMessage))) break;
                if (!g_engine.inTransaction()) portals.clear();
                updateProcessDb(pid, session.currentDB);
                updateProcessIdle();
                if (!sendPendingNotifications(protocol, session.pid)) break;
                if (!sendChangedParameterStatuses()) break;
                if (!protocol.sendReadyForQuery(readyStatus())) break;
                continue;
            }

            const bool implicitBatchTransaction =
                statements.size() > 1 && !g_engine.inTransaction() &&
                std::none_of(statements.begin(), statements.end(),
                             isTransactionControlStatement);
            std::vector<QueryResult> results;
            results.reserve(statements.size());
            bool batchError = false;
            if (implicitBatchTransaction) {
                QueryResult beginResult = executeForProtocol("BEGIN");
                if (beginResult.error) {
                    results.push_back(std::move(beginResult));
                    batchError = true;
                }
            }
            if (!batchError) {
                for (const auto& statement : statements) {
                    if (statements.size() > 1)
                        session.timeouts.refreshDefaults(g_engine.getLockManager());
                    updateProcessInfo(pid, "Query", "active", trimText(statement));
                    results.push_back(executeForProtocol(statement));
                    if (results.back().error) {
                        batchError = true;
                        break;
                    }
                }
            }
            if (implicitBatchTransaction) {
                if (batchError) {
                    (void)executeForProtocol("ROLLBACK");
                } else {
                    QueryResult commitResult = executeForProtocol("COMMIT");
                    if (commitResult.error) {
                        results.push_back(std::move(commitResult));
                        batchError = true;
                        if (transactionFailed || g_engine.inTransaction()) {
                            (void)executeForProtocol("ROLLBACK");
                        }
                    }
                }
            }
            // Parse/Bind may have opened a physical transaction before this
            // Simple Query. End it now, unless a user BEGIN promoted it to
            // an explicit block. Its portals end with the transaction too.
            QueryResult completion = finishExtendedImplicitTransaction(batchError);
            if (completion.error) results.push_back(std::move(completion));
            if (!g_engine.inTransaction()) {
                // Named portals are transaction-scoped even when COMMIT or
                // ROLLBACK arrived through the Simple Query protocol.
                portals.clear();
            }
            updateProcessDb(pid, session.currentDB);
            updateProcessIdle();
            if (!sendPendingNotifications(protocol, session.pid)) break;
            for (const auto& result : results) {
                sendQueryResult(protocol, result, readyStatus(), false);
            }
            if (!sendChangedParameterStatuses()) break;
            protocol.sendReadyForQuery(readyStatus());
            continue;
        }
        if (message.type == 'P') {
            size_t offset = 0;
            std::string statement;
            std::string sql;
            std::optional<std::vector<std::pair<uint32_t,int32_t>>> resultIdentity;
            if (!PostgresProtocol::readCString(message.payload, offset, statement) ||
                !PostgresProtocol::readCString(message.payload, offset, sql) ||
                offset + 2 > message.payload.size()) {
                sendExtendedProtocolError("08P01", "malformed Parse message");
                extendedQueryError = true;
                continue;
            }
            const uint16_t parameterCount = PostgresProtocol::readUInt16(message.payload, offset);
            offset += 2;
            if (message.payload.size() - offset !=
                static_cast<size_t>(parameterCount) * 4) {
                sendExtendedProtocolError("08P01", "malformed Parse parameter type list");
                extendedQueryError = true;
                continue;
            }
            std::vector<uint32_t> parameterTypes;
            parameterTypes.reserve(parameterCount);
            uint32_t unknownParameterType = 0;
            for (uint16_t i = 0; i < parameterCount; ++i) {
                const uint32_t parameterType =
                    PostgresProtocol::readUInt32(message.payload, offset);
                offset += 4;
                parameterTypes.push_back(parameterType);
                if (parameterType != 0 &&
                    !dbms::isBuiltinTypeOid(parameterType) &&
                    !g_engine.catalogService().get(session.currentDB).getType(parameterType)) {
                    unknownParameterType = parameterType;
                }
            }
            if (unknownParameterType != 0) {
                sendExtendedProtocolError("42704",
                    "type with OID " + std::to_string(unknownParameterType) +
                        " does not exist");
                extendedQueryError = true;
                continue;
            }
            std::string lexicalState;
            const std::string lexicalError = SQLParser::lexicalError(sql, &lexicalState);
            if (!lexicalError.empty()) {
                sendExtendedProtocolError(lexicalState, lexicalError);
                continue;
            }
            if (splitSimpleQueryStatements(sql).size() > 1) {
                sendExtendedProtocolError("42601",
                    "cannot insert multiple commands into a prepared statement");
                extendedQueryError = true;
                continue;
            }
            // Preserve explicit syntax diagnostics before descriptor fallbacks
            // can publish an invalid prepared statement. Parsing is metadata-only:
            // expressions (including volatile calls) must not execute here.
            // Other unsupported parser forms still belong to their existing
            // protocol analyzers rather than becoming blanket syntax errors.
            const ProtocolQuerySyntax syntax(sql);
            try {
                const auto& parsed = syntax.parse();
                // Transaction grammar failures predate explicit ParseResult
                // SQLSTATEs. They are still raw syntax errors, including in
                // an aborted block; do not analyze or execute the statement.
                const std::string keyword = firstSqlKeyword(sql);
                const bool transactionGrammar = keyword == "begin" ||
                    startsWithSqlPhrase(sql, "start transaction") ||
                    (keyword == "set" && SQLParser::isSetTransactionStatement(sql));
                if (!parsed.success && (parsed.sqlState == "42601" ||
                    (parsed.sqlState.empty() && transactionGrammar))) {
                    sendExtendedProtocolError("42601", parsed.error);
                    extendedQueryError = true;
                    continue;
                }
            } catch (const DbError& error) {
                if (transactionFailed && error.sqlState() != "42601") {
                    const auto aborted = transactionAbortedResult();
                    sendExtendedProtocolError(aborted.sqlState, aborted.errorMessage);
                } else {
                    sendExtendedProtocolError(error.sqlState(), error.message());
                }
                extendedQueryError = true;
                continue;
            }
            // Raw syntax remains checked above, but an aborted block cannot
            // analyze or publish another statement. Preserve empty Parse and
            // the existing transaction-recovery commands, including rollback
            // to a savepoint, before duplicate-name checks and descriptor binding.
            if (transactionFailed && !splitSimpleQueryStatements(sql).empty() &&
                !isTransactionRecoveryCommand(sql)) {
                const auto aborted = transactionAbortedResult();
                sendExtendedProtocolError(aborted.sqlState, aborted.errorMessage);
                continue;
            }
            size_t inferredParameterCount = 0;
            std::string parameterError;
            // A SQL PREPARE body's $n belong to the prepared SQL statement.
            // The surrounding protocol statement has no Bind parameters.
            if (SQLParser::classify(sql) != SqlCommand::Prepare && !dbms::ps_analyzeDollarParams(
                    sql, inferredParameterCount, parameterError)) {
                sendExtendedProtocolError("42P02", parameterError);
                extendedQueryError = true;
                continue;
            }
            if (inferredParameterCount >
                static_cast<size_t>(std::numeric_limits<uint16_t>::max())) {
                sendExtendedProtocolError("54000", "too many prepared statement parameters");
                extendedQueryError = true;
                continue;
            }
            // Parse may omit all or a suffix of its parameter OIDs.  Those
            // slots are unspecified (OID zero) until a full analyzer can
            // infer a stronger type from the expression context.
            parameterTypes.resize(
                std::max(parameterTypes.size(), inferredParameterCount), 0);
            if (!statement.empty() &&
                session.preparedStmts.count(statement) != 0) {
                sendExtendedProtocolError("42P05",
                    "prepared statement \"" + statement + "\" already exists");
                extendedQueryError = true;
                continue;
            }
            const auto sessionSetting = protocolSessionSettingQuery(sql, parameterTypes);
            if (sessionSetting && sessionSetting->projection.syntaxError) {
                sendExtendedProtocolError("42601", sessionSettingSyntaxError);
                continue;
            }
            if (!isMaintenanceProgressQuery(sql) && SQLParser::requiresQuerySnapshot(sql) &&
                !prepareExtendedQuerySnapshot(sql, sessionSetting.has_value())) {
                continue;
            }
            if (const auto duplicate = SQLParser::duplicateCteName(sql)) {
                if (transactionFailed) {
                    const auto aborted = transactionAbortedResult();
                    sendExtendedProtocolError(aborted.sqlState, aborted.errorMessage);
                } else {
                    sendExtendedProtocolError("42712", "WITH query name \"" +
                        *duplicate + "\" specified more than once");
                }
                continue;
            }
            try {
                if (sessionSetting) {
                    // Pure conversions belong to Parse. The setting callback
                    // remains owned by Execute even when every argument is known.
                    (void)sessionSettingProjectionArguments(sessionSetting->projection, true);
                    parameterTypes = sessionSetting->parameterOids;
                    const auto column = sessionSettingProtocolColumn(sessionSetting->projection);
                    resultIdentity.emplace();
                    resultIdentity->emplace_back(column.typeOid, column.typeModifier);
                } else {
                    if (view_write::targetsView(session, syntax.parse().stmt.get())) {
                        const auto prepared = g_engine.prepareBoundQuery(session.currentDB, sql,
                            protocolMetadataParameters(session, parameterTypes));
                        view_write::validate(session, prepared);
                    }
                    notePreparedTemporaryObjectAccess(sql, session);
                    // Catalog analysis belongs to Parse, before publishing a
                    // statement. Describe must never be its first validation.
                    std::vector<PgColumnDescription> namespaceDescriptor;
                    const bool progressQuery = describeMaintenanceProgress(syntax,namespaceDescriptor);
                    if(namespaceDescriptor.empty())(void)describePreparedNamespaceCatalog(syntax,session,namespaceDescriptor,parameterTypes);
                    if(namespaceDescriptor.empty())(void)describePreparedPgStatsCatalog(syntax,session,namespaceDescriptor,parameterTypes);
                    if(namespaceDescriptor.empty())(void)describePreparedOwnedCatalog(syntax,session,namespaceDescriptor,parameterTypes);
                    if(namespaceDescriptor.empty())(void)describePreparedPgSequenceCatalog(syntax,session,namespaceDescriptor,parameterTypes);
                    if (!progressQuery) {
                        inferProtocolExpressionParameters(syntax,session,parameterTypes);
                        inferProtocolWholeScalarParameters(syntax,session,parameterTypes);
                        analyzePreparedOrderedAggregateOrExtremum(syntax,session,parameterTypes);
                        validatePreparedStoredSignatures(syntax,session,parameterTypes);
                        validatePreparedScalarArithmetic(syntax,session,parameterTypes);
                        validatePreparedRecordTextAssignments(syntax,session,parameterTypes);
                        validatePreparedColumnInputs(syntax,session,parameterTypes);
                        inferProtocolCountAndSampleParameters(syntax, session, parameterTypes);
                        inferProtocolIntervalFrameParameters(syntax, session, parameterTypes);
                        const auto* statement = syntax.parse().stmt.get();
                        const auto* with = dynamic_cast<const WithStmt*>(statement);
                        const auto* sorted = dynamic_cast<const SelectStmt*>(with ? with->statement.get() : statement);
                        if (sorted && std::any_of(sorted->orderBy.begin(), sorted->orderBy.end(),
                                [](const auto& key) { return !key.usingOp.empty(); })) {
                            ProtocolSessionScope scope(session);
                            (void)g_engine.prepareBoundQuery(session.currentDB, sql,
                                protocolMetadataParameters(session, parameterTypes), true);
                        }
                        validatePreparedBitScalarParameters(syntax,session,parameterTypes);
                        std::vector<PgColumnDescription> explainDescriptor;
                        (void)describePreparedGroupedResult(syntax, session, explainDescriptor,
                                                           parameterTypes, &parameterTypes);
                        (void)describePreparedConflictPredicateResult(syntax, session, explainDescriptor, parameterTypes);
                        (void)describePreparedRecursiveCteResult(syntax,session,explainDescriptor,parameterTypes);
                        (void)describePreparedExplainResult(syntax,session,explainDescriptor,parameterTypes);
                        (void)prepareProtocolRangeParameters(syntax, session, parameterTypes);
                        if(parameterTypes.empty()) {
                            // Whole provider analysis precedes publishing a prepared
                            // statement. A failed call never leaves a named object
                            // behind or turns its next Parse into spurious 42P05.
                            std::vector<PgColumnDescription> staticColumns;
                            if (!describePreparedSetResult(syntax,session,staticColumns) &&
                                !describePreparedQueryHostResult(syntax,session,staticColumns))
                                (void)describePreparedOrdinarySourceResult(syntax,session,staticColumns);
                        }
                    }
                    std::vector<PgColumnDescription> resultColumns;
                    if(describePreparedResult(syntax,session,resultColumns,parameterTypes)) {
                        resultIdentity.emplace();
                        for(const auto& column:resultColumns)resultIdentity->emplace_back(column.typeOid,column.typeModifier);
                    }
                    for (const auto& notice : protocolTemporalPrecisionNotices(syntax, session))
                        protocol.sendNoticeResponse(notice.message, notice.severity, notice.sqlState);
                }
            } catch (const DbError& error) {
                sendExtendedProtocolError(error.sqlState(), error.message());
                continue;
            }
            if (statement.empty()) {
                // A new unnamed statement replaces the old unnamed statement
                // and invalidates the unnamed portal. Named portals retain
                // their already-bound query text.
                session.preparedStmts.erase(statement);
                session.preparedStmtTypes.erase(statement);
                session.preparedStmtParameterOids.erase(statement);
                session.preparedStmtResultTypes.erase(statement);
                portals.erase("");
            }
            session.preparedStmts[statement] = std::move(sql);
            session.preparedStmtTypes[statement] =
                std::vector<std::string>(parameterTypes.size());
            session.preparedStmtParameterOids[statement] =
                std::move(parameterTypes);
            if(resultIdentity)session.preparedStmtResultTypes[statement]=std::move(*resultIdentity);
            else session.preparedStmtResultTypes.erase(statement);
            protocol.sendParseComplete();
            continue;
        }
        if (message.type == 'B') {
            size_t offset = 0;
            std::string portal;
            std::string statement;
            if (!PostgresProtocol::readCString(message.payload, offset, portal) ||
                !PostgresProtocol::readCString(message.payload, offset, statement)) {
                sendExtendedProtocolError("08P01", "malformed Bind message");
                extendedQueryError = true;
                continue;
            }
            const auto statementIt = session.preparedStmts.find(statement);
            const auto oidIt = session.preparedStmtParameterOids.find(statement);
            if (statementIt == session.preparedStmts.end() ||
                oidIt == session.preparedStmtParameterOids.end()) {
                sendExtendedProtocolError("26000", "prepared statement does not exist");
                extendedQueryError = true;
                continue;
            }
            const std::string& preparedSql = statementIt->second;
            const std::vector<uint32_t>& preparedParameterTypes = oidIt->second;
            const ProtocolQuerySyntax preparedSyntax(preparedSql);
            const auto sessionSetting = protocolSessionSettingQuery(preparedSql, preparedParameterTypes);
            if (sessionSetting && sessionSetting->projection.syntaxError) {
                sendExtendedProtocolError("42601", sessionSettingSyntaxError);
                continue;
            }
            auto betweenParameterTypes = preparedParameterTypes;
            bool bitBetween = false;
            try {
                if (!sessionSetting) bitBetween = prepareProtocolRangeParameters(preparedSyntax, session, betweenParameterTypes);
            }
            catch (const DbError& error) {
                sendExtendedProtocolError(error.sqlState(), error.message());
                extendedQueryError = true;
                continue;
            }
            if (offset + 2 > message.payload.size()) {
                sendExtendedProtocolError("08P01", "malformed Bind message");
                extendedQueryError = true;
                continue;
            }
            const uint16_t parameterFormatCount =
                PostgresProtocol::readUInt16(message.payload, offset);
            offset += 2;
            std::vector<uint16_t> parameterFormats;
            if (parameterFormatCount > 0) {
                if (parameterFormatCount > message.payload.size() / 2 ||
                    offset + static_cast<size_t>(parameterFormatCount) * 2 > message.payload.size()) {
                    sendExtendedProtocolError("08P01", "malformed Bind format list");
                    extendedQueryError = true;
                    continue;
                }
                parameterFormats.reserve(parameterFormatCount);
                for (uint16_t i = 0; i < parameterFormatCount; ++i) {
                    parameterFormats.push_back(
                        PostgresProtocol::readUInt16(message.payload, offset));
                    offset += 2;
                }
            }
            if (offset + 2 > message.payload.size()) {
                sendExtendedProtocolError("08P01", "malformed Bind parameter count");
                extendedQueryError = true;
                continue;
            }
            const uint16_t valueCount = PostgresProtocol::readUInt16(message.payload, offset);
            offset += 2;
            if (valueCount != preparedParameterTypes.size()) {
                sendExtendedProtocolError("08P01", "bind message supplies a different number of parameters");
                extendedQueryError = true;
                continue;
            }
            if (!parameterFormats.empty() && parameterFormats.size() != 1 &&
                parameterFormats.size() != valueCount) {
                sendExtendedProtocolError("08P01", "bind message has an invalid parameter format count");
                extendedQueryError = true;
                continue;
            }
            if (!isMaintenanceProgressQuery(preparedSql) &&
                (valueCount != 0 || SQLParser::requiresQuerySnapshot(preparedSql)) &&
                !prepareExtendedQuerySnapshot(preparedSql, sessionSetting.has_value())) {
                continue;
            }
            if (!portal.empty() && portals.count(portal) != 0) {
                sendExtendedProtocolError("42P03",
                    "portal \"" + portal + "\" already exists");
                extendedQueryError = true;
                continue;
            }
            // Replace only after statement/shape/transaction admission,
            // but before any value codec or planning can fail. Named portal
            // conflicts take precedence over invalid input values.
            portals[portal] = ProtocolPortal{};
            std::vector<std::string> literals;
            literals.reserve(valueCount);
            const auto rowCounts = sessionSetting ? ProtocolRowCounts{} : protocolRowCounts(preparedSyntax);
            const bool lowerRowCounts = rowCounts.offset || rowCounts.limit;
            std::vector<std::string> decodedCounts;
            if (lowerRowCounts) decodedCounts.resize(valueCount);
            bool bindError = false;
            std::string bindErrorMessage;
            std::string bindErrorSqlstate = "0A000";
            std::optional<CatalogManager::MetadataSnapshot> parameterCatalog;
            std::unordered_map<Oid, ProtocolParameterDeclaration> declarations;
            for (uint16_t i = 0; i < valueCount; ++i) {
                if (offset + 4 > message.payload.size()) {
                    bindError = true;
                    bindErrorMessage = "malformed Bind parameter value";
                    bindErrorSqlstate = "08P01";
                    break;
                }
                const int32_t valueLength = PostgresProtocol::readInt32(message.payload, offset);
                offset += 4;
                if (valueLength < -1 ||
                    (valueLength >= 0 &&
                     static_cast<size_t>(valueLength) > message.payload.size() - offset)) {
                    bindError = true;
                    bindErrorMessage = "malformed Bind parameter value length";
                    bindErrorSqlstate = "08P01";
                    break;
                }
                uint16_t format = 0;
                if (parameterFormats.size() == 1) format = parameterFormats.front();
                else if (parameterFormats.size() == valueCount) format = parameterFormats[i];
                if (format != 0 && format != 1) {
                    bindError = true;
                    bindErrorMessage = "unsupported parameter format code";
                    break;
                }
                try {
                    const auto oid = preparedParameterTypes[i];
                    const ProtocolParameterDeclaration* declaration = nullptr;
                    if (oid && !sessionSetting) {
                        // Each Bind sees the current labels and resolves repeated type OIDs once.
                        auto [entry, fresh] = declarations.try_emplace(oid);
                        if (fresh) {
                            if (!parameterCatalog) parameterCatalog = regtype_detail::metadata(g_engine, session.currentDB);
                            entry->second = protocolParameterDeclaration(oid, *parameterCatalog);
                        }
                        declaration = &entry->second;
                    }
                    const auto* enumType = declaration ? declaration->enumType : nullptr;
                    std::string literal = "NULL";
                    if (valueLength >= 0) {
                        std::vector<uint8_t> raw(message.payload.begin() + static_cast<std::ptrdiff_t>(offset),
                            message.payload.begin() + static_cast<std::ptrdiff_t>(offset + valueLength));
                        offset += static_cast<size_t>(valueLength);
                        std::string state;
                        literal = enumType
                            ? protocolEnumParameterLiteral(*enumType, raw, *parameterCatalog, session, bindErrorMessage)
                            : protocolParameterLiteral(oid, raw, format == 1, session, bindErrorMessage, state);
                        if (!bindErrorMessage.empty()) {
                            bindError = true;
                            bindErrorSqlstate = state.empty() ? protocolParameterErrorSqlstate(bindErrorMessage) : state;
                            break;
                        }
                    } else if (enumType && declaration->notNull) {
                        throw DbError("23502", "domain " + regtype_detail::output(oid, *parameterCatalog, &session) +
                            " does not allow null values");
                    }
                    if (lowerRowCounts && ((rowCounts.offset && rowCounts.offset->slot == i) ||
                                           (rowCounts.limit && rowCounts.limit->slot == i)))
                        decodedCounts[i] = literal;
                    // Preserve the declared type even for NULL and for protocol BIT/CHAR
                    // parameters whose typmod differs from a SQL keyword's default.
                    if (sessionSetting) {
                        const char* type = oid == 16 ? "bool" : "text";
                        literal = "CAST(" + literal + " AS \"pg_catalog\".\"" + type + "\")";
                    } else if (declaration) {
                        literal = "CAST(" + literal + " AS " + declaration->sqlName + ")";
                    }
                    literals.push_back(std::move(literal));
                } catch (const DbError& error) {
                    bindError = true;
                    bindErrorSqlstate = error.sqlState();
                    bindErrorMessage = error.message();
                    break;
                }
            }
            if (bindError) {
                sendExtendedProtocolError(bindErrorSqlstate, bindErrorMessage);
                extendedQueryError = true;
                continue;
            }
            if (offset + 2 > message.payload.size()) {
                sendExtendedProtocolError("08P01", "malformed Bind result format count");
                extendedQueryError = true;
                continue;
            }
            const uint16_t resultFormatCount = PostgresProtocol::readUInt16(message.payload, offset);
            offset += 2;
            if (offset + static_cast<size_t>(resultFormatCount) * 2 != message.payload.size()) {
                sendExtendedProtocolError("08P01", "malformed Bind result format list");
                extendedQueryError = true;
                continue;
            }
            std::vector<uint16_t> resultFormats;
            resultFormats.reserve(resultFormatCount);
            for (uint16_t i = 0; i < resultFormatCount; ++i) {
                const uint16_t format = PostgresProtocol::readUInt16(message.payload, offset);
                offset += 2;
                if (format > 1) {
                    sendExtendedProtocolError("08P01", "unsupported result format code");
                    extendedQueryError = true;
                    resultFormats.clear();
                    break;
                }
                resultFormats.push_back(format);
            }
            if (extendedQueryError) continue;
            std::string expandedSql;
            std::string substitutionError;
            std::optional<DbError> rowCountError;
            std::string loweredSql;
            try {
                if (lowerRowCounts)
                    loweredSql = lowerProtocolRowCounts(preparedSyntax, rowCounts, preparedParameterTypes,
                        decodedCounts, rowCountError);
            } catch (const DbError& failure) {
                sendExtendedProtocolError(failure.sqlState(), failure.message());
                continue;
            }
            if (SQLParser::classify(preparedSql) == SqlCommand::Prepare) {
                expandedSql = preparedSql;
            } else if (!dbms::ps_substituteDollarParams(
                    lowerRowCounts ? loweredSql : preparedSql, literals, expandedSql, substitutionError)) {
                sendExtendedProtocolError("42P02", substitutionError);
                extendedQueryError = true;
                continue;
            }
            try {
                // Bind planning may fold immutable primitive expressions.
                // Evaluate only after the *whole* AST proves that it contains
                // no relation, routine, parameter or opaque SQL child. This
                // cannot execute a stored writer or a CTE during preparation.
                SQLParser parser;
                auto parsed = parser.parseForBinding(expandedSql);
                if (parsed.success && parsed.stmt &&
                    (SQLParser::isDatabaseIndependentQuery(*parsed.stmt) ||
                     (bitBetween && protocolConstantBitBetween(*parsed.stmt,session)))) {
                    const auto& select = static_cast<const SelectStmt&>(*parsed.stmt);
                    ExprEvaluator evaluator;
                    RowContext row;
                    for (const auto& item : select.selectList)
                        (void)evaluator.eval(item.expr, row);
                    if (select.whereClause) (void)evaluator.eval(select.whereClause, row);
                    for (const auto& item : select.orderBy)
                        (void)evaluator.eval(item.expr, row);
                    for (const auto& expression : select.distinctOn)
                        (void)evaluator.eval(expression, row);
                }
            } catch (const DbError& error) {
                sendExtendedProtocolError(error.sqlState(), error.message());
                continue;
            }
            try {
                const auto fixed=session.preparedStmtResultTypes.find(statement);
                if(fixed!=session.preparedStmtResultTypes.end()) {
                    std::vector<PgColumnDescription> current;
                    const bool available=describePreparedResult(preparedSyntax,session,current,preparedParameterTypes);
                    std::vector<std::pair<uint32_t,int32_t>> identity;
                    for(const auto& column:current)identity.emplace_back(column.typeOid,column.typeModifier);
                    if(!available || identity!=fixed->second)
                        throw DbError("0A000","cached plan must not change result type");
                }
            } catch(const DbError& error) {
                sendExtendedProtocolError(error.sqlState(),error.message());
                extendedQueryError=true;continue;
            }
            portals[portal] = ProtocolPortal{
                statement, std::move(expandedSql), preparedSql,
                preparedParameterTypes, std::move(resultFormats)};
            portals[portal].rowCountError = std::move(rowCountError);
            protocol.sendBindComplete();
            continue;
        }
        if (message.type == 'E') {
            size_t offset = 0;
            std::string portal;
            if (!PostgresProtocol::readCString(message.payload, offset, portal)) {
                sendExtendedProtocolError("08P01", "malformed Execute message");
                extendedQueryError = true;
                continue;
            }
            if (offset + 4 != message.payload.size()) {
                sendExtendedProtocolError("08P01", "malformed Execute max-rows field");
                extendedQueryError = true;
                continue;
            }
            const int32_t maxRows = PostgresProtocol::readInt32(message.payload, offset);
            if (maxRows < 0) {
                sendExtendedProtocolError("08P01", "negative portal row limit");
                extendedQueryError = true;
                continue;
            }
            auto portalIt = portals.find(portal);
            if (portalIt == portals.end()) {
                sendExtendedProtocolError("34000", "portal does not exist");
                extendedQueryError = true;
                continue;
            }
            if (!portalIt->second.defined) {
                if (!protocol.sendEmptyQueryResponse()) extendedQueryError = true;
                continue;
            }
            // A buffered/suspended result cannot bypass the transaction's
            // failure state merely because its query already executed.
            if (transactionFailed && !isTransactionRecoveryCommand(portalIt->second.sql)) {
                sendExtendedProtocolError("25P02",
                    "current transaction is aborted, commands ignored until end of transaction block");
                continue;
            }
            if (!portalIt->second.executed &&
                (isStandaloneDiscardAllStatement(portalIt->second.sql) ||
                 isStandaloneCompatibilityModeSetting(portalIt->second.sql) ||
                 isStandaloneCanonicalLockTableStatement(portalIt->second.sql, session)) &&
                extendedImplicitTransaction && !extendedImplicitExecuted &&
                !transactionFailed) {
                // Finishing the planning transaction expires all its
                // portals. Keep only this utility's value state, never a
                // reference into the map that the completion clears.
                ProtocolPortal utilityPortal = portalIt->second;
                const QueryResult completion = finishExtendedImplicitTransaction(false);
                if (completion.error) {
                    sendExtendedProtocolError(completion.sqlState, completion.errorMessage);
                    extendedQueryError = true;
                    continue;
                }
                portalIt = portals.emplace(portal, std::move(utilityPortal)).first;
            }
            auto& portalState = portalIt->second;
            if (portalState.rowCountError) {
                const auto& failure = *portalState.rowCountError;
                sendExtendedProtocolError(failure.sqlState(), failure.message());
                continue;
            }
            if (!portalState.executed) {
                CopyWirePlan copyPlan = parseCopyWirePlan(portalState.sql);
                if (copyPlan.matched && !copyPlan.error.empty()) {
                    if (g_engine.inTransaction()) {
                        (void)abortActiveTransaction();
                        transactionFailed = true;
                    }
                    protocol.sendErrorResponse(
                        "ERROR", copyPlan.sqlState, copyPlan.error);
                    portalState.executed = true;
                    portalState.completed = true;
                    extendedQueryError = true;
                    continue;
                }
                if (copyPlan.wire) {
                    if (maxRows != 0) {
                        if (g_engine.inTransaction()) {
                            (void)abortActiveTransaction();
                            transactionFailed = true;
                        }
                        protocol.sendErrorResponse(
                            "ERROR", "0A000",
                            "wire COPY does not support portal row limits");
                        portalState.executed = true;
                        portalState.completed = true;
                        extendedQueryError = true;
                        continue;
                    }
                    if (std::any_of(
                            portalState.resultFormats.begin(),
                            portalState.resultFormats.end(),
                            [](uint16_t format) { return format != 0; })) {
                        if (g_engine.inTransaction()) {
                            (void)abortActiveTransaction();
                            transactionFailed = true;
                        }
                        protocol.sendErrorResponse(
                            "ERROR", "0A000",
                            "wire COPY binary result format is not supported");
                        portalState.executed = true;
                        portalState.completed = true;
                        extendedQueryError = true;
                        continue;
                    }
                    if (!g_engine.inTransaction()) {
                        QueryResult beginResult = executeForProtocol("BEGIN");
                        if (beginResult.error) {
                            protocol.sendErrorResponse(
                                "ERROR", beginResult.sqlState,
                                beginResult.errorMessage);
                            portalState.executed = true;
                            portalState.completed = true;
                            extendedQueryError = true;
                            continue;
                        }
                        extendedImplicitTransaction = true;
                        extendedImplicitExecuted = false;
                    }
                    if (extendedImplicitTransaction) extendedImplicitExecuted = true;
                    CopyExecutionOutcome copy =
                        executeCopyWire(std::move(copyPlan));
                    portalState.executed = true;
                    portalState.completed = true;
                    if (!copy.connectionOk) break;
                    if (!copy.success) {
                        extendedQueryError = true;
                        if (copy.failedInExistingTransaction) {
                            transactionFailed = true;
                        }
                    }
                    if (copy.syncConsumed && !finishExtendedSync()) break;
                    continue;
                }
                if (!g_engine.inTransaction() &&
                    // This owned monitoring source reads only the backend
                    // registry and committed role state. Starting a physical
                    // database transaction here would prevent observing a
                    // FULL rewrite that currently owns that database.
                    !isMaintenanceProgressQuery(portalState.preparedSql) &&
                    !isTransactionControlStatement(portalState.sql) &&
                    !SQLParser::isSetTransactionStatement(portalState.sql) &&
                    !isStandaloneDiscardAllStatement(portalState.sql) &&
                    !isStandaloneCompatibilityModeSetting(portalState.sql) &&
                    !isStandaloneCanonicalLockTableStatement(portalState.sql, session)) {
                    QueryResult beginResult = executeForProtocol("BEGIN");
                    if (beginResult.error) {
                        protocol.sendErrorResponse(
                            "ERROR", beginResult.sqlState,
                            beginResult.errorMessage);
                        extendedQueryError = true;
                        continue;
                    }
                    extendedImplicitTransaction = true;
                    extendedImplicitExecuted = false;
                }
                updateProcessInfo(pid, "Query", "active",
                                  trimText(portalState.sql));
                // Extended Parse already analyzed direct type declarations.
                // Rebinding/executing the portal must not repeat their notice.
                portalState.result = executeForProtocol(portalState.sql, true,
                    portalState.parameterOids.empty(),
                    std::all_of(portalState.resultFormats.begin(),portalState.resultFormats.end(),
                        [](uint16_t format){return format<=1;}) &&
                    std::any_of(portalState.resultFormats.begin(),portalState.resultFormats.end(),
                        [](uint16_t format){return format==1;}) &&
                    (!portalState.result.resultSet || portalState.resultFormats.size()<=1 ||
                        portalState.resultFormats.size()==portalState.result.columns.size()));
                if (extendedImplicitTransaction) extendedImplicitExecuted = true;
                updateProcessIdle();
                portalState.executed = true;
            }
            if (!sendPendingNotifications(protocol, session.pid)) break;
            QueryResult& result = portalState.result;
            for (const auto& notice : result.notices) {
                protocol.sendNoticeResponse(notice.message, notice.severity,
                                            notice.sqlState);
            }
            result.notices.clear();
            const auto sendExecuteRows = [&](const std::vector<PgColumnDescription>& columns,
                                             size_t first, size_t count) {
                PostgresProtocol::DataRowBatch batch(protocol, columns);
                bool sent = true;
                try {
                    for (size_t i = 0; i < count && sent; ++i)
                        sent = appendResultRow(batch, result, first + i);
                } catch (const DbError& error) {
                    // A valid binary format can still encounter bad bytes in
                    // a stored value. Keep previously accepted rows, not the
                    // partial DataRow from the failed value.
                    (void)batch.flush();
                    sendExtendedProtocolError(error.sqlState(), error.message());
                    return false;
                }
                if (!batch.flush() || !sent) {
                    sendExtendedProtocolError("0A000", "binary result type is not supported");
                    return false;
                }
                return true;
            };
            if (result.error) {
                // An unbounded Execute can deliver the typed SELECT prefix
                // accepted before a runtime error, without a success tag.
                // Row-limited portal execution still needs a live cursor;
                // do not exceed its quota with an already buffered prefix.
                if (maxRows == 0 && result.resultSet && !result.rows.empty()) {
                    auto columns = result.columnDescriptions;
                    if (columns.size() != result.columns.size()) {
                        columns.clear();
                        for (const auto& name : result.columns) columns.push_back(PgColumnDescription{name});
                    }
                    if (!portalState.resultFormats.empty() && portalState.resultFormats.size() != 1 &&
                        portalState.resultFormats.size() != columns.size()) {
                        sendExtendedProtocolError("08P01", "result format count does not match result columns");
                        continue;
                    }
                    for (size_t i = 0; i < columns.size(); ++i)
                        if (!portalState.resultFormats.empty()) columns[i].formatCode = static_cast<int16_t>(
                            portalState.resultFormats[portalState.resultFormats.size() == 1 ? 0 : i]);
                    applyTypedResultCodecMetadata(columns,result.typedRowDescriptor);
                    if (!sendExecuteRows(columns, portalState.rowOffset, result.rows.size() - portalState.rowOffset))
                        continue;
                    portalState.rowOffset = result.rows.size();
                }
                protocol.sendErrorResponse("ERROR", result.sqlState, result.errorMessage);
                extendedQueryError = true;
            }
            else if (result.resultSet) {
                std::vector<PgColumnDescription> columns = result.columnDescriptions;
                if (columns.size() != result.columns.size()) {
                    columns.clear();
                    for (const auto& name : result.columns) {
                        columns.push_back(PgColumnDescription{name});
                    }
                }
                if (!portalState.resultFormats.empty() &&
                    portalState.resultFormats.size() != 1 &&
                    portalState.resultFormats.size() != columns.size()) {
                    sendExtendedProtocolError("08P01", "result format count does not match result columns");
                    extendedQueryError = true;
                    continue;
                }
                if (portalState.resultFormats.size() == 1) {
                    for (auto& column : columns) {
                        column.formatCode = static_cast<int16_t>(portalState.resultFormats.front());
                    }
                } else if (!portalState.resultFormats.empty()) {
                    for (size_t i = 0; i < columns.size(); ++i) {
                        columns[i].formatCode = static_cast<int16_t>(portalState.resultFormats[i]);
                    }
                }
                applyTypedResultCodecMetadata(columns,result.typedRowDescriptor);
                const size_t remaining = result.rows.size() - portalState.rowOffset;
                const size_t batchSize = maxRows == 0
                                             ? remaining
                                             : std::min(remaining, static_cast<size_t>(maxRows));
                if (!sendExecuteRows(columns, portalState.rowOffset, batchSize)) continue;
                portalState.rowOffset += batchSize;
                if (portalState.rowOffset < result.rows.size()) {
                    protocol.sendPortalSuspended();
                } else {
                    portalState.completed = true;
                    protocol.sendCommandComplete(result.commandTag);
                }
            } else {
                portalState.completed = true;
                if (result.commandTag.empty()) {
                    protocol.sendEmptyQueryResponse();
                } else {
                    protocol.sendCommandComplete(result.commandTag);
                }
            }
            if (!result.error && isStandaloneDiscardAllStatement(portalState.sql)) {
                // DISCARD ALL commits immediately, even before Sync/Flush.
                portals.clear();
                extendedImplicitTransaction = false;
                extendedImplicitExecuted = false;
            }
            clearExtendedQueryTimeout();
            continue;
        }
        if (message.type == 'D') {
            if (message.payload.empty()) {
                sendExtendedProtocolError("08P01", "malformed Describe message");
                extendedQueryError = true;
                continue;
            }
            const char target = static_cast<char>(message.payload[0]);
            size_t offset = 1;
            std::string name;
            if (!PostgresProtocol::readCString(message.payload, offset, name) ||
                offset != message.payload.size()) {
                sendExtendedProtocolError("08P01", "malformed Describe message");
                extendedQueryError = true;
                continue;
            }
            if (target == 'S') {
                const auto statementIt = session.preparedStmts.find(name);
                const auto oidIt = session.preparedStmtParameterOids.find(name);
                if (statementIt == session.preparedStmts.end() ||
                    oidIt == session.preparedStmtParameterOids.end()) {
                    sendExtendedProtocolError("26000", "prepared statement does not exist");
                    extendedQueryError = true;
                    continue;
                }
                std::vector<PgColumnDescription> columns;
                bool hasColumns;
                try {
                    hasColumns = describePreparedResult(ProtocolQuerySyntax(statementIt->second), session,
                                                        columns, oidIt->second);
                } catch (const DbError& error) {
                    sendExtendedProtocolError(error.sqlState(), error.message());
                    continue;
                }
                if (transactionFailed && hasColumns) {
                    sendExtendedProtocolError("25P02",
                        "current transaction is aborted, commands ignored until end of transaction block");
                    continue;
                }
                if (!protocol.sendParameterDescription(oidIt->second) ||
                    !(hasColumns ? protocol.sendRowDescription(columns)
                                 : protocol.sendNoData())) {
                    extendedQueryError = true;
                }
                continue;
            }
            if (target == 'P') {
                auto portalIt = portals.find(name);
                if (portalIt == portals.end()) {
                    sendExtendedProtocolError("34000", "portal does not exist");
                    extendedQueryError = true;
                    continue;
                }
                if (!portalIt->second.defined) {
                    if (!protocol.sendNoData()) extendedQueryError = true;
                    continue;
                }
                std::vector<PgColumnDescription> columns;
                bool hasColumns;
                try {
                    hasColumns = describePreparedResult(ProtocolQuerySyntax(portalIt->second.preparedSql), session, columns,
                                                        portalIt->second.parameterOids);
                } catch (const DbError& error) {
                    sendExtendedProtocolError(error.sqlState(), error.message());
                    continue;
                }
                if (transactionFailed && hasColumns) {
                    sendExtendedProtocolError("25P02",
                        "current transaction is aborted, commands ignored until end of transaction block");
                    continue;
                }
                if (!hasColumns) {
                    if (!protocol.sendNoData()) extendedQueryError = true;
                    continue;
                }
                const auto& formats = portalIt->second.resultFormats;
                if (!formats.empty() && formats.size() != 1 &&
                    formats.size() != columns.size()) {
                    sendExtendedProtocolError("08P01",
                        "result format count does not match result columns");
                    extendedQueryError = true;
                    continue;
                }
                for (size_t i = 0; i < columns.size(); ++i) {
                    if (!formats.empty()) columns[i].formatCode =
                        static_cast<int16_t>(formats.size() == 1
                                                 ? formats.front() : formats[i]);
                }
                if (!protocol.sendRowDescription(columns)) extendedQueryError = true;
                continue;
            }
            sendExtendedProtocolError("08P01", "invalid Describe target");
            extendedQueryError = true;
            continue;
        }
        if (message.type == 'C') {
            if (message.payload.empty()) {
                sendExtendedProtocolError("08P01", "malformed Close message");
                extendedQueryError = true;
                continue;
            }
            const char target = static_cast<char>(message.payload[0]);
            size_t offset = 1;
            std::string name;
            if (!PostgresProtocol::readCString(message.payload, offset, name) ||
                offset != message.payload.size()) {
                sendExtendedProtocolError("08P01", "malformed Close message");
                extendedQueryError = true;
                continue;
            }
            if (target == 'S') {
                // A bound portal owns its query independently. Closing the
                // source statement must not invalidate an existing portal.
                session.preparedStmts.erase(name);
                session.preparedStmtTypes.erase(name);
                session.preparedStmtParameterOids.erase(name);
                session.preparedStmtResultTypes.erase(name);
            } else if (target == 'P') {
                portals.erase(name);
            } else {
                sendExtendedProtocolError("08P01", "invalid Close target");
                extendedQueryError = true;
                continue;
            }
            protocol.sendCloseComplete();
            continue;
        }
        if (message.type == 'S') {
            if (!message.payload.empty()) {
                sendExtendedProtocolError("08P01",
                                           "malformed Sync message");
                protocol.sendReadyForQuery(readyStatus());
                extendedQueryError = false;
                continue;
            }
            if (!finishExtendedSync()) break;
            continue;
        }
        if (message.type == 'H') {
            if (!message.payload.empty()) {
                sendExtendedProtocolError("08P01",
                                           "malformed Flush message");
                extendedQueryError = true;
            }
            continue;
        }
        sendExtendedProtocolError("08P01", "unsupported frontend message");
        extendedQueryError = true;
    }

    unregisterProcess(pid);
}

} // namespace

void attachPreparedProjectionOrigins(QueryRowDescriptor& columns, const PreparedQuery& query,
    const Session& session) {
    visitPreparedProjectionOrigins(columns.size(),query,session,[&](size_t i, uint32_t relation, uint16_t attribute) {
        if (relation && attribute) {
            columns[i].physicalRelationOid=relation;
            columns[i].physicalAttributeNumber=static_cast<int16_t>(attribute);
        }
    });
}

namespace {

std::string environmentOr(const char* name, const char* fallback) {
    const char* value = std::getenv(name);
    return value && *value ? value : fallback;
}

} // namespace

void requestServerShutdown() {
    g_serverStopRequested.store(true, std::memory_order_relaxed);
    const int listenFd = g_listenFd.load(std::memory_order_relaxed);
    if (listenFd >= 0) ::shutdown(listenFd, SHUT_RDWR);
    shutdownActiveClients();
}

bool serverShutdownRequested() {
    return g_signalStopRequested != 0 ||
           g_serverStopRequested.load(std::memory_order_relaxed);
}

bool startServer(int port, bool allowPlaintext) {
    return startServer(port, allowPlaintext, nullptr);
}

bool startServer(int port, bool allowPlaintext, CopyQueryFactory openCopyQuery) {
    g_serverStopRequested.store(false, std::memory_order_relaxed);
    g_signalStopRequested = 0;

    // TLS is fail-closed. Certificate paths are deployment configuration, not
    // generated at runtime, so a fresh server cannot accidentally expose a
    // private key or downgrade an authenticated connection to plaintext.
    TLSServerContext tlsCtx;
    std::string certFile = environmentOr("DBMS_TLS_CERT", "server.crt");
    std::string keyFile = environmentOr("DBMS_TLS_KEY", "server.key");
    if (std::filesystem::exists(certFile) && std::filesystem::exists(keyFile)) {
        if (tlsCtx.init(certFile, keyFile)) {
            std::cout << "TLS encryption enabled (certificate: " << certFile << ")" << std::endl;
        } else {
            std::cerr << "TLS initialization failed; refusing to start" << std::endl;
        }
    } else if (!allowPlaintext) {
        std::cerr << "TLS certificate/key not found (DBMS_TLS_CERT=" << certFile
                  << ", DBMS_TLS_KEY=" << keyFile
                  << "); refusing to start without --insecure" << std::endl;
        return false;
    }

    if (!isServerTransportAllowed(tlsCtx.enabled(), allowPlaintext)) {
        std::cerr << "TLS is unavailable; refusing to start without --insecure" << std::endl;
        return false;
    }

    int serverFd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (serverFd < 0) {
        std::cerr << "Failed to create socket" << std::endl;
        return false;
    }

    int opt = 1;
    ::setsockopt(serverFd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(static_cast<uint16_t>(port));

    if (::bind(serverFd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        std::cerr << "Failed to bind to port " << port << std::endl;
        ::close(serverFd);
        return false;
    }

    if (::listen(serverFd, 10) < 0) {
        std::cerr << "Failed to listen" << std::endl;
        ::close(serverFd);
        return false;
    }

    ServerSignalGuard signalGuard;
    if (!signalGuard.install()) {
        std::cerr << "Failed to install server signal handlers" << std::endl;
        ::close(serverFd);
        return false;
    }
    g_listenFd.store(serverFd, std::memory_order_relaxed);

    std::cout << "DBMS server (version " << DBMS_VERSION_STRING
              << ", compatibility mode "
              << dbms::defaultCompatibilityMode()
              << ") listening on port " << port;
    if (tlsCtx.enabled()) {
        std::cout << " (TLS enabled)";
    } else {
        std::cout << " (INSECURE plaintext; explicitly enabled)";
    }
    std::cout << std::endl;
    std::cout << "note: this is not a PostgreSQL server cluster; the data "
                 "directory layout, wire defaults and tooling differ"
              << std::endl;

    struct Worker {
        std::thread thread;
        std::shared_ptr<std::atomic<bool>> done;
    };
    std::vector<std::unique_ptr<Worker>> workers;
    auto reapWorkers = [&]() {
        for (auto it = workers.begin(); it != workers.end();) {
            if (!(*it)->done->load(std::memory_order_acquire)) {
                ++it;
                continue;
            }
            (*it)->thread.join();
            it = workers.erase(it);
        }
    };

    bool acceptLoopHealthy = true;
    while (!serverShutdownRequested()) {
        reapWorkers();
        struct pollfd listenPoll{};
        listenPoll.fd = serverFd;
        listenPoll.events = POLLIN;
        const int pollResult = ::poll(&listenPoll, 1, 250);
        if (pollResult < 0) {
            if (errno == EINTR) continue;
            std::cerr << "Listen poll failed: " << std::strerror(errno) << std::endl;
            acceptLoopHealthy = false;
            break;
        }
        if (pollResult == 0 || serverShutdownRequested()) continue;
        sockaddr_in clientAddr{};
        socklen_t clientLen = sizeof(clientAddr);
        int clientFd = ::accept(serverFd, reinterpret_cast<sockaddr*>(&clientAddr), &clientLen);
        if (clientFd < 0) {
            if (serverShutdownRequested() || errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) continue;
            std::cerr << "Accept failed: " << std::strerror(errno) << std::endl;
            acceptLoopHealthy = false;
            break;
        }

        if (!tryReserveConnectionSlot()) {
            // Refuse immediately. A rejected connection must not consume a
            // worker slot while waiting for a client that cannot be served.
            ::shutdown(clientFd, SHUT_RDWR);
            ::close(clientFd);
            g_stats.rejectedConnections++;
            continue;
        }
        auto& pool = ConnectionPool::instance();
        if (!pool.tryReserveClientSlot()) {
            // Pool-level client limit (max_client_conn) reached.
            ::shutdown(clientFd, SHUT_RDWR);
            ::close(clientFd);
            releaseConnectionSlot();
            g_stats.rejectedConnections++;
            continue;
        }
        std::string clientHost = inet_ntoa(clientAddr.sin_addr);
        clientHost += ":" + std::to_string(ntohs(clientAddr.sin_port));

        // Disable Nagle on the accepted socket: protocol responses are
        // written as several small sends (row data, then command status,
        // then ReadyForQuery).  With Nagle + the client's delayed ACK the
        // second segment waits out the ~40ms delayed-ACK timer, which
        // showed up as a flat 41ms floor on EVERY statement — including
        // an empty query — and compounded into multi-second stalls under
        // concurrent load.
        int nodelay = 1;
        ::setsockopt(clientFd, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));

        registerClientFd(clientFd);
        auto done = std::make_shared<std::atomic<bool>>(false);
        try {
            auto worker = std::make_unique<Worker>();
            worker->done = done;
            worker->thread = std::thread([clientFd, &tlsCtx, allowPlaintext, clientHost, done, openCopyQuery]() {
                struct SlotGuard {
                    ~SlotGuard() {
                        ConnectionPool::instance().releaseClientSlot();
                        releaseConnectionSlot();
                    }
                } slotGuard;
                SecureSocket socket;
                bool cancelRequest = false;
                if (!establishClientTransport(clientFd, tlsCtx, allowPlaintext,
                                              socket, cancelRequest)) {
                    if (socket.fd < 0) ::close(clientFd);
                    if (!cancelRequest) {
                        std::cerr << "client transport negotiation failed" << std::endl;
                    }
                } else {
                    handleClient(std::move(socket), clientHost, openCopyQuery);
                }
                // Close before removing the descriptor from the shutdown
                // registry. Otherwise a new accept could reuse this fd and
                // the SecureSocket destructor would close the new client.
                socket.close();
                unregisterClientFd(clientFd);
                done->store(true, std::memory_order_release);
            });
            workers.push_back(std::move(worker));
        } catch (...) {
            unregisterClientFd(clientFd);
            ::shutdown(clientFd, SHUT_RDWR);
            ::close(clientFd);
            pool.releaseClientSlot();
            releaseConnectionSlot();
            std::cerr << "Failed to create client worker" << std::endl;
            acceptLoopHealthy = false;
            requestServerShutdown();
            break;
        }
    }

    g_listenFd.store(-1, std::memory_order_relaxed);
    ::close(serverFd);
    shutdownActiveClients();
    for (auto& worker : workers) worker->thread.join();
    ConnectionPool::instance().shutdown();
    return acceptLoopHealthy;
}

} // namespace dbms
