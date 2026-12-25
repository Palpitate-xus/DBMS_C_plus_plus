#include "process/AdvisoryFunctions.h"
#include "commands/RoutineStore.h"
#include "commands/TableManage.h"
#include "expression/function_namespace.h"
#include "parser/ast.h"
#include "process/OutputCapture.h"
#include "common/DbError.h"
#include "expression/ExprEvaluator.h"
#include "utils/Session.h"

#include <atomic>
#include <charconv>

namespace dbms {

uint64_t advisoryOwner(Session& session) {
    if (session.advisoryOwnerId != 0) return session.advisoryOwnerId;
    if (session.pid != 0) session.advisoryOwnerId = session.pid;
    else {
        static std::atomic<uint64_t> nextOwner{UINT64_C(1) << 63};
        session.advisoryOwnerId = nextOwner.fetch_add(1);
    }
    return session.advisoryOwnerId;
}

namespace {
template<typename T>
T keyPart(const ExprValue& argument) {
    // The scalar resolver already converted the datum to int4 or int8.
    T value{};
    const char* first = argument.value.data();
    const char* end = first + argument.value.size();
    const auto result = std::from_chars(first, end, value);
    if (result.ec == std::errc::result_out_of_range)
        throw DbError("22003", "advisory lock key out of range");
    if (result.ec != std::errc{} || result.ptr != end)
        throw DbError("22P02", "invalid integer advisory lock key");
    return value;
}

struct ImplicitTransaction {
    uint64_t owner;
    ~ImplicitTransaction() {
        if (owner) advisoryLockManager().releaseTransaction(owner);
    }
};
} // namespace

ExprValue invokeAdvisory(const AdvisoryFunction& function,
                         const std::vector<ExprValue>& args, StorageEngine& engine) {
    using Action = AdvisoryFunction::Action;
    if (function.takesKey() ? (args.empty() || args.size() > 2) : !args.empty())
        throw DbError("42883", "function does not exist: " + std::string(function.name));
    for (const auto& arg : args)
        if (arg.isNull) return {function.returnsBoolean() ? "boolean" : "void", "", true};

    auto* session = currentSession();
    if (!session || session->currentDB.empty())
        throw DbError("08003", "advisory locks require a database connection");
    const auto owner = advisoryOwner(*session);
    auto& manager = advisoryLockManager();
    if (function.action == Action::UnlockAll) {
        manager.releaseSession(owner);
        return {"void", ""};
    }

    const bool pair = args.size() == 2;
    const AdvisoryLockKey key{
        session->currentDB, pair ? AdvisoryKeySpace::IntPair : AdvisoryKeySpace::BigInt,
        pair ? keyPart<int32_t>(args[0]) : keyPart<int64_t>(args[0]),
        pair ? keyPart<int32_t>(args[1]) : 0};
    if (function.action == Action::Unlock) {
        const bool released = manager.unlockSession(key, owner, function.mode);
        if (!released)
            emitWarning(function.mode == AdvisoryLockMode::Shared
                ? "you don't own a lock of type ShareLock"
                : "you don't own a lock of type ExclusiveLock");
        return {"boolean", released ? "t" : "f"};
    }

    const bool implicit = function.scope == AdvisoryLockScope::Transaction && !engine.inTransaction();
    if (implicit) manager.beginTransaction(owner);
    const ImplicitTransaction cleanup{implicit ? owner : 0};
    const bool acquired = manager.acquire(key, owner, function.scope, function.mode,
                                          function.action == Action::Lock);
    if (function.returnsBoolean()) return {"boolean", acquired ? "t" : "f"};
    return {"void", ""};
}

// The statement already has a parsed tree. Only a single, unconditional
// call with plain integer constants can skip general expression binding.
// Casts, parameters, typed NULLs and overloaded names need the full resolver.
std::optional<AdvisoryProjection> simpleAdvisoryProjection(
    const SelectStmt& select, Session& session, StorageEngine& engine) {
    if (select.selectList.size() != 1 || select.fromClause) return std::nullopt;
    const auto& item = select.selectList.front();
    const auto* call = dynamic_cast<const FunctionCallExpr*>(item.expr.get());
    if (!call || (!call->schema.empty() && call->schema != "pg_catalog")) return std::nullopt;
    const auto* function = advisoryFunction(call->funcName);
    if (!function || select.functionSourceProducer || select.whereClause ||
        !select.groupBy.empty() || !select.groupByElems.empty() || select.groupingClause ||
        select.having || !select.orderBy.empty() || select.hasRowCountClause ||
        select.limit || select.offset || select.limitExpr || select.offsetExpr ||
        select.fetchFirst || select.withTies || select.setOp != SetOp::None ||
        select.setOpLhs || select.setOpRhs || !select.valuesRows.empty() ||
        !select.locking.empty() || !select.ctes.empty() || select.distinct ||
        !select.distinctOn.empty() || !select.windowDefs.empty() || call->hasOver ||
        call->distinct || call->filter || !call->orderBy.empty() ||
        !call->aggregateOrderKeys.empty() || !call->namedArgs.empty() ||
        call->setReturning || !call->resolvedResultType.empty()) return std::nullopt;
    const auto count = call->args.size();
    if (function->takesKey() ? (count != 1 && count != 2) : count != 0)
        return std::nullopt;
    if (!item.alias.empty() && (item.alias.size() > 63 ||
        item.alias.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_") != std::string::npos))
        return std::nullopt;

    std::vector<ExprValue> args;
    args.reserve(count);
    for (const auto& arg : call->args) {
        const auto* literal = dynamic_cast<const LiteralExpr*>(arg.get());
        if (!literal || !literal->typeName.empty() || literal->arraySubquery ||
            literal->preparedSubquery || literal->parenthesizedQuery()) return std::nullopt;
        const auto& text = literal->value;
        int64_t key{};
        const char* end = text.data() + text.size();
        const auto parsed = std::from_chars(text.data(), end, key);
        if (parsed.ec != std::errc{} || parsed.ptr != end ||
            (count == 2 && (key < INT32_MIN || key > INT32_MAX))) return std::nullopt;
        args.emplace_back(count == 2 ? "integer" : "bigint", text);
    }

    if (call->schema.empty()) {
        const auto ownership = engine.catalogReadOwnership(session.currentDB);
        if (!ownership.mayReadCurrentFiles || ownership.lifetime) return std::nullopt;
        const RoutineStore routines(session.currentDB);
        for (const auto& schema : configuredFunctionNamespaces())
            if (schema != "pg_catalog" && routines.mayHaveCandidates(schema, call->funcName))
                return std::nullopt;
    }
    auto result = invokeAdvisory(*function, args, engine);
    return AdvisoryProjection{item.alias.empty() ? call->funcName : item.alias,
                              std::move(result.typeName), std::move(result.value), result.isNull};
}

} // namespace dbms
