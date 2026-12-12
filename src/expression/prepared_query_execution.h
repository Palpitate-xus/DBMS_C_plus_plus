#pragma once

#include "parser/query_binding.h"
#include "common/DbError.h"
#include <map>
#include <memory>
#include <set>

namespace dbms {
class Operator;
// Execution-owned typed stream. Constructing/describing a cursor is pure;
// next() opens its actual plan lazily. Explicit close preserves SQL errors,
// whereas destruction must not throw. It borrows the caller's transaction.
class PreparedQueryCursor {
public:
    virtual ~PreparedQueryCursor() = default;
    virtual const QueryRowDescriptor& descriptor() const = 0;
    virtual bool next(std::vector<ExprValue>& row) = 0;
    virtual void close() = 0;
    // A plan-backed cursor reports the same graph it actually executes.
    virtual Operator* plan() const { return nullptr; }
    virtual bool supportsRestart() const { return false; }
    // Only cursors with execution state safe to reuse across scalar
    // invocations opt in. The caller checks again before each restart.
    virtual bool canReuseScalarPlan() const { return false; }
    // Rebind one original correlated query site without replacing its actual
    // operator graph. The prior invocation must have been closed first.
    virtual void restart(const RowContext&) { throw DbError("0A000","prepared cursor cannot rebind its caller row"); }
};
using PreparedQueryRows = std::vector<std::vector<ExprValue>>;
using PreparedChildExecutor = std::function<PreparedQueryRows(const Stmt*, const RowContext&, size_t)>;
using PreparedChildCursorFactory = std::function<std::unique_ptr<PreparedQueryCursor>(const Stmt*, const RowContext&)>;

// Execution-local keys of already reached equality inputs. They may
// discard a pair, but the original equality decides every possible match.
class PreparedJoinKeyFilter {
public:
    static std::shared_ptr<PreparedJoinKeyFilter> prepareArrayUsing(const PreparedQuery&,
        const std::vector<ExprPtr>& comparisons);
    static std::shared_ptr<PreparedJoinKeyFilter> prepareIntegerEquality(const PreparedQuery&,
        const Expr* condition, const std::vector<size_t>& left, const std::vector<size_t>& right);
    bool mayMatch(size_t leftOrdinal, const RowContext& left,
                  size_t rightOrdinal, const RowContext& right);
    // Called only once the original right source reports EOF. Later left
    // rows can seek to a possible match in that same materialized source.
    void finishRightScan();
    size_t nextRight(size_t leftOrdinal, const RowContext& left, size_t next,
                     const std::vector<RowContext>* materializedRight = nullptr);
    bool lookupBuilt() const { return lookupState_ == LookupState::Sorted || directLookup(); }
    bool directLookup() const { return lookupState_ == LookupState::Direct; }
    void reset();

private:
    using Cell = std::pair<size_t, size_t>;
    struct Key {
        Cell left, right;
        const char* type;
        const char* elementType;
        uint32_t codecOid;
        unsigned bits;
    };
    struct Fingerprint {
        enum class State { Unavailable, Null, Value } state = State::Unavailable;
        uint64_t hash = 0;
    };
    struct IntegerRun {
        uint64_t first = 0;
        size_t count = 0;
        bool ascending = true;
    };
    explicit PreparedJoinKeyFilter(std::vector<Key> keys) : keys_(std::move(keys)) {
        if (!keys_.front().elementType) rightRun_.emplace();
    }
    Fingerprint fingerprint(const RowContext&, bool left) const;
    void prepareLeft(size_t ordinal, const RowContext&);
    void observeRightInteger(size_t ordinal, Fingerprint key);
    void buildLookup(const std::vector<RowContext>* materializedRight);

    std::vector<Key> keys_;
    std::optional<size_t> leftOrdinal_;
    Fingerprint left_;
    std::vector<Fingerprint> right_;
    std::optional<IntegerRun> rightRun_;
    using LookupEntry = std::pair<uint64_t, size_t>;
    enum class LookupState { Reading, Complete, Unavailable, Sorted, Direct } lookupState_ = LookupState::Reading;
    std::vector<LookupEntry> lookup_;
};

// One execution of one wholly prepared statement. The caller must create a
// new carrier for each execution; initplan values never outlive that execution.
// AST/raw-byte provenance and parameter cells remain owned by query_.
class PreparedQueryExecution {
public:
    PreparedQueryExecution(std::shared_ptr<PreparedQuery> query,
                           StorageEngine* engine, std::string database);
    PreparedQueryExecution(const PreparedQueryExecution&) = delete;
    PreparedQueryExecution& operator=(const PreparedQueryExecution&) = delete;
    PreparedQueryExecution(PreparedQueryExecution&&) = delete;
    PreparedQueryExecution& operator=(PreparedQueryExecution&&) = delete;

    const PreparedQuery& query() const { return *query_; }
    RowContext context() const;
    // Statement inputs remain the query's frozen frame. Only actual
    // runtime/metadata parameter nodes may inherit the caller's row cells.
    RowContext context(const RowContext& caller) const;
    const PreparedQuery::SourceRange& sourceRange(size_t ordinal) const;
    const std::vector<const ColumnRefExpr*>& childCorrelations(const Expr* child) const;
    void setSourceRow(RowContext& row, size_t ordinal,
                      std::vector<ExprValue> cells) const;
    void setSourceInputs(RowContext&,size_t,std::vector<ExprValue>,bool present) const;
    void copySourceInputs(RowContext&,size_t,const RowContext* actual) const;
    ExprValue readSourceColumn(const RowContext&,size_t,size_t,const Expr* reference=nullptr) const;
    ExprValue evaluateMergedUsing(const PreparedQuery::SourceRange& merged, size_t index,
        const BinaryOpExpr& comparison, const RowContext& row, const ExprEvaluator& evaluator) const;
    GeneratedReadPtr generatedSourceRead(size_t,size_t) const;
    // Call on every executable expression before opening sources/evaluating
    // any expression. Routine registration and collation checks are pure.
    void prepareExpression(Expr* expression);
    void setPredicateCollations(const Expr* predicate,
        std::function<ExpressionCollation(const ColumnRefExpr&)> declaration);
    // A real aggregate operator publishes one typed result cell per original
    // call site. Only execution-owned copies are lowered to those cells.
    QueryColumnBinding registerAggregateColumn(const FunctionCallExpr* call,
                                               const std::string& type);
    bool aggregateColumnDemanded(const FunctionCallExpr* call) const;
    // A real window input operator publishes a computed cell for an exact
    // original projection/final-ORDER value site. Window OVER keys/frames
    // and independently owned SQL children are never registered here.
    QueryColumnBinding registerWindowInputColumn(const Expr* expression,
        const std::string& type, bool includeWindowArguments = false);
    std::optional<QueryColumnBinding> windowInputColumn(const Expr* expression) const;
    bool windowInputColumnDemanded(const Expr* expression) const;
    // An output ordinal can use the same AST occurrence both below and
    // above grouping. Keep its input program before lowering the output.
    void preserveGroupingInput(Expr* expression);
    ExprValue evaluateGroupingInput(const Expr* expression, const RowContext& row) const;
    // Explicit planning phase, after whole-query binding and before any
    // source/child is opened. Fold structural constants in execution-owned
    // copies, including explicitly resolved pure builtin operations. User
    // routines and query results are never obtained as planning datums.
    // Default prepareExpression() timing/behaviour is unchanged.
    void planExpressionConstants(Expr* expression);
    void planStatementConstants(const Stmt* statement);
    // A projection star may produce an execution-owned positional column.
    // Its true owner/range must still be validated; no SQL name lookup.
    void prepareProjectionColumn(ColumnRefExpr* column, const Stmt* owner);
    void setQueryExecutor(PreparedChildExecutor executor);
    // An explicit paired cursor owns both scalar and quantified children.
    // A physical fallback (ownsScalarChildren=false) always streams quantified
    // children, but yields scalar children to an explicit row reader or the
    // engine's installed ordinary-query host. No SQL-shape guessing is used.
    void setChildCursorFactory(PreparedChildCursorFactory factory,
                               bool ownsScalarChildren = true);
    void prepareChildCursors(); // pure graph construction, no open/evaluation
    void closeChildCursors();   // explicit normal cleanup; primary errors preserved
    // Terminal owner cleanup after close, not a correlated restart. Release
    // providers without destroying the actual closed child graphs/counters.
    void releaseQueryCallbacks();
    std::vector<Operator*> childPlans(const Expr* scope = nullptr) const;
    ExprValue evaluate(const Expr* expression, const RowContext& row) const;

private:
    mutable std::unique_ptr<std::map<std::pair<size_t,size_t>,GeneratedReadPtr>> generatedReads_;
    mutable std::map<size_t, std::vector<std::string>> sourceColumnTypes_;
    struct Child {
        size_t begin = 0, end = 0;
        bool runtimeParameters = false;
        std::vector<const ColumnRefExpr*> correlations;
        std::vector<std::pair<size_t, std::string>> aliases;
    };
    std::shared_ptr<PreparedQuery> query_;
    StorageEngine* engine_;
    std::string database_;
    ExprEvaluator evaluator_;
    ExpressionCollationLookup collations_;
    std::function<ExpressionCollation(const ColumnRefExpr&)> predicateCollation_;
    std::set<const Expr*> predicateCollationSites_;
    std::map<const Stmt*, const Stmt*> parents_;
    std::map<const Expr*, const Stmt*> owners_;
    std::map<const Expr*, Child> children_;
    std::set<const Expr*> prepared_;
    std::map<const Expr*, ExprPtr> compiled_;
    std::map<const Expr*, ExprPtr> groupingInputs_;
    std::map<const Expr*, QueryColumnBinding> aggregateColumns_;
    std::map<const Expr*, QueryColumnBinding> windowInputColumns_;
    std::map<const SelectStmt*, std::set<size_t>> plannedOutputOrdinals_;
    std::map<const Expr*, const Expr*> originalSites_;
    mutable std::map<const Expr*, ExprValue> memo_;
    PreparedChildExecutor queryExecutor_;
    PreparedChildCursorFactory childCursorFactory_;
    bool cursorOwnsScalarChildren_ = true;
    struct QuantifiedState {
        std::unique_ptr<PreparedQueryCursor> cursor;
        std::vector<ExprValue> values;
        PreparedQueryRows rows;
        std::multimap<std::string,size_t> hash;
        bool eof = false, hasNull = false, hashBuilt = false;
    };
    std::set<const QuantifiedComparisonExpr*> quantifiedSites_;
    mutable std::map<const Expr*,QuantifiedState> quantified_;
    mutable std::map<const Expr*, std::unique_ptr<PreparedQueryCursor>> scalarCursors_;

    void indexStatement(const Stmt* statement, const Stmt* parent);
    void indexExpression(const Expr* expression, const Stmt* owner);
    void planExpressionConstants(Expr* expression, std::set<const Stmt*>& visited);
    void planStatementConstants(const Stmt* statement, std::set<const Stmt*>& visited,
                                const std::set<size_t>* outputDemand = nullptr);
    void planCompiledConstants(ExprPtr& expression, std::set<const Stmt*>& visited);
    bool isAncestor(const Stmt* ancestor, const Stmt* descendant) const;
    ExprValue executeChild(const Expr* expression, const RowContext& row) const;
    QuantifiedState& quantifiedState(const QuantifiedComparisonExpr*,const RowContext&) const;
    ExprValue executeQuantified(const QuantifiedComparisonExpr*,const RowContext&) const;
};
} // namespace dbms
