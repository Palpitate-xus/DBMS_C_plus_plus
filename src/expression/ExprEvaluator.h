// ============================================================================
// Expression Evaluator — Phase 4 Wave 0.2
//
// 基于 Parser AST 的表达式求值器，为 CHECK / DEFAULT / GENERATED / WHERE /
// USING / WITH CHECK 提供统一求值入口。
//
// 当前实现覆盖：
//   - 字面量、列引用、NULL
//   - 一元 / 二元运算、比较、逻辑运算
//   - BETWEEN / IN / LIKE / ILIKE / SIMILAR TO
//   - CASE / COALESCE / NULLIF / GREATEST / LEAST
//   - CAST(expr AS type)
//   - 简单函数调用（内置常用函数子集）
// ============================================================================

#pragma once

#include "parser/ast.h"
#include "catalog/type_registry.h"
#include "common/DatumType.h"
#include "expression/BuiltinRegistryView.h"
#include "expression/GeneratedColumn.h"
#include <ctime>
#include <functional>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace dbms {

struct CollationDerivation {
    enum class Strength { Default, Implicit, Conflict, Explicit };
    Strength strength = Strength::Default;
    ExpressionCollation collation;

    CollationDerivation asInput() const;
    static CollationDerivation merge(CollationDerivation left, CollationDerivation right);
};
struct QueryHostSetReturningProvider;
struct CompoundDatum;

// Forward declaration so sequence builtins can delegate to the engine.
class StorageEngine;

// ----------------------------------------------------------------------------
// 表达式求值结果
// ----------------------------------------------------------------------------
struct ExprValue {
    std::string typeName;   // 规范类型名（如 "integer" / "character varying"）
    std::string value;      // 文本表示；空字符串与 NULL 用 isNull 区分
    bool isNull = false;
    std::string collation;
    bool collationUsesSystemLocale = false;
    // An object-reference datum retains its physical identity independently
    // of its text output. A rendered type name is not an integer/OID value.
    std::optional<uint32_t> objectOid;
    // Row-major physical identities, including NULL positions, for OID arrays.
    std::vector<std::optional<uint32_t>> elementOids;
    // Actual typed record fields, independent of record text output. An
    // empty vector is ROW(); absence means no structural record datum.
    std::optional<std::vector<ExprValue>> recordFields;
    // Owning immutable structure/type metadata, absent for ordinary scalars.
    std::shared_ptr<const CompoundDatum> compound;

    ExprValue() = default;
    ExprValue(std::string typeName_, std::string value_, bool isNull_ = false)
        : typeName(std::move(typeName_)), value(std::move(value_)), isNull(isNull_) {}

    bool isUnknown() const { return typeName.empty() && value.empty() && !isNull; }
    bool asBool() const;
    int64_t asInt() const;
    double asDouble() const;
};

// Metadata-only record payloads may be shared across rows. Array results own
// their complete row-major values and bounds; published payloads are immutable.
// Missing arrayElements is distinct from an empty vector and from SQL NULL.
struct CompoundDatum {
    DatumTypePtr type;
    std::optional<std::vector<ExprValue>> arrayElements;
    std::vector<DatumArrayDimension> dimensions;
    // Heap text for a named record array, certified by the physical input
    // decoder. Array operations can decode only the requested records.
    bool storedRecordArrayText = false;
    // Wire array flags can retain a NULL bitmap even after a NULL-free slice.
    // Missing means no physical bitmap provenance; any actual NULL still
    // requires a bitmap. Producers with known provenance retain it explicitly.
    std::optional<bool> arrayNullBitmap;
    // A checked conversion, stored domain value, or NULL extension of a
    // bound domain source can be carried to an assignment of the same type.
    // New array operations create a new, unchecked payload.
    uint32_t validatedArrayDomainOid = 0;
};

// A projected source owns its input values and has a statement-local reader.
// The reference site distinguishes independent reads of the same expression.
struct ProjectedColumnSite {
    size_t source;
    size_t column;
    const Expr* reference;
};
struct StoredRecordArrayRead {
    DatumTypePtr element;
    std::function<std::optional<std::string>(const std::vector<int32_t>&)> elementAt;
};
struct ProjectedColumnSource {
    using Cells = std::shared_ptr<const std::vector<ExprValue>>;
    size_t inputWidth;
    size_t outputWidth;
    std::function<ExprValue(const Cells&, ProjectedColumnSite)> read;
    std::function<std::optional<StoredRecordArrayRead>(const Cells&, size_t)> recordArray;
};
struct RowInputState {
    struct Input {GeneratedReadPtr read;bool present=false;};
    struct Projection {
        std::shared_ptr<const ProjectedColumnSource> source;
        ProjectedColumnSource::Cells cells;
    };
    std::map<std::pair<size_t,size_t>,Input> bound;
    std::map<std::string,Input> named;
    std::map<size_t,Projection> projected;
};

// ----------------------------------------------------------------------------
// 行上下文：为列引用提供值
// ----------------------------------------------------------------------------
class RowContext {
public:
    RowContext() = default;

    // 直接构造（用于测试或简单场景）
    explicit RowContext(std::map<std::string, ExprValue> values)
        : values_(std::move(values)) {}

    void set(const std::string& name, ExprValue val) { values_[normalize(name)] = std::move(val); }
    std::optional<ExprValue> get(const std::string& name) const;
    bool has(const std::string& name) const { return get(name).has_value(); }
    void setSqlValue(FunctionCallExpr::SqlValue kind, ExprValue value) { sqlValues_[kind]=std::move(value); }
    std::optional<ExprValue> sqlValue(FunctionCallExpr::SqlValue kind) const {
        const auto found=sqlValues_.find(kind);
        return found==sqlValues_.end()?std::nullopt:std::optional<ExprValue>(found->second);
    }
    void setParameters(std::vector<ExprValue> cells) { parameters_ = std::move(cells); }
    size_t parameterCount() const { return parameters_.size(); }
    const ExprValue& parameter(size_t slot) const;
    // Prepared SQL uses query-owned occurrence/descriptor identities, never
    // RowContext's case-insensitive legacy identifier map.
    void setBoundColumn(size_t sourceOrdinal, size_t columnOrdinal, ExprValue cell) {
        boundColumns_[{sourceOrdinal, columnOrdinal}] = std::move(cell);
    }
    const ExprValue& boundColumn(size_t sourceOrdinal, size_t columnOrdinal) const;
    const ExprValue* findBoundColumn(size_t sourceOrdinal, size_t columnOrdinal) const;
    void setGeneratedBound(size_t source,size_t column,GeneratedReadPtr read,bool present);
    void setGeneratedNamed(const std::string& key,GeneratedReadPtr read,bool present);
    const RowInputState::Input* generatedBound(size_t source,size_t column) const;
    const RowInputState::Input* generatedNamed(const std::string& key) const;
    const RowInputState::Projection* projectedSource(size_t source) const;
    void setProjectedSource(size_t source, RowInputState::Projection projection);
    bool hasAttachedInputs() const {return bool(attachedInputs_);}
    void copyGeneratedSource(const RowContext& source,size_t ordinal);
    void clearAttachedSource(size_t ordinal);


private:
    // Private executor spill codec observes owning value snapshots only;
    // it never changes query execution, cursor or parameter-frame owners.
    friend struct RowContextSpillAccess;
    std::map<FunctionCallExpr::SqlValue,ExprValue> sqlValues_;
    std::map<std::string, ExprValue> values_;
    std::vector<ExprValue> parameters_;
    std::map<std::pair<size_t, size_t>, ExprValue> boundColumns_;
    std::shared_ptr<const RowInputState> attachedInputs_;
    static std::string normalize(const std::string& s);
};

// ----------------------------------------------------------------------------
// 函数回调签名
// ----------------------------------------------------------------------------
using ScalarFunction = std::function<ExprValue(const std::vector<ExprValue>&)>;
using ScalarSubqueryExecutor = std::function<ExprValue(const Expr*, const RowContext&)>;

// ----------------------------------------------------------------------------
// 表达式求值器
// ----------------------------------------------------------------------------
class ExprEvaluator {
public:
    ExprEvaluator();

    // 主入口
    ExprValue eval(const Expr* expr, const RowContext& ctx) const;
    ExprValue eval(const ExprPtr& expr, const RowContext& ctx) const {
        return expr ? eval(expr.get(), ctx) : ExprValue{};
    }

    ExprValue readBoundColumn(size_t source,size_t column,const RowContext&,
                              const Expr* reference=nullptr) const;
    ExprValue readNamedColumn(const std::string&,const RowContext&) const;
    // Row-local helpers can provide values only when evaluation reaches a
    // named column. Presence/type probes still use RowContext declarations;
    // nullopt preserves its ordinary eager fallback. Datums return by value;
    // captured sources must remain valid for the duration of evaluation.
    using NamedColumnReader = std::function<std::optional<ExprValue>(const std::string&)>;
    void setNamedColumnReader(NamedColumnReader reader) {
        namedColumnReader_ = std::move(reader);
    }
    // A row-scoped source can resolve an exact stored record array without
    // building its logical text. No source or physical bytes enter a datum.
    using NamedRecordArray = StoredRecordArrayRead;
    using NamedRecordArrayReader = std::function<std::optional<NamedRecordArray>(const std::string&)>;
    void setNamedRecordArrayReader(NamedRecordArrayReader reader) {
        namedRecordArrayReader_ = std::move(reader);
    }
    void setProjectedReferenceResolver(std::function<const Expr*(const Expr*)> resolver) {
        projectedReference_ = std::move(resolver);
    }
    using NamespaceColumnReader = std::function<std::optional<std::string_view>(const Expr*, const RowContext&)>;
    void setNamespaceColumnReader(NamespaceColumnReader reader) {
        namespaceColumnReader_ = std::move(reader);
    }
    ExprValue evaluateGenerated(const RowInputState::Input&,const RowContext&) const;
    ExprValue assignGenerated(const Expr* actualExpression,const RowContext&,
        const ExprValue&,const GeneratedColumnProgram&) const;

    // Analyze collation-bearing result arms without executing the expression.
    // Conflicting explicit collations raise SQLSTATE 42P21 even for zero rows.
    static std::string analyzeExplicitResultCollation(const Expr* expr);
    static ExpressionCollation explicitCollationOf(const Expr* expr);
    static void bindExplicitCollation(UnaryOpExpr& expr, const std::string& type,
        const ExpressionCollationLookup& lookup);
    static void bindPredicateCollations(Expr* expression,
        const std::function<ExpressionCollation(const ColumnRefExpr&)>& declaration);
    static CollationDerivation deriveResultCollation(Expr* expression,
        const std::function<CollationDerivation(const Expr*)>& source);
    static bool isCollatableType(const std::string& type);
    static void bindComparisonCollation(BinaryOpExpr& expr, const std::string& leftType,
        const std::string& rightType);
    static QueryComparisonBinding resolveComparison(const std::string& op,
        const std::string& leftType, const std::string& rightType);
    static std::vector<ExprValue> arrayElements(const ExprValue& array);
    // Both operands must be non-NULL values of compatible resolved types.
    static int compareValues(const ExprValue& a, const ExprValue& b);
    static int compareArrayValues(const ExprValue& left, const ExprValue& right);
    // Validate only the ESCAPE input, without matching a pattern or invoking
    // routines. Text admits one code point; bytea admits one decoded byte.
    static void validatePatternEscapeInput(const ExprValue& escape);
    // Apply a resolved builtin integer input codec to a genuine UNKNOWN
    // literal datum. No SQL type lookup, row, routine or query is evaluated.
    static ExprValue transformUnknownIntegerInput(const ExprValue& input,
        const std::string& resolvedType);
    // Convert an already evaluated scalar reference datum using resolved
    // builtin roles. No AST, RowContext, parameter slot, source or callback
    // is manufactured; ALTER supplies its real engine and database.
    static ExprValue castReferenceValue(const ExprValue& actual,
        const std::string& resolvedSource, const std::string& resolvedTarget,
        StorageEngine& engine, const std::string& database);
    ExprValue comparePrepared(const QueryComparisonBinding& binding,
        const ExprValue& left, const ExprValue& right) const;
    ExprValue comparePreparedRow(const RowExpr& left, const std::vector<ExprValue>& right,
        const std::string& operation, const std::vector<QueryComparisonBinding>& bindings,
        const RowContext& context) const;
    ExprValue comparePreparedRow(const RowExpr& left,
        const std::function<const std::vector<ExprValue>&()>& readRight, const std::string& operation,
        const std::vector<QueryComparisonBinding>& bindings, const RowContext& context) const;
    ExprValue coerceComparison(const QueryComparisonBinding& binding,
        const ExprValue& value, bool left) const;
    static std::string comparisonHashKey(const QueryComparisonBinding& binding,
        const ExprValue& value, bool left);
    using QuantifiedExecutor = std::function<ExprValue(const QuantifiedComparisonExpr*,const RowContext&)>;
    void setQuantifiedExecutor(QuantifiedExecutor executor) { quantifiedExecutor_ = std::move(executor); }

    // 注册 / 查找标量函数
    void registerFunction(const std::string& name, ScalarFunction fn);
    void registerFunction(const std::string& name, ScalarFunction fn, char volatility);
    bool hasFunction(const std::string& name) const;
    char volatility(const std::string& name) const;

    // Resolve canonical SQL function names from metadata only. Preparation
    // binds stored calls to private registry slots; it never executes them.
    bool hasScalarFunction(const FunctionCallExpr* call,
                           StorageEngine* engine = nullptr) const;
    struct ScalarDeclaration {
        std::string resultType;
        std::string identity;
    };
    // One lookup for both parts of a declaration. A bottom-up metadata
    // walk can supply the input types of children it has already visited.
    using ScalarInputType = std::function<std::string(const Expr*)>;
    std::optional<ScalarDeclaration> scalarDeclaration(
        const FunctionCallExpr* call, StorageEngine* engine,
        const ScalarInputType& inputType = {}) const;
    const QueryHostSetReturningProvider* queryHostSetReturningRole(
        const FunctionCallExpr* call,StorageEngine* engine = nullptr) const;
    char scalarFunctionVolatility(const FunctionCallExpr* call,
                                  StorageEngine* engine = nullptr) const;
    // Empty for builtins whose result type is inferred from their operands.
    std::string scalarFunctionResultType(const FunctionCallExpr* call,
                                         StorageEngine* engine = nullptr) const;
    // Typed NULL result for supported strict string calls, after resolving
    // the actual signature and search-path owner. Empty means no fold.
    std::string strictStringResultType(const FunctionCallExpr* call,
                                       StorageEngine* engine) const;
    // Internal metadata identity, not a SQL name or an evaluated datum.
    std::string scalarFunctionIdentity(const FunctionCallExpr* call,
                                       StorageEngine* engine = nullptr) const;
    void bindScalarFunctions(Expr* expression, StorageEngine* engine = nullptr);

    // Convert through the complete base declaration of an array domain,
    // including element modifiers. The domain check consumes this value.
    ExprValue convertArrayDomainBase(const std::string& declaration, const ExprValue& input) const;

    // 设置当前数据库，供 nextval/currval/lastval 等内置函数使用
    void setCurrentDB(const std::string& db) { currentDB_ = db; }
    // The caller owns the prepared statement/query context. This callback is
    // invoked only when evaluation reaches that prepared child expression.
    void setScalarSubqueryExecutor(ScalarSubqueryExecutor executor) {
        scalarSubqueryExecutor_ = std::move(executor);
    }

private:
    mutable std::map<std::string, ScalarFunction, std::less<>> functions_;
    mutable std::map<std::string, char, std::less<>> volatility_;
    std::string currentDB_;
    mutable StorageEngine* sqlValueEngine_ = nullptr;
    // Native evaluation outside a command keeps the constructor's snapshot.
    std::time_t stableClock_ = 0;
    ExprValue evalSqlValue(const FunctionCallExpr*,const RowContext&) const;
    ScalarSubqueryExecutor scalarSubqueryExecutor_;
    NamedColumnReader namedColumnReader_;
    NamedRecordArrayReader namedRecordArrayReader_;
    std::function<const Expr*(const Expr*)> projectedReference_;
    NamespaceColumnReader namespaceColumnReader_;
    QuantifiedExecutor quantifiedExecutor_;
    struct GeneratedEvaluationState;
    mutable std::shared_ptr<GeneratedEvaluationState> generatedCompiled_; // metadata only, default null

    // Shared callbacks never capture an evaluator, clock or query. Contextual
    // functions receive their actual evaluator at invocation time.
    struct BuiltinRegistry;
    struct BuiltinRegistrySeed {};
    explicit ExprEvaluator(BuiltinRegistrySeed);
    static const BuiltinRegistry& builtinRegistry();
    expr_registry_detail::BuiltinRegistryView<ScalarFunction> functionRegistry() const;
    void decorateBuiltinCallbacks();
    void registerStatelessBuiltins();
    ExprValue evalContextBuiltin(const std::string&, const std::vector<ExprValue>&) const;

    ExprValue evalLiteral(const LiteralExpr* e) const;
    ExprValue evalColumnRef(const ColumnRefExpr* e, const RowContext& ctx) const;
    ExprValue evalUnaryOp(const UnaryOpExpr* e, const RowContext& ctx) const;
    ExprValue evalBinaryOp(const BinaryOpExpr* e, const RowContext& ctx) const;
    ExprValue evalCase(const CaseExpr* e, const RowContext& ctx) const;
    ExprValue evalCast(const CastExpr* e, const RowContext& ctx) const;
    ExprValue evalCast(const Expr* inputExpression, const RowContext& context,
                       const ExprValue& value, const std::string& targetTypeName,
                       bool domainBaseArrayInput = false) const;
    ExprValue evalResolvedCast(const Expr* inputExpression, const ExprValue& value,
                               const std::string& spelling, std::string target,
                               bool domainBaseArrayInput,
                               const std::string* resolvedElementType = nullptr) const;
    std::optional<ExprValue> castToUserType(const Expr* inputExpression,
        const RowContext& context, const ExprValue& value,
        const std::string& qualifiedType) const;
    ExprValue evalFunctionCall(const FunctionCallExpr* e, const RowContext& ctx,
                               bool* countedFill = nullptr) const;
    ExprValue evalArrayExpr(const ArrayExpr* e, const RowContext& ctx) const;
    ExprValue evalQuantified(const QuantifiedComparisonExpr* e, const RowContext& ctx) const;
    ExprValue evalRowExpr(const RowExpr* e, const RowContext& ctx) const;
    ExprValue evalRowComparison(const RowExpr* left, const RowExpr* right,
        const std::string& op, const std::vector<QueryComparisonBinding>& bindings,
        const RowContext& ctx) const;

    // 辅助
    static ExprValue applyComparison(const std::string& op, const ExprValue& l, const ExprValue& r);
    static ExprValue applyArithmetic(const std::string& op, const ExprValue& l, const ExprValue& r);
    static std::optional<bool> rangesOverlap(const ExprValue& left,
                                             const ExprValue& right);
    static std::optional<bool> rangeContains(const ExprValue& container,
                                             const ExprValue& contained);
    static bool likeMatch(const std::string& text, const std::string& pattern);
    static bool similarToMatch(const std::string& text, const std::string& pattern);
};

} // namespace dbms
