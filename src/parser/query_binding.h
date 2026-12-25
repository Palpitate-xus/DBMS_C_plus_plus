#pragma once

#include "parser/ast.h"
#include "expression/ExprEvaluator.h"
#include <functional>
#include "expression/GeneratedColumn.h"
#include <optional>
#include <set>

namespace dbms {

struct QueryOutputColumn {
    std::string name, type;
    bool generated = false;
    char identity = 0;
    uint32_t typeOid = 0;
    int32_t typeMod = -1; // same-generation physical assignment metadata
    DatumTypePtr typeMetadata;
    int16_t physicalAttributeNumber = 0; // actual catalog attnum, independent of compact owned values
    uint32_t physicalRelationOid = 0; // protocol origin of a bound projection
    std::shared_ptr<const CollationDerivation> collation;
};
using QueryRowDescriptor = std::vector<QueryOutputColumn>;
// A trigger's transition relation owns its invocation's complete, typed
// input rows. The descriptor is independent of cardinality, including zero.
struct TriggerTransitionRelation {
    QueryRowDescriptor columns;
    std::vector<std::vector<ExprValue>> rows;
};
using TriggerTransitionRelationPtr = std::shared_ptr<const TriggerTransitionRelation>;
struct QueryRelationMetadata {
    std::string schema, name;
    QueryRowDescriptor columns;
    std::string viewSql;
    GeneratedRelationPtr generatedRelation;
    TriggerTransitionRelationPtr triggerTransition;
    uint32_t sequenceOid = 0; // Resolved sequence relation, never inferred from column names.
};
struct QueryBindingDatum {
    std::string identity, name, type;
    std::vector<std::string> qualifiers; // separately canonicalized name parts
    bool visible = true;                // false for a shadowed outer datum
    std::optional<std::string> value;
    size_t position = 0;                // $n alias of a function parameter
    // Existing public datum initializers describe statement-owned frozen
    // inputs. Synthetic runtime/metadata producers override this explicitly.
    ParameterOrigin origin = ParameterOrigin::StatementInput;
    // SQL-function argument names yield to a matching SQL range column;
    // PL/pgSQL locals retain the existing ambiguity check by default.
    bool columnPrecedence = false;
    // Optional caller-owned runtime record. Preparation copies it into the
    // resulting query; the pointer never escapes that call.
    const ExprValue* owningRuntimeValue = nullptr;
};
struct QueryEnumType {
    std::string identity, typeName;
    uint32_t typeOid = 0;
    std::vector<std::string> labels;
};
struct PreparedQuery;
struct QueryBindingMetadata {
    // Must return a copied, metadata-only descriptor, never execute a query.
    std::function<QueryRelationMetadata(const std::string&)> relation;
    std::function<std::string(const FunctionCallExpr*)> functionType;
    // Optional pure assignment-context validation. Never execute a routine,
    // query or source row to infer its type/value. source is null when the
    // descriptor has no direct value-expression leaf (star/set/derived).
    // A checked literal regclass cast can return its resolved relation OID.
    std::function<std::optional<uint32_t>(const QueryOutputColumn&, const Expr*, const std::string&)> assignmentInput;
    // Canonical query-host role/signature metadata, not a scalar callback.
    // A stored routine with the same spelling must never inherit this role.
    // Appended so existing aggregate initialization keeps its callback roles.
    std::function<std::optional<QuerySetReturningBinding>(const FunctionCallExpr*)> setReturning;
    // Pure operator type lookup. A physical catalog OID wins over a rendered
    // alias/name; domains resolve to their actual base without reading rows.
    std::function<std::string(const std::string&, uint32_t)> baseType;
    // INSERT/UPDATE DEFAULT is a stored value expression of the resolved physical
    // target, not a source/PL variable. nullopt means no default (typed NULL
    // at assignment); lookup never evaluates the expression or scans rows.
    std::function<std::optional<std::string>(const std::string&,
        const std::string&, const std::string&)> updateDefault;
    // Same-generation catalog type + ordered enum labels, copied once.
    // An actual source OID wins over the current search_path spelling.
    std::function<std::optional<QueryEnumType>(const std::string&, uint32_t)> enumType;
    // Resolve a grammar type declaration against the same copied catalog as
    // relation/operator metadata. This must not evaluate input or a routine.
    std::function<QueryOutputColumn(const std::string&)> declaredType;
    // An explicit query-output receiver (e.g. an SQL function body) resolves
    // remaining UNKNOWN outputs to real TEXT declarations after binding.
    // Appended to preserve positional aggregate initialization of callbacks.
    // INSERT SELECT assignment contexts do not opt into this boundary.
    bool finalizeUnknownOutput = false;
    // Pure analyzed-expression equality for SQL92 output-name lookup.
    // It must preserve source occurrences and resolved routine identities.
    std::function<std::string(const Expr*,const PreparedQuery&,const SelectStmt*)> outputExpressionIdentity;
    // A caller-owned, already materialized lexical query source. Local WITH
    // declarations win; ordinary children inherit this metadata-only role,
    // but independently stored views must explicitly clear it.
    // Appended to preserve every existing positional callback initializer.
    std::function<std::optional<QueryRelationMetadata>(const std::string&)> queryRelation;
    // Pure resolved query-host role, after ordinary argument/signature
    // analysis. A stored scalar selected before a builtin aggregate must
    // remain scalar; expression contexts must not guess from its spelling.
    std::function<bool(const FunctionCallExpr*)> aggregateFunction;
    // Pure same-snapshot declaration identity and binary codec metadata.
    std::function<DatumTypePtr(const std::string&,uint32_t)> datumType;
    // Pure physical target lookup. A sequence OID creates an internal
    // identity value, never a textual column default or a SQL callee.
    // Appended to retain existing positional callback initialization.
    std::function<std::optional<uint32_t>(const std::string&,
        const std::string&, const std::string&)> identityDefault;
    ExpressionCollationLookup expressionCollation;
    std::function<std::map<std::string, ExpressionCollation>(const std::string&,
        const std::string&)> relationCollations;
    // Catalog overloads can require the original input OID even when a
    // domain and its base share the same runtime representation.
    std::function<std::string(const FunctionCallExpr*, const std::string&, uint32_t)> boundFunctionType;
    // Resolve an explicitly qualified sort operator in the same catalog snapshot.
    std::function<bool(const std::string&)> schemaExists;
};
struct PreparedQuery {
    struct Use { size_t begin, end, slot; };
    struct SourceRange {
        size_t ordinal;
        const Stmt* owner;
        const FromItem* source;
        std::string schema, name;
        QueryRowDescriptor columns;
        bool mergedUsing;
        // The physical identity is independent of the visible SQL alias.
        std::string relationSchema, relationName;
        // A logical CTE is a prepared statement, never a physical table
        // found by reinterpreting its spelling at execution time.
        const Stmt* cteStatement = nullptr;
        // Actual namespace visibility after JOIN USING/NATURAL merging or
        // RETURNING transition registration. Qualified references still
        // retain every original column; unqualified stars must skip these.
        std::set<std::string> hiddenUnqualified;
        // A view keeps its independently prepared query and namespace. Its
        // output cells are rebound only to this occurrence, never flattened
        // into the caller's textual SQL or procedural parameter namespace.
        std::shared_ptr<PreparedQuery> viewQuery;
        GeneratedRelationPtr generatedRelation;
        bool readsCatalogExpression = false;
        bool readsRoleExpiry = false;
        TriggerTransitionRelationPtr triggerTransition;
        uint32_t sequenceOid = 0;
        uint32_t indexCatalogFields = 0;
    };
    std::string source;
    StmtPtr ast;
    std::vector<ExprValue> parameters;
    // For each parameter slot, the index of its original binding datum.
    // A repeated prepared read can refill the slot without resolving names.
    std::vector<size_t> parameterInputs;
    std::vector<Use> uses;
    // Slots whose wire declarations were inferred from a pg_lsn operator.
    std::set<size_t> walArithmeticParameters;
    std::vector<std::pair<size_t, std::string>> projectionAliases;
    QueryRowDescriptor output;
    // Source pointers belong to ast; their identities survive AST ownership
    // moves. Ordinals are unique in this prepared query, not SQL text keys.
    std::vector<SourceRange> sourceRanges;
    std::map<const Stmt*, QueryRowDescriptor> statementOutputs;
    struct ProjectionBinding {
        // Original, live value-expression site, including a star that expands
        // to several output ordinals. Never reconstructed from column names.
        const Expr* expression = nullptr;
        std::optional<QueryColumnBinding> column;
    };
    // SELECT expanded output ordinal -> genuine expression/source binding.
    // Compound/parameter outputs retain their expression with no source cell.
    std::map<const SelectStmt*, std::vector<ProjectionBinding>> projectionBindings;
    struct ArrayUsingKey {
        enum class Output { Left, Right, Coalesce };
        Output output;
        // A merged result has column provenance only if its selected input
        // appears unchanged as a Var, without coercion or coalescence.
        std::optional<QueryColumnBinding> origin;
    };
    std::map<std::pair<size_t, size_t>, ArrayUsingKey> arrayUsingKeys;
    // ORDER BY may identify equivalent duplicate output names with one
    // actual producer. Other repeated targets retain independent demand.
    std::map<const SelectStmt*,std::vector<size_t>> sortOutputOwners;
    struct DistinctOnKey {
        Expr* expression;
        std::optional<size_t> output;
        std::optional<QueryComparisonBinding> enumOrder;
    };
    struct DistinctOnSort {
        size_t prefix = 0;
        std::vector<std::optional<size_t>> outputs;
        // ORDER BY may omit some or all DISTINCT ON keys. These follow the
        // user keys in the physical sort, but are not SQL WITH TIES keys.
        std::vector<DistinctOnKey> extra;
    };
    std::map<const SelectStmt*, DistinctOnSort> distinctOnSort;
    struct SetOperationInputs {
        // Static output types of the real left SELECT body (or composed
        // lhs) and right child, before execution's common-type conversion.
        QueryRowDescriptor left, right;
    };
    // Inline-left and wrapped set queries retain their original AST shape.
    // An executor must not invent a replacement SELECT by rendering SQL.
    std::map<const SelectStmt*, SetOperationInputs> setOperationInputs;
    // Global set ORDER keys refer to genuine expanded output ordinals, not
    // branch source columns or an invented SQL range. The vector follows the
    // actual root's retained orderBy entries and is bound before execution.
    std::map<const SelectStmt*, std::vector<size_t>> setOrderColumns;
    // Transitional adapter for dispatchers that still parse SQL strings.
    // Encoding is permitted only after whole-tree preparation has succeeded.
    std::string legacySql() const;
    std::string legacySql(size_t begin, size_t end) const;
};

// New pure output endpoint: no partially prepared query escapes this API.
struct QueryReturningOrigin {
    uint32_t relationOid = 0;
    uint16_t attributeNumber = 0;
};
struct QueryReturningSource {
    std::string schema, relation;
    size_t columnOrdinal = 0;
    bool available = false;
};
struct QueryReturningDeclaration {
    QueryRowDescriptor output;
    std::vector<QueryReturningSource> sources;
};
// Names only; false means unsupported and preserves the existing consumer.
bool validateReturningNamespace(const std::string& sql,const QueryBindingMetadata& metadata);
QueryReturningDeclaration prepareReturningDeclaration(const std::string& sql,
    const std::vector<QueryBindingDatum>& datums, const QueryBindingMetadata& metadata);

PreparedQuery prepareQuery(const std::string& sql,
    const std::vector<QueryBindingDatum>& datums, const QueryBindingMetadata& metadata);

PreparedQuery bindParsedQuery(ParseResult parsed, const std::string& sql,
    const std::vector<QueryBindingDatum>& datums, const QueryBindingMetadata& metadata);

struct PreparedAssignmentQuery {
    PreparedQuery query;
    // Ordinals of caller-owned ranges actually read by this query.
    std::set<size_t> outerReferences;
};
PreparedAssignmentQuery prepareAssignmentQuery(const std::string& sql,
    const std::vector<QueryRelationMetadata>& outer, const QueryRowDescriptor& targets,
    const QueryBindingMetadata& metadata);
} // namespace dbms
