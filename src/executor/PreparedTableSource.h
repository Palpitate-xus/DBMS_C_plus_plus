#pragma once

#include "executor/ExecutionPlan.h"

#include <optional>

namespace dbms {

HeapSample::Method heapSampleMethod(const FromItem::TableSample& sample);
std::function<HeapSample()> prepareHeapSample(const FromItem& source, const TableSchema& schema,
    QueryPlanner::PreparedExecutionProvider execution, std::function<const RowContext&()> outer);

struct PrimaryKeyExtrema { bool minimum = false, maximum = false; };

// With a schema, require every argument to name its single signed integer primary key.
std::optional<PrimaryKeyExtrema> primaryKeyExtremaTargets(const SelectStmt& select,
                                                          const TableSchema* schema = nullptr);

struct PreparedIntegerKeyOrder {
    size_t columnOrdinal;
    bool ascending;
    bool canStopAtLimit = false;
};

// Available only while the physical page owns rows in checked key order.
std::optional<PreparedIntegerKeyOrder> openedIntegerPrimaryKeyOrder(const Operator& source);

// A transparent logical source may carry the physical proof for the exact
// bound occurrence it reads. The proof belongs to its current execution.
class PreparedOrderedTableInput {
public:
    virtual ~PreparedOrderedTableInput() = default;
    virtual std::optional<PreparedIntegerKeyOrder> integerKeyOrder(size_t sourceOrdinal) const = 0;
};

struct PreparedViewIntegerFilter {
    QueryColumnBinding key;
    StorageEngine::IntegerPartitionFilter values;
};

// Translate necessary conditions on a view's output into its bound input
// occurrences. Every query keeps its original predicates.
std::vector<PreparedViewIntegerFilter> preparedViewIntegerFilters(const PreparedQuery& parent,
    const PreparedQuery::SourceRange& range, const std::vector<PreparedViewIntegerFilter>& filters);

std::optional<StorageEngine::IntegerPrimaryKeyMutationRange> preparedMutationPrimaryKeyRange(
    const PreparedQuery& query, const Expr* where, const TableSchema& schema, size_t targetOrdinal);

// Keep the costed single-equality planner for ordinary point lookups.
// A list, disjunction, bounded range or paginated query can use a batch.
bool secondaryKeyQueryCandidate(const SelectStmt& select);
bool mayUseIntegerSecondaryKeys(StorageEngine& engine, const std::string& database,
    const PreparedQuery& query, const SelectStmt& select, const TableSchema& schema);

// A shape check without a schema, or an exact bound primary-key check with one.
bool mayUseCorrelatedIntegerPrimaryKeyLookup(const PreparedQuery& query, const SelectStmt& select,
                                            const TableSchema* schema = nullptr);

// Shared physical source construction for native and frontend prepared
// graphs. This never opens a source or evaluates a query expression.
OpPtr makePreparedTableSource(StorageEngine* engine, const std::string& database,
    const std::shared_ptr<PreparedQuery>& query, SelectStmt* select,
    const TableSchema& schema, OpPtr source,
    const std::vector<PreparedViewIntegerFilter>& viewFilters = {},
    const std::shared_ptr<const RowContext>& outerRow = {});

// Traditional inheritance is one SQL range. Descendants are returned once
// even when more than one path reaches a relation.
std::vector<std::string> inheritedTableDescendants(StorageEngine& engine,
    const std::string& database, const std::string& parent);
bool supportsInheritedTableSource(StorageEngine& engine, const std::string& database,
    const TableSchema& parent, const std::vector<std::string>& descendants);
OpPtr makeInheritedGroupPlan(StorageEngine& engine, const PlanContext& context,
    const TableSchema& parent, std::shared_ptr<PreparedQuery> query,
    const std::vector<std::string>& descendants, PreparedChildCursorFactory childCursorFactory = {});
OpPtr makeInheritedTableSource(StorageEngine& engine, const std::string& database,
    const TableSchema& parent, const PreparedQuery::SourceRange& range,
    const std::vector<std::string>& descendants, bool allColumns = false,
    std::function<HeapSample()> sample = {});

} // namespace dbms
