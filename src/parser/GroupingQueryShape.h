#pragma once

#include "parser/ast.h"

#include <algorithm>

namespace dbms {

// The direct heap GROUP BY receiver retains its specialized paths. Grouping
// that consumes or produces a logical stream is planned with that stream.
inline bool usesComposedGrouping(const Stmt* statement, bool derived = false);

inline bool hasGroupedFromChild(const FromItem* from) {
    return from && (usesComposedGrouping(from->subquery.get(), true) ||
        hasGroupedFromChild(from->left.get()) || hasGroupedFromChild(from->right.get()));
}

inline bool usesComposedGrouping(const Stmt* statement, bool derived) {
    const auto* select = dynamic_cast<const SelectStmt*>(statement);
    if (!select) return false;
    if (select->groupingClause && (derived || !select->fromClause ||
            select->fromClause->type != FromItem::Type::Table)) return true;
    return hasGroupedFromChild(select->fromClause.get()) ||
        usesComposedGrouping(select->setOpLhs.get(), true) ||
        usesComposedGrouping(select->setOpRhs.get(), true) ||
        std::any_of(select->ctes.begin(), select->ctes.end(), [](const auto& cte) {
            return usesComposedGrouping(cte.query.get());
        });
}

}  // namespace dbms
