#pragma once

#include "expression/ExprEvaluator.h"
#include "interfaces/table_schema.h"

namespace dbms {

// The declaration keeps the SQL name (possibly a user-defined alias).
// Comparisons need the provider and comparison name resolved by the catalog.
inline void setStoredCollation(ExprValue& value, const Column& column) {
    value.collation = column.resolvedCollation.empty() ? column.collation : column.resolvedCollation;
    value.collationUsesSystemLocale = column.resolvedCollationUsesLocale;
}

} // namespace dbms
