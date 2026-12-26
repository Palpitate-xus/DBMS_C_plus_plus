#pragma once

namespace dbms {

class Expr;
struct TableSchema;

// Admission only. The planner still owns constant evaluation, snapshot
// eligibility and rechecking the original predicate.
bool isIntegerPrimaryCastEquality(const TableSchema& table, const Expr* predicate);

} // namespace dbms
