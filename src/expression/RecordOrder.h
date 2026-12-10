#pragma once

namespace dbms {

struct ExprValue;

namespace record_order {

// Compare defined, typed record keys. The sort owns whole-value NULL order.
int compare(const ExprValue& left, const ExprValue& right);

} // namespace record_order
} // namespace dbms
