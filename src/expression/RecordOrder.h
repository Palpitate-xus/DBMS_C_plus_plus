#pragma once

namespace dbms {

struct ExprValue;

namespace record_order {

// Compare defined, typed record keys. The sort owns whole-value NULL order.
int compare(const ExprValue& left, const ExprValue& right);

// Only the actual owning record[] value qualifies. Display text cannot
// reconstruct anonymous record fields or their type identities.
bool isAnonymousArray(const ExprValue& value);

} // namespace record_order
} // namespace dbms
