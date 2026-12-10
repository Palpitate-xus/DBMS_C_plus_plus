#pragma once

#include "common/DatumType.h"

namespace dbms {

struct ExprValue;

namespace stored_record_detail {

// The caller already owns a physical column declaration or a stored row
// image. This is not a cast from arbitrary expression/display text.
void load(ExprValue& value, const DatumTypePtr& declaration);

} // namespace stored_record_detail
} // namespace dbms
