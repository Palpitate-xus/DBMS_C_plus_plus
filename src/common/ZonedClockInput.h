#pragma once

#include "common/TemporalStorageCodec.h"

struct Session;

namespace dbms::temporal_storage_detail {

// SQL text can name a zone or depend on the session. Stored clocks, binary
// data and comparison keys already contain their resolved displacement.
std::optional<ZonedClock> parseZonedClockInput(std::string_view text, const Session* session,
                                              const char** sqlState = nullptr);

// Canonical comparison operands retain all six fractional digits even when
// the other operand is a lower-precision column.
std::string zonedClockComparisonInput(const std::string& text, const Session* session);

} // namespace dbms::temporal_storage_detail
