#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace dbms {

// Encode the payload only. The caller owns field lengths and SQL NULLs.
bool encodePostgresBinaryValue(uint32_t typeOid, const std::string& value,
                               std::vector<uint8_t>& encoded);

} // namespace dbms
