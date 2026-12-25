#pragma once

#include <cstdint>
#include <functional>
#include <string>
#include <string_view>
#include <vector>

namespace dbms {

// Built-in array types with shared binary input for Bind and COPY. The
// declared receiver selects the element type, never the untrusted wire OID.
uint32_t postgresBinaryArrayElement(uint32_t arrayOid);
using BinaryElementReceiver = std::function<std::string(std::string_view)>;
std::string decodePostgresBinaryArray(uint32_t element, std::string_view bytes,
                                      size_t budget, const BinaryElementReceiver& custom = {},
                                      uint32_t declaredElementOid = 0);

// Encode the payload only. The caller owns field lengths and SQL NULLs.
bool encodePostgresBinaryValue(uint32_t typeOid, const std::string& value,
                               std::vector<uint8_t>& encoded, uint32_t declaredElementOid = 0);

} // namespace dbms
