#pragma once

#include <string>
#include <string_view>

namespace dbms {

struct CopyPlan;
struct CopyEncoding;

// Only ASCII-compatible single-byte formats use a conversion table.
// UTF8 and binary COPY continue to use the existing byte paths.
void selectCopyEncoding(CopyPlan&, std::string_view name);
std::string copyToUtf8(const CopyEncoding&, std::string_view);
std::string copyFromUtf8(const CopyEncoding&, std::string_view);
void validateCopyOutputEncoding(const CopyPlan&);

} // namespace dbms
