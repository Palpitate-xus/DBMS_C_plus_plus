#pragma once

#include <string>
#include <string_view>

namespace dbms {

struct CopyPlan;
struct CopyEncoding;

// COPY converts data independently of the connection encoding.
// UTF8 and binary COPY continue to use the existing byte paths.
void selectCopyEncoding(CopyPlan&, std::string_view name);
std::string copyToUtf8(const CopyEncoding&, std::string_view);
std::string copyFromUtf8(const CopyEncoding&, std::string_view);
// Resolve non-ASCII characters that become ASCII syntax on output.
// Returns the original field or a reference to scratch.
const std::string& copyEscapeInput(const CopyEncoding&, const std::string& field, std::string& scratch);
// Decode before recognizing CSV or text syntax. A multi-byte character
// may straddle buffers and its trailing byte may look like a delimiter.
// next() consumes part of the input and returns a view valid until the
// next call. UTF8 uses the caller's original buffer.
class CopyInputDecoder {
public:
    std::string_view next(const CopyEncoding*, std::string_view& input);
    void finish() const;
private:
    std::string partial_;
    std::string decoded_;
};

void validateCopyOutputEncoding(const CopyPlan&);

} // namespace dbms
