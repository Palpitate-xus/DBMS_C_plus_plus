#pragma once

#include "SessionSetting.h"
#include <optional>
#include <string>
#include <string_view>

namespace dbms {

enum class WalCompression { Off, Pglz };

inline const char* walCompressionName(WalCompression value) {
    return value == WalCompression::Pglz ? "pglz" : "off";
}

inline std::optional<WalCompression> parseWalCompression(std::string_view input) {
    std::string value(input);
    for (auto& c : value)
        if (c >= 'A' && c <= 'Z') c += 'a' - 'A';
    if (value == "off" || value == "false" || value == "no" || value == "0")
        return WalCompression::Off;
    if (value == "pglz" || value == "on" || value == "true" || value == "yes" || value == "1")
        return WalCompression::Pglz;
    return std::nullopt;
}

class SessionWalCompression : public SessionSetting<std::optional<WalCompression>> {
    std::optional<WalCompression> startup_;
public:
    WalCompression effective(WalCompression instance) const {
        return get().value_or(startup_.value_or(instance));
    }
    void setStartup(WalCompression method) {
        *this = SessionWalCompression{};
        startup_ = method;
    }
};

} // namespace dbms
