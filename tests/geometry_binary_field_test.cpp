#include "common/GeometryValue.h"

#include <cstring>
#include <iostream>
#include <random>
#include <stdexcept>

int main() {
    using namespace dbms;
    using Result = GeometryDecodeResult;
    size_t checks = 0;
    const auto check = [&](bool ok) {
        if (!ok) throw std::runtime_error("geometry binary check " + std::to_string(checks));
        ++checks;
    };
    std::string text, input;
    const auto append = [&](uint64_t bits, int bytes) {
        for (int i = bytes - 1; i >= 0; --i)
            input.push_back(static_cast<char>(bits >> (8 * i)));
    };

    // Build double coordinates from independent random IEEE bit patterns.
    // Include signed zero, the smallest subnormal and largest finite double.
    std::mt19937_64 random(186);
    for (uint32_t oid : {600, 601, 602, 603, 604, 628, 718}) {
        for (int round = 0; round < 128; ++round) {
            input.clear();
            const auto width = geometryTypeLengthForOid(oid);
            size_t n = width > 0 ? width / 8 : 2 * (1 + random() % 32);
            if (oid == 602) input.push_back(round % 2);
            if (width < 0) append(n / 2, 4);
            for (size_t i = 0; i < n; ++i) {
                uint64_t bits;
                do { bits = random(); } while (((bits >> 52) & 2047) == 2047);
                if (round == 0) bits = i % 2 ? 1 : 0x8000000000000000ULL;
                if (round == 1) bits = 0x7fefffffffffffffULL;
                if (oid == 628 && i == 0) bits = 0x3ff0000000000000ULL;
                if (oid == 718 && i == 2) bits &= 0x7fffffffffffffffULL;
                append(bits, 8);
            }
            if (oid == 603) {
                // Put the larger coordinates first just as box_recv does.
                for (size_t i : {0, 8}) {
                    const auto number = [&](size_t offset) {
                        uint64_t bits = 0;
                        for (int j = 0; j < 8; ++j)
                            bits = (bits << 8) | static_cast<unsigned char>(input[offset + j]);
                        double x;
                        std::memcpy(&x, &bits, sizeof(x));
                        return x;
                    };
                    if (number(i) < number(i + 16))
                        for (size_t j = i; j < i + 8; ++j) std::swap(input[j], input[j + 16]);
                }
            }
            check(decodeGeometryField(oid, input, text, 65536) == Result::Ok);
            const size_t exact = text.size();
            std::vector<uint8_t> output;
            check(encodeGeometryBinary(text, oid, output));
            check(input.size() == output.size() && !std::memcmp(input.data(), output.data(), input.size()));
            check(decodeGeometryField(oid, input, text, exact) == Result::Ok);
            check(decodeGeometryField(oid, input, text, exact - 1) == Result::TooLarge);
            check(decodeGeometryField(oid, input + "x", text, exact) == Result::Invalid);
            for (size_t nbytes = 0; nbytes < input.size(); ++nbytes)
                check(decodeGeometryField(oid, std::string_view(input).substr(0, nbytes), text, exact)
                      == Result::Truncated);
        }
    }
    std::cout << "Geometry fields passed " << checks << " checks\n";
}
