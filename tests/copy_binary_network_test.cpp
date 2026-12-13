#include "commands/CopyBinary.h"

#include <iostream>

int main() {
    using namespace dbms;
    size_t checks = 0;
    const auto check = [&](bool ok) {
        if (!ok) throw std::runtime_error("network COPY check failed at " + std::to_string(checks));
        ++checks;
    };
    CopyPlan plan;
    plan.binary = true;
    plan.columnTypeOids = {869, 650, 829, 774};
    plan.networkOffsets = {21, 1, 49, 41};
    const auto encode = [&](const std::string& heap, unsigned nulls) {
        std::string bytes;
        for (size_t i = 0; i < plan.columnTypeOids.size(); ++i)
            appendStoredNetworkField(bytes, plan, i, heap, nulls & (1U << i));
        return bytes;
    };
    const auto corrupt = [&](const std::string& heap, unsigned nulls = 0) {
        try {
            encode(heap, nulls);
            check(false);
        } catch (const DbError& e) {
            check(e.sqlState() == "XX001");
        }
    };
    // Select columns in a different order from storage. Set every unused
    // IPv4 padding byte to a nonzero value to detect overlong output.
    std::string heap(55, '\xff');
    for (int width : {32, 128}) {
        for (int bits = 0; bits <= width; ++bits) {
            heap[1] = heap[21] = width == 32 ? 2 : 3;
            heap[2] = heap[22] = static_cast<char>(bits);
            heap[3] = 1;
            heap[23] = heap[4] = heap[24] = 0;
            for (int i = 0; i < width / 8; ++i)
                heap[5+i] = static_cast<char>(0xffU << std::clamp(8*i + 8 - bits, 0, 8));
            for (unsigned mask = 0; mask < 16; ++mask) {
                auto bytes = encode(heap, mask);
                std::string stream(binaryCopyHeader);
                stream += bytes;
                stream += binaryCopyTrailer;
                CopyBinaryInput input(plan);
                size_t count = 0;
                input.consume({stream.begin(), stream.end()}, [&](CopyFields& fields, uint64_t line) {
                    check(++count == 1 && line == 1 && fields.size() == 4);
                    std::string rebuilt;
                    for (size_t i = 0; i < fields.size(); ++i) {
                        const auto& value = fields[i].value;
                        check(value.has_value() == !(mask & (1U << i)));
                        appendBinaryCopyField(rebuilt, plan, i, value.value_or(""), !value);
                    }
                    check(rebuilt == bytes);
                });
                input.finish();
                check(count == 1);
            }
            if (bits < width) {
                auto bad = heap;
                bad[4 + width/8] |= 1;
                corrupt(bad);
            }
        }
        heap[22] = static_cast<char>(width + 1);
        corrupt(heap);
        heap[22] = 0;
        heap[21] = 4;
        corrupt(heap);
    }
    for (size_t len = 0; len < heap.size(); ++len)
        corrupt(heap.substr(0, len), 3);
    check(encode({}, 15) == std::string("\0\4", 2) + std::string(16, '\xff'));
    std::cout << "COPY_BINARY_NETWORK passed " << checks << " checks\n";
}
