// test_link_flags: -Wl,--wrap=send
#include "network/PostgresProtocol.h"

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <iostream>
#include <limits>
#include <optional>
#include <stdexcept>
#include <sys/socket.h>
#include <unistd.h>

namespace {
using Bytes = std::vector<uint8_t>;
int tracked = -1;
Bytes sent;
size_t writes = 0;
size_t sendLimit = std::numeric_limits<size_t>::max();
size_t failAt = std::numeric_limits<size_t>::max();
bool interruptNext = false;

void check(bool ok, const char* description) {
    if (!ok) throw std::runtime_error(description);
}

void append32(Bytes& buffer, uint32_t value) {
    for (int shift = 24; shift >= 0; shift -= 8)
        buffer.push_back(static_cast<uint8_t>(value >> shift));
}

void expectRow(Bytes& stream, const std::vector<std::optional<std::string>>& cells) {
    Bytes body{static_cast<uint8_t>(cells.size() >> 8), static_cast<uint8_t>(cells.size())};
    for (const auto& cell : cells) {
        append32(body, cell ? static_cast<uint32_t>(cell->size()) : UINT32_MAX);
        if (cell) body.insert(body.end(), cell->begin(), cell->end());
    }
    stream.push_back('D');
    append32(stream, static_cast<uint32_t>(body.size() + 4));
    stream.insert(stream.end(), body.begin(), body.end());
}
}

extern "C" ssize_t __real_send(int, const void*, size_t, int);
extern "C" ssize_t __wrap_send(int fd, const void* data, size_t length, int flags) {
    if (fd != tracked) return __real_send(fd, data, length, flags);
    ++writes;
    if (interruptNext) {
        interruptNext = false;
        errno = EINTR;
        return -1;
    }
    if (sent.size() >= failAt) {
        errno = EPIPE;
        return -1;
    }
    const size_t count = std::min({length, sendLimit, failAt - sent.size()});
    const auto* bytes = static_cast<const uint8_t*>(data);
    sent.insert(sent.end(), bytes, bytes + count);
    return static_cast<ssize_t>(count);
}

int main() {
    int pair[2];
    check(::socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0, "socketpair");
    dbms::SecureSocket sender(pair[0]), receiver(pair[1]);
    tracked = sender.fd;
    dbms::PostgresProtocol protocol(sender);
    std::vector<dbms::PgColumnDescription> columns(2);
    columns[0].typeOid = 25;
    columns[1].typeOid = 23;
    columns[1].formatCode = 1;
    const std::string seven("\0\0\0\7", 4);
    Bytes expected;
    dbms::PostgresProtocol::DataRowBatch batch(protocol, columns);
    check(!protocol.sendDataRow({"missing"}, columns, {}), "strict single row width");
    check(batch.append({"NULL","7"}, {false,false}, nullptr), "literal NULL");
    expectRow(expected, {"NULL", seven});
    check(!batch.append({"discard","invalid"}, {}, nullptr), "reject invalid binary field");
    check(!batch.append({"discard","7"}, {false}, nullptr), "reject partial null bitmap");
    check(batch.append({"NULL","NULL"}, {}, nullptr), "legacy null markers");
    expectRow(expected, {std::nullopt, std::nullopt});
    check(batch.append({}, {false,true}, nullptr), "pad missing text field");
    expectRow(expected, {"", std::nullopt});
    check(batch.append({"昆明","7","extra"}, {}, nullptr), "ignore extra field");
    expectRow(expected, {"昆明", seven});
    check(writes == 0, "small rows wait for flush");
    check(batch.flush() && batch.flush() && writes == 1 && sent == expected, "one complete write");

    const std::string large(131073, 'x');
    sendLimit = 37;
    interruptNext = true;
    check(batch.append({large, "7"}, {}, nullptr), "retry interrupted and short writes");
    expectRow(expected, {large, seven});
    check(sent == expected, "large row flushes intact");
    const std::vector<dbms::PgColumnDescription> noColumns;
    dbms::PostgresProtocol::DataRowBatch empty(protocol, noColumns);
    check(empty.append({}, {}, nullptr) && empty.flush(), "zero columns");
    expectRow(expected, {});
    check(sent == expected, "zero-column frame");
    check(batch.append({"tail","7"}, {}, nullptr), "pending tail");
    failAt = sent.size() + 3;
    check(!batch.flush() && sent.size() == failAt, "disconnect mid-frame");
    const auto failedWrites = writes;
    check(!batch.flush() && !batch.append({"again","7"}, {}, nullptr) && writes == failedWrites,
          "never replay a partially written frame");
    std::cout << "DataRow batch checks passed\n";
}
