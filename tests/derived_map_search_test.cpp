// test_sources: src/storage/FreeSpaceMap.cpp src/storage/VisibilityMap.cpp
#include "test_nothrow_allocations.h"
#include "storage/FreeSpaceMap.h"
#include "storage/VisibilityMap.h"

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <new>
#include <random>
#include <stdexcept>
#include <sys/wait.h>
#include <unistd.h>

namespace {
thread_local unsigned failAllocation = 0;
void require(bool ok, const char* message) {
    if (!ok) throw std::runtime_error(message);
}

using dbms::FreeSpaceMap;
using dbms::VisibilityMap;

void writeBytes(const std::string& name, const std::vector<uint8_t>& bytes) {
    std::ofstream out(name, std::ios::binary);
    out.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    require(out.good(), "write map");
}

void check(const FreeSpaceMap& map, const std::vector<uint8_t>& bytes,
           uint8_t minimum, uint32_t start) {
    uint32_t expected = 0;
    for (size_t i = start; i < bytes.size(); ++i) {
        if (bytes[i] != 255 && bytes[i] >= minimum) {
            expected = static_cast<uint32_t>(i);
            break;
        }
    }
    require(map.findPage(minimum, start) == expected, "first qualifying page");
}

void peerWrite(const std::string& path) {
    FreeSpaceMap peer(path);
    require(peer.open(), "open in peer");
    peer.setFreePercent(70, 83);
    peer.setFreePercent(4096, 0);
    require(peer.flushChecked(), "publish peer changes");
}

void search(const std::string& path, const char* executable) {
    std::vector<uint8_t> bytes(4097, 255);
    bytes[0] = 0;
    bytes.back() = 254;
    writeBytes(path, bytes);
    FreeSpaceMap map(path);
    require(map.open(), "open FSM");
    // Allocation of the optional search tree can fail. The checked bytes
    // still contain the exact answer, including the last partial group.
    failAllocation = 1;
    const auto tail = map.findPage(254);
    failAllocation = 0;
    require(tail == 4096, "allocation failure falls back to byte scan");
    check(map, bytes, 254, 1);
    std::filesystem::create_hard_link(path, path + ".alias");
    FreeSpaceMap alias(path + ".alias");
    require(alias.open(), "open inode alias");

    map.setFreePercent(2069, 97); // Unpublished when the peer changes another group.
    bytes[2069] = 97;
    const pid_t child = fork();
    require(child >= 0, "fork");
    if (child == 0) {
        execl(executable, executable, "--peer", path.c_str(), nullptr);
        _exit(127);
    }
    int status = 0;
    require(waitpid(child, &status, 0) == child && WIFEXITED(status) && WEXITSTATUS(status) == 0,
            "peer completed");
    bytes[70] = 83;
    bytes[4096] = 0;
    check(alias, bytes, 80, 1);
    check(map, bytes, 90, 1);
    check(map, bytes, 100, 1);
    require(map.flushChecked(), "merge pending cells with peer publication");

    std::mt19937 random(42);
    for (unsigned i = 0; i < 2400; ++i) {
        const size_t index = i % 11 == 0 ? 8192 + i : random() % bytes.size();
        const uint8_t value = i % 7 == 0 ? 255 : random() % 255;
        if (index >= bytes.size()) bytes.resize(index + 1, 255);
        bytes[index] = value;
        (i % 2 ? map : alias).setFreePercent(index, value);
        check(map, bytes, random() % 256, random() % (bytes.size() + 20));
        check(alias, bytes, 254, 63);
    }
    for (uint32_t start : {0U, 1U, 63U, 64U, 65U, 4095U, 4096U, 8192U, UINT32_MAX})
        for (unsigned minimum = 0; minimum <= 255; ++minimum)
            check(map, bytes, minimum, start);
    require(alias.flushChecked(), "durable updated map");
    const std::string retired = path + ".retired";
    std::filesystem::rename(path, retired);
    writeBytes(path, {255, 100});
    require(map.findPage(80) == 0, "stale owner cannot use cached tree");
    check(alias, bytes, 80, 1);
    FreeSpaceMap replacement(path);
    require(replacement.open() && replacement.findPage(80) == 1, "replacement has its own map");
}

template<class Map, class Set, class Extent, class Get>
void failedGrowth(const std::string& path, Set set, Extent extent, Get get) {
    for (unsigned ordinal : {1U, 2U}) {
        Map map(path + std::to_string(ordinal));
        require(map.open(), "open growth fixture");
        set(map, 1);
        require(map.flushChecked(), "initial publication");
        const auto before = extent(map);
        bool threw = false;
        failAllocation = ordinal;
        try { set(map, 65535); }
        catch (const std::bad_alloc&) { threw = true; }
        failAllocation = 0;
        require(threw, "injected allocation failure");
        require(extent(map) == before && map.quiescentForSnapshot(), "failed edit changed map or extent");
        set(map, 65535);
        require(get(map, 65535) && map.flushChecked() && map.quiescentForSnapshot(), "retry publishes edit");
    }
}
} // namespace

void* operator new(std::size_t size) {
    if (failAllocation && --failAllocation == 0) throw std::bad_alloc();
    if (void* ptr = std::malloc(size ? size : 1)) return ptr;
    throw std::bad_alloc();
}
void operator delete(void* ptr) noexcept { std::free(ptr); }
void operator delete(void* ptr, std::size_t) noexcept { std::free(ptr); }

int main(int argc, char** argv) {
    if (argc == 3 && std::string(argv[1]) == "--peer") {
        peerWrite(argv[2]);
        return 0;
    }
    char temp[] = "/tmp/dbms-map-search-XXXXXX";
    require(mkdtemp(temp) != nullptr, "create private fixture");
    try {
        const std::string dir = std::string(temp) + "/";
        const auto self = std::filesystem::canonical("/proc/self/exe").string();
        search(dir + "pages.fsm", self.c_str());
        failedGrowth<FreeSpaceMap>(dir + "grow.fsm",
            [](auto& m, auto p) { m.setFreePercent(p, 71); },
            [](auto& m) { return m.numPages(); },
            [](auto& m, auto p) { return m.getFreePercent(p) == 71; });
        failedGrowth<VisibilityMap>(dir + "grow.vm",
            [](auto& m, auto p) { m.setAllVisible(p, true); },
            [](auto& m) { return m.capacity(); },
            [](auto& m, auto p) { return m.isAllVisible(p); });
    } catch (...) {
        std::filesystem::remove_all(temp);
        throw;
    }
    std::filesystem::remove_all(temp);
    std::cout << "FSM search, peer publications, allocation failures and map retries passed\n";
}
