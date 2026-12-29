// A cold reopen can read a type while another session calls bootstrap().
#include "catalog/type_registry.h"
#include <atomic>
#include <cassert>
#include <iostream>
#include <thread>
#include <vector>

int main() {
    using namespace dbms;
    auto& registry = TypeRegistry::instance();
    const auto* text = registry.findType("text");
    assert(text && text->canonicalName == "text");

    // Readers can retain a result pointer across another registration.
    TypeEntry entry = *text;
    entry.canonicalName = "custom_text";
    entry.typlen = 16;
    registry.registerType(entry, {"title"});
    const auto* first = registry.findType("TITLE");
    assert(first && first->typlen == 16);

    std::atomic<unsigned> ready{0};
    std::atomic<bool> start{false};
    const auto together = [&] {
        ++ready;
        while (!start.load()) std::this_thread::yield();
    };
    std::vector<std::thread> workers;
    for (int n = 0; n < 3; ++n) {
        workers.emplace_back([&] {
            together();
            for (int i = 0; i < 2048; ++i) {
                assert(registry.findType("TEXT") == text);
                assert(registry.normalizeTypeName("int4") == "integer");
                const auto* varchar = registry.findType("varchar");
                assert(varchar && varchar->canonicalName == "character varying");
                const auto* title = registry.findType("title");
                assert(title && title->canonicalName == "custom_text");
                assert(title->typlen == 16 || title->typlen == 32);
                assert(first->typlen == 16);
            }
        });
    }
    workers.emplace_back([&] {
        together();
        for (int i = 0; i < 64; ++i) {
            registry.bootstrap();
            entry.typlen = (i % 2 == 0) ? 16 : 32;
            registry.registerType(entry);
        }
    });
    while (ready.load() != workers.size()) std::this_thread::yield();
    start = true;
    for (auto& worker : workers) worker.join();

    assert(first->typlen == 16);
    assert(registry.findType("title")->typlen == 32);
    assert(registry.findType("custom_text") == registry.findType("title"));
    entry.canonicalName = "other_text";
    registry.registerType(entry, {"title"});
    entry.canonicalName = "custom_text";
    registry.registerType(entry);
    assert(registry.normalizeTypeName("title") == "other_text");
    assert(registry.findType("title") == registry.findType("other_text"));
    std::cout << "[TYPE REGISTRY] concurrent bootstrap and stable lookups passed\n";
}
