#include "common/DatabaseMetadataWrite.h"

#include <cassert>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <iostream>
#include <thread>
#include <unistd.h>

int main() {
    using dbms::DatabaseMetadataWrite;
    char scratch[] = "/tmp/dbms-metadata-generation-XXXXXX";
    const auto* name = ::mkdtemp(scratch);
    assert(name);
    const std::filesystem::path root(name);
    std::filesystem::create_directory(root / "left");
    std::filesystem::create_directory(root / "right");
    const auto before = DatabaseMetadataWrite::quiescentGeneration();
    assert(before);

    std::promise<void> ready, release;
    auto unlocked = release.get_future();
    std::thread oldPublisher([&] {
        const DatabaseMetadataWrite outer(root / "left");
        assert(outer.acquired());
        {
            const DatabaseMetadataWrite nested(root / "left" / ".");
            assert(nested.acquired() && !DatabaseMetadataWrite::quiescentGeneration());
        }
        ready.set_value();
        unlocked.wait();
    });
    ready.get_future().wait();
    assert(!DatabaseMetadataWrite::quiescentGeneration());
    {
        const DatabaseMetadataWrite contender(root / "left" / ".");
        assert(!contender.acquired() && contender.contended());
        const DatabaseMetadataWrite other(root / "right");
        assert(other.acquired());
        release.set_value();
        oldPublisher.join();
        assert(!DatabaseMetadataWrite::quiescentGeneration());
    }
    const auto after = DatabaseMetadataWrite::quiescentGeneration();
    assert(after && after != before);
    std::filesystem::remove_all(root);
    std::cout << "[METADATA GENERATION] nested, contended and independent publishers checked\n";
}
