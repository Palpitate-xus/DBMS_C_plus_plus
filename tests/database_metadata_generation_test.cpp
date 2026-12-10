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

    const auto database = root / "left";
    const auto index = database / "a.idx";
    std::filesystem::create_directory_symlink(database, root / "same-left");
    {
        DatabaseMetadataWrite replacement(database);
        assert(replacement.acquired());
        {
            const DatabaseMetadataWrite nested(database);
            assert(nested.acquired());
            assert(!replacement.narrowToIndex(index));
        }
        assert(replacement.narrowToIndex(index));
        assert(!DatabaseMetadataWrite::quiescentGeneration());
        auto check = std::async(std::launch::async, [&] {
            const DatabaseMetadataWrite catalogReader(database, DatabaseMetadataWrite::ObserveCatalog{});
            const DatabaseMetadataWrite alias(root / "same-left", root / "same-left" / "a.idx");
            const DatabaseMetadataWrite samePath(database, database / "." / "a.idx");
            const DatabaseMetadataWrite different(database, database / "b.idx");
            const DatabaseMetadataWrite changeDefinition(database);
            assert(catalogReader.acquired() && different.acquired());
            assert(!alias.acquired() && alias.contended());
            assert(!samePath.acquired() && samePath.contended());
            assert(!changeDefinition.acquired() && changeDefinition.contended());
            assert(!DatabaseMetadataWrite::quiescentGeneration());
        });
        check.get();
    }
    const auto replaced = DatabaseMetadataWrite::quiescentGeneration();
    assert(replaced && replaced != after);
    {
        const DatabaseMetadataWrite observer(database, DatabaseMetadataWrite::ObserveCatalog{});
        const DatabaseMetadataWrite writer(database);
        assert(observer.acquired());
        assert(!writer.acquired() && writer.contended());
        assert(DatabaseMetadataWrite::quiescentGeneration() == replaced);
    }
    const DatabaseMetadataWrite structural(database);
    assert(structural.acquired());
    std::filesystem::remove_all(root);
    std::cout << "[METADATA GENERATION] structural, exact-file and catalog observer fences checked\n";
}
