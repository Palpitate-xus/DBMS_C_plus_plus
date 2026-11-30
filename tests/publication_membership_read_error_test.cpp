// test_sources: src/replication/LogicalDecoder.cpp
#include "replication/LogicalDecoder.h"
#include "common/DbError.h"
#include "common/DirectoryReader.h"
#include <cassert>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <sys/stat.h>
#include <unistd.h>

int main() {
    using namespace dbms;
    namespace fs = std::filesystem;
    char pattern[] = "/tmp/dbms-publication-read-XXXXXX";
    const char* created = ::mkdtemp(pattern);
    assert(created);
    const fs::path directory(created);
    auto& catalog = PublicationCatalog::instance();
    Publication publication;
    publication.name = "normal_rows";
    publication.owner = "test";
    publication.tables = {"rows"};
    publication.publishDelete = false;
    std::string error;
    assert(catalog.create(directory.string(), publication, error));
    assert(catalog.publishes(directory.string(), "rows"));
    assert(!catalog.publishes(directory.string(), "other"));
    assert(catalog.publishes(directory.string(), "rows", LogicalChange::Op::Insert));
    assert(!catalog.publishes(directory.string(), "rows", LogicalChange::Op::Delete));
    const fs::path invalid = directory / "incomplete.publication";
    { std::ofstream out(invalid); out << "INCOMPLETE\n"; assert(out.good()); }
    int failures = 0;
    for (int kind = -1; kind < 4; ++kind) {
        bool rejected = false;
        try {
            if (kind == -1) (void)catalog.publishes(directory.string(), "rows");
            else (void)catalog.publishes(directory.string(), "rows", static_cast<LogicalChange::Op>(kind));
        } catch (const DbError& failure) {
            rejected = failure.sqlState() == "58030";
        }
        if (!rejected) { ++failures; std::cerr << "publication read failure swallowed kind=" << kind << '\n'; }
    }
    // Rejection must leave both images in place. A normal repair permits a
    // retry; it is not interpreted as a lasting negative membership cache.
    assert(fs::is_regular_file(invalid));
    assert(fs::is_regular_file(directory / "normal_rows.publication"));
    fs::remove(invalid);
    assert(catalog.publishes(directory.string(), "rows"));
    assert(!catalog.publishes(directory.string(), "rows", LogicalChange::Op::Delete));
    // Catalog listings must be sorted even when membership reads use an
    // unordered traversal. An action can be enabled by a different publication.
    Publication second = publication;
    second.name = "all_deletes";
    second.publishAllTables = true;
    second.publishInsert = false;
    second.publishDelete = true;
    second.publishTruncate = false;
    assert(catalog.create(directory.string(), second, error));
    std::vector<Publication> listed;
    assert(catalog.list(directory.string(), listed, error));
    assert(listed.size() == 2 && listed[0].name == second.name && listed[1].name == publication.name);
    assert(catalog.publishes(directory.string(), "rows", LogicalChange::Op::Delete));
    assert(catalog.publishes(directory.string(), "other", LogicalChange::Op::Delete));
    assert(!catalog.publishes(directory.string(), "other", LogicalChange::Op::Insert));

    const auto checkInvalidEntry = [&] {
        assert(!catalog.list(directory.string(), listed, error) && listed.empty() && !error.empty());
        bool rejected = false;
        try { (void)catalog.publishes(directory.string(), "rows", LogicalChange::Op::Insert); }
        catch (const DbError& e) { rejected = e.sqlState() == "58030"; }
        assert(rejected);
        assert(!catalog.renameTable(directory.string(), "rows", "moved", error));
        assert(!catalog.removeTable(directory.string(), "rows", error));
        assert(!catalog.rename(directory.string(), "incomplete", "replacement", error));
        Publication broken = publication;
        broken.name = "incomplete";
        assert(!catalog.update(directory.string(), broken, error));
        assert(!catalog.drop(directory.string(), "incomplete", error));
        std::vector<std::string> missing;
        assert(!catalog.dropMany(directory.string(), {second.name, "incomplete"}, false, missing, error));
        assert(fs::is_regular_file(directory / "all_deletes.publication"));
        assert(!fs::exists(directory / "replacement.publication"));
    };
    fs::create_directory(invalid);
    checkInvalidEntry();
    fs::remove(invalid);
    assert(::mkfifo(invalid.c_str(), 0600) == 0);
    checkInvalidEntry();
    fs::remove(invalid);
    assert(catalog.list(directory.string(), listed, error));
    assert(listed.size() == 2 && listed[1].tables == publication.tables);
    const auto legacy = directory / "legacy_rows.publication";
    {
        std::ofstream out(legacy, std::ios::binary);
        out << "  test\t1 1\v0 0\r\nlegacy table\nlegacy_table_without_newline";
        assert(out.good());
    }
    assert(catalog.list(directory.string(), listed, error));
    assert(listed.size() == 3 && listed[1].name == "legacy_rows" &&
           listed[1].owner == "test" && !listed[1].publishTruncate &&
           listed[1].tables == (std::vector<std::string>{"legacy table", "legacy_table_without_newline"}));
    assert(catalog.publishes(directory.string(), "legacy table", LogicalChange::Op::Insert));
    assert(catalog.publishes(directory.string(), "legacy_table_without_newline", LogicalChange::Op::Update));
    assert(!catalog.publishes(directory.string(), "legacy table", LogicalChange::Op::Truncate));
    assert(!catalog.publishes(directory.string(), "legacy", LogicalChange::Op::Insert));
    assert(catalog.renameTable(directory.string(), "legacy table", "renamed", error));
    assert(catalog.publishes(directory.string(), "renamed", LogicalChange::Op::Insert));
    assert(!catalog.publishes(directory.string(), "legacy table", LogicalChange::Op::Insert));
    assert(catalog.removeTable(directory.string(), "renamed", error));
    assert(!catalog.publishes(directory.string(), "renamed", LogicalChange::Op::Insert));
    const std::vector<std::string> badDefinitions = {
        "test 1 1 1 1 0 extra\nrows\n",
        "test 1 1 2 1 0\nrows\n",
        "test 1 1 1 1 0\nrows\n\n",
        "test 1 1 1 1 0\nrows\ntail\r",
        std::string("test 1 1 1 1 0\nrows\ntail") + '\0',
    };
    for (const auto& bytes : badDefinitions) {
        {
            std::ofstream out(invalid, std::ios::binary);
            out.write(bytes.data(), bytes.size());
            assert(out.good());
        }
        assert(!catalog.list(directory.string(), listed, error) && listed.empty());
        bool rejected = false;
        try { (void)catalog.publishes(directory.string(), "rows", LogicalChange::Op::Insert); }
        catch (const DbError& e) { rejected = e.sqlState() == "58030"; }
        assert(rejected);
    }
    fs::remove(invalid);
    assert(catalog.publishes(directory.string(), "rows", LogicalChange::Op::Insert));
    // Scan the opened directory to completion after its pathname has been
    // reassigned. Readers must discard the retired owner's result.
    const auto active = directory / "active";
    fs::create_directory(active);
    std::error_code ec;
    DirectoryReader scan(active, ec);
    assert(!ec);
    fs::rename(active, directory / "retired");
    fs::create_directory(active);
    while (scan.next(ec)) {}
    assert(ec.value() == ESTALE);
    fs::remove_all(directory);
    std::cout << "[PUBLICATION READ] swallowed failures=" << failures << '\n';
    return failures ? 1 : 0;
}
