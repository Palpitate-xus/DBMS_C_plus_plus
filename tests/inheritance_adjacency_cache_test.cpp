// test_link_flags: -Wl,--wrap=inotify_init1
#include "commands/InheritanceAdjacency.h"

#include <cassert>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>

namespace fs = std::filesystem;
using dbms::inheritance_graph::loadAdjacency;

static bool disableNotifications = false;
extern "C" int __real_inotify_init1(int flags);
extern "C" int __wrap_inotify_init1(int flags) {
    if (!disableNotifications) return __real_inotify_init1(flags);
    errno = ENOSPC;
    return -1;
}

static void write(const fs::path& path, const std::string& bytes) {
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    output << bytes;
    output.close();
    assert(output);
}

static void expectError(const fs::path& file, std::string_view sqlstate) {
    try {
        (void)loadAdjacency(file);
        assert(false);
    } catch (const dbms::DbError& error) {
        assert(error.sqlState() == sqlstate);
    }
}

int main() {
    std::string directory = (fs::temp_directory_path() / "dbms-inheritance-adjacency-XXXXXX").string();
    if (!::mkdtemp(directory.data())) throw std::runtime_error("cannot make test directory");
    struct Cleanup {
        fs::path directory;
        ~Cleanup() { std::error_code ignored; fs::remove_all(directory, ignored); }
    } cleanup{directory};
    const auto file = cleanup.directory / ".inherits";
    const auto replacement = file.parent_path() / "next.inherits";
    assert(!loadAdjacency(file));

    write(file, "root|leaf_a\nroot|leaf_b\nleaf_b|nested|2");
    const auto first = loadAdjacency(file);
    assert(first && first == loadAdjacency(file));
    assert(first->links == 3);
    assert((first->children.at("root") == std::vector<std::string>{"leaf_a", "leaf_b"}));
    assert(first->children.at("leaf_b").front() == "nested");

    const auto mtime = fs::last_write_time(file);
    write(replacement, "root|leaf_c\nroot|leaf_b\nleaf_b|nested|2");
    fs::last_write_time(replacement, mtime);
    fs::rename(replacement, file);
    assert(fs::last_write_time(file) == mtime);
    const auto second = loadAdjacency(file);
    assert(second != first && second == loadAdjacency(file));
    assert(first->children.at("root").front() == "leaf_a");
    assert(second->children.at("root").front() == "leaf_c");

    write(file, "root|leaf_d\nroot|leaf_b\nleaf_b|nested|2");
    fs::last_write_time(file, mtime);
    assert(loadAdjacency(file)->children.at("root").front() == "leaf_d");

    fs::remove(file);
    assert(!loadAdjacency(file));
    fs::create_directory(file);
    expectError(file, "58030");
    fs::remove(file);
    write(replacement, "root|leaf_e\n");
    fs::create_symlink(replacement, file);
    expectError(file, "58030");
    fs::remove(file);
    write(file, "root|ok\nnot a link\n");
    expectError(file, "XX001");
    write(file, "root|ok\n");
    assert(loadAdjacency(file)->children.at("root").front() == "ok");

    std::string large;
    for (size_t i = 0; i < 8200; ++i) large += "root|child_" + std::to_string(i) + '\n';
    write(file, large);
    const auto many = loadAdjacency(file);
    assert(many->links == 8200 && many->children.at("root").back() == "child_8199");
    assert(many != loadAdjacency(file)); // Too large to retain, not too large to read.
    const auto unrelated = loadAdjacency(file, std::string_view("unrelated"));
    assert(unrelated->links == 8200 && unrelated->children.empty());
    const auto selected = loadAdjacency(file, std::string_view("root"));
    assert(selected->links == 8200 && selected->children.at("root").size() == 8200);

    write(file, "root|ok\n");
    const auto evicted = loadAdjacency(file);
    for (int i = 0; i < 8; ++i) {
        const auto path = cleanup.directory / ("other_" + std::to_string(i));
        write(path, "parent|child\n");
        const auto image = loadAdjacency(path);
        assert(image == loadAdjacency(path));
    }
    assert(evicted != loadAdjacency(file));

    disableNotifications = true;
    const auto unwatched = cleanup.directory / "unwatched";
    write(unwatched, "root|first\nother|spare\n");
    const auto unretained = loadAdjacency(unwatched, std::string_view("root"));
    assert(unretained->children.size() == 1 && unretained->children.at("root").front() == "first");
    assert(unretained != loadAdjacency(unwatched));
    write(unwatched, "root|after\nother|spare\n");
    assert(loadAdjacency(unwatched)->children.at("root").front() == "after");
    fs::remove(file);
    fs::remove(replacement);
    std::cout << "PASS: inheritance adjacency reuse, identity, read errors, and retention bound\n";
}
