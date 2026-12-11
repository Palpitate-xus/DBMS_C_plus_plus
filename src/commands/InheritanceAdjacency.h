#pragma once

#include "commands/InheritanceGraph.h"

#include <array>
#include <cerrno>
#include <fcntl.h>
#include <memory>
#include <mutex>
#include <optional>
#include <poll.h>
#include <sys/inotify.h>
#include <sys/stat.h>
#include <unistd.h>
#include <utility>

namespace dbms::inheritance_graph {

struct Adjacency {
    std::map<std::string, std::vector<std::string>, std::less<>> children;
    size_t links = 0;
};

namespace adjacency_detail {

inline constexpr size_t retainedLinks = 8192;
inline constexpr off_t retainedBytes = 256 * 1024;
inline constexpr size_t retainedImages = 8;

// File size and modification time alone do not identify an atomic rewrite,
// or an in-place edit that preserves timestamps.
inline bool sameImage(const struct stat& a, const struct stat& b) noexcept {
    return a.st_dev == b.st_dev && a.st_ino == b.st_ino && a.st_mode == b.st_mode &&
        a.st_size == b.st_size && a.st_mtim.tv_sec == b.st_mtim.tv_sec &&
        a.st_mtim.tv_nsec == b.st_mtim.tv_nsec && a.st_ctim.tv_sec == b.st_ctim.tv_sec &&
        a.st_ctim.tv_nsec == b.st_ctim.tv_nsec;
}

struct Descriptor {
    Descriptor() = default;
    explicit Descriptor(int descriptor) : value(descriptor) {}
    Descriptor(const Descriptor&) = delete;
    Descriptor& operator=(const Descriptor&) = delete;
    Descriptor(Descriptor&& other) noexcept : value(std::exchange(other.value, -1)) {}
    Descriptor& operator=(Descriptor&& other) noexcept {
        if (this != &other) {
            if (value >= 0) ::close(value);
            value = std::exchange(other.value, -1);
        }
        return *this;
    }
    ~Descriptor() { if (value >= 0) ::close(value); }
    int value = -1;
};

inline Descriptor watchChanges(const Descriptor& file) {
    Descriptor watch{::inotify_init1(IN_CLOEXEC | IN_NONBLOCK)};
    if (watch.value < 0) return watch;
    // Watch the already-checked open inode, not a fresh resolution of the
    // database's path. An atomic replacement can happen before the watch.
    const std::string bound = "/proc/self/fd/" + std::to_string(file.value);
    if (::inotify_add_watch(watch.value, bound.c_str(),
            IN_MODIFY | IN_ATTRIB | IN_CLOSE_WRITE | IN_DELETE_SELF | IN_MOVE_SELF) < 0) return {};
    return watch;
}

inline bool unchanged(const Descriptor& watch) noexcept {
    if (watch.value < 0) return false;
    struct pollfd events{watch.value, POLLIN, 0};
    // Never drain a changed watch and reuse it. Any event (also overflow or
    // watch removal), or inability to check the descriptor, means reload.
    return ::poll(&events, 1, 0) == 0;
}

inline std::shared_ptr<Adjacency> readLinks(int descriptor,
        std::optional<std::string_view> probeParent, bool canRetain) {
    auto result = std::make_shared<Adjacency>();
    const auto add = [&](std::string_view line) {
        if (line.empty()) return;
        const auto link = parse(line);
        if (++result->links == retainedLinks + 1 && canRetain && probeParent) {
            // This image cannot be retained. A yes/no or direct-child probe
            // should not build the rest of a very large unrelated topology.
            const auto selected = result->children.find(*probeParent);
            auto keep = selected == result->children.end() ? decltype(result->children)::node_type{}
                                                           : result->children.extract(selected);
            result->children.clear();
            if (!keep.empty()) result->children.insert(std::move(keep));
            canRetain = false;
        }
        if (!canRetain && probeParent && link.parent != *probeParent) return;
        auto childList = result->children.lower_bound(link.parent);
        if (childList == result->children.end() || childList->first != link.parent)
            childList = result->children.emplace_hint(childList, std::string(link.parent), std::vector<std::string>{});
        childList->second.emplace_back(link.child);
    };
    std::array<char, 16384> buffer;
    std::string pending;
    for (;;) {
        const auto got = ::read(descriptor, buffer.data(), buffer.size());
        if (got == 0) break;
        if (got < 0) {
            if (errno == EINTR) continue;
            throw DbError("58030", "could not read inheritance links");
        }
        pending.append(buffer.data(), static_cast<size_t>(got));
        size_t offset = 0;
        auto end = pending.find('\n');
        while (end != std::string::npos) {
            add(std::string_view(pending).substr(offset, end - offset));
            offset = end + 1;
            end = pending.find('\n', offset);
        }
        pending.erase(0, offset);
    }
    add(pending);
    return result;
}

struct Entry {
    std::filesystem::path path;
    struct stat identity{};
    std::shared_ptr<const Adjacency> graph;
    Descriptor watch;
};

struct Cache {
    std::mutex mutex;
    std::vector<Entry> entries;
};

inline Cache& cache() {
    // Storage transactions and worker lifetimes can outlast other statics.
    static auto* value = new Cache();
    return *value;
}

} // namespace adjacency_detail

// Shared by direct-child probes and transitive data/lock planning. Cache the
// stored links, never a session's filtered result or an entire SQL plan.
// With a probe parent the caller only uses that parent, so uncached reads may
// omit other parents from the returned image (but still validate all links).
inline std::shared_ptr<const Adjacency> loadAdjacency(const std::filesystem::path& path,
        std::optional<std::string_view> probeParent = std::nullopt) {
    using namespace adjacency_detail;
    for (int attempt = 0; attempt < 3; ++attempt) {
        struct stat listed{};
        if (::lstat(path.c_str(), &listed) != 0) {
            if (errno == ENOENT) return {};
            if (errno == EINTR) continue;
            throw DbError("58030", "could not inspect inheritance links");
        }
        if (!S_ISREG(listed.st_mode)) throw DbError("58030", "could not inspect inheritance links");

        auto& state = cache();
        {
            std::lock_guard<std::mutex> guard(state.mutex);
            const auto found = std::find_if(state.entries.begin(), state.entries.end(), [&](const auto& item) {
                return item.path == path && sameImage(item.identity, listed);
            });
            if (found != state.entries.end()) {
                // Same-inode writes in one kernel clock tick can have the
                // same size, mtime and ctime. Stat alone cannot prove a hit.
                if (unchanged(found->watch)) {
                    std::rotate(state.entries.begin(), found, found + 1);
                    return state.entries.front().graph;
                }
                state.entries.erase(found);
            }
        }

        const Descriptor file{::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK)};
        if (file.value < 0) {
            if (errno == ENOENT || errno == EINTR) continue;
            throw DbError("58030", "could not open inheritance links");
        }
        struct stat before{}, after{}, current{};
        if (::fstat(file.value, &before) != 0) throw DbError("58030", "could not inspect open inheritance links");
        if (!sameImage(before, listed)) continue;
        auto watch = before.st_size <= retainedBytes ? watchChanges(file) : Descriptor{};
        const auto stable = [&] {
            return ::fstat(file.value, &after) == 0 && sameImage(before, after) &&
                ::lstat(path.c_str(), &current) == 0 && sameImage(before, current) &&
                (watch.value < 0 || unchanged(watch));
        };
        std::shared_ptr<const Adjacency> graph;
        try {
            graph = readLinks(file.value, probeParent, watch.value >= 0);
        } catch (const DbError&) {
            if (!stable()) continue;
            throw;
        }
        if (!stable()) continue;

        // A large image or unavailable notification backend must not prevent
        // the read. Never retain an image that cannot be watched.
        if (watch.value >= 0 && graph->links <= retainedLinks) {
            std::lock_guard<std::mutex> guard(state.mutex);
            auto& entries = state.entries;
            entries.erase(std::remove_if(entries.begin(), entries.end(), [&](const auto& entry) {
                return entry.path == path;
            }), entries.end());
            if (entries.size() >= retainedImages) entries.pop_back();
            entries.insert(entries.begin(), Entry{path, before, graph, std::move(watch)});
        }
        return graph;
    }
    throw DbError("40001", "inheritance links changed while reading them");
}

} // namespace dbms::inheritance_graph
