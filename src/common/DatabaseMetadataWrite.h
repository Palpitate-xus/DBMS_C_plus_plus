#pragma once

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <map>
#include <mutex>
#include <optional>
#include <utility>

namespace dbms {

// A structural writer protects the entire database, including any metadata
// before-image. Code that only replaces existing derived index data can
// instead exclude other replacements of that file while keeping definitions
// stable. A catalog observer may verify a durable image but may not publish.
class DatabaseMetadataWrite {
public:
    struct ObserveCatalog {};

    explicit DatabaseMetadataWrite(const std::filesystem::path& database,
                                   const std::filesystem::path& index = {}) {
        acquire(database, index.empty() ? Mode::Structural : Mode::Maintenance, index);
    }

    DatabaseMetadataWrite(const std::filesystem::path& database, ObserveCatalog) {
        acquire(database, Mode::Observe, {});
    }

    ~DatabaseMetadataWrite() {
        if (!acquired_) return;
        auto& registry = entries();
        std::lock_guard<std::mutex> lock(registry.mutex);
        const auto it = registry.databases.find(path_);
        auto& db = it->second;
        if (mode_ == Mode::Observe) {
            --db.observers;
        } else if (mode_ == Mode::Structural) {
            if (--db.structural->count == 0) {
                db.structural.reset();
                --registry.writers;
            }
        } else {
            const auto index = db.indexes.find(index_);
            if (--index->second.count == 0) {
                db.indexes.erase(index);
                --registry.writers;
            }
        }
        if (!db.structural && db.indexes.empty() && db.observers == 0)
            registry.databases.erase(it);
    }

    DatabaseMetadataWrite(const DatabaseMetadataWrite&) = delete;
    DatabaseMetadataWrite& operator=(const DatabaseMetadataWrite&) = delete;

    bool acquired() const { return acquired_; }
    bool contended() const { return contended_; }

    // After verifying the selected path and its ownership under structural
    // exclusion, switch to the exact file atomically. No structural writer
    // can change path ownership between validation and replacement.
    bool narrowToIndex(const std::filesystem::path& index) {
        if (!acquired_ || mode_ != Mode::Structural) return false;
        auto key = indexKey(index);
        if (key.empty()) return false;
        auto& registry = entries();
        std::lock_guard<std::mutex> lock(registry.mutex);
        auto& db = registry.databases.at(path_);
        if (db.structural->count != 1) return false;
        db.indexes.emplace(key, *db.structural);
        db.structural.reset();
        index_ = std::move(key);
        mode_ = Mode::Maintenance;
        return true;
    }

    // A reader can reuse an observation only if two such samples agree.
    // A publisher revokes previous samples before mutating any file. While
    // any writer is active, even a reentrant reader must not save a sample.
    static std::optional<uint64_t> quiescentGeneration() {
        auto& registry = entries();
        std::lock_guard<std::mutex> lock(registry.mutex);
        if (registry.writers != 0 || registry.generation == UINT64_MAX) return std::nullopt;
        return registry.generation;
    }

private:
    enum class Mode { Structural, Maintenance, Observe };
    struct Owner {
        uint64_t thread;
        size_t count;
    };
    struct Database {
        std::optional<Owner> structural;
        std::map<std::filesystem::path, Owner> indexes;
        size_t observers = 0;
    };
    struct Registry {
        std::mutex mutex;
        std::map<std::filesystem::path, Database> databases;
        size_t writers = 0;
        uint64_t generation = 0;
    };
    static Registry& entries() {
        static auto& registry = *new Registry;
        return registry;
    }

    static std::filesystem::path indexKey(const std::filesystem::path& index) {
        if (index.filename().empty() || index.filename() == "." || index.filename() == "..")
            return {};
        std::error_code error;
        const auto parent = std::filesystem::weakly_canonical(
            index.has_parent_path() ? index.parent_path() : std::filesystem::path("."), error);
        // Do not follow the destination's leaf. Callers verify ownership and
        // reject symlink files before replacing a generation.
        return error || parent.empty() ? std::filesystem::path{} : parent / index.filename();
    }

    void acquire(const std::filesystem::path& database, Mode requested,
                 const std::filesystem::path& index) {
        std::error_code error;
        path_ = std::filesystem::weakly_canonical(database, error);
        if (error || path_.empty()) return;
        if (requested == Mode::Maintenance) {
            index_ = indexKey(index);
            if (index_.empty()) return;
        }
        // Use a process-unique identity without a destructible thread-local.
        static std::atomic<uint64_t> nextThread{1};
        static thread_local const uint64_t thread =
            nextThread.fetch_add(1, std::memory_order_relaxed);
        auto& registry = entries();
        std::lock_guard<std::mutex> lock(registry.mutex);
        auto& db = registry.databases[path_];
        auto written = [&] {
            ++registry.writers;
            if (registry.generation != UINT64_MAX) ++registry.generation;
        };
        mode_ = requested;
        if (db.structural) {
            if (db.structural->thread != thread) {
                contended_ = true;
                return;
            }
            mode_ = Mode::Structural;
            ++db.structural->count;
        } else if (requested == Mode::Observe) {
            ++db.observers;
        } else if (requested == Mode::Maintenance) {
            auto [it, inserted] = db.indexes.try_emplace(index_, Owner{thread, 0});
            if (it->second.thread != thread) {
                contended_ = true;
                return;
            }
            if (inserted) written();
            ++it->second.count;
        } else {
            if (!db.indexes.empty() || db.observers != 0) {
                contended_ = true;
                return;
            }
            db.structural = Owner{thread, 1};
            written();
        }
        acquired_ = true;
    }

    std::filesystem::path path_;
    std::filesystem::path index_;
    Mode mode_ = Mode::Structural;
    bool acquired_ = false;
    bool contended_ = false;
};

}  // namespace dbms
