#include "replication/LogicalDecoder.h"
#include "access/IndexFileUtil.h"
#include "common/DbError.h"
#include "common/DirectoryReader.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <filesystem>
#include <optional>
#include <sstream>
#include <string_view>

namespace dbms {

namespace fs = std::filesystem;

// ----------------------------------------------------------------------------
// LogicalDecoder — output plugins
// ----------------------------------------------------------------------------

std::string LogicalDecoder::encodeRow(const std::vector<Cell>& cells) {
    std::string out = "DBMS_TUPLE_V1:[";
    const auto quote = [&](const std::string& value) {
        static const char hex[] = "0123456789abcdef";
        out += '"';
        for (const unsigned char character : value) {
            switch (character) {
                case '"': out += "\\\""; break;
                case '\\': out += "\\\\"; break;
                case '\n': out += "\\n"; break;
                case '\r': out += "\\r"; break;
                case '\t': out += "\\t"; break;
                case '\b': out += "\\b"; break;
                case '\f': out += "\\f"; break;
                default:
                    if (character < 0x20) {
                        out += "\\u00";
                        out += hex[character >> 4]; out += hex[character & 15];
                    } else out += static_cast<char>(character);
            }
        }
        out += '"';
    };
    for (size_t i = 0; i < cells.size(); ++i) {
        if (i) out += ',';
        out += '['; quote(cells[i].first); out += ',';
        if (cells[i].second) quote(*cells[i].second);
        else out += "null";
        out += ']';
    }
    return out + ']';
}

std::vector<std::string> LogicalDecoder::availablePlugins() {
    return {"dbms_pgoutput_preview", "dbms_test_decoding"};
}

bool LogicalDecoder::format(const std::string& plugin, const LogicalChangeBatch& batch,
                            std::string& out) {
    std::ostringstream os;
    if (plugin == "dbms_test_decoding") {
        // Project-readable output; this does not claim contrib/test_decoding
        // wire or text compatibility.
        for (const auto& ch : batch.changes) {
            os << "table " << ch.table << ":";
            switch (ch.op) {
                case LogicalChange::Op::Insert:
                    os << " INSERT: " << ch.newRow;
                    break;
                case LogicalChange::Op::Update:
                    os << " UPDATE: old-key " << ch.oldRow << " new-tuple "
                       << ch.newRow;
                    break;
                case LogicalChange::Op::Delete:
                    os << " DELETE: old-key " << ch.oldRow;
                    break;
                case LogicalChange::Op::Truncate:
                    os << " TRUNCATE";
                    break;
            }
            os << " (xid " << batch.xid << " lsn " << batch.commitLsn << ")\n";
        }
        out = os.str();
        return true;
    }
    if (plugin == "dbms_pgoutput_preview") {
        // Compact binary-ish stream: message framing with a type byte.
        // 'B' begin(xid), 'R' relation(table), 'I'/'U'/'D' change, 'C'
        // commit(lsn). Whole row images are length-prefixed, with their own
        // versioned nullable-cell encoding. Old opaque images pass through.
        auto putU64 = [&](uint64_t v) {
            for (int i = 0; i < 8; ++i) os.put(static_cast<char>((v >> (8 * i)) & 0xFF));
        };
        auto putU32 = [&](uint32_t v) {
            for (int i = 0; i < 4; ++i) os.put(static_cast<char>((v >> (8 * i)) & 0xFF));
        };
        auto putStr = [&](const std::string& s) {
            putU32(static_cast<uint32_t>(s.size()));
            os.write(s.data(), static_cast<std::streamsize>(s.size()));
        };
        os.put('B'); putU64(batch.xid);
        std::string lastTable;
        for (const auto& ch : batch.changes) {
            if (ch.table != lastTable) {
                os.put('R');
                putStr(ch.table);
                lastTable = ch.table;
            }
            switch (ch.op) {
                case LogicalChange::Op::Insert:
                    os.put('I'); putStr(ch.newRow);
                    break;
                case LogicalChange::Op::Update:
                    os.put('U'); putStr(ch.oldRow); putStr(ch.newRow);
                    break;
                case LogicalChange::Op::Delete:
                    os.put('D'); putStr(ch.oldRow);
                    break;
                case LogicalChange::Op::Truncate:
                    os.put('T');
                    break;
            }
        }
        os.put('C'); putU64(batch.commitLsn);
        out = os.str();
        return true;
    }
    return false;
}

// ----------------------------------------------------------------------------
// PublicationCatalog
// ----------------------------------------------------------------------------

PublicationCatalog& PublicationCatalog::instance() {
    static PublicationCatalog catalog;
    return catalog;
}

namespace {
bool validPublicationName(std::string_view name) {
    if (name.empty() || name == "." || name == "..") return false;
    for (const unsigned char ch : name) {
        if (ch == '\0' || ch < 0x20 || ch == 0x7f || ch == '/' ||
            ch == '\\') {
            return false;
        }
    }
    return true;
}

bool validatePublicationName(const std::string& name, std::string& error) {
    if (validPublicationName(name)) return true;
    error = "invalid publication name syntax (SQLSTATE 42601)";
    return false;
}

fs::path publicationPath(const std::string& dbname, const std::string& name) {
    return fs::path(dbname) / (name + ".publication");
}

struct PublicationFile {
    std::string_view owner;
    bool insert;
    bool update;
    bool remove;
    bool truncate;
    bool allTables;
    std::string_view tables;
};

std::string_view takePublicationLine(std::string_view& lines) {
    const size_t end = lines.find('\n');
    const auto line = lines.substr(0, end);
    lines.remove_prefix(end == std::string_view::npos ? lines.size() : end + 1);
    return line;
}

bool parsePublicationView(std::string_view name, std::string_view content,
                          PublicationFile& file, std::string& error) {
    if (!validPublicationName(name)) {
        error = "invalid publication filename";
        return false;
    }
    auto header = takePublicationLine(content);
    constexpr std::string_view whitespace = " \t\r\f\v";
    std::array<std::string_view, 6> fields;
    size_t count = 0;
    const auto skipSpace = [&] {
        const size_t first = header.find_first_not_of(whitespace);
        header.remove_prefix(first == std::string_view::npos ? header.size() : first);
    };
    skipSpace();
    while (!header.empty() && count < fields.size()) {
        const size_t end = header.find_first_of(whitespace);
        fields[count++] = header.substr(0, end);
        header.remove_prefix(fields[count - 1].size());
        skipSpace();
    }
    if (!header.empty() || (count != 5 && count != 6)) {
        error = "invalid publication header";
        return false;
    }
    for (size_t index = 1; index < count; ++index) {
        if (fields[index] != "0" && fields[index] != "1") {
            error = "invalid publication flag";
            return false;
        }
    }
    if (!content.empty() && (content.front() == '\n' || content.find("\n\n") != std::string_view::npos ||
        content.find('\0') != std::string_view::npos || content.find('\r') != std::string_view::npos)) {
        error = "invalid publication table entry";
        return false;
    }
    // A five-field header predates TRUNCATE and continues to exclude it.
    file = {fields[0], fields[1] == "1", fields[2] == "1", fields[3] == "1",
            count == 6 && fields[4] == "1", fields[count - 1] == "1", content};
    return true;
}

Publication materializePublication(std::string_view name, PublicationFile file) {
    Publication publication;
    publication.name = name;
    publication.owner = file.owner;
    publication.publishInsert = file.insert;
    publication.publishUpdate = file.update;
    publication.publishDelete = file.remove;
    publication.publishTruncate = file.truncate;
    publication.publishAllTables = file.allTables;
    while (!file.tables.empty())
        publication.tables.emplace_back(takePublicationLine(file.tables));
    return publication;
}

bool parsePublicationFile(const std::string& name, const std::string& content,
                          Publication& pub, std::string& error) {
    error.clear();
    PublicationFile file{};
    if (!parsePublicationView(name, content, file, error)) return false;
    pub = materializePublication(name, file);
    return true;
}

bool validatePublicationDefinition(const Publication& pub, std::string& error) {
    if (pub.owner.empty() ||
        std::any_of(pub.owner.begin(), pub.owner.end(), [](unsigned char ch) {
            return ch == '\0' || ch == ' ' || ch == '\t' || ch == '\n' ||
                   ch == '\r' || ch == '\f' || ch == '\v';
        })) {
        error = "invalid publication owner";
        return false;
    }
    for (const auto& table : pub.tables) {
        if (table.empty() || table.find('\0') != std::string::npos ||
            table.find('\n') != std::string::npos ||
            table.find('\r') != std::string::npos) {
            error = "invalid publication table entry";
            return false;
        }
    }
    return true;
}

std::string serializePublication(const Publication& pub) {
    std::ostringstream out;
    out << pub.owner << ' ' << (pub.publishInsert ? 1 : 0) << ' '
        << (pub.publishUpdate ? 1 : 0) << ' ' << (pub.publishDelete ? 1 : 0)
        << ' ' << (pub.publishTruncate ? 1 : 0)
        << ' ' << (pub.publishAllTables ? 1 : 0) << '\n';
    for (const auto& t : pub.tables) out << t << '\n';
    return out.str();
}

bool readPublicationEntry(int directory, const char* filename, std::string& content) {
    struct File {
        int fd;
        ~File() { if (fd >= 0) ::close(fd); }
    } file{-1};
    do { file.fd = ::openat(directory, filename, O_RDONLY | O_NONBLOCK | O_CLOEXEC); }
    while (file.fd < 0 && errno == EINTR);
    struct stat status{};
    if (file.fd < 0 || ::fstat(file.fd, &status) != 0 || !S_ISREG(status.st_mode)) return false;
    char buffer[4096];
    for (;;) {
        const auto count = ::read(file.fd, buffer, sizeof(buffer));
        if (count > 0) content.append(buffer, static_cast<size_t>(count));
        else if (count == 0) return true;
        else if (errno != EINTR) return false;
    }
}

// Hold the catalog mutex while visiting. Even after a membership match, read
// every definition so an unreadable publication still fails the whole lookup.
template<class Visit>
bool visitPublications(const std::string& dbname, Visit visit, std::string& error) {
    error.clear();
    std::error_code ec;
    DirectoryReader directory(dbname, ec);
    if (ec == std::errc::not_a_directory) {
        // A non-directory at the database pathname historically lists as empty.
        if (!fs::is_directory(dbname, ec) && !ec) return true;
        error = "cannot inspect publication directory";
        return false;
    }
    constexpr std::string_view suffix = ".publication";
    std::string content;
    while (const auto* entry = directory.next(ec)) {
        const std::string_view filename(entry->d_name);
        if (filename.size() <= suffix.size() || filename.substr(filename.size() - suffix.size()) != suffix) continue;
        const auto name = filename.substr(0, filename.size() - suffix.size());
        content.clear();
        PublicationFile file{};
        if (!readPublicationEntry(directory.fd(), entry->d_name, content) ||
            !parsePublicationView(name, content, file, error)) {
            error = "invalid publication file: " + std::string(filename);
            return false;
        }
        visit(name, file, content);
    }
    if (ec) {
        error = "cannot inspect publication directory";
        return false;
    }
    return true;
}

template <typename Transform>
bool rewritePublicationFiles(const std::string& dbname,
                             Transform&& transform,
                             std::string& error) {
    struct PublicationRewrite {
        fs::path path;
        std::string original;
        std::string updated;
    };
    std::vector<PublicationRewrite> rewrites;
    if (!visitPublications(dbname, [&](std::string_view name, PublicationFile file, std::string& original) {
            auto pub = materializePublication(name, file);
            if (transform(pub))
                rewrites.push_back({publicationPath(dbname, pub.name), std::move(original),
                                    serializePublication(pub)});
        }, error)) return false;

    for (size_t rewriteIndex = 0;
         rewriteIndex < rewrites.size(); ++rewriteIndex) {
        const auto& rewrite = rewrites[rewriteIndex];
        if (index_file::writeAtomically(rewrite.path, rewrite.updated)) continue;
        // A directory fsync can fail after the target was replaced; include
        // the current file in the restoration set.
        for (size_t rollback = 0; rollback <= rewriteIndex; ++rollback) {
            index_file::writeAtomically(
                rewrites[rollback].path, rewrites[rollback].original);
        }
        error = "cannot persist publication membership";
        return false;
    }
    return true;
}
}  // namespace

bool PublicationCatalog::create(const std::string& dbname, const Publication& pub,
                                std::string& error) {
    error.clear();
    if (!validatePublicationName(pub.name, error)) return false;
    if (!validatePublicationDefinition(pub, error)) return false;
    std::lock_guard<std::mutex> lock(mutex_);
    if (exists(dbname, pub.name)) {
        error = "publication \"" + pub.name + "\" already exists";
        return false;
    }
    const auto path = publicationPath(dbname, pub.name);
    std::error_code ec;
    fs::create_directories(path.parent_path(), ec);
    if (ec) {
        error = "cannot create publication directory";
        return false;
    }
    if (!index_file::writeAtomically(path, serializePublication(pub))) {
        // writeAtomically can report a directory-fsync error after rename.
        // The statement still failed, so remove any visible target rather
        // than leave a catalog object that makes a retry look like a duplicate.
        if (fs::exists(path)) (void)index_file::removeDurably(path);
        error = "cannot write publication file";
        return false;
    }
    return true;
}

bool PublicationCatalog::drop(const std::string& dbname, const std::string& name,
                              std::string& error) {
    error.clear();
    if (!validatePublicationName(name, error)) return false;
    std::lock_guard<std::mutex> lock(mutex_);
    const auto path = publicationPath(dbname, name);
    if (!fs::exists(path)) {
        error = "publication \"" + name + "\" does not exist";
        return false;
    }
    std::string original;
    if (!readPublicationEntry(AT_FDCWD, path.c_str(), original)) {
        error = "cannot read publication file";
        return false;
    }
    if (!index_file::removeDurably(path)) {
        bool restored = fs::exists(path);
        if (!restored) restored = index_file::writeAtomically(path, original);
        error = restored ? "cannot durably remove publication file"
                         : "cannot remove publication file; rollback failed";
        return false;
    }
    return true;
}

bool PublicationCatalog::dropMany(const std::string& dbname,
                                  const std::vector<std::string>& names,
                                  bool ifExists,
                                  std::vector<std::string>& missing,
                                  std::string& error) {
    missing.clear();
    error.clear();
    for (const auto& name : names) {
        if (!validatePublicationName(name, error)) return false;
    }
    struct SavedPublication {
        fs::path path;
        std::string bytes;
    };
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<SavedPublication> existing;
    existing.reserve(names.size());
    std::vector<std::string> inspected;
    for (const auto& name : names) {
        if (std::find(inspected.begin(), inspected.end(), name) !=
            inspected.end()) {
            continue;
        }
        inspected.push_back(name);
        const auto path = publicationPath(dbname, name);
        if (!fs::exists(path)) {
            missing.push_back(name);
            continue;
        }
        std::string bytes;
        if (!readPublicationEntry(AT_FDCWD, path.c_str(), bytes)) {
            error = "cannot read publication \"" + name + "\"";
            return false;
        }
        existing.push_back({path, std::move(bytes)});
    }
    if (!ifExists && !missing.empty()) {
        error = "publication \"" + missing.front() + "\" does not exist";
        return false;
    }
    for (size_t index = 0; index < existing.size(); ++index) {
        if (index_file::removeDurably(existing[index].path)) {
            continue;
        }
        bool restored = true;
        for (size_t rollback = 0; rollback <= index; ++rollback) {
            if (fs::exists(existing[rollback].path)) continue;
            restored = index_file::writeAtomically(
                existing[rollback].path, existing[rollback].bytes) && restored;
        }
        error = restored ? "cannot remove publication file"
                         : "cannot remove publication file; rollback failed";
        return false;
    }
    return true;
}

bool PublicationCatalog::update(const std::string& dbname,
                                const Publication& pub,
                                std::string& error) {
    error.clear();
    if (!validatePublicationName(pub.name, error)) return false;
    if (!validatePublicationDefinition(pub, error)) return false;
    std::lock_guard<std::mutex> lock(mutex_);
    const auto path = publicationPath(dbname, pub.name);
    if (!fs::exists(path)) {
        error = "publication \"" + pub.name + "\" does not exist";
        return false;
    }
    std::string existing;
    Publication parsed;
    std::string parseError;
    if (!readPublicationEntry(AT_FDCWD, path.c_str(), existing) ||
        !parsePublicationFile(pub.name, existing, parsed, parseError)) {
        error = "invalid publication file: " + path.filename().string();
        return false;
    }
    if (!index_file::writeAtomically(path, serializePublication(pub))) {
        std::string current;
        bool restored = readPublicationEntry(AT_FDCWD, path.c_str(), current) && current == existing;
        if (!restored) restored = index_file::writeAtomically(path, existing);
        error = restored ? "cannot persist publication"
                         : "cannot persist publication; rollback failed";
        return false;
    }
    return true;
}

bool PublicationCatalog::rename(const std::string& dbname,
                                const std::string& oldName,
                                const std::string& newName,
                                std::string& error) {
    error.clear();
    if (!validatePublicationName(oldName, error) ||
        !validatePublicationName(newName, error)) return false;
    std::lock_guard<std::mutex> lock(mutex_);
    const auto oldPath = publicationPath(dbname, oldName);
    const auto newPath = publicationPath(dbname, newName);
    if (!fs::exists(oldPath)) {
        error = "publication \"" + oldName + "\" does not exist";
        return false;
    }
    if (fs::exists(newPath)) {
        error = "publication \"" + newName + "\" already exists";
        return false;
    }
    std::string existing;
    Publication parsed;
    std::string parseError;
    if (!readPublicationEntry(AT_FDCWD, oldPath.c_str(), existing) ||
        !parsePublicationFile(oldName, existing, parsed, parseError)) {
        error = "invalid publication file: " + oldPath.filename().string();
        return false;
    }
    std::error_code filesystemError;
    fs::rename(oldPath, newPath, filesystemError);
    if (filesystemError) {
        error = "cannot rename publication";
        return false;
    }
    const auto parent = oldPath.parent_path().empty()
        ? fs::path(".") : oldPath.parent_path();
    if (!index_file::syncDirectory(parent)) {
        std::error_code rollbackError;
        fs::rename(newPath, oldPath, rollbackError);
        const bool restored = !rollbackError &&
            index_file::syncDirectory(parent);
        error = restored ? "cannot durably rename publication"
                         : "cannot rename publication; rollback failed";
        return false;
    }
    return true;
}

bool PublicationCatalog::exists(const std::string& dbname, const std::string& name) const {
    if (!validPublicationName(name)) return false;
    return fs::exists(publicationPath(dbname, name));
}

std::vector<Publication> PublicationCatalog::list(const std::string& dbname) const {
    std::vector<Publication> publications;
    std::string error;
    if (!list(dbname, publications, error)) publications.clear();
    return publications;
}

namespace {
bool publicationMember(const std::string& dbname, const std::string& table,
                       std::optional<LogicalChange::Op> operation) {
    bool found = false;
    std::string error;
    const auto match = [&](std::string_view, PublicationFile file, const std::string&) {
        if (found) return;
        if (operation) {
            bool enabled = false;
            switch (*operation) {
                case LogicalChange::Op::Insert: enabled = file.insert; break;
                case LogicalChange::Op::Update: enabled = file.update; break;
                case LogicalChange::Op::Delete: enabled = file.remove; break;
                case LogicalChange::Op::Truncate: enabled = file.truncate; break;
            }
            if (!enabled) return;
        }
        found = file.allTables;
        while (!found && !file.tables.empty())
            found = takePublicationLine(file.tables) == table;
    };
    if (!visitPublications(dbname, match, error))
        throw DbError("58030", "cannot read publication metadata: " + error);
    return found;
}
} // namespace

bool PublicationCatalog::list(const std::string& dbname,
                              std::vector<Publication>& publications,
                              std::string& error) const {
    std::lock_guard<std::mutex> lock(mutex_);
    publications.clear();
    std::vector<Publication> pubs;
    if (!visitPublications(dbname, [&](std::string_view name, PublicationFile file, const std::string&) {
            pubs.push_back(materializePublication(name, file));
        }, error))
        return false;
    std::sort(pubs.begin(), pubs.end(),
              [](const Publication& a, const Publication& b) { return a.name < b.name; });
    publications = std::move(pubs);
    return true;
}

bool PublicationCatalog::renameTable(const std::string& dbname,
                                     const std::string& oldName,
                                     const std::string& newName,
                                     std::string& error) {
    error.clear();
    std::lock_guard<std::mutex> lock(mutex_);
    return rewritePublicationFiles(
        dbname,
        [&](Publication& publication) {
            bool changed = false;
            for (auto& table : publication.tables) {
                if (table != oldName) continue;
                table = newName;
                changed = true;
            }
            if (!changed) return false;
            std::vector<std::string> uniqueTables;
            for (const auto& table : publication.tables) {
                if (std::find(uniqueTables.begin(), uniqueTables.end(), table) ==
                    uniqueTables.end()) {
                    uniqueTables.push_back(table);
                }
            }
            publication.tables = std::move(uniqueTables);
            return true;
        },
        error);
}

bool PublicationCatalog::removeTable(const std::string& dbname,
                                     const std::string& tableName,
                                     std::string& error) {
    error.clear();
    std::lock_guard<std::mutex> lock(mutex_);
    return rewritePublicationFiles(
        dbname,
        [&](Publication& publication) {
            const auto newEnd = std::remove(
                publication.tables.begin(), publication.tables.end(), tableName);
            if (newEnd == publication.tables.end()) return false;
            publication.tables.erase(newEnd, publication.tables.end());
            return true;
        },
        error);
}

bool PublicationCatalog::publishes(const std::string& dbname,
                                   const std::string& table) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return publicationMember(dbname, table, std::nullopt);
}

bool PublicationCatalog::publishes(const std::string& dbname,
                                   const std::string& table,
                                   LogicalChange::Op operation) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return publicationMember(dbname, table, operation);
}

// ----------------------------------------------------------------------------
// LogicalChangeStore
// ----------------------------------------------------------------------------

LogicalChangeStore& LogicalChangeStore::instance() {
    static LogicalChangeStore store;
    return store;
}

bool LogicalChangeStore::append(const std::string& slotName,
                                const LogicalChangeBatch& batch) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto& stream = streams_[slotName];
    if (stream.size() >= kMaxRetained) return false;
    Entry e;
    e.startLsn = batch.commitLsn;
    e.endLsn = batch.commitLsn;
    e.batch = batch;
    stream.push_back(std::move(e));
    return true;
}

LogicalChangeStore::PeekResult LogicalChangeStore::peek(const std::string& slotName,
                                                        uint64_t fromLsn,
                                                        size_t maxChanges) const {
    std::lock_guard<std::mutex> lock(mutex_);
    PeekResult result;
    auto it = streams_.find(slotName);
    if (it == streams_.end() || it->second.empty()) {
        result.nextLsn = fromLsn;
        return result;
    }
    size_t seen = 0;
    for (const auto& e : it->second) {
        if (e.startLsn <= fromLsn) continue;  // already consumed
        if (seen >= maxChanges) {
            result.hitEnd = false;
            break;
        }
        result.batches.push_back(e.batch);
        result.nextLsn = e.endLsn;
        seen += e.batch.changes.size();
    }
    if (result.batches.empty()) result.nextLsn = fromLsn;
    return result;
}

void LogicalChangeStore::acknowledge(const std::string& slotName, uint64_t confirmedLsn) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = streams_.find(slotName);
    if (it == streams_.end()) return;
    auto& stream = it->second;
    while (!stream.empty() && stream.front().startLsn <= confirmedLsn) {
        stream.pop_front();
    }
    if (stream.empty()) streams_.erase(it);
}

void LogicalChangeStore::discard(const std::string& slotName) {
    std::lock_guard<std::mutex> lock(mutex_);
    streams_.erase(slotName);
}

size_t LogicalChangeStore::depth(const std::string& slotName) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = streams_.find(slotName);
    return it == streams_.end() ? 0 : it->second.size();
}

}  // namespace dbms
