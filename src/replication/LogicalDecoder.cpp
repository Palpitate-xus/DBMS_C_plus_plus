#include "replication/LogicalDecoder.h"
#include "access/IndexFileUtil.h"
#include "common/DbError.h"
#include "commands/TableManage.h"
#include "catalog/CatalogService.h"
#include "access/IndexChecksum.h"
#include <charconv>
#include <set>
#include <sys/file.h>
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
#include <unordered_map>

extern dbms::StorageEngine g_engine;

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
    static PublicationCatalog catalog(g_engine);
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
    std::string_view ids;
};

std::string_view takePublicationLine(std::string_view& lines) {
    const size_t end = lines.find('\n');
    const auto line = lines.substr(0, end);
    lines.remove_prefix(end == std::string_view::npos ? lines.size() : end + 1);
    return line;
}

bool readPublicationOid(std::string_view& ids, uint32_t& oid) {
    const auto separator = ids.find(',');
    const auto field = ids.substr(0, separator);
    if (field.empty() || (field.size() > 1 && field.front() == '0')) return false;
    const auto end = field.data() + field.size();
    const auto parsed = std::from_chars(field.data(), end, oid);
    if (parsed.ec != std::errc{} || parsed.ptr != end) return false;
    ids.remove_prefix(separator == std::string_view::npos ? ids.size() : separator + 1);
    return true;
}

bool parsePublicationView(std::string_view name, std::string_view content,
                          PublicationFile& file, std::string& error) {
    if (!validPublicationName(name)) {
        error = "invalid publication filename";
        return false;
    }
    auto header = takePublicationLine(content);
    constexpr std::string_view idMarker = "\tOIDS1=";
    std::string_view ids;
    const auto marker = header.find(idMarker);
    if (marker != std::string_view::npos) {
        ids = header.substr(marker + idMarker.size());
        header = header.substr(0, marker);
        if (ids.empty() || ids.back() == ',') {
            error = "invalid publication member identities";
            return false;
        }
        auto remaining = ids;
        auto names = content;
        std::set<uint32_t> seenIds;
        std::set<std::string_view> seenNames;
        while (!names.empty()) {
            uint32_t id = 0;
            if (!readPublicationOid(remaining, id)) {
                error = "invalid publication member identity";
                return false;
            }
            if ((id && !seenIds.insert(id).second) || !seenNames.insert(takePublicationLine(names)).second) {
                error = "duplicate publication member";
                return false;
            }
        }
        if (!remaining.empty()) {
            error = "more publication identities than tables";
            return false;
        }
    }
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
            count == 6 && fields[4] == "1", fields[count - 1] == "1", content, ids};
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
    while (!file.tables.empty()) {
        auto& table = publication.tables.emplace_back(takePublicationLine(file.tables));
        uint32_t id = 0;
        if (!file.ids.empty() && readPublicationOid(file.ids, id) && id)
            publication.tableOids.emplace(table, id);
    }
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
        << ' ' << (pub.publishAllTables ? 1 : 0);
    if (!pub.tableOids.empty() && !pub.tables.empty()) {
        out << "\tOIDS1=";
        for (size_t i = 0; i < pub.tables.size(); ++i) {
            if (i) out << ',';
            const auto found = pub.tableOids.find(pub.tables[i]);
            out << (found == pub.tableOids.end() ? 0 : found->second);
        }
    }
    out << '\n';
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

using PublicationImages = std::map<std::string, std::optional<std::string>>;
struct PublicationJournalId {
    uint64_t order;
    uint64_t xid;
};
std::string journalName(PublicationJournalId id) {
    return ".publication-txn-" + std::to_string(id.order) + "-" + std::to_string(id.xid) + ".pubtxn";
}
bool parseJournalId(std::string_view filename, PublicationJournalId& id) {
    constexpr std::string_view prefix = ".publication-txn-";
    if (filename.substr(0, prefix.size()) != prefix) return false;
    constexpr std::string_view suffix = ".pubtxn";
    if (filename.size() <= prefix.size()+suffix.size() || filename.substr(filename.size()-suffix.size()) != suffix) return false;
    filename.remove_prefix(prefix.size());
    filename.remove_suffix(suffix.size());
    const auto separator = filename.find('-');
    if (separator == std::string_view::npos) return false;
    const auto number = [](std::string_view input, uint64_t& target) {
        if (input.empty() || input.front() == '0') return false;
        const auto end = input.data() + input.size();
        const auto result = std::from_chars(input.data(), end, target);
        return result.ec == std::errc{} && result.ptr == end;
    };
    return number(filename.substr(0, separator), id.order) && number(filename.substr(separator + 1), id.xid);
}
// A missing image means that the publication was dropped. A valid legacy
// definition always has at least a header, even for a publication with no tables.
std::string encodePublicationJournal(PublicationJournalId id, const PublicationImages& images) {
    std::string bytes = "PUBTXN1\n";
    const auto append = [&](uint64_t value) {
        for (unsigned i = 0; i != 8; ++i) {
            bytes.push_back(static_cast<char>(value & 255));
            value >>= 8;
        }
    };
    append(id.order);
    append(id.xid);
    append(images.size());
    for (const auto& [name, image] : images) {
        append(name.size());
        append(image ? image->size() : 0);
        bytes.append(name);
        if (image) bytes.append(*image);
    }
    append(index_checksum::crc32c(bytes.data(), bytes.size()));
    return bytes;
}
bool decodePublicationJournal(PublicationJournalId id, std::string_view bytes,
                              PublicationImages& images) {
    constexpr std::string_view magic = "PUBTXN1\n";
    if (bytes.size() < magic.size() + 32 || bytes.substr(0, magic.size()) != magic) return false;
    const auto expected = index_checksum::crc32c(bytes.data(), bytes.size() - 8);
    const auto consume = [](std::string_view& input) {
        uint64_t value = 0;
        for (unsigned i = 0; i != 8; ++i)
            value |= static_cast<uint64_t>(static_cast<unsigned char>(input[i])) << (8 * i);
        input.remove_prefix(8);
        return value;
    };
    auto trailer = bytes.substr(bytes.size() - 8);
    if (consume(trailer) != expected) return false;
    bytes.remove_prefix(magic.size());
    bytes.remove_suffix(8);
    if (consume(bytes) != id.order || consume(bytes) != id.xid) return false;
    const auto count = consume(bytes);
    if (!count || count > bytes.size() / 17) return false;
    PublicationImages decoded;
    for (uint64_t i = 0; i < count; ++i) {
        if (bytes.size() < 16) return false;
        const auto nameLength = consume(bytes);
        const auto imageLength = consume(bytes);
        if (nameLength > bytes.size()) return false;
        const auto name = bytes.substr(0, nameLength);
        bytes.remove_prefix(nameLength);
        if (!validPublicationName(name) || imageLength > bytes.size()) return false;
        const auto image = bytes.substr(0, imageLength);
        bytes.remove_prefix(imageLength);
        std::optional<std::string> definition;
        if (!image.empty()) {
            PublicationFile parsed{};
            std::string error;
            if (!parsePublicationView(name, image, parsed, error)) return false;
            definition.emplace(image);
        }
        if (!decoded.emplace(name, std::move(definition)).second) return false;
    }
    if (!bytes.empty()) return false;
    images = std::move(decoded);
    return true;
}
// Guarded by PublicationCatalog's mutex. Only CREATE or staging new edits
// can add publication state to an empty directory. Compaction, rename and
// the other edits already require a base or journal file. Physical restore
// is covered separately by the caller's continuous database fence.
uint64_t publicationDirectoryGeneration = 0;

bool pendingPublicationFiles(DirectoryReader& directory, std::vector<PublicationJournalId>& files,
                             std::vector<std::string>* baseNames = nullptr) {
    std::error_code ec;
    std::set<uint64_t> owners;
    while (const auto* entry = directory.next(ec)) {
        std::string_view name(entry->d_name);
        constexpr std::string_view suffix = ".publication";
        if (baseNames && name.size() > suffix.size() && name.substr(name.size()-suffix.size()) == suffix)
            baseNames->emplace_back(name.substr(0, name.size()-suffix.size()));
        if (name.size() <= 7 || name.substr(name.size() - 7) != ".pubtxn") continue;
        PublicationJournalId id{};
        if (!parseJournalId(name, id) || !owners.insert(id.xid).second) return false;
        files.push_back(id);
    }
    if (ec) return false;
    std::sort(files.begin(), files.end(), [](auto a, auto b) { return a.order < b.order; });
    for (size_t i = 1; i < files.size(); ++i)
        if (files[i].order == files[i - 1].order) return false;
    return true;
}
bool lockPublicationDirectory(DirectoryReader& directory, int mode) {
    int status;
    do { status = ::flock(directory.fd(), mode); } while (status < 0 && errno == EINTR);
    return status == 0;
}
bool stagePublicationImages(const std::string& db, uint64_t xid, const PublicationImages& images) {
    if (!xid) return false;
    std::error_code ec;
    DirectoryReader directory(db, ec);
    if (ec || !lockPublicationDirectory(directory, LOCK_EX)) return false;
    std::vector<PublicationJournalId> files;
    if (!pendingPublicationFiles(directory, files)) return false;
    for (const auto id : files) if (id.xid == xid) {
        std::string previous;
        const auto name = journalName(id);
        if (!readPublicationEntry(directory.fd(), name.c_str(), previous)) return false;
        PublicationImages existing;
        if (!decodePublicationJournal(id, previous, existing)) return false;
        if (images.empty()) return index_file::removeDurably(fs::path(db)/name);
        if (existing == images) return index_file::syncDirectory(db);
        const auto bytes = encodePublicationJournal(id, images);
        PublicationImages validated;
        return decodePublicationJournal(id, bytes, validated) && validated == images &&
               index_file::writeAtomically(fs::path(db)/name,bytes);
    }
    if (images.empty()) return index_file::syncDirectory(db);
    const uint64_t order = files.empty() ? 1 : files.back().order + 1;
    if (!order) return false;
    PublicationJournalId id{order,xid};
    std::string bytes = encodePublicationJournal(id, images);
    PublicationImages validated;
    if (!decodePublicationJournal(id, bytes, validated) || validated != images) return false;
    return index_file::writeAtomically(fs::path(db)/journalName(id), bytes);
}
// The caller holds the database directory lock and keeps it through its read
// of the base files. A failure leaves the caller's overlay untouched.
template<class Decision>
bool collectPublicationImages(DirectoryReader& directory, Decision decide,
                             PublicationImages& images, std::vector<std::string>* baseNames = nullptr,
                             bool* noJournalFiles = nullptr) {
    std::vector<PublicationJournalId> files;
    if (!pendingPublicationFiles(directory, files, baseNames)) return false;
    if (noJournalFiles) *noJournalFiles = files.empty();
    PublicationImages result;
    for (const auto id : files) {
        std::string bytes;
        PublicationImages candidate;
        if (!readPublicationEntry(directory.fd(), journalName(id).c_str(), bytes) ||
            !decodePublicationJournal(id, bytes, candidate)) return false;
        const auto decision = decide(id.xid);
        if (decision == PublicationDecision::Error) return false;
        if (decision == PublicationDecision::Commit)
            for (auto& [name, image] : candidate) result[name] = std::move(image);
    }
    images = std::move(result);
    return true;
}
template<class Decision>
bool compactPublicationImagesLocked(const std::string& db, DirectoryReader& directory, Decision decide) {
    std::vector<PublicationJournalId> files;
    if (!pendingPublicationFiles(directory, files)) return false;
    // A long-lived prepared edit should only delay materialization of the
    // names it touched. Keep dependent groups whole so later readers can
    // still resolve every name from a complete journal after a crash.
    std::set<std::string> stillPending;
    for (const auto id : files) {
        std::string bytes;
        PublicationImages candidate;
        const auto name = journalName(id);
        if (!readPublicationEntry(directory.fd(), name.c_str(), bytes) ||
            !decodePublicationJournal(id, bytes, candidate)) return false;
        const auto decision = decide(id.xid);
        if (decision == PublicationDecision::Error) return false;
        if (decision == PublicationDecision::Pending ||
            (decision == PublicationDecision::Commit && std::any_of(candidate.begin(), candidate.end(),
                [&](const auto& edit) { return stillPending.count(edit.first); }))) {
            for (const auto& [name, image] : candidate) stillPending.insert(name);
            continue;
        }
        if (decision == PublicationDecision::Commit) {
            for (const auto& [publication, image] : candidate) {
                const auto path = publicationPath(db,publication);
                if (image) {
                    if (!index_file::writeAtomically(path,*image)) return false;
                } else {
                    struct stat file{};
                    if (::lstat(path.c_str(), &file) == 0) {
                        if (!index_file::removeDurably(path)) return false;
                    } else if (errno != ENOENT) return false;
                }
            }
        }
        if (!index_file::removeDurably(fs::path(db)/name)) return false;
    }
    return true;
}

// Lock the directory inode shared by every process opening this database.
template<class Decision>
bool compactPublicationImages(const std::string& db, Decision decide) {
    std::error_code ec;
    DirectoryReader directory(db,ec);
    return !ec && lockPublicationDirectory(directory, LOCK_EX) && compactPublicationImagesLocked(db,directory,decide);
}

// Hold the catalog mutex while visiting. Even after a membership match, read
// every definition so an unreadable publication still fails the whole lookup.
template<class Visit>
bool visitPublications(StorageEngine& engine, const std::string& dbname, Visit visit, std::string& error,
                       bool* whollyEmpty = nullptr) {
    error.clear();
    if (whollyEmpty) *whollyEmpty = false;
    std::error_code ec;
    DirectoryReader directory(dbname, ec);
    if (ec == std::errc::not_a_directory) {
        // A non-directory at the database pathname historically lists as empty.
        if (!fs::is_directory(dbname, ec) && !ec) return true;
        error = "cannot inspect publication directory";
        return false;
    }
    if (ec) { error = "cannot inspect publication directory"; return false; }
    if (!lockPublicationDirectory(directory, LOCK_SH)) {
        error = "cannot lock publication catalog";
        return false;
    }
    PublicationImages staged;
    std::vector<std::string> baseNames;
    bool noJournalFiles = false;
    if (!collectPublicationImages(directory, [&](uint64_t xid) { return engine.publicationDecision(dbname,xid); },
                                  staged, &baseNames, whollyEmpty ? &noJournalFiles : nullptr)) {
        error = "cannot read publication transaction journal";
        return false;
    }
    const auto* edits = engine.activePublicationEdits(dbname);
    if (whollyEmpty) *whollyEmpty = baseNames.empty() && noJournalFiles && (!edits || edits->empty());
    if (edits)
        for (const auto& [name,image] : *edits) staged[name] = image;
    std::string content;
    for (const auto& name : baseNames) {
        content.clear();
        PublicationFile file{};
        const auto filename = name + ".publication";
        // Validate every persisted definition even if a later editor replaces it.
        if (!readPublicationEntry(directory.fd(), filename.c_str(), content) ||
            !parsePublicationView(name, content, file, error)) {
            error = "invalid publication file: " + filename;
            return false;
        }
        if (!staged.count(name)) visit(name,file,content);
    }
    for (auto& [name,image] : staged) {
        if (!image) continue;
        PublicationFile file{};
        if (!parsePublicationView(name,*image,file,error)) return false;
        visit(name,file,*image);
    }
    return true;
}

bool publicationSnapshot(StorageEngine& engine, const std::string& db, PublicationImages& result, std::string& error) {
    return visitPublications(engine, db,[&](std::string_view name, PublicationFile, std::string& image) {
        result.emplace(name, std::move(image));
    },error);
}
// Resolve a catalog identity before using its stored spelling. A dropped
// table disappears from the publication even when a new table takes its name.
// Prefer the exact public name. Only a table that has no plain schema file
// can use its old public__ spelling. Other schema separators can also occur
// inside quoted identifiers, so test each candidate against the catalog.
std::optional<uint32_t> storedMemberOid(StorageEngine& engine, const std::string& db, const CatalogManager& catalog,
                                        const std::string& physical) {
    const auto space = catalog.getNamespaceByName("public");
    if (!space) throw DbError("XX001", "public namespace is missing");
    const auto eligible = [](const auto& rel) {
        return rel && (rel->relkind == 'r' || rel->relkind == 'p') && rel->relpersistence == 'p';
    };
    const auto direct = catalog.getClassByName(physical, space->oid);
    if (eligible(direct)) return direct->oid;
    std::optional<uint32_t> result;
    for (auto pos = physical.find("__"); pos != std::string::npos; pos = physical.find("__", pos + 1)) {
        const auto schema = catalog.getNamespaceByName(physical.substr(0, pos));
        if (!schema) continue;
        const auto name = physical.substr(pos + 2);
        const auto rel = catalog.getClassByName(name, schema->oid);
        if (!eligible(rel)) continue;
        if (schema->oid == space->oid && (direct || engine.readPersistedSchemaForCatalog(db, name)))
            continue;
        if (result) throw DbError("XX001", "ambiguous stored publication member: " + physical);
        result = rel->oid;
    }
    return result;
}

std::optional<std::string> currentMemberName(StorageEngine& engine, const std::string& db, const CatalogManager& catalog, uint32_t id) {
    const auto relation = catalog.getClass(id);
    if (!relation) return std::nullopt;
    if (relation->relkind != 'r' && relation->relkind != 'p')
        throw DbError("XX001", "publication member identity refers to a non-table");
    const auto space = catalog.getNamespace(relation->relnamespace);
    if (!space) throw DbError("XX001", "publication member namespace is missing");
    if (space->nspname != "public") return space->nspname + "__" + relation->relname;
    const auto& name = relation->relname;
    if (engine.readPersistedSchemaForCatalog(db, name)) return name;
    const auto legacy = "public__" + name;
    if (!catalog.getClassByName(legacy, space->oid) && engine.readPersistedSchemaForCatalog(db, legacy))
        return legacy;
    throw DbError("58030", "publication member table definition is missing");
}

using MemberNames = std::unordered_map<uint32_t, std::optional<std::string>>;

void renderPublication(StorageEngine& engine, const std::string& db, const CatalogManager& catalog,
                       MemberNames& names, Publication& pub) {
    std::vector<std::string> members;
    std::map<std::string, uint32_t> identities;
    for (const auto& member : pub.tables) {
        const auto id = pub.tableOids.find(member);
        if (id == pub.tableOids.end()) {
            members.push_back(member);
            continue;
        }
        const auto [entry, inserted] = names.try_emplace(id->second);
        if (inserted)
            entry->second = currentMemberName(engine, db, catalog, id->second);
        if (entry->second) {
            identities.emplace(*entry->second, id->second);
            members.push_back(*entry->second);
        }
    }
    pub.tables = std::move(members);
    pub.tableOids = std::move(identities);
}

template <typename Transform>
bool rewritePublicationFiles(StorageEngine& engine, const std::string& dbname,
                             Transform&& transform,
                             std::string& error) {
    struct PublicationRewrite {
        fs::path path;
        std::string original;
        std::string updated;
    };
    std::vector<PublicationRewrite> rewrites;
    if (!visitPublications(engine, dbname, [&](std::string_view name, PublicationFile file, std::string& original) {
            auto pub = materializePublication(name, file);
            if (transform(pub))
                rewrites.push_back({publicationPath(dbname, pub.name), std::move(original),
                                    serializePublication(pub)});
        }, error)) return false;

    if (auto* edits = engine.activePublicationEdits(dbname)) {
        for (auto& rewrite : rewrites) edits->emplace_back(rewrite.path.stem().string(), std::move(rewrite.updated));
        return true;
    }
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

void PublicationCatalog::bindLegacyMembers(const std::string& db,
                                           const std::vector<std::string>& rules,
                                           const std::string& affectedTable) const {
    struct Upgrade {
        Publication pub;
        std::string original;
    };
    std::vector<Upgrade> upgrades;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        std::error_code ec;
        DirectoryReader directory(db, ec);
        if (ec || !lockPublicationDirectory(directory, LOCK_SH))
            throw DbError("58030", "cannot inspect legacy publication memberships");
        auto names = rules;
        if (names.empty()) {
            std::vector<PublicationJournalId> journals;
            if (!pendingPublicationFiles(directory, journals, &names))
                throw DbError("58030", "cannot enumerate publications");
        }
        for (const auto& name : names) {
            if (!validPublicationName(name)) throw DbError("42601", "invalid publication name");
            const auto file = name + ".publication";
            struct stat entry{};
            if (::fstatat(directory.fd(), file.c_str(), &entry, AT_SYMLINK_NOFOLLOW) < 0) {
                if (errno == ENOENT) continue;
                throw DbError("58030", "cannot inspect publication " + name);
            }
            std::string bytes, error;
            Publication pub;
            if (!readPublicationEntry(directory.fd(), file.c_str(), bytes) ||
                !parsePublicationFile(name, bytes, pub, error))
                throw DbError("58030", "cannot read publication " + name);
            if (pub.tableOids.size() == pub.tables.size()) continue;
            if (!affectedTable.empty() &&
                (pub.tableOids.count(affectedTable) ||
                 std::find(pub.tables.begin(), pub.tables.end(), affectedTable) == pub.tables.end()))
                continue;
            upgrades.push_back({std::move(pub), std::move(bytes)});
        }
    }
    if (upgrades.empty()) return;
    // Looking up a catalog generation can acquire database ownership. Do it
    // outside the directory lock and compare the bytes again before replacing.
    const auto catalog = engine_.catalogService().acquire(db);
    for (auto& upgrade : upgrades) {
        auto& pub = upgrade.pub;
        for (const auto& name : pub.tables) {
            if (pub.tableOids.count(name)) continue;
            if (auto id = storedMemberOid(engine_, db, *catalog, name))
                pub.tableOids.emplace(name, *id);
        }
        if (pub.tableOids.empty()) continue;
        const auto next = serializePublication(pub);
        if (next == upgrade.original) continue;
        std::lock_guard<std::mutex> lock(mutex_);
        std::error_code ec;
        DirectoryReader directory(db, ec);
        const auto file = pub.name + ".publication";
        std::string current;
        if (ec || !lockPublicationDirectory(directory, LOCK_EX) ||
            !readPublicationEntry(directory.fd(), file.c_str(), current))
            throw DbError("58030", "cannot read publication " + pub.name);
        if (next == current) continue;
        if (current != upgrade.original)
            throw DbError("40001", "publication changed while binding existing tables");
        if (!index_file::writeAtomically(publicationPath(db, pub.name), next))
            throw DbError("58030", "cannot store table identities for publication " + pub.name);
    }
}

bool PublicationCatalog::stage(const std::string& database, uint64_t xid, const PublicationEdits& edits) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!edits.empty()) ++publicationDirectoryGeneration;
    PublicationImages final;
    for (const auto& [name,image] : edits) final[name] = image;
    return stagePublicationImages(database,xid,final);
}
std::optional<uint32_t> PublicationCatalog::journalFingerprint(const std::string& db, uint64_t xid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::error_code ec;
    DirectoryReader directory(db,ec);
    if (ec || !lockPublicationDirectory(directory,LOCK_SH)) return std::nullopt;
    std::vector<PublicationJournalId> files;
    if (!pendingPublicationFiles(directory,files)) return std::nullopt;
    for (auto id : files) if (id.xid == xid) {
        std::string bytes;
        PublicationImages validated;
        if (!readPublicationEntry(directory.fd(), journalName(id).c_str(), bytes) ||
            !decodePublicationJournal(id,bytes,validated)) return std::nullopt;
        return index_checksum::crc32c(bytes.data(),bytes.size()-8);
    }
    return std::nullopt;
}
bool PublicationCatalog::compact(const std::string& database) {
    std::lock_guard<std::mutex> lock(mutex_);
    return compactPublicationImages(database,[&](uint64_t xid){return engine_.publicationDecision(database,xid);});
}

bool PublicationCatalog::create(const std::string& dbname, const Publication& pub,
                                std::string& error) {
    error.clear();
    if (!validatePublicationName(pub.name, error)) return false;
    if (!validatePublicationDefinition(pub, error)) return false;
    std::lock_guard<std::mutex> lock(mutex_);
    ++publicationDirectoryGeneration;
    if (auto* edits = engine_.activePublicationEdits(dbname)) {
        PublicationImages snapshot;
        if (!publicationSnapshot(engine_, dbname,snapshot,error)) return false;
        if (snapshot.count(pub.name)) { error = "publication already exists: " + pub.name; return false; }
        edits->emplace_back(pub.name,serializePublication(pub));
        return true;
    }
    std::error_code parentError;
    fs::create_directories(dbname,parentError);
    if (parentError) { error = "cannot create publication directory"; return false; }

    std::error_code lockError;
    DirectoryReader locked(dbname,lockError);
    if (lockError || !lockPublicationDirectory(locked,LOCK_EX) ||
        !compactPublicationImagesLocked(dbname,locked,[&](uint64_t xid){return engine_.publicationDecision(dbname,xid);})) {
        error = "cannot acquire a current publication catalog";
        return false;
    }

    if (fs::exists(publicationPath(dbname, pub.name))) {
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
    if (auto* edits = engine_.activePublicationEdits(dbname)) {
        PublicationImages snapshot;
        if (!publicationSnapshot(engine_, dbname,snapshot,error)) return false;
        if (!snapshot.count(name)) { error = "publication does not exist: " + name; return false; }
        edits->emplace_back(name,std::nullopt);
        return true;
    }

    std::error_code lockError;
    DirectoryReader locked(dbname,lockError);
    if (lockError || !lockPublicationDirectory(locked,LOCK_EX) ||
        !compactPublicationImagesLocked(dbname,locked,[&](uint64_t xid){return engine_.publicationDecision(dbname,xid);})) {
        error = "cannot acquire a current publication catalog";
        return false;
    }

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
    if (auto* edits = engine_.activePublicationEdits(dbname)) {
        PublicationImages snapshot;
        if (!publicationSnapshot(engine_, dbname,snapshot,error)) return false;
        std::set<std::string> unique;
        for (const auto& name : names) if (unique.insert(name).second && !snapshot.count(name)) missing.push_back(name);
        if (!missing.empty() && !ifExists) { error = "publication does not exist: " + missing.front(); return false; }
        for (const auto& name : unique) if (snapshot.count(name)) edits->emplace_back(name,std::nullopt);
        return true;
    }

    std::error_code lockError;
    DirectoryReader locked(dbname,lockError);
    if (lockError || !lockPublicationDirectory(locked,LOCK_EX) ||
        !compactPublicationImagesLocked(dbname,locked,[&](uint64_t xid){return engine_.publicationDecision(dbname,xid);})) {
        error = "cannot acquire a current publication catalog";
        return false;
    }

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
    if (auto* edits = engine_.activePublicationEdits(dbname)) {
        PublicationImages snapshot;
        if (!publicationSnapshot(engine_, dbname,snapshot,error)) return false;
        if (!snapshot.count(pub.name)) { error = "publication does not exist: " + pub.name; return false; }
        edits->emplace_back(pub.name,serializePublication(pub));
        return true;
    }

    std::error_code lockError;
    DirectoryReader locked(dbname,lockError);
    if (lockError || !lockPublicationDirectory(locked,LOCK_EX) ||
        !compactPublicationImagesLocked(dbname,locked,[&](uint64_t xid){return engine_.publicationDecision(dbname,xid);})) {
        error = "cannot acquire a current publication catalog";
        return false;
    }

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
    if (auto* edits = engine_.activePublicationEdits(dbname)) {
        PublicationImages snapshot;
        if (!publicationSnapshot(engine_, dbname,snapshot,error)) return false;
        if (!snapshot.count(oldName)) { error = "publication does not exist: " + oldName; return false; }
        if (snapshot.count(newName)) { error = "publication already exists: " + newName; return false; }
        edits->emplace_back(newName,std::move(snapshot.at(oldName)));
        edits->emplace_back(oldName,std::nullopt);
        return true;
    }

    std::error_code lockError;
    DirectoryReader locked(dbname,lockError);
    if (lockError || !lockPublicationDirectory(locked,LOCK_EX) ||
        !compactPublicationImagesLocked(dbname,locked,[&](uint64_t xid){return engine_.publicationDecision(dbname,xid);})) {
        error = "cannot acquire a current publication catalog";
        return false;
    }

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
    std::lock_guard<std::mutex> lock(mutex_);
    bool found = false;
    std::string error;
    if (!visitPublications(engine_, dbname, [&](std::string_view rule, PublicationFile, const std::string&) {
            if (rule == name) found = true;
        }, error)) throw DbError("58030", error);
    return found;
}

std::vector<Publication> PublicationCatalog::list(const std::string& dbname) const {
    std::vector<Publication> publications;
    std::string error;
    if (!list(dbname, publications, error)) publications.clear();
    return publications;
}

namespace {
bool publicationMember(StorageEngine& engine_, const std::string& dbname, const std::string& table,
                       std::optional<LogicalChange::Op> operation, std::mutex& mutex,
                       std::optional<uint64_t>* emptyGeneration = nullptr) {
    bool found = false;
    std::vector<uint32_t> memberIds;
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
        while (!found && !file.tables.empty()) {
            const auto spelling = takePublicationLine(file.tables);
            uint32_t id = 0;
            if (!file.ids.empty() && readPublicationOid(file.ids, id) && id) {
                memberIds.push_back(id);
            } else {
                found = spelling == table;
            }
        }
    };
    {
        std::lock_guard<std::mutex> lock(mutex);
        if (emptyGeneration) {
            const auto* ownEdits = engine_.activePublicationEdits(dbname);
            if (*emptyGeneration == publicationDirectoryGeneration && (!ownEdits || ownEdits->empty()))
                return false;
            emptyGeneration->reset();
        }
        bool whollyEmpty = false;
        if (!visitPublications(engine_, dbname, match, error, emptyGeneration ? &whollyEmpty : nullptr))
            throw DbError("58030", "cannot read publication metadata: " + error);
        if (emptyGeneration && whollyEmpty) *emptyGeneration = publicationDirectoryGeneration;
    }
    if (found || memberIds.empty()) return found;
    const auto catalog = engine_.catalogService().acquire(dbname);
    const auto id = storedMemberOid(engine_, dbname, *catalog, table);
    return id && std::find(memberIds.begin(), memberIds.end(), *id) != memberIds.end();
}
} // namespace

bool PublicationCatalog::list(const std::string& dbname,
                              std::vector<Publication>& publications,
                              std::string& error) const {
    publications.clear();
    std::vector<Publication> pubs;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!visitPublications(engine_, dbname, [&](std::string_view name, PublicationFile file, const std::string&) {
                pubs.push_back(materializePublication(name, file));
            }, error)) return false;
    }
    std::shared_ptr<CatalogManager> catalog;
    // The same table can appear in several publications in this catalog read.
    // Resolve its current storage name once, including a dropped table's absence.
    MemberNames names;
    for (auto& pub : pubs) {
        if (pub.tableOids.empty()) continue;
        if (!catalog) catalog = engine_.catalogService().acquire(dbname);
        renderPublication(engine_, dbname, *catalog, names, pub);
    }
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
        engine_, dbname,
        [&](Publication& publication) {
            if (publication.tableOids.count(oldName)) return false;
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
        engine_, dbname,
        [&](Publication& publication) {
            if (publication.tableOids.count(tableName)) return false;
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
    return publicationMember(engine_, dbname, table, std::nullopt, mutex_);
}

bool PublicationCatalog::publishes(const std::string& dbname,
                                   const std::string& table,
                                   LogicalChange::Op operation) const {
    return publicationMember(engine_, dbname, table, operation, mutex_);
}

bool PublicationCatalog::publishesInsert(const std::string& dbname, const std::string& table,
                                         std::optional<uint64_t>& emptyGeneration) const {
    return publicationMember(engine_, dbname, table, LogicalChange::Op::Insert, mutex_, &emptyGeneration);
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
