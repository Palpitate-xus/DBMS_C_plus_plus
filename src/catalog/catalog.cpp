#include "catalog/ToastCatalog.h"
#include "catalog/SystemAttributeDeclaration.h"
#include "catalog/SequenceAttributes.h"
#include "catalog/BuiltinTypeProperties.h"
#include "catalog/SystemCatalogCollation.h"
#include "catalog.h"
#include "common/PgLsnCodec.h"
#include "common/DbError.h"
#include "common/DatabaseMetadataWrite.h"
#include <filesystem>
#include <fstream>
#include <sstream>
#include <iostream>
#include <algorithm>
#include <atomic>
#include <cctype>
#include <charconv>
#include <cmath>
#include <iomanip>
#include <limits>
#include <locale>
#include <set>
#include <functional>
#include <cerrno>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace dbms {

struct CatalogImageSet {
    class Image {
        std::shared_ptr<const std::string> bytes_;
    public:
        explicit Image(std::string bytes)
            : bytes_(std::make_shared<const std::string>(std::move(bytes))) {}
        std::string_view bytes() const { return *bytes_; }
        friend bool operator==(const Image& left, const Image& right) {
            return left.bytes_ == right.bytes_ || left.bytes() == right.bytes();
        }
    };
    std::map<std::string, Image> files;
};

namespace {
std::atomic<uint64_t> namespaceReadRevision{0};

struct CatalogFileGeneration {
    bool exists = false;
    bool regular = false;
    dev_t device = 0;
    ino_t inode = 0;
    off_t size = 0;
    timespec modified{};
    timespec changed{};
    dev_t directoryDevice = 0;
    ino_t directoryInode = 0;

    bool operator==(const CatalogFileGeneration& other) const {
        return exists == other.exists && regular == other.regular &&
            device == other.device && inode == other.inode && size == other.size &&
            modified.tv_sec == other.modified.tv_sec &&
            modified.tv_nsec == other.modified.tv_nsec &&
            changed.tv_sec == other.changed.tv_sec &&
            changed.tv_nsec == other.changed.tv_nsec &&
            directoryDevice == other.directoryDevice &&
            directoryInode == other.directoryInode;
    }
};

bool catalogGeneration(const std::filesystem::path& path,
                       CatalogFileGeneration& result) {
    result = {};
    struct stat parent{};
    if (::stat(path.parent_path().c_str(), &parent) != 0 ||
        !S_ISDIR(parent.st_mode)) return false;
    result.directoryDevice = parent.st_dev;
    result.directoryInode = parent.st_ino;
    struct stat file{};
    if (::lstat(path.c_str(), &file) != 0) return errno == ENOENT;
    result.exists = true;
    result.regular = S_ISREG(file.st_mode);
    result.device = file.st_dev;
    result.inode = file.st_ino;
    result.size = file.st_size;
    result.modified = file.st_mtim;
    result.changed = file.st_ctim;
    return true;
}

#if defined(__linux__) && defined(O_PATH)
// A publication check scans many sibling catalog files. Pin their shared
// directory for one scan, then recheck that its pathname still names it.
// O_PATH preserves stat/lstat's ability to traverse an execute-only directory.
class CatalogDirectoryScan {
public:
    explicit CatalogDirectoryScan(const std::string& directory)
        : path_(directory), fd_(::open(directory.c_str(), O_PATH | O_DIRECTORY | O_CLOEXEC)) {
        valid_ = fd_ >= 0 && ::fstat(fd_, &directory_) == 0 && S_ISDIR(directory_.st_mode);
    }
    ~CatalogDirectoryScan() { if (fd_ >= 0) ::close(fd_); }
    CatalogDirectoryScan(const CatalogDirectoryScan&) = delete;
    CatalogDirectoryScan& operator=(const CatalogDirectoryScan&) = delete;
    bool valid() const { return valid_; }
    bool read(const std::string& name, CatalogFileGeneration& result) const {
        if (!valid_) return false;
        result = {};
        result.directoryDevice = directory_.st_dev;
        result.directoryInode = directory_.st_ino;
        struct stat file{};
        if (::fstatat(fd_, name.c_str(), &file, AT_SYMLINK_NOFOLLOW) != 0)
            return errno == ENOENT;
        result.exists = true;
        result.regular = S_ISREG(file.st_mode);
        result.device = file.st_dev;
        result.inode = file.st_ino;
        result.size = file.st_size;
        result.modified = file.st_mtim;
        result.changed = file.st_ctim;
        return true;
    }
    bool stillNamesDirectory() const {
        struct stat current{};
        return valid_ && ::stat(path_.c_str(), &current) == 0 &&
            S_ISDIR(current.st_mode) && current.st_dev == directory_.st_dev &&
            current.st_ino == directory_.st_ino;
    }
private:
    const std::string& path_;
    int fd_ = -1;
    struct stat directory_{};
    bool valid_ = false;
};
#endif

struct CatalogPublicationState {
    std::mutex mutex;
    struct Receipt {
        CatalogFileGeneration generation;
        CatalogImageSet::Image image;
    };
    std::map<std::string, Receipt> durable;

    // A private writer needs its own rows, but can avoid parsing unchanged
    // declarations. These three families are normalized together on load.
    // Never lend their storage to a manager or treat a read as a durable write.
    struct ParsedDeclarations {
        std::map<std::string, Receipt> files;
        std::vector<PgClassRow> relations;
        std::vector<PgAttributeRow> attributes;
        std::vector<PgTypeRow> types;
    };
    std::unique_ptr<const ParsedDeclarations> parsed;
};

std::shared_ptr<CatalogPublicationState> catalogPublicationState(
    const std::string& directory) {
    struct Registry {
        std::mutex mutex;
        std::map<std::string, std::weak_ptr<CatalogPublicationState>> entries;
        unsigned int lookups = 0;
    };
    // Catalog destructors can publish after normal static destruction.
    static Registry* registry = new Registry;
    std::error_code error;
    auto path = std::filesystem::weakly_canonical(directory, error);
    if (error) path = std::filesystem::absolute(directory).lexically_normal();
    std::lock_guard<std::mutex> lock(registry->mutex);
    if (++registry->lookups % 64 == 0) {
        for (auto it = registry->entries.begin(); it != registry->entries.end();)
            if (it->second.expired()) it = registry->entries.erase(it);
            else ++it;
    }
    auto& entry = registry->entries[path.string()];
    auto state = entry.lock();
    if (!state) { state = std::make_shared<CatalogPublicationState>(); entry = state; }
    return state;
}

bool catalogFileEquals(const std::filesystem::path& path, std::string_view bytes) {
    std::ifstream input(path, std::ios::binary);
    if (!input) return false;
    char block[8192];
    while (!bytes.empty()) {
        const auto count = std::min(bytes.size(), sizeof(block));
        if (!input.read(block, count) || std::string_view(block, count) != bytes.substr(0, count))
            return false;
        bytes.remove_prefix(count);
    }
    return input.peek() == std::char_traits<char>::eof() && input.eof() && !input.bad();
}

struct CatalogImageReuse {
    enum State { Changed, Saved, Borrowed } state = Changed;

    // Saving to disk must not make a prior in-memory snapshot current.
    bool captured = false;
    void change() { captured = false; if (state != Borrowed) state = Changed; }
    void save() { if (state != Borrowed) state = Saved; }
};

// Keep row positions, not copies: attribute order is significant and a
// relation's user and system columns need not be adjacent. All access is
// serialized by the catalog mutex. A borrowed row can change attrelid
// without a mutator, so borrowing disables the index until the next reload.
struct AttributeReuse : CatalogImageReuse {
    using Positions = std::unordered_map<Oid, std::vector<size_t>>;
    std::shared_ptr<const Positions> positions;
    unsigned scans = 0;

    void change() {
        CatalogImageReuse::change();
        positions.reset();
        scans = 0;
    }
    void borrow() {
        positions.reset();
        state = Borrowed;
    }

    // One-shot metadata readers and small catalogs stay allocation-free.
    // Return the first matching row, or visit all rows if match always
    // returns false. Build off to the side so a failed allocation cannot
    // expose a partially filled index.
    template<class Match>
    const PgAttributeRow* visit(const std::vector<PgAttributeRow>& rows,
                                Oid relation, Match match) {
        if (!positions && state != Borrowed && rows.size() >= 64 && ++scans >= 4) {
            auto index = std::make_shared<Positions>();
            for (size_t i = 0; i < rows.size(); ++i) (*index)[rows[i].attrelid].push_back(i);
            positions = std::move(index);
        }
        if (positions) {
            const auto found = positions->find(relation);
            if (found == positions->end()) return nullptr;
            for (const size_t i : found->second)
                if (match(rows[i])) return &rows[i];
        } else {
            for (const auto& row : rows)
                if (row.attrelid == relation && match(row)) return &row;
        }
        return nullptr;
    }
};
} // namespace

struct CatalogPersistenceState {
    explicit CatalogPersistenceState(const std::string& path)
        : publication(catalogPublicationState(path)) {}
    std::shared_ptr<CatalogPublicationState> publication;
    std::map<std::string, CatalogImageSet::Image> baseline;
    std::map<std::string, CatalogFileGeneration> observed;
    // Changes and borrows invalidate reuse under the catalog mutex. The
    // saved image still goes through the same physical generation checks.
    struct Reuse {
        CatalogImageReuse descriptions, relations, dependencies, defaults;
        AttributeReuse attributes;
        CatalogImageReuse types, routines;
        CatalogManager::Declarations declarations;
        bool borrowedNamespace = false;
        bool loadingParsedDeclarations = false;

        CatalogImageReuse* find(std::string_view name) {
            if (name == "description") return &descriptions;
            if (name == "attribute") return &attributes;
            if (name == "class") return &relations;
            if (name == "depend") return &dependencies;
            if (name == "attrdef") return &defaults;
            if (name == "type") return &types;
            if (name == "proc") return &routines;
            return nullptr;
        }
    } reuse;

    bool namespaceBootstrapApplied = false;
};

// ============================================================================
// 辅助：CSV 风格持久化
// ============================================================================

static void writeOid(std::ostream& out, Oid oid) {
    out << oid;
}

static void writeString(std::ostream& out, const std::string& s) {
    out << '"';
    for (char c : s) {
        if (c == '"' || c == '\\') out << '\\';
        out << c;
    }
    out << '"';
}

static std::string hexEncode(const std::string& value) {
    static constexpr char digits[] = "0123456789abcdef";
    std::string encoded;
    encoded.reserve(value.size() * 2);
    for (const unsigned char byte : value) {
        encoded.push_back(digits[byte >> 4]);
        encoded.push_back(digits[byte & 0x0f]);
    }
    return encoded;
}

static bool hexDecode(const std::string& encoded, std::string& value) {
    if ((encoded.size() & 1U) != 0) return false;
    const auto nibble = [](char digit) -> int {
        if (digit >= '0' && digit <= '9') return digit - '0';
        if (digit >= 'a' && digit <= 'f') return digit - 'a' + 10;
        if (digit >= 'A' && digit <= 'F') return digit - 'A' + 10;
        return -1;
    };
    value.clear();
    value.reserve(encoded.size() / 2);
    for (size_t offset = 0; offset < encoded.size(); offset += 2) {
        const int high = nibble(encoded[offset]);
        const int low = nibble(encoded[offset + 1]);
        if (high < 0 || low < 0) return false;
        value.push_back(static_cast<char>((high << 4) | low));
    }
    return true;
}

static std::string readString(std::istringstream& in) {
    std::string result;
    in >> std::ws;
    if (in.peek() == '"') {
        in.get(); // skip opening quote
        char c;
        while (in.get(c)) {
            if (c == '\\') {
                if (in.get(c)) result += c;
            } else if (c == '"') {
                break;
            } else {
                result += c;
            }
        }
    } else {
        std::string word;
        if (std::getline(in, word, ',')) {
            result = word;
        }
    }
    return result;
}

template <typename T>
static bool readCatalogCsvField(std::istream& input, T& value) {
    if (!(input >> value)) return false;
    char delimiter = 0;
    return input.get(delimiter) && delimiter == ',';
}

template <typename T>
static bool readCatalogCsvLastField(std::istringstream& input, T& value) {
    if (!(input >> value)) return false;
    input >> std::ws;
    return input.eof();
}

static bool readCatalogCsvStringField(std::istringstream& input,
                                      std::string& value) {
    input >> std::ws;
    if (input.peek() == '"') {
        value = readString(input);
        char delimiter = 0;
        return input.get(delimiter) && delimiter == ',';
    }
    // Older images may have unquoted names. getline consumes their delimiter,
    // unlike readString's quoted branch; do not skip the first following byte.
    return static_cast<bool>(std::getline(input, value, ',')) && !input.eof();
}

static std::string oidPath(const std::string& dbPath) {
    return dbPath + "/.oid_counter";
}

static std::string trimString(const std::string& s) {
    size_t a = 0, b = s.size();
    while (a < b && std::isspace(static_cast<unsigned char>(s[a]))) ++a;
    while (b > a && std::isspace(static_cast<unsigned char>(s[b - 1]))) --b;
    return s.substr(a, b - a);
}

static std::string toLowerString(const std::string& s) {
    std::string r = s;
    std::transform(r.begin(), r.end(), r.begin(),
                   [](unsigned char c){ return static_cast<char>(std::tolower(c)); });
    return r;
}

static std::vector<std::string> splitByComma(const std::string& s) {
    std::vector<std::string> parts;
    std::string cur;
    for (char c : s) {
        if (c == ',') {
            parts.push_back(trimString(cur));
            cur.clear();
        } else {
            cur += c;
        }
    }
    if (!cur.empty() || parts.empty()) {
        parts.push_back(trimString(cur));
    }
    return parts;
}

static bool writeCatalogFileAtomically(
    const std::filesystem::path& target,
    const std::function<void(std::ostream&)>& writer) {
    const std::filesystem::path temp = target.string() + ".tmp." +
        std::to_string(static_cast<unsigned long long>(::getpid()));
    std::ofstream out(temp, std::ios::binary | std::ios::trunc);
    if (!out) return false;
    writer(out);
    out.flush();
    if (!out.good()) {
        out.close();
        std::error_code ec;
        std::filesystem::remove(temp, ec);
        return false;
    }
    out.close();
    if (!out) {
        std::error_code ec;
        std::filesystem::remove(temp, ec);
        return false;
    }

    const int fileFd = ::open(temp.c_str(), O_RDONLY | O_CLOEXEC);
    if (fileFd < 0 || ::fsync(fileFd) != 0) {
        if (fileFd >= 0) ::close(fileFd);
        std::error_code ec;
        std::filesystem::remove(temp, ec);
        return false;
    }
    ::close(fileFd);

    std::error_code ec;
    std::filesystem::rename(temp, target, ec);
    if (ec) {
        std::filesystem::remove(temp, ec);
        return false;
    }

    const int dirFd = ::open(target.parent_path().c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dirFd < 0 || ::fsync(dirFd) != 0) {
        if (dirFd >= 0) ::close(dirFd);
        return false;
    }
    ::close(dirFd);
    return true;
}

// ============================================================================
// 构造函数 / 析构函数
// ============================================================================

namespace {
// Before sequence columns were stored, sequences had relnatts=0 and
// only negative system attributes. Normalize that exact shape in memory
// for cold readers too. Never fill gaps in a partially populated row.
void loadSequenceColumns(std::vector<PgClassRow>& relations, std::vector<PgAttributeRow>& attributes) {
    std::unordered_map<Oid, unsigned> seen;
    for (const auto& relation : relations)
        if (relation.relkind == 'S') seen.emplace(relation.oid, 0);
    if (seen.empty()) return;
    for (const auto& column : attributes) {
        if (column.attnum < 0) continue;
        const auto it = seen.find(column.attrelid);
        if (it == seen.end()) continue;
        sequence_attributes::validate(column);
        const unsigned bit = 1u << (column.attnum - 1);
        if (it->second & bit) throw DbError("XX001", "duplicate sequence column");
        it->second |= bit;
    }
    constexpr int16_t count = sequence_attributes::fields.size();
    for (auto& relation : relations) {
        if (relation.relkind != 'S') continue;
        const auto mask = seen.at(relation.oid);
        if (!relation.relnatts && !mask) {
            sequence_attributes::append(relation.oid, attributes);
            relation.relnatts = count;
        } else if (relation.relnatts != count || mask != (1u << count) - 1) {
            throw DbError("XX001", "incomplete sequence column declaration");
        }
    }
}

void upgradeLegacyAttributeLengths(std::vector<PgAttributeRow>& attributes,
    const std::vector<PgTypeRow>& types, const std::unordered_map<Oid,size_t>& index,
    AttributeReuse* reuse = nullptr) {
    struct LegacyLength {Oid oid;const char* name;int16_t stored;int16_t logical;};
    static constexpr LegacyLength legacy[]={{1082,"date",12,4},{1083,"time",4,8},
        {1266,"timetz",4,12},{1186,"interval",-1,16}};
    for (auto& attribute : attributes) {
        if (attribute.attisdropped || attribute.attnum <= 0) continue;
        const auto declared = index.find(attribute.atttypid);
        if (declared == index.end()) continue;
        if (attribute.attndims > 0) {
            if (attribute.attlen != -1) {
                if (reuse) reuse->change();
                attribute.attlen = -1;
            }
            continue;
        }
        const auto& type=types[declared->second];
        const PgTypeRow* base=&type;
        std::set<Oid> seen;
        while (base->typtype=='d') {
            if (!seen.insert(base->oid).second) {base=nullptr;break;}
            const auto parent=index.find(base->typbasetype);
            if (parent==index.end()) {base=nullptr;break;}
            base=&types[parent->second];
        }
        if (!base) continue;
        for (const auto& known : legacy) {
            if (base->oid==known.oid && base->typnamespace==11 &&
                base->typname==known.name && base->typtype=='b' &&
                base->typlen==known.logical && type.typlen==known.logical &&
                attribute.attlen==known.stored) {
                if (reuse) reuse->change();
                attribute.attlen=known.logical;
            }
        }
    }
}
} // namespace

namespace {
// Callers hold the catalog mutex. These helpers only update owned rows and
// reserve OIDs; they never publish files or open another catalog/provider.
using TypeIndex = std::unordered_map<Oid, size_t>;

static std::string automaticArrayName(const std::string& base, Oid ns,
                                      const std::vector<PgTypeRow>& types) {
    for (uint64_t pass = 0;; ++pass) {
        const std::string suffix = pass ? "_" + std::to_string(pass) : "";
        const size_t limit = 63 - 1 - suffix.size();
        size_t length = std::min(base.size(), limit);
        if (length < base.size())
            while (length && (static_cast<unsigned char>(base[length]) & 0xc0) == 0x80)
                --length;
        const std::string name = "_" + base.substr(0, length) + suffix;
        if (std::none_of(types.begin(), types.end(), [&](const auto& row) {
                return row.typnamespace == ns && row.typname == name;
            })) return name;
        if (pass == std::numeric_limits<uint64_t>::max())
            throw DbError("54000", "could not choose a unique array type name");
    }
}

static void ensureTypeDependency(std::vector<PgDependRow>& depends, Oid oid,
                                 Oid referenceClass, Oid reference, char kind,
                                 CatalogImageReuse* image = nullptr) {
    if (!reference) return;
    if (std::any_of(depends.begin(), depends.end(), [&](const auto& row) {
            return row.classid == PgClassOid_Type && row.objid == oid &&
                   row.objsubid == 0 && row.refclassid == referenceClass &&
                   row.refobjid == reference && row.refobjsubid == 0 &&
                   row.deptype == kind;
        })) return;
    PgDependRow row;
    row.classid = PgClassOid_Type; row.objid = oid; row.objsubid = 0;
    row.refclassid = referenceClass; row.refobjid = reference; row.refobjsubid = 0;
    row.deptype = kind;
    if (image) image->change();
    depends.push_back(std::move(row));
}

static bool ownedArrayType(const PgTypeRow& row,
                            const std::vector<PgTypeRow>& types,
                            const TypeIndex& index) {
    const auto owner = index.find(row.typelem);
    return row.typtype == 'b' && row.typcategory == 'A' && row.typelem &&
           owner != index.end() && types[owner->second].typarray == row.oid;
}

static void moveAutomaticArrayName(const PgTypeRow& requested,
                                   std::vector<PgTypeRow>& types,
                                   const TypeIndex& index) {
    if (requested.typcategory == 'A') return;
    const auto collision = std::find_if(types.begin(), types.end(), [&](const auto& row) {
        return row.typnamespace == requested.typnamespace && row.typname == requested.typname;
    });
    if (collision != types.end() && ownedArrayType(*collision, types, index)) {
        const std::string name = automaticArrayName(
            collision->typname, collision->typnamespace, types);
        collision->typname = name;
    }
}

// A domain over a scalar has an array of its own. This is distinct
// from a domain over an array, whose checks consume a whole array.
static bool scalarDomain(const PgTypeRow& row, const std::vector<PgTypeRow>& types,
                         const TypeIndex& index) {
    if (row.typtype != 'd') return false;
    const auto* base = &row;
    for (size_t depth = 0; base->typtype == 'd'; ++depth) {
        const auto parent = index.find(base->typbasetype);
        if (parent == index.end() || depth >= types.size()) return false;
        base = &types[parent->second];
    }
    return base->typtype == 'b' && base->typnamespace == 11 && base->typcategory != 'A';
}

static void ensureAutomaticArray(Oid oid, std::vector<PgTypeRow>& types,
                            TypeIndex& index, std::vector<PgDependRow>& depends,
                            OidGenerator* generator, CatalogImageReuse* typeImage = nullptr,
                            CatalogImageReuse* dependencyImage = nullptr) {
    if (!generator) return; // A read-only snapshot must never invent identities.
    const auto found = index.find(oid);
    if (found == index.end()) return;
    const PgTypeRow base = types[found->second];
    if (!base.typisdefined || base.typname.empty() ||
        (base.typtype != 'e' && !scalarDomain(base, types, index))) return;
    Oid arrayOid = INVALID_OID;
    if (base.typarray) {
        const auto linked = index.find(base.typarray);
        if (linked != index.end()) {
            const auto& row = types[linked->second];
            if (row.typcategory != 'A' || row.typtype != 'b' ||
                row.typelem != oid || row.typnamespace != base.typnamespace)
                throw DbError("XX001", base.typtype == 'd' ? "invalid domain array backlink" : "enum array backlink has an inconsistent catalog identity");
            arrayOid = row.oid;
        }
    }
    if (!arrayOid) {
        for (const auto& row : types) {
            if (row.typcategory != 'A' || row.typtype != 'b' ||
                row.typelem != oid || row.typnamespace != base.typnamespace) continue;
            if (arrayOid && arrayOid != row.oid)
                throw DbError("XX001", base.typtype == 'd' ? "domain has multiple array identities" : "enum has multiple competing array identities");
            arrayOid = row.oid;
        }
    }
    if (!arrayOid) {
        PgTypeRow array;
        do { array.oid = generator->allocate(); }
        while (!array.oid || index.count(array.oid));
        array.typname = automaticArrayName(base.typname, base.typnamespace, types);
        array.typnamespace = base.typnamespace; array.typowner = base.typowner;
        array.typlen = -1; array.typbyval = false;
        array.typtype = 'b'; array.typcategory = 'A';
        array.typelem = oid; array.typalign = 'i'; array.typstorage = 'x';
        array.typinput = 750; array.typoutput = 751;
        array.typreceive = 2400; array.typsend = 2401;
        if (base.typtype == 'd') {
            array.typalign = base.typalign == 'd' ? 'd' : 'i';
            array.typdelim = base.typdelim;
            array.typcollation = base.typcollation;
        }
        arrayOid = array.oid;
        if (typeImage) typeImage->change();
        index[arrayOid] = types.size();
        types.push_back(std::move(array));
    }
    // Vector growth above invalidates borrowed row pointers/references.
    if (base.typarray != arrayOid) {
        if (typeImage) typeImage->change();
        types[index.at(oid)].typarray = arrayOid;
    }
    ensureTypeDependency(depends, oid, PgClassOid_Namespace, base.typnamespace, 'n', dependencyImage);
    ensureTypeDependency(depends, arrayOid, PgClassOid_Namespace, base.typnamespace, 'n', dependencyImage);
    ensureTypeDependency(depends, arrayOid, PgClassOid_Type, oid, 'i', dependencyImage);
}

static void ensureAutomaticArrays(std::vector<PgTypeRow>& types, TypeIndex& index,
                             std::vector<PgDependRow>& depends, OidGenerator* generator,
                             CatalogPersistenceState::Reuse& reuse) {
    if (!generator) return;
    std::vector<Oid> parents;
    for (const auto& row : types)
        if (row.typtype == 'e' || row.typtype == 'd') parents.push_back(row.oid);
    for (Oid oid : parents)
        ensureAutomaticArray(oid, types, index, depends, generator, &reuse.types, &reuse.dependencies);
}

} // namespace


// V3 pg_proc rows own all signature and execution attributes. Hex string
// fields preserve CR/LF, quotes and delimiters without breaking record lines.
static void writeRoutineCatalogRow(std::ostream& out,const PgProcRow& r) {
    out<<"P3,"<<r.oid<<',';writeString(out,hexEncode(r.proname));out<<',';
    out<<r.pronamespace<<','<<r.proowner<<','<<r.prolang<<','
       <<std::setprecision(std::numeric_limits<float>::max_digits10)<<r.procost<<','<<r.prorows<<','
       <<r.provariadic<<','<<r.prokind<<','<<r.prosecdef<<','<<r.proleakproof<<','
       <<r.proisstrict<<','<<r.proretset<<','<<r.provolatile<<','<<r.proparallel<<','
       <<r.pronargs<<','<<r.pronargdefaults<<','<<r.prorettype<<',';
    out<<r.proargtypes.size()<<',';for(auto oid:r.proargtypes)out<<oid<<',';
    out<<r.proallargtypes.size()<<',';for(auto oid:r.proallargtypes)out<<oid<<',';
    writeString(out,hexEncode(std::string(r.proargmodes.begin(),r.proargmodes.end())));out<<',';
    out<<r.proargnames.size()<<',';
    for(const auto& name:r.proargnames){writeString(out,hexEncode(name));out<<',';}
    writeString(out,hexEncode(r.prosrc));out<<',';writeString(out,hexEncode(r.probin));out<<'\n';
}
static bool readRoutineCatalogRow(std::istringstream& in,PgProcRow& r) {
    const auto text=[&](std::string& value,bool final=false) {
        const auto encoded=readString(in);
        if(!hexDecode(encoded,value) || !in)return false;
        if(final){in>>std::ws;return in.eof();}
        char delimiter=0;return static_cast<bool>(in.get(delimiter)) && delimiter==',';
    };
    if(!readCatalogCsvField(in,r.oid) || !text(r.proname) ||
       !readCatalogCsvField(in,r.pronamespace) || !readCatalogCsvField(in,r.proowner) ||
       !readCatalogCsvField(in,r.prolang) || !readCatalogCsvField(in,r.procost) ||
       !readCatalogCsvField(in,r.prorows) || !readCatalogCsvField(in,r.provariadic) ||
       !readCatalogCsvField(in,r.prokind) || !readCatalogCsvField(in,r.prosecdef) ||
       !readCatalogCsvField(in,r.proleakproof) || !readCatalogCsvField(in,r.proisstrict) ||
       !readCatalogCsvField(in,r.proretset) || !readCatalogCsvField(in,r.provolatile) ||
       !readCatalogCsvField(in,r.proparallel) || !readCatalogCsvField(in,r.pronargs) ||
       !readCatalogCsvField(in,r.pronargdefaults) || !readCatalogCsvField(in,r.prorettype))return false;
    uint32_t count=0;
    if(!readCatalogCsvField(in,count))return false;
    for(uint32_t i=0;i<count;++i){Oid value=0;if(!readCatalogCsvField(in,value))return false;r.proargtypes.push_back(value);}
    if(!readCatalogCsvField(in,count))return false;
    for(uint32_t i=0;i<count;++i){Oid value=0;if(!readCatalogCsvField(in,value))return false;r.proallargtypes.push_back(value);}
    std::string modes;
    if(!text(modes) || !readCatalogCsvField(in,count))return false;
    r.proargmodes.assign(modes.begin(),modes.end());
    for(uint32_t i=0;i<count;++i){std::string value;if(!text(value))return false;r.proargnames.push_back(std::move(value));}
    return text(r.prosrc) && text(r.probin,true);
}

CatalogManager::CatalogManager(const std::string& dbPath)
    : CatalogManager(dbPath, true) {}

CatalogManager::CatalogManager(const std::string& dbPath, bool persistOnDestruction)
    : dbPath_(dbPath), persistOnDestruction_(persistOnDestruction),
      persistence_(std::make_unique<CatalogPersistenceState>(dbPath)) {
    std::filesystem::create_directories(dbPath_);
    // Catalog IDs outlive individual DDL transactions. A dropped default
    // or a restored free list must not recycle a still-referenced number.
    oidGen_ = std::make_unique<OidGenerator>(oidPath(dbPath), OidGenerator::Reuse::Never);
    loadAll();
}

CatalogManager::~CatalogManager() {
    if (oidGen_ && persistOnDestruction_) (void)persistAll();
}

CatalogManager::CatalogManager(const std::string& dbPath, ReadOnlyTag)
    : dbPath_(dbPath), persistence_(std::make_unique<CatalogPersistenceState>(dbPath)) {
    loadAll();
}

void CatalogManager::DeclarationSnapshot::indexRelations() const {
    std::call_once(indexed_, [this] {
        // Build locally so a failed allocation leaves a clean retry.
        decltype(byOid_) oids;
        decltype(byName_) names;
        oids.reserve(relations.size());
        names.reserve(relations.size());
        for (size_t i = 0; i < relations.size(); ++i) {
            oids[relations[i].oid].push_back(i);
            names[relations[i].relname].push_back(i);
        }
        byOid_.swap(oids);
        byName_.swap(names);
    });
}

const std::vector<size_t>& CatalogManager::DeclarationSnapshot::relationPositions(Oid oid) const {
    indexRelations();
    static const std::vector<size_t> empty;
    const auto it = byOid_.find(oid);
    return it == byOid_.end() ? empty : it->second;
}

const std::vector<size_t>& CatalogManager::DeclarationSnapshot::relationPositions(std::string_view name) const {
    indexRelations();
    static const std::vector<size_t> empty;
    const auto it = byName_.find(name);
    return it == byName_.end() ? empty : it->second;
}

CatalogManager::Declarations CatalogManager::declarationSnapshot() const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto& cache = persistence_->reuse;
    // The legacy pointer APIs can expose a later change without a setter.
    // Until a successful reload replaces those rows, always copy on read.
    const std::array<CatalogImageReuse*, 4> families = {&cache.relations, &cache.attributes, &cache.types, &cache.routines};
    const bool borrowed = cache.borrowedNamespace ||
        std::any_of(families.begin(), families.end(), [](const auto* family) {
            return family->state == CatalogImageReuse::Borrowed;
        });
    if (!borrowed && cache.declarations &&
        cache.declarations->systemAttributesMaterialized == systemAttributesMaterialized_ &&
        std::all_of(families.begin(), families.end(), [](const auto* family) { return family->captured; }))
        return cache.declarations;

    auto rows = std::make_shared<const DeclarationSnapshot>(MetadataSnapshot{
        namespaces_, classes_, attributes_, types_, procs_, enums_, systemAttributesMaterialized_, {}, {}, false});
    if (!borrowed) {
        cache.declarations = rows;
        for (auto* family : families) family->captured = true;
    } else {
        cache.declarations.reset();
    }
    return rows;
}

CatalogManager::MetadataSnapshot CatalogManager::metadataSnapshot(bool includeDefaultObjects) const {
    std::lock_guard<std::mutex> lock(mutex_);
    MetadataSnapshot result{namespaces_, classes_, attributes_, types_, procs_, enums_, systemAttributesMaterialized_, {}, {}, includeDefaultObjects};
    if (includeDefaultObjects) {
        result.defaults = attrdefs_;
        result.dependencies = depends_;
    }
    return result;
}

CatalogManager::MetadataSnapshot CatalogManager::readMetadataSnapshot(const std::string& path,
                                                                      bool includeDefaultObjects) {
    CatalogManager catalog(path, ReadOnlyTag{});
    return catalog.metadataSnapshot(includeDefaultObjects);
}

CatalogManager::DefaultCatalogSnapshot CatalogManager::defaultCatalogSnapshot(
    DefaultCatalogKind kind, bool includeExpressions) const {
    std::lock_guard<std::mutex> lock(mutex_);
    DefaultCatalogSnapshot result;
    result.kind = kind;
    // validateRead inspects these complete collections to detect conflicting
    // identities as well as missing or malformed declarations.
    result.declaration.relations = classes_;
    result.declaration.attributes = attributes_;
    result.declaration.types = types_;
    if (kind == DefaultCatalogKind::Attrdef) {
        if (includeExpressions) result.defaults = attrdefs_;
        else {
            result.defaults.reserve(attrdefs_.size());
            for (const auto& row : attrdefs_)
                result.defaults.push_back({row.oid, row.adrelid, row.adnum, {}, {}});
        }
    } else if (kind == DefaultCatalogKind::Depend) {
        result.dependencies = depends_;
    } else {
        throw DbError("XX000", "unknown attribute default catalog snapshot kind");
    }
    result.loaded = true;
    return result;
}

CatalogManager::DefaultCatalogSnapshot CatalogManager::readDefaultCatalogSnapshot(
    const std::string& path, DefaultCatalogKind kind, bool includeExpressions) {
    CatalogManager catalog(path, ReadOnlyTag{});
    return catalog.defaultCatalogSnapshot(kind, includeExpressions);
}

std::map<std::string, std::string> CatalogManager::domainColumns(
    const std::string& schema, const std::string& relation) const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::map<std::string, std::string> result;
    const auto ns = nsByName_.find(schema);
    if (ns == nsByName_.end()) return result;
    const auto table = classByName_.find(classNameKey(ns->second, relation));
    if (table == classByName_.end() || table->second >= classes_.size()) return result;
    const Oid relationOid = classes_[table->second].oid;
    const auto quote = [](const std::string& name) {
        std::string value = "\"";
        for (char c : name) { value += c; if (c == '"') value += c; }
        return value + '"';
    };
    persistence_->reuse.attributes.visit(attributes_, relationOid, [&](const PgAttributeRow& attribute) {
        if (attribute.attnum <= 0 || attribute.attisdropped) return false;
        const auto* type = findTypeUnlocked(attribute.atttypid);
        const bool array = type && type->typtype == 'b' && type->typcategory == 'A' && type->typelem;
        if (array) {
            const auto* element = findTypeUnlocked(type->typelem);
            if (!element || element->typtype != 'd') return false;
            if (type->typnamespace != element->typnamespace || element->typarray != type->oid)
                throw DbError("XX001", "domain array column has an inconsistent element identity");
            type = element;
        }
        if (!type || type->typtype != 'd') return false;
        const auto* domainNamespace = findNamespaceUnlocked(type->typnamespace);
        if (!domainNamespace) throw DbError("XX001", "domain catalog namespace is missing");
        result.emplace(attribute.attname, quote(domainNamespace->nspname) + "." + quote(type->typname) + (array ? "[]" : ""));
        return false;
    });
    return result;
}

std::map<std::string, std::string> CatalogManager::readDomainColumns(
    const std::string& path, const std::string& schema, const std::string& relation) {
    CatalogManager catalog(path, ReadOnlyTag{});
    return catalog.domainColumns(schema, relation);
}

// Each returned value is copied while mutex_ protects its source row. Do not
// implement these by copying a public find* pointer after that getter unlocks.
std::optional<PgNamespaceRow> CatalogManager::getNamespace(Oid oid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* row = findNamespaceUnlocked(oid);
    return row ? std::make_optional(*row) : std::nullopt;
}

std::optional<PgNamespaceRow> CatalogManager::getNamespaceByName(
    const std::string& name) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto found = nsByName_.find(name);
    const auto* row = found == nsByName_.end() ? nullptr : findNamespaceUnlocked(found->second);
    return row ? std::make_optional(*row) : std::nullopt;
}

std::optional<PgNamespaceRow> CatalogManager::readNamespace(const std::string& path, Oid oid) {
    CatalogManager catalog(path, ReadOnlyTag{});
    return catalog.getNamespace(oid);
}

std::optional<PgNamespaceRow> CatalogManager::readNamespace(const std::string& path, const std::string& name) {
    CatalogManager catalog(path, ReadOnlyTag{});
    return catalog.getNamespaceByName(name);
}

CatalogManager::NamespaceIdentityNames CatalogManager::namespaceIdentityNames() const {
    std::lock_guard<std::mutex> lock(mutex_);
    NamespaceIdentityNames result;
    result.reserve(nsByOid_.size());
    for (const auto& [oid, index] : nsByOid_) {
        if (oid && index < namespaces_.size()) result.emplace(oid, namespaces_[index].nspname);
    }
    return result;
}

CatalogManager::NamespaceIdentityNames CatalogManager::readNamespaceIdentityNames(const std::string& path) {
    CatalogManager catalog(path, ReadOnlyTag{});
    return catalog.namespaceIdentityNames();
}

std::optional<PgNamespaceRow> CatalogManager::getTempNamespace(uint64_t sessionId) const {
    return getNamespaceByName("pg_temp_" + std::to_string(sessionId));
}

std::optional<PgClassRow> CatalogManager::getClass(Oid oid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* row = findClassUnlocked(oid);
    return row ? std::make_optional(*row) : std::nullopt;
}

std::optional<PgClassRow> CatalogManager::getClassByName(
    const std::string& name, Oid nspOid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto found = classByName_.find(classNameKey(nspOid, name));
    if (found == classByName_.end() || found->second >= classes_.size()) return std::nullopt;
    return classes_[found->second];
}

std::optional<PgClassRow> CatalogManager::resolveRelationSnapshot(
    const std::string& name, const std::vector<std::string>& searchPath) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* row = resolveRelationUnlocked(name, searchPath);
    return row ? std::make_optional(*row) : std::nullopt;
}

std::optional<CatalogManager::RelationReference> CatalogManager::relationReference(
    std::optional<Oid> oid, const QualifiedName& name, const std::vector<std::string>& searchPath,
    const std::string& requiredSchema) const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!oid && !requiredSchema.empty() && nsByName_.find(name.schema) == nsByName_.end())
        throw DbError("3F000", "schema \"" + requiredSchema + "\" does not exist");
    // Native catalogs and older images can contain repeated names or OIDs.
    // Keep the original first-match order in those images.
    const bool uniqueNames = nsByName_.size() == namespaces_.size() && classByName_.size() == classes_.size();
    const auto inSchema = [&](const std::string& relation, const std::string& schema) -> const PgClassRow* {
        if (uniqueNames) return relationInSchemaUnlocked(relation, schema);
        const auto space = std::find_if(namespaces_.begin(), namespaces_.end(),
            [&](const PgNamespaceRow& row) { return row.nspname == schema; });
        if (space == namespaces_.end()) return nullptr;
        const auto found = std::find_if(classes_.begin(), classes_.end(),
            [&](const PgClassRow& row) { return row.relnamespace == space->oid && row.relname == relation; });
        return found == classes_.end() ? nullptr : &*found;
    };
    const auto visible = [&](const std::string& relation) -> const PgClassRow* {
        if (uniqueNames) return visibleRelationUnlocked(relation, searchPath);
        for (const auto& schema : searchPath)
            if (const auto* row = inSchema(relation, schema)) return row;
        return nullptr;
    };
    if (!oid) {
        const auto* row = name.schema.empty() ? visible(name.name) : inSchema(name.name, name.schema);
        if (!row) return std::nullopt;
        oid = row->oid;
    }
    if (!*oid) return RelationReference{*oid, {}, {}};
    const auto* relation = findClassUnlocked(*oid);
    if (classByOid_.size() != classes_.size()) {
        const auto first = std::find_if(classes_.begin(), classes_.end(),
            [&](const PgClassRow& row) { return row.oid == *oid; });
        relation = first == classes_.end() ? nullptr : &*first;
    }
    if (!relation) return std::nullopt;
    if (const auto* row = visible(relation->relname); row && row->oid == *oid)
        return RelationReference{*oid, relation->relname, {}};
    const auto* space = findNamespaceUnlocked(relation->relnamespace);
    if (nsByOid_.size() != namespaces_.size()) {
        const auto first = std::find_if(namespaces_.begin(), namespaces_.end(),
            [&](const PgNamespaceRow& row) { return row.oid == relation->relnamespace; });
        space = first == namespaces_.end() ? nullptr : &*first;
    }
    if (!space) throw DbError("XX001", "relation reference has no namespace metadata");
    return RelationReference{*oid, relation->relname, space->nspname};
}

std::optional<CatalogManager::RelationReference> CatalogManager::readRelationReference(
    const std::string& path, std::optional<Oid> oid, const QualifiedName& name,
    const std::vector<std::string>& searchPath, const std::string& requiredSchema) {
    CatalogManager catalog(path, ReadOnlyTag{});
    return catalog.relationReference(oid, name, searchPath, requiredSchema);
}

std::optional<bool> CatalogManager::relationIsVisible(
    Oid oid, const std::vector<std::string>& searchPath) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* relation = findClassUnlocked(oid);
    if (!relation) return std::nullopt;
    return visibleRelationUnlocked(relation->relname, searchPath) == relation;
}

std::optional<bool> CatalogManager::readRelationVisibility(
    const std::string& path, Oid oid, const std::vector<std::string>& searchPath) {
    CatalogManager catalog(path, ReadOnlyTag{});
    return catalog.relationIsVisible(oid, searchPath);
}

std::optional<CatalogManager::RegisteredIndex> CatalogManager::registeredIndex(
    Oid oid, const std::vector<std::string>& searchPath) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* index = findClassUnlocked(oid);
    if (!index || (index->relkind != 'i' && index->relkind != 'I')) return std::nullopt;
    if (index->relkind == 'I') throw DbError("0A000", "partitioned index definitions are not supported");

    Oid owner = INVALID_OID;
    bool primary = false;
    for (const auto& edge : depends_) {
        if (edge.classid != PgClassOid_Class || edge.refclassid != PgClassOid_Class ||
            edge.objid != oid || edge.objsubid ||
            (edge.refobjsubid && index->relnamespace != toast_catalog::namespaceOid) || (edge.deptype != 'a' && edge.deptype != 'i')) continue;
        if (owner && (owner != edge.refobjid || primary != (edge.deptype == 'i')))
            throw DbError("XX001", "index has multiple owning relations");
        owner = edge.refobjid;
        primary = edge.deptype == 'i';
    }
    const auto* table = findClassUnlocked(owner);
    if (!table || table->relnamespace != index->relnamespace)
        throw DbError("XX001", "index has no matching owning relation");
    const auto* schema = findNamespaceUnlocked(table->relnamespace);
    if (!schema) throw DbError("XX001", "index owner has no catalog namespace");
    return RegisteredIndex{*index, *table, schema->nspname,
        visibleRelationUnlocked(table->relname, searchPath) == table, primary || table->relkind == 't'};
}

std::optional<CatalogManager::RegisteredIndex> CatalogManager::readRegisteredIndex(
    const std::string& path, Oid oid, const std::vector<std::string>& searchPath) {
    CatalogManager catalog(path, ReadOnlyTag{});
    return catalog.registeredIndex(oid, searchPath);
}

std::vector<CatalogManager::RegisteredIndex> CatalogManager::registeredIndexes(
    std::optional<Oid> owner, std::optional<Oid> index) const {
    if (index) {
        auto entry = registeredIndex(*index, {});
        if (entry && (!owner || entry->table.oid == *owner)) return {std::move(*entry)};
        return {};
    }

    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<RegisteredIndex> result;
    std::unordered_map<Oid, std::pair<Oid, char>> seen;
    for (const auto& edge : depends_) {
        if (edge.classid != PgClassOid_Class || edge.refclassid != PgClassOid_Class ||
            edge.objsubid || (edge.deptype != 'a' && edge.deptype != 'i') ||
            (owner && edge.refobjid != *owner)) continue;
        const auto* entry = findClassUnlocked(edge.objid);
        if (!entry || entry->relkind != 'i' ||
            (edge.refobjsubid && entry->relnamespace != toast_catalog::namespaceOid)) continue;
        const auto ownership = std::make_pair(edge.refobjid, edge.deptype);
        const auto [position, inserted] = seen.emplace(edge.objid, ownership);
        if (!inserted) {
            if (position->second != ownership) throw DbError("XX001", "index has multiple owning relations");
            continue;
        }
        const auto* table = findClassUnlocked(edge.refobjid);
        if (!table || table->relnamespace != entry->relnamespace)
            throw DbError("XX001", "index has no matching owning relation");
        const auto* schema = findNamespaceUnlocked(table->relnamespace);
        if (!schema) throw DbError("XX001", "index owner has no catalog namespace");
        result.push_back(RegisteredIndex{*entry, *table, schema->nspname, false, edge.deptype == 'i' || table->relkind == 't'});
    }
    // A persisted index with no ownership edge cannot be attributed to a
    // table. Check the full scan without doubling the work of point probes.
    if (!owner && std::any_of(classes_.begin(), classes_.end(), [&](const auto& relation) {
            return relation.relkind == 'i' && !seen.count(relation.oid);
        })) throw DbError("XX001", "index is missing its owning relation");
    return result;
}

std::vector<CatalogManager::RegisteredIndex> CatalogManager::readRegisteredIndexes(
    const std::string& path, std::optional<Oid> owner, std::optional<Oid> index) {
    CatalogManager catalog(path, ReadOnlyTag{});
    return catalog.registeredIndexes(owner, index);
}

std::optional<PgAttributeRow> CatalogManager::resolveAttributeSnapshot(
    const std::string& tableName, const std::string& colName,
    const std::vector<std::string>& searchPath) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* relation = resolveRelationUnlocked(tableName, searchPath);
    if (!relation) return std::nullopt;
    const auto* row = persistence_->reuse.attributes.visit(attributes_, relation->oid,
        [&](const PgAttributeRow& field) { return field.attname == colName; });
    return row ? std::make_optional(*row) : std::nullopt;
}

std::optional<PgAttributeRow> CatalogManager::getAttribute(
    Oid relOid, const std::string& attname) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* row = persistence_->reuse.attributes.visit(attributes_, relOid,
        [&](const PgAttributeRow& field) { return field.attname == attname && !field.attisdropped; });
    return row ? std::make_optional(*row) : std::nullopt;
}

std::optional<PgTypeRow> CatalogManager::getType(Oid oid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* row = findTypeUnlocked(oid);
    return row ? std::make_optional(*row) : std::nullopt;
}

std::optional<PgTypeRow> CatalogManager::getTypeByName(
    const std::string& name, Oid nspOid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* row = findTypeByNameUnlocked(name, nspOid);
    return row ? std::make_optional(*row) : std::nullopt;
}

std::optional<PgProcRow> CatalogManager::getProc(Oid oid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* row = findProcUnlocked(oid);
    return row ? std::make_optional(*row) : std::nullopt;
}

std::vector<PgProcRow> CatalogManager::getProcsByName(
    const std::string& name, Oid nspOid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<PgProcRow> result;
    for (const auto& row : procs_)
        if (row.proname == name && row.pronamespace == nspOid) result.push_back(row);
    return result;
}

// ============================================================================
// pg_namespace
// ============================================================================

Oid CatalogManager::createNamespace(const std::string& nspname, Oid owner) {
    std::lock_guard<std::mutex> lock(mutex_);
    Oid oid = oidGen_->allocate();
    PgNamespaceRow row;
    row.oid = oid;
    row.nspname = nspname;
    row.nspowner = owner;
    size_t idx = namespaces_.size();
    persistence_->reuse.declarations.reset();
    namespaces_.push_back(row);
    nsByOid_[oid] = idx;
    nsByName_[nspname] = oid;
    invalidateNamespaceReads();
    return oid;
}

const PgNamespaceRow* CatalogManager::findNamespaceUnlocked(Oid oid) const {
    auto it = nsByOid_.find(oid);
    if (it != nsByOid_.end() && it->second < namespaces_.size()) {
        return &namespaces_[it->second];
    }
    return nullptr;
}

const PgNamespaceRow* CatalogManager::findNamespace(Oid oid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* row = findNamespaceUnlocked(oid);
    if (row) persistence_->reuse.borrowedNamespace = true;
    return row;
}

const PgNamespaceRow* CatalogManager::findNamespaceByName(const std::string& name) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = nsByName_.find(name);
    if (it != nsByName_.end()) {
        const auto* row = findNamespaceUnlocked(it->second);
        if (row) persistence_->reuse.borrowedNamespace = true;
        return row;
    }
    return nullptr;
}

bool CatalogManager::dropNamespaceUnlocked(Oid oid) {
    auto it = nsByOid_.find(oid);
    if (it == nsByOid_.end() || it->second >= namespaces_.size()) return false;
    auto deps = findAllDependentsUnlocked(PgClassOid_Namespace, oid);
    if (!deps.empty()) return false;
    size_t idx = it->second;
    persistence_->reuse.declarations.reset();
    nsByName_.erase(namespaces_[idx].nspname);
    removeDependRecordsUnlocked(PgClassOid_Namespace, oid);
    if (idx + 1 < namespaces_.size()) {
        namespaces_[idx] = std::move(namespaces_.back());
        nsByOid_[namespaces_[idx].oid] = idx;
    }
    namespaces_.pop_back();
    nsByOid_.erase(oid);
    invalidateNamespaceReads();
    return true;
}

bool CatalogManager::dropNamespace(Oid oid) {
    std::lock_guard<std::mutex> lock(mutex_);
    return dropNamespaceUnlocked(oid);
}

bool CatalogManager::renameNamespace(Oid oid, const std::string& name) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto entry = nsByOid_.find(oid);
    if (name.empty() || entry == nsByOid_.end() || nsByName_.count(name)) return false;
    auto& row = namespaces_.at(entry->second);
    std::string replacement = name;
    nsByName_.emplace(name, oid);
    persistence_->reuse.declarations.reset();
    row.nspname.swap(replacement);
    nsByName_.erase(replacement);
    invalidateNamespaceReads();
    return true;
}

uint64_t CatalogManager::namespaceRevision() {
    return namespaceReadRevision.load(std::memory_order_acquire);
}

void CatalogManager::invalidateNamespaceReads() {
    namespaceReadRevision.fetch_add(1, std::memory_order_release);
}

std::vector<PgNamespaceRow> CatalogManager::listNamespaces() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return namespaces_;
}

// ============================================================================
// 临时 schema（会话隔离）
// ============================================================================

Oid CatalogManager::createTempNamespace(uint64_t sessionId) {
    std::string name = "pg_temp_" + std::to_string(sessionId);
    auto existing = getNamespaceByName(name);
    if (existing) return existing->oid;
    return createNamespace(name, 10); // owner = bootstrap superuser
}

bool CatalogManager::dropTempNamespace(uint64_t sessionId) {
    std::string name = "pg_temp_" + std::to_string(sessionId);
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = nsByName_.find(name);
    if (it == nsByName_.end()) return false;
    Oid nspOid = it->second;
    std::vector<Oid> objectsToDrop;
    for (const auto& c : classes_) {
        if (c.relnamespace == nspOid) {
            objectsToDrop.push_back(c.oid);
        }
    }
    for (Oid oid : objectsToDrop) {
        dropClassUnlocked(oid);
    }
    return dropNamespaceUnlocked(nspOid);
}

const PgNamespaceRow* CatalogManager::findTempNamespace(uint64_t sessionId) const {
    return findNamespaceByName("pg_temp_" + std::to_string(sessionId));
}

void CatalogManager::dropAllTempNamespaces() {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<Oid> tempNsOids;
    for (const auto& ns : namespaces_) {
        if (ns.nspname.size() > 8 && ns.nspname.substr(0, 8) == "pg_temp_") {
            tempNsOids.push_back(ns.oid);
        }
    }
    for (Oid oid : tempNsOids) {
        std::vector<Oid> objectsToDrop;
        for (const auto& c : classes_) {
            if (c.relnamespace == oid) {
                objectsToDrop.push_back(c.oid);
            }
        }
        for (Oid objOid : objectsToDrop) {
            dropClassUnlocked(objOid);
        }
        dropNamespaceUnlocked(oid);
    }
}

// ============================================================================
// pg_class
// ============================================================================

const PgClassRow* CatalogManager::findClassUnlocked(Oid oid) const {
    auto it = classByOid_.find(oid);
    if (it != classByOid_.end() && it->second < classes_.size()) {
        return &classes_[it->second];
    }
    return nullptr;
}

// Ordinary table types depend on the table, unlike a standalone composite
// whose catalog relation depends on the type. Both links are internal.
void CatalogManager::attachTableTypeUnlocked(PgClassRow& relation) {
    const auto* previous = findTypeByNameUnlocked(relation.relname, relation.relnamespace);
    if (previous && !ownedArrayType(*previous, types_, typeByOid_))
        throw DbError("42710", "type \"" + relation.relname + "\" already exists");

    if (!relation.oid) relation.oid = oidGen_->allocate(true);
    PgTypeRow array, record;
    // PostgreSQL reserves the array identity before constructing its element.
    array.oid = oidGen_->allocate(true);
    record.oid = oidGen_->allocate(true);
    record.typname = relation.relname;
    record.typnamespace = array.typnamespace = relation.relnamespace;
    record.typowner = array.typowner = relation.relowner;
    record.typtype = 'c';
    record.typcategory = 'C';
    record.typrelid = relation.oid;
    record.typarray = array.oid;
    record.typalign = array.typalign = 'd';
    record.typstorage = array.typstorage = 'x';
    record.typinput = 2290; record.typoutput = 2291;
    record.typreceive = 2402; record.typsend = 2403;
    array.typcategory = 'A';
    array.typelem = record.oid;
    array.typinput = 750; array.typoutput = 751;
    array.typreceive = 2400; array.typsend = 2401;
    array.typanalyze = 3816;

    if (previous) moveAutomaticArrayName(record, types_, typeByOid_);
    array.typname = automaticArrayName(record.typname, record.typnamespace, types_);
    relation.reltype = record.oid;
    persistence_->reuse.relations.change();
    persistence_->reuse.types.change();
    persistence_->reuse.dependencies.change();
    depends_.push_back({PgClassOid_Type, record.oid, 0, PgClassOid_Class, relation.oid, 0, 'i'});
    depends_.push_back({PgClassOid_Type, array.oid, 0, PgClassOid_Type, record.oid, 0, 'i'});
    typeByOid_[record.oid] = types_.size();
    types_.push_back(std::move(record));
    typeByOid_[array.oid] = types_.size();
    types_.push_back(std::move(array));
}

void CatalogManager::renameTableTypeUnlocked(const PgClassRow& relation, const std::string& newName) {
    if (!relation.reltype || relation.relkind != 'r' || relation.relname == newName) return;
    const auto* record = findTypeUnlocked(relation.reltype);
    const auto* array = record ? findTypeUnlocked(record->typarray) : nullptr;
    if (!record || !array || !isNamedRecordArray(*array, *record) ||
        record->typrelid != relation.oid || record->typnamespace != relation.relnamespace ||
        record->typname != relation.relname)
        throw DbError("XX001", "invalid table row type identity");
    const auto* collision = findTypeByNameUnlocked(newName, relation.relnamespace);
    if (collision) {
        if (!ownedArrayType(*collision, types_, typeByOid_))
            throw DbError("42710", "type \"" + newName + "\" already exists");
        PgTypeRow requested = *record;
        requested.typname = newName;
        moveAutomaticArrayName(requested, types_, typeByOid_);
    }
    persistence_->reuse.types.change();
    types_[typeByOid_.at(record->oid)].typname = newName;
    // Renaming a table to its own array name already moved that array.
    if (collision != array)
        types_[typeByOid_.at(array->oid)].typname =
            automaticArrayName(newName, relation.relnamespace, types_);
}

void CatalogManager::ensureToastRelation(Oid owner) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* table = findClassUnlocked(owner);
    if (!table) throw DbError("XX001", "missing table for TOAST registration");
    // PostgreSQL retains the auxiliary relation after a column is dropped.
    if (!toast_catalog::candidate(*table)) return;
    toast_catalog::TupleSize size;
    for (const auto& field : attributes_)
        if (field.attrelid == owner) size.add(field);
    if (size.needed(table->relnatts)) attachToastRelationUnlocked(owner);
}

void CatalogManager::attachToastRelationUnlocked(Oid owner) {
    const auto& table = classes_[classByOid_.at(owner)];
    PgClassRow heap;
    heap.relnamespace = toast_catalog::namespaceOid;
    heap.relname = "pg_toast_" + std::to_string(owner);
    heap.relkind = 't';
    heap.relam = toast_catalog::heapOid;
    heap.relnatts = 3;
    heap.relhasindex = true;
    heap.relowner = table.relowner;
    heap.reltablespace = table.reltablespace;
    heap.relpersistence = table.relpersistence;
    heap.relreplident = 'n';
    PgClassRow index = heap;
    index.relname += "_index";
    index.relkind = 'i';
    index.relam = toast_catalog::btreeOid;
    index.relnatts = 2;
    index.relhasindex = false;
    for (const auto* row : {&heap, &index})
        if (classByName_.count(classNameKey(row->relnamespace, row->relname)))
            throw DbError("XX001", "TOAST relation name is already in use");

    // The storage engine already owns a chunk heap and B+ tree per table.
    // Give these files stable logical identities independent of table renames.
    heap.relfilenode = heap.oid = oidGen_->allocate(true);
    index.relfilenode = index.oid = oidGen_->allocate(true);
    classes_[classByOid_.at(owner)].reltoastrelid = heap.oid;
    createClassUnlocked(heap);
    createClassUnlocked(index);
    persistence_->reuse.attributes.change();
    persistence_->reuse.dependencies.change();
    depends_.push_back({PgClassOid_Class, heap.oid, 0, PgClassOid_Class, owner, 0, 'i'});
    for (int i = 1; i <= 3; ++i) {
        attributes_.push_back(toast_catalog::column(heap.oid, i));
        if (i <= 2) {
            attributes_.push_back(toast_catalog::column(index.oid, i));
            depends_.push_back({PgClassOid_Class, index.oid, 0, PgClassOid_Class, heap.oid, i, 'a'});
        }
    }
}

void CatalogManager::validateToastRelationsUnlocked() const {
    // A legacy catalog can have no TOAST identities. Once a link exists,
    // never repair a partial image by allocating different identities.
    struct Member { Oid parent; unsigned fields = 0, edges = 0; bool index; };
    std::unordered_map<Oid, Member> members;
    const auto invalid = [] { throw DbError("XX001", "invalid TOAST catalog identity"); };
    for (const auto& owner : classes_) {
        if (owner.relkind != 'r' || !owner.reltoastrelid) continue;
        const auto* heap = findClassUnlocked(owner.reltoastrelid);
        const auto name = "pg_toast_" + std::to_string(owner.oid);
        const auto key = classByName_.find(classNameKey(toast_catalog::namespaceOid, name + "_index"));
        if (!heap || heap->relkind != 't' || heap->relname != name ||
            heap->relam != toast_catalog::heapOid || heap->relnatts != 3 || !heap->relhasindex ||
            key == classByName_.end()) invalid();
        const auto& index = classes_[key->second];
        if (index.relkind != 'i' || index.relam != toast_catalog::btreeOid || index.relnatts != 2 ||
            !members.emplace(heap->oid, Member{owner.oid, 0, 0, false}).second ||
            !members.emplace(index.oid, Member{heap->oid, 0, 0, true}).second) invalid();
        for (const auto* row : {heap, &index})
            if (row->relnamespace != toast_catalog::namespaceOid || row->reltype ||
                row->relpersistence != owner.relpersistence || row->relowner != owner.relowner ||
                !row->relfilenode) invalid();
    }
    for (const auto& row : classes_)
        if (row.relnamespace == toast_catalog::namespaceOid &&
            (row.relkind == 't' || row.relkind == 'i') && !members.count(row.oid)) invalid();
    if (members.empty()) return;
    for (const auto& field : attributes_) {
        if (field.attnum <= 0) continue;
        const auto it = members.find(field.attrelid);
        if (it == members.end()) continue;
        auto& member = it->second;
        if (field.attnum > (member.index ? 2 : 3)) invalid();
        const auto expected = toast_catalog::column(field.attrelid, field.attnum);
        const unsigned bit = 1u << field.attnum;
        if ((member.fields & bit) || field.attisdropped || field.attname != expected.attname ||
            field.atttypid != expected.atttypid || field.attlen != expected.attlen ||
            field.attstorage != expected.attstorage || field.attbyval != expected.attbyval) invalid();
        member.fields |= bit;
    }
    for (const auto& edge : depends_) {
        if (edge.classid != PgClassOid_Class || edge.refclassid != PgClassOid_Class) continue;
        const auto it = members.find(edge.objid);
        if (it == members.end()) continue;
        auto& member = it->second;
        if (edge.objsubid || edge.refobjid != member.parent ||
            (member.index ? (edge.deptype != 'a' || (edge.refobjsubid != 1 && edge.refobjsubid != 2))
                          : (edge.deptype != 'i' || edge.refobjsubid))) invalid();
        const unsigned bit = 1u << edge.refobjsubid;
        if (member.edges & bit) invalid();
        member.edges |= bit;
    }
    for (const auto& [oid, member] : members)
        if (member.fields != (member.index ? 6u : 14u) ||
            member.edges != (member.index ? 6u : 1u)) invalid();
}

Oid CatalogManager::createTableClass(const PgClassRow& row) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (row.oid || row.reltype || row.relkind != 'r' || !row.relnamespace || row.relname.empty())
        throw DbError("XX001", "invalid new table declaration");
    if (classByName_.count(classNameKey(row.relnamespace, row.relname)))
        throw DbError("42P07", "relation already exists");
    PgClassRow table = row;
    attachTableTypeUnlocked(table);
    if (table.relam == toast_catalog::heapOid) table.relfilenode = table.oid;
    return createClassUnlocked(table);
}

Oid CatalogManager::createClass(const PgClassRow& row) {
    std::lock_guard<std::mutex> lock(mutex_);
    return createClassUnlocked(row);
}

Oid CatalogManager::createClassUnlocked(const PgClassRow& row) {
    Oid oid = (row.oid != INVALID_OID) ? row.oid : oidGen_->allocate();
    PgClassRow r = row;
    r.oid = oid;
    auto systemFields=systemAttributesMaterialized_ && system_attributes::eligible(r.relkind)
        ?system_attributes::declarations(oid,types_):std::vector<PgAttributeRow>{};
    if (r.relkind == 'S') {
        r.relnatts = sequence_attributes::fields.size();
        sequence_attributes::append(oid, systemFields);
    }
    size_t idx = classes_.size();
    classes_.push_back(r);
    persistence_->reuse.relations.change();
    classByOid_[oid] = idx;
    classByName_[classNameKey(r.relnamespace, r.relname)] = idx;
    if (!systemFields.empty()) {
        persistence_->reuse.attributes.change();
        attributes_.insert(attributes_.end(),systemFields.begin(),systemFields.end());
    }
    // 表/视图/索引/函数/类型均依赖其所属 schema
    if (r.relnamespace != INVALID_OID &&
        !(r.relnamespace == toast_catalog::namespaceOid && (r.relkind == 't' || r.relkind == 'i'))) {
        PgDependRow dep;
        dep.classid = PgClassOid_Class;
        dep.objid = oid;
        dep.objsubid = 0;
        dep.refclassid = PgClassOid_Namespace;
        dep.refobjid = r.relnamespace;
        dep.refobjsubid = 0;
        dep.deptype = 'n';
        depends_.push_back(dep);
        persistence_->reuse.dependencies.change();
    }
    return oid;
}

const PgClassRow* CatalogManager::findClass(Oid oid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* found = findClassUnlocked(oid);
    if (found) persistence_->reuse.relations.state = CatalogImageReuse::Borrowed;
    return found;
}

const PgClassRow* CatalogManager::findClassByName(const std::string& name, Oid nspOid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = classByName_.find(classNameKey(nspOid, name));
    if (it != classByName_.end() && it->second < classes_.size()) {
        persistence_->reuse.relations.state = CatalogImageReuse::Borrowed;
        return &classes_[it->second];
    }
    return nullptr;
}

bool CatalogManager::updateClass(Oid oid, const PgClassRow& row) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = classByOid_.find(oid);
    if (it == classByOid_.end() || it->second >= classes_.size()) return false;
    size_t idx = it->second;
    const auto& previous = classes_[idx];
    const bool rewrite = previous.relkind == 'r' && previous.relam == toast_catalog::heapOid &&
        previous.relpersistence != row.relpersistence && previous.relpersistence != 't' &&
        row.relpersistence != 't';
    const Oid oldHeap = previous.reltoastrelid;
    Oid oldIndex = INVALID_OID;
    if (previous.relkind == 'r' && oldHeap &&
        (rewrite || previous.relowner != row.relowner || previous.reltablespace != row.reltablespace)) {
        const auto heap = classByOid_.find(previous.reltoastrelid);
        const auto index = classByName_.find(classNameKey(toast_catalog::namespaceOid,
            "pg_toast_" + std::to_string(oid) + "_index"));
        if (heap == classByOid_.end() || index == classByName_.end())
            throw DbError("XX001", "missing TOAST relation during table update");
        oldIndex = classes_[index->second].oid;
        for (const auto member : {heap->second, index->second}) {
            classes_[member].relowner = row.relowner;
            classes_[member].relpersistence = row.relpersistence;
            classes_[member].reltablespace = row.reltablespace;
        }
    }
    classByName_.erase(classNameKey(classes_[idx].relnamespace, classes_[idx].relname));
    persistence_->reuse.relations.change();
    classes_[idx] = row;
    classes_[idx].oid = oid;
    classByName_[classNameKey(classes_[idx].relnamespace, classes_[idx].relname)] = idx;
    if (rewrite) {
        // SET [UN]LOGGED preserves the user relation but replaces its
        // storage. Dropping a member can move the owner within classes_.
        classes_[idx].relfilenode = oidGen_->allocate(true);
        if (oldHeap) {
            classes_[idx].reltoastrelid = INVALID_OID;
            dropClassUnlocked(oldIndex);
            dropClassUnlocked(oldHeap);
            toast_catalog::TupleSize size;
            for (const auto& field : attributes_)
                if (field.attrelid == oid) size.add(field);
            if (size.needed(classes_[classByOid_.at(oid)].relnatts))
                attachToastRelationUnlocked(oid);
        }
    }
    return true;
}

bool CatalogManager::renameClass(Oid oid, const std::string& newName) {
    if (newName.empty()) return false;
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = classByOid_.find(oid);
    if (it == classByOid_.end() || it->second >= classes_.size()) return false;
    const size_t idx = it->second;
    const PgClassRow& current = classes_[idx];
    const std::string newKey = classNameKey(current.relnamespace, newName);
    auto collision = classByName_.find(newKey);
    if (collision != classByName_.end() && collision->second != idx) return false;
    renameTableTypeUnlocked(current, newName);
    classByName_.erase(classNameKey(current.relnamespace, current.relname));
    classes_[idx].relname = newName;
    persistence_->reuse.relations.change();
    classByName_[newKey] = idx;
    return true;
}

bool CatalogManager::dropClassUnlocked(Oid oid) {
    auto it = classByOid_.find(oid);
    if (it == classByOid_.end() || it->second >= classes_.size()) return false;
    size_t idx = it->second;
    // A dependency plan removes the index and chunk heap first. Direct
    // storage cleanup also needs to release both, even after a vector swap.
    const Oid toast = classes_[idx].relkind == 'r' ? classes_[idx].reltoastrelid : INVALID_OID;
    if (toast && findClassUnlocked(toast)) {
        const auto name = "pg_toast_" + std::to_string(oid) + "_index";
        const auto key = classByName_.find(classNameKey(toast_catalog::namespaceOid, name));
        if (key != classByName_.end()) dropClassUnlocked(classes_[key->second].oid);
        dropClassUnlocked(toast);
        idx = classByOid_.at(oid);
    }
    // A planned cascade already visits both types first. Direct storage
    // cleanup may instead remove the class without a dependency plan.
    const auto& relation = classes_[idx];
    if (relation.relkind == 'r' && relation.reltype) {
        const auto* record = findTypeUnlocked(relation.reltype);
        if (record && record->typtype == 'c' && record->typrelid == oid)
            dropTypeUnlocked(relation.reltype);
    }
    std::vector<Oid> defaults;
    for (const auto& row : attrdefs_) if (row.adrelid == oid) defaults.push_back(row.oid);
    for (Oid id : defaults) (void)dropAttrdefUnlocked(id);
    for (auto key = foreignKeys_.begin(); key != foreignKeys_.end();) {
        if (key->first.first == oid || key->second.referenced == oid) key = foreignKeys_.erase(key);
        else ++key;
    }
    auto unique = uniqueKeys_.lower_bound({oid, {}});
    while (unique != uniqueKeys_.end() && unique->first.first == oid) unique = uniqueKeys_.erase(unique);
    primaryKeys_.erase(oid);
    if (classes_[idx].relkind == 'i') {
        const auto key = std::find_if(primaryKeys_.begin(), primaryKeys_.end(),
            [oid](const auto& entry) { return entry.second.index == oid; });
        if (key != primaryKeys_.end()) primaryKeys_.erase(key);
    }
    classByName_.erase(classNameKey(classes_[idx].relnamespace, classes_[idx].relname));
    removeDependRecordsUnlocked(PgClassOid_Class, oid);
    persistence_->reuse.relations.change();
    if (idx + 1 < classes_.size()) {
        classes_[idx] = std::move(classes_.back());
        classByOid_[classes_[idx].oid] = idx;
        classByName_[classNameKey(classes_[idx].relnamespace, classes_[idx].relname)] = idx;
    }
    classes_.pop_back();
    classByOid_.erase(oid);
    dropAttributesUnlocked(oid);
    return true;
}

bool CatalogManager::dropClass(Oid oid) {
    std::lock_guard<std::mutex> lock(mutex_);
    return dropClassUnlocked(oid);
}

std::vector<PgClassRow> CatalogManager::listClasses() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return classes_;
}

// ============================================================================
// 名称解析（search_path）
// ============================================================================

std::string CatalogManager::classNameKey(Oid nspOid, const std::string& relname) {
    return std::to_string(nspOid) + "." + relname;
}

bool CatalogManager::parseQualifiedName(const std::string& input,
                                        QualifiedName& out,
                                        bool foldUnquoted) {
    out.schema.clear();
    out.name.clear();
    size_t dot = std::string::npos;
    bool quoted = false;
    for (size_t i = 0; i < input.size(); ++i) {
        if (input[i] == '"') {
            if (quoted && i + 1 < input.size() && input[i + 1] == '"') {
                ++i;
            } else {
                quoted = !quoted;
            }
        } else if (input[i] == '.' && !quoted) {
            if (dot != std::string::npos) return false;
            dot = i;
        }
    }
    if (quoted || dot == 0 || dot + 1 == input.size()) return false;
    const auto decode = [foldUnquoted](const std::string& part) {
        if (part.size() < 2 || part.front() != '"' || part.back() != '"') {
            if (!foldUnquoted) return part;
            std::string folded = part;
            std::transform(folded.begin(), folded.end(), folded.begin(),
                           [](unsigned char ch) {
                               return static_cast<char>(std::tolower(ch));
                           });
            return folded;
        }
        std::string result;
        result.reserve(part.size() - 2);
        for (size_t i = 1; i + 1 < part.size(); ++i) {
            result += part[i];
            if (part[i] == '"' && i + 2 < part.size() && part[i + 1] == '"') {
                ++i;
            }
        }
        return result;
    };
    if (dot != std::string::npos) {
        out.schema = decode(input.substr(0, dot));
        out.name = decode(input.substr(dot + 1));
    } else {
        out.name = decode(input);
    }
    return true;
}

std::vector<std::string> CatalogManager::parseSearchPath(const std::string& searchPathStr) {
    if (searchPathStr.empty()) return { "public" };
    return splitByComma(searchPathStr);
}

const PgClassRow* CatalogManager::resolveRelation(
        const std::string& name,
        const std::vector<std::string>& searchPath) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* found = resolveRelationUnlocked(name, searchPath);
    if (found) persistence_->reuse.relations.state = CatalogImageReuse::Borrowed;
    return found;
}

const PgClassRow* CatalogManager::resolveRelationUnlocked(
        const std::string& name,
        const std::vector<std::string>& searchPath) const {
    QualifiedName qn;
    if (!parseQualifiedName(name, qn)) return nullptr;

    return qn.schema.empty() ? visibleRelationUnlocked(qn.name, searchPath)
                             : relationInSchemaUnlocked(qn.name, qn.schema);
}

const PgClassRow* CatalogManager::visibleRelationUnlocked(
    const std::string& name, const std::vector<std::string>& searchPath) const {
    for (const auto& schema : searchPath)
        if (const auto* row = relationInSchemaUnlocked(name, schema)) return row;
    return nullptr;
}

const PgClassRow* CatalogManager::relationInSchemaUnlocked(
    const std::string& name, const std::string& schema) const {
    const auto space = nsByName_.find(schema);
    if (space == nsByName_.end()) return nullptr;
    const auto relation = classByName_.find(classNameKey(space->second, name));
    if (relation == classByName_.end() || relation->second >= classes_.size()) return nullptr;
    return &classes_[relation->second];
}

const PgAttributeRow* CatalogManager::resolveAttribute(
        const std::string& tableName,
        const std::string& colName,
        const std::vector<std::string>& searchPath) const {
    auto rel = resolveRelation(tableName, searchPath);
    if (!rel) return nullptr;
    return findAttribute(rel->oid, colName);
}

// ============================================================================
// pg_attribute
// ============================================================================

bool CatalogManager::dropAttributesUnlocked(Oid relOid) {
    std::vector<Oid> defaults;
    for (const auto& row : attrdefs_) if (row.adrelid == relOid) defaults.push_back(row.oid);
    for (Oid id : defaults) (void)dropAttrdefUnlocked(id);
    auto it = std::remove_if(attributes_.begin(), attributes_.end(),
                             [relOid](const PgAttributeRow& a) {
                                 return a.attrelid == relOid;
                             });
    if (it != attributes_.end()) {
        attributes_.erase(it, attributes_.end());
        persistence_->reuse.attributes.change();
    }
    return true;
}

void CatalogManager::addAttribute(const PgAttributeRow& row) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* relation=findClassUnlocked(row.attrelid);
    if(systemAttributesMaterialized_ && relation && system_attributes::eligible(relation->relkind) &&
       row.attnum>0 && system_attributes::reserved(row.attname))
        throw DbError("42701","column name conflicts with a system column: "+row.attname);
    attributes_.push_back(row);
    persistence_->reuse.attributes.change();
}

std::vector<PgAttributeRow> CatalogManager::findAttributesIncludingSystem(Oid relOid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<PgAttributeRow> result;
    persistence_->reuse.attributes.visit(attributes_, relOid, [&](const PgAttributeRow& row) {
        result.push_back(row);
        return false;
    });
    return result;
}

std::vector<PgAttributeRow> CatalogManager::findAttributes(Oid relOid) const {
    auto result=findAttributesIncludingSystem(relOid);
    result.erase(std::remove_if(result.begin(),result.end(),[](const auto& a){return a.attnum<=0;}),result.end());
    return result;
}

std::vector<PgAttributeRow> CatalogManager::findUserAttributes(Oid relOid) const {
    return findAttributes(relOid);
}

namespace {

class SystemAttributeValidator {
public:
    SystemAttributeValidator(const std::vector<PgAttributeRow>& attributes,
                             const std::vector<PgTypeRow>& types)
        : types_(types) {
        for (const auto& attribute : attributes) {
            if (attribute.attnum >= 0) continue;
            auto& group = byRelation_[attribute.attrelid];
            ++group.count;
            const auto position = static_cast<size_t>(-attribute.attnum - 1);
            if (position < group.columns.size()) group.columns[position] = &attribute;
        }
    }

    bool validate(const PgClassRow& relation, bool requireExisting) {
        const auto found = byRelation_.find(relation.oid);
        if (!system_attributes::eligible(relation.relkind)) {
            if (found != byRelation_.end())
                throw DbError("XX001", "unexpected system attributes for relation kind");
            return false;
        }
        if (found == byRelation_.end() && !requireExisting) return false;
        if (found == byRelation_.end() || found->second.count != system_attributes::fields.size())
            throw DbError("XX001", "incomplete system attribute declaration");

        const auto& expected = declarations();
        for (size_t position = 0; position < expected.size(); ++position) {
            const auto* actual = found->second.columns[position];
            const auto& field = expected[position];
            if (!actual || actual->attname != field.attname || actual->atttypid != field.atttypid ||
                actual->attlen != field.attlen || actual->atttypmod != -1 || !actual->attnotnull ||
                !actual->attislocal || actual->attinhcount || actual->attisdropped || actual->atthasdef ||
                actual->attidentity || actual->attgenerated || actual->attndims || actual->attcollation ||
                actual->attbyval != field.attbyval || actual->attalign != field.attalign ||
                actual->attstorage != field.attstorage)
                throw DbError("XX001", "conflicting system attribute declaration");
        }
        return true;
    }

    const std::vector<PgAttributeRow>& declarations() {
        if (expected_.empty()) expected_ = system_attributes::declarations(INVALID_OID, types_);
        return expected_;
    }

private:
    struct AttributeGroup {
        std::array<const PgAttributeRow*, system_attributes::fields.size()> columns{};
        size_t count = 0;
    };
    std::unordered_map<Oid, AttributeGroup> byRelation_;
    const std::vector<PgTypeRow>& types_;
    std::vector<PgAttributeRow> expected_;
};

} // namespace

void system_attributes::validateAll(const std::vector<PgClassRow>& relations,
    const std::vector<PgAttributeRow>& attributes, const std::vector<PgTypeRow>& types) {
    SystemAttributeValidator validator(attributes, types);
    for (const auto& relation : relations) validator.validate(relation, true);
}

bool CatalogManager::bootstrapSystemAttributes(bool requireExisting) {
    std::lock_guard<std::mutex> lock(mutex_);
    SystemAttributeValidator validator(attributes_, types_);
    std::unordered_set<Oid> reservedNames;
    if (!requireExisting) {
        for (const auto& attribute : attributes_)
            if (attribute.attnum >= 0 && system_attributes::reserved(attribute.attname))
                reservedNames.insert(attribute.attrelid);
    }
    std::vector<PgAttributeRow> additions;
    for (const auto& relation : classes_) {
        const bool present = validator.validate(relation, requireExisting);
        if (present || !system_attributes::eligible(relation.relkind)) continue;
        if (reservedNames.count(relation.oid))
            throw DbError("0A000", "legacy column conflicts with a system attribute declaration");
        for (auto attribute : validator.declarations()) {
            attribute.attrelid = relation.oid;
            additions.push_back(std::move(attribute));
        }
    }
    const bool changed = !additions.empty();
    if (changed) persistence_->reuse.attributes.change();
    attributes_.insert(attributes_.end(), std::make_move_iterator(additions.begin()),
                       std::make_move_iterator(additions.end()));
    systemAttributesMaterialized_ = true;
    return changed;
}

std::vector<PgAttributeRow> CatalogManager::findAttributesByNum(Oid relOid) const {
    auto result = findAttributes(relOid);
    std::sort(result.begin(), result.end(),
              [](const PgAttributeRow& a, const PgAttributeRow& b) {
                  return a.attnum < b.attnum;
              });
    return result;
}

const PgAttributeRow* CatalogManager::findAttribute(Oid relOid, const std::string& attname) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* row = persistence_->reuse.attributes.visit(attributes_, relOid,
        [&](const PgAttributeRow& field) { return field.attname == attname; });
    if (row) persistence_->reuse.attributes.borrow();
    return row;
}

bool CatalogManager::renameAttribute(
    Oid relOid, const std::string& oldName, const std::string& newName) {
    if (relOid == INVALID_OID || oldName.empty() || newName.empty()) {
        return false;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    PgAttributeRow* target = nullptr;
    for (auto& attribute : attributes_) {
        if (attribute.attrelid != relOid) continue;
        if (attribute.attname == newName && attribute.attname != oldName) {
            return false;
        }
        if (attribute.attname == oldName) target = &attribute;
    }
    if (!target) return false;
    target->attname = newName;
    persistence_->reuse.attributes.change();
    return true;
}

bool CatalogManager::replaceAttributes(
    Oid relOid, const std::vector<PgAttributeRow>& attributes) {
    if (relOid == INVALID_OID ||
        attributes.size() >
            static_cast<size_t>(std::numeric_limits<int16_t>::max())) {
        return false;
    }

    std::set<std::string> names;
    std::set<int16_t> numbers;
    for (const auto& attribute : attributes) {
        if (attribute.attrelid != relOid || attribute.attname.empty() ||
            attribute.attnum <= 0 ||
            !names.insert(attribute.attname).second ||
            !numbers.insert(attribute.attnum).second) {
            return false;
        }
    }
    for (size_t index = 0; index < attributes.size(); ++index) {
        if (numbers.count(static_cast<int16_t>(index + 1)) == 0) {
            return false;
        }
    }

    std::lock_guard<std::mutex> lock(mutex_);
    const auto classIt = classByOid_.find(relOid);
    if (classIt == classByOid_.end() ||
        classIt->second >= classes_.size()) {
        return false;
    }
    std::vector<PgAttributeRow> replacement;
    replacement.reserve(attributes_.size() + attributes.size());
    for (const auto& current : attributes_) {
        if (current.attrelid != relOid || current.attnum<0) replacement.push_back(current);
    }
    replacement.insert(
        replacement.end(), attributes.begin(), attributes.end());
    attributes_.swap(replacement);
    persistence_->reuse.attributes.change();
    auto& relation = classes_[classIt->second];
    if (relation.relnatts != static_cast<int16_t>(attributes.size())) {
        relation.relnatts = static_cast<int16_t>(attributes.size());
        persistence_->reuse.relations.change();
    }
    return true;
}

bool CatalogManager::dropColumnMetadata(Oid relOid, int32_t number) {
    if (relOid == INVALID_OID || number <= 0) return false;
    std::lock_guard<std::mutex> lock(mutex_);
    if (!classByOid_.count(relOid)) return false;
    auto attribute = std::find_if(attributes_.begin(), attributes_.end(), [&](const auto& row) {
        return row.attrelid == relOid && row.attnum == number && !row.attisdropped;
    });
    if (attribute == attributes_.end()) return false;
    std::string droppedName = "........pg.dropped." + std::to_string(number) + "........";
    if (std::any_of(attributes_.begin(), attributes_.end(), [&](const auto& row) {
            return row.attrelid == relOid && row.attnum != number && row.attname == droppedName;
        })) throw DbError("23505", "duplicate column name in pg_attribute");

    const auto definition = std::find_if(attrdefs_.begin(), attrdefs_.end(), [&](const auto& row) {
        return row.adrelid == relOid && row.adnum == number;
    });
    const Oid defaultOid = definition == attrdefs_.end() ? INVALID_OID : definition->oid;
    const auto owned = [&](const PgDependRow& edge) {
        return (edge.classid == PgClassOid_Class && edge.objid == relOid && edge.objsubid == number) ||
               (defaultOid && edge.classid == PgClassOid_Attrdef && edge.objid == defaultOid);
    };
    // Validate RESTRICT before changing any catalog. Dependencies of other
    // columns keep their numbers even when the heap compacts the stored row.
    for (const auto& edge : depends_) {
        if (owned(edge)) continue;
        if ((edge.refclassid == PgClassOid_Class && edge.refobjid == relOid && edge.refobjsubid == number) ||
            (defaultOid && edge.refclassid == PgClassOid_Attrdef && edge.refobjid == defaultOid)) return false;
    }
    const auto edges = std::remove_if(depends_.begin(), depends_.end(), owned);
    if (edges != depends_.end()) {
        depends_.erase(edges, depends_.end());
        persistence_->reuse.dependencies.change();
    }
    const auto comments = std::remove_if(descriptions_.begin(), descriptions_.end(), [&](const auto& row) {
        return row.classoid == PgClassOid_Class && row.objoid == relOid && row.objsubid == number;
    });
    if (comments != descriptions_.end()) {
        descriptions_.erase(comments, descriptions_.end());
        descriptionOrder_.reset();
        persistence_->reuse.descriptions.change();
    }
    if (defaultOid) {
        attrdefs_.erase(definition);
        persistence_->reuse.defaults.change();
        if (oidGen_) oidGen_->deallocate(defaultOid);
    }
    attribute->attname = std::move(droppedName);
    attribute->attisdropped = true;
    attribute->atttypid = INVALID_OID;
    attribute->attnotnull = false;
    attribute->atthasdef = false;
    attribute->attgenerated = '\0';
    attribute->attstattarget = -1;
    persistence_->reuse.attributes.change();
    return true;
}

bool CatalogManager::dropAttributes(Oid relOid) {
    std::lock_guard<std::mutex> lock(mutex_);
    return dropAttributesUnlocked(relOid);
}

// ============================================================================
// pg_type
// ============================================================================

const PgTypeRow* CatalogManager::findTypeUnlocked(Oid oid) const {
    auto it = typeByOid_.find(oid);
    if (it != typeByOid_.end() && it->second < types_.size()) {
        return &types_[it->second];
    }
    return nullptr;
}

Oid CatalogManager::createType(const PgTypeRow& row) {
    std::lock_guard<std::mutex> lock(mutex_);
    Oid oid = (row.oid != INVALID_OID) ? row.oid : oidGen_->allocate();
    PgTypeRow r = row;
    r.oid = oid;
    persistence_->reuse.types.change();
    moveAutomaticArrayName(r, types_, typeByOid_);
    size_t idx = types_.size();
    types_.push_back(r);
    typeByOid_[oid] = idx;
    persistence_->reuse.dependencies.change();
    if (r.typnamespace != INVALID_OID) {
        PgDependRow dep;
        dep.classid = PgClassOid_Type;
        dep.objid = oid;
        dep.objsubid = 0;
        dep.refclassid = PgClassOid_Namespace;
        dep.refobjid = r.typnamespace;
        dep.refobjsubid = 0;
        dep.deptype = 'n';
        depends_.push_back(dep);
    }
    ensureAutomaticArray(oid, types_, typeByOid_, depends_, oidGen_.get());
    return oid;
}

const PgTypeRow* CatalogManager::findType(Oid oid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* found = findTypeUnlocked(oid);
    if (found) persistence_->reuse.types.state = CatalogImageReuse::Borrowed;
    return found;
}

const PgTypeRow* CatalogManager::findTypeByName(const std::string& name, Oid nspOid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* found = findTypeByNameUnlocked(name, nspOid);
    if (found) persistence_->reuse.types.state = CatalogImageReuse::Borrowed;
    return found;
}

bool CatalogManager::updateType(Oid oid, const PgTypeRow& row) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto found = typeByOid_.find(oid);
    if (found == typeByOid_.end() || found->second >= types_.size())
        return false;
    PgTypeRow replacement = row;
    replacement.oid = oid;
    const bool promotedEnum = types_[found->second].typtype != 'e' && replacement.typtype == 'e';
    persistence_->reuse.types.change();
    types_[found->second] = std::move(replacement);
    if (promotedEnum) {
        persistence_->reuse.dependencies.change();
        ensureAutomaticArray(oid, types_, typeByOid_, depends_, oidGen_.get());
    }
    return true;
}

bool CatalogManager::dropTypeUnlocked(Oid oid) {
    auto it = typeByOid_.find(oid);
    if (it == typeByOid_.end() || it->second >= types_.size()) return false;
    const auto parent = types_[it->second];
    if ((parent.typtype == 'e' || parent.typtype == 'd' || parent.typtype == 'c') && parent.typarray && parent.typarray != oid) {
        const auto array = typeByOid_.find(parent.typarray);
        if (array != typeByOid_.end() && types_[array->second].typcategory == 'A' &&
            types_[array->second].typelem == oid) {
            if (!dropTypeUnlocked(parent.typarray)) return false;
            it = typeByOid_.find(oid); // Erasing a vector row can move the parent.
        }
    }
    size_t idx = it->second;
    removeDependRecordsUnlocked(PgClassOid_Type, oid);
    persistence_->reuse.types.change();
    if (idx + 1 < types_.size()) {
        types_[idx] = std::move(types_.back());
        typeByOid_[types_[idx].oid] = idx;
    }
    types_.pop_back();
    typeByOid_.erase(oid);
    persistence_->reuse.declarations.reset();
    enums_.erase(
        std::remove_if(enums_.begin(), enums_.end(),
                       [oid](const PgEnumRow& label) {
                           return label.enumtypid == oid;
                       }),
        enums_.end());
    return true;
}

bool CatalogManager::dropType(Oid oid) {
    std::lock_guard<std::mutex> lock(mutex_);
    return dropTypeUnlocked(oid);
}

std::vector<PgTypeRow> CatalogManager::listTypes() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return types_;
}

// ============================================================================
// pg_enum
// ============================================================================

bool CatalogManager::replaceEnumLabels(
    Oid typeOid, const std::vector<std::string>& labels) {
    if (typeOid == INVALID_OID || labels.empty()) return false;
    std::set<std::string> distinct;
    for (const auto& label : labels) {
        if (label.find('\0') != std::string::npos ||
            !distinct.insert(label).second) {
            return false;
        }
    }

    std::lock_guard<std::mutex> lock(mutex_);
    const PgTypeRow* type = findTypeUnlocked(typeOid);
    if (!type || type->typtype != 'e') return false;

    std::vector<PgEnumRow> existing;
    for (const auto& label : enums_) {
        if (label.enumtypid == typeOid) existing.push_back(label);
    }
    std::sort(existing.begin(), existing.end(),
              [](const PgEnumRow& left, const PgEnumRow& right) {
                  if (left.enumsortorder != right.enumsortorder)
                      return left.enumsortorder < right.enumsortorder;
                  return left.oid < right.oid;
              });

    std::optional<size_t> renamedPosition;
    if (existing.size() == labels.size()) {
        for (size_t position = 0; position < labels.size(); ++position) {
            if (existing[position].enumlabel == labels[position]) continue;
            if (renamedPosition) {
                renamedPosition.reset();
                break;
            }
            renamedPosition = position;
        }
    }
    std::unordered_map<std::string, Oid> oidByLabel;
    for (const auto& label : existing)
        oidByLabel.emplace(label.enumlabel, label.oid);

    std::vector<PgEnumRow> replacement;
    replacement.reserve(labels.size());
    for (size_t position = 0; position < labels.size(); ++position) {
        PgEnumRow label;
        label.enumtypid = typeOid;
        label.enumsortorder = static_cast<float>(position + 1);
        label.enumlabel = labels[position];
        const auto unchanged = oidByLabel.find(label.enumlabel);
        if (unchanged != oidByLabel.end()) {
            label.oid = unchanged->second;
        } else if (renamedPosition && *renamedPosition == position) {
            label.oid = existing[position].oid;
        } else {
            label.oid = oidGen_->allocate();
        }
        replacement.push_back(std::move(label));
    }

    persistence_->reuse.declarations.reset();
    enums_.erase(
        std::remove_if(enums_.begin(), enums_.end(),
                       [typeOid](const PgEnumRow& label) {
                           return label.enumtypid == typeOid;
                       }),
        enums_.end());
    enums_.insert(enums_.end(), replacement.begin(), replacement.end());
    return true;
}

std::vector<PgEnumRow> CatalogManager::findEnumLabels(Oid typeOid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<PgEnumRow> result;
    for (const auto& label : enums_) {
        if (label.enumtypid == typeOid) result.push_back(label);
    }
    std::sort(result.begin(), result.end(),
              [](const PgEnumRow& left, const PgEnumRow& right) {
                  if (left.enumsortorder != right.enumsortorder)
                      return left.enumsortorder < right.enumsortorder;
                  return left.oid < right.oid;
              });
    return result;
}

std::vector<PgEnumRow> CatalogManager::listEnumLabels() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<PgEnumRow> result = enums_;
    std::sort(result.begin(), result.end(),
              [](const PgEnumRow& left, const PgEnumRow& right) {
                  if (left.enumtypid != right.enumtypid)
                      return left.enumtypid < right.enumtypid;
                  if (left.enumsortorder != right.enumsortorder)
                      return left.enumsortorder < right.enumsortorder;
                  return left.oid < right.oid;
              });
    return result;
}

// ============================================================================
// pg_proc
// ============================================================================

const PgProcRow* CatalogManager::findProcUnlocked(Oid oid) const {
    auto it = procByOid_.find(oid);
    if (it != procByOid_.end() && it->second < procs_.size()) {
        return &procs_[it->second];
    }
    return nullptr;
}

Oid CatalogManager::createProc(const PgProcRow& row) {
    std::lock_guard<std::mutex> lock(mutex_);
    Oid oid = (row.oid != INVALID_OID) ? row.oid : oidGen_->allocate();
    PgProcRow r = row;
    r.oid = oid;
    size_t idx = procs_.size();
    persistence_->reuse.routines.change();
    procs_.push_back(r);
    procByOid_[oid] = idx;
    if (r.pronamespace != INVALID_OID) {
        PgDependRow dep;
        dep.classid = PgClassOid_Proc;
        dep.objid = oid;
        dep.objsubid = 0;
        dep.refclassid = PgClassOid_Namespace;
        dep.refobjid = r.pronamespace;
        dep.refobjsubid = 0;
        dep.deptype = 'n';
        depends_.push_back(dep);
        persistence_->reuse.dependencies.change();
    }
    return oid;
}


bool CatalogManager::updateProc(const PgProcRow& row) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto found=procByOid_.find(row.oid);
    if(found==procByOid_.end() || found->second>=procs_.size())return false;
    const auto oldNamespace=procs_[found->second].pronamespace;
    if(oldNamespace!=row.pronamespace) {
        persistence_->reuse.dependencies.change();
        depends_.erase(std::remove_if(depends_.begin(),depends_.end(),[&](const PgDependRow& dep) {
            return dep.classid==PgClassOid_Proc && dep.objid==row.oid &&
                dep.refclassid==PgClassOid_Namespace && dep.refobjid==oldNamespace;
        }),depends_.end());
        if(row.pronamespace!=INVALID_OID) {
            PgDependRow dep;dep.classid=PgClassOid_Proc;dep.objid=row.oid;
            dep.refclassid=PgClassOid_Namespace;dep.refobjid=row.pronamespace;dep.deptype='n';
            depends_.push_back(dep);
        }
    }
    persistence_->reuse.routines.change();
    procs_[found->second]=row;
    return true;
}

const PgProcRow* CatalogManager::findProc(Oid oid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* found = findProcUnlocked(oid);
    if (found) persistence_->reuse.routines.state = CatalogImageReuse::Borrowed;
    return found;
}

std::vector<const PgProcRow*> CatalogManager::findProcsByName(const std::string& name, Oid nspOid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<const PgProcRow*> result;
    for (const auto& p : procs_) {
        if (p.proname == name && p.pronamespace == nspOid) {
            result.push_back(&p);
        }
    }
    if (!result.empty()) persistence_->reuse.routines.state = CatalogImageReuse::Borrowed;
    return result;
}

const PgTypeRow* CatalogManager::findTypeByNameUnlocked(const std::string& name, Oid nspOid) const {
    for (const auto& t : types_) {
        if (t.typname == name && t.typnamespace == nspOid) {
            return &t;
        }
    }
    return nullptr;
}

const PgProcRow* CatalogManager::findProcByNameUnlocked(const std::string& name, Oid nspOid) const {
    for (const auto& p : procs_) {
        if (p.proname == name && p.pronamespace == nspOid) {
            return &p;
        }
    }
    return nullptr;
}

bool CatalogManager::dropProcUnlocked(Oid oid) {
    auto it = procByOid_.find(oid);
    if (it == procByOid_.end() || it->second >= procs_.size()) return false;
    size_t idx = it->second;
    removeDependRecordsUnlocked(PgClassOid_Proc, oid);
    persistence_->reuse.routines.change();
    if (idx + 1 < procs_.size()) {
        procs_[idx] = std::move(procs_.back());
        procByOid_[procs_[idx].oid] = idx;
    }
    procs_.pop_back();
    procByOid_.erase(oid);
    return true;
}

bool CatalogManager::dropProc(Oid oid) {
    std::lock_guard<std::mutex> lock(mutex_);
    return dropProcUnlocked(oid);
}

// ============================================================================
// pg_authid
// ============================================================================

const PgAuthIdRow* CatalogManager::findAuthIdUnlocked(Oid oid) const {
    auto it = authIdByOid_.find(oid);
    if (it != authIdByOid_.end() && it->second < authIds_.size()) {
        return &authIds_[it->second];
    }
    return nullptr;
}

Oid CatalogManager::createAuthId(const PgAuthIdRow& row) {
    std::lock_guard<std::mutex> lock(mutex_);
    Oid oid = (row.oid != INVALID_OID) ? row.oid : oidGen_->allocate();
    PgAuthIdRow r = row;
    r.oid = oid;
    size_t idx = authIds_.size();
    authIds_.push_back(r);
    authIdByOid_[oid] = idx;
    authIdByName_[r.rolname] = oid;
    return oid;
}

const PgAuthIdRow* CatalogManager::findAuthId(Oid oid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return findAuthIdUnlocked(oid);
}

const PgAuthIdRow* CatalogManager::findAuthIdByName(const std::string& name) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = authIdByName_.find(name);
    if (it != authIdByName_.end()) {
        return findAuthIdUnlocked(it->second);
    }
    return nullptr;
}

std::optional<PgAuthIdRow> CatalogManager::getAuthId(Oid oid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto* row = findAuthIdUnlocked(oid);
    return row ? std::optional<PgAuthIdRow>(*row) : std::nullopt;
}

std::optional<PgAuthIdRow> CatalogManager::getAuthIdByName(const std::string& name) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = authIdByName_.find(name);
    if (it == authIdByName_.end()) return std::nullopt;
    const auto* row = findAuthIdUnlocked(it->second);
    return row ? std::optional<PgAuthIdRow>(*row) : std::nullopt;
}

bool CatalogManager::updateAuthId(Oid oid, const PgAuthIdRow& row) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = authIdByOid_.find(oid);
    if (it == authIdByOid_.end() || it->second >= authIds_.size()) return false;
    authIdByName_.erase(authIds_[it->second].rolname);
    authIds_[it->second] = row;
    authIds_[it->second].oid = oid;
    authIdByName_[row.rolname] = oid;
    return true;
}

bool CatalogManager::dropAuthId(Oid oid) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = authIdByOid_.find(oid);
    if (it == authIdByOid_.end() || it->second >= authIds_.size()) return false;
    size_t idx = it->second;
    authIdByName_.erase(authIds_[idx].rolname);
    auto amIt = std::remove_if(authMembers_.begin(), authMembers_.end(),
                               [oid](const PgAuthMembersRow& m) {
                                   return m.roleid == oid || m.member == oid || m.grantor == oid;
                               });
    authMembers_.erase(amIt, authMembers_.end());
    authMemberByOid_.clear();
    for (size_t i = 0; i < authMembers_.size(); ++i) {
        authMemberByOid_[authMembers_[i].oid] = i;
    }
    if (idx + 1 < authIds_.size()) {
        authIds_[idx] = std::move(authIds_.back());
        authIdByOid_[authIds_[idx].oid] = idx;
    }
    authIds_.pop_back();
    authIdByOid_.erase(oid);
    return true;
}

std::vector<PgAuthIdRow> CatalogManager::listAuthIds() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return authIds_;
}

std::vector<PgAuthIdRow> CatalogManager::publicRoleSnapshot(std::optional<Oid> role) const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<PgAuthIdRow> result;
    const auto append = [&](const PgAuthIdRow& row) {
        result.push_back({row.oid, row.rolname, row.rolsuper, row.rolinherit, row.rolcreaterole,
            row.rolcreatedb, row.rolcanlogin, row.rolreplication, row.rolbypassrls,
            row.rolconnlimit, {}, row.rolvaliduntil});
    };
    if (role) {
        if (const auto* row = findAuthIdUnlocked(*role)) append(*row);
    } else {
        result.reserve(authIds_.size());
        for (const auto& row : authIds_) append(row);
    }
    return result;
}

std::vector<PgAuthIdRow> CatalogManager::readPublicRoleSnapshot(const std::string& path, std::optional<Oid> role) {
    CatalogManager catalog(path, ReadOnlyTag{});
    return catalog.publicRoleSnapshot(role);
}

// ============================================================================
// pg_auth_members
// ============================================================================

void CatalogManager::addAuthMember(const PgAuthMembersRow& row) {
    std::lock_guard<std::mutex> lock(mutex_);
    PgAuthMembersRow r = row;
    if (r.oid == INVALID_OID) r.oid = oidGen_->allocate();
    size_t idx = authMembers_.size();
    authMembers_.push_back(r);
    authMemberByOid_[r.oid] = idx;
}

std::vector<PgAuthMembersRow> CatalogManager::authMembersSnapshot() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return authMembers_;
}

void CatalogManager::replaceAuthMembers(std::vector<PgAuthMembersRow> rows) {
    std::lock_guard<std::mutex> lock(mutex_);
    decltype(authMemberByOid_) index;
    index.reserve(rows.size());
    for (size_t i = 0; i < rows.size(); ++i) {
        if (rows[i].oid == INVALID_OID) rows[i].oid = oidGen_->allocate();
        if (rows[i].oid == INVALID_OID || !index.emplace(rows[i].oid, i).second)
            throw DbError("XX001", "invalid role membership identifier");
    }
    authMembers_.swap(rows);
    authMemberByOid_.swap(index);
}

bool CatalogManager::persistAuthMembers() {
    return persistAllImpl(false, WriteScope::Memberships) == PersistResult::Published;
}

bool CatalogManager::updateAuthMember(Oid oid, const PgAuthMembersRow& row) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = authMemberByOid_.find(oid);
    if (it == authMemberByOid_.end() || it->second >= authMembers_.size()) return false;
    authMembers_[it->second] = row;
    authMembers_[it->second].oid = oid;
    return true;
}

std::vector<PgAuthMembersRow> CatalogManager::findAuthMembers(Oid roleid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<PgAuthMembersRow> result;
    for (const auto& m : authMembers_) {
        if (m.roleid == roleid) result.push_back(m);
    }
    return result;
}

std::vector<PgAuthMembersRow> CatalogManager::findAuthMemberships(Oid member) const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<PgAuthMembersRow> result;
    for (const auto& m : authMembers_) {
        if (m.member == member) result.push_back(m);
    }
    return result;
}

std::vector<std::string> CatalogManager::inheritedPrivilegeRoleNames(const std::string& actor) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto named = authIdByName_.find(actor);
    const auto* entry = named == authIdByName_.end() ? nullptr : findAuthIdUnlocked(named->second);
    if (!entry || !entry->rolinherit) return {actor};
    std::unordered_map<Oid, std::vector<Oid>> memberships;
    for (const auto& edge : authMembers_) memberships[edge.member].push_back(edge.roleid);
    std::unordered_set<Oid> seen{entry->oid};
    std::vector<Oid> pending{entry->oid};
    std::vector<std::string> result{actor};
    for (size_t i = 0; i < pending.size(); ++i) {
        const auto found = memberships.find(pending[i]);
        if (found == memberships.end()) continue;
        auto& roles = found->second;
        std::sort(roles.begin(), roles.end());
        for (const auto role : roles) {
            if (!seen.insert(role).second) continue;
            if (const auto* inherited = findAuthIdUnlocked(role)) {
                // The member inherits this role's own grants. NOINHERIT
                // stops traversal to the next role, not access to this one.
                if (inherited->rolinherit) pending.push_back(role);
                result.push_back(inherited->rolname);
            }
        }
    }
    return result;
}

bool CatalogManager::removeAuthMember(Oid roleid, Oid member) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = std::remove_if(authMembers_.begin(), authMembers_.end(),
                             [roleid, member](const PgAuthMembersRow& m) {
                                 return m.roleid == roleid && m.member == member;
                             });
    if (it == authMembers_.end()) return false;
    authMembers_.erase(it, authMembers_.end());
    authMemberByOid_.clear();
    for (size_t i = 0; i < authMembers_.size(); ++i) {
        authMemberByOid_[authMembers_[i].oid] = i;
    }
    return true;
}

// ============================================================================
// pg_depend
// ============================================================================

Oid CatalogManager::storeAttrdef(const PgAttrdefRow& row,
    const std::vector<std::pair<Oid, Oid>>& references, bool replaceIdentity, bool deferOidWrites) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto relation = classByOid_.find(row.adrelid);
    auto attribute = std::find_if(attributes_.begin(), attributes_.end(), [&](const auto& a) {
        return a.attrelid == row.adrelid && a.attnum == row.adnum && !a.attisdropped;
    });
    if (relation == classByOid_.end() || row.adnum <= 0 || attribute == attributes_.end() ||
        row.expression.empty() || row.expression.find('\0') != std::string::npos ||
        row.adbin.find('\0') != std::string::npos)
        throw DbError("XX001", "invalid attribute default ownership or expression");
    const char kind = classes_[relation->second].relkind;
    if (kind != 'r' && kind != 'p' && kind != 'f')
        throw DbError("XX001", "attribute default owner is not a table");
    std::set<std::pair<Oid, Oid>> targets;
    for (const auto& target : references) {
        bool exists = false, pinned = false;
        if (target.first == PgClassOid_Class) {
            const auto found = classByOid_.find(target.second);
            exists = found != classByOid_.end();
            pinned = exists && classes_[found->second].relnamespace == 11 && target.second < 10000;
        } else if (target.first == PgClassOid_Type) {
            const auto found = typeByOid_.find(target.second);
            exists = found != typeByOid_.end();
            pinned = exists && types_[found->second].typnamespace == 11 && target.second < 10000;
        } else if (target.first == PgClassOid_Proc) {
            exists = procByOid_.count(target.second) != 0;
        } else if (target.first == PgClassOid_Namespace) {
            exists = nsByOid_.count(target.second) != 0;
        }
        if (!exists) throw DbError("XX001", "attribute default references a missing catalog object");
        if (!pinned) targets.insert(target);
    }
    const auto previous = std::find_if(attrdefs_.begin(), attrdefs_.end(), [&](const auto& d) {
        return d.adrelid == row.adrelid && d.adnum == row.adnum;
    });
    const auto dependenciesFor = [&](Oid oid) {
        std::vector<PgDependRow> result;
        PgDependRow owner; owner.classid = PgClassOid_Attrdef; owner.objid = oid;
        owner.refclassid = PgClassOid_Class; owner.refobjid = row.adrelid;
        owner.refobjsubid = row.adnum; owner.deptype = attribute->attgenerated ? 'i' : 'a';
        result.push_back(owner);
        for (const auto& target : targets) {
            PgDependRow dependency; dependency.classid = PgClassOid_Attrdef; dependency.objid = oid;
            dependency.refclassid = target.first; dependency.refobjid = target.second;
            result.push_back(dependency);
        }
        return result;
    };
    if (previous != attrdefs_.end() && !replaceIdentity &&
        previous->expression == row.expression && previous->adbin == row.adbin) {
        const auto expected = dependenciesFor(previous->oid);
        const auto actual = findDependsUnlocked(PgClassOid_Attrdef, previous->oid);
        const auto key = [](const PgDependRow& d) {
            return std::make_tuple(d.classid, d.objid, d.objsubid, d.refclassid,
                                   d.refobjid, d.refobjsubid, d.deptype);
        };
        std::set<decltype(key(PgDependRow{}))> expectedSet, actualSet;
        for (const auto& d : expected) expectedSet.insert(key(d));
        for (const auto& d : actual) actualSet.insert(key(d));
        if (actual.size() != actualSet.size() || actualSet != expectedSet || !attribute->atthasdef)
            throw DbError("XX001", "conflicting persisted attribute default dependencies");
        return previous->oid;
    }
    const Oid oldOid = previous == attrdefs_.end() ? INVALID_OID : previous->oid;
    auto defaults = attrdefs_; auto dependencies = depends_;
    if (oldOid) {
        defaults.erase(std::remove_if(defaults.begin(), defaults.end(), [&](const auto& d) { return d.oid == oldOid; }), defaults.end());
        dependencies.erase(std::remove_if(dependencies.begin(), dependencies.end(), [&](const auto& d) {
            return (d.classid == PgClassOid_Attrdef && d.objid == oldOid) ||
                   (d.refclassid == PgClassOid_Attrdef && d.refobjid == oldOid);
        }), dependencies.end());
    }
    PgAttrdefRow replacement = row;
    replacement.oid = oidGen_->allocate(deferOidWrites);
    const auto additions = dependenciesFor(replacement.oid);
    defaults.push_back(replacement); dependencies.insert(dependencies.end(), additions.begin(), additions.end());
    attrdefs_.swap(defaults); depends_.swap(dependencies);
    persistence_->reuse.defaults.change();
    persistence_->reuse.dependencies.change();
    if (!attribute->atthasdef) {
        attribute->atthasdef = true;
        persistence_->reuse.attributes.change();
    }
    // SET DEFAULT creates its new identity before the previous identity is
    // released, including replacement by an otherwise identical expression.
    if (oldOid) oidGen_->deallocate(oldOid, deferOidWrites);
    return replacement.oid;
}

std::optional<PgAttrdefRow> CatalogManager::getAttrdef(Oid oid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    for (const auto& row : attrdefs_) if (row.oid == oid) return row;
    return std::nullopt;
}

std::optional<PgAttrdefRow> CatalogManager::getAttrdefForColumn(Oid relation, int16_t column) const {
    std::lock_guard<std::mutex> lock(mutex_);
    for (const auto& row : attrdefs_) if (row.adrelid == relation && row.adnum == column) return row;
    return std::nullopt;
}

std::vector<PgAttrdefRow> CatalogManager::findAttrdefs(Oid relation) const {
    std::lock_guard<std::mutex> lock(mutex_); std::vector<PgAttrdefRow> result;
    for (const auto& row : attrdefs_) if (row.adrelid == relation) result.push_back(row);
    std::sort(result.begin(), result.end(), [](const auto& a, const auto& b) { return a.adnum < b.adnum; });
    return result;
}

bool CatalogManager::dropAttrdefUnlocked(Oid oid, bool deferOidWrites) {
    const auto found = std::find_if(attrdefs_.begin(), attrdefs_.end(), [&](const auto& d) { return d.oid == oid; });
    if (found == attrdefs_.end()) return false;
    for (auto& a : attributes_) if (a.attrelid == found->adrelid && a.attnum == found->adnum && a.atthasdef) {
        a.atthasdef = false;
        persistence_->reuse.attributes.change();
    }
    attrdefs_.erase(found);
    persistence_->reuse.defaults.change();
    removeDependRecordsUnlocked(PgClassOid_Attrdef, oid);
    if (oidGen_) oidGen_->deallocate(oid, deferOidWrites);
    return true;
}

bool CatalogManager::dropAttrdef(Oid oid, bool deferOidWrites) {
    std::lock_guard<std::mutex> lock(mutex_); return dropAttrdefUnlocked(oid, deferOidWrites);
}

// PostgreSQL dependency kinds plus the legacy pin stored by this engine.
static bool validDependencyKind(char kind) {
    return std::string_view("naiepxPS").find(kind) != std::string_view::npos;
}

void CatalogManager::addDepend(const PgDependRow& row) {
    if (!validDependencyKind(row.deptype)) throw DbError("XX001", "invalid pg_depend dependency kind");
    std::lock_guard<std::mutex> lock(mutex_);
    depends_.push_back(row);
    persistence_->reuse.dependencies.change();
}

std::vector<PgDependRow> CatalogManager::findDependsUnlocked(Oid classid, Oid objid, int32_t objsubid) const {
    std::vector<PgDependRow> result;
    for (const auto& d : depends_) {
        if (d.classid == classid && d.objid == objid &&
            (objsubid < 0 || d.objsubid == objsubid)) {
            result.push_back(d);
        }
    }
    return result;
}

std::vector<PgDependRow> CatalogManager::findDepends(Oid classid, Oid objid, int32_t objsubid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return findDependsUnlocked(classid, objid, objsubid);
}

std::vector<PgDependRow> CatalogManager::findRefsUnlocked(Oid refclassid, Oid refobjid, int32_t refobjsubid) const {
    std::vector<PgDependRow> result;
    for (const auto& d : depends_) {
        if (d.refclassid == refclassid && d.refobjid == refobjid &&
            (refobjsubid < 0 || d.refobjsubid == refobjsubid)) {
            result.push_back(d);
        }
    }
    return result;
}

std::vector<PgDependRow> CatalogManager::findRefs(Oid refclassid, Oid refobjid, int32_t refobjsubid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return findRefsUnlocked(refclassid, refobjid, refobjsubid);
}

std::vector<PgDependRow> CatalogManager::findAllDependentsUnlocked(Oid refclassid, Oid refobjid) const {
    return findRefsUnlocked(refclassid, refobjid, -1);
}

std::vector<PgDependRow> CatalogManager::findAllDependents(Oid refclassid, Oid refobjid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return findAllDependentsUnlocked(refclassid, refobjid);
}

void CatalogManager::removeDependRecordsUnlocked(Oid classid, Oid objid) {
    auto it = std::remove_if(depends_.begin(), depends_.end(),
                             [classid, objid](const PgDependRow& d) {
                                 return (d.classid == classid && d.objid == objid) ||
                                        (d.refclassid == classid && d.refobjid == objid);
                             });
    if (it != depends_.end()) {
        depends_.erase(it, depends_.end());
        persistence_->reuse.dependencies.change();
    }

    // pg_description rows are addressed by the same ObjectAddress as the
    // object they describe.  They are not independent dependents, so every
    // object-drop path must remove them together with pg_depend metadata.
    const auto first = std::remove_if(descriptions_.begin(), descriptions_.end(),
        [classid, objid](const PgDescriptionRow& description) {
            return description.classoid == classid && description.objoid == objid;
        });
    if (first != descriptions_.end()) {
        descriptions_.erase(first, descriptions_.end());
        descriptionOrder_.reset();
        persistence_->reuse.descriptions.change();
    }
}

bool CatalogManager::removeDepend(Oid classid, Oid objid, int32_t objsubid,
                                  Oid refclassid, Oid refobjid, int32_t refobjsubid) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = std::remove_if(depends_.begin(), depends_.end(),
                             [&](const PgDependRow& d) {
                                 return d.classid == classid && d.objid == objid &&
                                        d.objsubid == objsubid &&
                                        d.refclassid == refclassid &&
                                        d.refobjid == refobjid &&
                                        d.refobjsubid == refobjsubid;
                             });
    if (it == depends_.end()) return false;
    depends_.erase(it, depends_.end());
    persistence_->reuse.dependencies.change();
    return true;
}

// ============================================================================
// pg_description — COMMENT ON
// ============================================================================

const CatalogManager::DescriptionOrder& CatalogManager::descriptionOrderUnlocked() const {
    if (!descriptionOrder_) {
        DescriptionOrder order;
        order.reserve(descriptions_.size());
        for (size_t i = 0; i < descriptions_.size(); ++i) order.emplace_back(descriptions_[i].objoid, i);
        std::sort(order.begin(), order.end());
        descriptionOrder_.emplace(std::move(order));
    }
    return *descriptionOrder_;
}

std::pair<CatalogManager::DescriptionOrder::const_iterator, CatalogManager::DescriptionOrder::const_iterator>
CatalogManager::descriptionRangeUnlocked(uint64_t first, uint64_t end) const {
    const auto& ordered = descriptionOrderUnlocked();
    const auto before = [](const auto& entry, uint64_t oid) { return entry.first < oid; };
    const auto start = std::lower_bound(ordered.begin(), ordered.end(), first, before);
    return {start, std::lower_bound(start, ordered.end(), end, before)};
}

void CatalogManager::setDescriptionUnlocked(Oid objoid, Oid classoid, int32_t objsubid,
                                            const std::string& description) {
    const auto [first, end] = descriptionRangeUnlocked(objoid, uint64_t{objoid} + 1);
    for (auto member = first; member != end; ++member) {
        auto& old = descriptions_[member->second];
        if (old.classoid == classoid && old.objsubid == objsubid) {
            if (old.description != description) {
                old.description = description;
                persistence_->reuse.descriptions.change();
            }
            return;
        }
    }
    auto& ordered = *descriptionOrder_;
    const auto inserted = ordered.emplace(end, objoid, descriptions_.size());
    try { descriptions_.push_back({objoid, classoid, objsubid, description}); }
    catch (...) { ordered.erase(inserted); throw; }
    persistence_->reuse.descriptions.change();
}

void CatalogManager::setDescription(Oid objoid, Oid classoid, int32_t objsubid,
                                    const std::string& description) {
    std::lock_guard<std::mutex> lock(mutex_);
    setDescriptionUnlocked(objoid, classoid, objsubid, description);
}

std::string CatalogManager::getDescription(Oid objoid, Oid classoid, int32_t objsubid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto [first, end] = descriptionRangeUnlocked(objoid, uint64_t{objoid} + 1);
    for (auto member = first; member != end; ++member) {
        const auto& d = descriptions_[member->second];
        if (d.classoid == classoid && d.objsubid == objsubid) {
            return d.description;
        }
    }
    return "";
}

std::optional<std::string> CatalogManager::description(Oid object, int32_t subobject,
    std::optional<std::string_view> catalogName) const {
    if (!object) return std::nullopt;
    std::lock_guard<std::mutex> lock(mutex_);
    std::optional<Oid> classOid;
    if (catalogName) {
        if (*catalogName == "pg_class") classOid = PgClassOid_Class;
        else if (*catalogName == "pg_namespace") classOid = PgClassOid_Namespace;
        else if (*catalogName == "pg_type") classOid = PgClassOid_Type;
        else if (*catalogName == "pg_proc") classOid = PgClassOid_Proc;
        else {
            const auto found = classByName_.find(classNameKey(11, std::string(*catalogName)));
            if (found == classByName_.end() || found->second >= classes_.size()) return std::nullopt;
            classOid = classes_[found->second].oid;
        }
    }
    const auto [first, end] = descriptionRangeUnlocked(object, uint64_t{object} + 1);
    for (auto member = first; member != end; ++member) {
        const auto& row = descriptions_[member->second];
        if (row.objsubid == subobject && (!classOid || row.classoid == *classOid)) return row.description;
    }
    return std::nullopt;
}

std::optional<std::string> CatalogManager::readDescription(const std::string& path, Oid object,
    int32_t subobject, std::optional<std::string_view> catalogName) {
    CatalogManager catalog(path, ReadOnlyTag{});
    return catalog.description(object, subobject, catalogName);
}

std::vector<PgDescriptionRow> CatalogManager::descriptionSnapshot(std::optional<Oid> object) const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!object) return descriptions_;
    const auto [first, end] = descriptionRangeUnlocked(*object, uint64_t{*object} + 1);
    std::vector<PgDescriptionRow> rows;
    rows.reserve(static_cast<size_t>(end - first));
    for (auto member = first; member != end; ++member) rows.push_back(descriptions_[member->second]);
    return rows;
}

std::vector<PgDescriptionRow> CatalogManager::readDescriptionSnapshot(const std::string& path,
    std::optional<Oid> object) {
    CatalogManager catalog(path, ReadOnlyTag{});
    return catalog.descriptionSnapshot(object);
}

size_t CatalogManager::scanDescriptionKeys(uint64_t first, uint64_t end,
                                           const DescriptionKeyVisitor& visit) const {
    if (first >= end) return 0;
    std::lock_guard<std::mutex> lock(mutex_);
    const auto offer = [&](const PgDescriptionRow& row) { visit(row.objoid, row.classoid, row.objsubid); };
    if (first == 0 && end > std::numeric_limits<Oid>::max()) {
        if (visit) for (const auto& row : descriptions_) offer(row);
        return descriptions_.size();
    }
    const auto [begin, finish] = descriptionRangeUnlocked(first, end);
    if (visit) for (auto member = begin; member != finish; ++member) offer(descriptions_[member->second]);
    return static_cast<size_t>(finish - begin);
}

size_t CatalogManager::readDescriptionKeys(const std::string& path, uint64_t first, uint64_t end,
                                           const DescriptionKeyVisitor& visit) {
    CatalogManager catalog(path, ReadOnlyTag{});
    return catalog.scanDescriptionKeys(first, end, visit);
}

bool CatalogManager::removeDescription(Oid objoid, Oid classoid, int32_t objsubid) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = std::remove_if(descriptions_.begin(), descriptions_.end(),
                             [objoid, classoid, objsubid](const PgDescriptionRow& d) {
                                 return d.objoid == objoid && d.classoid == classoid
                                        && d.objsubid == objsubid;
                             });
    if (it == descriptions_.end()) return false;
    descriptions_.erase(it, descriptions_.end());
    descriptionOrder_.reset();
    persistence_->reuse.descriptions.change();
    return true;
}

bool CatalogManager::setComment(const std::string& objType,
                                const std::string& qualifiedName,
                                const std::string& comment,
                                const std::vector<std::string>& searchPath) {
    QualifiedName qn;
    if (!parseQualifiedName(qualifiedName, qn)) return false;
    std::string type = toLowerString(objType);

    std::lock_guard<std::mutex> lock(mutex_);
    if (type == "schema") {
        auto it = nsByName_.find(qn.name);
        if (it == nsByName_.end()) return false;
        setDescriptionUnlocked(it->second, PgClassOid_Namespace, 0, comment);
        return true;
    }

    if (type == "type") {
        const PgTypeRow* t = nullptr;
        if (!qn.schema.empty()) {
            auto nsIt = nsByName_.find(qn.schema);
            if (nsIt == nsByName_.end()) return false;
            t = findTypeByNameUnlocked(qn.name, nsIt->second);
        } else {
            for (const auto& nsp : searchPath.empty() ? std::vector<std::string>{"public"} : searchPath) {
                auto nsIt = nsByName_.find(nsp);
                if (nsIt == nsByName_.end()) continue;
                t = findTypeByNameUnlocked(qn.name, nsIt->second);
                if (t) break;
            }
        }
        if (!t) return false;
        setDescriptionUnlocked(t->oid, PgClassOid_Type, 0, comment);
        return true;
    }

    if (type == "function" || type == "procedure") {
        const PgProcRow* p = nullptr;
        if (!qn.schema.empty()) {
            auto nsIt = nsByName_.find(qn.schema);
            if (nsIt == nsByName_.end()) return false;
            p = findProcByNameUnlocked(qn.name, nsIt->second);
        } else {
            for (const auto& nsp : searchPath.empty() ? std::vector<std::string>{"public"} : searchPath) {
                auto nsIt = nsByName_.find(nsp);
                if (nsIt == nsByName_.end()) continue;
                p = findProcByNameUnlocked(qn.name, nsIt->second);
                if (p) break;
            }
        }
        if (!p) return false;
        setDescriptionUnlocked(p->oid, PgClassOid_Proc, 0, comment);
        return true;
    }

    // TABLE / COLUMN / INDEX / VIEW / SEQUENCE 等不在 CatalogManager 中解析，
    // 由 StorageEngine 现有路径处理。
    return false;
}

// ============================================================================
// 依赖追踪：CASCADE / RESTRICT 删除计划
// ============================================================================

CatalogManager::DropPlan CatalogManager::planDropUnlocked(Oid classid, Oid objid,
                                                           DropBehavior behavior) const {
    return planDropUnlocked(std::vector<std::pair<Oid, Oid>>{{classid, objid}}, behavior);
}

CatalogManager::DropPlan CatalogManager::planDropUnlocked(
    const std::vector<std::pair<Oid, Oid>>& roots, DropBehavior behavior) const {
    DropPlan plan;
    for (const auto& root : roots) if (root.first == PgClassOid_Type) {
        const auto objid = root.second;
        const auto type = typeByOid_.find(objid);
        if (type != typeByOid_.end() && ownedArrayType(types_[type->second], types_, typeByOid_) &&
            std::find(roots.begin(), roots.end(), std::make_pair(PgClassOid_Type, types_[type->second].typelem)) == roots.end()) {
            plan.error = "cannot drop an automatic array type independently of its element type";
            return plan;
        }
    }

    // Establish automatic ownership before checking normal references. A
    // default may also refer to its own table; that normal edge must not
    // block deleting the table that already owns the default automatically.
    std::set<std::pair<Oid, Oid>> automatic(roots.begin(), roots.end());
    std::vector<std::pair<Oid, Oid>> pending = roots;
    while (!pending.empty()) {
        const auto object = pending.back(); pending.pop_back();
        for (const auto& d : findRefsUnlocked(object.first, object.second, -1)) {
            if (d.deptype != 'a' && d.deptype != 'i' && d.deptype != 'e') continue;
            const auto dependent = std::make_pair(d.classid, d.objid);
            if (automatic.insert(dependent).second) pending.push_back(dependent);
        }
    }
    std::vector<std::pair<Oid, Oid>> toDrop;       // 后序遍历结果
    std::set<std::pair<Oid, Oid>> visited;
    std::set<std::pair<Oid, Oid>> inStack;

    std::function<bool(Oid, Oid)> dfs = [&](Oid cid, Oid oid) -> bool {
        auto key = std::make_pair(cid, oid);
        if (visited.count(key)) return true;
        if (inStack.count(key)) return true; // 循环依赖理论上不应发生
        inStack.insert(key);

        if (cid == PgClassOid_Attrdef) {
            const auto definition = std::find_if(attrdefs_.begin(), attrdefs_.end(),
                [&](const auto& row) { return row.oid == oid; });
            if (definition == attrdefs_.end()) { plan.error = "attribute default object is missing"; return false; }
            for (const auto& a : attributes_) if (a.attrelid == definition->adrelid &&
                a.attnum == definition->adnum && a.attgenerated &&
                !automatic.count({PgClassOid_Class, definition->adrelid})) {
                plan.error = "cannot remove a generated expression without its owning column";
                return false;
            }
        }

        auto deps = findRefsUnlocked(cid, oid, -1);
        for (const auto& d : deps) {
            if (d.deptype == 'p') {
                plan.error = "cannot drop object because it is required by the database system";
                return false;
            }
            // Automatic and internal dependents are implementation details of
            // the referenced object.  They must follow it even for RESTRICT;
            // only independently created (normal/unknown) dependents require
            // the caller to request CASCADE.  Extension membership has the
            // same referenced-object behavior as an internal dependency.
            const bool dropsAutomatically =
                d.deptype == 'a' || d.deptype == 'i' || d.deptype == 'e';
            if (behavior == DropBehavior::Restrict && !dropsAutomatically &&
                !automatic.count({d.classid, d.objid})) {
                plan.error = "cannot drop object because other objects depend on it";
                return false;
            }
            if (!dfs(d.classid, d.objid)) return false;
        }

        inStack.erase(key);
        visited.insert(key);
        toDrop.push_back(key);
        return true;
    };

    for (const auto& root : roots) if (!dfs(root.first, root.second)) return plan;

    plan.objectsToDrop = std::move(toDrop);
    return plan;
}

CatalogManager::DropPlan CatalogManager::planDrop(Oid classid, Oid objid,
                                                   DropBehavior behavior) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return planDropUnlocked(classid, objid, behavior);
}

CatalogManager::DropPlan CatalogManager::planDrop(
    const std::vector<std::pair<Oid, Oid>>& roots, DropBehavior behavior) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return planDropUnlocked(roots, behavior);
}

bool CatalogManager::executeDropPlanUnlocked(const DropPlan& plan) {
    for (const auto& obj : plan.objectsToDrop) {
        Oid classid = obj.first;
        Oid objid = obj.second;
        bool ok = false;
        if (classid == PgClassOid_Namespace) {
            ok = dropNamespaceUnlocked(objid);
        } else if (classid == PgClassOid_Class) {
            ok = dropClassUnlocked(objid);
        } else if (classid == PgClassOid_Type) {
            ok = dropTypeUnlocked(objid);
        } else if (classid == PgClassOid_Proc) {
            ok = dropProcUnlocked(objid);
        } else if (classid == PgClassOid_Attrdef) {
            ok = dropAttrdefUnlocked(objid);
        }
        if (!ok) return false;
    }
    return true;
}

bool CatalogManager::dropObject(Oid classid, Oid objid, DropBehavior behavior,
                                std::string* error) {
    std::lock_guard<std::mutex> lock(mutex_);
    DropPlan plan = planDropUnlocked(classid, objid, behavior);
    if (!plan.ok()) {
        if (error) *error = plan.error;
        return false;
    }
    if (!executeDropPlanUnlocked(plan)) {
        if (error) *error = "drop execution failed";
        return false;
    }
    return true;
}

bool CatalogManager::applyDropPlan(const DropPlan& plan, std::string* error) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!plan.ok()) {
        if (error) *error = plan.error;
        return false;
    }
    if (!executeDropPlanUnlocked(plan)) {
        if (error) *error = "drop execution failed";
        return false;
    }
    return true;
}

// ============================================================================
// Bootstrap: 初始化标准 namespace / 类型
// ============================================================================

const std::vector<PgNamespaceRow>& CatalogManager::builtinNamespaceRows() {
    // Catalog reload can run from the global engine destructor. These
    // immutable declarations must outlive every catalog and engine owner.
    static const auto* rows=new const std::vector<PgNamespaceRow>{
        {11,"pg_catalog",10},{99,"pg_toast",10},{2200,"public",10}
    };
    return *rows;
}

void CatalogManager::bootstrapSystemNamespaces() {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto namespaceImage = persistence_->observed.find("namespace");
    // Public is an ordinary, droppable namespace. Initialize it only for a
    // new catalog, never over a loaded snapshot or an earlier bootstrap's
    // in-memory DROP/CREATE. Preserve the actual recreated namespace OID.
    const bool initializePublic = !persistence_->namespaceBootstrapApplied &&
        (namespaceImage==persistence_->observed.end() || !namespaceImage->second.exists);
    auto ensureNs = [&](Oid oid, const std::string& name, Oid owner) {
        if (nsByOid_.count(oid)) return;
        PgNamespaceRow row;
        row.oid = oid;
        row.nspname = name;
        row.nspowner = owner;
        size_t idx = namespaces_.size();
        persistence_->reuse.declarations.reset();
        namespaces_.push_back(row);
        nsByOid_[oid] = idx;
        nsByName_[name] = oid;
        invalidateNamespaceReads();
    };
    for(const auto& row:builtinNamespaceRows()) {
        if(row.nspname=="public" && (!initializePublic || nsByName_.count("public")))continue;
        ensureNs(row.oid,row.nspname,row.nspowner);
    }
    persistence_->namespaceBootstrapApplied = true;
}

namespace {
// Retain the exact previous declaration signature for a checked, mutable
// startup upgrade. Cold readers continue to expose their actual stored rows.
const std::vector<PgTypeRow>& legacyBuiltinTypeRows() {
    static const auto* rows=new const std::vector<PgTypeRow>([] {
    std::vector<PgTypeRow> types;
    std::unordered_map<Oid,size_t> typeByOid;
    auto ensureType = [&](Oid oid, const std::string& name, int16_t len,
                         char typtype, char category, Oid element = INVALID_OID) {
        if (typeByOid.count(oid)) return;
        PgTypeRow row;
        row.oid = oid;
        row.typname = name;
        row.typnamespace = 11; // pg_catalog
        row.typlen = len;
        row.typtype = typtype;
        row.typcategory = category;
        row.typelem = element;
        size_t idx = types.size();
        types.push_back(row);
        typeByOid[oid] = idx;
    };
    // PG 标准类型 OID（bootstrap 固定值）
    ensureType(16,    "bool",        1,   'b', 'B');
    ensureType(17,    "bytea",      -1,   'b', 'U');
    ensureType(18,    "char",        1,   'b', 'S');
    ensureType(19,    "name",       64,   'b', 'S');
    ensureType(20,    "int8",        8,   'b', 'N');
    ensureType(21,    "int2",        2,   'b', 'N');
    ensureType(23,    "int4",        4,   'b', 'N');
    ensureType(24,    "regproc",     4,   'b', 'N');
    ensureType(25,    "text",       -1,   'b', 'S');
    ensureType(26,    "oid",         4,   'b', 'N');
    ensureType(27,    "tid",         6,   'b', 'U');
    ensureType(28,    "xid",         4,   'b', 'U');
    ensureType(29,    "cid",         4,   'b', 'U');
    ensureType(30,    "oidvector",  -1,   'b', 'A');
    ensureType(114,   "json",       -1,   'b', 'U');
    ensureType(199,   "_json",      -1,   'b', 'A', 114);
    ensureType(142,   "xml",        -1,   'b', 'U');
    ensureType(143,   "_xml",       -1,   'b', 'A', 142);
    ensureType(600,   "point",      16,   'b', 'G');
    ensureType(601,   "lseg",       32,   'b', 'G');
    ensureType(602,   "path",       -1,   'b', 'G');
    ensureType(603,   "box",        32,   'b', 'G');
    ensureType(604,   "polygon",    -1,   'b', 'G');
    ensureType(628,   "line",       24,   'b', 'G');
    ensureType(629,   "_line",      -1,   'b', 'A');
    ensureType(718,   "circle",     24,   'b', 'G');
    ensureType(719,   "_circle",    -1,   'b', 'A');
    ensureType(1017,  "_point",     -1,   'b', 'A');
    ensureType(1018,  "_lseg",      -1,   'b', 'A');
    ensureType(1019,  "_path",      -1,   'b', 'A');
    ensureType(1020,  "_box",       -1,   'b', 'A');
    ensureType(1027,  "_polygon",   -1,   'b', 'A');
    ensureType(700,   "float4",      4,   'b', 'N');
    ensureType(701,   "float8",      8,   'b', 'N');
    // Genuine output-only array pseudo-type used by pg_statistic/pg_stats.
    // Its element declaration belongs to each actual array value, not pg_type.
    ensureType(2277,  "anyarray",   -1,   'p', 'P');
    types.at(typeByOid.at(2277)).typalign='d';
    types.at(typeByOid.at(2277)).typstorage='x';
    ensureType(705,   "unknown",    -2,   'p', 'X');
    auto& unknown = types.at(typeByOid.at(705));
    unknown.typowner = 10;
    unknown.typalign = 'c';
    unknown.typinput = 109;
    unknown.typoutput = 110;
    unknown.typreceive = 2416;
    unknown.typsend = 2417;
    ensureType(650,   "cidr",       -1,   'b', 'I');
    ensureType(651,   "_cidr",      -1,   'b', 'A');
    ensureType(774,   "macaddr8",    8,   'b', 'U');
    ensureType(775,   "_macaddr8",  -1,   'b', 'A');
    ensureType(790,   "money",       8,   'b', 'N');
    ensureType(791,   "_money",     -1,   'b', 'A');
    ensureType(829,   "macaddr",     6,   'b', 'U');
    ensureType(869,   "inet",       -1,   'b', 'I');
    ensureType(1040,  "_macaddr",   -1,   'b', 'A');
    ensureType(1041,  "_inet",      -1,   'b', 'A');
    ensureType(1042,  "bpchar",     -1,   'b', 'S');
    ensureType(1043,  "varchar",    -1,   'b', 'S');
    ensureType(1082,  "date",        4,   'b', 'D');
    ensureType(1083,  "time",        8,   'b', 'D');
    ensureType(1114,  "timestamp",   8,   'b', 'D');
    ensureType(1184,  "timestamptz", 8,   'b', 'D');
    ensureType(1186,  "interval",   16,   'b', 'D');
    ensureType(1266,  "timetz",     12,   'b', 'D');
    ensureType(1270,  "_timetz",    -1,   'b', 'A', 1266);
    ensureType(1560,  "bit",        -1,   'b', 'V');
    ensureType(1561,  "_bit",       -1,   'b', 'A');
    ensureType(1562,  "varbit",     -1,   'b', 'V');
    ensureType(1563,  "_varbit",    -1,   'b', 'A');
    ensureType(1700,  "numeric",    -1,   'b', 'N');
    ensureType(2206,  "regtype",     4,   'b', 'N');
    ensureType(2249,  "record",     -1,   'p', 'P');
    ensureType(2278,  "void",        4,   'p', 'P');
    types.at(typeByOid.at(2278)).typbyval = true;
    ensureType(2287,  "_record",    -1,   'p', 'P', 2249);
    types.at(typeByOid.at(2249)).typarray = 2287;
    for (Oid oid : {2249U,2287U}) {
        auto& record = types.at(typeByOid.at(oid));
        record.typbyval = false;
        record.typalign = 'd';
        record.typstorage = 'x';
    }
    types.at(typeByOid.at(2206)).typbyval=true;
    types.at(typeByOid.at(2206)).typalign='i';
    types.at(typeByOid.at(2206)).typstorage='p';
    for(const auto& identity:std::vector<std::pair<Oid,std::string>>{
        {2205,"regclass"},{4089,"regnamespace"},{4096,"regrole"}}) {
        ensureType(identity.first,identity.second,4,'b','N');
        types.at(typeByOid.at(identity.first)).typbyval=true;
    }
    ensureType(2950,  "uuid",       16,   'b', 'U');
    ensureType(2951,  "_uuid",      -1,   'b', 'A');
    ensureType(3614,  "tsvector",   -1,   'b', 'U');
    ensureType(3615,  "tsquery",    -1,   'b', 'U');
    types.at(typeByOid.at(3614)).typstorage='x';
    ensureType(3802,  "jsonb",      -1,   'b', 'U');
    // Existing range codecs must have real physical catalog identities too.
    // Scalar/array OIDs and alignment follow PostgreSQL's pg_type bootstrap.
    ensureType(3904,  "int4range",  -1,   'r', 'R');
    ensureType(3906,  "numrange",   -1,   'r', 'R');
    ensureType(3908,  "tsrange",    -1,   'r', 'R');
    ensureType(3910,  "tstzrange",  -1,   'r', 'R');
    ensureType(3912,  "daterange",  -1,   'r', 'R');
    ensureType(3926,  "int8range",  -1,   'r', 'R');
    // Genuine builtin array rows and reciprocal element links. Existing
    // installations can lack rows or retain old zero element/backlink fields.
    struct BuiltinArray {Oid oid;const char* name;Oid element;};
    static const BuiltinArray arrays[]={
        {1000,"_bool",16},
        {1001,"_bytea",17},
        {1002,"_char",18},
        {1003,"_name",19},
        {1005,"_int2",21},
        {1007,"_int4",23},
        {1009,"_text",25},
        {1014,"_bpchar",1042},
        {1015,"_varchar",1043},
        {1016,"_int8",20},
        {1017,"_point",600},
        {1018,"_lseg",601},
        {1019,"_path",602},
        {1020,"_box",603},
        {1021,"_float4",700},
        {1022,"_float8",701},
        {1027,"_polygon",604},
        {1028,"_oid",26},
        {629,"_line",628},
        {719,"_circle",718},
        {1040,"_macaddr",829},
        {1041,"_inet",869},
        {651,"_cidr",650},
        {775,"_macaddr8",774},
        {791,"_money",790},
        {1182,"_date",1082},
        {1183,"_time",1083},
        {1115,"_timestamp",1114},
        {1185,"_timestamptz",1184},
        {1187,"_interval",1186},
        {1270,"_timetz",1266},
        {1561,"_bit",1560},
        {1563,"_varbit",1562},
        {1231,"_numeric",1700},
        {2951,"_uuid",2950},
        {3643,"_tsvector",3614},
        {3645,"_tsquery",3615},
        {199,"_json",114},
        {3807,"_jsonb",3802},
        {143,"_xml",142},
        {2211,"_regtype",2206},
        {2210,"_regclass",2205},
        {4090,"_regnamespace",4089},
        {4097,"_regrole",4096},
        {3905,"_int4range",3904},
        {3907,"_numrange",3906},
        {3909,"_tsrange",3908},
        {3911,"_tstzrange",3910},
        {3913,"_daterange",3912},
        {3927,"_int8range",3926},
    };
    for(const auto& array:arrays)ensureType(array.oid,array.name,-1,'b','A',array.element);
    types.at(typeByOid.at(2211)).typstorage='x';
    for(Oid oid:{3643U,3645U})types.at(typeByOid.at(oid)).typstorage='x';
    for(Oid oid:{2210U,4090U,4097U})types.at(typeByOid.at(oid)).typstorage='x';
    for(const auto& array:arrays) {
        auto& row=types[typeByOid.at(array.oid)];
        auto& element=types[typeByOid.at(array.element)];
        if(row.typnamespace==11 && row.typname==array.name && row.typcategory=='A' &&
           element.typnamespace==11 && element.typname==std::string(array.name+1)) {
            row.typelem=array.element;
            element.typarray=array.oid;
            if(element.typtype=='r') {
                element.typalign=(element.oid==3908 || element.oid==3910 ||
                                  element.oid==3926)?'d':'i';
                element.typstorage='x';
                row.typalign=element.typalign;
                row.typstorage='x';
            }
        }
    }
    return types;
    }());
    return *rows;
}
} // namespace

const std::vector<PgTypeRow>& CatalogManager::builtinTypeRows() {
    static const auto* rows=new const std::vector<PgTypeRow>([] {
        auto result=legacyBuiltinTypeRows();
        for(const auto& property:builtin_type_properties::properties) {
            const auto row=std::find_if(result.begin(),result.end(),[&](const auto& t){return t.oid==property.oid;});
            if(row==result.end() || row->typname!=property.name || row->typlen!=property.size)
                throw DbError("XX001","conflicting builtin physical declaration");
            row->typbyval=property.byval;row->typalign=property.align;
            row->typstorage=property.storage;row->typcollation=property.collation;
        }
        PgTypeRow trigger;
        trigger.oid = PgTypeOid_Trigger;
        trigger.typname = "trigger";
        trigger.typnamespace = 11;
        trigger.typowner = 10;
        trigger.typlen = 4;
        trigger.typbyval = true;
        trigger.typtype = 'p';
        trigger.typcategory = 'P';
        result.push_back(std::move(trigger));
        PgTypeRow lsn;
        lsn.oid = pg_lsn::oid;
        lsn.typname = "pg_lsn";
        lsn.typnamespace = 11;
        lsn.typlen = 8;
        lsn.typbyval = true;
        lsn.typtype = 'b';
        lsn.typcategory = 'U';
        lsn.typalign = 'd';
        lsn.typarray = 3221;
        result.push_back(std::move(lsn));
        PgTypeRow positions;
        positions.oid = 3221;
        positions.typname = "_pg_lsn";
        positions.typnamespace = 11;
        positions.typlen = -1;
        positions.typtype = 'b';
        positions.typcategory = 'A';
        positions.typelem = pg_lsn::oid;
        positions.typalign = 'd';
        positions.typstorage = 'x';
        result.push_back(std::move(positions));
        return result;
    }());
    return *rows;
}

bool CatalogManager::bootstrapBuiltinTypeProperties(bool requireCurrent) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto replacementTypes=types_;auto replacementAttributes=attributes_;bool changed=false;
    const auto& definitions=builtinTypeRows();const auto& legacy=legacyBuiltinTypeRows();
    for(const auto& definition:definitions) {
        const auto index=typeByOid_.find(definition.oid);
        const auto old=std::find_if(legacy.begin(),legacy.end(),[&](const auto& t){return t.oid==definition.oid;});
        // A new builtin has no pre-upgrade row. The system type bootstrap
        // publishes its current declaration after verifying existing rows.
        if(index==typeByOid_.end() && old==legacy.end())continue;
        if(index==typeByOid_.end())throw DbError("XX001","missing builtin physical declaration");
        auto& actual=replacementTypes[index->second];
        if(actual.typnamespace!=11 || actual.typname!=definition.typname || actual.typlen!=definition.typlen ||
           actual.typtype!=definition.typtype || !actual.typisdefined)
            throw DbError("XX001","conflicting builtin type identity during physical upgrade");
        const bool current=builtin_type_properties::equal(actual,definition);
        if(!current && (requireCurrent || old==legacy.end() || !builtin_type_properties::equal(actual,*old)))
            throw DbError("XX001","unrecognized builtin type physical metadata");
        if(!current){builtin_type_properties::copy(actual,definition);changed=true;}
    }
    if(!requireCurrent)for(auto& a:replacementAttributes) {
        if(a.attisdropped)continue;
        const auto type=std::find_if(definitions.begin(),definitions.end(),[&](const auto& t){return t.oid==a.atttypid;});
        if(type==definitions.end())continue;
        // Historical arrays carrying an element OID need a separate schema
        // and dependency migration. Do not silently reinterpret that image.
        if(a.attndims>0 && type->typcategory!='A')continue;
        const auto old=std::find_if(legacy.begin(),legacy.end(),[&](const auto& t){return t.oid==a.atttypid;});
        const bool previous=old!=legacy.end() && a.attbyval==old->typbyval && a.attalign==old->typalign &&
            a.attstorage==old->typstorage && a.attcollation==old->typcollation;
        const bool oldColumnWriter=a.attnum>0 && !a.attbyval && a.attalign=='i' &&
            !a.attcollation && (a.attstorage=='p' || a.attstorage=='x');
        const bool current=a.attbyval==type->typbyval && a.attalign==type->typalign &&
            a.attstorage==type->typstorage && a.attcollation==type->typcollation;
        if(current || (!previous && !oldColumnWriter))continue;
        a.attbyval=type->typbyval;a.attalign=type->typalign;
        a.attstorage=type->typstorage;a.attcollation=type->typcollation;changed=true;
    }
    // No in-memory edit escapes until the complete staged image validates.
    if(systemAttributesMaterialized_)system_attributes::validateAll(classes_,replacementAttributes,replacementTypes);
    types_.swap(replacementTypes);attributes_.swap(replacementAttributes);
    if (changed) {
        persistence_->reuse.attributes.change();
        persistence_->reuse.types.change();
    }
    return changed;
}

bool CatalogManager::bootstrapPhysicalArrayAttributes(
    const std::vector<PhysicalArrayAttribute>& fields, bool requireCurrent) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (fields.empty()) return false;
    auto attributes = attributes_;
    auto dependencies = depends_;
    const auto& definitions = builtinTypeRows();
    std::set<std::pair<Oid, int16_t>> seen;
    bool changed = false;
    for (const auto& field : fields) {
        if (field.number <= 0 || !seen.emplace(field.relation, field.number).second)
            throw DbError("XX001", "duplicate physical array attribute witness");
        const auto relation = std::find_if(classes_.begin(), classes_.end(),
            [&](const auto& row) { return row.oid == field.relation; });
        if (relation == classes_.end() || field.number > relation->relnatts || relation->relnamespace == 11 ||
            (relation->relkind != 'r' && relation->relkind != 'p'))
            throw DbError("XX001", "physical array has no owning table");
        const auto definition = std::find_if(definitions.begin(), definitions.end(),
            [&](const auto& row) { return row.oid == field.elementType; });
        if (definition == definitions.end() || !definition->typarray ||
            definition->typcategory == 'A')
            throw DbError("XX001", "physical array has no builtin element declaration");
        const auto elementIndex = typeByOid_.find(definition->oid);
        const auto arrayIndex = typeByOid_.find(definition->typarray);
        if (elementIndex == typeByOid_.end() || arrayIndex == typeByOid_.end())
            throw DbError("XX001", "physical array has no actual builtin type pair");
        const auto& element = types_[elementIndex->second];
        const auto& array = types_[arrayIndex->second];
        const auto arrayDefinition = std::find_if(definitions.begin(), definitions.end(),
            [&](const auto& row) { return row.oid == definition->typarray; });
        if (arrayDefinition == definitions.end() || element.typnamespace != 11 ||
            element.typname != definition->typname || element.typtype != definition->typtype ||
            !element.typisdefined || element.typarray != array.oid ||
            array.typnamespace != 11 || array.typname != arrayDefinition->typname ||
            array.typtype != 'b' || array.typcategory != 'A' || !array.typisdefined ||
            array.typelem != element.oid || array.typlen != -1 || array.typbyval ||
            !builtin_type_properties::equal(array, *arrayDefinition))
            throw DbError("XX001", "conflicting physical array type identity");
        auto attribute = std::find_if(attributes.begin(), attributes.end(),
            [&](const auto& row) { return row.attrelid == field.relation && row.attnum == field.number; });
        if (attribute == attributes.end() || attribute->attname != field.name ||
            attribute->attisdropped || attribute->attndims <= 0 || attribute->attlen != -1 ||
            (attribute->atttypid != element.oid && attribute->atttypid != array.oid) ||
            attribute->attbyval ||
            std::string("pxem").find(attribute->attstorage) == std::string::npos)
            throw DbError("XX001", "conflicting physical array attribute");
        if (attribute->atttypid == element.oid) {
            if (requireCurrent || (attribute->attalign != 'i' && attribute->attalign != element.typalign))
                throw DbError("XX001", "legacy physical array attribute in published generation");
            attribute->atttypid = array.oid;
            attribute->attalign = array.typalign;
            if (attribute->attstorage == 'p' || attribute->attstorage == 'x')
                attribute->attstorage = array.typstorage;
            if (!attribute->attcollation && field.useDefaultCollation)
                attribute->attcollation = array.typcollation;
            changed = true;
        } else if (attribute->attalign != array.typalign) {
            throw DbError("XX001", "conflicting physical array alignment");
        }
        size_t typeEdges = 0;
        for (auto& edge : dependencies) {
            if (edge.classid != PgClassOid_Class || edge.objid != field.relation ||
                edge.objsubid != field.number || edge.refclassid != PgClassOid_Type ||
                (edge.refobjid != element.oid && edge.refobjid != array.oid))
                continue;
            if (++typeEdges > 1 || edge.refobjsubid != 0 || edge.deptype != 'n')
                throw DbError("XX001", "conflicting physical array type dependency");
            if (edge.refobjid == element.oid) {
                if (requireCurrent)
                    throw DbError("XX001", "legacy physical array dependency in published generation");
                edge.refobjid = array.oid;
                changed = true;
            }
        }
        // Builtins are pinned in PostgreSQL: absence of a type edge is valid.
        // Retarget an existing edge, but never manufacture a missing one.
    }
    if (systemAttributesMaterialized_)
        system_attributes::validateAll(classes_, attributes, types_);
    attributes_.swap(attributes);
    if (changed) persistence_->reuse.attributes.change();
    depends_.swap(dependencies);
    if (changed) persistence_->reuse.dependencies.change();
    return changed;
}

bool CatalogManager::bootstrapSystemCatalogCollations(bool requireCurrent) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto fields=system_catalog_collation::inspect(classes_,attributes_,types_,requireCurrent,!requireCurrent);
    // Inspect every existing declaration before changing any actual row.
    bool changed=false;
    for(const auto index:fields)if(attributes_[index].attcollation!=950) {
        attributes_[index].attcollation=950;changed=true;
    }
    if (changed) persistence_->reuse.attributes.change();
    return changed;
}

void CatalogManager::bootstrapSystemTypes() {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto& definitions=builtinTypeRows();
    // A warm checkout normally verifies existing rows. Only invalidate
    // saved images before an actual edit, including partial upgrades.
    for(const auto& definition:definitions) {
        if(typeByOid_.count(definition.oid))continue;
        persistence_->reuse.types.change();
        typeByOid_[definition.oid]=types_.size();
        auto row=definition;
        // A scalar backlink is published only after the corresponding actual
        // array identity passes the same upgrade guard as existing catalogs.
        row.typarray=INVALID_OID;
        types_.push_back(std::move(row));
    }
    // Upgrade existing installations only when both actual identities match.
    // Fresh and cold consumers use the same definitions; no alias registry
    // determines whether a physical catalog type exists.
    for(const auto& definition:definitions) {
        if(!definition.typelem)continue;
        const auto elementIndex=typeByOid_.find(definition.typelem);
        if(elementIndex==typeByOid_.end())continue;
        const auto expectedElement=std::find_if(definitions.begin(),definitions.end(),
            [&](const PgTypeRow& row){return row.oid==definition.typelem;});
        if(expectedElement==definitions.end() || expectedElement->typarray != definition.oid)continue;
        auto& row=types_[typeByOid_.at(definition.oid)];
        auto& element=types_[elementIndex->second];
        if(row.typnamespace==definition.typnamespace && row.typname==definition.typname &&
           row.typcategory==definition.typcategory && row.typtype==definition.typtype &&
           element.typnamespace==expectedElement->typnamespace &&
           element.typname==expectedElement->typname &&
           (row.typelem!=definition.typelem || element.typarray!=definition.oid)) {
            persistence_->reuse.types.change();
            row.typelem=definition.typelem;
            element.typarray=definition.oid;
        }
    }
    upgradeLegacyAttributeLengths(attributes_, types_, typeByOid_, &persistence_->reuse.attributes);
    ensureAutomaticArrays(types_, typeByOid_, depends_, oidGen_.get(), persistence_->reuse);
}

// ============================================================================
// OID 分配
// ============================================================================

bool CatalogManager::finishOidBootstrap() {
    std::lock_guard<std::mutex> lock(mutex_);
    oidGen_->advanceToAtLeast(OidGenerator::kFirstNormalOid);
    bool upgraded = false;
    for (auto& relation : classes_) {
        if (relation.relkind != 'r' || relation.relpersistence == 't' ||
            relation.relnamespace == 11 || relation.relnamespace == 99 ||
            !relation.relnamespace || relation.reltype) continue;
        // Old versions allowed unrelated types and tables with identical
        // names. Preserve both rather than taking over an unrelated type.
        const auto* existing = findTypeByNameUnlocked(relation.relname, relation.relnamespace);
        if (existing && !ownedArrayType(*existing, types_, typeByOid_)) continue;
        attachTableTypeUnlocked(relation);
        upgraded = true;
    }
    for (auto& table : classes_) {
        if (table.relkind == 'r' && table.relam == toast_catalog::heapOid &&
            table.relnamespace != 11 && table.relnamespace != toast_catalog::namespaceOid &&
            table.relpersistence != 't' && !table.relfilenode) {
            table.relfilenode = table.oid;
            persistence_->reuse.relations.change();
            upgraded = true;
        }
    }
    // Group legacy declarations once. Creating a class can relocate classes_
    // and append columns, so retain only OIDs while installing new rows.
    std::unordered_map<Oid, toast_catalog::TupleSize> sizes;
    for (const auto& relation : classes_)
        if (toast_catalog::candidate(relation)) sizes.try_emplace(relation.oid);
    if (!sizes.empty()) {
        for (const auto& field : attributes_) {
            const auto it = sizes.find(field.attrelid);
            if (it != sizes.end()) it->second.add(field);
        }
        const auto existing = classes_.size();
        for (size_t i = 0; i < existing; ++i) {
            const auto it = sizes.find(classes_[i].oid);
            if (it != sizes.end() && it->second.needed(classes_[i].relnatts)) {
                attachToastRelationUnlocked(it->first);
                upgraded = true;
            }
        }
    }
    return upgraded;
}

Oid CatalogManager::allocateOid() {
    return oidGen_->allocate();
}

// ============================================================================
// 持久化 / 加载
// ============================================================================

std::string CatalogManager::catalogFilePath(const std::string& tablename) const {
    return dbPath_ + "/pg_" + tablename + ".cat";
}

void CatalogManager::reconcileForeignKeyIdentities(Oid relation, const ForeignKeyReferences& references,
    const std::optional<std::pair<std::string, std::string>>& rename) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!findClassUnlocked(relation)) throw DbError("XX001", "foreign key owner has no catalog relation");
    const auto start = foreignKeys_.lower_bound({relation, {}});
    const auto end = std::find_if(start, foreignKeys_.end(), [&](const auto& row) { return row.first.first != relation; });
    ForeignKeyIdentities replacement;
    for (const auto& [name, target] : references) {
        if (name.empty() || name.find('\0') != std::string::npos || !findClassUnlocked(target))
            throw DbError("XX001", "foreign key has an invalid name or target relation");
        const auto old = foreignKeys_.find({relation, rename && rename->second == name ? rename->first : name});
        const auto oid = old != foreignKeys_.end() && old->second.referenced == target
            ? old->second.oid : oidGen_->allocate();
        replacement.emplace(std::make_pair(relation, name), ForeignKeyIdentity{oid, target});
    }
    foreignKeys_.erase(start, end);
    foreignKeys_.merge(replacement);
}

void CatalogManager::reconcileUniqueKeyIdentities(Oid relation,
    const std::map<std::string, int16_t>& definitions,
    const std::optional<std::pair<std::string, std::string>>& rename) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!findClassUnlocked(relation)) throw DbError("XX001", "unique key owner has no catalog relation");
    const auto start = uniqueKeys_.lower_bound({relation, {}});
    const auto end = std::find_if(start, uniqueKeys_.end(), [&](const auto& row) { return row.first.first != relation; });
    UniqueKeyIdentities replacement;
    for (const auto& [name, attribute] : definitions) {
        if (name.empty() || name.find('\0') != std::string::npos || attribute < 0)
            throw DbError("XX001", "invalid unique constraint definition");
        const auto old = uniqueKeys_.find({relation, rename && rename->second == name ? rename->first : name});
        // A renamed inline key is persisted as an explicitly named table
        // constraint. Its attribute marker changes but the key is the same.
        const bool promoted = rename && rename->second == name && !attribute &&
            old != uniqueKeys_.end() && old->second.inlineAttribute > 0;
        const auto oid = old != uniqueKeys_.end() && (old->second.inlineAttribute == attribute || promoted)
            ? old->second.oid : oidGen_->allocate();
        replacement.emplace(std::make_pair(relation, name), UniqueKeyIdentity{oid, attribute});
    }
    uniqueKeys_.erase(start, end);
    uniqueKeys_.merge(replacement);
}

void CatalogManager::ensurePrimaryKeyIdentity(Oid relation, Oid index) {
    std::lock_guard<std::mutex> lock(mutex_);
    ensurePrimaryKeyIdentityUnlocked(relation, index);
}

void CatalogManager::ensurePrimaryKeyIdentityUnlocked(Oid relation, Oid index) {
    const auto* owner = findClassUnlocked(relation);
    const auto* backing = findClassUnlocked(index);
    if (!owner || owner->relkind != 'r' || !backing || backing->relkind != 'i' ||
        owner->relnamespace != backing->relnamespace)
        throw DbError("XX001", "invalid primary key constraint owner or index");
    const auto found = primaryKeys_.find(relation);
    if (found == primaryKeys_.end()) {
        primaryKeys_.emplace(relation, PrimaryKeyIdentity{oidGen_->allocate(), index});
    } else if (found->second.index != index) {
        throw DbError("XX001", "primary key constraint has a different supporting index");
    }
}

void CatalogManager::initializePrimaryKeyIdentities() {
    std::lock_guard<std::mutex> lock(mutex_);
    for (const auto& edge : depends_) {
        if (edge.classid != PgClassOid_Class || edge.refclassid != PgClassOid_Class ||
            edge.objsubid || edge.refobjsubid || edge.deptype != 'i') continue;
        const auto* index = findClassUnlocked(edge.objid);
        if (index && index->relkind == 'i') ensurePrimaryKeyIdentityUnlocked(edge.refobjid, edge.objid);
    }
}

CatalogManager::ConstraintIdentities CatalogManager::constraintIdentities(std::optional<Oid> relation,
    std::optional<Oid> referenced, std::optional<Oid> constraint) const {
    std::lock_guard<std::mutex> lock(mutex_);
    ConstraintIdentities result;
    auto foreign = relation ? foreignKeys_.lower_bound({*relation, {}}) : foreignKeys_.begin();
    for (; foreign != foreignKeys_.end() && (!relation || foreign->first.first == *relation); ++foreign) {
        const auto& key = foreign->second;
        if ((referenced && key.referenced != *referenced) || (constraint && key.oid != *constraint)) continue;
        result.foreign.insert(*foreign);
        const auto primary = primaryKeys_.find(key.referenced);
        if (primary != primaryKeys_.end())
            result.referencedPrimaryIndexes.emplace(key.referenced, primary->second.index);
    }
    if (referenced && *referenced != INVALID_OID) return result;
    auto unique = relation ? uniqueKeys_.lower_bound({*relation, {}}) : uniqueKeys_.begin();
    for (; unique != uniqueKeys_.end() && (!relation || unique->first.first == *relation); ++unique)
        if (!constraint || unique->second.oid == *constraint) result.unique.insert(*unique);
    auto primary = relation ? primaryKeys_.lower_bound(*relation) : primaryKeys_.begin();
    for (; primary != primaryKeys_.end() && (!relation || primary->first == *relation); ++primary)
        if (!constraint || primary->second.oid == *constraint) result.primary.insert(*primary);
    return result;
}

CatalogManager::ConstraintIdentities CatalogManager::readConstraintIdentities(const std::string& path,
    std::optional<Oid> relation, std::optional<Oid> referenced, std::optional<Oid> constraint) {
    CatalogManager catalog(path, ReadOnlyTag{});
    return catalog.constraintIdentities(relation, referenced, constraint);
}

CatalogImageSet CatalogManager::serializeAllLocked(WriteScope scope) const {
    CatalogImageSet result;
    auto& images = result.files;
    auto persist = [&](const char* name,
                       const std::function<void(std::ostream&)>& writer) {
        if (persistence_->reuse.loadingParsedDeclarations) {
            const auto& files = persistence_->publication->parsed->files;
            const auto parsed = files.find(name);
            if (parsed != files.end()) {
                images.emplace(name, parsed->second.image);
                return;
            }
        }
        const auto* reusable = persistence_->reuse.find(name);
        if (reusable && reusable->state == CatalogImageReuse::Saved) {
            images.emplace(name, persistence_->baseline.at(name));
            return;
        }
        std::ostringstream image;
        // A failed buffer allocation must not turn a partial image into a
        // successful catalog snapshot or a file eligible for publication.
        image.exceptions(std::ios::badbit | std::ios::failbit);
        writer(image);
        images.emplace(name, image.str());
    };

    const auto memberships = [&] {
        persist("authmembers", [&](std::ostream& out) {
            for (const auto& r : authMembers_) {
                writeOid(out, r.oid); out << ',';
                writeOid(out, r.roleid); out << ',';
                writeOid(out, r.member); out << ',';
                writeOid(out, r.grantor); out << ',';
                out << (r.admin_option ? 't' : 'f');
                out << '\n';
            }
        });
    };
    if (scope == WriteScope::Memberships) {
        memberships();
        return result;
    }

    if (scope == WriteScope::All || scope == WriteScope::Descriptions) {
        persist("description", [&](std::ostream& out) {
            for (const auto& row : descriptions_) {
                writeOid(out, row.objoid); out << ',';
                writeOid(out, row.classoid); out << ',';
                out << row.objsubid << ',';
                writeString(out, row.description);
                out << '\n';
            }
        });
        if (scope == WriteScope::Descriptions) return result;
    }

    // pg_namespace
    if (scope == WriteScope::All || scope == WriteScope::Namespaces) {
        persist("namespace", [&](std::ostream& out) {
            for (const auto& r : namespaces_) {
                writeOid(out, r.oid); out << ',';
                writeString(out, r.nspname); out << ',';
                writeOid(out, r.nspowner); out << '\n';
            }
        });
        if (scope == WriteScope::Namespaces) return result;
    }

    const auto persistDependencies = [&] {
        // pg_depend
        persist("depend", [&](std::ostream& out) {
            for (const auto& r : depends_) {
                writeOid(out, r.classid); out << ',';
                writeOid(out, r.objid); out << ',';
                out << r.objsubid << ',';
                writeOid(out, r.refclassid); out << ',';
                writeOid(out, r.refobjid); out << ',';
                out << r.refobjsubid << ',';
                out << r.deptype;
                out << '\n';
            }
        });
    };
    const auto persistAttrdefs = [&] {
        // Defaults retain executable bound SQL separately from the optional
        // PostgreSQL node encoding. Hex fields preserve all original bytes.
        persist("attrdef", [&](std::ostream& out) {
            for (const auto& row : attrdefs_)
                out << "A1," << row.oid << ',' << row.adrelid << ',' << row.adnum
                    << ",X" << hexEncode(row.expression) << ",X" << hexEncode(row.adbin) << '\n';
        });
    };

    if (scope == WriteScope::All || scope == WriteScope::Attributes ||
        scope == WriteScope::ColumnDefinitions) {
        // pg_attribute
        persist("attribute", [&](std::ostream& out) {
            for (const auto& r : attributes_) {
                writeOid(out, r.attrelid); out << ',';
                writeString(out, r.attname); out << ',';
                writeOid(out, r.atttypid); out << ',';
                out << r.attnum << ',';
                out << r.attlen << ',';
                out << r.atttypmod << ',';
                out << (r.attnotnull ? 't' : 'f') << ',';
                out << (r.atthasdef ? 't' : 'f') << ',';
                out << r.attstorage << ',';
                out << r.attalign;
                // Keep the original prefix readable by older catalogs and append
                // every PgAttributeRow field that was historically omitted.
                // Character flags are encoded numerically because their unset
                // representation is NUL, which is unsafe in the text format.
                out << ',' << r.attstattarget;
                out << ',' << r.attndims;
                out << ',' << r.attcacheoff;
                out << ',' << (r.attbyval ? 't' : 'f');
                out << ',' << static_cast<unsigned int>(
                    static_cast<unsigned char>(r.attidentity));
                out << ',' << static_cast<unsigned int>(
                    static_cast<unsigned char>(r.attgenerated));
                out << ',' << (r.attisdropped ? 't' : 'f');
                out << ',' << (r.attislocal ? 't' : 'f');
                out << ',' << r.attinhcount;
                out << ',' << r.attcollation;
                out << '\n';
            }
        });
        if (scope == WriteScope::Attributes) return result;
        if (scope == WriteScope::ColumnDefinitions) {
            persistAttrdefs();
            persistDependencies();
            return result;
        }
    }

    // pg_class
    persist("class", [&](std::ostream& out) {
        for (const auto& r : classes_) {
            writeOid(out, r.oid); out << ',';
            writeString(out, r.relname); out << ',';
            writeOid(out, r.relnamespace); out << ',';
            writeOid(out, r.reltype); out << ',';
            writeOid(out, r.relowner); out << ',';
            writeOid(out, r.relam); out << ',';
            writeOid(out, r.relfilenode); out << ',';
            out << r.relkind << ',';
            out << r.relnatts << ',';
            out << (r.relhasindex ? 't' : 'f') << ',';
            out << (r.relpersistence) << ',';
            out << (r.relisshared ? 't' : 'f');
            // Optional extension fields follow the legacy prefix so current
            // readers can still load old rows and old readers can ignore the
            // new tail.
            out << ',' << r.reloftype;
            out << ',' << r.reltablespace;
            out << ',' << r.relpages;
            out << ',' << std::setprecision(
                std::numeric_limits<float>::max_digits10) << r.reltuples;
            out << ',' << r.relallvisible;
            out << ',' << r.reltoastrelid;
            out << ',' << r.relchecks;
            out << ',' << (r.relhasrules ? 't' : 'f');
            out << ',' << (r.relhastriggers ? 't' : 'f');
            out << ',' << (r.relhassubclass ? 't' : 'f');
            out << ',' << (r.relrowsecurity ? 't' : 'f');
            out << ',' << (r.relforcerowsecurity ? 't' : 'f');
            out << ',' << (r.relispopulated ? 't' : 'f');
            out << ',' << r.relreplident;
            out << ',' << (r.relispartition ? 't' : 'f');
            out << ',' << r.relrewrite;
            out << ',' << r.relfrozenxid;
            out << ',' << r.relminmxid;
            out << '\n';
        }
    });

    if (scope == WriteScope::Relations) return result;

    persistDependencies();
    if (scope == WriteScope::RelationsAndDependencies) return result;

    // pg_type
    persist("type", [&](std::ostream& out) {
        for (const auto& r : types_) {
            writeOid(out, r.oid); out << ',';
            writeString(out, r.typname); out << ',';
            writeOid(out, r.typnamespace); out << ',';
            out << r.typlen << ',';
            out << r.typtype << ',';
            out << r.typcategory << ',';
            writeOid(out, r.typelem); out << ',';
            writeOid(out, r.typarray);
            // Preserve the complete owned type descriptor, not only identity
            // and domain fields. Older eight-field and D2 rows remain readable.
            out << ",D3," << r.typbasetype << ',' << (r.typnotnull ? 1 : 0)
                << ',' << r.typtypmod << ',' << r.typndims
                << ',' << r.typowner << ',' << (r.typbyval ? 1 : 0)
                << ',' << (r.typispreferred ? 1 : 0) << ',' << (r.typisdefined ? 1 : 0)
                << ',' << static_cast<unsigned int>(static_cast<unsigned char>(r.typdelim))
                << ',' << r.typrelid << ',' << r.typinput << ',' << r.typoutput
                << ',' << r.typreceive << ',' << r.typsend << ',' << r.typmodin
                << ',' << r.typmodout << ',' << r.typanalyze << ',' << r.typalign
                << ',' << r.typstorage << ',' << r.typcollation;
            out << '\n';
        }
    });

    // pg_enum. Labels are hex encoded because PostgreSQL enum labels may
    // contain commas, quotes, backslashes, and newlines while this bootstrap
    // catalog is still line-oriented.
    persist("enum", [&](std::ostream& out) {
        for (const auto& r : enums_) {
            writeOid(out, r.oid); out << ',';
            writeOid(out, r.enumtypid); out << ',';
            out << std::setprecision(
                std::numeric_limits<float>::max_digits10)
                << r.enumsortorder << ',' << hexEncode(r.enumlabel) << '\n';
        }
    });

    // pg_proc
    persist("proc", [&](std::ostream& out) {
        for(const auto& row:procs_)writeRoutineCatalogRow(out,row);
    });

    persistAttrdefs();

    persist("constraint", [&](std::ostream& out) {
        for (const auto& [owner, key] : foreignKeys_)
            out << "F1," << key.oid << ',' << owner.first << ',' << key.referenced
                << ',' << hexEncode(owner.second) << '\n';
        for (const auto& [owner, key] : uniqueKeys_)
            out << "U1," << key.oid << ',' << owner.first << ',' << key.inlineAttribute
                << ',' << hexEncode(owner.second) << '\n';
        for (const auto& [owner, key] : primaryKeys_)
            out << "P1," << key.oid << ',' << owner << ',' << key.index << '\n';
    });

    // pg_authid
    persist("authid", [&](std::ostream& out) {
        for (const auto& r : authIds_) {
            writeOid(out, r.oid); out << ',';
            writeString(out, r.rolname); out << ',';
            out << (r.rolsuper ? 't' : 'f') << ',';
            out << (r.rolinherit ? 't' : 'f') << ',';
            out << (r.rolcreaterole ? 't' : 'f') << ',';
            out << (r.rolcreatedb ? 't' : 'f') << ',';
            out << (r.rolcanlogin ? 't' : 'f') << ',';
            out << (r.rolreplication ? 't' : 'f') << ',';
            out << (r.rolbypassrls ? 't' : 'f') << ',';
            out << r.rolconnlimit << ',';
            writeString(out, r.rolpassword); out << ',';
            writeString(out, r.rolvaliduntil);
            out << '\n';
        }
    });

    memberships();
    return result;
}

CatalogManager::PublicationState CatalogManager::publicationState() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::lock_guard<std::mutex> publicationLock(persistence_->publication->mutex);
    bool changed = false;
    // loadAllLocked retains an image for every catalog family, including
    // empty ones. Their names are independent of row edits. Check physical
    // generations first: a current reader need not serialize all catalog
    // rows merely to prove that no peer replaced an image.
#if defined(__linux__) && defined(O_PATH)
    // Preserve the empty-baseline case: the previous loop did not inspect
    // the filesystem at all when there were no catalog images.
    if (persistence_->baseline.empty()) return PublicationState::Current;
    CatalogDirectoryScan directory(dbPath_);
    // Opening an extra descriptor can fail (for example EMFILE) even though
    // the previous stat/lstat path can still verify the current generation.
    const bool useDirectoryFd = directory.valid();
#endif
    for (const auto& image : persistence_->baseline) {
        CatalogFileGeneration generation;
#if defined(__linux__) && defined(O_PATH)
        const bool inspected = useDirectoryFd
            ? directory.read("pg_" + image.first + ".cat", generation)
            : catalogGeneration(catalogFilePath(image.first), generation);
#else
        const bool inspected = catalogGeneration(catalogFilePath(image.first), generation);
#endif
        if (!inspected || (generation.exists && !generation.regular))
            return PublicationState::Conflict;
        const auto observed = persistence_->observed.find(image.first);
        if (observed == persistence_->observed.end() || !(observed->second == generation)) {
            // A lost file is not an authoritative empty namespace image.
            if (!generation.exists) return PublicationState::Conflict;
            changed = true;
        }
    }
#if defined(__linux__) && defined(O_PATH)
    if (useDirectoryFd && !directory.stillNamesDirectory()) return PublicationState::Conflict;
#endif
    if (!changed) return PublicationState::Current;
    // Only a peer change requires the complete dirty comparison. Keep the
    // byte comparison so edits through borrowed native rows still conflict.
    return serializeAllLocked().files == persistence_->baseline
        ? PublicationState::CleanPeerChange : PublicationState::Conflict;
}

bool CatalogManager::hasUnpublishedChanges() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return serializeAllLocked().files != persistence_->baseline;
}

bool CatalogManager::persistAll() {
    return persistAllImpl(true) == PersistResult::Published;
}

CatalogManager::PersistResult CatalogManager::persistCurrent() {
    return persistAllImpl(false);
}

bool CatalogManager::persistNamespaces() {
    return persistAllImpl(false, WriteScope::Namespaces) == PersistResult::Published;
}

bool CatalogManager::persistDescriptions() {
    return persistAllImpl(false, WriteScope::Descriptions) == PersistResult::Published;
}

bool CatalogManager::persistViewRelations(bool changedDependencies) {
    const auto scope = changedDependencies ? WriteScope::RelationsAndDependencies : WriteScope::Relations;
    return persistAllImpl(false, scope) == PersistResult::Published;
}

bool CatalogManager::hasCompleteColumnDefinitionCatalog() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return !persistence_->baseline.empty() &&
        std::all_of(persistence_->baseline.begin(), persistence_->baseline.end(), [&](const auto& image) {
            const auto observed = persistence_->observed.find(image.first);
            return observed != persistence_->observed.end() && observed->second.exists;
        });
}

bool CatalogManager::persistColumnDefinitions() {
    return persistAllImpl(false, WriteScope::ColumnDefinitions) == PersistResult::Published;
}

bool CatalogManager::persistViewAttributes() {
    return persistAllImpl(false, WriteScope::Attributes) == PersistResult::Published;
}

CatalogManager::PersistResult CatalogManager::persistAllImpl(bool reloadInPlace, WriteScope scope) {
    std::error_code pathError;
    const auto catalogPath = std::filesystem::weakly_canonical(dbPath_, pathError);
    if (pathError) return PersistResult::Failed;
    const DatabaseMetadataWrite writer(catalogPath.parent_path());
    const bool verifyOnly = !writer.acquired();
    std::optional<DatabaseMetadataWrite> observer;
    if (verifyOnly) {
        if (!writer.contended()) return PersistResult::Failed;
        if (reloadInPlace || scope != WriteScope::All) return PersistResult::Busy;
        // Transaction admission need not queue behind index file replacement
        // if every catalog image and the OID counter are already current.
        // A structural writer precludes even this read-only check.
        observer.emplace(catalogPath.parent_path(), DatabaseMetadataWrite::ObserveCatalog{});
        if (!observer->acquired()) return PersistResult::Busy;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    std::lock_guard<std::mutex> publicationLock(persistence_->publication->mutex);
    auto images = serializeAllLocked(scope).files;
    if (verifyOnly && images != persistence_->baseline) return PersistResult::Busy;
    const bool scoped = scope != WriteScope::All;
    // A scoped write still checks the entire generation. The full
    // publisher owns missing-file repair and peer reload, if either is needed.
    if (scoped && std::any_of(images.begin(), images.end(), [&](const auto& image) {
            return !persistence_->baseline.count(image.first);
        }))
        return PersistResult::RefreshRequired;
    const auto& catalogFiles = scoped ? persistence_->baseline : images;
    std::map<std::string, CatalogFileGeneration> current;
    bool peerChanged = false;
    bool missingImage = false;
    bool lostImage = false;
#if defined(__linux__) && defined(O_PATH)
    CatalogDirectoryScan directory(dbPath_);
    const bool useDirectoryFd = directory.valid();
#endif
    for (const auto& image : catalogFiles) {
        auto& generation = current[image.first];
#if defined(__linux__) && defined(O_PATH)
        const bool inspected = useDirectoryFd
            ? directory.read("pg_" + image.first + ".cat", generation)
            : catalogGeneration(catalogFilePath(image.first), generation);
#else
        const bool inspected = catalogGeneration(catalogFilePath(image.first), generation);
#endif
        if (!inspected || (generation.exists && !generation.regular)) return PersistResult::Failed;
        missingImage = missingImage || !generation.exists;
        const auto observed = persistence_->observed.find(image.first);
        if (observed == persistence_->observed.end() || !(observed->second == generation)) {
            // Repair a missing image when the rest of the model is still
            // current. A peer refresh cannot safely adopt a lost image.
            if (generation.exists) peerChanged = true;
            else lostImage = true;
        }
    }
#if defined(__linux__) && defined(O_PATH)
    if (useDirectoryFd && !directory.stillNamesDirectory()) return PersistResult::Failed;
#endif
    if (verifyOnly && (peerChanged || missingImage)) return PersistResult::Busy;
    if (scoped && (peerChanged || missingImage)) return PersistResult::RefreshRequired;
    if (peerChanged) {
        // No cross-cache merge is implied: retain unsaved local changes on a
        // conflict, rather than silently publishing over newer peer metadata.
        if (images != persistence_->baseline || (reloadInPlace ? missingImage : lostImage))
            return PersistResult::Failed;
        if (!reloadInPlace) return PersistResult::RefreshRequired;
        try { loadAllLocked(); }
        catch (const std::exception&) { return PersistResult::Failed; }
        images = serializeAllLocked().files;
        current = persistence_->observed;
    }

    bool ok = true;
    for (const auto& image : images) {
        auto* reusable = persistence_->reuse.find(image.first);
        const auto known = persistence_->publication->durable.find(image.first);
        if (known != persistence_->publication->durable.end() &&
            current[image.first].exists &&
            known->second.generation == current[image.first] &&
            known->second.image == image.second) {
            // A series of edits can restore the exact published image.
            if (!verifyOnly && reusable && reusable->state == CatalogImageReuse::Changed) {
                const auto saved = persistence_->baseline.find(image.first);
                if (saved != persistence_->baseline.end() && saved->second == image.second)
                    reusable->save();
            }
            continue;
        }
        if (verifyOnly) return PersistResult::Busy;

#if defined(__linux__) && defined(O_PATH)
        if (useDirectoryFd && !directory.stillNamesDirectory()) return PersistResult::Failed;
#endif
        const auto target = catalogFilePath(image.first);
        const auto bytes = image.second.bytes();
        const bool written = writeCatalogFileAtomically(target,
            [&](std::ostream& out) { out.write(bytes.data(), bytes.size()); });
        CatalogFileGeneration after;
        const bool inspected = catalogGeneration(target, after);
        if (!written || !inspected || !after.exists || !after.regular) {
            ok = false;
            // Rename can succeed before directory fsync fails. Remember only
            // the observed generation of our bytes, never a durable receipt;
            // the next attempt must repeat the complete durable publication.
            if (inspected && after.exists && after.regular &&
                catalogFileEquals(target, bytes))
                persistence_->observed[image.first] = after;
            continue;
        }
        persistence_->publication->durable.insert_or_assign(image.first,
            CatalogPublicationState::Receipt{after, image.second});
        persistence_->observed[image.first] = after;
        persistence_->baseline.insert_or_assign(image.first, image.second);
        if (reusable) reusable->save();
        if (image.first == "namespace") invalidateNamespaceReads();
    }
    if (verifyOnly)
        return !oidGen_ || oidGen_->counterIsCurrent() ? PersistResult::Published : PersistResult::Busy;
    // Renaming a view cannot allocate a catalog object ID.
    if (oidGen_) {
        if (scope == WriteScope::ColumnDefinitions) {
            if (ok) ok = oidGen_->persist(true);
        } else if (scope != WriteScope::Relations && scope != WriteScope::RelationsAndDependencies &&
                   scope != WriteScope::Attributes && !oidGen_->persist()) {
            ok = false;
        }
    }
    return ok ? PersistResult::Published : PersistResult::Failed;
}

void CatalogManager::loadAll() {
    std::lock_guard<std::mutex> lock(mutex_);
    std::lock_guard<std::mutex> publicationLock(persistence_->publication->mutex);
    loadAllLocked();
    // The disk baseline has already been recorded. Repairs remain real dirty
    // rows until persistAll publishes them; read-only consumers allocate none.
    ensureAutomaticArrays(types_, typeByOid_, depends_, oidGen_.get(), persistence_->reuse);
}

void CatalogManager::loadAllLocked() {
    const bool systemAttributesExpected=system_attributes::published(dbPath_);
    const bool systemCatalogCollationsExpected=system_catalog_collation::published(dbPath_);
    // Parse into a replacement model, retaining the old rows and indexes
    // until every catalog has loaded successfully. In particular a failed
    // peer refresh must not empty unrelated rows or throw from destruction.
    auto priorRows = std::make_tuple(
        std::move(namespaces_), std::move(classes_), std::move(attributes_),
        std::move(types_), std::move(enums_), std::move(procs_),
        std::move(depends_), std::move(authIds_), std::move(authMembers_),
        std::move(descriptions_), std::move(attrdefs_), std::move(foreignKeys_), std::move(primaryKeys_), std::move(uniqueKeys_));
    auto priorIndexes = std::make_tuple(
        std::move(nsByOid_), std::move(classByOid_), std::move(typeByOid_),
        std::move(procByOid_), std::move(authIdByOid_), std::move(authMemberByOid_),
        std::move(nsByName_), std::move(authIdByName_), std::move(classByName_), std::move(descriptionOrder_));
    descriptionOrder_.reset();
    const auto priorReuse = persistence_->reuse;
    persistence_->reuse = {};
    try {
    namespaces_.clear(); classes_.clear(); attributes_.clear(); types_.clear();
    enums_.clear(); procs_.clear(); depends_.clear(); authIds_.clear();
    authMembers_.clear(); descriptions_.clear(); attrdefs_.clear(); foreignKeys_.clear(); primaryKeys_.clear(); uniqueKeys_.clear();
    // All image families are emitted even by an empty model. Reuse their
    // names for both inspections so one-shot readers need no serialized copy
    // of the parsed rows.
    const auto emptyImages = serializeAllLocked().files;
    const auto inspectImages = [&] {
        std::map<std::string, CatalogFileGeneration> generations;
#if defined(__linux__) && defined(O_PATH)
        // Close the extra descriptor before opening any catalog streams.
        // Read-only scans can also fall back when no descriptor is available.
        std::optional<CatalogDirectoryScan> directory;
        if (!oidGen_) directory.emplace(dbPath_);
        const bool useDirectoryFd = directory && directory->valid();
#endif
        for (const auto& image : emptyImages) {
            CatalogFileGeneration generation;
#if defined(__linux__) && defined(O_PATH)
            const bool inspected = useDirectoryFd
                ? directory->read("pg_" + image.first + ".cat", generation)
                : catalogGeneration(catalogFilePath(image.first), generation);
#else
            const bool inspected = catalogGeneration(catalogFilePath(image.first), generation);
#endif
            if (inspected) generations.emplace(image.first, generation);
        }
#if defined(__linux__) && defined(O_PATH)
        if (useDirectoryFd && !directory->stillNamesDirectory())
            throw DbError("58030", "catalog image changed while loading");
#endif
        return generations;
    };
    const auto before = inspectImages();

    // A cold read-only metadata lookup must not bootstrap a catalog. Storage
    // schema reads legitimately precede creation of a pg_catalog directory.
    // Only that initial absent-directory case is empty metadata; losing a
    // loaded directory or failing to inspect an existing one still fails closed.
    std::error_code directoryError;
    const auto directoryStatus = std::filesystem::symlink_status(dbPath_, directoryError);
    const bool optionalDirectoryAbsent = !oidGen_ && persistence_->observed.empty() &&
        directoryStatus.type() == std::filesystem::file_type::not_found &&
        (!directoryError || directoryError == std::errc::no_such_file_or_directory);

    const auto openRelationImage = [&](const char* name) {
        const auto generation = before.find(name);
        if (generation == before.end() && optionalDirectoryAbsent)
            return std::ifstream{};
        if (generation == before.end() ||
            (generation->second.exists && !generation->second.regular))
            throw DbError("58030", "cannot read catalog image " + std::string(name));
        if (!generation->second.exists) {
            const auto prior = persistence_->observed.find(name);
            if (prior != persistence_->observed.end() && prior->second.exists)
                throw DbError("58030", "catalog image disappeared: " + std::string(name));
            return std::ifstream{}; // Legitimate first bootstrap has no image.
        }
        std::ifstream input(catalogFilePath(name), std::ios::binary);
        if (!input)
            throw DbError("58030", "cannot open catalog image " + std::string(name));
        return input;
    };

    // getline can absorb a failed string allocation into badbit. Only
    // normal EOF or an explicitly absent bootstrap image ends a scan.
    const auto readCatalogLine = [](std::ifstream& input, std::string& line) {
        if (!input.is_open()) return false;
        if (std::getline(input, line)) return true;
        if (input.bad() || !input.eof())
            throw DbError("58030", "failed while reading catalog image");
        return false;
    };

    // pg_namespace
    {
        auto in = openRelationImage("namespace");
        std::string line;
        while (readCatalogLine(in, line)) {
            if (line.empty()) continue;
            std::istringstream iss(line);
            PgNamespaceRow r;
            iss >> r.oid; iss.ignore(1);
            r.nspname = readString(iss); iss.ignore(1);
            iss >> r.nspowner;
            namespaces_.push_back(r);
        }
    }

    // Verify both identity and actual contents, including the ability to
    // read each file. Older encodings that normalize to other bytes take
    // the ordinary decoder. All cross-catalog checks below still run.
    auto& parsed = persistence_->publication->parsed;
    const bool reusable = parsed && std::locale() == std::locale::classic() &&
        std::all_of(parsed->files.begin(), parsed->files.end(), [&](const auto& entry) {
            const auto generation = before.find(entry.first);
            return generation != before.end() && generation->second == entry.second.generation &&
                catalogFileEquals(catalogFilePath(entry.first), entry.second.image.bytes());
        });
    if (reusable) {
        classes_ = parsed->relations;
        attributes_ = parsed->attributes;
        types_ = parsed->types;
    }

    // pg_class
    if (!reusable) {
        auto in = openRelationImage("class");
        std::string line;
        while (readCatalogLine(in, line)) {
            if (line.empty()) continue;
            std::istringstream iss(line);
            PgClassRow r;
            char hasIndex = 'f';
            char isShared = 'f';
            if (!readCatalogCsvField(iss, r.oid) ||
                !readCatalogCsvStringField(iss, r.relname) ||
                !readCatalogCsvField(iss, r.relnamespace) ||
                !readCatalogCsvField(iss, r.reltype) ||
                !readCatalogCsvField(iss, r.relowner) ||
                !readCatalogCsvField(iss, r.relam) ||
                !readCatalogCsvField(iss, r.relfilenode) ||
                !readCatalogCsvField(iss, r.relkind) ||
                !readCatalogCsvField(iss, r.relnatts) ||
                !readCatalogCsvField(iss, hasIndex) ||
                !readCatalogCsvField(iss, r.relpersistence) ||
                !(iss >> isShared) ||
                (hasIndex != 't' && hasIndex != 'f') ||
                (isShared != 't' && isShared != 'f'))
                throw DbError("XX001", "incomplete pg_class catalog record");
            r.relhasindex = hasIndex == 't';
            r.relisshared = isShared == 't';

            // Rows written before the pg_class extension end here. Keep
            // their in-struct defaults; if a tail exists it must be complete.
            if (iss.peek() == ',') {
                iss.ignore(1);
                char hasRules = 'f';
                char hasTriggers = 'f';
                char hasSubclass = 'f';
                char rowSecurity = 'f';
                char forceRowSecurity = 'f';
                char isPopulated = 't';
                char isPartition = 'f';
                if (!readCatalogCsvField(iss, r.reloftype) ||
                    !readCatalogCsvField(iss, r.reltablespace) ||
                    !readCatalogCsvField(iss, r.relpages) ||
                    !readCatalogCsvField(iss, r.reltuples) ||
                    !readCatalogCsvField(iss, r.relallvisible) ||
                    !readCatalogCsvField(iss, r.reltoastrelid) ||
                    !readCatalogCsvField(iss, r.relchecks) ||
                    !readCatalogCsvField(iss, hasRules) ||
                    !readCatalogCsvField(iss, hasTriggers) ||
                    !readCatalogCsvField(iss, hasSubclass) ||
                    !readCatalogCsvField(iss, rowSecurity) ||
                    !readCatalogCsvField(iss, forceRowSecurity) ||
                    !readCatalogCsvField(iss, isPopulated) ||
                    !readCatalogCsvField(iss, r.relreplident) ||
                    !readCatalogCsvField(iss, isPartition) ||
                    !readCatalogCsvField(iss, r.relrewrite) ||
                    !readCatalogCsvField(iss, r.relfrozenxid) ||
                    !readCatalogCsvLastField(iss, r.relminmxid) ||
                    (hasRules != 't' && hasRules != 'f') ||
                    (hasTriggers != 't' && hasTriggers != 'f') ||
                    (hasSubclass != 't' && hasSubclass != 'f') ||
                    (rowSecurity != 't' && rowSecurity != 'f') ||
                    (forceRowSecurity != 't' && forceRowSecurity != 'f') ||
                    (isPopulated != 't' && isPopulated != 'f') ||
                    (isPartition != 't' && isPartition != 'f') ||
                    (r.relreplident != 'd' && r.relreplident != 'n' &&
                     r.relreplident != 'f' && r.relreplident != 'i')) {
                    throw DbError("XX001", "incomplete pg_class catalog extension");
                }
                r.relhasrules = hasRules == 't';
                r.relhastriggers = hasTriggers == 't';
                r.relhassubclass = hasSubclass == 't';
                r.relrowsecurity = rowSecurity == 't';
                r.relforcerowsecurity = forceRowSecurity == 't';
                r.relispopulated = isPopulated == 't';
                r.relispartition = isPartition == 't';
            } else {
                iss >> std::ws;
                if (!iss.eof())
                    throw DbError("XX001", "unexpected pg_class catalog suffix");
            }
            classes_.push_back(r);
        }
    }

    // pg_attribute
    if (!reusable) {
        auto in = openRelationImage("attribute");
        std::string line;
        while (readCatalogLine(in, line)) {
            if (line.empty()) continue;
            std::istringstream iss(line);
            PgAttributeRow r;
            char notNull = 'f';
            char hasDefault = 'f';
            if (!readCatalogCsvField(iss, r.attrelid) ||
                !readCatalogCsvStringField(iss, r.attname) ||
                !readCatalogCsvField(iss, r.atttypid) ||
                !readCatalogCsvField(iss, r.attnum) ||
                !readCatalogCsvField(iss, r.attlen) ||
                !readCatalogCsvField(iss, r.atttypmod) ||
                !readCatalogCsvField(iss, notNull) ||
                !readCatalogCsvField(iss, hasDefault) ||
                !readCatalogCsvField(iss, r.attstorage) ||
                !(iss >> r.attalign) ||
                (notNull != 't' && notNull != 'f') ||
                (hasDefault != 't' && hasDefault != 'f'))
                throw DbError("XX001", "incomplete pg_attribute catalog record");
            r.attnotnull = notNull == 't';
            r.atthasdef = hasDefault == 't';

            // Attribute rows written before the extension end at attalign.
            // Preserve the in-struct defaults for those rows.  A present tail
            // must be complete so a torn catalog record cannot be accepted as
            // a subtly altered column definition.
            if (iss.peek() == ',') {
                iss.ignore(1);
                char byValue = 'f';
                unsigned int identity = 0;
                unsigned int generated = 0;
                char isDropped = 'f';
                char isLocal = 't';
                if (!readCatalogCsvField(iss, r.attstattarget) ||
                    !readCatalogCsvField(iss, r.attndims) ||
                    !readCatalogCsvField(iss, r.attcacheoff) ||
                    !readCatalogCsvField(iss, byValue) ||
                    !readCatalogCsvField(iss, identity) ||
                    !readCatalogCsvField(iss, generated) ||
                    !readCatalogCsvField(iss, isDropped) ||
                    !readCatalogCsvField(iss, isLocal) ||
                    !readCatalogCsvField(iss, r.attinhcount) ||
                    !readCatalogCsvLastField(iss, r.attcollation) ||
                    (byValue != 't' && byValue != 'f') ||
                    (isDropped != 't' && isDropped != 'f') ||
                    (isLocal != 't' && isLocal != 'f') ||
                    (identity != 0 && identity != 'a' && identity != 'd') ||
                    (generated != 0 && generated != 's' &&
                     generated != 'v')) {
                    throw DbError("XX001", "incomplete pg_attribute catalog extension");
                }
                r.attbyval = byValue == 't';
                r.attidentity = static_cast<char>(identity);
                r.attgenerated = static_cast<char>(generated);
                r.attisdropped = isDropped == 't';
                r.attislocal = isLocal == 't';
            } else {
                iss >> std::ws;
                if (!iss.eof())
                    throw DbError("XX001", "unexpected pg_attribute catalog suffix");
            }
            attributes_.push_back(r);
        }
    }

    // pg_type
    if (!reusable) {
        auto in = openRelationImage("type");
        std::string line;
        while (readCatalogLine(in, line)) {
            if (line.empty()) continue;
            std::istringstream iss(line);
            PgTypeRow r;
            iss >> r.oid; iss.ignore(1);
            r.typname = readString(iss); iss.ignore(1);
            iss >> r.typnamespace; iss.ignore(1);
            iss >> r.typlen; iss.ignore(1);
            iss >> r.typtype; iss.ignore(1);
            iss >> r.typcategory; iss.ignore(1);
            iss >> r.typelem; iss.ignore(1);
            iss >> r.typarray;
            if (!iss) throw DbError("XX001", "invalid pg_type catalog record");
            iss >> std::ws;
            if (!iss.eof()) {
                char delimiter = 0;
                std::string version;
                int notNull = 0;
                if (!iss.get(delimiter) || delimiter != ',' ||
                    !std::getline(iss, version, ',') || (version != "D2" && version != "D3") ||
                    !readCatalogCsvField(iss, r.typbasetype) ||
                    !readCatalogCsvField(iss, notNull) ||
                    !readCatalogCsvField(iss, r.typtypmod) ||
                    !(version == "D2" ? readCatalogCsvLastField(iss, r.typndims)
                                      : readCatalogCsvField(iss, r.typndims)) ||
                    (notNull != 0 && notNull != 1) || r.typndims < 0 ||
                    (r.typtype == 'd' && r.typbasetype == INVALID_OID))
                    throw DbError("XX001", "invalid pg_type domain metadata suffix");
                r.typnotnull = notNull == 1;
                if (version == "D3") {
                    int byValue=0, preferred=0, defined=0;
                    unsigned int typeDelimiter=0;
                    if (!readCatalogCsvField(iss, r.typowner) ||
                        !readCatalogCsvField(iss, byValue) ||
                        !readCatalogCsvField(iss, preferred) ||
                        !readCatalogCsvField(iss, defined) ||
                        !readCatalogCsvField(iss, typeDelimiter) ||
                        !readCatalogCsvField(iss, r.typrelid) ||
                        !readCatalogCsvField(iss, r.typinput) ||
                        !readCatalogCsvField(iss, r.typoutput) ||
                        !readCatalogCsvField(iss, r.typreceive) ||
                        !readCatalogCsvField(iss, r.typsend) ||
                        !readCatalogCsvField(iss, r.typmodin) ||
                        !readCatalogCsvField(iss, r.typmodout) ||
                        !readCatalogCsvField(iss, r.typanalyze) ||
                        !readCatalogCsvField(iss, r.typalign) ||
                        !readCatalogCsvField(iss, r.typstorage) ||
                        !readCatalogCsvLastField(iss, r.typcollation) ||
                        (byValue != 0 && byValue != 1) ||
                        (preferred != 0 && preferred != 1) ||
                        (defined != 0 && defined != 1) || typeDelimiter > 255 ||
                        std::string("csid").find(r.typalign) == std::string::npos ||
                        std::string("pemx").find(r.typstorage) == std::string::npos)
                        throw DbError("XX001", "invalid pg_type physical metadata suffix");
                    r.typbyval=byValue == 1;
                    r.typispreferred=preferred == 1;
                    r.typisdefined=defined == 1;
                    r.typdelim=static_cast<char>(static_cast<unsigned char>(typeDelimiter));
                }
            }
            types_.push_back(r);
        }
    }

    // pg_enum
    {
        auto in = openRelationImage("enum");
        std::string line;
        while (readCatalogLine(in, line)) {
            if (line.empty()) continue;
            std::istringstream iss(line);
            PgEnumRow r;
            std::string encodedLabel;
            const bool prefixValid =
                readCatalogCsvField(iss, r.oid) &&
                readCatalogCsvField(iss, r.enumtypid) &&
                readCatalogCsvField(iss, r.enumsortorder);
            const bool labelRead = prefixValid &&
                static_cast<bool>(std::getline(iss, encodedLabel));
            if (!prefixValid || (!labelRead && !iss.eof()) ||
                r.oid == INVALID_OID || r.enumtypid == INVALID_OID ||
                !std::isfinite(r.enumsortorder) ||
                !hexDecode(encodedLabel, r.enumlabel)) {
                continue;
            }
            enums_.push_back(std::move(r));
        }
    }

    // pg_proc
    {
        auto in = openRelationImage("proc");
        std::string line;
        while (readCatalogLine(in, line)) {
            if (line.empty()) continue;
            if(line.rfind("P3,",0)==0) {
                std::istringstream encoded(line.substr(3));PgProcRow row;
                if(!readRoutineCatalogRow(encoded,row))throw DbError("58030","invalid pg_proc record");
                procs_.push_back(std::move(row));continue;
            }
            std::istringstream iss(line);
            PgProcRow r;
            iss >> r.oid; iss.ignore(1);
            r.proname = readString(iss); iss.ignore(1);
            iss >> r.pronamespace; iss.ignore(1);
            iss >> r.prokind; iss.ignore(1);
            iss >> r.prorettype; iss.ignore(1);
            iss >> r.pronargs; iss.ignore(1);
            r.prosrc = readString(iss);
            if (iss.peek() == ',') {
                iss.ignore(1);
                iss >> r.provolatile;
            } else {
                r.provolatile = 'v';
            }
            procs_.push_back(r);
        }
    }

    // pg_depend
    // A missing field must not silently become a zero object number or
    // the default normal dependency. Check all six delimiters and the tail.
    {
        auto in = openRelationImage("depend");
        std::string line;
        while (readCatalogLine(in, line)) {
            std::string_view input(line);
            if (!input.empty() && input.back() == '\r') input.remove_suffix(1);
            PgDependRow row;
            const auto number = [&](auto& field) {
                const auto end = input.data() + input.size();
                const auto result = std::from_chars(input.data(), end, field);
                if (result.ec != std::errc{} || result.ptr == end || *result.ptr != ',') return false;
                input.remove_prefix(result.ptr - input.data() + 1);
                return true;
            };
            if (!number(row.classid) || !number(row.objid) || !number(row.objsubid) ||
                !number(row.refclassid) || !number(row.refobjid) || !number(row.refobjsubid) ||
                input.size() != 1 || !validDependencyKind(input.front()))
                throw DbError("XX001", "invalid pg_depend catalog record");
            row.deptype = input.front();
            depends_.push_back(row);
        }
    }

    // pg_attrdef. A missing file is a legitimate older catalog, while an
    // existing invalid image must never be normalized into an empty set.
    {
        auto in = openRelationImage("attrdef");
        std::string line;
        while (readCatalogLine(in, line)) {
            if (line.empty()) throw DbError("XX001", "empty attribute default catalog row");
            std::istringstream input(line);
            std::string version, expression, node;
            PgAttrdefRow row;
            if (!std::getline(input, version, ',') || version != "A1" ||
                !readCatalogCsvField(input, row.oid) || !readCatalogCsvField(input, row.adrelid) ||
                !readCatalogCsvField(input, row.adnum) || !std::getline(input, expression, ',') ||
                !std::getline(input, node) || expression.empty() || node.empty() ||
                expression[0] != 'X' || node[0] != 'X' ||
                !hexDecode(expression.substr(1), row.expression) || !hexDecode(node.substr(1), row.adbin) ||
                !row.oid || !row.adrelid || row.adnum <= 0 || row.expression.empty() ||
                row.expression.find('\0') != std::string::npos || row.adbin.find('\0') != std::string::npos)
                throw DbError("XX001", "invalid attribute default catalog row");
            attrdefs_.push_back(std::move(row));
        }
    }

    {
        auto in = openRelationImage("constraint");
        if (!in.is_open() && std::filesystem::exists(std::filesystem::path(dbPath_) / ".foreign_key_catalog_version"))
            throw DbError("58030", "published foreign key identity file is missing");
        std::set<Oid> identities;
        std::set<std::pair<Oid, int16_t>> inlineKeys;
        std::string line;
        while (readCatalogLine(in, line)) {
            std::istringstream input(line);
            std::string version, encoded, name;
            Oid oid = INVALID_OID, owner = INVALID_OID, backing = INVALID_OID;
            if (!std::getline(input, version, ',') || !readCatalogCsvField(input, oid) ||
                !readCatalogCsvField(input, owner) || !oid || !owner || !identities.insert(oid).second)
                throw DbError("XX001", "invalid constraint identity row");
            if (version == "U1") {
                int16_t attribute = 0;
                if (oid == owner || !readCatalogCsvField(input, attribute) || attribute < 0 ||
                    (attribute && !inlineKeys.emplace(owner, attribute).second) ||
                    !std::getline(input, encoded) || !hexDecode(encoded, name) || name.empty() ||
                    name.find('\0') != std::string::npos ||
                    !uniqueKeys_.emplace(std::make_pair(owner, std::move(name)), UniqueKeyIdentity{oid, attribute}).second)
                    throw DbError("XX001", "invalid unique key identity row");
            } else if (version == "P1") {
                if (!readCatalogCsvLastField(input, backing) || !backing || oid == owner || oid == backing ||
                    !primaryKeys_.emplace(owner, PrimaryKeyIdentity{oid, backing}).second)
                    throw DbError("XX001", "invalid primary key identity row");
            } else {
                if (version != "F1" || !readCatalogCsvField(input, backing) || !backing ||
                    !std::getline(input, encoded) || !hexDecode(encoded, name) || name.empty() ||
                    name.find('\0') != std::string::npos ||
                    !foreignKeys_.emplace(std::make_pair(owner, std::move(name)), ForeignKeyIdentity{oid, backing}).second)
                    throw DbError("XX001", "invalid foreign key identity row");
            }
        }
    }

    // pg_authid
    {
        auto in = openRelationImage("authid");
        std::string line;
        while (readCatalogLine(in, line)) {
            if (line.empty()) continue;
            std::istringstream iss(line);
            PgAuthIdRow r;
            iss >> r.oid; iss.ignore(1);
            r.rolname = readString(iss); iss.ignore(1);
            char flag;
            iss >> flag; r.rolsuper = (flag == 't'); iss.ignore(1);
            iss >> flag; r.rolinherit = (flag == 't'); iss.ignore(1);
            iss >> flag; r.rolcreaterole = (flag == 't'); iss.ignore(1);
            iss >> flag; r.rolcreatedb = (flag == 't'); iss.ignore(1);
            iss >> flag; r.rolcanlogin = (flag == 't'); iss.ignore(1);
            iss >> flag; r.rolreplication = (flag == 't'); iss.ignore(1);
            iss >> flag; r.rolbypassrls = (flag == 't'); iss.ignore(1);
            iss >> r.rolconnlimit; iss.ignore(1);
            r.rolpassword = readString(iss); iss.ignore(1);
            r.rolvaliduntil = readString(iss);
            authIds_.push_back(r);
        }
    }

    // pg_auth_members
    {
        auto in = openRelationImage("authmembers");
        std::string line;
        while (readCatalogLine(in, line)) {
            if (line.empty()) continue;
            std::istringstream iss(line);
            PgAuthMembersRow r;
            iss >> r.oid; iss.ignore(1);
            iss >> r.roleid; iss.ignore(1);
            iss >> r.member; iss.ignore(1);
            iss >> r.grantor; iss.ignore(1);
            char flag;
            iss >> flag; r.admin_option = (flag == 't');
            authMembers_.push_back(r);
        }
    }

    // pg_description
    {
        auto in = openRelationImage("description");
        while (in >> std::ws && in.peek() != std::char_traits<char>::eof()) {
            PgDescriptionRow r;
            if (!readCatalogCsvField(in, r.objoid) || !readCatalogCsvField(in, r.classoid) ||
                !readCatalogCsvField(in, r.objsubid))
                throw DbError("XX001", "invalid pg_description object address");
            if (in.peek() == '"') {
                // The existing quoted format can contain literal newlines.
                // Read the quoted field across lines and keep the disk format.
                if (!(in >> std::quoted(r.description)))
                    throw DbError("XX001", "incomplete pg_description comment");
                if (in.peek() == '\r') in.get();
                if (in.peek() != std::char_traits<char>::eof() && in.get() != '\n')
                    throw DbError("XX001", "unexpected data after pg_description comment");
            } else {
                std::string text;
                std::getline(in, text);
                std::istringstream legacy(text);
                r.description = readString(legacy);
            }
            descriptions_.push_back(std::move(r));
        }
        if (in.bad()) throw DbError("58030", "cannot read pg_description catalog image");
    }

    rebuildIndexes();
    for (const auto& [owner, key] : foreignKeys_) {
        if (!findClassUnlocked(owner.first) || !findClassUnlocked(key.referenced))
            throw DbError("XX001", "foreign key identity has no catalog relation");
    }
    for (const auto& [owner, key] : uniqueKeys_) {
        const auto* relation = findClassUnlocked(owner.first);
        if (!relation || relation->relkind != 'r' || relation->relispartition ||
            relation->relpersistence == 't' || key.inlineAttribute > relation->relnatts)
            throw DbError("XX001", "unique key identity has an invalid owner or column");
    }
    const bool publishedPrimaryKeys = std::filesystem::exists(std::filesystem::path(dbPath_) / ".primary_key_catalog_version");
    if (publishedPrimaryKeys || !primaryKeys_.empty()) {
        std::map<Oid, Oid> owners;
        for (const auto& edge : depends_) {
            if (edge.classid == PgClassOid_Class && edge.refclassid == PgClassOid_Class &&
                !edge.objsubid && !edge.refobjsubid && edge.deptype == 'i') {
                const auto* index = findClassUnlocked(edge.objid);
                if (index && index->relkind == 'i' && !owners.emplace(edge.objid, edge.refobjid).second)
                    throw DbError("XX001", "primary index has multiple ownership dependencies");
            }
        }
        if (publishedPrimaryKeys && owners.size() != primaryKeys_.size())
            throw DbError("XX001", "missing primary key constraint identity");
        for (const auto& [owner, key] : primaryKeys_) {
            const auto* table = findClassUnlocked(owner);
            const auto* index = findClassUnlocked(key.index);
            if (!table || table->relkind != 'r' || !index || index->relkind != 'i' ||
                table->relnamespace != index->relnamespace || owners.count(key.index) == 0 ||
                owners.at(key.index) != owner || findClassUnlocked(key.oid))
                throw DbError("XX001", "primary key identity has no valid table and index");
        }
    }
    // Check defaults against this load's columns and edges only. Index
    // the defaults, so the temporary space depends on their count even
    // when the rest of the catalog is large.
    {
        const auto columnKey = [](Oid table, int16_t number) {
            return (uint64_t{table} << 16) | static_cast<uint16_t>(number);
        };
        std::unordered_map<uint64_t, const PgAttributeRow*> columns;
        std::unordered_map<Oid, const PgDependRow*> ownership;
        if (!attrdefs_.empty()) {
            columns.reserve(attrdefs_.size());
            ownership.reserve(attrdefs_.size());
        }
        for (const auto& row : attrdefs_) {
            if (!columns.emplace(columnKey(row.adrelid, row.adnum), nullptr).second ||
                !ownership.emplace(row.oid, nullptr).second)
                throw DbError("XX001", "duplicate attribute default identity or owner");
        }
        if (!columns.empty()) {
            for (const auto& field : attributes_) {
                if (field.attisdropped || field.attnum <= 0) continue;
                const auto it = columns.find(columnKey(field.attrelid, field.attnum));
                if (it != columns.end() && !it->second) it->second = &field;
            }
        }
        for (const auto& edge : depends_) {
            if (edge.classid != PgClassOid_Attrdef) continue;
            const auto owner = ownership.find(edge.objid);
            if (owner == ownership.end())
                throw DbError("XX001", "dependency refers to a missing attribute default");
            if (edge.objsubid != 0) throw DbError("XX001", "invalid attribute default subobject");
            if (edge.deptype != 'a' && edge.deptype != 'i') continue;
            if (owner->second) throw DbError("XX001", "conflicting attribute default ownership dependency");
            owner->second = &edge;
        }
        for (const auto& row : attrdefs_) {
            const auto* field = columns.at(columnKey(row.adrelid, row.adnum));
            if (!classByOid_.count(row.adrelid) || !field || !field->atthasdef)
                throw DbError("XX001", "attribute default has no actual owning field");
            const auto* edge = ownership.at(row.oid);
            if (!edge) throw DbError("XX001", "missing attribute default ownership dependency");
            if (edge->refclassid != PgClassOid_Class || edge->refobjid != row.adrelid ||
                edge->refobjsubid != row.adnum || edge->deptype != (field->attgenerated ? 'i' : 'a'))
                throw DbError("XX001", "conflicting attribute default ownership dependency");
        }
    }
    // Legacy tables have no reltype. A published identity, however, must
    // resolve in both directions even in cold, read-only snapshots.
    std::unordered_map<Oid, std::pair<Oid, Oid>> typeOwners;
    for (const auto& table : classes_) {
        if (table.relkind != 'r' || table.relpersistence == 't' || !table.reltype ||
            table.relnamespace == 11 || table.relnamespace == 99) continue;
        const auto* record = findTypeUnlocked(table.reltype);
        const auto* array = record ? findTypeUnlocked(record->typarray) : nullptr;
        if (!record || !array || !isNamedRecordArray(*array, *record) ||
            record->typrelid != table.oid || record->typnamespace != table.relnamespace ||
            record->typname != table.relname || record->typcategory != 'C' ||
            array->typrelid || array->typarray)
            throw DbError("XX001", "invalid table row type identity");
        typeOwners.emplace(record->oid, std::make_pair(PgClassOid_Class, table.oid));
        typeOwners.emplace(array->oid, std::make_pair(PgClassOid_Type, record->oid));
    }
    if (!typeOwners.empty()) {
        for (const auto& edge : depends_) {
            if (edge.classid != PgClassOid_Type || edge.deptype != 'i') continue;
            const auto owner = typeOwners.find(edge.objid);
            if (owner == typeOwners.end()) continue;
            if (edge.objsubid || edge.refobjsubid ||
                owner->second != std::make_pair(edge.refclassid, edge.refobjid))
                throw DbError("XX001", "conflicting table type ownership");
            owner->second = {};
        }
        for (const auto& owner : typeOwners)
            if (owner.second.first) throw DbError("XX001", "missing table type ownership");
    }
    // Upgrade only known storage-width signatures after all rows are parsed.
    // No files/OIDs are changed by a cold read, and cached dirty edits remain
    // observable: snapshots themselves never normalize caller-owned changes.
    upgradeLegacyAttributeLengths(attributes_,types_,typeByOid_);
    validateToastRelationsUnlocked();
    loadSequenceColumns(classes_, attributes_);
    if(systemAttributesExpected)system_attributes::validateAll(classes_,attributes_,types_);
    if(systemCatalogCollationsExpected)system_catalog_collation::validate(classes_,attributes_,types_);
    // Mutable catalogs compare their rows with the loaded image before they
    // can publish. ReadOnlyTag readers never take the publication path.
    CatalogImageSet images;
    if (oidGen_) {
        persistence_->reuse.loadingParsedDeclarations = reusable;
        images = serializeAllLocked();
        persistence_->reuse.loadingParsedDeclarations = false;
    }
    auto observed = inspectImages();
    if (before != observed)
        throw DbError("58030", "catalog image changed while loading");
    if (oidGen_) {
        // A restored database may have a missing or older counter. Recover
        // from the complete loaded generation before allocating even an
        // automatic array type. Cold readers never touch the allocator.
        Oid largest = 0;
        const auto include = [&](const auto& rows) {
            for (const auto& row : rows) largest = std::max(largest, row.oid);
        };
        include(namespaces_);
        include(classes_);
        for (const auto& row : classes_) largest = std::max(largest, row.relfilenode);
        include(types_);
        include(enums_);
        include(procs_);
        include(attrdefs_);
        include(authIds_);
        include(authMembers_);
        for (const auto& entry : foreignKeys_) largest = std::max(largest, entry.second.oid);
        for (const auto& entry : uniqueKeys_) largest = std::max(largest, entry.second.oid);
        for (const auto& entry : primaryKeys_) largest = std::max(largest, entry.second.oid);
        if (largest >= oidGen_->peekNext())
            oidGen_->advanceToAtLeast(largest == std::numeric_limits<Oid>::max() ? largest : largest + 1);
        if (!reusable && std::locale() == std::locale::classic()) {
            // Keep at most one small generation per live directory. Cold
            // read-only opens never populate this cache. Exclude very large
            // schemas so a writer need not retain a second copy indefinitely.
            constexpr size_t limit = 2 * 1024 * 1024;
            size_t size = classes_.size() * sizeof(PgClassRow) +
                attributes_.size() * sizeof(PgAttributeRow) + types_.size() * sizeof(PgTypeRow);
            auto next = std::make_unique<CatalogPublicationState::ParsedDeclarations>();
            for (const char* name : {"class", "attribute", "type"}) {
                const auto& generation = observed.at(name);
                const auto& image = images.files.at(name);
                size += image.bytes().size();
                if (!generation.exists || size > limit) break;
                next->files.emplace(name, CatalogPublicationState::Receipt{generation, image});
            }
            if (next->files.size() == 3) {
                next->relations = classes_;
                next->attributes = attributes_;
                next->types = types_;
                parsed = std::move(next);
            } else {
                parsed.reset();
            }
        }
        persistence_->baseline = std::move(images.files);
        persistence_->observed = std::move(observed);
        persistence_->reuse.descriptions.save();
        persistence_->reuse.attributes.save();
        persistence_->reuse.relations.save();
        persistence_->reuse.dependencies.save();
        persistence_->reuse.defaults.save();
        persistence_->reuse.types.save();
        persistence_->reuse.routines.save();
        invalidateNamespaceReads();
    }
    systemAttributesMaterialized_=systemAttributesExpected;
    } catch (...) {
        persistence_->reuse = priorReuse;
        std::tie(namespaces_, classes_, attributes_, types_, enums_, procs_,
                 depends_, authIds_, authMembers_, descriptions_, attrdefs_, foreignKeys_, primaryKeys_, uniqueKeys_) = std::move(priorRows);
        std::tie(nsByOid_, classByOid_, typeByOid_, procByOid_, authIdByOid_,
                 authMemberByOid_, nsByName_, authIdByName_, classByName_, descriptionOrder_) =
            std::move(priorIndexes);
        throw;
    }
}

void CatalogManager::rebuildIndexes() {
    nsByOid_.clear();
    nsByName_.clear();
    for (size_t i = 0; i < namespaces_.size(); ++i) {
        nsByOid_[namespaces_[i].oid] = i;
        nsByName_[namespaces_[i].nspname] = namespaces_[i].oid;
    }

    classByOid_.clear();
    classByName_.clear();
    for (size_t i = 0; i < classes_.size(); ++i) {
        classByOid_[classes_[i].oid] = i;
        classByName_[classNameKey(classes_[i].relnamespace, classes_[i].relname)] = i;
    }

    typeByOid_.clear();
    for (size_t i = 0; i < types_.size(); ++i) {
        typeByOid_[types_[i].oid] = i;
    }

    procByOid_.clear();
    for (size_t i = 0; i < procs_.size(); ++i) {
        procByOid_[procs_[i].oid] = i;
    }

    authIdByOid_.clear();
    authIdByName_.clear();
    for (size_t i = 0; i < authIds_.size(); ++i) {
        authIdByOid_[authIds_[i].oid] = i;
        authIdByName_[authIds_[i].rolname] = authIds_[i].oid;
    }

    authMemberByOid_.clear();
    for (size_t i = 0; i < authMembers_.size(); ++i) {
        authMemberByOid_[authMembers_[i].oid] = i;
    }
}

} // namespace dbms
