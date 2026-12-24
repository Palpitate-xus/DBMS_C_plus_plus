#include "commands/CopyEncoding.h"
#include "commands/CopyFormat.h"

#include <array>
#include <cerrno>
#include <iconv.h>
#include <memory>
#include <mutex>
#include <set>
#include <unordered_map>

namespace dbms {

// Build each supported code page at most once. No mutable iconv descriptor
// survives initialization or passes between sessions. In particular WIN1258
// must convert individual bytes without combining adjacent accents.
struct CopyEncoding {
    std::array<std::string, 128> decoded;
    std::unordered_map<std::string_view, char> encoded;

    CopyEncoding(const CopyEncoding&) = delete;
    CopyEncoding& operator=(const CopyEncoding&) = delete;
    explicit CopyEncoding(const char* source) {
        struct Converter {
            iconv_t handle;
            ~Converter() { iconv_close(handle); }
        };
        const auto handle = iconv_open("UTF-8", source);
        if (handle == (iconv_t)-1)
            throw DbError("0A000", "COPY encoding is unavailable on this system");
        Converter close{handle};
        encoded.reserve(decoded.size());
        for (size_t i = 0; i < decoded.size(); ++i) {
            char byte = static_cast<char>(128 + i);
            char buffer[8];
            char* input = &byte;
            char* output = buffer;
            size_t remaining = 1, available = sizeof(buffer);
            if (iconv(handle, &input, &remaining, &output, &available) == size_t(-1)) {
                if (errno != EILSEQ) throw DbError("XX000", "could not initialize COPY encoding");
                iconv(handle, nullptr, nullptr, nullptr, nullptr);
                continue; // Unassigned byte, reported only if encountered.
            }
            if (remaining || iconv(handle, nullptr, nullptr, &output, &available) == size_t(-1))
                throw DbError("XX000", "incomplete COPY encoding conversion");
            decoded[i].assign(buffer, output);
            if (decoded[i].empty() || !validUtf8(decoded[i]) ||
                !encoded.emplace(decoded[i], byte).second)
                throw DbError("XX000", "invalid COPY encoding mapping");
        }
    }
};

void selectCopyEncoding(CopyPlan& plan, std::string_view name) {
    // The server limits the original spelling to NAMEDATALEN - 1.
    if (name.size() >= 64) {
        copyError(plan, "22023", "COPY ENCODING requires a valid encoding name");
        return;
    }
    std::string key;
    for (const unsigned char ch : name) {
        if (ch >= 'A' && ch <= 'Z') key += char(ch + 'a' - 'A');
        else if ((ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9')) key += char(ch);
    }
    if (key == "utf8" || key == "unicode" || key == "sqlascii") return;
    if (key.size() > 7 && key.compare(0, 7, "windows") == 0) key.erase(3, 4);
    if (key == "win") key = "win1251";
    if (key == "alt") key = "win866";
    if (key == "koi8") key = "koi8r";
    if (key == "tcvn" || key == "tcvn5712" || key == "vscii" || key == "abc") key = "win1258";

    struct Page {
        const char* name;
        const char* converter;
        const char* alias;
        std::once_flag ready{};
        std::unique_ptr<CopyEncoding> table{};
    };
    static Page pages[] = {
        {"latin1", "ISO-8859-1", "iso88591"}, {"latin2", "ISO-8859-2", "iso88592"},
        {"latin3", "ISO-8859-3", "iso88593"}, {"latin4", "ISO-8859-4", "iso88594"},
        {"latin5", "ISO-8859-9", "iso88599"}, {"latin6", "ISO-8859-10", "iso885910"},
        {"latin7", "ISO-8859-13", "iso885913"}, {"latin8", "ISO-8859-14", "iso885914"},
        {"latin9", "ISO-8859-15", "iso885915"}, {"latin10", "ISO-8859-16", "iso885916"},
        {"iso88595", "ISO-8859-5", nullptr}, {"iso88596", "ISO-8859-6", nullptr},
        {"iso88597", "ISO-8859-7", nullptr}, {"iso88598", "ISO-8859-8", nullptr},
        {"koi8r", "KOI8-R", nullptr}, {"koi8u", "KOI8-U", nullptr},
        {"win866", "CP866", nullptr}, {"win874", "CP874", nullptr},
        {"win1250", "CP1250", nullptr}, {"win1251", "CP1251", nullptr},
        {"win1252", "CP1252", nullptr}, {"win1253", "CP1253", nullptr},
        {"win1254", "CP1254", nullptr}, {"win1255", "CP1255", nullptr},
        {"win1256", "CP1256", nullptr}, {"win1257", "CP1257", nullptr},
        {"win1258", "CP1258", nullptr}
    };
    for (auto& page : pages) {
        if (key != page.name && (!page.alias || key != page.alias)) continue;
        std::call_once(page.ready, [&] { page.table = std::make_unique<CopyEncoding>(page.converter); });
        plan.encoding = page.table.get();
        return;
    }
    static const std::set<std::string> multibyte = {
        "big5","euccn","eucjis2004","eucjp","euckr","euctw","gb18030","gbk","johab",
        "mskanji","muleinternal","shiftjis","shiftjis2004","sjis","uhc","win932",
        "win936","win949","win950"
    };
    if (multibyte.count(key)) copyUnsupported(plan, "ENCODING " + std::string(name));
    else copyError(plan, "22023", "COPY ENCODING requires a valid encoding name");
}

std::string copyToUtf8(const CopyEncoding& encoding, std::string_view input) {
    std::string result;
    result.reserve(input.size());
    size_t start = 0;
    for (size_t i = 0; i < input.size(); ++i) {
        const auto byte = static_cast<unsigned char>(input[i]);
        if (!byte) throw DbError("22021", "invalid zero byte in COPY data");
        if (byte < 128) continue;
        const auto& decoded = encoding.decoded[byte - 128];
        if (decoded.empty()) throw DbError("22P05", "COPY byte has no equivalent in UTF8");
        if (result.size() + (i - start) + decoded.size() > kMaxCopyRecordBytes)
            throw DbError("54000", "COPY input row exceeds 16 MiB limit");
        if (i != start) result.append(input.data() + start, i - start);
        result += decoded;
        start = i + 1;
    }
    if (input.size() - start > kMaxCopyRecordBytes - result.size())
        throw DbError("54000", "COPY input row exceeds 16 MiB limit");
    result.append(input.substr(start));
    return result;
}

std::string copyFromUtf8(const CopyEncoding& encoding, std::string_view input) {
    std::string result;
    result.reserve(input.size());
    size_t start = 0;
    for (size_t i = 0; i < input.size();) {
        const auto byte = static_cast<unsigned char>(input[i]);
        if (!byte) throw DbError("22021", "invalid zero byte in COPY output");
        if (byte < 128) { ++i; continue; }
        const size_t length = byte < 0xe0 ? 2 : byte < 0xf0 ? 3 : 4;
        const auto ch = input.substr(i, length);
        const auto found = encoding.encoded.find(ch);
        if (found == encoding.encoded.end()) {
            if (!validUtf8(ch)) throw DbError("22021", "invalid UTF8 in COPY output");
            throw DbError("22P05", "character has no equivalent in COPY encoding");
        }
        if (i != start) result.append(input.data() + start, i - start);
        result.push_back(found->second);
        i += length;
        start = i;
    }
    result.append(input.substr(start));
    return result;
}

void validateCopyOutputEncoding(const CopyPlan& plan) {
    // PostgreSQL converts the marker before it reads the first row, even
    // for an empty result or when no selected field is NULL.
    if (plan.encoding) (void)copyFromUtf8(*plan.encoding, plan.nullMarker);
}

} // namespace dbms
