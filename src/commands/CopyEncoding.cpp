#include "commands/CopyEncoding.h"
#include "commands/CopyFormat.h"

#include <cerrno>
#include <iconv.h>
#include <memory>
#include <mutex>
#include <set>
#include <unicode/utf8.h>

namespace dbms {
namespace {
enum class Format { Single, Gbk, Gb18030, EucCn };

[[noreturn]] void invalidInput() {
    throw DbError("22021", "invalid byte sequence in COPY data");
}

[[noreturn]] void unmappedInput() {
    throw DbError("22P05", "COPY character has no equivalent in UTF8");
}

// PostgreSQL 18 uses the GB18030-2000 character assignments. Later
// revisions reassigned 19 pairs, changing the corresponding four-byte
// encodings too. Pin these pairs before deriving the reverse mapping.
uint16_t gb2000Pair(unsigned code, uint16_t value) {
    if (code >= 0xa6d9 && code <= 0xa6df) return 0xe78d + (code - 0xa6d9);
    switch (code) {
        case 0xa6ec: return 0xe794;
        case 0xa6ed: return 0xe795;
        case 0xa6f3: return 0xe796;
        case 0xa8bc: return 0xe7c7;
        case 0xfe59: return 0xe81e;
        case 0xfe61: return 0xe826;
        case 0xfe66: return 0xe82b;
        case 0xfe67: return 0xe82c;
        case 0xfe6d: return 0xe832;
        case 0xfe7e: return 0xe843;
        case 0xfe90: return 0xe854;
        case 0xfea0: return 0xe864;
        default: return value;
    }
}

bool gbTrail(unsigned byte) {
    return byte >= 0x40 && byte <= 0xfe && byte != 0x7f;
}

bool gbLead(unsigned byte) { return byte >= 0x81 && byte <= 0xfe; }
bool digit(unsigned byte) { return byte >= '0' && byte <= '9'; }

// Four-byte GB18030 uses alternating radices 126 and 10. The first
// 39,420 positions cover the remaining BMP characters, then there is a
// reserved gap before the contiguous supplementary planes.
constexpr uint32_t fourByteFlag = 0x10000;
constexpr uint32_t supplementaryStart = 189000;
constexpr uint32_t bmpCount = 39420;
} // namespace

// Only immutable lookup tables survive initialization. No iconv state is
// shared by sessions. Flush after each character for combining WIN1258.
struct CopyEncoding {
    Format format;
    std::vector<uint16_t> decoded;
    std::vector<uint32_t> encoded;
    std::vector<uint16_t> fourByteBmp;

    CopyEncoding(const char* source, Format kind) : format(kind),
        decoded(kind == Format::Single ? 256 : 65536) {
        struct Converter {
            iconv_t handle;
            ~Converter() { iconv_close(handle); }
        };
        const auto handle = iconv_open("UTF-32LE", source);
        if (handle == (iconv_t)-1)
            throw DbError("0A000", "COPY encoding is unavailable on this system");
        Converter close{handle};
        const bool single = format == Format::Single;
        const unsigned first = single ? 128 : format == Format::EucCn ? 0xa1a1 : 0x8140;
        const unsigned last = single ? 255 : 0xfefe;
        size_t mapped = 0;
        for (unsigned code = first; code <= last; ++code) {
            const unsigned trail = code & 255;
            if (!single && (format == Format::EucCn ? trail < 0xa1 || trail > 0xfe : !gbTrail(trail)))
                continue;
            char bytes[] = {static_cast<char>(code >> 8), static_cast<char>(trail)};
            char buffer[8];
            char* input = bytes + (single ? 1 : 0);
            char* output = buffer;
            size_t remaining = single ? 1 : 2, available = sizeof(buffer);
            if (iconv(handle, &input, &remaining, &output, &available) == size_t(-1)) {
                if (errno != EILSEQ) throw DbError("XX000", "could not initialize COPY encoding");
                iconv(handle, nullptr, nullptr, nullptr, nullptr);
                continue;
            }
            if (remaining || iconv(handle, nullptr, nullptr, &output, &available) == size_t(-1) ||
                output != buffer + 4 || buffer[2] || buffer[3])
                throw DbError("XX000", "invalid COPY encoding mapping");
            uint16_t point = static_cast<unsigned char>(buffer[0]) |
                (static_cast<unsigned char>(buffer[1]) << 8);
            if (format == Format::Gb18030) point = gb2000Pair(code, point);
            if (point >= encoded.size()) encoded.resize(point + 1);
            if (point < 128 || (point >= 0xd800 && point <= 0xdfff) || encoded[point])
                throw DbError("XX000", "ambiguous COPY encoding mapping");
            decoded[code] = point;
            encoded[point] = code;
            ++mapped;
        }
        if ((kind == Format::Gbk && mapped != 21791) ||
            (kind == Format::EucCn && mapped != 7445) ||
            (kind == Format::Gb18030 && mapped != 23940))
            throw DbError("0A000", "incompatible system character map for COPY");
        if (kind != Format::Gb18030) return;
        encoded.resize(65536);
        fourByteBmp.reserve(bmpCount);
        for (unsigned point = 128; point < 65536; ++point) {
            if (encoded[point] || (point >= 0xd800 && point <= 0xdfff)) continue;
            encoded[point] = fourByteFlag + fourByteBmp.size();
            fourByteBmp.push_back(point);
        }
    }

    // Return zero only for a character split across input buffers.
    size_t decode(const unsigned char* b, size_t size, char* out, size_t& written) const {
        unsigned code = b[0];
        if (format != Format::Single) {
            if (size < 2) return 0;
            code = (code << 8) | b[1];
            if (format == Format::Gb18030) {
                if (!gbLead(b[0])) invalidInput();
                if (digit(b[1])) {
                    if (size < 4) return 0;
                    if (!gbLead(b[2]) || !digit(b[3])) invalidInput();
                    const unsigned pos = (((b[0] - 0x81) * 10 + b[1] - '0') * 126 +
                                          b[2] - 0x81) * 10 + b[3] - '0';
                    uint32_t point;
                    if (pos < bmpCount) point = fourByteBmp[pos];
                    else if (pos >= supplementaryStart && pos < supplementaryStart + 0x100000)
                        point = 0x10000 + pos - supplementaryStart;
                    else unmappedInput();
                    U8_APPEND_UNSAFE(out, written, point);
                    return 4;
                }
                if (!gbTrail(b[1])) invalidInput();
            } else if (format == Format::EucCn) {
                if (b[0] < 0xa1 || b[0] > 0xfe || b[1] < 0xa1 || b[1] > 0xfe) invalidInput();
            } else if (!b[1] || code == 0x8d20) {
                // PostgreSQL's GBK verifier reserves this pair as invalid.
                // Other nonzero unassigned pairs fail during translation.
                invalidInput();
            }
        }
        const uint16_t point = decoded[code];
        if (!point) unmappedInput();
        U8_APPEND_UNSAFE(out, written, point);
        return format == Format::Single ? 1 : 2;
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
    if (key == "win936") key = "gbk";
    if (key == "win") key = "win1251";
    if (key == "alt") key = "win866";
    if (key == "koi8") key = "koi8r";
    if (key == "tcvn" || key == "tcvn5712" || key == "vscii" || key == "abc") key = "win1258";

    struct Page {
        const char* name;
        const char* converter;
        const char* alias;
        Format format = Format::Single;
        std::once_flag ready{};
        std::unique_ptr<CopyEncoding> table{};
    };
    static Page pages[] = {
        {"gbk", "GBK", nullptr, Format::Gbk},
        {"gb18030", "GB18030", nullptr, Format::Gb18030},
        {"euccn", "EUC-CN", nullptr, Format::EucCn},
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
        std::call_once(page.ready, [&] { page.table = std::make_unique<CopyEncoding>(page.converter, page.format); });
        plan.encoding = page.table.get();
        return;
    }
    static const std::set<std::string> multibyte = {
        "big5","eucjis2004","eucjp","euckr","euctw","johab",
        "mskanji","muleinternal","shiftjis","shiftjis2004","sjis","uhc","win932",
        "win949","win950"
    };
    if (multibyte.count(key)) copyUnsupported(plan, "ENCODING " + std::string(name));
    else copyError(plan, "22023", "COPY ENCODING requires a valid encoding name");
}

std::string_view CopyInputDecoder::next(const CopyEncoding* page, std::string_view& input) {
    if (!page) {
        const auto result = input;
        input = {};
        return result;
    }
    // At most three UTF8 bytes per input byte (a four-byte GB18030
    // character consumes four bytes). Include bytes retained from the
    // previous buffer. Mappings exclude surrogates and invalid scalars.
    const size_t limit = std::min<size_t>(input.size(), 65536);
    const size_t space = 3 * (limit + partial_.size());
    if (decoded_.size() < space) decoded_.resize(space);
    char* out = decoded_.data();
    size_t written = 0;
    const auto* begin = reinterpret_cast<const unsigned char*>(input.data());
    const auto* end = begin + limit;
    const auto* p = begin;
    while (!partial_.empty() && p != end) {
        partial_.push_back(static_cast<char>(*p++));
        const auto* bytes = reinterpret_cast<const unsigned char*>(partial_.data());
        if (page->decode(bytes, partial_.size(), out, written)) partial_.clear();
    }
    // Deliver physical lines in order. A text end marker can stop the
    // parser before the next line, even when trailing data is invalid.
    while (p != end) {
        if (!*p) invalidInput();
        if (*p < 128) {
            const auto byte = *p++;
            out[written++] = static_cast<char>(byte);
            if (byte == '\r' || byte == '\n') {
                if (byte == '\r' && p != end && *p == '\n') out[written++] = *p++;
                break;
            }
        } else {
            const size_t used = page->decode(p, end - p, out, written);
            if (!used) {
                partial_.assign(reinterpret_cast<const char*>(p), end - p);
                p = end;
                break;
            }
            p += used;
        }
    }
    input.remove_prefix(p - begin);
    return {out, written};
}

void CopyInputDecoder::finish() const {
    if (!partial_.empty()) invalidInput();
}

std::string copyToUtf8(const CopyEncoding& encoding, std::string_view input) {
    std::string result;
    result.reserve(std::min(input.size(), kMaxCopyRecordBytes));
    CopyInputDecoder decoder;
    while (!input.empty()) {
        const auto part = decoder.next(&encoding, input);
        if (part.size() > kMaxCopyRecordBytes - result.size())
            throw DbError("54000", "COPY input row exceeds 16 MiB limit");
        result.append(part);
    }
    decoder.finish();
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
        if (i != start) result.append(input.data() + start, i - start);
        UChar32 point;
        U8_NEXT(input.data(), i, input.size(), point);
        if (point < 0) throw DbError("22021", "invalid UTF8 in COPY output");
        uint32_t code = 0;
        if (static_cast<size_t>(point) < encoding.encoded.size())
            code = encoding.encoded[point];
        else if (encoding.format == Format::Gb18030 && point >= 0x10000)
            code = fourByteFlag + supplementaryStart + (point - 0x10000);
        if (!code) throw DbError("22P05", "character has no equivalent in COPY encoding");
        if (code >= fourByteFlag) {
            const unsigned pos = code - fourByteFlag;
            result.push_back(static_cast<char>(0x81 + pos / 12600));
            result.push_back(static_cast<char>('0' + pos / 1260 % 10));
            result.push_back(static_cast<char>(0x81 + pos / 10 % 126));
            result.push_back(static_cast<char>('0' + pos % 10));
        } else {
            if (code > 255) result.push_back(static_cast<char>(code >> 8));
            result.push_back(static_cast<char>(code));
        }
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
