#include "commands/CopyEncoding.h"
#include "commands/CopyFormat.h"

#include <cerrno>
#include <cstring>
#include <iconv.h>
#include <memory>
#include <mutex>
#include <set>
#include <unicode/utf8.h>

namespace dbms {
namespace {
enum class Format { Single, Gbk, Gb18030, EucCn, EucKr, Uhc, Big5, Sjis };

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

// BIG5 in PostgreSQL is the original Big Five mapping plus seven ETen
// additions. System BIG5 converters commonly use CP950 punctuation and a
// private-use block instead of the kana, Cyrillic and numbered symbols.
uint16_t big5Point(unsigned code, uint16_t value) {
    switch (code) {
        case 0xa145: return 0x2022;
        case 0xa14e: return 0xff64;
        case 0xa1c2: return 0x203e;
        case 0xa1e3: return 0x223c;
        case 0xa1f2: return 0x2641;
        case 0xa1f3: return 0x2609;
        case 0xa241: return 0xff0f;
        case 0xa242: return 0xff3c;
        case 0xa244: return 0x00a5;
        case 0xa246: return 0x00a2;
        case 0xa247: return 0x00a3;
        case 0xa15a: case 0xa1c3: case 0xa1c5: case 0xa1fe:
        case 0xa240: case 0xa2cc: case 0xa2ce: return 0xfffd;
        case 0xc6a1: return 0x30fe;
        case 0xc6a4: return 0x3005;
        case 0xc7b3: return 0x0401;
        case 0xc7ce: return 0x0451;
        default: break;
    }
    if (code < 0xc6a2 || code > 0xc7fc) return value;
    if (code <= 0xc6a3) return 0x309d + code - 0xc6a2;
    if (code <= 0xc6f7) return 0x3041 + code - 0xc6a5;
    if (code <= 0xc6fe) return 0x30a1 + code - 0xc6f8;
    if (code <= 0xc77e) return 0x30a8 + code - 0xc740;
    if (code <= 0xc7b0) return 0x30e7 + code - 0xc7a1;
    if (code <= 0xc7b2) return 0x0414 + code - 0xc7b1;
    if (code <= 0xc7ba) return 0x0416 + code - 0xc7b4;
    if (code <= 0xc7cd) return 0x0423 + code - 0xc7bb;
    if (code <= 0xc7e8) return 0x0436 + code - 0xc7cf;
    if (code <= 0xc7f2) return 0x2460 + code - 0xc7e9;
    return 0x2474 + code - 0xc7f3;
}

uint16_t readPoint(iconv_t handle, unsigned code) {
    char bytes[] = {static_cast<char>(code >> 8), static_cast<char>(code)};
    char buffer[8];
    char* input = bytes + (code < 256 ? 1 : 0);
    char* output = buffer;
    size_t remaining = code < 256 ? 1 : 2, available = sizeof(buffer);
    if (iconv(handle, &input, &remaining, &output, &available) == size_t(-1)) {
        if (errno != EILSEQ) throw DbError("XX000", "could not initialize COPY encoding");
        iconv(handle, nullptr, nullptr, nullptr, nullptr);
        return 0;
    }
    if (remaining || iconv(handle, nullptr, nullptr, &output, &available) == size_t(-1) ||
        output != buffer + 4 || buffer[2] || buffer[3])
        throw DbError("XX000", "invalid COPY encoding mapping");
    return static_cast<unsigned char>(buffer[0]) | (static_cast<unsigned char>(buffer[1]) << 8);
}

// Scan a run of ordinary ASCII without reading outside the caller's span.
// Subtracting 14 sets a high bit for bytes 0..13 (including NUL, CR, LF).
// A borrow cannot hide the first such byte. Handle that word bytewise.
size_t asciiSpan(const unsigned char* data, size_t size) {
    size_t pos = 0;
    while (size - pos >= sizeof(uint64_t)) {
        uint64_t word;
        std::memcpy(&word, data + pos, sizeof(word));
        if ((word | (word - 0x0e0e0e0e0e0e0e0eULL)) & 0x8080808080808080ULL) break;
        pos += sizeof(word);
    }
    return pos;
}

bool sjisKana(unsigned byte) { return byte >= 0xa1 && byte <= 0xdf; }

bool sjisPair(unsigned lead, unsigned trail) {
    return ((lead >= 0x81 && lead <= 0x9f) || (lead >= 0xe0 && lead <= 0xfc)) &&
        trail >= 0x40 && trail != 0x7f && trail <= 0xfc;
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
        size_t mapped = 0;
        for (unsigned code = 128; code < decoded.size(); ++code) {
            const unsigned trail = code & 255;
            const unsigned lead = code >> 8;
            const bool single = !lead;
            if (format == Format::Sjis) {
                // Windows CP932 also maps a private-use block that PostgreSQL omits.
                if (single ? !sjisKana(trail) : !sjisPair(lead, trail) ||
                    (lead >= 0xf0 && lead <= 0xf9)) continue;
            } else if (format == Format::EucCn || format == Format::EucKr) {
                if (lead < 0xa1 || lead > 0xfe || trail < 0xa1 || trail > 0xfe) continue;
            } else if (format == Format::Big5) {
                if (lead < 0xa1 || code > 0xf9dc || code == 0xa3e1 ||
                    (code > 0xc7fc && code < 0xc940) || trail < 0x40 ||
                    (trail > 0x7e && trail < 0xa1) || trail > 0xfe) continue;
            } else if (!single && (!gbLead(lead) || !gbTrail(trail))) {
                continue;
            } else if (single && format != Format::Single) {
                continue;
            }
            uint16_t point = readPoint(handle, code);
            // PostgreSQL includes circled Hangul and the two UHC private
            // rows even when the host converter leaves them unassigned.
            if ((kind == Format::Uhc || kind == Format::EucKr) && code == 0xa2e8)
                point = 0x327e;
            if (kind == Format::Uhc && (lead == 0xc9 || lead == 0xfe) && trail >= 0xa1)
                point = 0xe000 + (lead == 0xc9 ? 0 : 94) + trail - 0xa1;
            if (!point) continue;
            if (format == Format::Gb18030) point = gb2000Pair(code, point);
            if (format == Format::Big5) point = big5Point(code, point);
            if (point >= encoded.size()) encoded.resize(point + 1);
            if (point < 128 || (point >= 0xd800 && point <= 0xdfff))
                throw DbError("XX000", "ambiguous COPY encoding mapping");
            decoded[code] = point;
            ++mapped;
            if (encoded[point]) {
                // Prefer IBM extensions over their NEC duplicates, except
                // for symbols that already have a standard JIS spelling.
                if (kind == Format::Sjis) {
                    if (code < 0xfa40 || code == 0xfa54 || code == 0xfa5b) continue;
                } else if (kind == Format::Big5 && point == 0xfffd) {
                    continue; // The canonical replacement character is A15A.
                } else throw DbError("XX000", "ambiguous COPY encoding mapping");
            }
            encoded[point] = code;
        }
        if ((kind == Format::Gbk && mapped != 21791) ||
            (kind == Format::EucCn && mapped != 7445) ||
            (kind == Format::Sjis && mapped != 7787) ||
            (kind == Format::Big5 && mapped != 13717) ||
            (kind == Format::Uhc && mapped != 17237) ||
            (kind == Format::EucKr && mapped != 8227) ||
            (kind == Format::Gb18030 && mapped != 23940))
            throw DbError("0A000", "incompatible system character map for COPY");
        if (kind == Format::Sjis) {
            // Alternate Unicode spellings accepted only on export.
            encoded[0x00a2] = 0x8191;
            encoded[0x00a3] = 0x8192;
            encoded[0x00a5] = 0x5c;
            encoded[0x00ac] = 0x81ca;
            encoded[0x2016] = 0x8161;
            encoded[0x203e] = 0x7e;
            encoded[0x2212] = 0x817c;
            encoded[0x301c] = 0x8160;
        }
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
        if (const auto point = decoded[b[0]]) {
            U8_APPEND_UNSAFE(out, written, point);
            return 1;
        }
        if (format == Format::Single) unmappedInput();
        if (size < 2) return 0;
        const unsigned code = (b[0] << 8) | b[1];
        // Only valid byte sequences enter the table. The slow path
        // distinguishes unassigned characters from malformed input.
        if (const auto point = decoded[code]) {
            U8_APPEND_UNSAFE(out, written, point);
            return 2;
        }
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
        } else if (format == Format::Sjis) {
            if (!sjisPair(b[0], b[1])) invalidInput();
        } else if (format == Format::EucCn || format == Format::EucKr) {
            if (b[0] < 0xa1 || b[0] > 0xfe || b[1] < 0xa1 || b[1] > 0xfe) invalidInput();
        } else if (!b[1] || code == 0x8d20) {
            // PostgreSQL's GBK/BIG5/UHC verifier reserves this pair as invalid.
            // Other nonzero unassigned pairs fail during translation.
            invalidInput();
        }
        unmappedInput();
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
    if (key == "win932" || key == "mskanji") key = "sjis";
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
        {"sjis", "CP932", "shiftjis", Format::Sjis},
        {"big5", "BIG5", "win950", Format::Big5},
        {"euckr", "EUC-KR", nullptr, Format::EucKr},
        {"uhc", "CP949", "win949", Format::Uhc},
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
        "eucjis2004","eucjp","euctw","johab","muleinternal","shiftjis2004"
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
            if ((p - begin) % 8 == 0) {
                const auto run = asciiSpan(p, end - p);
                if (run) {
                    std::memcpy(out + written, p, run);
                    written += run;
                    p += run;
                    continue;
                }
            }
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
        if (byte < 128) {
            ++i;
            if (i - start == 8)
                i += asciiSpan(reinterpret_cast<const unsigned char*>(input.data() + i), input.size() - i);
            continue;
        }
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

const std::string& copyEscapeInput(const CopyEncoding& encoding, const std::string& field,
                                   std::string& scratch) {
    // SJIS maps yen and overline to ASCII backslash and tilde. They must
    // participate in escaping, unlike identical bytes inside a pair.
    if (encoding.format != Format::Sjis) return field;
    const auto start = std::min(field.find("¥"), field.find("‾"));
    if (start == std::string::npos) return field;
    scratch.assign(field, 0, start);
    scratch.reserve(field.size());
    for (size_t i = start; i < field.size();) {
        if (field.compare(i, 2, "¥") == 0) {
            scratch.push_back('\\');
            i += 2;
        } else if (field.compare(i, 3, "‾") == 0) {
            scratch.push_back('~');
            i += 3;
        } else scratch.push_back(field[i++]);
    }
    return scratch;
}

void validateCopyOutputEncoding(const CopyPlan& plan) {
    // PostgreSQL converts the marker before it reads the first row, even
    // for an empty result or when no selected field is NULL.
    if (plan.encoding) (void)copyFromUtf8(*plan.encoding, plan.nullMarker);
}

} // namespace dbms
