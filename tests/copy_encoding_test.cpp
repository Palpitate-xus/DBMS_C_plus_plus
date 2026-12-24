#include "commands/CopyFormat.h"
#include "types/encoding_conversion.h"

#include <array>
#include <future>
#include <iostream>
#include <stdexcept>

using namespace dbms;

namespace {
size_t checks = 0;
void check(bool ok) {
    if (!ok) throw std::runtime_error("COPY encoding check " + std::to_string(checks));
    ++checks;
}

CopyPlan makePlan(const std::string& name) {
    return parseCopyPlan("COPY t FROM STDIN (FORMAT csv, ENCODING '" + name + "')");
}

void checkEastAsianEncodings() {
    for (const auto* name : {"SJIS", "Big5", "EUC_KR", "UHC"}) {
        const auto* page = makePlan(name).encoding;
        check(page != nullptr);
        const bool sjis = page == makePlan("Shift_JIS").encoding;
        const bool big5 = page == makePlan("Windows-950").encoding;
        const bool kr = page == makePlan("euc-kr").encoding;
        size_t count = 0, aliases = 0;
        for (unsigned code = 128; code <= 0xffff; ++code) {
            if (code == 256) code = 0x8000;
            const unsigned a = code >> 8, b = code & 255;
            if (sjis && a >= 0xa1 && a <= 0xdf) continue; // Single-byte kana
            const bool valid = sjis ? (a == 0 ? b >= 0xa1 && b <= 0xdf :
                ((a >= 0x81 && a <= 0x9f) || (a >= 0xe0 && a <= 0xfc)) &&
                b >= 0x40 && b <= 0xfc && b != 0x7f) :
                kr ? a >= 0xa1 && a <= 0xfe && b >= 0xa1 && b <= 0xfe :
                a && b && code != 0x8d20;
            std::string bytes;
            if (a) bytes.push_back(static_cast<char>(a));
            bytes.push_back(static_cast<char>(b));
            std::string text;
            try {
                text = copyToUtf8(*page, bytes);
            } catch (const DbError& e) {
                check(e.sqlState() == (valid ? "22P05" : "22021"));
                continue;
            }
            const auto canonical = copyFromUtf8(*page, text);
            check(valid && validUtf8(text) && copyToUtf8(*page, canonical) == text);
            ++count;
            if (canonical != bytes) ++aliases;
        }
        check(count == (sjis ? 7787u : big5 ? 13717u : kr ? 8227u : 17237u));
        check(aliases == (sjis ? 398u : big5 ? 6u : 0u));
    }

    // A bytewise scan still has to see NUL, physical line endings and
    // the first non-ASCII byte at every offset within a machine word.
    const auto* page = makePlan("WIN932").encoding;
    check(page && page == makePlan("MS_Kanji").encoding);
    check(copyFromUtf8(*page, "¥‾¢£¬‖−〜") == "\x5c~\x81\x91\x81\x92\x81\xca\x81\x61\x81\x7c\x81\x60");
    for (size_t n = 0; n < 40; ++n) {
        const std::string prefix(n, 'p'), suffix(32, 's');
        for (const auto* ending : {"\r", "\n", "\r\n"}) {
            const auto line = prefix + "\x81\x5c" + prefix + ending;
            const auto record = line + suffix;
            std::string_view remaining = record;
            CopyInputDecoder decoder;
            check(decoder.next(page, remaining) == prefix + "―" + prefix + ending);
            check(remaining == suffix);
            check(copyFromUtf8(*page, prefix + "―" + prefix + ending) == line);
        }
        const auto embedded = prefix + '\0' + suffix;
        for (bool input : {true, false}) {
            try {
                if (input) (void)copyToUtf8(*page, embedded);
                else (void)copyFromUtf8(*page, embedded);
                check(false);
            } catch (const DbError& e) {
                check(e.sqlState() == "22021");
            }
        }
    }
}

void checkChineseEncodings() {
    const auto gb = makePlan("GB18030");
    const auto gbk = makePlan("GBK");
    const auto cn = makePlan("EUC_CN");
    check(gb.encoding && gbk.encoding && cn.encoding);
    check(gbk.encoding == makePlan("Windows-936").encoding);
    check(cn.encoding == makePlan("euc-cn").encoding);
    check(makePlan("gb2312").sqlState == "22023");
    check(copyToUtf8(*gbk.encoding, "\x81\x5c\x81\x7c") == "乗亅");
    check(copyToUtf8(*gbk.encoding, "\xa1\xaa\xa1\xa4") == "—·");
    check(copyToUtf8(*cn.encoding, "\xa1\xaa\xa1\xa4") == "―・");
    check(copyToUtf8(*gb.encoding, "\xa8\xbc\x81\x35\xf4\x37") == "\ue7c7\u1e3f");

    for (const auto* page : {gb.encoding, gbk.encoding, cn.encoding}) {
        size_t mapped = 0;
        for (unsigned code = 0x8000; code <= 0xffff; ++code) {
            const unsigned a = code >> 8, b = code & 255;
            const bool wellFormed = page == gbk.encoding ? b && code != 0x8d20 :
                page == cn.encoding ? a >= 0xa1 && a <= 0xfe && b >= 0xa1 && b <= 0xfe :
                a >= 0x81 && a <= 0xfe && b >= 0x40 && b != 0x7f && b <= 0xfe;
            const std::string raw{static_cast<char>(a), static_cast<char>(b)};
            std::string utf8;
            try {
                utf8 = copyToUtf8(*page, raw);
            } catch (const DbError& e) {
                check(e.sqlState() == (wellFormed ? "22P05" : "22021"));
                continue;
            }
            check(wellFormed && validUtf8(utf8) && copyFromUtf8(*page, utf8) == raw);
            ++mapped;
        }
        check(mapped == (page == gbk.encoding ? 21791u : page == cn.encoding ? 7445u : 23940u));
    }

    // Every Unicode scalar except NUL must survive a GB18030 round trip.
    std::string unicode;
    for (uint32_t c = 1; c <= 0x10ffff; ++c)
        if (c < 0xd800 || c > 0xdfff) appendUtf8CodePoint(c, unicode);
    const auto raw = copyFromUtf8(*gb.encoding, unicode);
    check(raw.size() == 127 + 2 * 23940 + 4 * (39420 + 1048576));
    check(copyToUtf8(*gb.encoding, raw) == unicode);
    for (const std::string bad : {"\x84\x31\xa5\x30","\x8f\x39\xfe\x39",
                                  "\xe3\x32\x9a\x36","\xfe\x39\xfe\x39"}) {
        try {
            (void)copyToUtf8(*gb.encoding, bad);
            check(false);
        } catch (const DbError& e) { check(e.sqlState() == "22P05"); }
    }
    for (const std::string bad : {"\x81","\x81\x30","\x81\x30\x81","\x81\x30\x80\x30",
                                  "\x81\x30\x81\x40","\xff\x40","\x81\x7f"}) {
        try {
            (void)copyToUtf8(*gb.encoding, bad);
            check(false);
        } catch (const DbError& e) { check(e.sqlState() == "22021"); }
    }
    auto plan = gb;
    plan.columnIndexes = {0, 1};
    plan.delimiter = '|';
    const std::string record = copyFromUtf8(*plan.encoding, "乗亅|𠀀中\r\n");
    for (size_t split = 0; split <= record.size(); ++split) {
        for (bool csv : {true, false}) {
            plan.csv = csv;
            size_t rows = 0;
            auto accept = [&](CopyFields& fields, uint64_t line) {
                check(fields.size() == 2 && fields[0].value == "乗亅" && fields[1].value == "𠀀中");
                check(++rows == line);
            };
            auto run = [&](auto& input) {
                const auto mid = record.begin() + split;
                input.consume(std::vector<uint8_t>(record.begin(), mid), accept);
                input.consume(std::vector<uint8_t>(mid, record.end()), accept);
                input.finish(accept);
            };
            if (csv) {
                CopyCsvInput input(plan);
                run(input);
            } else {
                CopyTextInput input(plan);
                run(input);
            }
            check(rows == 1);
        }
    }
}
}

int main() {
    // Aliases must safely share the same mapping on concurrent first use.
    std::array<std::future<const CopyEncoding*>, 12> tasks;
    for (size_t i = 0; i < tasks.size(); ++i) {
        tasks[i] = std::async(std::launch::async, [i] {
            const auto* page = makePlan(i % 2 ? "WINDOWS-1252" : "win1252").encoding;
            if (!page || copyToUtf8(*page, "a\x80") != "a€" || copyFromUtf8(*page, "£") != "\xa3")
                throw std::runtime_error("concurrent WIN1252 conversion");
            return page;
        });
    }
    const auto* win = tasks[0].get();
    for (size_t i = 1; i < tasks.size(); ++i) check(tasks[i].get() == win);
    for (const auto* name : {"UTF-8","unicode","SQL_ASCII"}) {
        const auto plan = makePlan(name);
        check(plan.error.empty() && !plan.encoding);
    }
    for (const auto* name : {"abc","tcvn","tcvn5712","vscii"})
        check(makePlan(name).encoding == makePlan("WIN1258").encoding);
    check(makePlan("alt").encoding == makePlan("WIN866").encoding);
    check(makePlan("win").encoding == makePlan("WIN1251").encoding);
    check(makePlan("koi8").encoding == makePlan("KOI8R").encoding);
    check(makePlan("LATIN1" + std::string(57,'-')).encoding == makePlan("ISO-8859-1").encoding);
    check(makePlan("LATIN1" + std::string(58,'-')).sqlState == "22023");
    check(makePlan("windows").sqlState == "22023");
    check(makePlan("Shift_JIS").encoding != nullptr);
    check(makePlan("Shift_JIS_2004").sqlState == "0A000");
    checkEastAsianEncodings();
    checkChineseEncodings();
    check(makePlan("not-an-encoding").sqlState == "22023");

    size_t mapped = 0, missing = 0;
    for (const auto* name : {"LATIN1","LATIN2","LATIN3","LATIN4","LATIN5","LATIN6",
            "LATIN7","LATIN8","LATIN9","LATIN10","ISO_8859_5","ISO_8859_6","ISO_8859_7",
            "ISO_8859_8","KOI8R","KOI8U","WIN1250","WIN1251","WIN1252","WIN1253",
            "WIN1254","WIN1255","WIN1256","WIN1257","WIN1258","WIN874","WIN866"}) {
        auto plan = makePlan(name);
        check(plan.encoding && plan.error.empty());
        for (unsigned i = 0; i < 256; ++i) {
            const std::string raw(1, static_cast<char>(i));
            std::string utf8;
            try {
                utf8 = copyToUtf8(*plan.encoding, raw);
            } catch (const DbError& error) {
                check(i == 0 ? error.sqlState() == "22021" : i >= 128 && error.sqlState() == "22P05");
                if (i) ++missing;
                continue;
            }
            check(validUtf8(utf8) && (i >= 128 || raw == utf8));
            check(copyFromUtf8(*plan.encoding, utf8) == raw);
            if (i >= 128) ++mapped;
        }
        try {
            (void)copyFromUtf8(*plan.encoding, std::string_view("a\0b", 3));
            check(false);
        } catch (const DbError& error) {
            check(error.sqlState() == "22021");
        }
        for (const std::string text : {"🗃", "中", "\xc0\x80", "\xe2\x82"}) {
            try {
                (void)copyFromUtf8(*plan.encoding, text);
                check(false);
            } catch (const DbError& error) {
                check(error.sqlState() == (validUtf8(text) ? "22P05" : "22021"));
            }
        }
    }
    check(mapped == 3255 && missing == 201);

    auto plan = makePlan("WIN1252");
    plan.columnIndexes = {0, 1};
    const std::string bytes = "x,\x80\r\n\"\xe9\"\",\r\n\x80\",\x97\r\n";
    for (size_t split = 0; split <= bytes.size(); ++split) {
        CopyCsvInput csv(plan);
        std::vector<CopyFields> rows;
        auto insert = [&](CopyFields& row, uint64_t) { rows.push_back(row); };
        auto data = std::string_view(bytes);
        csv.consume(data.substr(0, split), insert);
        csv.consume(data.substr(split), insert);
        csv.finish(insert);
        check(rows.size() == 2 && rows[0][0].value == "x" && rows[0][1].value == "€");
        check(rows[1][0].value == "é\",\r\n€" && rows[1][1].value == "—");
    }
    for (size_t extra : {0, 1}) {
        CopyCsvInput csv(plan);
        std::string raw(kMaxCopyRecordBytes - 4 + extra, 'a');
        raw += ",\x80"; // Comma plus three UTF-8 bytes for the euro sign.
        size_t inserted = 0;
        auto insert = [&](CopyFields& fields, uint64_t) {
            check(fields[0].value->size() == kMaxCopyRecordBytes - 4 && fields[1].value == "€");
            ++inserted;
        };
        try {
            csv.consume(raw, insert);
            csv.finish(insert);
            check(!extra && inserted == 1);
        } catch (const DbError& error) {
            check(extra && error.sqlState() == "54000" && inserted == 0);
        }
    }
    std::cout << "COPY_ENCODING checks=" << checks << " mapped=" << mapped << " missing=" << missing << '\n';
}
