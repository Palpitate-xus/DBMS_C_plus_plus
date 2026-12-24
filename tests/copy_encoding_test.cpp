#include "commands/CopyFormat.h"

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
    check(makePlan("GB18030").sqlState == "0A000");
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
