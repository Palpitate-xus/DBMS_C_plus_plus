// test_link_flags: -Wl,--wrap=dbms_open_query_scratch,--wrap=pread,--wrap=pwrite,--wrap=ftruncate
#include "query_scratch_probe.h"
#include "executor/BoundedSortRuns.h"

#include <cassert>
#include <cstdio>
#include <exception>
#include <filesystem>
#include <iostream>
#include <malloc.h>
#include <unistd.h>

namespace {
enum class Fault { None, Read, Write, Create, Partial, Cancel, BadHeader };
size_t liveBytes() { const auto memory = mallinfo2(); return memory.uordblks + memory.hblkhd; }
struct Observation {
    Fault fault = Fault::None;
    size_t reads = 0, writes = 0, creates = 0, truncates = 0, maxFds = 0;
    uint64_t initialExtent = 0, initialWritten = 0, mergeWritten = 0, readBytes = 0;
    bool inputDone = false, triggered = false;
    size_t baseline = 0, peak = 0, bytesCalls = 0, decoded = 0;
    bool comparisonFailure = false, decodeFailure = false;
    std::exception_ptr primary;
    SessionInterruptState* interrupt = nullptr;
    void sample() {
        const auto current = liveBytes();
        peak = std::max(peak,current > baseline ? current - baseline : 0);
    }
} observed;
bool sortFile(int fd) {
    char path[64], name[4096]; std::snprintf(path,sizeof(path),"/proc/self/fd/%d",fd);
    const auto count = ::readlink(path,name,sizeof(name)-1);
    if (count < 0) return false;
    name[count] = '\0'; return test::isQueryScratchTarget(name);
}
size_t descriptors() {
    size_t count = 0;
    for (const auto& entry : std::filesystem::directory_iterator("/proc/self/fd"))
        count += sortFile(std::stoi(entry.path().filename().string()));
    return count;
}
bool cleaned() {
    if (descriptors()) return false;
    for (const auto& entry : std::filesystem::directory_iterator("."))
        if (entry.path().filename().string().rfind(".dbms-sort-",0) == 0) return false;
    return true;
}
void reset(Fault fault = Fault::None) {
    observed = {}; observed.fault = fault; observed.baseline = liveBytes();
}
// Opaque owning test rows have no heap engine/RID or claimed database origin.
// Their binary payload, independent NULL bit and ordinal must survive the codec.
struct Row {
    int64_t key = 0;
    uint64_t ordinal = 0;
    bool isNull = false;
    std::string payload;
};
Row row(int64_t key,uint64_t ordinal,size_t width=4096,bool isNull=false) {
    Row value{key,ordinal,isNull,std::string(width,'a'+ordinal%23)};
    if (width >= 8) value.payload.replace(0,8,std::string("\0\nNULL\xce\xb2",8));
    return value;
}
bool same(const Row& value,const Row& expected) {
    return value.key == expected.key && value.ordinal == expected.ordinal &&
        value.isNull == expected.isNull && value.payload == expected.payload;
}
struct Less {
    bool operator()(const Row& a,const Row& b) const {
        if (observed.comparisonFailure) std::rethrow_exception(observed.primary);
        if (a.isNull != b.isNull) return !a.isNull;
        if (!a.isNull && a.key != b.key) return a.key < b.key;
        return a.ordinal < b.ordinal;
    }
};
struct Codec {
    size_t bytes(const Row& value) const { ++observed.bytesCalls; return sizeof(Row)+value.payload.capacity(); }
    void write(dbms::sort_detail::Writer& writer,const Row& value) const {
        writer.scalar(value.key); writer.scalar(value.ordinal);
        writer.scalar<uint8_t>(value.isNull); writer.scalar<uint64_t>(value.payload.size());
        writer.append(value.payload.data(),value.payload.size()); observed.sample();
    }
    Row read(dbms::sort_detail::Reader& reader) const {
        Row value;
        value.key = reader.scalar<int64_t>(); value.ordinal = reader.scalar<uint64_t>();
        const auto null = reader.scalar<uint8_t>();
        const auto length = reader.scalar<uint64_t>();
        if (null > 1 || length > reader.remaining() || length > std::numeric_limits<size_t>::max())
            throw dbms::DbError("58030","invalid opaque sort record");
        value.isNull = null; value.payload = reader.string(static_cast<size_t>(length));
        ++observed.decoded; observed.sample();
        if (observed.decodeFailure) std::rethrow_exception(observed.primary);
        return value;
    }
};
using Runs = dbms::sort_detail::BoundedRuns<Row,Codec,Less>;
void batchSort(std::vector<Row>& rows,const Less& less) {
    dbms::checkForQueryInterrupt(); size_t comparisons = 0;
    std::sort(rows.begin(),rows.end(),[&](const Row& a,const Row& b) {
        if ((comparisons++ & 127U) == 0) dbms::checkForQueryInterrupt();
        return less(a,b);
    });
    observed.sample(); dbms::checkForQueryInterrupt();
}
void eight(Runs& runs) {
    for (size_t i=0;i<8;++i) runs.add(row(7-i,i));
    observed.inputDone = true;
}
bool terminal(Runs& runs) {
    bool good = cleaned();
    const auto reads = observed.reads, writes = observed.writes;
    Row value;
    try { good = !runs.next(value) && !runs.next(value) && good; }
    catch (...) { good = false; }
    runs.close(); runs.close();
    return good && cleaned() && observed.reads == reads && observed.writes == writes;
}
}

extern "C" int __real_dbms_open_query_scratch();
extern "C" ssize_t __real_pread(int,void*,size_t,off_t);
extern "C" ssize_t __real_pwrite(int,const void*,size_t,off_t);
extern "C" int __real_ftruncate(int,off_t);
extern "C" int __wrap_dbms_open_query_scratch() {
    ++observed.creates;
    if (observed.fault == Fault::Create) { observed.triggered = true; errno = EMFILE; return -1; }
    const auto fd = __real_dbms_open_query_scratch();
    observed.maxFds = std::max(observed.maxFds,descriptors()); return fd;
}
extern "C" ssize_t __wrap_pwrite(int fd,const void* data,size_t size,off_t offset) {
    if (!sortFile(fd)) return __real_pwrite(fd,data,size,offset);
    ++observed.writes; observed.sample();
    if (observed.fault == Fault::Write) { observed.triggered = true; errno = ENOSPC; return -1; }
    if (observed.fault == Fault::Partial && observed.writes == 2) { errno = EINTR; return -1; }
    const auto amount = observed.fault == Fault::Partial && observed.writes == 1 ? std::min<size_t>(7,size) : size;
    const auto result = __real_pwrite(fd,data,amount,offset);
    if (result > 0) {
        if (observed.inputDone) observed.mergeWritten += result;
        else {
            observed.initialWritten += result;
            observed.initialExtent = std::max(observed.initialExtent,uint64_t(offset)+uint64_t(result));
        }
    }
    if (observed.fault == Fault::Cancel && !observed.triggered) {
        observed.triggered = true; observed.interrupt->cancelRequested.store(true);
    }
    return result;
}
extern "C" ssize_t __wrap_pread(int fd,void* data,size_t size,off_t offset) {
    if (!sortFile(fd)) return __real_pread(fd,data,size,offset);
    ++observed.reads; observed.sample();
    if (observed.fault == Fault::Read && !observed.triggered) {
        observed.triggered = true; errno = EIO; return -1;
    }
    if (observed.fault == Fault::Partial && observed.reads == 2) { errno = EINTR; return -1; }
    const auto amount = observed.fault == Fault::Partial && observed.reads == 1 ? std::min<size_t>(3,size) : size;
    const auto result = __real_pread(fd,data,amount,offset);
    if (result > 0) observed.readBytes += result;
    if (observed.fault == Fault::BadHeader && !observed.triggered &&
        result == ssize_t(sizeof(dbms::sort_detail::RunHeader))) {
        auto header = dbms::sort_detail::RunHeader{};
        std::memcpy(&header,data,sizeof(header)); header.rows = std::numeric_limits<uint64_t>::max();
        std::memcpy(data,&header,sizeof(header)); observed.triggered = true;
    }
    return result;
}
extern "C" int __wrap_ftruncate(int fd,off_t size) {
    if (sortFile(fd)) ++observed.truncates;
    return __real_ftruncate(fd,size);
}

int main() {
    size_t checked = 0, failures = 0;
    const auto check = [&](const char* label,bool good) {
        ++checked; failures += !good;
        std::cout << "BOUNDED_SORT_RUNS " << label << " passed=" << good << " peak=" << observed.peak
                  << " creates=" << observed.creates << " maxfds=" << observed.maxFds
                  << " reads=" << observed.readBytes << " initial_written=" << observed.initialWritten
                  << " merge_written=" << observed.mergeWritten << '\n';
    };
    {
        reset(); Runs runs(65536,{},Less{},std::nullopt,batchSort);
        for (size_t i=0;i<12;++i) runs.add(row(i%3,i,64,i%5==0));
        runs.finish(); Row value; size_t count = 0; bool good = !runs.spilled();
        for (int64_t key=0;key<3;++key) for (size_t i=0;i<12;++i)
            if (i%5 && int64_t(i%3)==key) { good = runs.next(value) && same(value,row(key,i,64)) && good; ++count; }
        for (const auto i : {0,5,10}) { good = runs.next(value) && same(value,row(i%3,i,64,true)) && good; ++count; }
        good = good && count == 12 && !runs.next(value) && observed.creates == 0;
        runs.close(); check("in-memory exact NULLs/binary payload/stable peers",good && cleaned());
    }
    {
        reset(); Runs runs(65536, {}, Less{}, size_t{2}, batchSort);
        runs.add(row(1, 0, 64)); runs.add(row(3, 1, 64));
        auto rejected = row(7, 2);
        const auto buffer = rejected.payload.data();
        runs.addReusable(rejected);
        bool good = rejected.payload.data() == buffer && same(rejected, row(7, 2)) &&
            observed.bytesCalls == 2;
        rejected.key = 0;
        const auto promoted = rejected;
        runs.addReusable(rejected);
        runs.finish(); Row value;
        good = runs.next(value) && same(value, promoted) && good;
        good = runs.next(value) && same(value, row(1, 0, 64)) && good;
        good = !runs.next(value) && !runs.spilled() && observed.creates == 0 && good;
        runs.close();
        check("rejected TopN input retains its reusable payload buffer", good && cleaned());
    }
    const auto unexpectedSort = [](std::vector<Row>&, const Less&) {
        throw dbms::DbError("XX000", "presorted rows entered the sorter");
    };
    {
        reset();
        observed.comparisonFailure = true;
        observed.primary = std::make_exception_ptr(dbms::DbError("XX000", "compared presorted rows"));
        Runs runs(65536, {}, Less{}, size_t{3}, unexpectedSort);
        runs.usePresortedInput();
        runs.add(row(-1, 0, 64));
        runs.add(row(-1, 1, 64));
        runs.add(row(9, 2, 64));
        runs.add(row(99, 3, 65536));
        runs.finish();
        Row value;
        bool good = runs.next(value) && same(value, row(-1, 0, 64));
        good = runs.next(value) && same(value, row(-1, 1, 64)) && good;
        good = runs.next(value) && same(value, row(9, 2, 64)) && good;
        good = !runs.next(value) && !runs.spilled() && observed.bytesCalls == 3 && good;
        runs.close();
        check("presorted TopN preserves peers without comparing", good && cleaned());
    }
    {
        reset();
        observed.comparisonFailure = true;
        observed.primary = std::make_exception_ptr(dbms::DbError("XX000", "compared presorted runs"));
        Runs runs(1024, {}, Less{}, size_t{6}, unexpectedSort);
        runs.usePresortedInput();
        for (size_t i = 0; i < 8; ++i) runs.add(row(i, i));
        observed.inputDone = true;
        runs.finish();
        Row value;
        bool good = runs.spilled() && descriptors() == 1 && observed.decoded == 1;
        for (size_t i = 0; i < 6; ++i) good = runs.next(value) && same(value, row(i, i)) && good;
        const auto reads = observed.reads;
        good = !runs.next(value) && observed.reads == reads && observed.decoded == 6 && good;
        good = observed.creates == 1 && observed.truncates == 0 && observed.bytesCalls == 6 &&
            observed.mergeWritten == sizeof(dbms::sort_detail::RunHeader) && good;
        runs.close();
        check("presorted spill uses one run and reads only the requested rows", good && cleaned());
    }
    {
        reset(Fault::BadHeader);
        Runs runs(1024, {}, Less{}, std::nullopt, unexpectedSort);
        runs.usePresortedInput();
        for (size_t i = 0; i < 4; ++i) runs.add(row(i, i));
        bool rejected = false;
        try {
            runs.finish();
        } catch (const dbms::DbError& error) {
            rejected = error.sqlState() == "58030";
        }
        check("presorted spill validates its run header and closes on error",
            rejected && observed.triggered && observed.creates == 1 && terminal(runs));
    }
    {
        reset(); Runs runs(1024,{},Less{},std::nullopt,batchSort); eight(runs); runs.finish();
        Row value; size_t count = 0; bool good = runs.spilled() && descriptors()==1;
        while (runs.next(value)) { good = count<8 && same(value,row(count,7-count)) && good; ++count; }
        const auto payload = observed.initialExtent - 8*sizeof(dbms::sort_detail::RunHeader);
        good = good && count==8 && observed.creates==2 && observed.truncates==1 && observed.maxFds<=2 &&
            observed.mergeWritten >= 2*payload && observed.mergeWritten < 2*payload+1024 &&
            observed.readBytes >= 3*payload && observed.readBytes < 3*payload+1024;
        runs.close(); check("multi-pass exact output without final write/read cycle",good && cleaned());
    }
    {
        reset(); Runs runs(65536,{},Less{},size_t(3),batchSort);
        for (size_t i=0;i<512;++i) runs.add(row(i,i,64));
        const auto counted = observed.bytesCalls; runs.finish(); Row value; bool good = !runs.spilled() && counted==3;
        for (size_t i=0;i<3;++i) good = runs.next(value) && same(value,row(i,i,64)) && good;
        good = good && !runs.next(value); runs.close();
        check("TopN rejects losers before deep byte traversal",good && cleaned());
    }
    {
        reset(); Runs runs(65536,{},Less{},size_t(20000),batchSort);
        for (size_t i=0;i<512;++i) { runs.add(row(511-i,i)); observed.sample(); }
        observed.inputDone=true; runs.finish(); Row value; size_t count=0; bool good=runs.spilled();
        while (runs.next(value)) { good = count<512 && same(value,row(count,511-count)) && good; ++count; }
        good = good && count==512 && observed.peak<512*1024 && observed.maxFds<=2;
        runs.close(); check("large LIMIT retains a byte budget instead of all rows",good && cleaned());
    }
    {
        constexpr size_t count = 517, bound = 13, width = 8192;
        const auto valueAt = [](size_t i, size_t bytes) { return row((i * 11) % 5, i, bytes, i % 71 != 0); };
        std::vector<Row> expected;
        for (size_t i = 0; i < count; ++i) expected.push_back(valueAt(i, 0));
        std::sort(expected.begin(), expected.end(), [](const Row& a, const Row& b) {
            if (a.isNull != b.isNull) return !a.isNull;
            if (!a.isNull && a.key != b.key) return a.key < b.key;
            return a.ordinal < b.ordinal;
        });
        reset(); Runs runs(65536, {}, Less{}, bound, batchSort);
        for (size_t i = 0; i < count; ++i) runs.add(valueAt(i, width));
        observed.inputDone = true;
        runs.finish();
        Row value;
        bool exact = runs.spilled() && observed.creates == 2 && observed.truncates >= 1;
        for (size_t i = 0; i < bound; ++i)
            exact = runs.next(value) && same(value, valueAt(expected[i].ordinal, width)) && exact;
        const auto reads = observed.reads;
        exact = !runs.next(value) && reads == observed.reads && exact;
        check("bounded multi-pass merge returns exact stable prefix", exact);
        runs.close();
        check("bounded multi-pass merge reads and writes less than two full passes",
              cleaned() && observed.maxFds <= 2 && observed.mergeWritten < count * width &&
              observed.readBytes < 2 * count * width);
    }
    {
        reset(); Runs runs(2048, {}, Less{}, size_t{3}, batchSort);
        runs.add(row(999, 0, 16384));
        for (size_t i = 1; i <= 1000; ++i) runs.add(row(1000 - i, i, 16));
        observed.inputDone = true; runs.finish();
        Row value;
        bool exact = runs.spilled();
        for (size_t i = 0; i < 3; ++i)
            exact = runs.next(value) && same(value, row(i, 1000 - i, 16)) && exact;
        exact = !runs.next(value) && exact;
        runs.close();
        std::cout << "MIXED_WIDTH initial=" << observed.initialWritten
                  << " final=" << observed.mergeWritten << " files=" << observed.creates << '\n';
        check("one oversized row and a bounded suffix need no intermediate merge",
              exact && cleaned() && observed.initialWritten < 16500 && observed.mergeWritten < 256 &&
              observed.creates == 1 && observed.truncates == 0);
    }
    {
        reset(); Runs runs(2048, {}, Less{}, size_t{3}, batchSort);
        runs.add(row(99, 0, 16384));
        for (size_t i = 1; i <= 3; ++i) runs.add(row(i, i, 16));
        auto rejected = row(10, 4, 8192);
        const auto bytes = observed.bytesCalls;
        const auto buffer = rejected.payload.data();
        runs.addReusable(rejected);
        bool good = runs.spilled() && bytes == observed.bytesCalls &&
            buffer == rejected.payload.data() && same(rejected, row(10, 4, 8192));
        rejected.key = -1;
        runs.addReusable(rejected);
        runs.finish(); Row value;
        good = runs.next(value) && same(value, row(-1, 4, 8192)) && good;
        for (size_t i = 1; i <= 2; ++i)
            good = runs.next(value) && same(value, row(i, i, 16)) && good;
        good = !runs.next(value) && good;
        runs.close();
        check("rejected row remains reusable after spill and can later win", good && cleaned());
    }
    {
        bool exact = true;
        const std::optional<size_t> bounds[] = {0, 1, 3, 7, 32, std::nullopt};
        for (const auto budget : {1024, 8192, 65536}) for (auto bound : bounds) {
            reset(); Runs runs(budget, {}, Less{}, bound, batchSort);
            std::vector<Row> expected;
            for (size_t i = 0; i < 231; ++i) {
                const size_t width = i % 37 == 0 ? 16384 : (i * 31) % 113;
                expected.push_back(row(int64_t(i * 17 % 9) - 4, i, width, i % 5 == 0));
                runs.add(expected.back());
            }
            std::sort(expected.begin(), expected.end(), Less{});
            runs.finish(); Row value;
            for (size_t i = 0; i < bound.value_or(expected.size()); ++i)
                exact = runs.next(value) && same(value, expected[i]) && exact;
            exact = !runs.next(value) && exact;
            runs.close();
            exact = cleaned() && exact;
        }
        check("mixed widths across budgets and bounds preserve ties and NULLs", exact);
    }
    {
        reset(); Runs runs(65536, {}, Less{}, std::nullopt, batchSort);
        for (size_t i = 0; i < 128; ++i) runs.add(row(i, i, 1024));
        runs.finish(); Row value;
        bool first = runs.next(value) && same(value, row(0, 0, 1024));
        observed.primary = std::make_exception_ptr(dbms::DbError("22012", "next comparison"));
        observed.comparisonFailure = true; bool identity = false;
        try { runs.next(value); } catch (...) { identity = std::current_exception() == observed.primary; }
        check("refill comparison failure closes all files", first && identity && terminal(runs));
    }
    {
        reset(); Runs runs(2048,{},Less{},size_t(3),batchSort);
        for (size_t i=0;i<3;++i) runs.add(row(i,i,16));
        const auto before=observed.bytesCalls; runs.add(row(999,999,16384));
        bool good = observed.bytesCalls==before && !runs.spilled();
        for (size_t i=1;i<=3;++i) runs.add(row(-int64_t(i),i+2,8192));
        runs.finish(); Row value;
        for (size_t i=3;i>0;--i) good = runs.next(value) && same(value,row(-int64_t(i),i+2,8192)) && good;
        good = good && runs.spilled() && !runs.next(value); runs.close();
        check("TopN replacement spills witnesses with distinct spooled count",good && cleaned());
    }
    {
        reset(); Runs runs(2048,{},Less{},size_t(3),batchSort);
        for (size_t i=0;i<3;++i) runs.add(row(i,i,400));
        runs.add(row(-1,3,8));
        runs.add(row(-2,4,700));
        runs.finish(); Row value;
        bool good = runs.spilled() && runs.next(value) && same(value,row(-2,4,700));
        good = runs.next(value) && same(value,row(-1,3,8)) && good;
        good = runs.next(value) && same(value,row(0,0,400)) && !runs.next(value) && good;
        runs.close(); check("replacement counts capacity retained by short-string move",good && cleaned());
    }
    {
        reset(); Runs runs(1024,{},Less{},size_t(1),batchSort); eight(runs); runs.finish();
        const auto reads=observed.reads; observed.fault=Fault::Read; Row value;
        bool good = runs.next(value) && same(value,row(0,7)) && !runs.next(value) && !runs.next(value) &&
            observed.reads==reads && !observed.triggered;
        runs.close(); check("output bound stops before pending winner refill",good && cleaned());
    }
    {
        reset(); Runs runs(1024,{},Less{},std::nullopt,batchSort); eight(runs); runs.finish();
        const auto reads=observed.reads,writes=observed.writes; observed.fault=Fault::Read; Row value;
        bool good = runs.next(value) && same(value,row(0,7)); runs.close(); runs.close();
        check("early close reads no successor",good && observed.reads==reads && observed.writes==writes && !observed.triggered && cleaned());
    }
    {
        reset(); Runs runs(1024,{},Less{},std::nullopt,batchSort); eight(runs); runs.finish();
        const auto reads=observed.reads; observed.fault=Fault::Read; Row value; size_t count=0; bool exact=false,good=true;
        try {
            if (runs.next(value)) { ++count; good=same(value,row(0,7)); }
            if (runs.next(value)) ++count;
        } catch (const dbms::DbError& error) {
            exact = error.sqlState()=="58030" && error.message()==std::string("could not read sort temporary file: ")+std::strerror(EIO);
        }
        good = good && exact && count==1 && observed.reads==reads+1 && observed.triggered;
        check("next-refill EIO preserves exact one-row prefix and terminal cleanup",terminal(runs) && good);
    }
    {
        reset(Fault::Read); Runs runs(1024,{},Less{},std::nullopt,batchSort); bool exact=false;
        try { eight(runs); runs.finish(); }
        catch (const dbms::DbError& error) { exact = error.sqlState()=="58030"; }
        check("merge setup EIO closes all descriptors",terminal(runs) && exact && observed.triggered);
    }
    {
        reset(); Runs runs(1024,{},Less{},std::nullopt,batchSort); eight(runs);
        observed.primary=std::make_exception_ptr(dbms::DbError("22012","opaque comparison failure"));
        observed.comparisonFailure=true; bool identity=false;
        try { runs.finish(); } catch (...) { identity=std::current_exception()==observed.primary; }
        check("comparison exception identity survives descriptor cleanup",terminal(runs) && identity);
    }
    {
        reset(); Runs runs(1024,{},Less{},std::nullopt,batchSort); eight(runs); runs.finish();
        observed.primary=std::make_exception_ptr(dbms::DbError("22003","opaque decode failure"));
        observed.decodeFailure=true; Row value; size_t count=0; bool identity=false;
        try { while(runs.next(value)) ++count; } catch (...) { identity=std::current_exception()==observed.primary; }
        check("codec exception is terminal and retains original identity",terminal(runs) && identity && count==1);
    }
    {
        reset(Fault::Cancel); auto prior=dbms::currentQueryInterruptState();
        auto interrupt=std::make_shared<SessionInterruptState>(); interrupt->queryActive.store(true);
        dbms::setCurrentQueryInterruptState(interrupt); observed.interrupt=interrupt.get();
        Runs runs(1024,{},Less{},std::nullopt,batchSort); bool canceled=false;
        try { eight(runs); runs.finish(); } catch (const dbms::DbError& error) { canceled=error.sqlState()=="57014"; }
        interrupt->cancelRequested.store(false);
        const bool good=terminal(runs) && canceled && observed.triggered;
        dbms::setCurrentQueryInterruptState(prior); check("real interrupt during temporary I/O",good);
    }
    {
        reset(Fault::Partial); Runs runs(1024,{},Less{},std::nullopt,batchSort); eight(runs); runs.finish();
        Row value; size_t count=0; bool good=true;
        while(runs.next(value)) { good=count<8 && same(value,row(count,7-count)) && good; ++count; }
        runs.close(); check("actual partial reads/writes and EINTR retry",good && count==8 && observed.reads>2 && observed.writes>2 && cleaned());
    }
    for (const auto fault : {Fault::Write,Fault::Create}) {
        reset(fault); Runs runs(1024,{},Less{},std::nullopt,batchSort); bool exact=false;
        try { eight(runs); runs.finish(); }
        catch (const dbms::DbError& error) { exact=error.sqlState()==(fault==Fault::Write?"53100":"53000"); }
        check(fault==Fault::Write?"ENOSPC cleanup":"EMFILE cleanup",terminal(runs) && exact && observed.triggered);
    }
    {
        reset(Fault::BadHeader); Runs runs(1024,{},Less{},std::nullopt,batchSort); bool exact=false;
        try { eight(runs); runs.finish(); } catch (const dbms::DbError& error) { exact=error.sqlState()=="58030"; }
        check("impossible on-disk run count rejected before allocation",terminal(runs) && exact && observed.triggered);
    }
    {
        reset(); Runs runs(2048, {}, Less{}, std::nullopt, unexpectedSort);
        runs.detectOrderedBatches();
        for (size_t i = 0; i < 500; ++i) runs.add(row(i/17, i, 100, i >= 477));
        observed.inputDone = true; runs.finish();
        bool good = runs.spilled() && observed.creates == 1 && observed.decoded == 1 &&
            runs.joinedBatches() > 16 && runs.orderedBatches() == runs.joinedBatches()+1;
        Row value;
        for (size_t i = 0; i < 500; ++i)
            good = runs.next(value) && same(value, row(i/17, i, 100, i >= 477)) && good;
        // One header and 500 records (key, ordinal, null flag, length, payload).
        const auto bytes = sizeof(dbms::sort_detail::RunHeader) + 500 * (8 + 8 + 1 + 8 + 100);
        good = !runs.next(value) && observed.readBytes == bytes && observed.decoded == 500 && good;
        runs.close();
        check("detected ordered batches share a run across peers and NULLs", good && cleaned());
    }
    {
        reset(); Runs runs(65536, {}, Less{}, std::nullopt, unexpectedSort);
        runs.detectOrderedBatches();
        for (size_t i = 0; i < 80; ++i) runs.add(row(79-i, i, 64));
        runs.finish();
        bool good = !runs.spilled() && runs.reversedBatches() == 1;
        Row value;
        for (size_t i = 0; i < 80; ++i)
            good = runs.next(value) && same(value, row(i, 79-i, 64)) && good;
        good = !runs.next(value) && good; runs.close();
        check("strictly decreasing batch reverses without sorting", good && cleaned());
    }
    {
        // Force inversions both at and after a flush boundary. A following
        // batch can start above the previous maximum yet end below it.
        bool good = true;
        for (size_t budget : {512, 1024, 4096, 65536}) {
            reset(); Runs runs(budget, {}, Less{}, std::nullopt, batchSort);
            runs.detectOrderedBatches();
            std::vector<Row> expected;
            for (int i = 0; i < 420; ++i) {
                int key = i < 100 ? i : i < 200 ? 300-i/2 : i%59;
                if (i == 48 || i == 77 || i == 413) key = -i;
                expected.push_back(row(key, i, i == 274 ? 5000 : 64, i > 200 && i%7 == 0));
                runs.add(expected.back());
            }
            std::sort(expected.begin(), expected.end(), Less{});
            observed.inputDone = true; runs.finish();
            Row value;
            for (const auto& target : expected) good = runs.next(value) && same(value, target) && good;
            good = !runs.next(value) && good; runs.close();
            good = cleaned() && good;
        }
        check("late inversions, oversized rows and descending peers preserve every ordinal", good);
    }
    {
        reset(); Runs runs(2048, {}, Less{}, std::nullopt, batchSort);
        runs.detectOrderedBatches();
        for (size_t i = 0; i < 64; ++i) runs.add(row(i, i, 80));
        observed.comparisonFailure = true;
        observed.primary = std::make_exception_ptr(dbms::DbError("22012","batch order check"));
        bool identity = false;
        try { runs.finish(); } catch (...) { identity = std::current_exception() == observed.primary; }
        check("order detection exception closes scratch file", identity && observed.creates == 1 && terminal(runs));
    }
    {
        reset(); Runs runs(65536, {}, Less{}, size_t{4}, batchSort);
        runs.detectOrderedBatches();
        for (int i = 0; i < 100; ++i) runs.add(row(i == 99 ? -1 : i, i, 64));
        runs.finish(); Row value;
        bool good = !runs.orderedBatches() && !runs.reversedBatches() && !runs.joinedBatches() &&
            runs.next(value) && same(value,row(-1,99,64));
        for (size_t i = 0; i < 3; ++i) good = runs.next(value) && same(value, row(i,i,64)) && good;
        good = !runs.next(value) && good; runs.close();
        check("order detection never discards a late TopN winner", good && cleaned());
    }
    for (bool timeout : {false, true}) {
        reset();
        auto prior = dbms::currentQueryInterruptState();
        auto interrupt = std::make_shared<SessionInterruptState>();
        interrupt->queryActive.store(true);
        dbms::setCurrentQueryInterruptState(interrupt);
        // Publish during the final comparison of one ordered batch. The
        // periodic check before that comparison cannot see the request.
        size_t comparisons = 0;
        const auto compare = [&](const Row& a, const Row& b) {
            if (++comparisons == 256) {
                interrupt->timeoutRequested.store(timeout);
                interrupt->cancelRequested.store(true);
            }
            return Less{}(a,b);
        };
        using CheckedRuns = dbms::sort_detail::BoundedRuns<Row,Codec,decltype(compare)>;
        CheckedRuns runs(65536, {}, compare, std::nullopt, [](auto&, const auto&) {
            throw dbms::DbError("XX000", "unexpected batch sort");
        });
        runs.detectOrderedBatches();
        for (size_t i = 0; i < 257; ++i) runs.add(row(i, i, 64));
        bool canceled = false;
        try { runs.finish(); }
        catch (const dbms::DbError& error) {
            canceled = error.sqlState()=="57014" && error.message()==(timeout
                ? "canceling statement due to statement timeout" : "canceling statement due to user request");
        }
        dbms::setCurrentQueryInterruptState(prior);
        Row value;
        const bool good = canceled && comparisons == 256 && !runs.next(value);
        runs.close();
        check(timeout ? "timeout at last ordered comparison" : "cancel at last ordered comparison", good && cleaned());
    }
    assert(checked==34);
    std::cout << "BOUNDED_SORT_RUNS_COMPLETE " << checked << " FAILURES " << failures << '\n';
    return failures?1:0;
}
