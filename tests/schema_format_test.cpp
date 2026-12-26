// Current schema format is single-versioned and must fail closed on corruption.

#include "commands/TableManage.h"
#include "common/DbError.h"

#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>

using namespace dbms;

// Keep this independent of the column limit. Read the first, 31st and last
// names from disk and reject malformed counts before trusting the records.
static void checkConstraintCounts(StorageEngine& engine, const std::string& database) {
    TableSchema child;
    child.tablename = "many_refs";
    child.append(makeIntColumn("parent_id", true, 0));
    constexpr int32_t uniqueCount = 32;
    for (int32_t i = 0; i < uniqueCount; ++i) {
        child.append(makeIntColumn("u" + std::to_string(i), true, 0));
        child.uniqueConstraints.push_back({0, static_cast<size_t>(i + 1)});
        child.uniqueConstraintNames.push_back("named_unique_" + std::to_string(i));
    }
    constexpr int32_t count = 257;
    for (int32_t i = 0; i < count; ++i) {
        ForeignKey key;
        key.name = "named_reference_" + std::to_string(i);
        key.colNames = {"parent_id"};
        key.refTable = "t";
        key.refCols = {"id"};
        child.appendFK(std::move(key));
    }
    assert(engine.createTable(database, child) == DBStatus::OK);
    const auto validate = [&] {
        const auto schema = engine.readPersistedSchemaForCatalog(database, child.tablename);
        assert(schema && schema->fkLen() == count);
        assert(schema->uniqueConstraints == child.uniqueConstraints);
        assert(schema->uniqueConstraintNames == child.uniqueConstraintNames);
        for (int32_t i = 0; i < count; ++i) {
            const auto& fk = schema->fks[i];
            assert(fk.name == child.fks[i].name && fk.refTable == "t");
            assert(fk.colNames == child.fks[i].colNames && fk.refCols == child.fks[i].refCols);
        }
    };
    validate();
    const auto path = std::filesystem::path(database) / "many_refs.stc";
    std::ifstream input(path, std::ios::binary);
    const std::string image{std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
    input.close();
    const auto field = [](int32_t value) {
        return std::string(reinterpret_cast<const char*>(&value), sizeof(value));
    };
    const auto records = image.find(field(count) + field(1) + "parent_id");
    const auto names = image.find(field(count) + field(0) + child.fks.front().name);
    assert(records != std::string::npos && names != std::string::npos && records < names);
    const auto unique = image.find(field(uniqueCount) + field(2) + field(0) + field(1), records);
    const auto uniqueNames = image.find(field(uniqueCount) + child.uniqueConstraintNames.front());
    assert(records < unique && unique < uniqueNames && uniqueNames < names);
    const auto last = image.find(child.fks.back().name, names);
    assert(last != std::string::npos);
    int version = 0;
    const auto write = [&](const std::string& bytes) {
        std::ofstream out(path, std::ios::binary | std::ios::trunc);
        out.write(bytes.data(), bytes.size());
        out.close();
        assert(out);
        std::filesystem::last_write_time(path, std::filesystem::file_time_type::clock::now() +
            std::chrono::seconds(++version));
    };
    const auto reject = [&](size_t offset, int32_t value) {
        auto bytes = image;
        bytes.replace(offset, sizeof(value), field(value));
        write(bytes);
        bool corrupt = false;
        try { (void)engine.readPersistedSchemaForCatalog(database, child.tablename); }
        catch (const DbError& error) { corrupt = error.sqlState() == "XX001"; }
        assert(corrupt);
    };
    reject(records, -1);
    reject(records, INT32_MAX);
    reject(records + 4, 33);
    reject(unique, -1);
    reject(unique, INT32_MAX);
    reject(unique + 4, 33);
    reject(unique + 8, -1);
    reject(unique + 12, 0);
    reject(uniqueNames, uniqueCount + 1);
    reject(names, -1);
    reject(names, count + 1);
    reject(names + 4, count);
    reject(last - 4, -1);
    reject(last - 4, 0);
    reject(last, 0);
    write(image);
    validate();
}

int main() {
    const std::string dbname = "__t_schema_format";
    std::filesystem::remove_all(dbname);
    std::filesystem::remove_all(dbname + ".txn_backup");

    {
        StorageEngine engine;
        assert(engine.createDatabase(dbname) == DBStatus::OK);

        TableSchema tbl;
        tbl.tablename = "t";
        tbl.append(makeIntColumn("id", false, 0, true));
        assert(engine.createTable(dbname, tbl) == DBStatus::OK);
        assert(engine.getTableSchema(dbname, "t").len() == 1);
        checkConstraintCounts(engine, dbname);
    }

    const auto schemaPath = std::filesystem::path(dbname) / "t.stc";
    std::string validSchema;
    {
        std::ifstream in(schemaPath, std::ios::binary);
        validSchema.assign(std::istreambuf_iterator<char>(in),
                           std::istreambuf_iterator<char>());
        // istreambuf_iterator reads the stream buffer directly and is not
        // required to set the owning stream's eofbit.  Verify the property
        // this test actually needs: a complete, error-free schema image.
        assert(!in.bad());
        assert(validSchema.size() == std::filesystem::file_size(schemaPath));
    }
    // The additional-CHECK extension is optional so databases written by the
    // immediately preceding schema format remain readable.  A schema with no
    // additional checks ends with the extension magic and a zero count.
    // The current writer also appends one identity-kind byte per column.
    constexpr size_t identityExtensionSize =
        sizeof(uint32_t) + sizeof(uint16_t) + 1;
    constexpr size_t checkExtensionSize =
        sizeof(uint32_t) + sizeof(int32_t);
    assert(validSchema.size() >= identityExtensionSize + checkExtensionSize);
    // This actual current file has RID1, preceded by empty DFT1/RLB1. Make
    // an explicit legacy-9 parser image using that validated version layout;
    // never pretend that its last seven bytes are the old IDN1 extension.
    auto legacySchema = validSchema;
    int32_t currentVersion = 0;
    std::memcpy(&currentVersion,validSchema.data(),sizeof(currentVersion));
    if(currentVersion==0x4442000A) {
        constexpr size_t suffix=6+8+12; // DFT1(0), RLB1(0), RID1(identity)
        assert(validSchema.size()>=suffix+identityExtensionSize+checkExtensionSize);
        const auto offset=validSchema.size()-suffix;
        uint32_t magic=0;uint16_t defaults=1;int32_t ranges=1;uint64_t relationId=0;
        std::memcpy(&magic,validSchema.data()+offset,4);assert(magic==0x31544644);
        std::memcpy(&defaults,validSchema.data()+offset+4,2);assert(defaults==0);
        std::memcpy(&magic,validSchema.data()+offset+6,4);assert(magic==0x31424C52);
        std::memcpy(&ranges,validSchema.data()+offset+10,4);assert(ranges==0);
        std::memcpy(&magic,validSchema.data()+offset+14,4);assert(magic==0x31444952);
        std::memcpy(&relationId,validSchema.data()+offset+18,8);assert(relationId!=0);
        legacySchema.resize(offset);
        const int32_t legacyVersion=0x44420009;
        std::memcpy(legacySchema.data(),&legacyVersion,4);
    } else assert(currentVersion==0x44420009);
    // Already-open owner tests the parser directly. A cold owner now also
    // validates every recovery schema before the caller can request one.
    StorageEngine parserOwner;
    {
        std::ofstream out(schemaPath, std::ios::binary | std::ios::trunc);
        out.write(legacySchema.data(), static_cast<std::streamsize>(
                                          legacySchema.size() -
                                          identityExtensionSize));
        assert(out);
    }
    {
        assert(parserOwner.getTableSchema(dbname, "t").len() == 1);
    }
    {
        std::ofstream out(schemaPath, std::ios::binary | std::ios::trunc);
        out.write(legacySchema.data(), static_cast<std::streamsize>(
                                          legacySchema.size() -
                                          identityExtensionSize -
                                          checkExtensionSize));
        assert(out);
    }
    {
        assert(parserOwner.getTableSchema(dbname, "t").len() == 1);
    }
    int corruptionVersion = 0;
    const auto writeCorruptDsize = [&](int32_t dsize) {
        std::ofstream out(schemaPath, std::ios::binary | std::ios::trunc);
        assert(out);
        out.write(validSchema.data(), static_cast<std::streamsize>(validSchema.size()));
        out.seekp(static_cast<std::streamoff>(sizeof(int32_t) * 2 + sizeof(uint8_t) +
                                              MAX_TYPE_NAME_LEN + MAX_COL_NAME_LEN));
        out.write(reinterpret_cast<const char*>(&dsize), sizeof(dsize));
        out.flush();
        assert(out);
        out.close();

        // Force the process-wide schema cache to observe every same-size
        // corruption, including on filesystems with coarse write timestamps.
        std::error_code ec;
        std::filesystem::last_write_time(
            schemaPath,
            std::filesystem::file_time_type::clock::now() +
                std::chrono::seconds(++corruptionVersion),
            ec);
        assert(!ec);
    };

    writeCorruptDsize(-1);
    {
        // A negative on-disk width must not wrap to SIZE_MAX.
        assert(parserOwner.getTableSchema(dbname, "t").len() == 0);
    }

    writeCorruptDsize(65536);
    {
        // Current column types never persist widths above the format limit.
        assert(parserOwner.getTableSchema(dbname, "t").len() == 0);
    }

    std::filesystem::resize_file(schemaPath, 8);
    {
        // A truncated current-format schema must not become a partially parsed
        // schema that callers could accidentally use for writes.
        assert(parserOwner.getTableSchema(dbname, "t").len() == 0);
    }

    {
        std::ofstream out(schemaPath, std::ios::binary | std::ios::trunc);
        const int32_t unsupportedMagic = 0x44420001;
        out.write(reinterpret_cast<const char*>(&unsupportedMagic), sizeof(unsupportedMagic));
    }
    {
        assert(parserOwner.getTableSchema(dbname, "t").len() == 0);
    }
    bool coldRejected=false;
    try { StorageEngine cold; }
    catch(const std::runtime_error&) { coldRejected=true; }
    assert(coldRejected);
    {std::ofstream restored(schemaPath,std::ios::binary|std::ios::trunc);
     restored.write(validSchema.data(),validSchema.size());assert(restored);}

    std::filesystem::remove_all(dbname);
    std::filesystem::remove_all(dbname + ".txn_backup");
    std::cout << "[SCHEMA FORMAT] strict current-format reads OK\n";
    return 0;
}
