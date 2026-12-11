#include "access/BPTree.h"
#include "common/RecordArrayIndexKey.h"
#include "expression/StoredRecordArrayKeys.h"

#include <cassert>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <set>

using namespace dbms;
namespace packed = dbms::record_array_index_key;

static std::string item(sql_record_text::Fields fields) {
    return sql_array_text::quote(sql_record_text::render(fields));
}

static ExprValue stored(std::string raw, const DatumTypePtr& record) {
    auto type = std::make_shared<DatumType>();
    type->kind = DatumKind::Array;
    type->actualOid = type->codecOid = 29001;
    type->arrayElement = record;
    auto compound = std::make_shared<CompoundDatum>();
    compound->type = type;
    compound->storedRecordArrayText = true;
    ExprValue value("public.parts[]", std::move(raw));
    value.compound = compound;
    compound_value_detail::retainStoredRecordArrayKey(value);
    return value;
}

int main() {
    using Field = packed::Field;
    const packed::Spec fields{uint8_t(Field::Numeric), uint8_t(Field::Integer),
        uint8_t(Field::Boolean), uint8_t(Field::Text), uint8_t(Field::BlankPadded)};
    auto type = std::make_shared<DatumType>();
    type->kind = DatumKind::Record;
    type->actualOid = type->codecOid = 29000;
    type->qualifiedScalarName = "public.parts";
    for (auto oid : {1700u, 23u, 16u, 25u, 1042u}) {
        auto& field = type->recordFields.emplace_back();
        field.actualOid = field.codecOid = oid;
    }
    const auto one = item({"1.00", "-004", "t", "0007", "x   "});
    const auto same = item({"+001e0", "-4", "yes", "0007", "x"});
    const auto other = item({"1", "-4", "TRUE", "7", "x"});
    const auto missing = item({"2", "-4", "false", "blue, box", "x"});
    const auto invalid = item({"x", "-4", "false", "blue, box", "x"});
    const auto asArray = [](const auto& element) { return "{" + element + "}"; };
    const std::vector<std::string> samples{
        "{}", "{NULL}", asArray(one), asArray(same), asArray(other),
        asArray(missing), "[0:0]=" + asArray(one),
        "{" + one + ",NULL}", "{" + same + "," + other + "}",
        asArray(item({"NaN", "0", "0", "", " "})),
        asArray(item({"nan", "0", "false", "", ""})),
        asArray(item({"-0.0", "0", "false", std::nullopt, ""})),
        asArray(item({"0e1", "0", "f", std::nullopt, ""})),
        "{{" + one + ",NULL},{" + other + "," + one + "}}"
    };
    size_t checks = 0;
    for (const auto& a : samples) {
        const auto x = stored(a, type);
        const auto key = packed::encode(fields, a);
        assert(key && key->size() == BP_KEY_LEN && key->front() == '\1');
        for (const auto& b : samples) {
            const auto compare = ExprEvaluator::compareArrayValues(x, stored(b, type));
            // No collision is expected in this sample. Uniqueness still
            // cannot depend on collision freedom.
            assert((key == packed::encode(fields, b)) == (compare == 0));
            ++checks;
        }
    }
    assert(!packed::encode(fields, asArray(invalid)));
    assert(!packed::encode(fields, "{broken"));
    assert(!packed::valid({0}));
    assert(!packed::valid(packed::Spec(packed::maxFields + 1, uint8_t(Field::Integer))));
    checks += 4;

    const auto path = std::filesystem::path("record-array-candidate-index-test.idx");
    std::filesystem::remove(path);
    {
        BPTree tree(path);
        assert(tree.open() && tree.enableRecordArrayCandidates(fields));
        assert(tree.usesRecordArrayCandidates());
        assert(tree.insertMulti(asArray(one), 1) && tree.insertMulti(asArray(other), 2));
        assert(tree.insertMulti(asArray(invalid), 3));
        assert(tree.flush());
    }
    {
        BPTree tree(path);
        assert(tree.openExisting() && tree.usesRecordArrayCandidates());
        std::vector<BPTree::LeafEntry> rows;
        const auto found = [&](const std::string& key, size_t limit = 16) {
            return tree.readRecordArrayCandidates(key, fields, limit, 12, rows);
        };
        using Result = BPTree::LeafEntriesResult;
        assert(found(asArray(same)) == Result::Complete);
        std::set<int64_t> positions;
        for (const auto& row : rows) positions.insert(row.value);
        assert(positions == (std::set<int64_t>{1, 3}));
        assert(found(asArray(same), 1) == Result::LimitExceeded && rows.empty());
        assert(found(asArray(missing)) == Result::Complete && rows.size() == 1 && rows[0].value == 3);
        assert(found(asArray(invalid)) == Result::Error && rows.empty());
        const auto a = asArray(one), b = asArray(other), duplicate = asArray(same), bad = asArray(invalid);
        using Keys = std::vector<std::reference_wrapper<const std::string>>;
        const Keys batch{a, b, duplicate, b};
        assert(tree.readRecordArrayCandidates(batch, fields, 3, 3, rows) == Result::Complete);
        positions.clear();
        for (const auto& row : rows) positions.insert(row.value);
        assert(rows.size() == 3 && positions == (std::set<int64_t>{1, 2, 3}));
        assert(tree.readRecordArrayCandidates(batch, fields, 2, 3, rows) == Result::LimitExceeded && rows.empty());
        assert(tree.readRecordArrayCandidates(batch, fields, 3, 2, rows) == Result::LimitExceeded && rows.empty());
        assert(tree.readRecordArrayCandidates(Keys{a, bad}, fields, 3, 3, rows) == Result::Error && rows.empty());
        assert(tree.readRecordArrayCandidates(Keys{}, fields, 0, 0, rows) == Result::Complete && rows.empty());
        checks += 6;
        assert(tree.readRecordArrayCandidates(asArray(same), {1}, 16, 12, rows) == Result::Error);
        assert(tree.removeMulti(asArray(same), 1));
        assert(found(asArray(one)) == Result::Complete && rows.size() == 1 && rows[0].value == 3);
        std::vector<int64_t> range;
        assert(!tree.rangeScanChecked(asArray(one), asArray(missing), range));
        assert(tree.allValuesChecked(range) && range.size() == 2);
        checks += 10;
    }
    {
        // A checksum-valid header still cannot name an unknown encoding.
        std::array<char, BP_PAGE_SIZE> header{};
        std::fstream file(path, std::ios::in | std::ios::out | std::ios::binary);
        assert(file.read(header.data(), header.size()));
        header[sizeof(bptree_format::FileHeader) + sizeof(uint16_t)] = char(99);
        bptree_format::writePageChecksum(header.data(), 0);
        file.seekp(0);
        assert(file.write(header.data(), header.size()));
        file.close();
        BPTree invalidHeader(path);
        assert(!invalidHeader.openExisting());
        ++checks;
    }
    std::filesystem::remove(path);
    std::filesystem::remove(path.string() + ".lsn");
    std::cout << "RECORD_ARRAY_INDEX_KEY_COMPLETE " << checks << '\n';
}
