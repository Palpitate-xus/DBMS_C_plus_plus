#include "expression/StoredRecordArrayKeyHead.h"
#include "expression/StoredRecordArrayKeys.h"

#include <cassert>
#include <iostream>
#include <string>
#include <vector>

using namespace dbms;
namespace head = dbms::record_array_key_head;

static DatumType field(uint32_t oid) {
    DatumType result;
    result.actualOid = result.codecOid = oid;
    return result;
}

static ExprValue owned(const std::string& bytes, const DatumTypePtr& declaration) {
    auto type = std::make_shared<DatumType>();
    type->kind = DatumKind::Array;
    type->actualOid = type->codecOid = 18321;
    type->arrayElement = declaration;
    auto compound = std::make_shared<CompoundDatum>();
    compound->type = type;
    compound->storedRecordArrayText = true;
    ExprValue value("public.weighted[]", bytes);
    value.compound = compound;
    compound_value_detail::retainStoredRecordArrayKey(value);
    return value;
}

int main() {
    size_t checks = 0;
    const auto numeric = [&](const std::string& a, const std::string& b) {
        const auto ka = head::number(a, 1700), kb = head::number(b, 1700);
        assert(ka && kb);
        assert((*ka == *kb) == (Numeric::fromString(a) == Numeric::fromString(b)));
        ++checks;
    };
    const std::vector<std::string> corpus = {
        "0", "-0", "000.000", "+0.0", " -.0 ", ".0", "0e10", "-0e-9",
        "1", "1.00", "0001.", "1.e0", "+001.000", " 1e0 ", "1000e-3",
        "-1", "-1.000", "-0001.", "-1000e-3",
        ".001", ".0010", "+0.00100", "1e-3", "100e-5", "0.0100",
        "5.10500", "005.105", "0.0000000001234",
        "1000", "1_000.0", "1e3", "999.0",
        "340282366920938463463374607431768211455",
        "340282366920938463463374607431768211455.000",
        "340282366920938463463374607431768211456",
        "1e999", "1e-999", "NaN", "nan", "inf", "Infinity", "-Infinity", "-inf"
    };
    for (const auto& a : corpus)
        for (const auto& b : corpus) numeric(a, b);
    for (int n = -150; n <= 150; ++n) {
        numeric(std::to_string(n) + ".0", std::to_string(n * 100) + "e-2");
        numeric(std::to_string(n) + ".1200", std::to_string(n) + ".12");
    }
    for (const auto& invalid : {"", "x", ".", "-.", "0..0", "1e9223372036854775808", "1e-1001", " 1.2 x"}) {
        assert(!head::number(invalid, 1700)); ++checks;
    }
    assert(*head::number("00042", 23) == *head::number("42", 23));
    assert(!head::number("+42", 23)); // the record's integer comparator uses from_chars
    checks += 2;

    auto record = std::make_shared<DatumType>();
    record->kind = DatumKind::Record;
    record->actualOid = record->codecOid = 18320;
    record->qualifiedScalarName = "public.weighted";
    record->recordFields = {field(1700), field(25)};
    assert(head::supported(*record));
    const std::vector<std::string> arrays = {
        "{}", "{NULL}", "{\"(,)\"}", "{\"(1.00,a)\"}", "{\"(+01.0,a)\"}",
        "{\"(1e0,b)\",NULL}", "{\"(1,x)\",\"(4,y)\"}", "[0:0]={\"(1.0,a)\"}",
        "{\"(-0,x)\"}", "{\"(NaN,x)\"}", "{\"(Infinity,x)\"}", "{\"(-1,x)\"}",
        "{{\"(1.0,a)\",NULL},{\"(2,b)\",\"(3,c)\"}}",
        "{\"(1,\\\"quoted, label\\\")\"}", "{\"(1,\\\"a\\\\b\\\")\"}",
    };
    for (const auto& text : arrays) {
        const auto key = owned(text, record);
        const auto direct = head::fromStorage(text, *record), decoded = head::fromDecoded(key, *record);
        assert(direct && decoded && *direct == *decoded);
        ++checks;
        for (const auto& other : arrays) {
            const auto candidate = owned(other, record);
            const auto otherHead = head::fromDecoded(candidate, *record);
            assert(otherHead && (*otherHead == *direct || ExprEvaluator::compareArrayValues(key, candidate) != 0));
            ++checks;
        }
    }
    assert(*head::fromStorage(arrays[3], *record) == *head::fromStorage(arrays[7], *record));
    assert(ExprEvaluator::compareArrayValues(owned(arrays[3], record), owned(arrays[7], record)) != 0);
    assert(!head::fromStorage("{\"(2,x)\",\"(5)\"}", *record)); // Malformed tail is not a negative proof.
    auto collated = owned(arrays[3], record);
    collated.collation = "C";
    assert(!head::fromDecoded(collated, *record));
    checks += 4;

    for (const auto oid : {114u, 2205u, 2206u}) {
        auto unsupported = *record;
        unsupported.recordFields.back() = field(oid);
        assert(!head::supported(unsupported)); ++checks;
    }
    auto nested = *record;
    nested.recordFields.back() = *record;
    assert(!head::supported(nested)); ++checks;
    std::cout << "STORED_RECORD_ARRAY_KEY_HEAD_COMPLETE " << checks << '\n';
}
