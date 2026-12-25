#include "commands/CopyBinary.h"
#include "commands/StoredDomainColumn.h"
#include "catalog/systables.h"
#include "common/GeometryValue.h"
#include "commands/CopyNetwork.h"
#include "common/PgLsnCodec.h"
#include "common/SqlArrayText.h"
#include "common/TemporalStorageCodec.h"
#include "network/PostgresBinary.h"
#include "network/PostgresNumeric.h"
#include "types/bytea.h"

#include <charconv>
#include <cstring>

namespace dbms {
namespace {

// All lengths and fixed-width scalars in PGCOPY use network byte order.
uint64_t unsignedValue(std::string_view bytes) {
    uint64_t value = 0;
    for (unsigned char ch : bytes) value = (value << 8) | ch;
    return value;
}

int64_t signedValue(std::string_view bytes) {
    const uint64_t value = unsignedValue(bytes);
    const unsigned bits = 8 * bytes.size();
    if (!(value >> (bits - 1))) return static_cast<int64_t>(value);
    return -1 - static_cast<int64_t>(~value & (UINT64_MAX >> (64 - bits)));
}

void appendWord(std::string& output, uint32_t value) {
    for (int shift = 24; shift >= 0; shift -= 8)
        output.push_back(static_cast<char>((value >> shift) & 0xff));
}

// Integer columns are already normalized. Write the exact network width
// into the row, avoiding a separate dynamic byte buffer for each integer.
template<class Integer>
void appendInteger(std::string& output, std::string_view value) {
    Integer number;
    const auto parsed = std::from_chars(value.data(), value.data() + value.size(), number);
    if (parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size())
        throw DbError("22P03", "could not encode binary COPY integer");
    appendWord(output, sizeof(number));
    const auto bits = static_cast<uint64_t>(number);
    for (int shift = (sizeof(number) - 1) * 8; shift >= 0; shift -= 8)
        output.push_back(static_cast<char>((bits >> shift) & 0xff));
}

void checkSize(std::string_view data, size_t size) {
    if (data.size() < size) throw DbError("08P01", "insufficient data left in message");
    if (data.size() > size) throw DbError("22P03", "incorrect binary data format");
}

template<class T, class Bits>
std::string decodeFloat(std::string_view data) {
    checkSize(data, sizeof(T));
    const auto bits = static_cast<Bits>(unsignedValue(data));
    T value;
    static_assert(sizeof(T) == sizeof(Bits));
    std::memcpy(&value, &bits, sizeof(value));
    char buffer[64];
    const auto end = std::to_chars(buffer, buffer + sizeof(buffer), value);
    if (end.ec != std::errc{}) throw DbError("22P03", "invalid floating point datum");
    return std::string(buffer, end.ptr);
}

std::string decodeIpAddress(std::string_view data, bool cidr) {
    // Check fields as network_recv reads them. An invalid family takes
    // precedence over a missing prefix or length later in the same value.
    const auto byte = [&](size_t i) -> uint8_t {
        if (i >= data.size()) throw DbError("08P01", "insufficient data left in message");
        return static_cast<uint8_t>(data[i]);
    };
    NetworkAddressValue address;
    address.family = byte(0);
    const size_t length = address.byteLength();
    if (!length) throw DbError("22P03", "invalid binary address family");
    address.bits = byte(1);
    if (address.bits > address.maxBits()) throw DbError("22P03", "invalid binary address prefix");
    // The target column selects INET or CIDR. The sender's third byte is
    // informational, even for an array element.
    if (byte(3) != length) throw DbError("22P03", "invalid binary address length");
    checkSize(data, length + 4);
    std::memcpy(address.address.data(), data.data() + 4, length);
    if (cidr && address.hasHostBits()) throw DbError("22P03", "binary cidr has nonzero host bits");
    return address.toString(cidr);
}

std::string decodeMacAddress(std::string_view data, bool extended) {
    // MACADDR8 accepts EUI-48 as well as EUI-64, inserting ff:fe in the middle.
    const size_t length = extended && data.size() != 6 ? 8 : 6;
    checkSize(data, length);
    std::array<uint8_t, 8> bytes{};
    std::memcpy(bytes.data(), data.data(), length);
    if (extended && length == 6) bytes = expandMacAddress48(bytes);
    return formatMacAddress(bytes.data(), extended ? 8 : 6);
}

// Only accept arrays for which both the stored scalar and binary codec are
// supported. The column type selects the receiver, never the OID in the file.
struct ArrayType { uint32_t array, element; };
constexpr ArrayType copyArrays[] = {
    {1000, 16}, {1001, 17}, {1005, 21}, {1007, 23}, {1009, 25}, {1016, 20},
    {1017, 600}, {1018, 601}, {1019, 602}, {1020, 603}, {1027, 604},
    {629, 628}, {719, 718},
    {1041, 869}, {651, 650}, {1040, 829}, {775, 774},
    {1021, 700}, {1022, 701}, {1182, 1082}, {1183, 1083},
    {1115, 1114}, {1185, 1184}, {1187, 1186}, {1270, 1266}, {1231, 1700},
    {2951, 2950}, {3221, pg_lsn::oid}, {3807, 3802}
};

} // namespace

uint32_t postgresBinaryArrayElement(uint32_t oid) {
    for (const auto& type : copyArrays)
        if (type.array == oid) return type.element;
    return 0;
}

namespace {
uint32_t arrayOid(uint32_t element) {
    for (const auto& type : copyArrays)
        if (type.element == element) return type.array;
    return 0;
}

std::string decodeField(uint32_t oid, std::string_view data, size_t budget);

} // namespace

std::string decodePostgresBinaryArray(uint32_t element, std::string_view data,
                                      size_t budget, const BinaryElementReceiver& custom,
                                      uint32_t declaredElementOid) {
    const auto word = [&]() -> int32_t {
        if (data.size() < 4) throw DbError("08P01", "insufficient data left in message");
        const auto value = signedValue(data.substr(0, 4));
        data.remove_prefix(4);
        return static_cast<int32_t>(value);
    };
    const auto rank = word();
    if (rank < 0) throw DbError("22P03", "invalid number of array dimensions");
    if (rank > 6) throw DbError("54000", "number of array dimensions exceeds 6");
    const auto flags = word();
    if (flags < 0 || flags > 1) throw DbError("22P03", "invalid array flags");
    const auto wireOid = static_cast<uint32_t>(word());
    // Only built-in identifiers are portable between PostgreSQL installations.
    const auto expected = declaredElementOid ? declaredElementOid : element;
    if (wireOid < 10000 && expected < 10000 && wireOid != expected)
        throw DbError("42804", "binary data has an unexpected array element type");

    std::vector<sql_array_text::Dimension> dimensions(rank);
    for (auto& dimension : dimensions) {
        dimension.length = word();
        dimension.lower = word();
    }
    int64_t count = rank ? 1 : 0;
    for (const auto& dimension : dimensions) {
        if (dimension.length < 0 || count * dimension.length > INT32_MAX)
            throw DbError("54000", "array size exceeds the maximum allowed");
        count *= dimension.length;
    }
    // Match PostgreSQL's 64-bit MaxArraySize without allocating from the count.
    if (count > 134217727) throw DbError("54000", "array size exceeds the maximum allowed");
    for (const auto& dimension : dimensions)
        if (int64_t(dimension.lower) + dimension.length > INT32_MAX)
            throw DbError("54000", "array lower bound is too large");

    std::string result = count ? sql_array_text::prefix(dimensions) : "{}";
    // A small numeric datum can expand into thousands of decimal digits.
    // Bound the expanded text including punctuation. Do not reserve space
    // based on an unverified item count or the declared lengths alone.
    result.reserve(std::min({budget, data.size(), size_t{65536}}));
    const auto add = [&](std::string_view text) {
        if (result.size() > budget || text.size() > budget - result.size())
            throw DbError("54000", "decoded array exceeds the size limit");
        result.append(text);
    };
    const auto append = [&](const auto& self, size_t depth) -> void {
        add("{");
        for (int32_t i = 0; i < dimensions[depth].length; ++i) {
            if (i) add(",");
            if (depth + 1 < dimensions.size()) {
                self(self, depth + 1);
                continue;
            }
            const auto length = word();
            if (length == -1) {
                add("NULL");
                continue;
            }
            if (length < 0 || static_cast<size_t>(length) > data.size())
                throw DbError("22P03", "invalid binary data length for array element");
            const auto cell = data.substr(0, length);
            data.remove_prefix(length);
            if (element == 21 || element == 23 || element == 20) {
                checkSize(cell, element == 21 ? 2 : element == 23 ? 4 : 8);
                char digits[21];
                const auto end = std::to_chars(digits, digits + sizeof(digits), signedValue(cell));
                add(std::string_view(digits, end.ptr - digits));
            } else {
                const auto scalar = custom ? custom(cell)
                    : decodeField(element, cell, budget - result.size());
                add(sql_array_text::quote(scalar));
            }
        }
        add("}");
    };
    if (count) append(append, 0);
    if (result.size() > budget) throw DbError("54000", "decoded array exceeds the size limit");
    if (!data.empty()) throw DbError("22P03", "incorrect binary data format for array");
    return result;
}

namespace {
std::string decodeField(uint32_t oid, std::string_view data, size_t budget) {
    using namespace temporal_storage_detail;
    switch (oid) {
        case 16:
            checkSize(data, 1);
            return data.front() ? "true" : "false";
        case 17:
            return ByteaValue::fromBytes(std::string(data)).toString();
        case 21: case 23: case 20:
            checkSize(data, oid == 21 ? 2 : oid == 23 ? 4 : 8);
            return std::to_string(signedValue(data));
        case 1560: case 1562: {
            if (data.size() < 4) throw DbError("08P01", "insufficient data left in message");
            const auto bits = unsignedValue(data.substr(0, 4));
            if (bits > INT32_MAX - 7) throw DbError("22P03", "invalid bit string length");
            data.remove_prefix(4);
            checkSize(data, (bits + 7) / 8);
            if (bits > budget) throw DbError("54000", "decoded bit string exceeds the size limit");
            std::string value(bits, '0');
            for (size_t i = 0; i < bits; ++i)
                if (data[i / 8] & (0x80U >> (i % 8))) value[i] = '1';
            return value;
        }
        case 26: case 2205: case 2206:
            checkSize(data, 4);
            return std::to_string(unsignedValue(data));
        case 650: case 869: return decodeIpAddress(data, oid == 650);
        case 774: case 829: return decodeMacAddress(data, oid == 774);
        case 700: return decodeFloat<float, uint32_t>(data);
        case 701: return decodeFloat<double, uint64_t>(data);
        case 1082: {
            checkSize(data, 4);
            const Date date = DISCONV(Date(2000, 1, 1).convert() + signedValue(data));
            if (date.year == 0) throw DbError("22008", "date out of range");
            return str(date);
        }
        case 1083: case 1266: {
            // Validate the clock before reading the offset and checking for
            // trailing bytes, in the same order as time_recv and timetz_recv.
            if (data.size() < 8) throw DbError("08P01", "insufficient data left in message");
            const auto micros = signedValue(data.substr(0, 8));
            if (micros < 0 || micros > MicrosPerDay) throw DbError("22008", "time out of range");
            if (oid == 1083) {
                checkSize(data, 8);
                return formatTimeMicros(micros);
            }
            if (data.size() < 12) throw DbError("08P01", "insufficient data left in message");
            const auto west = static_cast<int32_t>(signedValue(data.substr(8, 4)));
            if (west <= -ZonedClockOffsetLimit || west >= ZonedClockOffsetLimit)
                throw DbError("22009", "time zone displacement out of range");
            checkSize(data, 12);
            return formatZonedClock({micros, west});
        }
        case 1114: case 1184: {
            checkSize(data, 8);
            const auto micros = signedValue(data);
            // PostgreSQL uses INT64_MIN on the wire. Our storage reserves it
            // for SQL NULL and stores negative infinity one value higher.
            if (micros == INT64_MIN) return "-infinity";
            if (micros == TIMESTAMP_NEGATIVE_INFINITY)
                throw DbError("22008", "timestamp out of range");
            const auto timestamp = formatTimestampMicros(micros, oid == 1184);
            if (timestamp.empty()) throw DbError("22008", "timestamp out of range");
            return timestamp;
        }
        case 1186: {
            checkSize(data, 16);
            const auto micros = signedValue(data.substr(0, 8));
            const auto days = signedValue(data.substr(8, 4));
            const auto months = signedValue(data.substr(12));
            if (micros == INT64_MAX && days == INT32_MAX && months == INT32_MAX) return "infinity";
            if (micros == INT64_MIN && days == INT32_MIN && months == INT32_MIN) return "-infinity";
            return formatIntervalInput(months, days, micros, true);
        }
        case 1700: {
            if (data.size() < 8) throw DbError("08P01", "insufficient data left in message");
            checkSize(data, 8 + unsignedValue(data.substr(0, 2)) * 2);
            std::string text;
            if (!decodePostgresNumeric({data.begin(), data.end()}, text))
                throw DbError("22P03", "invalid binary numeric datum");
            return text;
        }
        case 2950: {
            checkSize(data, 16);
            constexpr char hex[] = "0123456789abcdef";
            std::string text;
            text.reserve(36);
            for (size_t i = 0; i < data.size(); ++i) {
                if (i == 4 || i == 6 || i == 8 || i == 10) text.push_back('-');
                const unsigned char byte = data[i];
                text.push_back(hex[byte >> 4]);
                text.push_back(hex[byte & 15]);
            }
            return text;
        }
        case pg_lsn::oid:
            checkSize(data, 8);
            return pg_lsn::format(unsignedValue(data));
        case 3802:
            if (data.empty()) throw DbError("08P01", "insufficient data left in message");
            if (data.front() != 1) throw DbError("XX000", "unsupported jsonb version number");
            data.remove_prefix(1);
            [[fallthrough]];
        case 25: case 1042: case 1043:
            if (!validUtf8(data)) throw DbError("22021", "invalid byte sequence for encoding UTF8");
            return std::string(data);
        default: {
            if (!geometryTypeNameForOid(oid))
                throw DbError("0A000", "unsupported binary COPY input type");
            std::string text;
            switch (decodeGeometryField(oid, data, text, budget)) {
                case GeometryDecodeResult::Ok: return text;
                case GeometryDecodeResult::Truncated:
                    throw DbError("08P01", "insufficient data left in message");
                case GeometryDecodeResult::TooLarge:
                    throw DbError("54000", "decoded geometry exceeds the size limit");
                case GeometryDecodeResult::Invalid:
                    throw DbError("22P03", "invalid binary geometry value");
            }
            throw DbError("XX000", "unexpected geometry decoder result");
        }
    }
}

} // namespace

bool validateBinaryCopyTypes(CopyPlan& plan) {
    if (plan.columnTypeOids.empty() || plan.columnTypeOids.size() > INT16_MAX) {
        copyError(plan, "54000", "invalid column count for binary COPY");
        return false;
    }
    for (auto oid : plan.columnTypeOids) {
        switch (oid) {
            case 16: case 17: case 20: case 21: case 23: case 25: case 26:
            case 700: case 701: case 1042: case 1043: case 1082: case 1083:
            case 1114: case 1184: case 1186: case 1266: case 1700: case 2950:
            case pg_lsn::oid: case 3802:
                break;
            default:
                if (postgresBinaryArrayElement(oid) || geometryTypeNameForOid(oid) || storedNetworkWidth(oid)) break;
                copyUnsupported(plan, "binary format for selected column type");
                return false;
        }
    }
    return true;
}

bool bindBinaryDomainElements(CopyPlan& plan, const DatumTypePtr& type) {
    if (!type || type->kind != DatumKind::Array || !type->actualOid ||
        type->actualOid != type->codecOid || !type->arrayElement) return false;
    const auto& element = *type->arrayElement;
    if (!element.actualOid || element.actualOid == element.codecOid ||
        element.kind != DatumKind::Scalar || element.enumType ||
        element.qualifiedScalarName.empty()) return false;
    plan.domainElementOids.resize(plan.columnTypeOids.size() + 1);
    plan.domainElementOids.back() = element.actualOid;
    plan.columnTypeOids.push_back(arrayOid(element.codecOid));
    return true;
}

bool bindBinaryCopyTable(CopyPlan& plan, const TableSchema& table,
                         StorageEngine& engine, const std::string& database) {
    DatumMetadataContextPtr metadata;
    for (const size_t index : plan.columnIndexes) {
        const auto& column = table.cols[index];
        if (stored_domain::hasDomainElements(column)) {
            if (!metadata) metadata = engine.prepareDatumMetadataContext(database, plan.physicalTable);
            const auto found = metadata->columns.find(column.dataName);
            if (found == metadata->columns.end() || !bindBinaryDomainElements(plan, found->second))
                throw DbError("XX001", "binary COPY lost its domain array declaration");
            continue;
        }
        // Storage uses float and double for SQL real and double precision.
        auto name = column.dataType;
        if (column.isArray && name.size() >= 2 && name.compare(name.size() - 2, 2, "[]") == 0)
            name.resize(name.size() - 2);
        const uint32_t oid = name == "float" ? 700 : name == "double" ? 701 :
            name == "blob" ? 17 :
            mapBuiltinTypeNameToOid(name);
        // Domain columns carry the resolved base declaration in dataType.
        // COPY uses that binary codec while CopyRowWriter retains the domain
        // for ordered conversion, CHECK, NOT NULL and omitted-column defaults.
        plan.columnTypeOids.push_back(column.isUnsigned ? 0 :
                                   column.isArray ? arrayOid(oid) : oid);
    }
    if (!validateBinaryCopyTypes(plan)) return false;
    if (plan.direction == CopyDirection::To) bindNetworkOffsets(plan, table);
    return true;
}

static bool beginField(std::string& output, const CopyPlan& plan, size_t index, bool isNull) {
    if (index == 0) {
        output.push_back(static_cast<char>(plan.columnTypeOids.size() >> 8));
        output.push_back(static_cast<char>(plan.columnTypeOids.size() & 0xff));
    }
    if (isNull) appendWord(output, UINT32_MAX);
    return !isNull;
}

void appendStoredNetworkField(std::string& output, const CopyPlan& plan, size_t index,
                              std::string_view row, bool isNull) {
    if (!beginField(output, plan, index, isNull)) return;
    const auto oid = plan.columnTypeOids.at(index);
    NetworkAddressValue address;
    const auto field = storedNetworkField(plan, index, row, address);
    if (oid == 829 || oid == 774) {
        appendWord(output, field.size());
        output.append(field);
        return;
    }
    // The heap has a reserved byte and 16 bytes of space for either family.
    // COPY needs the actual address length in that byte and no padding.
    const size_t length = address.byteLength();
    appendWord(output, length + 4);
    output.append(field.data(), 2);
    output.push_back(oid == 650 ? 1 : 0);
    output.push_back(static_cast<char>(length));
    output.append(field.data() + 4, length);
}

void appendBinaryCopyField(std::string& output, const CopyPlan& plan, size_t index,
                           const std::string& value, bool isNull) {
    if (!beginField(output, plan, index, isNull)) return;
    const auto oid = plan.columnTypeOids.at(index);
    if (oid == 21) return appendInteger<int16_t>(output, value);
    if (oid == 23) return appendInteger<int32_t>(output, value);
    if (oid == 20) return appendInteger<int64_t>(output, value);
    if (oid == 26) return appendInteger<uint32_t>(output, value);
    if (oid == 25 || oid == 1042 || oid == 1043) {
        if (value.size() > kMaxCopyRecordBytes) throw DbError("54000", "COPY field too large");
        appendWord(output, value.size());
        output.append(value);
        return;
    }
    std::vector<uint8_t> bytes;
    if (!encodePostgresBinaryValue(oid, value, bytes, plan.domainElementOid(index)))
        throw DbError("22P03", "could not encode binary COPY field");
    if (bytes.size() > kMaxCopyRecordBytes) throw DbError("54000", "COPY field too large");
    appendWord(output, bytes.size());
    if (!bytes.empty()) output.append(reinterpret_cast<const char*>(bytes.data()), bytes.size());
}

[[noreturn]] void CopyBinaryInput::failField(std::exception_ptr error) {
    // PostgreSQL checks domains in field order. A subsequent decoding error
    // must not mask a constraint failure or skip an earlier volatile CHECK.
    if (writer_ && !fields_.empty()) {
        CopyRowCount ignored;
        writer_->insert(fields_, rowNumber_ + 1, ignored, {}, error);
    }
    std::rethrow_exception(error);
}

void CopyBinaryInput::accept(std::string_view data, const CopyTextInput::Insert& insert) {
    try {
        if (!decodeToken(data)) return;
    } catch (const DbError&) {
        failField(std::current_exception());
    }
    if (fields_.size() == plan_.columnTypeOids.size()) {
        insert(fields_, ++rowNumber_);
        fields_.clear();
        next(Stage::Count, 2);
    } else {
        next(Stage::Length, 4);
    }
}

bool CopyBinaryInput::decodeToken(std::string_view data) {
    switch (stage_) {
        case Stage::Header: {
            if (data.substr(0, 11) != binaryCopyHeader.substr(0, 11))
                throw DbError("22P04", "COPY file signature not recognized");
            if (unsignedValue(data.substr(11, 4)) >> 16)
                throw DbError("22P04", "unrecognized critical flags in COPY file header");
            const auto extension = signedValue(data.substr(15));
            if (extension < 0) throw DbError("22P04", "invalid COPY header length");
            if (extension) next(Stage::Extension, extension);
            else next(Stage::Count, 2);
            return false;
        }
        case Stage::Count: {
            const auto count = signedValue(data);
            if (count == -1) {
                next(Stage::End, 0);
                return false;
            }
            if (count != static_cast<int64_t>(plan_.columnTypeOids.size()))
                throw DbError("22P04", "wrong field count in binary COPY row");
            rowBytes_ = 2 + 4 * plan_.columnTypeOids.size();
            expandedBytes_ = 0;
            next(Stage::Length, 4);
            return false;
        }
        case Stage::Length: {
            const auto size = signedValue(data);
            if (size < -1) throw DbError("22P04", "invalid binary COPY field size");
            if (size >= 0) {
                if (static_cast<size_t>(size) > kMaxCopyRecordBytes - rowBytes_)
                    throw DbError("54000", "COPY input row exceeds 16 MiB limit");
                rowBytes_ += size;
                next(Stage::Value, size);
                return false;
            }
            fields_.push_back({std::nullopt});
            break;
        }
        case Stage::Value: {
            const auto oid = plan_.columnTypeOids.at(fields_.size());
            if (const auto element = postgresBinaryArrayElement(oid)) {
                auto literal = decodePostgresBinaryArray(element, data, kMaxCopyRecordBytes - expandedBytes_,
                    {}, plan_.domainElementOid(fields_.size()));
                expandedBytes_ += literal.size();
                fields_.push_back({std::move(literal)});
            } else {
                auto value = decodeField(oid, data, kMaxCopyRecordBytes - expandedBytes_);
                if (geometryTypeNameForOid(oid)) expandedBytes_ += value.size();
                fields_.push_back({std::move(value)});
            }
            break;
        }
        default: throw DbError("22P04", "invalid binary COPY input");
    }
    return true;
}

void CopyBinaryInput::consume(const std::vector<uint8_t>& bytes, const CopyTextInput::Insert& insert) {
    if (bytes.empty()) return;
    std::string_view input(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    // Decode complete tokens directly, retaining only a split header, length
    // or value. Extensions are skipped without allocating from their length.
    while (!input.empty() || (stage_ == Stage::Value && needed_ == 0)) {
        if (stage_ == Stage::End)
            throw DbError("22P04", "received copy data after EOF marker");
        if (stage_ == Stage::Extension) {
            const auto skip = std::min(needed_, input.size());
            input.remove_prefix(skip);
            needed_ -= skip;
            if (!needed_) next(Stage::Count, 2);
            continue;
        }
        const auto take = std::min(needed_ - partial_.size(), input.size());
        auto part = input.substr(0, take);
        input.remove_prefix(take);
        if (!partial_.empty() || take < needed_) {
            partial_.append(part);
            if (partial_.size() != needed_) return;
            part = partial_;
        }
        accept(part, insert);
        partial_.clear();
    }
}

void CopyBinaryInput::finish() {
    // PostgreSQL also accepts EOF while waiting for the next field count.
    if (stage_ != Stage::Count && stage_ != Stage::End)
        failField(std::make_exception_ptr(DbError("22P04", "unexpected EOF in binary COPY data")));
}

} // namespace dbms
