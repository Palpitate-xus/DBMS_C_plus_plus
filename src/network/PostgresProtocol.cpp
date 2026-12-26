#include "PostgresProtocol.h"
#include "expression/ExprEvaluator.h"
#include "expression/CompoundValueOps.h"
#include "commands/TableManage.h"
#include "common/DateType.h"
#include "common/InternalCharCodec.h"
#include "common/IntegerTextCodec.h"
#include "common/TemporalStorageCodec.h"
#include "PostgresNumeric.h"
#include "PostgresBinary.h"
#include "types/bytea.h"
#include "common/NetworkValue.h"
#include "common/GeometryValue.h"
#include "types/money.h"
#include "types/xml.h"
#include "types/jsonb.h"
#include "types/tsvector.h"
#include "catalog/catalog.h"
#include "commands/AnalyzedRangeInput.h"
#include "common/SqlArrayText.h"
#include "common/PgLsnCodec.h"
#include "utils/interval.h"

#include <arpa/inet.h>
#include <algorithm>
#include <cctype>
#include <charconv>
#include <cerrno>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <string>
#include <unordered_map>

namespace dbms {

namespace {

constexpr uint32_t kProtocol30 = 0x00030000;
constexpr size_t kMaxStartupPacket = 1024 * 1024;
constexpr size_t kMaxFrontendPacket = 16 * 1024 * 1024;

uint32_t decodeUInt32(const uint8_t* bytes) {
    return (static_cast<uint32_t>(bytes[0]) << 24) |
           (static_cast<uint32_t>(bytes[1]) << 16) |
           (static_cast<uint32_t>(bytes[2]) << 8) |
           static_cast<uint32_t>(bytes[3]);
}

uint16_t decodeUInt16(const uint8_t* bytes) {
    return static_cast<uint16_t>((static_cast<uint16_t>(bytes[0]) << 8) |
                                  static_cast<uint16_t>(bytes[1]));
}

void appendRawUInt16(std::vector<uint8_t>& output, uint16_t value) {
    output.push_back(static_cast<uint8_t>((value >> 8) & 0xff));
    output.push_back(static_cast<uint8_t>(value & 0xff));
}

void appendRawUInt32(std::vector<uint8_t>& output, uint32_t value) {
    output.push_back(static_cast<uint8_t>((value >> 24) & 0xff));
    output.push_back(static_cast<uint8_t>((value >> 16) & 0xff));
    output.push_back(static_cast<uint8_t>((value >> 8) & 0xff));
    output.push_back(static_cast<uint8_t>(value & 0xff));
}

void appendRawUInt64(std::vector<uint8_t>& output, uint64_t value) {
    for (int shift = 56; shift >= 0; shift -= 8) {
        output.push_back(static_cast<uint8_t>((value >> shift) & 0xff));
    }
}

bool parseDateDays(const std::string& value, int32_t& days) {
    Date date(value.c_str());
    if (date.year == 0) return false;
    const int64_t offset = date.convert() - Date(2000, 1, 1).convert();
    if (offset < std::numeric_limits<int32_t>::min() ||
        offset > std::numeric_limits<int32_t>::max()) return false;
    days = static_cast<int32_t>(offset);
    return true;
}

bool parseTimestampMicros(const std::string& value, bool withTimeZone,
                          int64_t& micros) {
    const auto first = value.find_first_not_of(" \t\r\n\f\v");
    if (first == std::string::npos) return false;
    const auto last = value.find_last_not_of(" \t\r\n\f\v");
    std::string text = value.substr(first, last - first + 1);
    std::string lowered = text;
    std::transform(lowered.begin(), lowered.end(), lowered.begin(),
        [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    if (lowered == "infinity") {
        micros = INT64_MAX;
        return true;
    }
    if (lowered == "-infinity") {
        micros = INT64_MIN;
        return true;
    }
    const size_t separator = text.find_first_of(" Tt");
    if (separator != std::string::npos) text[separator] = ' ';
    const size_t timeStart = separator == std::string::npos ? text.size() : separator + 1;
    int64_t fraction = 0;
    const size_t dot = text.find('.', timeStart);
    if (dot != std::string::npos) {
        size_t end = text.find_first_not_of("0123456789", dot + 1);
        if (end == std::string::npos) end = text.size();
        if (end == dot + 1) return false;
        // Keep fractional seconds out of the legacy whole-second parser.
        // Checked integer rounding may carry exactly one second, including
        // across the 2000 wire epoch; it must not pass through double.
        const auto parts = parseIntervalInput("00:00:00" + text.substr(dot, end - dot));
        if (!intervalInputSqlState(parts).empty() || parts.months || parts.days ||
            parts.micros < 0 || parts.micros > 1000000) return false;
        fraction = parts.micros;
        text.erase(dot, end - dot);
    }
    int64_t seconds = parseTimestampToSeconds(text);
    // In the existing 1..9999 civil domain, zero means invalid input, not
    // the 2000 wire epoch. Never encode that failure sentinel as a date.
    if (seconds == 0 || isInfiniteTimestamp(seconds)) return false;
    if (!withTimeZone) {
        const size_t zone = text.find_first_of("+-", timeStart);
        if (zone != std::string::npos) text.erase(zone);
        else if (text.back() == 'Z' || text.back() == 'z') text.pop_back();
        // TIMESTAMP ignores a valid offset; TIMESTAMPTZ subtracts it.
        seconds = parseTimestampToSeconds(text);
        if (seconds == 0 || isInfiniteTimestamp(seconds)) return false;
    }
    const int64_t epoch = parseTimestampToSeconds("2000-01-01 00:00:00");
    const __int128 result = (static_cast<__int128>(seconds) - epoch) * 1000000 + fraction;
    if (result < std::numeric_limits<int64_t>::min() ||
        result > std::numeric_limits<int64_t>::max()) return false;
    micros = static_cast<int64_t>(result);
    return true;
}

bool parseUuidBytes(const std::string& value, std::vector<uint8_t>& bytes) {
    std::string hex;
    hex.reserve(32);
    for (char c : value) {
        if (c == '-') continue;
        if (!std::isxdigit(static_cast<unsigned char>(c))) return false;
        hex.push_back(c);
    }
    if (hex.size() != 32) return false;
    auto hexValue = [](char c) -> uint8_t {
        if (c >= '0' && c <= '9') return static_cast<uint8_t>(c - '0');
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
        return static_cast<uint8_t>(c - 'a' + 10);
    };
    bytes.clear();
    bytes.reserve(16);
    for (size_t i = 0; i < hex.size(); i += 2) {
        bytes.push_back(static_cast<uint8_t>((hexValue(hex[i]) << 4) |
                                              hexValue(hex[i + 1])));
    }
    return true;
}

#include "network/RangeBinaryDatum.inc"

bool encodeBinaryValue(const std::string& value, const PgColumnDescription& column,
                       std::vector<uint8_t>& encoded);

// The internal array representation quotes comma-containing elements.
// PostgreSQL uses a semicolon delimiter for the external BOX[] text.
bool renderBoxArray(const std::string& value, std::string& output) {
    try {
        const auto literal = sql_array_text::parse(value);
        output = sql_array_text::prefix(literal.dimensions);
        const auto render = [&](const auto& self, const sql_array_text::Literal& part, size_t level) -> bool {
            output += '{';
            for (size_t i = 0; i < part.elements.size(); ++i) {
                if (i) output += ';';
                const auto& token = part.elements[i];
                if (level + 1 < literal.dimensions.size()) {
                    if (!self(self, sql_array_text::parse(token), level + 1)) return false;
                } else if (token == "NULL") {
                    output += token;
                } else {
                    std::string box;
                    if (!normalizeGeometryText(compound_value_detail::unquote(token), "box", box, true))
                        return false;
                    output += box;
                }
            }
            output += '}';
            return true;
        };
        return render(render, literal, 0);
    } catch (const DbError&) {
        return false;
    }
}

template<class Integer>
bool appendArrayInteger(std::string_view text, std::vector<uint8_t>& encoded) {
    Integer value;
    const auto parsed = std::from_chars(text.data(), text.data() + text.size(), value);
    if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size()) return false;
    appendRawUInt32(encoded, sizeof(value));
    if constexpr (sizeof(value) == 2) appendRawUInt16(encoded, static_cast<uint16_t>(value));
    if constexpr (sizeof(value) == 4) appendRawUInt32(encoded, static_cast<uint32_t>(value));
    if constexpr (sizeof(value) == 8) appendRawUInt64(encoded, static_cast<uint64_t>(value));
    return true;
}

// int2vector and oidvector use space-separated text, but binary output
// is a one-dimensional PostgreSQL array whose lower bound is zero.
bool encodeCatalogVector(std::string_view text, uint32_t oid, std::vector<uint8_t>& encoded) {
    const auto count = text.empty() ? 0 : 1 + std::count(text.begin(), text.end(), ' ');
    if (count > std::numeric_limits<int32_t>::max() || (!text.empty() && text.back() == ' ')) return false;
    const auto start = encoded.size();
    appendRawUInt32(encoded, 1);
    appendRawUInt32(encoded, 0);
    appendRawUInt32(encoded, oid == 22 ? 21 : 26);
    appendRawUInt32(encoded, static_cast<uint32_t>(count));
    appendRawUInt32(encoded, 0);
    while (!text.empty()) {
        const auto end = text.find(' ');
        const auto element = text.substr(0, end);
        if (!(oid == 22 ? appendArrayInteger<int16_t>(element, encoded)
                        : appendArrayInteger<uint32_t>(element, encoded))) {
            encoded.resize(start);
            return false;
        }
        if (end == std::string_view::npos) break;
        text.remove_prefix(end + 1);
    }
    return true;
}

// Write a single primitive element, including its length. A false result
// leaves the buffer unchanged so other types and noncanonical spellings can
// still use the ordinary scalar codec.
bool appendSimpleArrayElement(uint32_t oid, std::string_view value,
                              std::vector<uint8_t>& encoded) {
    switch (oid) {
        case 21: return appendArrayInteger<int16_t>(value, encoded);
        case 23: return appendArrayInteger<int32_t>(value, encoded);
        case 20: return appendArrayInteger<int64_t>(value, encoded);
        case 25:
            if (value.size() > static_cast<size_t>(INT32_MAX)) return false;
            appendRawUInt32(encoded, static_cast<uint32_t>(value.size()));
            encoded.insert(encoded.end(), value.begin(), value.end());
            return true;
        default: return false;
    }
}

bool encodeBinaryArray(const std::string& value, const PgColumnDescription& column,
                       uint32_t elementOid, std::vector<uint8_t>& encoded,
                       uint32_t declaredElementOid = 0) {
    // parseFlat validates the complete shape once. The spans borrow from
    // value, including for multidimensional arrays and quoted text.
    const auto array = sql_array_text::parseFlat(value);
    constexpr size_t limit = INT32_MAX;
    if (array.elements.size() > limit / 4) return false;
    appendRawUInt32(encoded, static_cast<uint32_t>(array.dimensions.size()));
    appendRawUInt32(encoded, array.hasNull ? 1 : 0);
    appendRawUInt32(encoded, declaredElementOid ? declaredElementOid : elementOid);
    for (const auto& dimension : array.dimensions) {
        appendRawUInt32(encoded, static_cast<uint32_t>(dimension.length));
        appendRawUInt32(encoded, static_cast<uint32_t>(dimension.lower));
    }
    PgColumnDescription element = column;
    element.typeOid = elementOid;
    std::vector<uint8_t> bytes;
    for (const auto& field : array.elements) {
        if (encoded.size() > limit - 4) return false;
        if (field.isNull()) {
            appendRawUInt32(encoded, UINT32_MAX);
            continue;
        }
        if (!field.escaped) {
            if (elementOid == 25 && field.bytes.size() > limit - encoded.size() - 4) return false;
            if (appendSimpleArrayElement(elementOid, field.bytes, encoded)) continue;
        }
        bytes.clear();
        if (!encodeBinaryValue(*field.decode(), element, bytes) ||
            bytes.size() > limit - encoded.size() - 4) return false;
        appendRawUInt32(encoded, static_cast<uint32_t>(bytes.size()));
        encoded.insert(encoded.end(), bytes.begin(), bytes.end());
    }
    return encoded.size() <= limit;
}

bool encodeBinaryValue(const std::string& value, const PgColumnDescription& column,
                       std::vector<uint8_t>& encoded) {
    try {
        // enumsend carries the label bytes. The result descriptor's actual
        // catalog type admits this scalar codec; arbitrary OIDs do not.
        if (column.enumType) {
            encoded.insert(encoded.end(), value.begin(), value.end());
            return true;
        }
        // Older expression producers supply the canonical array literal.
        // Only a frozen enum-array declaration authorizes enumsend. Keep the
        // actual element OID in the array header, including for empty arrays.
        const auto& type = column.typeMetadata;
        if (type && type->kind == DatumKind::Array && type->hasBinaryOutput &&
            type->actualOid == column.typeOid && type->codecOid == column.typeOid &&
            type->arrayElement && type->arrayElement->enumType &&
            type->arrayElement->actualOid && type->arrayElement->hasBinaryOutput) {
            PgColumnDescription element;
            element.enumType = true;
            return encodeBinaryArray(value, element, type->arrayElement->actualOid, encoded);
        }
        if (column.typeOid == 22 || column.typeOid == 30)
            return encodeCatalogVector(value, column.typeOid, encoded);
        if(const auto range=analyzed_statistics::range_input::builtin(column.typeOid))
            return encodeBinaryRangeDatum(value,*range,encoded);
        // Only genuine immutable builtin catalog identities are admitted here.
        // A result name or an arbitrary user OID cannot select an array codec.
        // This shared bootstrap producer does not acquire a live catalog or do I/O.
        static const auto arrayElements = [] {
            std::unordered_map<uint32_t, uint32_t> result;
            for (const auto& row : CatalogManager::builtinTypeRows()) {
                if (row.typnamespace == 11 && row.typcategory == 'A' && row.typelem)
                    result.emplace(row.oid, row.typelem);
            }
            return result;
        }();
        const auto array = arrayElements.find(column.typeOid);
        if (array != arrayElements.end()) {
            return encodeBinaryArray(value, column, array->second, encoded);
        }
        if (geometryTypeNameForOid(column.typeOid)) {
            return encodeGeometryBinary(value, column.typeOid, encoded);
        }
        switch (column.typeOid) {
            case 142: {
                if (!validateXml(value, XmlParseMode::Content).ok) return false;
                encoded.assign(value.begin(), value.end());
                return true;
            }
            case 17: {
                ByteaValue bytea;
                if (!ByteaValue::parse(value, bytea)) return false;
                const auto& bytes = bytea.bytes();
                encoded.insert(encoded.end(), bytes.begin(), bytes.end());
                return true;
            }
            case 16: {
                if (value == "true" || value == "t" || value == "1") encoded.push_back(1);
                else if (value == "false" || value == "f" || value == "0") encoded.push_back(0);
                else return false;
                return true;
            }
            case 18:
                encoded.push_back(parseInternalCharByte(value));
                return true;
            case 21: case 23: case 20: {
                // A prefix parse would silently send 0 for 0x10 or 12 for
                // a corrupt "12x". Require the full declared-width integer.
                const unsigned bits = column.typeOid == 21 ? 16 : column.typeOid == 23 ? 32 : 64;
                const auto parsed = parsePostgresIntegerText(value, bits);
                if (parsed.error != IntegerTextError::None) return false;
                if (bits == 16) appendRawUInt16(encoded, static_cast<uint16_t>(parsed.value));
                else if (bits == 32) appendRawUInt32(encoded, static_cast<uint32_t>(parsed.value));
                else appendRawUInt64(encoded, static_cast<uint64_t>(parsed.value));
                return true;
            }
            case 26: {
                // oid_send is an unsigned four-byte datum, not int4 or a
                // host-sized long. Only canonical typed output is accepted.
                uint32_t number=0;
                const auto parsed=std::from_chars(value.data(),value.data()+value.size(),number);
                if(parsed.ec!=std::errc{} || parsed.ptr!=value.data()+value.size())return false;
                appendRawUInt32(encoded,number);
                return true;
            }
            case pg_lsn::oid: {
                const auto position = pg_lsn::parse(value);
                if (!position) return false;
                appendRawUInt64(encoded, *position);
                return true;
            }
            case 700: {
                errno = 0;
                char* end = nullptr;
                const float number = std::strtof(value.c_str(), &end);
                // libc also sets ERANGE for a representable subnormal.
                // Reject only genuine overflow/underflow, not a nonzero
                // float that the typed input path has already preserved.
                if (end == value.c_str() || end != value.c_str() + value.size() ||
                    (errno == ERANGE && (number == 0.0f || std::isinf(number)))) return false;
                uint32_t bits = 0;
                std::memcpy(&bits, &number, sizeof(bits));
                appendRawUInt32(encoded, bits);
                return true;
            }
            case 701: {
                errno = 0;
                char* end = nullptr;
                const double number = std::strtod(value.c_str(), &end);
                if (end == value.c_str() || end != value.c_str() + value.size() ||
                    (errno == ERANGE && (number == 0.0 || std::isinf(number)))) return false;
                uint64_t bits = 0;
                std::memcpy(&bits, &number, sizeof(bits));
                appendRawUInt64(encoded, bits);
                return true;
            }
            case 790: {
                Money money;
                if (!Money::parse(value, money, column.moneyLocale)) return false;
                appendRawUInt64(encoded,
                    static_cast<uint64_t>(money.minorUnits()));
                return true;
            }
            case 1082: {
                int32_t days = 0;
                if (!parseDateDays(value, days)) return false;
                appendRawUInt32(encoded, static_cast<uint32_t>(days));
                return true;
            }
            case 1083: {
                const auto clock = temporal_storage_detail::parseClockMicros(value);
                if (!clock) return false;
                appendRawUInt64(encoded, static_cast<uint64_t>(*clock));
                return true;
            }
            case 1266: {
                const auto clock = temporal_storage_detail::parseZonedClock(value);
                if (!clock) return false;
                // timetz_send keeps the local clock and seconds-west offset.
                appendRawUInt64(encoded, static_cast<uint64_t>(clock->localMicros));
                appendRawUInt32(encoded, static_cast<uint32_t>(clock->secondsWest));
                return true;
            }
            case 1114: case 1184: {
                int64_t micros = 0;
                if (!parseTimestampMicros(value, column.typeOid == 1184, micros)) return false;
                appendRawUInt64(encoded, static_cast<uint64_t>(micros));
                return true;
            }
            case 1186: {
                // interval_send preserves calendar fields independently from
                // the signed microsecond clock. Do not flatten days/months
                // into elapsed time or round the int64 clock through double.
                const auto first = value.find_first_not_of(" \t\r\n\f\v");
                if (first == std::string::npos) return false;
                const auto last = value.find_last_not_of(" \t\r\n\f\v");
                std::string token = value.substr(first, last - first + 1);
                std::transform(token.begin(), token.end(), token.begin(),
                    [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
                int64_t micros;
                int32_t days, months;
                if (token == "infinity" || token == "+infinity" || token == "-infinity") {
                    const bool negative = token.front() == '-';
                    micros = negative ? std::numeric_limits<int64_t>::min() : std::numeric_limits<int64_t>::max();
                    days = months = negative ? std::numeric_limits<int32_t>::min() : std::numeric_limits<int32_t>::max();
                } else {
                    const auto parts = parseIntervalInput(value);
                    if (!intervalInputSqlState(parts).empty()) return false;
                    micros = parts.micros;
                    days = static_cast<int32_t>(parts.days);
                    months = static_cast<int32_t>(parts.months);
                }
                appendRawUInt64(encoded, static_cast<uint64_t>(micros));
                appendRawUInt32(encoded, static_cast<uint32_t>(days));
                appendRawUInt32(encoded, static_cast<uint32_t>(months));
                return true;
            }
            case 1700:
                return encodePostgresNumeric(value, encoded);
            case 1560: case 1562: {
                if (std::any_of(value.begin(), value.end(),
                                [](char bit) {
                                    return bit != '0' && bit != '1';
                                }) ||
                    value.size() >
                        static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
                    return false;
                }
                appendRawUInt32(encoded, static_cast<uint32_t>(value.size()));
                for (size_t offset = 0; offset < value.size(); offset += 8) {
                    uint8_t byte = 0;
                    for (size_t bit = 0; bit < 8 && offset + bit < value.size(); ++bit) {
                        if (value[offset + bit] == '1') {
                            byte |= static_cast<uint8_t>(1U << (7U - bit));
                        }
                    }
                    encoded.push_back(byte);
                }
                return true;
            }
            case 650: case 869: {
                NetworkAddressValue address;
                const bool cidr = column.typeOid == 650;
                if (!parseNetworkAddress(value, address, cidr)) return false;
                encoded.push_back(address.family);
                encoded.push_back(address.bits);
                encoded.push_back(cidr ? 1 : 0);
                encoded.push_back(static_cast<uint8_t>(address.byteLength()));
                encoded.insert(encoded.end(), address.address.begin(),
                               address.address.begin() + address.byteLength());
                return true;
            }
            case 829: case 774: {
                const size_t length = column.typeOid == 829 ? 6 : 8;
                std::array<uint8_t, 8> address{};
                if (!parseMacAddress(value, length, address)) return false;
                encoded.insert(encoded.end(), address.begin(),
                               address.begin() + length);
                return true;
            }
            case 2950:
                return parseUuidBytes(value, encoded);
            case 3614: {
                const auto vector=TsVectorValue::parse(value).toBinary();
                encoded.insert(encoded.end(),vector.begin(),vector.end());
                return true;
            }
            case 3802: {
                const auto json=JsonbValue::parse(value).toString();
                encoded.push_back(1);
                encoded.insert(encoded.end(),json.begin(),json.end());
                return true;
            }
            case 19: // namesend is variable-length text, without NUL/padding.
            case 25: case 194: case 1042: case 1043:
                encoded.insert(encoded.end(), value.begin(), value.end());
                return true;
            default:
                return false;
        }
    } catch (...) {
        return false;
    }
}

#include "OwnedBinaryDatum.inc"
} // namespace

bool encodePostgresBinaryValue(uint32_t typeOid, const std::string& value,
                               std::vector<uint8_t>& encoded, uint32_t declaredElementOid) {
    PgColumnDescription column;
    column.typeOid = typeOid;
    encoded.clear();
    if (declaredElementOid) {
        const auto element = postgresBinaryArrayElement(typeOid);
        return element && encodeBinaryArray(value, column, element, encoded, declaredElementOid);
    }
    return encodeBinaryValue(value, column, encoded);
}

bool PostgresProtocol::readExact(void* destination, size_t length) {
    auto* bytes = static_cast<uint8_t*>(destination);
    size_t received = 0;
    while (received < length) {
        ssize_t n = socket_.recv(bytes + received, length - received);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        received += static_cast<size_t>(n);
    }
    return true;
}

bool PostgresProtocol::writeAll(const void* data, size_t length) {
    const auto* bytes = static_cast<const uint8_t*>(data);
    size_t written = 0;
    while (written < length) {
        // SSL_write accepts an int even when a row spans several gigabytes.
        const auto chunk = std::min(length - written, static_cast<size_t>(std::numeric_limits<int>::max()));
        ssize_t n = socket_.send(bytes + written, chunk);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        written += static_cast<size_t>(n);
    }
    return true;
}

bool PostgresProtocol::readStartup(PgStartupMessage& startup, std::string& error) {
    uint8_t lengthBytes[4]{};
    if (!readExact(lengthBytes, sizeof(lengthBytes))) {
        error = "connection closed while reading startup packet";
        return false;
    }
    uint32_t length = decodeUInt32(lengthBytes);
    if (length < 8 || length > kMaxStartupPacket) {
        error = "invalid startup packet length";
        return false;
    }

    std::vector<uint8_t> body(length - 4);
    if (!readExact(body.data(), body.size())) {
        error = "connection closed inside startup packet";
        return false;
    }
    startup.protocolVersion = readUInt32(body, 0);
    if ((startup.protocolVersion >> 16) != (kProtocol30 >> 16)) {
        error = "unsupported PostgreSQL protocol version";
        return false;
    }

    size_t offset = 4;
    bool terminated = false;
    while (offset < body.size()) {
        std::string key;
        if (!readCString(body, offset, key)) {
            error = "malformed startup parameter";
            return false;
        }
        if (key.empty()) {
            terminated = true;
            break;
        }
        std::string value;
        if (!readCString(body, offset, value)) {
            error = "malformed startup parameter value";
            return false;
        }
        if (key.rfind("_pq_.", 0) == 0) {
            startup.unsupportedProtocolOptions.push_back(std::move(key));
        } else {
            startup.parameters[std::move(key)] = std::move(value);
        }
    }
    if (!terminated || offset != body.size()) {
        error = "invalid startup packet layout: expected terminator as last byte";
        return false;
    }
    return true;
}

bool PostgresProtocol::readMessage(PgFrontendMessage& message, std::string& error) {
    uint8_t type = 0;
    uint8_t lengthBytes[4]{};
    if (!readExact(&type, sizeof(type)) || !readExact(lengthBytes, sizeof(lengthBytes))) {
        error = "connection closed while reading frontend message";
        return false;
    }
    uint32_t length = decodeUInt32(lengthBytes);
    if (length < 4 || length > kMaxFrontendPacket) {
        error = "invalid frontend message length";
        return false;
    }
    message.type = static_cast<char>(type);
    message.payload.resize(length - 4);
    if (!message.payload.empty() && !readExact(message.payload.data(), message.payload.size())) {
        error = "connection closed inside frontend message";
        return false;
    }
    return true;
}

ProtocolMessageReadResult PostgresProtocol::readMessageUntil(
    PgFrontendMessage& message, std::string& error,
    std::chrono::steady_clock::time_point deadline,
    const std::function<bool()>& interrupted,
    bool& partialMessage) {
    partialMessage = false;
    const auto readPart = [&](void* destination, size_t length) {
        auto* bytes = static_cast<uint8_t*>(destination);
        size_t received = 0;
        while (received < length) {
            size_t count = 0;
            bool transportProgress = false;
            const SocketReadResult readResult = socket_.recvSomeUntil(
                bytes + received, length - received, count, deadline,
                interrupted, transportProgress);
            if (transportProgress) partialMessage = true;
            if (readResult == SocketReadResult::TimedOut)
                return ProtocolMessageReadResult::TimedOut;
            if (readResult == SocketReadResult::Interrupted)
                return ProtocolMessageReadResult::Interrupted;
            if (readResult == SocketReadResult::Error || count == 0)
                return ProtocolMessageReadResult::Error;
            received += count;
        }
        return ProtocolMessageReadResult::Complete;
    };

    uint8_t type = 0;
    ProtocolMessageReadResult result = readPart(&type, sizeof(type));
    if (result != ProtocolMessageReadResult::Complete) return result;
    uint8_t lengthBytes[4]{};
    result = readPart(lengthBytes, sizeof(lengthBytes));
    if (result != ProtocolMessageReadResult::Complete) return result;
    const uint32_t length = decodeUInt32(lengthBytes);
    if (length < 4 || length > kMaxFrontendPacket) {
        error = "invalid frontend message length";
        return ProtocolMessageReadResult::Error;
    }
    message.type = static_cast<char>(type);
    message.payload.resize(length - 4);
    if (!message.payload.empty()) {
        result = readPart(message.payload.data(), message.payload.size());
        if (result != ProtocolMessageReadResult::Complete) return result;
    }
    partialMessage = false;
    return ProtocolMessageReadResult::Complete;
}

bool PostgresProtocol::sendMessage(char type, const std::vector<uint8_t>& body) {
    if (body.size() > std::numeric_limits<uint32_t>::max() - 4) return false;
    std::vector<uint8_t> packet;
    packet.reserve(1 + 4 + body.size());
    packet.push_back(static_cast<uint8_t>(type));
    appendUInt32(packet, static_cast<uint32_t>(body.size() + 4));
    packet.insert(packet.end(), body.begin(), body.end());
    return writeAll(packet.data(), packet.size());
}

ProtocolMessageWriteResult PostgresProtocol::CopyDataBatch::flush(
        std::chrono::steady_clock::time_point limit) {
    if (status_ != ProtocolMessageWriteResult::Complete || !used_) return status_;
    status_ = protocol_.socket_.sendAllUntil(
        buffer_.data(), used_, std::min(deadline_, limit), interrupted_);
    used_ = 0;
    return status_;
}

ProtocolMessageWriteResult PostgresProtocol::CopyDataBatch::append(const std::string& data) {
    if (status_ != ProtocolMessageWriteResult::Complete) return status_;
    constexpr size_t header = 1 + sizeof(uint32_t);
    if (buffer_.size() - used_ < header || data.size() > buffer_.size() - used_ - header) {
        if (flush() != ProtocolMessageWriteResult::Complete) return status_;
        if (data.size() > buffer_.size() - header) {
            // Large records go directly to the normal single-message writer.
            // No oversized allocation survives for later short records.
            status_ = protocol_.sendCopyDataUntil(data, deadline_, interrupted_);
            return status_;
        }
    }
    char* frame = buffer_.data() + used_;
    const uint32_t length = htonl(static_cast<uint32_t>(data.size() + 4));
    frame[0] = 'd';
    std::memcpy(frame + 1, &length, sizeof(length));
    std::memcpy(frame + header, data.data(), data.size());
    used_ += header + data.size();
    return used_ == buffer_.size() ? flush() : status_;
}

ProtocolMessageWriteResult PostgresProtocol::sendCopyDataUntil(
    const std::string& data,
    std::chrono::steady_clock::time_point deadline,
    const std::function<bool()>& interrupted) {
    if (data.size() > std::numeric_limits<uint32_t>::max() - 4)
        return ProtocolMessageWriteResult::Error;
    // Keep the payload in its original byte type. A range insertion from
    // char into vector<uint8_t> can convert every byte individually.
    const uint32_t networkLength = htonl(static_cast<uint32_t>(data.size() + 4));
    std::string packet;
    packet.reserve(1 + sizeof(networkLength) + data.size());
    packet.push_back('d');
    packet.append(reinterpret_cast<const char*>(&networkLength), sizeof(networkLength));
    packet.append(data);
    return socket_.sendAllUntil(
        packet.data(), packet.size(), deadline, interrupted);
}

ProtocolMessageWriteResult PostgresProtocol::sendCopyDoneUntil(
    std::chrono::steady_clock::time_point deadline,
    const std::function<bool()>& interrupted) {
    const uint8_t packet[] = {'c', 0, 0, 0, 4};
    return socket_.sendAllUntil(
        packet, sizeof(packet), deadline, interrupted);
}

namespace {

bool appendCopyResponseBody(uint8_t overallFormat,
                            const std::vector<uint16_t>& columnFormats,
                            std::vector<uint8_t>& body) {
    if (overallFormat > 1 ||
        columnFormats.size() >
            static_cast<size_t>(std::numeric_limits<uint16_t>::max())) {
        return false;
    }
    body.reserve(3 + columnFormats.size() * 2);
    body.push_back(overallFormat);
    appendRawUInt16(body, static_cast<uint16_t>(columnFormats.size()));
    for (const uint16_t format : columnFormats) {
        if (format > 1) return false;
        appendRawUInt16(body, format);
    }
    return true;
}

} // namespace

void PostgresProtocol::appendUInt16(std::vector<uint8_t>& body, uint16_t value) {
    body.push_back(static_cast<uint8_t>((value >> 8) & 0xff));
    body.push_back(static_cast<uint8_t>(value & 0xff));
}

void PostgresProtocol::appendUInt32(std::vector<uint8_t>& body, uint32_t value) {
    body.push_back(static_cast<uint8_t>((value >> 24) & 0xff));
    body.push_back(static_cast<uint8_t>((value >> 16) & 0xff));
    body.push_back(static_cast<uint8_t>((value >> 8) & 0xff));
    body.push_back(static_cast<uint8_t>(value & 0xff));
}

void PostgresProtocol::appendInt32(std::vector<uint8_t>& body, int32_t value) {
    appendUInt32(body, static_cast<uint32_t>(value));
}

void PostgresProtocol::appendCString(std::vector<uint8_t>& body, const std::string& value) {
    body.insert(body.end(), value.begin(), value.end());
    body.push_back(0);
}

uint32_t PostgresProtocol::readUInt32(const std::vector<uint8_t>& data, size_t offset) {
    if (offset > data.size() || data.size() - offset < 4) return 0;
    return decodeUInt32(data.data() + offset);
}

uint16_t PostgresProtocol::readUInt16(const std::vector<uint8_t>& data, size_t offset) {
    if (offset > data.size() || data.size() - offset < 2) return 0;
    return decodeUInt16(data.data() + offset);
}

int32_t PostgresProtocol::readInt32(const std::vector<uint8_t>& data, size_t offset) {
    return static_cast<int32_t>(readUInt32(data, offset));
}

bool PostgresProtocol::readCString(const std::vector<uint8_t>& data, size_t& offset,
                                   std::string& value) {
    if (offset > data.size()) return false;
    auto end = std::find(data.begin() + static_cast<std::ptrdiff_t>(offset), data.end(), 0);
    if (end == data.end()) return false;
    value.assign(data.begin() + static_cast<std::ptrdiff_t>(offset), end);
    offset = static_cast<size_t>(std::distance(data.begin(), end)) + 1;
    return true;
}

bool PostgresProtocol::sendAuthenticationOk() {
    std::vector<uint8_t> body;
    appendUInt32(body, 0);
    return sendMessage('R', body);
}

bool PostgresProtocol::sendAuthenticationCleartextPassword() {
    std::vector<uint8_t> body;
    appendUInt32(body, 3);
    return sendMessage('R', body);
}

bool PostgresProtocol::sendAuthenticationSasl(const std::vector<std::string>& mechanisms) {
    std::vector<uint8_t> body;
    appendUInt32(body, 10);
    for (const auto& mechanism : mechanisms) appendCString(body, mechanism);
    body.push_back(0);
    return sendMessage('R', body);
}

bool PostgresProtocol::sendAuthenticationSaslContinue(const std::string& data) {
    std::vector<uint8_t> body;
    appendUInt32(body, 11);
    body.insert(body.end(), data.begin(), data.end());
    return sendMessage('R', body);
}

bool PostgresProtocol::sendAuthenticationSaslFinal(const std::string& data) {
    std::vector<uint8_t> body;
    appendUInt32(body, 12);
    body.insert(body.end(), data.begin(), data.end());
    return sendMessage('R', body);
}

bool PostgresProtocol::sendNegotiateProtocolVersion(
    uint32_t supportedVersion,
    const std::vector<std::string>& unsupportedOptions) {
    if (unsupportedOptions.size() > std::numeric_limits<uint32_t>::max()) {
        return false;
    }
    std::vector<uint8_t> body;
    appendUInt32(body, supportedVersion);
    appendUInt32(body, static_cast<uint32_t>(unsupportedOptions.size()));
    for (const auto& option : unsupportedOptions) appendCString(body, option);
    return sendMessage('v', body);
}

bool PostgresProtocol::sendParameterStatus(const std::string& name, const std::string& value) {
    std::vector<uint8_t> body;
    appendCString(body, name);
    appendCString(body, value);
    return sendMessage('S', body);
}

bool PostgresProtocol::sendBackendKeyData(uint32_t processId, uint32_t secretKey) {
    std::vector<uint8_t> body;
    appendUInt32(body, processId);
    appendUInt32(body, secretKey);
    return sendMessage('K', body);
}

bool PostgresProtocol::sendReadyForQuery(char transactionStatus) {
    std::vector<uint8_t> body{static_cast<uint8_t>(transactionStatus)};
    return sendMessage('Z', body);
}

bool PostgresProtocol::sendErrorResponse(const std::string& severity,
                                         const std::string& sqlState,
                                         const std::string& message,
                                         const std::string& detail,
                                         const std::string& schema,
                                         const std::string& table,
                                         const std::string& constraint) {
    std::vector<uint8_t> body;
    body.push_back('S'); appendCString(body, severity);
    body.push_back('V'); appendCString(body, severity);
    body.push_back('C'); appendCString(body, sqlState.empty() ? "XX000" : sqlState);
    body.push_back('M'); appendCString(body, message);
    if (!detail.empty()) {
        body.push_back('D'); appendCString(body, detail);
    }
    if (!schema.empty()) { body.push_back('s'); appendCString(body, schema); }
    if (!table.empty()) { body.push_back('t'); appendCString(body, table); }
    if (!constraint.empty()) { body.push_back('n'); appendCString(body, constraint); }
    body.push_back(0);
    return sendMessage('E', body);
}

bool PostgresProtocol::sendErrorResponseUntil(
    const std::string& severity, const std::string& sqlState,
    const std::string& message,
    std::chrono::steady_clock::time_point deadline) {
    std::vector<uint8_t> body;
    body.push_back('S'); appendCString(body, severity);
    body.push_back('V'); appendCString(body, severity);
    body.push_back('C');
    appendCString(body, sqlState.empty() ? "XX000" : sqlState);
    body.push_back('M'); appendCString(body, message);
    body.push_back(0);
    if (body.size() > std::numeric_limits<uint32_t>::max() - 4)
        return false;
    std::vector<uint8_t> packet;
    packet.reserve(1 + 4 + body.size());
    packet.push_back(static_cast<uint8_t>('E'));
    appendUInt32(packet, static_cast<uint32_t>(body.size() + 4));
    packet.insert(packet.end(), body.begin(), body.end());
    return socket_.sendAllUntil(packet.data(), packet.size(), deadline, {}) ==
           ProtocolMessageWriteResult::Complete;
}

bool PostgresProtocol::sendNoticeResponse(const std::string& message,
                                           const std::string& severity,
                                           const std::string& sqlState,
                                           const std::string& detail) {
    std::vector<uint8_t> body;
    body.push_back('S'); appendCString(body, severity);
    body.push_back('V'); appendCString(body, severity);
    body.push_back('C'); appendCString(body, sqlState.empty() ? "00000" : sqlState);
    body.push_back('M'); appendCString(body, message);
    if (!detail.empty()) {
        body.push_back('D'); appendCString(body, detail);
    }
    body.push_back(0);
    return sendMessage('N', body);
}

bool PostgresProtocol::sendNotificationResponse(
    uint32_t senderPid, const std::string& channel,
    const std::string& payload) {
    std::vector<uint8_t> body;
    appendUInt32(body, senderPid);
    appendCString(body, channel);
    appendCString(body, payload);
    return sendMessage('A', body);
}

bool PostgresProtocol::sendEmptyQueryResponse() {
    return sendMessage('I', {});
}

bool PostgresProtocol::sendParameterDescription(const std::vector<uint32_t>& parameterTypes) {
    if (parameterTypes.size() > std::numeric_limits<uint16_t>::max()) return false;
    std::vector<uint8_t> body;
    appendUInt16(body, static_cast<uint16_t>(parameterTypes.size()));
    for (uint32_t type : parameterTypes) appendUInt32(body, type);
    return sendMessage('t', body);
}

bool PostgresProtocol::sendParseComplete() { return sendMessage('1', {}); }
bool PostgresProtocol::sendBindComplete() { return sendMessage('2', {}); }
bool PostgresProtocol::sendCloseComplete() { return sendMessage('3', {}); }
bool PostgresProtocol::sendNoData() { return sendMessage('n', {}); }
bool PostgresProtocol::sendPortalSuspended() { return sendMessage('s', {}); }

bool PostgresProtocol::sendCommandComplete(const std::string& tag) {
    std::vector<uint8_t> body;
    appendCString(body, tag);
    return sendMessage('C', body);
}

bool PostgresProtocol::sendCopyInResponse(
        uint8_t overallFormat,
        const std::vector<uint16_t>& columnFormats) {
    std::vector<uint8_t> body;
    if (!appendCopyResponseBody(overallFormat, columnFormats, body)) {
        return false;
    }
    return sendMessage('G', body);
}

bool PostgresProtocol::sendCopyOutResponse(
        uint8_t overallFormat,
        const std::vector<uint16_t>& columnFormats) {
    std::vector<uint8_t> body;
    if (!appendCopyResponseBody(overallFormat, columnFormats, body)) {
        return false;
    }
    return sendMessage('H', body);
}

bool PostgresProtocol::sendCopyData(const std::string& data) {
    return sendMessage('d', std::vector<uint8_t>(data.begin(), data.end()));
}

bool PostgresProtocol::sendCopyDone() {
    return sendMessage('c', {});
}

bool PostgresProtocol::sendRowDescription(const std::vector<PgColumnDescription>& columns) {
    if (columns.size() > std::numeric_limits<uint16_t>::max()) return false;
    std::vector<uint8_t> body;
    appendUInt16(body, static_cast<uint16_t>(columns.size()));
    for (const auto& column : columns) {
        appendCString(body, column.name);
        appendUInt32(body, column.tableOid);
        appendUInt16(body, column.attributeNumber);
        appendUInt32(body, column.typeOid);
        appendUInt16(body, static_cast<uint16_t>(column.typeSize));
        appendInt32(body, column.typeModifier);
        appendUInt16(body, static_cast<uint16_t>(column.formatCode));
    }
    return sendMessage('T', body);
}

bool PostgresProtocol::sendDataRow(const std::vector<std::string>& values) {
    std::vector<PgColumnDescription> columns(values.size());
    return sendDataRow(values, columns);
}

bool PostgresProtocol::sendDataRow(const std::vector<std::string>& values,
                                   const std::vector<PgColumnDescription>& columns) {
    return sendDataRow(values, columns, {});
}

bool PostgresProtocol::sendDataRow(
    const std::vector<std::string>& values,
    const std::vector<PgColumnDescription>& columns,
    const std::vector<bool>& nulls) {
    return sendDataRow(values,columns,nulls,nullptr);
}

bool PostgresProtocol::sendDataRow(
    const std::vector<std::string>& values,
    const std::vector<PgColumnDescription>& columns,
    const std::vector<bool>& nulls,
    const std::vector<ExprValue>* owningValues) {
    if (values.size() != columns.size()) return false;
    std::vector<uint8_t> packet;
    return appendDataRow(packet, values, columns, nulls, owningValues) &&
           writeAll(packet.data(), packet.size());
}

bool PostgresProtocol::DataRowBatch::append(const std::vector<std::string>& values,
                                           const std::vector<bool>& nulls,
                                           const std::vector<ExprValue>* owningValues) {
    if (writeFailed_) return false;
    const auto start = bytes_.size();
    try {
        if (!appendDataRow(bytes_, values, columns_, nulls, owningValues)) {
            bytes_.resize(start);
            return false;
        }
    } catch (const DbError&) {
        bytes_.resize(start);
        throw;
    }
    constexpr size_t targetBytes = 8192;
    return bytes_.size() < targetBytes || flush();
}

bool PostgresProtocol::DataRowBatch::flush() {
    if (!bytes_.empty()) {
        writeFailed_ = !protocol_.writeAll(bytes_.data(), bytes_.size());
        bytes_.clear();
    }
    return !writeFailed_;
}

bool PostgresProtocol::appendDataRow(std::vector<uint8_t>& packet,
                                     const std::vector<std::string>& values,
                                     const std::vector<PgColumnDescription>& columns,
                                     const std::vector<bool>& nulls,
                                     const std::vector<ExprValue>* owningValues) {
    const auto width = columns.size();
    if (width > std::numeric_limits<uint16_t>::max() || (!nulls.empty() && nulls.size() != width))
        return false;
    const auto start = packet.size();
    packet.push_back('D');
    appendUInt32(packet, 0);
    appendUInt16(packet, static_cast<uint16_t>(width));
    // Legacy result rows are padded or truncated to the published descriptor.
    // Their explicit NULL bitmap, when present, owns the nullness of each field.
    const std::string empty;
    for (size_t i = 0; i < width; ++i) {
        const auto& value = i < values.size() ? values[i] : empty;
        const bool isNull = nulls.empty() ? value == "NULL" : nulls[i];
        if (isNull) {
            appendInt32(packet, -1);
        } else {
            if (columns[i].formatCode == 0) {
                std::string rendered;
                std::string_view text = value;
                if (const char* geometryType =
                        geometryTypeNameForOid(columns[i].typeOid)) {
                    if (!normalizeGeometryText(value, geometryType, rendered, true)) {
                        return false;
                    }
                    text = rendered;
                } else if (columns[i].typeOid == 1020) {
                    if (!renderBoxArray(value, rendered)) return false;
                    text = rendered;
                } else if (columns[i].typeOid == pg_lsn::oid) {
                    if (const auto position = pg_lsn::parse(value)) {
                        rendered = pg_lsn::format(*position);
                        text = rendered;
                    }
                }
                if (text.size() > static_cast<size_t>(std::numeric_limits<int32_t>::max())) return false;
                appendInt32(packet, static_cast<int32_t>(text.size()));
                packet.insert(packet.end(), text.begin(), text.end());
            } else if (columns[i].formatCode == 1) {
                std::vector<uint8_t> encoded;
                if (owningValues && columns[i].typeMetadata) {
                    // Validate new carriers only for a demanded non-NULL
                    // binary cell; text and SQL NULL retain their old path.
                    if(owningValues->size()!=width || owningValues->at(i).isNull)return false;
                    if (!encodeOwnedBinaryValue(owningValues->at(i), columns[i], encoded)) return false;
                } else if (!encodeBinaryValue(value, columns[i], encoded)) return false;
                if (encoded.size() > static_cast<size_t>(std::numeric_limits<int32_t>::max())) return false;
                appendInt32(packet, static_cast<int32_t>(encoded.size()));
                packet.insert(packet.end(), encoded.begin(), encoded.end());
            } else {
                return false;
            }
        }
    }
    const auto length = packet.size() - start - 1;
    if (length > std::numeric_limits<uint32_t>::max()) return false;
    const uint32_t networkLength = htonl(static_cast<uint32_t>(length));
    std::memcpy(packet.data() + start + 1, &networkLength, sizeof(networkLength));
    return true;
}

} // namespace dbms
