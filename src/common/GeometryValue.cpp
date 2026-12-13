#include "GeometryValue.h"

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cctype>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <iomanip>
#include <limits>
#include <sstream>
#include <string_view>

namespace dbms {
namespace {

constexpr uint32_t kPointOid = 600;
constexpr uint32_t kLsegOid = 601;
constexpr uint32_t kPathOid = 602;
constexpr uint32_t kBoxOid = 603;
constexpr uint32_t kPolygonOid = 604;
constexpr uint32_t kLineOid = 628;
constexpr uint32_t kCircleOid = 718;
constexpr size_t kMaximumGeometryPoints = 1U << 20;

std::string trimGeometry(std::string_view input) {
    size_t first = 0;
    while (first < input.size() &&
           std::isspace(static_cast<unsigned char>(input[first]))) {
        ++first;
    }
    size_t last = input.size();
    while (last > first &&
           std::isspace(static_cast<unsigned char>(input[last - 1]))) {
        --last;
    }
    return std::string(input.substr(first, last - first));
}

std::string lowerGeometry(std::string value) {
    std::transform(value.begin(), value.end(), value.begin(), [](char c) {
        return static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    });
    return value;
}

bool parseGeometryNumber(std::string_view input, double& output) {
    // Stored coordinates are normally plain decimal tokens. Parse those
    // directly from the source and retain the general input spellings below.
    if (!input.empty() && ((input.front() >= '0' && input.front() <= '9') ||
                           input.front() == '-')) {
        const auto end = input.data() + input.size();
        const auto parsed = std::from_chars(input.data(), end, output);
        if (parsed.ec == std::errc() && parsed.ptr == end && std::isfinite(output)) return true;
    }
    const std::string token = trimGeometry(input);
    if (token.empty()) return false;
    const std::string lower = lowerGeometry(token);
    if (lower == "nan" || lower == "+nan" || lower == "-nan") {
        output = std::numeric_limits<double>::quiet_NaN();
        if (!token.empty() && token.front() == '-') output = -output;
        return true;
    }
    if (lower == "infinity" || lower == "+infinity") {
        output = std::numeric_limits<double>::infinity();
        return true;
    }
    if (lower == "-infinity") {
        output = -std::numeric_limits<double>::infinity();
        return true;
    }

    char* end = nullptr;
    errno = 0;
    output = std::strtod(token.c_str(), &end);
    // strtod can report ERANGE for a representable subnormal. A binary
    // coordinate formatted with to_chars must survive parsing it back.
    return end == token.c_str() + token.size() &&
           (errno != ERANGE || (output != 0.0 && std::isfinite(output)));
}

std::string formatGeometryNumber(double value) {
    if (std::isnan(value)) return "NaN";
    if (std::isinf(value)) return std::signbit(value) ? "-Infinity" : "Infinity";

    char buffer[64];
    const auto converted = std::to_chars(
        buffer, buffer + sizeof(buffer), value, std::chars_format::general);
    if (converted.ec == std::errc()) return std::string(buffer, converted.ptr);

    std::ostringstream output;
    output << std::setprecision(std::numeric_limits<double>::max_digits10)
           << value;
    return output.str();
}

bool unwrapQuotedGeometry(std::string& text) {
    text = trimGeometry(text);
    if (text.empty()) return false;
    if (text.front() == '\'' || text.back() == '\'') {
        if (text.size() < 2 || text.front() != '\'' || text.back() != '\'') {
            return false;
        }
        text = trimGeometry(std::string_view(text).substr(1, text.size() - 2));
    }
    return !text.empty();
}

// Delimiters have to be consumed at the coordinate they delimit. A separate
// bracket skeleton cannot distinguish "(1,2)" from "(1),2".
class GeometryTextReader {
public:
    explicit GeometryTextReader(const std::string& text) : text_(text) {}

    char peek() {
        skipSpace();
        return position_ < text_.size() ? text_[position_] : '\0';
    }
    bool take(char expected) {
        skipSpace();
        if (position_ == text_.size() || text_[position_] != expected) return false;
        ++position_;
        return true;
    }
    bool done() {
        skipSpace();
        return position_ == text_.size();
    }
    bool startsNestedPoint() {
        skipSpace();
        size_t next = position_ + 1;
        while (next < text_.size() &&
               std::isspace(static_cast<unsigned char>(text_[next]))) ++next;
        return peek() == '(' && next < text_.size() && text_[next] == '(';
    }
    bool onlyOpeningParen() {
        return peek() == '(' && text_.find('(', position_ + 1) == std::string::npos;
    }
    bool number(double& value) {
        skipSpace();
        const size_t first = position_;
        const size_t delimiter = text_.find_first_of(",()[]{}<>", first);
        position_ = delimiter == std::string::npos ? text_.size() : delimiter;
        return parseGeometryNumber(std::string_view(text_).substr(first, position_ - first), value);
    }
    bool point(std::vector<double>& numbers) {
        const bool wrapped = take('(');
        double x = 0.0, y = 0.0;
        if (!number(x) || !take(',') || !number(y) ||
            (wrapped && !take(')'))) return false;
        numbers.push_back(x);
        numbers.push_back(y);
        return true;
    }

private:
    void skipSpace() {
        while (position_ < text_.size() &&
               std::isspace(static_cast<unsigned char>(text_[position_]))) ++position_;
    }
    const std::string& text_;
    size_t position_ = 0;
};

bool parsePointListForm(const std::string& text, const std::string& type,
                        GeometryValue& value) {
    const bool fixedPair = type == "line" || type == "lseg" || type == "box";
    size_t count = 2;
    if (!fixedPair) {
        const size_t commas = std::count(text.begin(), text.end(), ',');
        if (commas % 2 == 0) return false;
        count = commas / 2 + 1;
        if (count > kMaximumGeometryPoints) return false;
    }
    GeometryTextReader reader(text);
    // The legacy PATH spelling permits one additional enclosing round pair.
    const bool pathWrapper = type == "path" && reader.onlyOpeningParen();
    if (pathWrapper) reader.take('(');
    const bool open = reader.peek() == '[';
    const bool wrapped = open || (reader.peek() == '(' &&
                                  (reader.startsNestedPoint() || reader.onlyOpeningParen()));
    if (open && type != "path" && type != "lseg" && type != "line") return false;
    if (wrapped) reader.take(open ? '[' : '(');
    std::vector<double> numbers;
    numbers.reserve(count * 2);
    for (size_t i = 0; i < count; ++i) {
        if (!reader.point(numbers)) return false;
        // The fixed-width input spellings accept adjacent wrapped points, and
        // an optional final comma; variable-width types count commas above.
        reader.take(',');
    }
    if (wrapped && !reader.take(')') && !(open && reader.take(']'))) return false;
    if (pathWrapper && !reader.take(')')) return false;
    if (!reader.done()) return false;
    value.openPath = type == "path" && open;
    value.coordinates = std::move(numbers);
    return true;
}

bool parsePointForm(std::string text, GeometryValue& value) {
    if (text.size() >= 5 && lowerGeometry(text.substr(0, 5)) == "point" &&
        (text.size() == 5 || text[5] == '(' ||
         std::isspace(static_cast<unsigned char>(text[5])))) {
        text = trimGeometry(std::string_view(text).substr(5));
    }
    std::vector<double> numbers;
    GeometryTextReader reader(text);
    if (!reader.point(numbers) || !reader.done()) return false;
    // The current packed point datum is also the key source for the local
    // SP-GiST implementation, whose bounding-box invariants require finite
    // coordinates.  Fail closed until that opclass has explicit NaN/infinity
    // buckets rather than silently omitting such rows from the index.
    if (!std::isfinite(numbers[0]) || !std::isfinite(numbers[1])) return false;
    value.coordinates = std::move(numbers);
    return true;
}

bool parseLineForm(const std::string& text, GeometryValue& value) {
    GeometryTextReader reader(text);
    if (reader.take('{')) {
        double a = 0.0, b = 0.0, c = 0.0;
        if (!reader.number(a) || !reader.take(',') || !reader.number(b) ||
            !reader.take(',') || !reader.number(c) || !reader.take('}') ||
            !reader.done() || (a == 0.0 && b == 0.0)) return false;
        value.coordinates = {a,b,c};
        return true;
    }
    if (!parsePointListForm(text,"line",value)) return false;
    const auto& numbers = value.coordinates;
    const double x1 = numbers[0];
    const double y1 = numbers[1];
    const double x2 = numbers[2];
    const double y2 = numbers[3];
    if (x1 == x2 && y1 == y2) return false;
    if (x1 == x2) {
        value.coordinates = {-1.0, 0.0, x1};
    } else if (y1 == y2) {
        value.coordinates = {0.0, -1.0, y1};
    } else {
        const double slope = (y2 - y1) / (x2 - x1);
        value.coordinates = {slope, -1.0, y1 - slope * x1};
    }
    return true;
}

bool parseCircleForm(const std::string& text, GeometryValue& value) {
    GeometryTextReader reader(text);
    const bool wrapped = reader.peek() == '<' || reader.startsNestedPoint();
    if (wrapped) reader.take(reader.peek());
    std::vector<double> numbers;
    if (!reader.point(numbers)) return false;
    reader.take(',');
    double radius = 0.0;
    if (!reader.number(radius) ||
        (wrapped && !reader.take(')') && !reader.take('>')) || !reader.done()) return false;
    // PostgreSQL deliberately accepts NaN radii, but rejects negative finite
    // values and negative infinity.
    if (radius < 0.0) return false;
    numbers.push_back(radius);
    value.coordinates = std::move(numbers);
    return true;
}

void appendUint32(std::vector<uint8_t>& output, uint32_t value) {
    output.push_back(static_cast<uint8_t>((value >> 24) & 0xff));
    output.push_back(static_cast<uint8_t>((value >> 16) & 0xff));
    output.push_back(static_cast<uint8_t>((value >> 8) & 0xff));
    output.push_back(static_cast<uint8_t>(value & 0xff));
}

void appendDouble(std::vector<uint8_t>& output, double value) {
    uint64_t bits = 0;
    std::memcpy(&bits, &value, sizeof(bits));
    for (int shift = 56; shift >= 0; shift -= 8) {
        output.push_back(static_cast<uint8_t>((bits >> shift) & 0xff));
    }
}

double readCoordinate(std::string_view& input) {
    // The receiver checks the complete field length before reading any pair.
    uint64_t bits = 0;
    for (unsigned char byte : input.substr(0, 8)) bits = (bits << 8) | byte;
    input.remove_prefix(8);
    double value;
    std::memcpy(&value, &bits, sizeof(value));
    return value;
}

}  // namespace

bool isGeometryTypeName(const std::string& typeName) {
    const std::string type = lowerGeometry(trimGeometry(typeName));
    return type == "point" || type == "line" || type == "lseg" ||
           type == "box" || type == "path" || type == "polygon" ||
           type == "circle";
}

const char* geometryTypeNameForOid(uint32_t oid) {
    switch (oid) {
        case kPointOid: return "point";
        case kLsegOid: return "lseg";
        case kPathOid: return "path";
        case kBoxOid: return "box";
        case kPolygonOid: return "polygon";
        case kLineOid: return "line";
        case kCircleOid: return "circle";
        default: return nullptr;
    }
}

int16_t geometryTypeLengthForOid(uint32_t oid) {
    switch (oid) {
        case kPointOid: return 16;
        case kLsegOid: case kBoxOid: return 32;
        case kLineOid: case kCircleOid: return 24;
        case kPathOid: case kPolygonOid: return -1;
        default: return 0;
    }
}

bool parseGeometryValue(const std::string& input, const std::string& typeName,
                        GeometryValue& value) {
    value = GeometryValue{};
    value.type = lowerGeometry(trimGeometry(typeName));
    if (!isGeometryTypeName(value.type)) return false;
    std::string text = input;
    if (!unwrapQuotedGeometry(text)) return false;

    if (value.type == "point") return parsePointForm(text, value);
    if (value.type == "line") return parseLineForm(text, value);
    if (value.type == "circle") return parseCircleForm(text, value);
    return parsePointListForm(text, value.type, value);
}

std::string formatGeometryValue(const GeometryValue& value, bool wrapPoint) {
    const auto pointAt = [&](size_t offset) {
        return "(" + formatGeometryNumber(value.coordinates[offset]) + "," +
               formatGeometryNumber(value.coordinates[offset + 1]) + ")";
    };
    if (value.type == "point" && value.coordinates.size() == 2) {
        const std::string body = formatGeometryNumber(value.coordinates[0]) + "," +
                                 formatGeometryNumber(value.coordinates[1]);
        return wrapPoint ? "(" + body + ")" : body;
    }
    if (value.type == "line" && value.coordinates.size() == 3) {
        return "{" + formatGeometryNumber(value.coordinates[0]) + "," +
               formatGeometryNumber(value.coordinates[1]) + "," +
               formatGeometryNumber(value.coordinates[2]) + "}";
    }
    if (value.type == "lseg" && value.coordinates.size() == 4) {
        return "[" + pointAt(0) + "," + pointAt(2) + "]";
    }
    if (value.type == "box" && value.coordinates.size() == 4) {
        // Swap only reversed coordinates. Equal signed zeros retain both
        // bit patterns, and PostgreSQL orders NaN above finite values.
        double highX = value.coordinates[0], highY = value.coordinates[1];
        double lowX = value.coordinates[2], lowY = value.coordinates[3];
        const auto order = [](double& high, double& low) {
            if (high < low || (!std::isnan(high) && std::isnan(low))) std::swap(high, low);
        };
        order(highX, lowX);
        order(highY, lowY);
        return "(" + formatGeometryNumber(highX) + "," + formatGeometryNumber(highY) +
               "),(" + formatGeometryNumber(lowX) + "," + formatGeometryNumber(lowY) + ")";
    }
    if ((value.type == "path" || value.type == "polygon") &&
        !value.coordinates.empty() && value.coordinates.size() % 2 == 0) {
        std::string body;
        for (size_t i = 0; i < value.coordinates.size(); i += 2) {
            if (!body.empty()) body.push_back(',');
            body += pointAt(i);
        }
        if (value.type == "path" && value.openPath) return "[" + body + "]";
        return "(" + body + ")";
    }
    if (value.type == "circle" && value.coordinates.size() == 3) {
        return "<" + pointAt(0) + "," +
               formatGeometryNumber(value.coordinates[2]) + ">";
    }
    return {};
}

bool normalizeGeometryText(const std::string& input,
                           const std::string& typeName,
                           std::string& output, bool wrapPoint) {
    GeometryValue value;
    if (!parseGeometryValue(input, typeName, value)) return false;
    output = formatGeometryValue(value, wrapPoint);
    return !output.empty();
}

bool encodeGeometryBinary(const std::string& text, uint32_t oid,
                          std::vector<uint8_t>& output) {
    const char* type = geometryTypeNameForOid(oid);
    if (!type) return false;
    GeometryValue value;
    if (!parseGeometryValue(text, type, value)) return false;

    output.clear();
    const size_t header = oid == kPathOid ? 5 : oid == kPolygonOid ? 4 : 0;
    output.reserve(header + value.coordinates.size() * sizeof(double));
    if (value.type == "path") {
        output.push_back(value.openPath ? 0 : 1);
        appendUint32(output,
                     static_cast<uint32_t>(value.coordinates.size() / 2));
    } else if (value.type == "polygon") {
        appendUint32(output,
                     static_cast<uint32_t>(value.coordinates.size() / 2));
    }
    for (double coordinate : value.coordinates) appendDouble(output, coordinate);
    return true;
}

GeometryDecodeResult decodeGeometryField(uint32_t oid, std::string_view input,
                                         std::string& output, std::size_t limit) {
    using Result = GeometryDecodeResult;
    const char* type = geometryTypeNameForOid(oid);
    if (!type) return Result::Invalid;
    const auto width = geometryTypeLengthForOid(oid);
    if (width > 0) {
        if (input.size() < static_cast<size_t>(width)) return Result::Truncated;
        if (input.size() > static_cast<size_t>(width)) return Result::Invalid;
        GeometryValue value;
        value.type = type;
        auto& coords = value.coordinates;
        coords.reserve(width / 8);
        while (!input.empty()) coords.push_back(readCoordinate(input));
        if (oid == kPointOid && (!std::isfinite(coords[0]) || !std::isfinite(coords[1])))
            return Result::Invalid;
        if (oid == kLineOid && std::abs(coords[0]) <= 1e-6 && std::abs(coords[1]) <= 1e-6)
            return Result::Invalid;
        if (oid == kCircleOid && coords[2] < 0.0) return Result::Invalid;
        output = formatGeometryValue(value);
        return output.size() <= limit ? Result::Ok : Result::TooLarge;
    }

    // path_recv treats any nonzero flag as closed. Polygon has no flag.
    const bool path = oid == kPathOid;
    if (input.size() < (path ? 5u : 4u)) return Result::Truncated;
    const bool open = path && input.front() == 0;
    if (path) input.remove_prefix(1);
    uint32_t count = 0;
    for (unsigned char byte : input.substr(0, 4)) count = (count << 8) | byte;
    input.remove_prefix(4);
    // PostgreSQL validates the signed point count against the size of
    // the in-memory PATH or POLYGON header before consuming coordinates.
    if (count == 0 || count >= (INT32_MAX - (path ? 16u : 40u)) / 16u)
        return Result::Invalid;
    if (input.size() < size_t(count) * 16) return Result::Truncated;
    if (input.size() > size_t(count) * 16) return Result::Invalid;
    if (count > kMaximumGeometryPoints || limit < 2) return Result::TooLarge;

    // Build the canonical literal incrementally without a second coordinate
    // array or an allocation based solely on an untrusted count.
    output.clear();
    output.reserve(std::min(limit, size_t(count) * 6 + 1));
    output += open ? '[' : '(';
    for (uint32_t i = 0; i < count; ++i) {
        const auto x = formatGeometryNumber(readCoordinate(input));
        const auto y = formatGeometryNumber(readCoordinate(input));
        if (limit - output.size() < x.size() + y.size() + 4 + (i != 0))
            return Result::TooLarge;
        if (i) output += ',';
        output += '(';
        output += x;
        output += ',';
        output += y;
        output += ')';
    }
    output += open ? ']' : ')';
    return Result::Ok;
}

bool decodeGeometryBinary(uint32_t oid, const std::vector<uint8_t>& input,
                          std::string& output) {
    // Preserve the existing parameter decoder's strict flag validation.
    if (input.empty() || (oid == kPathOid && input[0] > 1)) return false;
    const std::string_view bytes(reinterpret_cast<const char*>(input.data()), input.size());
    return decodeGeometryField(oid, bytes, output, output.max_size()) == GeometryDecodeResult::Ok;
}

}  // namespace dbms
