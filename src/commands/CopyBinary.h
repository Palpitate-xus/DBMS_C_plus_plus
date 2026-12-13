#pragma once

#include "commands/CopyFormat.h"

namespace dbms {

inline constexpr std::string_view binaryCopyHeader("PGCOPY\n\377\r\n\0\0\0\0\0\0\0\0\0", 19);
inline constexpr std::string_view binaryCopyTrailer("\377\377", 2);

// Bind actual declaration types before opening the file or sending Copy*Response.
bool bindBinaryCopyTable(CopyPlan&, const TableSchema&);
bool validateBinaryCopyTypes(CopyPlan&);
void appendStoredNetworkField(std::string& output, const CopyPlan& plan, size_t index,
                              std::string_view row, bool isNull);
void appendBinaryCopyField(std::string&, const CopyPlan&, size_t index,
                           const std::string& value, bool isNull);

class CopyBinaryInput {
public:
    explicit CopyBinaryInput(const CopyPlan& plan) : plan_(plan) {
        fields_.reserve(plan_.columnTypeOids.size());
    }
    void consume(const std::vector<uint8_t>&, const CopyTextInput::Insert&);
    void finish() const;

private:
    enum class Stage { Header, Extension, Count, Length, Value, End };
    void next(Stage stage, size_t size) { stage_ = stage; needed_ = size; }
    void accept(std::string_view, const CopyTextInput::Insert&);
    const CopyPlan& plan_;
    Stage stage_ = Stage::Header;
    size_t needed_ = binaryCopyHeader.size();
    std::string partial_;
    CopyFields fields_;
    size_t rowBytes_ = 0;
    size_t expandedBytes_ = 0;
    uint64_t rowNumber_ = 0;
};

} // namespace dbms
