#pragma once

#include "commands/TableManage.h"
#include <exception>

namespace dbms {

// The projection is bound once before COPY starts. An absent key in a
// supplied field denotes a DEFAULT marker. A field past fieldCount is missing.
struct StorageEngine::CopyInputOrder {
    struct Field {
        size_t index;
        unsigned integerBits;
    };
    const std::vector<Field>& columns;
    size_t fieldCount;
    // If supplied, report the input field rejected during conversion.
    std::optional<size_t>* rejectedField = nullptr;
    // Residual table CHECK after removing a recorded domain check.
    std::map<size_t, std::string>* tableChecks = nullptr;
    // If binary decoding stopped early, check preceding domains first.
    std::exception_ptr fieldError;
    // Borrowed only for this insert. Never retain evaluated CHECK values.
    LocalExpressionSyntax* domainSyntax = nullptr;
    // Borrowed for one row after type input and defaults, before triggers.
    using Predicate = std::function<bool(const std::map<std::string, std::string>&,
                                         const std::set<std::string>&)>;
    const Predicate* predicate = nullptr;
};

} // namespace dbms
