#pragma once

#include "parser/ast.h"
#include <map>

namespace dbms {

struct CreateCompositeTypeStmt : CreateObjectStmt {
    explicit CreateCompositeTypeStmt(CreateObjectStmt&& identity)
        : CreateObjectStmt(std::move(identity)) {}

    // Decoded identifier and retained SQL type declaration, in field order.
    std::vector<std::pair<std::string, std::string>> fields;
    // Keep the qualified SQL spelling separate from the field's type.
    std::map<std::string, std::string> collations;
};

} // namespace dbms
