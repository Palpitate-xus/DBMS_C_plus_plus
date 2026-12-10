#pragma once

#include "parser/ast.h"

namespace dbms {

struct CreateCompositeTypeStmt : CreateObjectStmt {
    explicit CreateCompositeTypeStmt(CreateObjectStmt&& identity)
        : CreateObjectStmt(std::move(identity)) {}

    // Decoded identifier and retained SQL type declaration, in field order.
    std::vector<std::pair<std::string, std::string>> fields;
};

} // namespace dbms
