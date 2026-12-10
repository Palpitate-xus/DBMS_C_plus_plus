#pragma once

#include "commands/TableManage.h"

namespace dbms {
// Ordinary SQL function-body binding may use an already-typed row passed by
// its caller. The record is never reconstructed from its printable form.
bool callSqlRoutineWithOwningRows(StorageEngine& engine, const std::string& database,
    const StorageEngine::UDFInfo& routine, const std::vector<ExprValue>& args,
    const std::vector<std::string>& text, const std::vector<bool>& nulls,
    std::string& result, bool& isNull, std::optional<ExprValue>& owningResult);
}
