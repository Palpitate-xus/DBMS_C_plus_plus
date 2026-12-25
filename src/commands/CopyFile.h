#pragma once

#include "commands/CopyFormat.h"

namespace dbms {

// File access and transaction ownership remain with the SQL executor.
void bindCopyFileColumns(CopyPlan&, const TableSchema&, StorageEngine&, const std::string& database);
CopyRowCount importCopyFile(std::istream&, StorageEngine&, Session&,
                            const CopyPlan&, const TableSchema&);
size_t exportCopyQueryFile(std::ostream&, Session&, const CopyPlan&, PreparedQueryCursor&);
size_t exportCopyFile(std::ostream&, StorageEngine&, Session&,
                      const CopyPlan&, const TableSchema&);

} // namespace dbms
