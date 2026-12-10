#pragma once

#include "commands/TableManage.h"

namespace dbms {

// Call within the DDL snapshot that also owns the composite's storage change.
void updateCompositeTypeCatalog(StorageEngine& engine, const Session& session,
    const StorageEngine::CompositeType& current,
    const StorageEngine::CompositeType* previous = nullptr,
    const std::string& renamedAttribute = {}, const std::string& newAttributeName = {});

} // namespace dbms
