#pragma once

#include "commands/TableManage.h"
#include <functional>
#include <set>

namespace dbms {

class DdlTransaction;

// Validate against the locked catalog before invoking the storage publisher.
// An ALTER can defer its physical snapshot until validation has succeeded.
void updateCompositeTypeCatalog(StorageEngine& engine, const Session& session,
    const StorageEngine::CompositeType& current,
    const StorageEngine::CompositeType* previous = nullptr,
    const std::string& renamedAttribute = {}, const std::string& newAttributeName = {},
    DdlTransaction* alteration = nullptr,
    const std::function<void(const StorageEngine::CompositeType&)>& beforePublish = {},
    const std::set<std::string>& droppedAttributes = {}, bool onlyShapeEdits = false);

} // namespace dbms
