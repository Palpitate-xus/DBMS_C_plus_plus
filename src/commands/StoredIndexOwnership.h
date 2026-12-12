#pragma once

#include "access/PrimaryKeyIndex.h"
#include "commands/TableManage.h"
#include <algorithm>
#include <iterator>
#include <string>
#include <string_view>

namespace dbms {

inline bool supportsStoredRangeIndex(const TableSchema& schema) {
    return schema.formatVersion == DATA_FILE_FORMAT_VERSION && schema.physicalRelationId &&
        !schema.isTemporary && schema.tablespace == "pg_default" &&
        schema.partitionType == TableSchema::PartitionType::None;
}

inline bool completeStoredRangeIndex(StorageEngine& engine, const std::string& database,
                                     const TableSchema& schema, const Column& key,
                                     const std::string& expressionIndex = {},
                                     std::string_view partialPredicate = {}) {
    if (!supportsStoredRangeIndex(schema)) return false;
    const auto primaryColumn = primary_key_index::singleKeyColumn(schema);
    const bool primary = partialPredicate.empty() && expressionIndex.empty() && primaryColumn &&
        schema.cols[*primaryColumn].dataName == key.dataName;
    const auto& physicalKey = expressionIndex.empty() ? key.dataName : expressionIndex;
    const auto stem = primary ? schema.tablename : schema.tablename + "_" + physicalKey;
    if (!primary) {
        const auto indexes = engine.getIndexMetadata(database, schema.tablename);
        const auto matching = std::find_if(indexes.begin(), indexes.end(), [&](const auto& index) {
            return index.name == physicalKey;
        });
        if (matching == indexes.end() || matching->isExpression != !expressionIndex.empty() ||
            matching->whereCondition != partialPredicate ||
            std::any_of(std::next(matching), indexes.end(), [&](const auto& index) {
                return index.name == physicalKey;
            }) || engine.tableExists(database, stem)) return false;
    }
    // Some legacy filenames can name two secondary indexes or a primary
    // index and a secondary index. Use the heap if ownership is ambiguous.
    for (size_t split = stem.find('_', 1); split != std::string::npos;
         split = stem.find('_', split + 1)) {
        if (split + 1 == stem.size() || (!primary && split == schema.tablename.size())) continue;
        const auto possibleTable = stem.substr(0, split);
        const auto possibleColumn = stem.substr(split + 1);
        const auto indexes = engine.getIndexMetadata(database, possibleTable);
        if (std::any_of(indexes.begin(), indexes.end(), [&](const auto& index) {
            return index.name == possibleColumn;
        })) return false;
    }
    return true;
}

} // namespace dbms
