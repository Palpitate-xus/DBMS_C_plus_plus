#pragma once

#include "expression/CompoundValueOps.h"
#include "catalog/catalog.h"
#include "commands/TableManage.h"
#include <map>

namespace dbms::compound_value_detail {

// This is a decoder for an actual declared physical storage input. It is not
// a fallback for a rendered expression result. Callers must establish that
// provenance before calling it. Actual owning values are never reparsed.
inline std::string storageElementType(const ExprValue& parent,const DatumType& element) {
    const auto parentType=common_type_detail::canonical(parent.typeName);
    if(common_type_detail::array(parentType))return parentType.substr(0,parentType.size()-2);
    // OID -> builtin spelling is a fixed identity lookup, never a typename ->
    // OID inference or catalog/search_path lookup. Domains use their base tag.
    static const auto names=[] {
        std::map<uint32_t,std::string> result;
        for(const auto& type:CatalogManager::builtinTypeRows())
            if(type.typnamespace==11)result.emplace(type.oid,type.oid==18?
                std::string("\"char\""):common_type_detail::canonical(type.typname));
        return result;
    }();
    const auto found=names.find(element.codecOid);
    return found==names.end()?(element.enumType?"enum":"unknown"):found->second;
}

inline bool decodeArrayStorageInput(ExprValue& input,const DatumTypePtr& declaration,
                                    std::optional<bool> storedBitmap={},
                                    uint32_t validatedArrayDomainOid=0) {
    if (input.isNull) {
        if (validatedArrayDomainOid) {
            auto data = std::make_shared<CompoundDatum>();
            data->type = declaration;
            retainArrayDomainValidation(*data, validatedArrayDomainOid);
            input.compound = std::move(data);
        }
        return true;
    }
    if (owningElements(input)) return true;
    if(!declaration || declaration->kind!=DatumKind::Array || !declaration->arrayElement ||
       !declaration->arrayElement->actualOid)return false;
    // This caller owns the physical declaration. Keep the array text as-is
    // until an operation actually needs its elements. In particular a single
    // subscript does not decode fields in every other record in the array.
    const auto& elementType = *declaration->arrayElement;
    if (declaration->actualOid == declaration->codecOid &&
        elementType.kind == DatumKind::Record && elementType.actualOid == elementType.codecOid &&
        elementType.actualOid != 2249 && !elementType.qualifiedScalarName.empty()) {
        if (input.compound && input.compound->storedRecordArrayText && input.compound->type == declaration)
            return true;
        auto data = std::make_shared<CompoundDatum>();
        data->type = declaration;
        data->storedRecordArrayText = true;
        data->arrayNullBitmap = storedBitmap;
        input.compound = std::move(data);
        return true;
    }
    // Keep unsupported/invalid optional capture from replacing a real datum.
    ExprValue candidate=input;
    struct Job {ExprValue* value;DatumTypePtr type;std::optional<bool> bitmap;};
    std::vector<Job> pending{{&candidate,declaration,storedBitmap}};
    size_t inspected=0;
    try {
        while(!pending.empty()) {
            const auto job=std::move(pending.back());pending.pop_back();
            if(job.value->isNull || owningElements(*job.value))continue;
            if(!job.type || job.type->kind!=DatumKind::Array || !job.type->arrayElement ||
               !job.type->arrayElement->actualOid)return false;
            // Read each stored element once. The spans borrow from the
            // immutable cell, so the published children still own their data.
            const auto flat=sql_array_text::parseFlat(job.value->value);
            std::vector<DatumArrayDimension> dims;
            dims.reserve(flat.dimensions.size());
            for(const auto& d:flat.dimensions)dims.push_back({d.length,d.lower});
            if(elementCount(dims)!=flat.elements.size())return false;
            const bool nullItem=flat.hasNull;
            if(nullItem && job.bitmap && !*job.bitmap)return false;
            const auto& element=*job.type->arrayElement;
            const auto elementName=storageElementType(*job.value,element);
            std::vector<ExprValue> values;
            values.reserve(flat.elements.size());
            for(const auto& field:flat.elements) {
                if((inspected++&127U)==0)checkForQueryInterrupt();
                const bool null=field.isNull();
                // An anonymous non-NULL record needs a real tuple producer.
                if(!null && element.kind==DatumKind::Record)return false;
                const auto index=values.size();
                auto& value=values.emplace_back();
                value.typeName=elementName;
                value.isNull=null;
                value.collation=job.value->collation;
                if(null)continue;
                if(field.escaped)value.value=std::move(*field.decode());
                else value.value.assign(field.bytes);
                if(element.codecOid==2206) {
                    // REGTYPE display text cannot recover a stored OID.
                    if(index>=job.value->elementOids.size() || !job.value->elementOids[index])
                        return false;
                    value.objectOid=job.value->elementOids[index];
                }
            }
            auto data=std::make_shared<CompoundDatum>();data->type=job.type;
            if (job.value == &candidate && validatedArrayDomainOid)
                retainArrayDomainValidation(*data, validatedArrayDomainOid);
            data->dimensions=std::move(dims);data->arrayElements=std::move(values);
            // Legacy storage contains only canonical array input text. NULL
            // presence proves a bitmap; NULL-free text cannot recover whether
            // an old intermediate value retained one. Keep that unknown.
            data->arrayNullBitmap=data->dimensions.empty()?std::optional<bool>(false):
                (nullItem?std::optional<bool>(true):job.bitmap);
            job.value->compound=data;
            if(element.kind==DatumKind::Array) {
                for(auto& value:*data->arrayElements)
                    if(!value.isNull)pending.push_back({&value,job.type->arrayElement,{}});
            }
        }
    } catch(const DbError& error) {
        // Optional storage capture must not add an input error for an unused
        // old text cell. Query interruption and programming/I/O failures keep
        // their original identity and propagate to the real owner cleanup.
        if(error.sqlState()=="22P02" || error.sqlState()=="2202E" || error.sqlState()=="54000")return false;
        throw;
    }
    input=std::move(candidate);return true;
}

} // namespace dbms::compound_value_detail
