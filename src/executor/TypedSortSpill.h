#pragma once

#include "commands/TableManage.h"
#include "executor/SortSpill.h"
#include "expression/CompoundValueOps.h"
#include "expression/ExprEvaluator.h"

#include <limits>
#include <algorithm>
#include <array>
#include <memory>
#include <cstring>
#include <map>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace dbms {

// This observer belongs only to the private temporary-sort codec. Restoring a
// snapshot constructs a new value container; it never rebinds an execution,
// provider, source, parameter owner or cursor.
struct RowContextSpillAccess {
    using SqlValues = std::map<FunctionCallExpr::SqlValue, ExprValue>;
    using Values = std::map<std::string, ExprValue>;
    using Parameters = std::vector<ExprValue>;
    using BoundColumns = std::map<std::pair<size_t, size_t>, ExprValue>;
    static const SqlValues& sqlValues(const RowContext& row) { return row.sqlValues_; }
    static const Values& values(const RowContext& row) { return row.values_; }
    static const Parameters& parameters(const RowContext& row) { return row.parameters_; }
    static const BoundColumns& boundColumns(const RowContext& row) { return row.boundColumns_; }
    static const std::shared_ptr<const RowInputState>& inputs(const RowContext& row){return row.attachedInputs_;}
    static void inputs(RowContext& row,std::shared_ptr<const RowInputState> state){row.attachedInputs_=std::move(state);}
    static RowContext restore(SqlValues sql, Values values, Parameters parameters, BoundColumns bound) {
        RowContext result;
        result.sqlValues_ = std::move(sql); result.values_ = std::move(values);
        result.parameters_ = std::move(parameters); result.boundColumns_ = std::move(bound);
        return result;
    }
};

namespace typed_sort_detail {
// Codec-local reader identities. Temporary files store IDs and owning values.
struct InputRegistry {
    std::vector<GeneratedReadPtr> reads;
    uint64_t intern(const GeneratedReadPtr& read) {
        if(!read)throw DbError("XX000","generated spill input has no program");
        for(size_t i=0;i<reads.size();++i)if(reads[i]==read)return i;
        reads.push_back(read);return reads.size()-1;
    }
    GeneratedReadPtr at(uint64_t id) const {
        if(id>=reads.size())throw DbError("58030","invalid generated spill descriptor identity");
        return reads[id];
    }
    std::vector<std::shared_ptr<const ProjectedColumnSource>> projections;
    uint64_t intern(const std::shared_ptr<const ProjectedColumnSource>& projection) {
        if (!projection) throw DbError("XX000", "projected spill input has no reader");
        const auto found = std::find(projections.begin(), projections.end(), projection);
        if (found != projections.end()) return found - projections.begin();
        projections.push_back(projection);
        return projections.size() - 1;
    }
    std::shared_ptr<const ProjectedColumnSource> projectionAt(uint64_t id) const {
        if (id >= projections.size()) throw DbError("58030", "invalid projected spill descriptor identity");
        return projections[id];
    }
};

// Process-private framing: value/type pointers never appear on disk.
struct ValueHeader {
    uint64_t type=0,value=0,collation=0,elements=0,fields=0,arrayValues=0,dimensions=0;
    uint32_t oid=0,validatedArrayDomainOid=0;
    uint8_t isNull=0,hasOid=0,hasFields=0,hasCompound=0,hasArray=0,typeMode=0;
    uint8_t bitmapPresent=0,bitmap=0,storedRecordArrayText=0;
    uint8_t collationUsesSystemLocale=0;
};
struct ElementHeader {uint32_t oid=0;uint8_t present=0;};
struct TypeHeader {
    uint64_t fields=0;
    uint32_t actual=0,codec=0,nameLength=0;
    int32_t modifier=-1;
    int16_t size=-1;
    uint8_t kind=0,enumType=0,output=0,element=0;
};
struct ContextHeader {uint64_t sql=0,values=0,parameters=0,bound=0,generatedBound=0,generatedNamed=0,projected=0;};
inline size_t addBytes(size_t a,size_t b) {
    return b>std::numeric_limits<size_t>::max()-a?std::numeric_limits<size_t>::max():a+b;
}
inline size_t multiplyBytes(size_t a,size_t b) {
    return a && b>std::numeric_limits<size_t>::max()/a?std::numeric_limits<size_t>::max():a*b;
}
[[noreturn]] inline void invalid(const char* detail) {
    throw DbError("58030",std::string("invalid typed sort temporary ")+detail);
}
inline void requireCount(uint64_t count,uint64_t minimum,uint64_t maximum,uint64_t& remaining) {
    if(count>maximum || (minimum && count>remaining/minimum))invalid("count");
    remaining-=count*minimum;
}
inline std::string readString(sort_detail::Reader& reader,uint64_t length) {
    if(length>reader.remaining() || length>std::string{}.max_size())invalid("string extent");
    return reader.string(static_cast<size_t>(length));
}

// The dictionary belongs to exactly one value tree, never to an entire
// run or query. In particular a sequence of distinct declarations cannot
// keep past rows alive outside work_mem. IDs use immutable pointer identity,
// not an OID or spelling that could also identify another layout generation.
inline constexpr uint8_t rememberedTypeLimit = 16;
inline constexpr uint8_t inlineType = 1, referencedType = 2;
struct WriteTypeSlots {
    std::array<const DatumType*, rememberedTypeLimit> types;
    uint8_t count = 0;

    // Return a reference only when this exact pointer was already written.
    std::optional<uint8_t> reference(const DatumType* type) {
        for (uint8_t i = 0; i < count; ++i)
            if (types[i] == type) return i;
        if (count < rememberedTypeLimit) types[count++] = type;
        return {};
    }
};
struct ReadTypeSlots {
    std::array<DatumTypePtr, rememberedTypeLimit> types;
    uint8_t count = 0;

    void remember(const DatumTypePtr& type) {
        if (count < rememberedTypeLimit) types[count++] = type;
    }
    DatumTypePtr at(uint8_t slot) const {
        if (slot >= count) invalid("value type reference");
        return types[slot];
    }
};
template<class Visitor>
inline void visitTypes(const DatumType& root,Visitor&& visit) {
    struct Frame {const DatumType* node;size_t next;};
    std::vector<Frame> stack{{&root,0}};
    visit(root);
    while(!stack.empty()) {
        auto& frame=stack.back();const DatumType* child=nullptr;
        if(frame.next<frame.node->recordFields.size())child=&frame.node->recordFields[frame.next++];
        else if(frame.next==frame.node->recordFields.size() && frame.node->arrayElement) {
            ++frame.next;child=frame.node->arrayElement.get();
        } else {stack.pop_back();continue;}
        if(std::any_of(stack.begin(),stack.end(),[&](const Frame& parent){return parent.node==child;}))
            invalid("cyclic datum type");
        visit(*child);stack.push_back({child,0});
    }
}
inline size_t typeBytes(const DatumType& root) {
    size_t bytes=sizeof(DatumType)+2*sizeof(void*);
    visitTypes(root,[&](const DatumType& type) {
        bytes=addBytes(bytes,multiplyBytes(type.recordFields.capacity(),sizeof(DatumType)));
        if(type.arrayElement)bytes=addBytes(bytes,sizeof(DatumType)+2*sizeof(void*));
        if(!type.qualifiedScalarName.empty())bytes=addBytes(bytes,type.qualifiedScalarName.capacity()+1);
    });
    return bytes;
}
template<class Visitor>
inline void visitValues(const ExprValue& root,Visitor&& visit) {
    struct Frame {const std::vector<ExprValue>* records;const std::vector<ExprValue>* items;size_t next;};
    std::vector<Frame> stack;
    const ExprValue* current=&root;
    for(;;) {
        visit(*current);
        const auto* records=current->recordFields?&*current->recordFields:nullptr;
        const auto* items=current->compound && current->compound->arrayElements?&*current->compound->arrayElements:nullptr;
        const size_t recordCount=records?records->size():0,arrayCount=items?items->size():0;
        if(arrayCount && std::any_of(stack.begin(),stack.end(),[&](const Frame& parent){return parent.items==items;}))
            invalid("cyclic array value");
        if(recordCount || arrayCount)stack.push_back({records,items,0});
        const ExprValue* next=nullptr;
        while(!stack.empty()) {
            auto& frame=stack.back();const size_t count=frame.records?frame.records->size():0;
            if(frame.next<count){next=&frame.records->at(frame.next++);break;}
            const size_t arrayIndex=frame.next-count;
            if(frame.items && arrayIndex<frame.items->size()){next=&frame.items->at(arrayIndex);++frame.next;break;}
            stack.pop_back();
        }
        if(!next)return;
        current=next;
    }
}
inline size_t valueBytes(const ExprValue& value) {
    size_t bytes=sizeof(ExprValue);
    WriteTypeSlots types;
    visitValues(value,[&](const ExprValue& cell) {
        for(const auto* text:{&cell.typeName,&cell.value,&cell.collation})bytes=addBytes(bytes,addBytes(text->capacity(),1));
        bytes=addBytes(bytes,multiplyBytes(cell.elementOids.capacity(),sizeof(std::optional<uint32_t>)));
        if(cell.recordFields)bytes=addBytes(bytes,multiplyBytes(cell.recordFields->capacity(),sizeof(ExprValue)));
        if(cell.compound) {
            bytes=addBytes(bytes,sizeof(CompoundDatum)+2*sizeof(void*));
            bytes=addBytes(bytes,multiplyBytes(cell.compound->dimensions.capacity(),sizeof(DatumArrayDimension)));
            if(cell.compound->arrayElements)bytes=addBytes(bytes,multiplyBytes(cell.compound->arrayElements->capacity(),sizeof(ExprValue)));
            // Use the same bounded sharing rule during sizing and writing.
            // Inline types beyond the limit really do become distinct copies
            // at read time, so continue charging each of those occurrences.
            if(cell.compound->type && !types.reference(cell.compound->type.get()))
                bytes=addBytes(bytes,typeBytes(*cell.compound->type));
        }
    });
    return bytes;
}
inline size_t dynamicValueBytes(const ExprValue& value) {
    const auto bytes=valueBytes(value);
    return bytes==std::numeric_limits<size_t>::max()?bytes:bytes-sizeof(ExprValue);
}
template<class Map>inline size_t mapBytes(const Map& values) {
    return multiplyBytes(values.size(),addBytes(sizeof(typename Map::value_type),4*sizeof(void*)));
}
inline size_t contextBytes(const RowContext& row) {
    const auto& sql=RowContextSpillAccess::sqlValues(row);const auto& values=RowContextSpillAccess::values(row);
    const auto& parameters=RowContextSpillAccess::parameters(row);const auto& bound=RowContextSpillAccess::boundColumns(row);
    size_t bytes=addBytes(sizeof(RowContext),addBytes(mapBytes(sql),addBytes(mapBytes(values),mapBytes(bound))));
    bytes=addBytes(bytes,multiplyBytes(parameters.capacity(),sizeof(ExprValue)));
    for(const auto& item:sql)bytes=addBytes(bytes,dynamicValueBytes(item.second));
    for(const auto& item:values){bytes=addBytes(bytes,addBytes(item.first.capacity(),1));bytes=addBytes(bytes,dynamicValueBytes(item.second));}
    for(const auto& cell:parameters)bytes=addBytes(bytes,dynamicValueBytes(cell));
    for(const auto& item:bound)bytes=addBytes(bytes,dynamicValueBytes(item.second));
    if(const auto& inputs=RowContextSpillAccess::inputs(row)) {
        bytes=addBytes(bytes,sizeof(RowInputState)+2*sizeof(void*));
        bytes=addBytes(bytes,addBytes(mapBytes(inputs->bound),mapBytes(inputs->named)));
        bytes=addBytes(bytes,mapBytes(inputs->projected));
        for(const auto& entry:inputs->named)bytes=addBytes(bytes,entry.first.capacity()+1);
        for (const auto& entry : inputs->projected) {
            const auto& cells = *entry.second.cells;
            bytes = addBytes(bytes, sizeof(cells) + 2 * sizeof(void*));
            bytes = addBytes(bytes, multiplyBytes(cells.capacity(), sizeof(ExprValue)));
            for (const auto& cell : cells) bytes = addBytes(bytes, dynamicValueBytes(cell));
        }
    }
    return bytes;
}
inline void writeType(sort_detail::Writer& writer,const DatumType& type) {
    visitTypes(type,[&](const DatumType& node) {
        TypeHeader h{};std::memset(static_cast<void*>(&h),0,sizeof(h));
        h.actual=node.actualOid;h.codec=node.codecOid;h.size=node.codecSize;h.modifier=node.effectiveTypeMod;
        h.kind=static_cast<uint8_t>(node.kind);h.enumType=node.enumType;h.output=node.hasBinaryOutput;
        if(node.qualifiedScalarName.size()>UINT32_MAX)invalid("datum type name extent");
        h.nameLength=static_cast<uint32_t>(node.qualifiedScalarName.size());
        h.element=bool(node.arrayElement);h.fields=node.recordFields.size();writer.scalar(h);
        if(h.nameLength)writer.append(node.qualifiedScalarName.data(),h.nameLength);
    });
}
struct TypeNode {DatumType value;uint64_t fields;bool element;};
inline TypeNode readTypeNode(sort_detail::Reader& reader) {
    const auto h=reader.scalar<TypeHeader>();
    if(h.kind>static_cast<uint8_t>(DatumKind::Array) || h.enumType>1 || h.output>1 || h.element>1)invalid("datum type flags");
    uint64_t remaining=reader.remaining();
    requireCount(h.nameLength,1,std::string{}.max_size(),remaining);
    requireCount(h.fields,sizeof(TypeHeader),std::vector<DatumType>{}.max_size(),remaining);
    requireCount(h.element,sizeof(TypeHeader),1,remaining);
    DatumType type;type.actualOid=h.actual;type.codecOid=h.codec;type.codecSize=h.size;
    type.effectiveTypeMod=h.modifier;type.kind=static_cast<DatumKind>(h.kind);
    type.enumType=h.enumType;type.hasBinaryOutput=h.output;type.recordFields.reserve(static_cast<size_t>(h.fields));
    if(h.nameLength)type.qualifiedScalarName=readString(reader,h.nameLength);
    return {std::move(type),h.fields,h.element!=0};
}
inline DatumTypePtr readType(sort_detail::Reader& reader) {
    auto node=readTypeNode(reader);auto root=std::make_shared<DatumType>(std::move(node.value));
    struct Frame {DatumType* type;uint64_t fields;bool element;};
    std::vector<Frame> stack{{root.get(),node.fields,node.element}};
    while(!stack.empty()) {
        auto& frame=stack.back();DatumType* child=nullptr;
        if(!frame.fields && !frame.element){stack.pop_back();continue;}
        auto next=readTypeNode(reader);
        if(frame.fields) {
            frame.type->recordFields.push_back(std::move(next.value));--frame.fields;
            child=&frame.type->recordFields.back();
        } else {
            auto element=std::make_shared<DatumType>(std::move(next.value));child=element.get();
            frame.type->arrayElement=std::move(element);frame.element=false;
        }
        if(next.fields || next.element)stack.push_back({child,next.fields,next.element});
    }
    return root;
}
inline void writeValue(sort_detail::Writer& writer,const ExprValue& value) {
    WriteTypeSlots types;
    visitValues(value,[&](const ExprValue& cell) {
        ValueHeader h{};std::memset(static_cast<void*>(&h),0,sizeof(h));
        h.type=cell.typeName.size();h.value=cell.value.size();h.collation=cell.collation.size();
        h.collationUsesSystemLocale=cell.collationUsesSystemLocale;
        h.elements=cell.elementOids.size();h.fields=cell.recordFields?cell.recordFields->size():0;
        h.isNull=cell.isNull;h.hasOid=bool(cell.objectOid);h.oid=cell.objectOid.value_or(0);h.hasFields=bool(cell.recordFields);
        h.hasCompound=bool(cell.compound);
        std::optional<uint8_t> slot;
        if(cell.compound) {
            const auto& data=*cell.compound;h.hasArray=bool(data.arrayElements);
            if (data.type) {
                slot=types.reference(data.type.get());
                h.typeMode=slot?referencedType:inlineType;
            }
            h.validatedArrayDomainOid=data.validatedArrayDomainOid;
            h.arrayValues=data.arrayElements?data.arrayElements->size():0;h.dimensions=data.dimensions.size();
            h.bitmapPresent=data.arrayNullBitmap.has_value();h.bitmap=data.arrayNullBitmap.value_or(false);
            h.storedRecordArrayText=data.storedRecordArrayText;
        }
        writer.scalar(h);writer.append(cell.typeName.data(),cell.typeName.size());
        writer.append(cell.value.data(),cell.value.size());writer.append(cell.collation.data(),cell.collation.size());
        for(const auto& oid:cell.elementOids) {
            ElementHeader e{};std::memset(static_cast<void*>(&e),0,sizeof(e));e.present=oid.has_value();e.oid=oid.value_or(0);writer.scalar(e);
        }
        if(cell.compound) {
            if(slot)writer.scalar(*slot);
            else if(cell.compound->type)writeType(writer,*cell.compound->type);
            for(const auto& d:cell.compound->dimensions){writer.scalar(d.length);writer.scalar(d.lower);}
        }
    });
}
struct ValueNode {
    ExprValue cell;uint64_t records=0,arrays=0;std::shared_ptr<CompoundDatum> compound;
};
inline ValueNode readNode(sort_detail::Reader& reader, std::optional<ReadTypeSlots>& types) {
    const auto h=reader.scalar<ValueHeader>();
    if(h.isNull>1 || h.hasOid>1 || h.hasFields>1 || h.hasCompound>1 || h.hasArray>1 || h.typeMode>referencedType || h.bitmapPresent>1 || h.bitmap>1 ||
       h.collationUsesSystemLocale>1 || h.storedRecordArrayText>1 ||
       (!h.hasOid && h.oid) || (!h.hasFields && h.fields) || (!h.hasArray && h.arrayValues) ||
       (!h.bitmapPresent && h.bitmap) || (!h.hasCompound && (h.hasArray || h.typeMode || h.dimensions || h.bitmapPresent)) ||
       (h.storedRecordArrayText && (!h.hasCompound || !h.typeMode || h.isNull || h.hasFields || h.hasArray ||
                                  h.hasOid || h.dimensions || h.validatedArrayDomainOid)) ||
       (h.validatedArrayDomainOid && (!h.hasCompound || !h.typeMode || h.hasFields ||
            h.hasOid || h.hasArray==h.isNull)) || h.dimensions>6)
        invalid("value flags");
    uint64_t remaining=reader.remaining();
    for(const auto n:{h.type,h.value,h.collation})requireCount(n,1,std::string{}.max_size(),remaining);
    requireCount(h.elements,sizeof(ElementHeader),std::vector<std::optional<uint32_t>>{}.max_size(),remaining);
    requireCount(h.fields,sizeof(ValueHeader),std::vector<ExprValue>{}.max_size(),remaining);
    requireCount(h.arrayValues,sizeof(ValueHeader),std::vector<ExprValue>{}.max_size(),remaining);
    requireCount(h.dimensions,2*sizeof(int32_t),6,remaining);
    if(h.typeMode==inlineType)requireCount(1,sizeof(TypeHeader),1,remaining);
    else if(h.typeMode==referencedType)requireCount(1,sizeof(uint8_t),1,remaining);
    ExprValue value;value.typeName=readString(reader,h.type);value.value=readString(reader,h.value);
    value.collation=readString(reader,h.collation);value.isNull=h.isNull!=0;if(h.hasOid)value.objectOid=h.oid;
    value.collationUsesSystemLocale=h.collationUsesSystemLocale!=0;
    value.elementOids.reserve(static_cast<size_t>(h.elements));
    for(uint64_t i=0;i<h.elements;++i) {
        const auto e=reader.scalar<ElementHeader>();if(e.present>1 || (!e.present && e.oid))invalid("element identity flag");
        value.elementOids.push_back(e.present?std::optional<uint32_t>(e.oid):std::nullopt);
    }
    if(h.hasFields){value.recordFields.emplace();value.recordFields->reserve(static_cast<size_t>(h.fields));}
    std::shared_ptr<CompoundDatum> data;
    if(h.hasCompound) {
        data=std::make_shared<CompoundDatum>();
        if(h.typeMode==inlineType) {
            data->type=readType(reader);
            if(!types)types.emplace();
            types->remember(data->type);
        } else if(h.typeMode==referencedType) {
            if(!types)invalid("value type reference without a declaration");
            data->type=types->at(reader.scalar<uint8_t>());
        }
        if (h.validatedArrayDomainOid &&
            (data->type->kind != DatumKind::Array ||
             data->type->actualOid != h.validatedArrayDomainOid || !data->type->codecOid ||
             data->type->codecOid == h.validatedArrayDomainOid || !data->type->arrayElement ||
             !data->type->arrayElement->actualOid))
            invalid("array domain validation identity");
        data->validatedArrayDomainOid = h.validatedArrayDomainOid;
        data->dimensions.reserve(static_cast<size_t>(h.dimensions));
        uint64_t count=h.dimensions?1:0;
        for(uint64_t i=0;i<h.dimensions;++i) {
            const auto length=reader.scalar<int32_t>(),lower=reader.scalar<int32_t>();
            if(length<=0 || count>std::numeric_limits<uint64_t>::max()/static_cast<uint32_t>(length) ||
               int64_t(lower)+length-1>=INT32_MAX)invalid("array extent");
            count*=static_cast<uint32_t>(length);data->dimensions.push_back({length,lower});
        }
        if(h.hasArray) {
            if(count!=h.arrayValues)invalid("array cardinality");
            data->arrayElements.emplace();data->arrayElements->reserve(static_cast<size_t>(h.arrayValues));
        } else if(h.dimensions || h.arrayValues)invalid("array payload presence");
        if(h.bitmapPresent)data->arrayNullBitmap=h.bitmap!=0;
        data->storedRecordArrayText=h.storedRecordArrayText!=0;
        value.compound=data;
        if(data->storedRecordArrayText && !compound_value_detail::storedRecordArrayElement(value))
            invalid("stored record array identity");
    }
    return {std::move(value),h.fields,h.arrayValues,std::move(data)};
}
inline ExprValue readValue(sort_detail::Reader& reader) {
    std::optional<ReadTypeSlots> types;
    auto root=readNode(reader,types);ExprValue value=std::move(root.cell);
    struct Frame {std::vector<ExprValue>* records;std::vector<ExprValue>* arrays;uint64_t recordsLeft,arraysLeft;};
    std::vector<Frame> stack;
    const auto push=[&](ExprValue& cell,const ValueNode& node) {
        if(node.records || node.arrays)stack.push_back({cell.recordFields?&*cell.recordFields:nullptr,
            node.compound && node.compound->arrayElements?&*node.compound->arrayElements:nullptr,node.records,node.arrays});
    };
    push(value,root);
    while(!stack.empty()) {
        auto& frame=stack.back();auto next=readNode(reader,types);
        auto* target=frame.recordsLeft?frame.records:frame.arrays;
        if(!target)invalid("value child sequence");
        target->push_back(std::move(next.cell));
        if(frame.recordsLeft)--frame.recordsLeft;else --frame.arraysLeft;
        auto* child=&target->back();push(*child,next);
        while(!stack.empty() && !stack.back().recordsLeft && !stack.back().arraysLeft)stack.pop_back();
    }
    return value;
}

inline void writeContext(sort_detail::Writer& writer, const RowContext& row,InputRegistry* registry=nullptr) {
    const auto& sql = RowContextSpillAccess::sqlValues(row);
    const auto& values = RowContextSpillAccess::values(row);
    const auto& parameters = RowContextSpillAccess::parameters(row);
    const auto& bound = RowContextSpillAccess::boundColumns(row);
    const auto& inputs=RowContextSpillAccess::inputs(row);
    if(inputs && !registry)throw DbError("XX000","spill context lost its input descriptor registry");
    writer.scalar(ContextHeader{sql.size(),values.size(),parameters.size(),bound.size(),
        inputs?inputs->bound.size():0,inputs?inputs->named.size():0,inputs?inputs->projected.size():0});
    for (const auto& item : sql) { writer.scalar(static_cast<uint32_t>(item.first)); writeValue(writer, item.second); }
    for (const auto& item : values) {
        writer.scalar(uint64_t(item.first.size())); writer.append(item.first.data(), item.first.size());
        writeValue(writer, item.second);
    }
    for (const auto& cell : parameters) writeValue(writer, cell);
    for (const auto& item : bound) {
        writer.scalar(uint64_t(item.first.first)); writer.scalar(uint64_t(item.first.second));
        writeValue(writer, item.second);
    }
    if(inputs) {
        for(const auto& entry:inputs->bound) {
            writer.scalar(uint64_t(entry.first.first));writer.scalar(uint64_t(entry.first.second));
            writer.scalar(registry->intern(entry.second.read));writer.scalar(uint8_t(entry.second.present));
        }
        for(const auto& entry:inputs->named) {
            writer.scalar(uint64_t(entry.first.size()));writer.append(entry.first.data(),entry.first.size());
            writer.scalar(registry->intern(entry.second.read));writer.scalar(uint8_t(entry.second.present));
        }
        for (const auto& entry : inputs->projected) {
            writer.scalar(uint64_t(entry.first));
            writer.scalar(registry->intern(entry.second.source));
            for (const auto& cell : *entry.second.cells) writeValue(writer, cell);
        }
    }
}
inline RowContext readContext(sort_detail::Reader& reader,const InputRegistry* registry=nullptr) {
    const auto header = reader.scalar<ContextHeader>();
    RowContextSpillAccess::SqlValues sql;
    RowContextSpillAccess::Values values;
    RowContextSpillAccess::Parameters parameters;
    RowContextSpillAccess::BoundColumns bound;
    uint64_t remaining = reader.remaining();
    requireCount(header.sql, sizeof(uint32_t) + sizeof(ValueHeader), sql.max_size(), remaining);
    requireCount(header.values, sizeof(uint64_t) + sizeof(ValueHeader), values.max_size(), remaining);
    requireCount(header.parameters, sizeof(ValueHeader), parameters.max_size(), remaining);
    requireCount(header.bound, 2 * sizeof(uint64_t) + sizeof(ValueHeader), bound.max_size(), remaining);
    for (uint64_t i = 0; i < header.sql; ++i) {
        const auto key = reader.scalar<uint32_t>();
        if (key > static_cast<uint32_t>(FunctionCallExpr::SqlValue::LocalTimestamp)) invalid("SQL value kind");
        auto cell = readValue(reader);
        if (!sql.emplace(static_cast<FunctionCallExpr::SqlValue>(key), std::move(cell)).second) invalid("duplicate SQL value");
    }
    for (uint64_t i = 0; i < header.values; ++i) {
        const auto size = reader.scalar<uint64_t>();
        if (reader.remaining() < sizeof(ValueHeader) || size > reader.remaining() - sizeof(ValueHeader)) invalid("value name extent");
        auto key = readString(reader, size); auto cell = readValue(reader);
        if (!values.emplace(std::move(key), std::move(cell)).second) invalid("duplicate value name");
    }
    parameters.reserve(static_cast<size_t>(header.parameters));
    for (uint64_t i = 0; i < header.parameters; ++i) parameters.push_back(readValue(reader));
    for (uint64_t i = 0; i < header.bound; ++i) {
        const auto source = reader.scalar<uint64_t>(), column = reader.scalar<uint64_t>();
        if (source > std::numeric_limits<size_t>::max() || column > std::numeric_limits<size_t>::max()) invalid("bound column ordinal");
        auto cell = readValue(reader);
        if (!bound.emplace(std::make_pair(static_cast<size_t>(source), static_cast<size_t>(column)), std::move(cell)).second)
            invalid("duplicate bound column");
    }
    auto result=RowContextSpillAccess::restore(std::move(sql),std::move(values),std::move(parameters),std::move(bound));
    if(header.generatedBound || header.generatedNamed || header.projected) {
        if(!registry)invalid("input descriptor registry");
        requireCount(header.generatedBound,3*sizeof(uint64_t)+sizeof(uint8_t),std::numeric_limits<size_t>::max(),remaining);
        requireCount(header.generatedNamed,2*sizeof(uint64_t)+sizeof(uint8_t),std::numeric_limits<size_t>::max(),remaining);
        auto inputs=std::make_shared<RowInputState>();
        for(uint64_t i=0;i<header.generatedBound;++i) {
            const auto source=reader.scalar<uint64_t>(),column=reader.scalar<uint64_t>(),id=reader.scalar<uint64_t>();
            const auto present=reader.scalar<uint8_t>();if(present>1 || source>SIZE_MAX || column>SIZE_MAX)invalid("generated occurrence");
            auto read=registry->at(id);
            // Restore the same occurrence/attribute invariant as the live
            // RowContext attachment, before exposing any generated recipe.
            if(!read || !read->program || read->named || read->sourceOrdinal!=source ||
               column>=read->program->inputs.size() ||
               read->program->inputs[size_t(column)].dataName!=read->program->target.dataName)
                invalid("generated occurrence descriptor");
            if(!inputs->bound.emplace(std::make_pair(size_t(source),size_t(column)),RowInputState::Input{std::move(read),bool(present)}).second)invalid("duplicate generated occurrence");
        }
        for(uint64_t i=0;i<header.generatedNamed;++i) {
            const auto length=reader.scalar<uint64_t>();auto key=readString(reader,length);
            const auto id=reader.scalar<uint64_t>();const auto present=reader.scalar<uint8_t>();if(present>1)invalid("generated presence");
            if(!inputs->named.emplace(std::move(key),RowInputState::Input{registry->at(id),bool(present)}).second)invalid("duplicate generated name");
        }
        remaining = reader.remaining();
        requireCount(header.projected, 2 * sizeof(uint64_t), inputs->projected.max_size(), remaining);
        for (uint64_t i = 0; i < header.projected; ++i) {
            const auto ordinal = reader.scalar<uint64_t>();
            auto projection = registry->projectionAt(reader.scalar<uint64_t>());
            auto cells = std::make_shared<std::vector<ExprValue>>();
            remaining = reader.remaining();
            requireCount(projection->inputWidth, sizeof(ValueHeader), cells->max_size(), remaining);
            if (ordinal > SIZE_MAX || !projection->read) invalid("projected occurrence descriptor");
            const auto generated = inputs->bound.lower_bound({size_t(ordinal),0});
            if ((generated != inputs->bound.end() && generated->first.first == ordinal) ||
                inputs->projected.count(size_t(ordinal))) invalid("duplicate projected occurrence");
            cells->reserve(projection->inputWidth);
            for (size_t j = 0; j < projection->inputWidth; ++j) cells->push_back(readValue(reader));
            inputs->projected.emplace(size_t(ordinal), RowInputState::Projection{
                std::move(projection), std::move(cells)});
        }
        RowContextSpillAccess::inputs(result,std::move(inputs));
    }
    return result;
}

} // namespace typed_sort_detail
} // namespace dbms
