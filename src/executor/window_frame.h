#pragma once

#include "parser/ast.h"
#include "expression/ExprEvaluator.h"
#include "types/numeric.h"
#include "common/DbError.h"
#include "executor/TemporalWindowRange.h"
#include <algorithm>
#include <cmath>
#include <functional>
#include <utility>

namespace dbms {

// Offsets are initialized once by the execution owner, after pure binding.
// Bounds use half-open source ordinals, including genuinely empty frames.
struct WindowFrame {
    using Bound = WindowDef::BoundKind;
    std::string mode = "rows";
    Bound start = Bound::Unspecified, end = Bound::Unspecified;
    ExprValue startOffset, endOffset;

    bool prepared() const { return start != Bound::Unspecified; }
    static bool offsetBound(Bound bound) {return bound==Bound::Preceding || bound==Bound::Following;}
    bool temporalRange() const {
        return mode=="range" && ((offsetBound(start) && startOffset.typeName=="interval") ||
                                 (offsetBound(end) && endOffset.typeName=="interval"));
    }
    void validateOffsets() const {
        const auto validate=[&](Bound kind,const ExprValue& value) {
            if(!offsetBound(kind))return;
            if(value.isNull)throw DbError("22004","frame offset must not be null");
            // RANGE checks negative distance when in_range is demanded, not
            // for an empty source or a ranking function that ignores frames.
            if(mode!="range" && value.asInt()<0)
                throw DbError("22013","frame offset must not be negative");
        };
        validate(start,startOffset);validate(end,endOffset);
    }

    using Peers = std::function<std::pair<size_t,size_t>(size_t)>;
    using Key = std::function<ExprValue(size_t)>;
    struct OffsetFloor { size_t head = 0, tail = 0; };
    std::pair<size_t,size_t> bounds(size_t current,size_t first,size_t last,
        const Peers& peers,const Key& key,bool ascending,bool nullsFirst,bool orderedKeys=false,
        OffsetFloor* temporalFloor=nullptr) const {
        const auto boundary=[&](Bound kind,const ExprValue& distance,bool isEnd) -> size_t {
            if(kind==Bound::UnboundedPreceding)return first;
            if(kind==Bound::UnboundedFollowing)return last;
            if(kind==Bound::CurrentRow) {
                if(mode=="rows")return current+(isEnd?1:0);
                const auto group=peers(current);return isEnd?group.second:group.first;
            }
            if(!offsetBound(kind))throw DbError("XX000","uninitialized window frame boundary");
            if(distance.isNull)throw DbError("22004","frame offset must not be null");
            if(mode=="rows") {
                const int64_t signedCount=distance.asInt();
                if(signedCount<0)throw DbError("22013","frame offset must not be negative");
                const uint64_t count=static_cast<uint64_t>(signedCount);
                if(kind==Bound::Preceding) {
                    if(count>current-first)return first;
                    return current-static_cast<size_t>(count)+(isEnd?1:0);
                }
                if(count>=last-current)return last;
                return current+static_cast<size_t>(count)+(isEnd?1:0);
            }
            if(mode=="groups") {
                const int64_t signedCount=distance.asInt();
                if(signedCount<0)throw DbError("22013","frame offset must not be negative");
                uint64_t count=static_cast<uint64_t>(signedCount);
                auto group=peers(current);
                while(count) {
                    if(kind==Bound::Preceding) {
                        if(group.first==first)return isEnd?first:group.first;
                        group=peers(group.first-1);
                    } else {
                        if(group.second==last)return last;
                        group=peers(group.second);
                    }
                    --count;
                }
                return isEnd?group.second:group.first;
            }
            if(mode!="range")throw DbError("XX000","unknown window frame mode");
            const auto value=key(current);
            const bool temporal=distance.typeName=="interval";
            const size_t earliest=temporal && temporalFloor
                ? std::clamp(isEnd?temporalFloor->tail:temporalFloor->head,first,last) : first;
            if(value.isNull) {
                const auto group=peers(current);return std::max(earliest,isEnd?group.second:group.first);
            }
            const bool subtract=(kind==Bound::Preceding)==ascending;
            const bool floating=value.typeName=="real" || value.typeName=="float4" ||
                value.typeName=="double precision" || value.typeName=="float8" || value.typeName=="double" ||
                value.typeName=="float" || distance.typeName=="double precision";
            const auto findBoundary=[&](const auto& compare) {
                const auto before=[&](size_t position) {
                    const auto candidate=key(position);
                    if(candidate.isNull)return nullsFirst;
                    const int cmp=compare(candidate)*(ascending?1:-1);
                    return isEnd?cmp<=0:cmp<0;
                };
                size_t position=earliest;
                if (orderedKeys) {
                    // The typed layout supplies already evaluated, sorted
                    // keys. Only the buffered prefix is searched here.
                    size_t end=last;
                    while(position<end) {
                        const size_t mid=position+(end-position)/2;
                        if(before(mid))position=mid+1;
                        else end=mid;
                    }
                } else {
                    while(position<last && before(position))++position;
                }
                return position;
            };
            if(temporal) {
                const auto limit=window_temporal_detail::boundary(value,distance,subtract);
                return findBoundary([&](const ExprValue& candidate) {
                    return window_temporal_detail::decode(candidate).compare(limit);
                });
            }
            if(floating) {
                const double offset=distance.asDouble();
                if(offset<0)throw DbError("22013","frame offset must not be negative");
                const double limit=value.asDouble()+(subtract?-offset:offset);
                return findBoundary([&](const ExprValue& candidate) {
                    const double other=candidate.asDouble();
                    if(std::isnan(other))return std::isnan(limit)?0:1;
                    if(std::isnan(limit))return -1;
                    return other<limit?-1:other>limit?1:0;
                });
            }
            // Exact arithmetic avoids integer overflow and BIGINT/NUMERIC
            // precision loss. Build the search threshold once per boundary.
            const Numeric offset(distance.value);
            if(offset<Numeric(0))throw DbError("22013","frame offset must not be negative");
            const Numeric currentValue(value.value);
            const Numeric limit=subtract?currentValue-offset:currentValue+offset;
            return findBoundary([&](const ExprValue& candidate) {
                const Numeric other(candidate.value);
                return other<limit?-1:other>limit?1:0;
            });
        };
        const size_t begin=boundary(start,startOffset,false);
        const size_t endPosition=boundary(end,endOffset,true);
        // The executor retains the un-clipped tail. A window can be empty
        // with the tail before the head, independently of the next row.
        if(temporalFloor)*temporalFloor={begin,endPosition};
        return {begin,endPosition<begin?begin:endPosition};
    }
};

} // namespace dbms
