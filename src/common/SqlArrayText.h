#pragma once

#include "common/DbError.h"
#include <algorithm>
#include <array>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

namespace dbms::sql_array_text {
struct Dimension {
    int32_t lower = 1;
    int32_t length = 0;
    bool operator==(const Dimension& other) const {
        return lower == other.lower && length == other.length;
    }
};
struct Literal {
    std::string body;
    std::vector<std::string> elements;
    std::vector<Dimension> dimensions;
};
struct SelectedElement {
    size_t offset; // row-major index, including NULL positions
    std::optional<std::string> value; // decoded text, absent for SQL NULL
};
inline bool space(unsigned char ch) {
    return ch==' ' || ch=='\t' || ch=='\n' || ch=='\r' || ch=='\f' || ch=='\v';
}
inline bool nullWord(std::string_view value) {
    return value.size() == 4 && (value[0] == 'n' || value[0] == 'N') &&
        (value[1] == 'u' || value[1] == 'U') && (value[2] == 'l' || value[2] == 'L') &&
        (value[3] == 'l' || value[3] == 'L');
}
// The source string must live unchanged while this view is used.
struct ElementSpan {
    std::string_view bytes;
    bool quoted, escaped;
    bool isNull() const { return !quoted && !escaped && nullWord(bytes); }
    std::optional<std::string> decode() const {
        if (isNull()) return std::nullopt;
        if (!escaped) return std::string(bytes);
        std::string result;
        result.reserve(bytes.size());
        for (size_t i = 0; i < bytes.size(); ++i) {
            if (bytes[i] == '\\') ++i;
            result += bytes[i];
        }
        return result;
    }
};
struct FlatArray {
    std::vector<Dimension> dimensions;
    std::vector<ElementSpan> elements;
    bool hasNull = false;
};
inline std::string quote(const std::string& value) {
    bool quoted=value.empty() || nullWord(value);
    for(unsigned char ch:value)quoted=quoted || space(ch) || ch==',' || ch=='{' || ch=='}' || ch=='"' || ch=='\\';
    if(!quoted)return value;
    std::string output="\"";
    for(char ch:value){if(ch=='"' || ch=='\\')output+='\\';output+=ch;}
    return output+'"';
}
inline std::string prefix(const std::vector<Dimension>& dimensions) {
    const bool required=std::any_of(dimensions.begin(),dimensions.end(),[](const auto& dimension){return dimension.lower!=1;});
    std::string output;
    for(const auto& dimension:dimensions) {
        const int64_t upper=int64_t(dimension.lower)+dimension.length-1;
        if(dimension.length<=0 || upper>=std::numeric_limits<int32_t>::max())
            throw DbError("54000","array upper bound is too large");
        if(required)output+='['+std::to_string(dimension.lower)+':'+std::to_string(upper)+']';
    }
    return output.empty()?output:output+'=';
}
inline std::string render(const Literal& literal) {
    return literal.dimensions.empty()?"{}":prefix(literal.dimensions)+literal.body;
}

class Parser {
    static constexpr size_t maxDimensions = 6;
    enum class Read { Render, Select, Flat };
    struct Shape {
        std::array<Dimension, maxDimensions> dimensions{};
        size_t rank = 0;
        bool operator==(const Shape& other) const {
            return rank == other.rank && std::equal(dimensions.begin(), dimensions.begin() + rank,
                                                    other.dimensions.begin());
        }
    };
    struct Selection {
        const std::vector<int32_t>& subscripts;
        const Shape& declared;
        std::optional<ElementSpan> selected;
        size_t flatIndex = 0, selectedIndex = 0;
        bool includes(size_t depth, size_t position) const {
            if (depth >= subscripts.size()) return false;
            const int32_t lower = depth < declared.rank ? declared.dimensions[depth].lower : 1;
            return int64_t(subscripts[depth]) - lower == static_cast<int64_t>(position);
        }
    };
    const std::string& input_;
    size_t position_=0;
    [[noreturn]] void malformed() const {throw DbError("22P02","malformed array literal: "+input_);}
    void whitespace(){while(position_<input_.size() && space(static_cast<unsigned char>(input_[position_])))++position_;}
    int32_t bound() {
        bool negative=false;
        if(position_<input_.size() && (input_[position_]=='-' || input_[position_]=='+'))negative=input_[position_++]=='-';
        if(position_==input_.size() || input_[position_]<'0' || input_[position_]>'9')malformed();
        uint64_t magnitude=0;
        const uint64_t limit=negative?uint64_t(2147483648):uint64_t(2147483647);
        while(position_<input_.size() && input_[position_]>='0' && input_[position_]<='9') {
            const unsigned digit=static_cast<unsigned>(input_[position_++]-'0');
            if(magnitude>(limit-digit)/10)throw DbError("54000","array bound is out of integer range");
            magnitude=magnitude*10+digit;
        }
        return static_cast<int32_t>(negative?-static_cast<int64_t>(magnitude):static_cast<int64_t>(magnitude));
    }
    ElementSpan scalar() {
        bool escaped=false;
        const bool quoted=input_[position_]=='"';
        size_t first=position_,last=position_;
        if(quoted) {
            first=++position_;
            bool closed=false;
            while(position_<input_.size()) {
                const char ch=input_[position_++];
                if(ch=='"'){last=position_-1;closed=true;break;}
                if(ch=='\\') {
                    if(position_==input_.size() || input_[position_++]=='\0')malformed();
                    escaped=true;
                } else if(ch=='\0')malformed();
            }
            if(!closed)malformed();
            whitespace();
        } else {
            while(position_<input_.size() && input_[position_]!=',' && input_[position_]!='}') {
                const size_t start=position_;
                const char ch=input_[position_++];
                if(ch=='{' || ch=='"' || ch=='\0')malformed();
                if(ch=='\\') {
                    if(position_==input_.size() || input_[position_++]=='\0')malformed();
                    escaped=true;
                }
                if(!space(ch)) {
                    if(first==last)first=start;
                    last=position_;
                }
            }
            if(first==last)malformed();
        }
        if(position_==input_.size() || (input_[position_]!=',' && input_[position_]!='}'))malformed();
        return {std::string_view(input_).substr(first,last-first),quoted,escaped};
    }

    // All consumers follow the same grammar and boundary checks. A flat
    // read keeps spans in row-major order without rebuilding nested literals.
    template<Read mode, class Transform>
    Shape body(size_t depth, Literal* output, Selection* selection, FlatArray* flat,
               bool matched, Transform transform) {
        if(depth>=maxDimensions)throw DbError("54000","number of array dimensions exceeds the maximum allowed (6)");
        whitespace();
        if(position_==input_.size() || input_[position_]!='{')malformed();
        ++position_;whitespace();
        Shape children;
        size_t count=0;
        bool nested=false;
        if(position_<input_.size() && input_[position_]=='}') {
            ++position_;
            if constexpr(mode==Read::Render)output->body="{}";
            Shape empty;
            empty.rank=1;
            return empty;
        }
        while(true) {
            whitespace();
            if(position_==input_.size())malformed();
            const bool childArray=input_[position_]=='{';
            if(count && nested!=childArray)malformed();
            bool matchesElement=false;
            if constexpr(mode==Read::Select)matchesElement=matched && selection->includes(depth,count);
            if(childArray) {
                Shape childShape;
                if constexpr(mode==Read::Render) {
                    Literal child;
                    childShape=body<mode>(depth+1,&child,nullptr,nullptr,false,transform);
                    output->elements.push_back(std::move(child.body));
                } else childShape=body<mode>(depth+1,nullptr,selection,flat,matchesElement,nullptr);
                if(!count)children=childShape;
                else if(!(children==childShape))malformed();
            } else {
                const auto field=scalar();
                if constexpr(mode==Read::Render) {
                    auto value=field.decode();
                    if constexpr(!std::is_same_v<Transform,std::nullptr_t>)
                        if(value) (*transform)(*value);
                    output->elements.push_back(value?quote(*value):"NULL");
                } else if constexpr(mode==Read::Select) {
                    if(matchesElement && depth+1==selection->subscripts.size()) {
                        selection->selected=field;
                        selection->selectedIndex=selection->flatIndex;
                    }
                    ++selection->flatIndex;
                } else {
                    flat->hasNull = flat->hasNull || field.isNull();
                    flat->elements.push_back(field);
                }
            }
            ++count;nested=childArray;whitespace();
            if(position_==input_.size())malformed();
            if(input_[position_]=='}'){++position_;break;}
            if(input_[position_]!=',')malformed();
            ++position_;whitespace();
            if(position_==input_.size() || input_[position_]=='}')malformed();
        }
        if(count>static_cast<size_t>(std::numeric_limits<int32_t>::max()))
            throw DbError("54000","array size exceeds the maximum allowed");
        if constexpr(mode==Read::Render) {
            output->body="{";
            for(size_t i=0;i<count;++i){if(i)output->body+=',';output->body+=output->elements[i];}
            output->body+='}';
        }
        Shape shape;
        shape.rank=children.rank+1;
        shape.dimensions[0]={1,static_cast<int32_t>(count)};
        std::copy_n(children.dimensions.begin(),children.rank,shape.dimensions.begin()+1);
        return shape;
    }
    Shape declaredShape() {
        whitespace();
        Shape declared;
        while(position_<input_.size() && input_[position_]=='[') {
            if(declared.rank>=maxDimensions)throw DbError("54000","number of array dimensions exceeds the maximum allowed (6)");
            ++position_;int32_t lower=1,upper=bound();
            if(position_<input_.size() && input_[position_]==':'){lower=upper;++position_;upper=bound();}
            if(position_==input_.size() || input_[position_++]!=']')malformed();
            if(upper<lower)throw DbError("2202E","upper bound cannot be less than lower bound");
            const int64_t extent=int64_t(upper)-lower+1;
            if(upper==std::numeric_limits<int32_t>::max() || extent>std::numeric_limits<int32_t>::max())
                throw DbError("54000","array bound or size exceeds the maximum allowed");
            declared.dimensions[declared.rank++]={lower,static_cast<int32_t>(extent)};whitespace();
        }
        if(declared.rank){if(position_==input_.size() || input_[position_++]!='=')malformed();whitespace();}
        return declared;
    }
    Shape finish(const Shape& declared, const Shape& actual) {
        whitespace();
        if(position_!=input_.size())malformed();
        if(declared.rank) {
            if(declared.rank!=actual.rank)malformed();
            for(size_t i=0;i<declared.rank;++i)
                if(declared.dimensions[i].length!=actual.dimensions[i].length)malformed();
            return declared;
        }
        for(size_t i=0;i<actual.rank;++i)if(actual.dimensions[i].length==0)return {};
        return actual;
    }
public:
    explicit Parser(const std::string& input):input_(input){}
    template<class Transform = std::nullptr_t>
    Literal parse(Transform transform = nullptr) {
        const auto declared=declaredShape();
        Literal output;
        const auto shape=finish(declared,body<Read::Render>(0,&output,nullptr,nullptr,false,transform));
        if(!shape.rank) {
            output.body="{}";output.elements.clear();
        } else {
            output.dimensions.assign(shape.dimensions.begin(),shape.dimensions.begin()+shape.rank);
        }
        return output;
    }
    std::optional<SelectedElement> subscript(const std::vector<int32_t>& subscripts) {
        const auto declared=declaredShape();
        Selection selection{subscripts,declared,std::nullopt};
        const auto shape=finish(declared,body<Read::Select>(0,nullptr,&selection,nullptr,true,nullptr));
        if(!shape.rank || shape.rank!=subscripts.size() || !selection.selected)return std::nullopt;
        return SelectedElement{selection.selectedIndex,selection.selected->decode()};
    }
    FlatArray flat() {
        const auto declared=declaredShape();
        FlatArray output;
        const auto shape=finish(declared,body<Read::Flat>(0,nullptr,nullptr,&output,false,nullptr));
        output.dimensions.assign(shape.dimensions.begin(),shape.dimensions.begin()+shape.rank);
        return output;
    }
};
inline Literal parse(const std::string& input){return Parser(input).parse();}
inline FlatArray parseFlat(const std::string& input) { return Parser(input).flat(); }
inline FlatArray parseFlat(std::string&&) = delete;
template<class Transform>
std::string mapElements(const std::string& input, Transform transform) {
    return render(Parser(input).parse(&transform));
}
inline std::optional<SelectedElement> subscript(const std::string& input,const std::vector<int32_t>& subscripts) {
    return Parser(input).subscript(subscripts);
}
inline std::string compose(const std::vector<std::string>& elements,const std::vector<Dimension>& dimensions) {
    if(elements.empty())return "{}";
    std::string body="{";
    for(size_t i=0;i<elements.size();++i){if(i)body+=',';body+=elements[i];}
    return prefix(dimensions)+body+'}';
}
inline std::string concatenate(const std::string& left,const std::string& right) {
    auto a=parse(left),b=parse(right);
    if(a.dimensions.empty())return render(b);
    if(b.dimensions.empty())return render(a);
    auto dimensions=a.dimensions;
    auto elements=a.elements;
    const auto sameTail=[](const auto& small,const auto& large,size_t offset) {
        return small.size()+offset==large.size() && std::equal(small.begin(),small.end(),large.begin()+offset);
    };
    if(a.dimensions.size()==b.dimensions.size()) {
        if(!std::equal(a.dimensions.begin()+1,a.dimensions.end(),b.dimensions.begin()+1))
            throw DbError("2202E","cannot concatenate incompatible arrays");
        elements.insert(elements.end(),b.elements.begin(),b.elements.end());
    } else if(a.dimensions.size()+1==b.dimensions.size()) {
        if(!sameTail(a.dimensions,b.dimensions,1))throw DbError("2202E","cannot concatenate incompatible arrays");
        elements={a.body};elements.insert(elements.end(),b.elements.begin(),b.elements.end());dimensions=b.dimensions;
    } else if(b.dimensions.size()+1==a.dimensions.size()) {
        if(!sameTail(b.dimensions,a.dimensions,1))throw DbError("2202E","cannot concatenate incompatible arrays");
        elements.push_back(b.body);
    } else throw DbError("2202E","cannot concatenate incompatible arrays");
    if(elements.size()>static_cast<size_t>(std::numeric_limits<int32_t>::max()))throw DbError("54000","array size exceeds the maximum allowed");
    dimensions.front().length=static_cast<int32_t>(elements.size());
    return compose(elements,dimensions);
}
} // namespace dbms::sql_array_text
