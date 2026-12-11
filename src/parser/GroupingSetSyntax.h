#pragma once

#include "common/DbError.h"

#include <algorithm>
#include <cctype>
#include <iterator>
#include <set>
#include <string>
#include <string_view>
#include <vector>

namespace dbms::grouping_syntax {

struct Span { size_t begin, end; };
struct Item {
    enum class Kind { Key, Unit, Rollup, Cube, Alternatives };
    Kind kind;
    size_t key = 0;
    std::vector<Item> items;
};
struct Clause {
    bool distinct = false;
    bool quantified = false;
    bool explicitSets = false;
    std::vector<Span> keys;
    std::vector<Item> items;
};

inline bool word(std::string_view token, std::string_view keyword) {
    return token.size() == keyword.size() &&
        std::equal(token.begin(), token.end(), keyword.begin(), [](unsigned char a, char b) {
            return std::tolower(a) == b;
        });
}

[[noreturn]] inline void invalid() { throw DbError("42601", "invalid GROUP BY clause"); }
[[noreturn]] inline void tooMany() { throw DbError("54001", "too many grouping sets (maximum 4096)"); }

// This grammar owns the boundaries of grouping expressions, not their SQL
// semantics. Expression leaves are still parsed and bound by the caller.
class Reader {
public:
    explicit Reader(const std::vector<std::string>& tokens) : tokens_(tokens) {}

    Clause read(size_t& position) {
        if (position < tokens_.size() && (word(tokens_[position], "distinct") || word(tokens_[position], "all"))) {
            clause_.quantified = true;
            clause_.distinct = word(tokens_[position++], "distinct");
        }
        const auto end = clauseEnd(position);
        clause_.items = list(position, end, true, 0);
        if (clause_.items.empty()) invalid();
        position = end;
        return std::move(clause_);
    }

private:
    size_t clauseEnd(size_t begin) const {
        size_t nesting = 0;
        for (size_t pos = begin; pos < tokens_.size(); ++pos) {
            const auto& token = tokens_[pos];
            const bool qualified = pos > begin && tokens_[pos - 1] == ".";
            if (!nesting && !qualified && (token == ")" || token == ";" || word(token, "having") || word(token, "order") ||
                    word(token, "window") || word(token, "limit") || word(token, "offset") ||
                    word(token, "fetch") || word(token, "for") || word(token, "union") ||
                    word(token, "intersect") || word(token, "except"))) return pos;
            if (token == "(" || token == "[") ++nesting;
            else if (token == ")" || token == "]") {
                if (!nesting) invalid();
                --nesting;
            }
        }
        if (nesting) invalid();
        return tokens_.size();
    }

    bool enclosed(size_t begin, size_t end) const {
        if (end - begin < 2 || tokens_[begin] != "(" || tokens_[end - 1] != ")") return false;
        size_t depth = 0;
        for (size_t i = begin; i < end; ++i) {
            if (tokens_[i] == "(") ++depth;
            else if (tokens_[i] == ")" && --depth == 0) return i + 1 == end;
        }
        return false;
    }

    std::vector<Item> list(size_t begin, size_t end, bool grouping, size_t depth) {
        if (depth > 64) throw DbError("54001", "GROUP BY nesting is too deep");
        std::vector<Item> result;
        if (begin == end) return result;
        std::vector<std::string_view> closers;
        size_t part = begin;
        for (size_t i = begin; i < end; ++i) {
            const auto& token = tokens_[i];
            if (token == "(") closers.push_back(")");
            else if (token == "[") closers.push_back("]");
            else if (token == ")" || token == "]") {
                if (closers.empty() || closers.back() != token) invalid();
                closers.pop_back();
            } else if (token == "," && closers.empty()) {
                result.push_back(item(part, i, grouping, depth));
                part = i + 1;
            }
        }
        if (!closers.empty()) invalid();
        result.push_back(item(part, end, grouping, depth));
        return result;
    }

    Item item(size_t begin, size_t end, bool grouping, size_t depth) {
        using Kind = Item::Kind;
        if (begin == end) invalid();
        if (grouping && end - begin >= 3 &&
            (word(tokens_[begin], "rollup") || word(tokens_[begin], "cube")) && enclosed(begin + 1, end)) {
            const auto kind = word(tokens_[begin], "rollup") ? Kind::Rollup : Kind::Cube;
            auto units = list(begin + 2, end - 1, false, depth + 1);
            if (units.empty()) invalid();
            clause_.explicitSets = true;
            return {kind, 0, std::move(units)};
        }
        if (grouping && end - begin >= 4 && word(tokens_[begin], "grouping") &&
            word(tokens_[begin + 1], "sets") && enclosed(begin + 2, end)) {
            auto alternatives = list(begin + 3, end - 1, true, depth + 1);
            if (alternatives.empty()) invalid();
            clause_.explicitSets = true;
            return {Kind::Alternatives, 0, std::move(alternatives)};
        }
        if (enclosed(begin, end)) {
            auto keys = list(begin + 1, end - 1, false, depth + 1);
            if (keys.empty()) clause_.explicitSets = true;
            return {Kind::Unit, 0, std::move(keys)};
        }
        const size_t index = clause_.keys.size();
        clause_.keys.push_back({begin, end});
        return {Kind::Key, index, {}};
    }

    const std::vector<std::string>& tokens_;
    Clause clause_;
};

using Set = std::vector<size_t>;
using Sets = std::vector<Set>;

inline constexpr size_t maxSets = 4096;

inline size_t checkedProduct(size_t first, size_t second) {
    if (second && first > maxSets / second) tooMany();
    return first * second;
}

inline size_t rawCount(const Item& item) {
    using Kind = Item::Kind;
    switch (item.kind) {
    case Kind::Key: case Kind::Unit: return 1;
    case Kind::Rollup:
        if (item.items.size() >= maxSets) tooMany();
        return item.items.size() + 1;
    case Kind::Cube:
        if (item.items.size() > 12) tooMany();
        return size_t{1} << item.items.size();
    case Kind::Alternatives: {
        size_t count = 0;
        for (const auto& child : item.items) {
            const auto n = rawCount(child);
            if (n > maxSets - count) tooMany();
            count += n;
        }
        return count;
    }
    }
    invalid();
}

inline Set unite(const Set& left, const Set& right) {
    Set result;
    result.reserve(left.size() + right.size());
    std::set_union(left.begin(), left.end(), right.begin(), right.end(), std::back_inserter(result));
    return result;
}

// Every set is an ordered list of distinct resolved expression IDs. A
// request to deduplicate the sets themselves is separate from that union.
struct Builder {
    bool distinct;
    Sets sets;
    std::set<Set> seen;
    void add(Set keys) {
        if (!distinct || seen.insert(keys).second) sets.push_back(std::move(keys));
    }
};

inline Sets expandItem(const Item& item, const std::vector<size_t>& ids, bool distinct) {
    using Kind = Item::Kind;
    if (item.kind == Kind::Key) return {{ids.at(item.key)}};
    if (item.kind == Kind::Alternatives) {
        Builder result{distinct};
        for (const auto& child : item.items)
            for (auto& keys : expandItem(child, ids, distinct)) result.add(std::move(keys));
        return std::move(result.sets);
    }
    if (item.kind == Kind::Unit) {
        Set keys;
        for (const auto& child : item.items) keys = unite(keys, expandItem(child, ids, distinct).front());
        return {std::move(keys)};
    }
    std::vector<Set> units;
    for (const auto& child : item.items) units.push_back(expandItem(child, ids, distinct).front());
    Builder result{distinct};
    result.add({});
    if (item.kind == Kind::Rollup) {
        Set prefix;
        for (const auto& keys : units) {
            prefix = unite(prefix, keys);
            result.add(prefix);
        }
        std::reverse(result.sets.begin(), result.sets.end());
        return std::move(result.sets);
    }
    // Descending input positions preserve the traditional ascending mask
    // order for ALL. DISTINCT can compact the alternatives at each step.
    for (auto unit = units.rbegin(); unit != units.rend(); ++unit) {
        Builder next{distinct};
        for (const auto& base : result.sets) {
            next.add(base);
            next.add(unite(base, *unit));
        }
        result = std::move(next);
    }
    return std::move(result.sets);
}

inline Sets expand(const Clause& clause, const std::vector<size_t>& resolvedIds) {
    size_t cardinality = 1;
    for (const auto& item : clause.items) cardinality = checkedProduct(cardinality, rawCount(item));
    Sets sets{{}};
    for (const auto& item : clause.items) {
        Builder next{clause.distinct};
        const auto alternatives = expandItem(item, resolvedIds, clause.distinct);
        for (const auto& prior : sets)
            for (const auto& keys : alternatives) next.add(unite(prior, keys));
        sets = std::move(next.sets);
    }
    return sets;
}

inline std::string render(const std::vector<std::string>& tokens, Span key) {
    std::string result;
    for (size_t token = key.begin; token < key.end; ++token) {
        if (!result.empty()) result.push_back(' ');
        result += tokens[token];
    }
    return result;
}

} // namespace dbms::grouping_syntax
