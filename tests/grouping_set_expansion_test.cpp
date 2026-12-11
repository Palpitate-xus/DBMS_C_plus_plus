#include "parser/GroupingSetSyntax.h"

#include <cassert>
#include <iostream>

using namespace dbms::grouping_syntax;

int main() {
    const std::vector<std::string> tokens{"DISTINCT", "ROLLUP", "(", "a", ")", ",",
        "ROLLUP", "(", "a", ",", "b", ")", "ORDER", "BY", "b"};
    size_t pos = 0;
    auto clause = Reader(tokens).read(pos);
    assert(clause.distinct && clause.explicitSets && pos == 12 && clause.keys.size() == 3);
    const auto distinct = expand(clause, {0, 0, 1});
    assert((distinct == Sets{{0, 1}, {0}, {}}));
    clause.distinct = false;
    const auto all = expand(clause, {0, 0, 1});
    assert((all == Sets{{0, 1}, {0}, {0}, {0, 1}, {0}, {}}));

    const std::vector<std::string> combined{"tenant", ",", "CUBE", "(", "(", "a", ",", "b", ")", ",", "c", ")",
        ",", "GROUPING", "SETS", "(", "(", "d", ")", ",", "ROLLUP", "(", "e", ")", ")"};
    pos = 0;
    auto nested = Reader(combined).read(pos);
    assert(pos == combined.size());
    const auto sets = expand(nested, {0, 1, 2, 3, 4, 5});
    assert(sets.size() == 12);
    for (const auto& keys : sets) {
        assert(keys[0] == 0);
        assert(std::count(keys.begin(), keys.end(), 1) == std::count(keys.begin(), keys.end(), 2));
    }

    Clause capped;
    capped.distinct = true;
    for (size_t i = 0; i < 12; ++i) capped.items.push_back({Item::Kind::Rollup, 0, {{Item::Kind::Key}}});
    assert((expand(capped, {0}) == Sets{{0}, {}}));
    capped.items.push_back(capped.items.front());
    bool refused = false;
    try { (void)expand(capped, {0}); }
    catch (const dbms::DbError& error) { refused = error.sqlState() == "54001"; }
    assert(refused);
    std::cout << "PASS: grouping syntax, tuple boundaries, ALL, DISTINCT and raw cardinality\n";
}
