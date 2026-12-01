#!/usr/bin/env python3
"""JSON ANALYZE is one document with real execution counters, not text."""

import importlib.util
import itertools
import json
from pathlib import Path


def inherited_groups(expect, query_rows, reference=False):
    def explain(sql, analyze=False):
        options = "FORMAT JSON, COSTS OFF"
        if analyze:
            options += ", ANALYZE, TIMING OFF, SUMMARY OFF"
        result = json.loads(expect("EXPLAIN (" + options + ") " + sql))
        return result[0]["Plan"] if reference else result["plan"]

    def actual(sql, rows):
        plan = explain(sql, analyze=True)
        assert plan["Actual Rows" if reference else "actualRows"] == rows, plan
        return plan

    def find_node(node, name):
        if node["nodeType"] == name:
            return node
        for child in node.get("children", []):
            found = find_node(child, name)
            if found is not None:
                return found
        return None

    expect("CREATE TABLE explain_sales(zone int, qty int, "
           "danger int GENERATED ALWAYS AS(10/qty) VIRTUAL)")
    expect("CREATE TABLE explain_first() INHERITS(explain_sales)")
    expect("CREATE TABLE explain_second(qty int, zone int, "
           "danger int GENERATED ALWAYS AS(20/qty) VIRTUAL)")
    expect("ALTER TABLE explain_second INHERIT explain_sales")
    expect("CREATE TABLE explain_joint(danger int GENERATED ALWAYS AS(30/qty) VIRTUAL) "
           "INHERITS(explain_first,explain_second)")
    expect("INSERT INTO explain_sales(zone,qty) VALUES (1,1),(NULL,2)")
    expect("INSERT INTO explain_first(zone,qty) VALUES (1,3)")
    expect("INSERT INTO explain_second(zone,qty) VALUES (NULL,4)")
    expect("INSERT INTO explain_joint(zone,qty) VALUES (2,0)")
    expect("CREATE SEQUENCE explain_checks")
    selected = ("SELECT zone,count(*) FROM explain_sales GROUP BY zone "
                "HAVING zone=2 OR count(*)>1 ORDER BY zone NULLS LAST")
    plain = explain(selected)
    if not reference:
        append = find_node(plain, "Append")
        assert append and "actualRows" not in append, plain
        assert set(append["relations"].split(", ")) == {
            "explain_sales", "explain_first", "explain_second", "explain_joint"
        }, append
    assert query_rows(selected) == [["1", "2"], ["2", "1"], [None, "2"]]
    plan = actual(selected, 3)
    if not reference:
        assert find_node(plan, "Append")["actualRows"] == 5, plan
        assert find_node(plan, "GroupAggregate")["actualRows"] == 3, plan
        assert find_node(plan, "Sort")["actualRows"] == 3, plan
    if not reference:
        assert "Actual rows: 1" in expect("EXPLAIN (ANALYZE, TIMING OFF, SUMMARY OFF, COSTS OFF) " +
                                         selected + " LIMIT 1 OFFSET 1")
    plan = actual(selected + " LIMIT 1 OFFSET 1", 1)
    if not reference:
        assert find_node(plan, "GroupAggregate")["actualRows"] == 3, plan
    actual("SELECT count(*) FROM explain_sales GROUP BY zone "
           "HAVING zone IS NULL ORDER BY zone", 1)
    actual("SELECT zone,count(*) FROM explain_sales GROUP BY ROLLUP(zone) "
           "HAVING grouping(zone)=1 OR zone IS NULL ORDER BY count(*)", 2)
    mask_order = ("SELECT t.zone,count(*) FROM explain_sales AS t GROUP BY ROLLUP(t.zone) "
                  "ORDER BY GROUPING(t.zone) DESC,t.zone DESC NULLS LAST")
    assert query_rows(mask_order) == [[None, "5"], ["2", "1"], ["1", "2"], [None, "2"]]
    assert query_rows(mask_order + " LIMIT 2 OFFSET 1") == [["2", "1"], ["1", "2"]]
    explain(mask_order + " LIMIT 2 OFFSET 1")
    plan = actual(mask_order + " LIMIT 2 OFFSET 1", 2)
    if not reference:
        sort = find_node(plan, "Sort")
        assert sort["actualRows"] == 3 and sort["sortBound"] == "3", plan
        assert find_node(plan, "GroupAggregate")["actualRows"] == 4, plan
    assert expect("EXPLAIN (ANALYZE, FORMAT JSON) "
                  "SELECT t.zone,count(*) FROM explain_sales t GROUP BY ROLLUP(t.zone) "
                  "HAVING sum(danger)>0 ORDER BY grouping(t.zone) DESC,t.zone LIMIT 1", "22012") == ""
    actual("SELECT zone,count(*) FROM explain_sales GROUP BY zone "
           "HAVING (CASE WHEN zone IS NULL THEN false ELSE zone=1 END) AND count(*)>1 "
           "ORDER BY zone", 1)
    volatile = ("SELECT zone,count(*) FROM explain_sales GROUP BY zone "
                "HAVING count(*) FILTER (WHERE nextval('explain_checks')>0)>0 ORDER BY zone")
    explain(volatile)
    explain("(" + volatile + ")")
    if not reference:
        assert expect("EXPLAIN (FORMAT JSON) " + selected +
                      " LIMIT nextval('explain_checks')", "42601") == ""
    assert expect("SELECT nextval('explain_checks')") == "1"
    actual(volatile, 3)
    assert expect("SELECT currval('explain_checks')") == "6"
    plan = actual(volatile + " LIMIT 0", 0)
    if not reference:
        assert "actualRows" not in find_node(plan, "Append"), plan
    assert expect("SELECT currval('explain_checks')") == "6"
    failure = "SELECT zone,count(*) FROM explain_sales GROUP BY zone HAVING sum(danger)>0"
    explain(failure)
    assert expect("EXPLAIN (ANALYZE, FORMAT JSON) " + failure, "22012") == ""
    actual(selected, 3)
    expect("BEGIN")
    expect("SAVEPOINT original_links")
    expect("ALTER TABLE explain_joint NO INHERIT explain_first")
    actual(selected, 3)
    expect("ALTER TABLE explain_joint NO INHERIT explain_second")
    actual(selected, 2)
    expect("ROLLBACK TO original_links")
    actual(selected, 3)
    expect("COMMIT")


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "json_analyze_pgdiff", root / "tests" / "compat" / "pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    server = runner.start_ours(client)

    def expect(sql, state=None):
        rows, actual_state, message, _, _ = runner.decode_wire_result(
            client.simple_query(server["sock"], sql))
        assert actual_state == state, (sql, rows, actual_state, message)
        return "\n".join(row[0] for row in rows)

    def nodes(node):
        yield node
        for child in node.get("children", []):
            yield from nodes(child)

    try:
        expect("CREATE TABLE json_analyze (id INT PRIMARY KEY,value INT);")
        expect("INSERT INTO json_analyze VALUES (1,7),(2,8);")
        for costs, timing, buffers, summary in itertools.product(
                (False, True), (False, True), (False, True), (None, False, True)):
            flag = lambda value: "TRUE" if value else "FALSE"
            summary_option = "" if summary is None else ", SUMMARY " + flag(summary)
            sql = ("EXPLAIN (FORMAT JSON, ANALYZE TRUE, COSTS " + flag(costs) +
                   ", TIMING " + flag(timing) + ", BUFFERS " + flag(buffers) +
                   summary_option + ") SELECT id FROM json_analyze WHERE id=1;")
            for _ in range(2):
                encoded = expect(sql)
                try:
                    document = json.loads(encoded)
                except json.JSONDecodeError as error:
                    raise AssertionError((sql, encoded)) from error
                assert document["actualRows"] == 1, document
                assert ("executionTimeMs" in document) == (summary is not False), document
                assert ("planningTimeMs" in document) == (summary is not False), document
                assert ("totalCost" in document) == costs, document
                assert ("buffers" in document) == buffers, document
                executed = list(nodes(document["plan"]))
                assert any(node.get("nodeType") == "IndexScan" for node in executed), document
                for node in executed:
                    assert node["actualRows"] == 1 and node["actualLoops"] == 2, node
                    assert ("actualTimeMs" in node) == timing, node
                    assert ("cost" in node) == costs, node
        for option, summary in (("", False), (", SUMMARY OFF", False), (", SUMMARY 1", True)):
            sql = "EXPLAIN (FORMAT JSON" + option + ") SELECT id FROM json_analyze WHERE id=1;"
            document = json.loads(expect(sql))
            assert ("planningTimeMs" in document) == summary, document
            assert "executionTimeMs" not in document and "actualRows" not in document, document
        for value in ("2", "invalid", "'f'", "= OFF", "OFF extra"):
            assert expect("EXPLAIN (FORMAT JSON, SUMMARY " + value +
                          ") SELECT id FROM json_analyze;", "42601") == ""
        # The failed analyzed access must not return an earlier successful
        # JSON prefix or keep its relation lock after the error.
        primary = Path(server["dir"]) / "info" / "json_analyze.idx"
        assert primary.is_file(), primary
        primary.unlink()
        assert expect("EXPLAIN (FORMAT JSON, ANALYZE TRUE) SELECT id FROM json_analyze WHERE id=1;",
                      "XX001") == ""
        assert not primary.exists(), primary
        expect("REINDEX TABLE json_analyze;")
        assert expect("SELECT id FROM json_analyze WHERE id=1;") == "1"
        assert expect("SELECT 42;") == "42"
        def query_rows(sql):
            rows, state, message, _, _ = runner.decode_wire_result(client.simple_query(server["sock"], sql))
            assert state is None, (sql, message)
            return rows

        inherited_groups(expect, query_rows)
        print("[EXPLAIN JSON ANALYZE PROTOCOL E2E] passed")
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
