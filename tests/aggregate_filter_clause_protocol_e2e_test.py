#!/usr/bin/env python3
"""SQL FILTER retains null tests and the complete nested function predicate."""

import importlib.util
from pathlib import Path


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "filter_clause_pgdiff", root / "tests" / "compat" / "pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    server = runner.start_ours(client)

    def query(sql):
        rows, state, message, _, _ = runner.decode_wire_result(
            client.simple_query(server["sock"], sql))
        assert state is None, (sql, state, message)
        return rows

    try:
        query("CREATE TABLE filter_clause (v NUMERIC,f INT,t TEXT);")
        query("INSERT INTO filter_clause VALUES (0.50,1,'other'),(0.500,1,'other'),(2.00,0,'a  )  b'),"
              "(NULL,1,'other'),(4.00,0,'other'),(8.00,NULL,'other');")
        actual = query("SELECT count(DISTINCT v) FILTER (WHERE f IS NULL),"
                       "count(DISTINCT v) FILTER (WHERE f IS NOT NULL),count(*) FROM filter_clause;")
        assert actual == [["1", "3", "6"]], actual
        actual = query("SELECT count(DISTINCT v) FILTER (WHERE abs(f)=0) FROM filter_clause;")
        assert actual == [["2"]], actual
        actual = query("SELECT count(*) FILTER (WHERE f IS NULL),"
                       "count(*) FILTER (WHERE f IS NOT NULL),count(*) FROM filter_clause;")
        assert actual == [["1", "5", "6"]], actual
        actual = query("SELECT count(*) FILTER (WHERE t='a  )  b') FROM filter_clause;")
        assert actual == [["1"]], actual
        actual = query("SELECT f,count(DISTINCT v) FILTER (WHERE abs(f)=0),"
                       "count(*) FILTER (WHERE f IS NULL) FROM filter_clause GROUP BY f ORDER BY f;")
        assert actual == [["0", "2", "0"], ["1", "0", "0"], [None, "0", "1"]], actual
        query("CREATE TABLE filter_sales(id INT PRIMARY KEY, amount INT);")
        for start in range(0, 2048, 256):
            values = ",".join(f"({i},{i % 10})" for i in range(start, start + 256))
            query("INSERT INTO filter_sales VALUES " + values)
        totals = ("SELECT sum(amount) FILTER (WHERE id<10), "
                  "count(*) FILTER (WHERE id BETWEEN 2000 AND 2003) FROM filter_sales")
        assert query(totals) == [["45", "4"]]
        plan = query("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + totals)
        assert any("indexRanges=2" in row[0] and "heapRowsFetched=14," in row[0]
                   and "usedPrimaryKeyRange=true" in row[0] for row in plan), plan
        assert query("SELECT sum(amount) FILTER (WHERE id<10),count(*) FROM filter_sales") == [["45", "2048"]]
        assert query("SELECT sum(amount) FILTER (WHERE id<0),count(*) FILTER (WHERE id<0) "
                     "FROM filter_sales") == [[None, "0"]]
        # The source WHERE still executes on rows excluded by every aggregate.
        frames = client.simple_query(server["sock"], "SELECT sum(amount) FILTER (WHERE id<10) "
                                     "FROM filter_sales WHERE 1/(id-11)>0")
        assert runner.decode_wire_result(frames)[1] == "22012", frames
        broad = "SELECT count(*) FILTER (WHERE id>=0) FROM filter_sales"
        assert query(broad) == [["2048"]]
        plan = query("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + broad)
        assert any("StoredCount" in row[0] for row in plan), plan
        assert any("TableScan" in row[0] and "actual rows=2048 " in row[0] for row in plan), plan
        assert query("SELECT 42;") == [["42"]]
        print("[AGGREGATE FILTER CLAUSE PROTOCOL E2E] passed")
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
