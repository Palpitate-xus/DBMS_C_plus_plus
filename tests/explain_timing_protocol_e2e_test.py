#!/usr/bin/env python3
"""TIMING controls node times and SUMMARY controls statement totals."""

import importlib.util
import itertools
from pathlib import Path


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "timing_pgdiff", root / "tests" / "compat" / "pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    server = runner.start_ours(client)

    def query(sql):
        rows, state, message, _, _ = runner.decode_wire_result(
            client.simple_query(server["sock"], sql))
        assert state is None, (sql, state, message)
        return "\n".join(row[0] for row in rows)

    try:
        query("CREATE TABLE explain_timing (id INT PRIMARY KEY);")
        query("INSERT INTO explain_timing VALUES (1),(2);")
        for timing, costs, buffers, summary in itertools.product(
                (False, True), (False, True), (False, True), (None, False, True)):
            flag = lambda value: "TRUE" if value else "FALSE"
            summary_option = "" if summary is None else ",SUMMARY " + flag(summary)
            sql = ("EXPLAIN (ANALYZE TRUE,TIMING " + flag(timing) +
                   ",COSTS " + flag(costs) + ",BUFFERS " + flag(buffers) +
                   summary_option + ") SELECT id FROM explain_timing WHERE id=1;")
            for _ in range(2):
                text = query(sql)
                assert ("actual time=" in text) == timing, (sql, text)
                assert ("Total runtime:" in text) == (summary is not False), (sql, text)
                assert ("Planning Time:" in text) == (summary is not False), (sql, text)
                assert text.count("rows=1 loops=2") == 2, (sql, text)
                assert "Actual rows: 1" in text, (sql, text)
                assert ("cost=" in text) == costs, (sql, text)
                assert ("Buffers:" in text) == buffers, (sql, text)
        target = "SELECT id FROM explain_timing WHERE id=1;"
        for header, summary in (
                ("EXPLAIN ", False),
                ("EXPLAIN (SUMMARY OFF) ", False),
                ("EXPLAIN (SUMMARY ON) ", True),
                ("EXPLAIN /* before options */ (SUMMARY /* ) , */\t1) ", True),
                ("EXPLAIN (SUMMARY TRUE, SUMMARY FALSE) ", False)):
            text = query(header + target)
            assert ("Planning Time:" in text) == summary, text
            assert "Total runtime:" not in text and "(actual " not in text, text
        assert query("SELECT 42;") == "42"
        print("[EXPLAIN TIMING PROTOCOL E2E] passed")
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
