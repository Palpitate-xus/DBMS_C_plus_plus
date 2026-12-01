#!/usr/bin/env python3
"""Sorted rollups have the same cells on normal and disk-backed sort paths."""

import hashlib
import json

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire


def exercise(client, sock, reference=False, crash_restart=None):
    wire = Wire(client, sock)
    quantity = 160
    repeated = {0, 16, quantity - 1}
    records = []
    for index in range(quantity):
        zone = None if index == quantity - 1 else index
        special = index % 17
        memo = (None if special == 0 else "" if special == 1 else "NULL" if special == 2
                else hashlib.sha256(str(index).encode()).hexdigest() * 16 + "\nπ\t")
        records.append((zone, memo, 2 if index in repeated else 1))

    def literal(value):
        if value is None:
            return "NULL"
        if isinstance(value, int):
            return str(value)
        return "'" + value.replace("'", "''") + "'"

    wire.command('CREATE TABLE spill_rollups(zone int,note text COLLATE "C")', 'CREATE TABLE')
    wire.command('CREATE TABLE spill_rollup_child(note text COLLATE "C",zone int)', 'CREATE TABLE')
    wire.command('ALTER TABLE spill_rollup_child INHERIT spill_rollups', 'ALTER TABLE')
    for start in range(0, len(records), 16):
        batch = records[start:start + 16]
        values = ",".join("(" + literal(zone) + "," + literal(memo) + ")" for zone, memo, _ in batch)
        wire.command("INSERT INTO spill_rollups(zone,note) VALUES " + values, f"INSERT 0 {len(batch)}")
    values = ",".join("(" + literal(zone) + "," + literal(memo) + ")"
                      for zone, memo, count in records if count == 2)
    wire.command("INSERT INTO spill_rollup_child(zone,note) VALUES " + values, "INSERT 0 3")
    wanted = sorted(records, key=lambda row: (-row[2], row[0] is None, -(row[0] or 0)))
    wanted.append((None, None, quantity + len(repeated)))

    statement = ("SELECT o.zone,o.note,count(*) FROM spill_rollups o "
                 "GROUP BY GROUPING SETS ((o.zone,o.note),()) "
                 "ORDER BY grouping(o.zone,o.note),count(*) DESC,o.zone DESC NULLS LAST")

    def query(sql, rows, ready=b"I"):
        for fmt in (None, 0, 1):
            if fmt is None:
                messages = wire.send_statements(sql)
            else:
                messages = wire.exchange(wire.parse(sql) + wire.bind(result_format=fmt) +
                                         wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            assert not any(kind == b"E" for kind, _ in messages), (sql, fmt, messages[:7])
            fields = client.row_description_fields(messages)
            assert [(f[0], f[3], f[4], f[6]) for f in fields] == [
                (b"zone", 23, 4, fmt or 0), (b"note", 25, -1, fmt or 0), (b"count", 20, 8, fmt or 0)
            ], (sql, fmt, fields)

            def cell(value, width):
                if value is None:
                    return None
                if fmt == 1 and isinstance(value, int):
                    return value.to_bytes(width, "big", signed=True)
                return str(value).encode()

            actual = client.data_row_values(messages)
            expected = [[cell(zone, 4), cell(memo, -1), cell(count, 8)] for zone, memo, count in rows]
            assert actual == expected, (sql, fmt, len(actual), len(expected),
                                         [i for i, (a, w) in enumerate(zip(actual, expected)) if a != w][:12])
            assert messages[-2:] == [(b"C", f"SELECT {len(rows)}".encode() + b"\0"), (b"Z", ready)]

    def plan(sql, analyze, method=None, actual_rows=None):
        options = "FORMAT JSON, COSTS OFF"
        if analyze:
            options += ", ANALYZE, TIMING OFF, SUMMARY OFF"
        messages = wire.send_statements("EXPLAIN (" + options + ") " + sql)
        rows, state, message, *_ = runner.decode_wire_result(messages)
        assert state is None and len(rows) == len(rows[0]) == 1, (sql, state, message)
        payload = json.loads(rows[0][0])
        if reference:
            if analyze:
                assert payload[0]["Plan"]["Actual Rows"] == actual_rows, payload
            return

        def find(node):
            if node["nodeType"] == "Sort":
                return node
            for child in node.get("children", ()):
                result = find(child)
                if result is not None:
                    return result
            return None

        root = payload["plan"]
        sort = find(root)
        assert sort is not None and sort.get("sortMethod") == method, payload
        if analyze:
            assert root["actualRows"] == actual_rows, payload

    wire.command("SET work_mem='4096kB'", "SET")
    plan(statement, True, "memory", len(wanted))
    query(statement, wanted)
    wire.command("SET work_mem='64kB'", "SET")
    plan(statement, False)
    for suffix, method, rows in (
        ("", "external merge", wanted),
        (" LIMIT 3 OFFSET 3", "memory", wanted[3:6]),
        (" LIMIT 4 OFFSET 68", "external merge", wanted[68:72]),
        (" LIMIT 0", None, [])
    ):
        plan(statement + suffix, True, method, len(rows))
        query(statement + suffix, rows)
    wire.command("SET work_mem='4096kB'", "SET")
    plan(statement + " LIMIT 4 OFFSET 68", True, "memory", 4)
    query(statement + " LIMIT 4 OFFSET 68", wanted[68:72])
    if crash_restart is not None:
        page = statement + " LIMIT 4 OFFSET 68"
        original = wanted[68:72]
        newest = sorted(records + [(200, "after restart", 1)],
                        key=lambda row: (-row[2], row[0] is None, -(row[0] or 0)))[68:72]
        assert newest != original
        insert = "INSERT INTO spill_rollup_child(zone,note) VALUES(200,'after restart')"
        wire.command("SET work_mem='64kB'", "SET")
        wire.command("BEGIN", "BEGIN", b"T")
        wire.command(insert, "INSERT 0 1", b"T")
        query(page, newest, b"T")
        wire = Wire(client, crash_restart())
        wire.command("SET work_mem='64kB'", "SET")
        plan(page, True, "external merge", 4)
        query(page, original)
        wire.command(insert, "INSERT 0 1")
        wire = Wire(client, crash_restart())
        wire.command("SET work_mem='64kB'", "SET")
        plan(page, True, "external merge", 4)
        query(page, newest)
    wire.command("DROP TABLE spill_rollup_child,spill_rollups", "DROP TABLE")
    wire.command("RESET work_mem", "RESET")


def main():
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    def restart():
        runner.restart_ours_after_crash(server, client)
        return server["sock"]

    try:
        exercise(client, server["sock"], crash_restart=restart)
    finally:
        runner.stop_ours(server)
    print("[INHERITED GROUP SORT SPILL] memory and disk results and descriptors match")


if __name__ == "__main__":
    main()
