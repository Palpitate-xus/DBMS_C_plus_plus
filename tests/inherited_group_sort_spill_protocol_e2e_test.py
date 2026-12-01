#!/usr/bin/env python3
"""Sorted rollups have the same cells on normal and disk-backed sort paths."""

import hashlib
import json

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire


def exercise(client, sock, reference=False, crash_restart=None, wide=False):
    wire = Wire(client, sock)
    quantity = 337 if wide else 160
    note_repetitions = 64 if wide else 16
    repeated = {0, 16, quantity - 1}
    records = []
    for index in range(quantity):
        zone = None if index == quantity - 1 else index
        special = index % 17
        memo = (None if special == 0 else "" if special == 1 else "NULL" if special == 2
                else hashlib.sha256(str(index).encode()).hexdigest() * note_repetitions + "\nπ\t")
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

    high_memory = "SET work_mem='16384kB'" if wide else "SET work_mem='4096kB'"
    skip = 13 if wide else 68
    page = f"{statement} LIMIT 4 OFFSET {skip}"
    original = wanted[skip:skip + 4]
    wire.command(high_memory, "SET")
    plan(statement, True, "memory", len(wanted))
    query(statement, wanted)
    wire.command("SET work_mem='64kB'", "SET")
    plan(statement, False)
    cases = [
        ("", "external merge", wanted),
        (f" LIMIT 4 OFFSET {skip}", "external merge", original),
        (" LIMIT 0", None, []),
    ]
    if not wide:
        cases.append((" LIMIT 3 OFFSET 3", "memory", wanted[3:6]))
    for suffix, method, rows in cases:
        plan(statement + suffix, True, method, len(rows))
        query(statement + suffix, rows)
    wire.command(high_memory, "SET")
    plan(page, True, "memory", 4)
    query(page, original)
    if crash_restart is not None:
        new_zone = quantity + 40
        newest = sorted(records + [(new_zone, "after restart", 1)],
                        key=lambda row: (-row[2], row[0] is None, -(row[0] or 0)))[skip:skip + 4]
        assert newest != original
        insert = f"INSERT INTO spill_rollup_child(zone,note) VALUES({new_zone},'after restart')"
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
        exercise(client, server["sock"], crash_restart=restart, wide=True)
    finally:
        runner.stop_ours(server)
    print("[INHERITED GROUP SORT SPILL] memory and disk results and descriptors match for both row widths")


if __name__ == "__main__":
    main()
