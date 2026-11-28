#!/usr/bin/env python3
"""Bare VALUES publishes exact PostgreSQL protocol rows and type metadata."""

import importlib.util
from pathlib import Path
from struct import pack

from session_setting_functions_protocol_e2e_test import Wire


def check_bound_values(wire):
    text = (b"column1", 0, 0, 25, -1, -1, 0)
    array = (b"column1", 0, 0, 1007, -1, -1, 0)
    for sql, rows, fields in (
        ("""VALUES ('a' COLLATE "C"), ('' COLLATE pg_catalog."C"), (NULL)""",
         [[b"a"], [b""], [None]], [text]),
        ("""VALUES ('a' COLLATE "C", 'b' COLLATE "POSIX"), ('c', NULL)""",
         [[b"a", b"b"], [b"c", None]], [text, (b"column2", *text[1:])]),
        ("VALUES (ARRAY[1, 2]), (ARRAY[3, NULL]), (NULL)",
         [[b"{1,2}"], [b"{3,NULL}"], [None]], [array]),
        ("VALUES ('abc'::name), ('def')",
         [[b"abc"], [b"def"]], [(b"column1", 0, 0, 19, 64, -1, 0)]),
        ("/* preceding comment */ VALUES /* split */ (1), (2)",
         [[b"1"], [b"2"]], [(b"column1", 0, 0, 23, 4, -1, 0)]),
    ):
        frames = wire.send_statements(sql)
        assert [kind for kind, _ in frames] == [b"T"] + [b"D"] * len(rows) + [b"C", b"Z"], (sql, frames)
        assert wire.client.row_description_fields(frames) == fields, (sql, frames)
        assert wire.client.data_row_values(frames) == rows, (sql, frames)
        assert frames[-2:] == [(b"C", f"SELECT {len(rows)}\0".encode()), (b"Z", b"I")], (sql, frames)

    wire.command("CREATE SEQUENCE plain_values_seq", "CREATE SEQUENCE")
    for sql, state in (
        ("""VALUES ('a' COLLATE "C"), ('b' COLLATE "POSIX")""", "42P21"),
        ("""VALUES (NULL COLLATE "C"), (NULL COLLATE "POSIX")""", "42P21"),
        ("""VALUES (nextval('plain_values_seq'), 'a' COLLATE "C"), (2, 'b' COLLATE "POSIX")""", "42P21"),
        ("VALUES ($1)", "42P02"),
        ("VALUES ('x'::text[])", "22P02"),
    ):
        frames = wire.send_statements(sql)
        assert [kind for kind, _ in frames] == [b"E", b"Z"], (sql, frames)
        wire.check(sql, frames, tag=None, state=state)
    wire.query("VALUES (nextval('plain_values_seq'))", rows=[("1",)], fields=[("column1", 20)])

    sql = "VALUES (ARRAY[1, 2]), (ARRAY[3, NULL]), (NULL::integer[])"
    frames = wire.exchange(wire.parse(sql) + wire.bind(result_format=1) + wire.describe_portal() +
                           wire.execute() + wire.packet(b"S"))
    assert [kind for kind, _ in frames] == [b"1", b"2", b"T", b"D", b"D", b"D", b"C", b"Z"], frames
    assert wire.client.row_description_fields(frames) == [(*array[:-1], 1)], frames
    assert wire.client.data_row_values(frames) == [
        [pack("!9i", 1, 0, 23, 2, 1, 4, 1, 4, 2)],
        [pack("!8i", 1, 1, 23, 2, 1, 4, 3, -1)],
        [None],
    ], frames
    assert frames[-2:] == [(b"C", b"SELECT 3\0"), (b"Z", b"I")], frames

    sql = """VALUES ($1 COLLATE "C"), ('' COLLATE pg_catalog."C"), (NULL)"""
    for result_format in (0, 1):
        frames = wire.exchange(wire.parse(sql, oids=(25,)) +
                               wire.bind(arguments=(b"word",), result_format=result_format) +
                               wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        assert [kind for kind, _ in frames] == [b"1", b"2", b"T", b"D", b"D", b"D", b"C", b"Z"], frames
        assert wire.client.row_description_fields(frames) == [(*text[:-1], result_format)], frames
        assert wire.client.data_row_values(frames) == [[b"word"], [b""], [None]], frames
        assert frames[-2:] == [(b"C", b"SELECT 3\0"), (b"Z", b"I")], frames


def check_values_placement(wire):
    wire.command("CREATE TABLE value_placement (id int)", "CREATE TABLE")
    wire.command("INSERT INTO value_placement VALUES (9), (11)", "INSERT 0 2")
    wire.command("CREATE SCHEMA value_placement_routines", "CREATE SCHEMA")
    wire.command("CREATE FUNCTION value_placement_routines.sum(n int) RETURNS int "
                 "LANGUAGE SQL IMMUTABLE AS 'SELECT n+10'", "CREATE FUNCTION")

    for sql, expected, oid in (
        ("VALUES (value_placement_routines.sum(1))", "11", 23),
        ("VALUES ((SELECT sum(id) FROM value_placement))", "20", 20),
        ("VALUES ((SELECT row_number() OVER () FROM value_placement LIMIT 1))", "1", 20),
        ("VALUES (1) FOR READ ONLY", "1", 23),
        ("VALUES (1) ORDER BY column1 FOR READ ONLY LIMIT 1", "1", 23),
    ):
        wire.query(sql, rows=[(expected,)], fields=[("column1", oid)])

    for sql, state in (
        ("VALUES (pg_catalog.sum(1))", "42803"),
        ("VALUES (count(*))", "42803"),
        ("VALUES (sum(NULL))", "42725"),
        ("VALUES (sum(true))", "42883"),
        ("VALUES (GROUPING(1))", "42803"),
        ("VALUES (GROUPING(missing))", "42703"),
        ("VALUES (pg_catalog.grouping(1))", "42883"),
        ("VALUES (sum(1) OVER ())", "42P20"),
        ("VALUES (row_number() OVER absent_window)", "42P20"),
        ("VALUES (row_number() OVER (ORDER BY missing))", "42P20"),
        ("VALUES (row_number(1) OVER ())", "42883"),
        ("VALUES (abs(1) OVER ())", "42809"),
        ("VALUES (value_placement_routines.sum(1) OVER ())", "42809"),
        ("SELECT * FROM (VALUES (sum(1))) AS v", "42803"),
        ("SELECT * FROM (VALUES (row_number() OVER ())) AS v", "42P20"),
        ("VALUES (1) FOR UPDATE", "0A000"),
        ("VALUES (1) FOR NO KEY UPDATE OF missing NOWAIT", "0A000"),
        ("VALUES (1) FOR SHARE SKIP LOCKED LIMIT 0", "0A000"),
        ("VALUES (1) FOR KEY SHARE FOR UPDATE", "0A000"),
        ("VALUES (1) FOR UPDATE OF", "42601"),
        ("VALUES (1) FOR UPDATE OF missing,", "42601"),
        ("VALUES (1) FOR SHARE SKIP", "42601"),
        ("VALUES (1) FOR UPDATE NOWAIT SKIP LOCKED", "42601"),
        ("VALUES (1) ORDER BY missing FOR UPDATE", "42703"),
        ("VALUES (missing) FOR UPDATE", "42703"),
        ("VALUES (1) FOR UPDATE UNION VALUES (2)", "42601"),
        ("(VALUES (1) FOR UPDATE) UNION VALUES (2)", "0A000"),
        ("VALUES (1) UNION VALUES (2) FOR SHARE", "0A000"),
        ("SELECT * FROM (VALUES (1) FOR UPDATE) AS v", "0A000"),
        ("INSERT INTO value_placement VALUES (1), (sum(1))", "42803"),
        ("INSERT INTO value_placement VALUES (row_number() OVER ())", "42P20"),
        ("INSERT INTO value_placement VALUES (GROUPING(1))", "42803"),
    ):
        frames = wire.send_statements(sql)
        assert [kind for kind, _ in frames] == [b"E", b"Z"], (sql, frames)
        wire.check(sql, frames, tag=None, state=state)

    wire.query("SELECT id FROM value_placement ORDER BY id FOR UPDATE OF value_placement NOWAIT",
               rows=[("9",), ("11",)], fields=[("id", 23)], tag="SELECT 2")
    wire.command("INSERT INTO value_placement VALUES ((SELECT sum(id)::int FROM value_placement))", "INSERT 0 1")
    wire.query("SELECT id FROM value_placement ORDER BY id", rows=[("9",), ("11",), ("20",)],
               fields=[("id", 23)], tag="SELECT 3")


def check_values_text_literals(wire):
    text = [("column1", 25)]
    for sql, rows in (
        ("VALUES ('stock ''north'''), (''), ('NULL'), (NULL), ('  é  ')",
         [("stock 'north'",), ("",), ("NULL",), (None,), ("  é  ",)]),
        (r"VALUES (E'a\nb'::text), (E'c\\d'::pg_catalog.text), (CAST(E'x\t' AS text)), (CAST(NULL AS text))",
         [("a\nb",), ("c\\d",), ("x\t",), (None,)]),
        ("VALUES (TEXT 'a'), ($$new\nline$$::text), ($tag$x ' y$tag$), (NULL::text)",
         [("a",), ("new\nline",), ("x ' y",), (None,)]),
        ("""VALUES ('z' COLLATE "C"), (NULL), ('' COLLATE pg_catalog."C")
         ORDER BY column1 NULLS FIRST""", [(None,), ("",), ("z",)]),
    ):
        wire.query(sql, rows=rows, fields=text, tag=f"SELECT {len(rows)}")

    sql = "VALUES ('é'::text), (CAST('' AS pg_catalog.text)), (NULL::text), ('NULL')"
    frames = wire.exchange(wire.parse(sql) + wire.bind(result_format=1) + wire.describe_portal() +
                           wire.execute() + wire.packet(b"S"))
    assert [kind for kind, _ in frames] == [b"1", b"2", b"T", b"D", b"D", b"D", b"D", b"C", b"Z"], frames
    assert wire.client.row_description_fields(frames) == [(b"column1", 0, 0, 25, -1, -1, 1)], frames
    assert wire.client.data_row_values(frames) == [["é".encode()], [b""], [None], [b"NULL"]], frames
    assert frames[-2:] == [(b"C", b"SELECT 4\0"), (b"Z", b"I")], frames

    wire.command("CREATE SEQUENCE values_text_seq", "CREATE SEQUENCE")
    wire.query("VALUES (nextval('values_text_seq')::text), ('literal'), (NULL)",
               rows=[("1",), ("literal",), (None,)], fields=text, tag="SELECT 3")
    wire.query("VALUES (currval('values_text_seq')::text)", rows=[("1",)], fields=text)
    wire.query("VALUES ('literal'::text(2))", tag=None, state="42601")

    wire.command("CREATE SCHEMA values_text_shadow", "CREATE SCHEMA")
    wire.command("CREATE TYPE values_text_shadow.text AS ENUM ('draft', 'sent')", "CREATE TYPE")
    result = wire.send_statements("SELECT 'values_text_shadow.text'::regtype::oid AS type_oid")
    enum_oid, = wire.client.data_row_values(result)[0]
    assert int(enum_oid) > 25, result
    wire.command("SET search_path = values_text_shadow, pg_catalog", "SET")
    for sql in ("VALUES ('a'), ('b'), (NULL)", "VALUES ('a'::pg_catalog.text), ('b'), (NULL)"):
        wire.query(sql, rows=[("a",), ("b",), (None,)], fields=text, tag="SELECT 3")
    wire.query("VALUES ('draft'::text), ('sent'), (NULL)",
               rows=[("draft",), ("sent",), (None,)], fields=[("column1", int(enum_oid))], tag="SELECT 3")
    wire.query("VALUES ('invalid'::text)", tag=None, state="22P02")
    wire.query("VALUES (TEXT 'invalid')", tag=None, state="22P02")
    wire.query("VALUES ('draft'::text), ('invalid')", tag=None, state="22P02")
    wire.query("VALUES ('a'::pg_catalog.text), ('draft'::values_text_shadow.text)", tag=None, state="42804")
    wire.command("RESET search_path", "RESET")
    wire.query("VALUES ('a'::text), ('b'), (NULL)", rows=[("a",), ("b",), (None,)], fields=text, tag="SELECT 3")


def check_literal_row_limits(wire):
    sql = "VALUES (1, 'one', false), (NULL, '   ', NULL), (-2, '', true), (3, NULL, FALSE)"
    fields = [("column1", 23), ("column2", 25), ("column3", 16)]
    rows = [("1", "one", "f"), (None, "   ", None), ("-2", "", "t"), ("3", None, "f")]
    for suffix, expected in (
        ("", rows), (" LIMIT 1", rows[:1]), (" OFFSET 1", rows[1:]),
        (" OFFSET 2 FETCH NEXT ROW ONLY", rows[2:3]),
        (" LIMIT 0 OFFSET 2", []), (" LIMIT 1 OFFSET 9223372036854775807", []),
        (" OFFSET (1+0) LIMIT (1+0)", rows[1:2]),
    ):
        wire.query(sql + suffix, rows=expected, fields=fields, tag=f"SELECT {len(expected)}")
    wire.query(sql + " LIMIT -1 OFFSET -1", tag=None, state="2201X", fields=fields)
    wire.query("VALUES (0001), (-0001), (-0), (+005), (0)",
               rows=[("1",), ("-1",), ("0",), ("5",), ("0",)], fields=[("column1", 23)], tag="SELECT 5")
    wire.query("VALUES (-9223372036854775808), (9223372036854775807), (NULL)",
               rows=[("-9223372036854775808",), ("9223372036854775807",), (None,)],
               fields=[("column1", 20)], tag="SELECT 3")
    wire.query("VALUES (9223372036854775808)", rows=[("9223372036854775808",)], fields=[("column1", 1700)])
    wire.query("VALUES (1), (TRUE) LIMIT 0", tag=None, state="42804")
    wire.query("VALUES (5), (1/0) LIMIT 1", tag=None, state="22012")
    wire.query("VALUES (5), (1/0) LIMIT 0 OFFSET 2", tag=None, state="22012")

    wire.command("CREATE SEQUENCE values_offset_seq", "CREATE SEQUENCE")
    calls = "VALUES " + ", ".join(["(nextval('values_offset_seq'))"] * 3)
    wide = [("column1", 20)]
    wire.query(calls + " LIMIT 1 OFFSET 1", rows=[("2",)], fields=wide)
    wire.query(calls + " LIMIT 0 OFFSET 2", rows=[], fields=wide, tag="SELECT 0")
    wire.query("SELECT currval('values_offset_seq') AS n", rows=[("2",)], fields=[("n", 20)])

    sql += " LIMIT 1 OFFSET 2"
    frames = wire.exchange(wire.parse(sql) + wire.bind(result_format=1) + wire.describe_portal() +
                           wire.execute() + wire.packet(b"S"))
    assert [kind for kind, _ in frames] == [b"1", b"2", b"T", b"D", b"C", b"Z"], frames
    assert wire.client.row_description_fields(frames) == [
        (b"column1", 0, 0, 23, 4, -1, 1), (b"column2", 0, 0, 25, -1, -1, 1),
        (b"column3", 0, 0, 16, 1, -1, 1),
    ], frames
    assert wire.client.data_row_values(frames) == [[pack("!i", -2), b"", b"\x01"]], frames
    assert frames[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")], frames


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "values_pgdiff", root / "tests/compat/pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    try:
        sql = (
            "VALUES ('hello world', '', 'NULL', NULL, 'line1\nline2', 1 + 2), "
            "('a,b', 'x', '', 'value', 'plain', 4);"
        )
        decoded = runner.decode_wire_result(
            client.simple_query(server["sock"], sql), include_types=True)
        rows, state, message, headers, command_tag, type_oids = decoded
        assert state is None, (state, message)
        assert headers == [
            "column1", "column2", "column3", "column4", "column5",
            "column6",
        ], headers
        assert rows == [
            ["hello world", "", "NULL", None, "line1\nline2", "3"],
            ["a,b", "x", "", "value", "plain", "4"],
        ], rows
        assert type_oids == [25, 25, 25, 25, 25, 23], type_oids
        assert command_tag == "SELECT 2", command_tag

        coerced = runner.decode_wire_result(
            client.simple_query(
                server["sock"], "VALUES (1), ('2'), (NULL);"),
            include_types=True)
        rows, state, message, headers, command_tag, type_oids = coerced
        assert state is None, (state, message)
        assert rows == [["1"], ["2"], [None]], rows
        assert headers == ["column1"], headers
        assert type_oids == [23], type_oids
        assert command_tag == "SELECT 3", command_tag

        preserved = runner.decode_wire_result(
            client.simple_query(
                server["sock"],
                "VALUES ('  padded  '), ('has space');"),
            include_types=True)
        rows, state, message, headers, command_tag, type_oids = preserved
        assert state is None, (state, message)
        assert rows == [["  padded  "], ["has space"]], rows
        assert type_oids == [25], type_oids

        identity = runner.decode_wire_result(
            client.simple_query(server["sock"], "VALUES (current_user);"),
            include_types=True)
        rows, state, message, headers, command_tag, type_oids = identity
        assert state is None, (state, message)
        assert rows == [["alice"]], rows
        assert type_oids == [19], type_oids

        promoted = runner.decode_wire_result(
            client.simple_query(
                server["sock"],
                "VALUES (1, DATE '2024-03-15'), "
                "(2.5, TIMESTAMP '2024-03-16 10:30:00');"),
            include_types=True)
        rows, state, message, headers, command_tag, type_oids = promoted
        assert state is None, (state, message)
        assert rows == [
            ["1", "2024-03-15 00:00:00"],
            ["2.5", "2024-03-16 10:30:00"],
        ], rows
        assert type_oids == [1700, 1114], type_oids
        assert command_tag == "SELECT 2", command_tag

        integer_ranges = runner.decode_wire_result(
            client.simple_query(
                server["sock"],
                "VALUES (-2147483648, 2147483648, "
                "9223372036854775808);"),
            include_types=True)
        rows, state, message, headers, command_tag, type_oids = integer_ranges
        assert state is None, (state, message)
        assert rows == [[
            "-2147483648", "2147483648", "9223372036854775808"
        ]], rows
        assert type_oids == [23, 20, 1700], type_oids

        _, state, _, _ = runner.ours_query(
            client, server["sock"], "VALUES (1), (2, 3);")
        assert state == "42601", state
        _, state, _, _ = runner.ours_query(
            client, server["sock"], "VALUES (1), (DATE '2024-03-15');")
        assert state == "42804", state
        _, state, _, _ = runner.ours_query(
            client, server["sock"], "VALUES ('1' || '2'), (3);")
        assert state == "42804", state

        error_cases = [
            ("VALUES (1 AS x);", "42601"),
            ("VALUES (1 bogus);", "42601"),
            ("VALUES (missing_name);", "42703"),
            ("VALUES (DEFAULT);", "42601"),
            ("VALUES (1,);", "42601"),
            ("VALUES (,1);", "42601"),
            ("VALUES (1),;", "42601"),
            ("VALUES (1), (true);", "42804"),
            ("VALUES (1), ('bad');", "22P02"),
        ]
        for query, expected_state in error_cases:
            _, state, _, _ = runner.ours_query(
                client, server["sock"], query)
            assert state == expected_state, (query, state)
            recovered = runner.decode_wire_result(
                client.simple_query(server["sock"], "VALUES (9);"),
                include_types=True)
            rows, state, message, headers, command_tag, type_oids = recovered
            assert state is None, (query, state, message)
            assert rows == [["9"]], (query, rows)
            assert type_oids == [23], (query, type_oids)
            assert command_tag == "SELECT 1", (query, command_tag)
        wire = Wire(client, server["sock"])
        check_bound_values(wire)
        check_values_placement(wire)
        check_values_text_literals(wire)
        check_literal_row_limits(wire)
        print("[VALUES STRUCTURED PROTOCOL E2E] passed")
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
