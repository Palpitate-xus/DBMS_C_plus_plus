#!/usr/bin/env python3
"""REFRESH MATERIALIZED VIEW preserves typed values and atomic old data."""

import importlib.util
from pathlib import Path
from random import Random


def query(runner, client, server, sql):
    return runner.decode_wire_result(
        client.simple_query(server["sock"], sql), include_types=True)


def check_create_if_not_exists(runner, client, server):
    sock = server["sock"]

    def success(sql, tag):
        assert query(runner, client, server, sql) == ([], None, "", [], tag, []), sql

    def skipped(sql, name, ready=b"I", prefix=()):
        frames = client.simple_query(sock, sql) if not prefix else run_extended(sql)
        assert [kind for kind, _ in frames] == [*prefix, b"N", b"C", b"Z"], frames
        notice = frames[len(prefix)][1].split(b"\0")
        assert [item for item in notice if item.startswith((b"S", b"C", b"M"))] == [
            b"SNOTICE", b"C42P07", f'Mrelation "{name}" already exists, skipping'.encode()], frames
        assert frames[-2:] == [(b"C", b"CREATE MATERIALIZED VIEW\0"), (b"Z", ready)], frames

    def run_extended(sql):
        sock.sendall(client.typed(b"P", b"\0" + sql.encode() + b"\0\0\0") +
                     client.typed(b"B", bytes(8)) + client.typed(b"E", bytes(5)) + client.typed(b"S"))
        return client.read_until_ready(sock)

    success("CREATE TABLE preflight_table (id int)", "CREATE TABLE")
    success("CREATE INDEX preflight_index ON preflight_table(id)", "CREATE INDEX")
    success("CREATE VIEW preflight_view AS SELECT 3 AS answer", "CREATE VIEW")
    success("CREATE SEQUENCE preflight_sequence", "CREATE SEQUENCE")
    success("CREATE SCHEMA matview_preflight", "CREATE SCHEMA")
    define = 'CREATE MATERIALIZED VIEW IF NOT EXISTS matview_preflight."Saved"'
    success(define + "(answer) AS SELECT 7 WITH NO DATA", "CREATE MATERIALIZED VIEW")
    skipped(define + " AS SELECT 1/0 AS answer", "Saved", prefix=(b"1", b"2"))
    assert query(runner, client, server, 'SELECT answer FROM matview_preflight."Saved"')[1] == "55000"
    success('REFRESH MATERIALIZED VIEW matview_preflight."Saved"', "REFRESH MATERIALIZED VIEW")
    skipped(define + "(one,two) AS SELECT 1", "Saved")
    skipped(define + " AS SELECT 2 AS duplicate, 3 AS duplicate", "Saved")
    assert query(runner, client, server, 'SELECT answer FROM matview_preflight."Saved"') == (
        [["7"]], None, "", ["answer"], "SELECT 1", [23])

    for name in ("preflight_table", "preflight_index", "preflight_view", "preflight_sequence"):
        skipped(f"CREATE MATERIALIZED VIEW IF NOT EXISTS {name} AS SELECT 1/0 AS answer", name)
    for tail, expected in (("SELECT FROM", "42601"), ("SELECT id FROM no_preflight_source", "42P01"),
                           ("SELECT no_column FROM preflight_table", "42703")):
        assert query(runner, client, server, f"{define} AS {tail}")[1] == expected, tail
    assert query(runner, client, server, 'CREATE MATERIALIZED VIEW matview_preflight."Saved" AS SELECT 1')[1] == "42P07"
    assert query(runner, client, server, 'CREATE MATERIALIZED VIEW matview_preflight."Saved" '
                 'AS SELECT id FROM no_preflight_source')[1] == "42P01"

    success("BEGIN", "BEGIN")
    skipped(define + " AS SELECT 1", "Saved", b"T")
    success("SAVEPOINT before_new", "SAVEPOINT")
    success("CREATE MATERIALIZED VIEW IF NOT EXISTS PreflightNew AS SELECT 17 AS value", "SELECT 1")
    skipped("CREATE MATERIALIZED VIEW IF NOT EXISTS preflightnew AS SELECT 20 AS value", "preflightnew", b"T")
    success("ROLLBACK TO SAVEPOINT before_new", "ROLLBACK")
    success("COMMIT", "COMMIT")
    assert query(runner, client, server, "SELECT value FROM preflightnew")[1] == "42P01"


def check_projection_queries(runner, client, server):
    def check(sql, tag=None, *, state=None, rows=(), names=(), types=()):
        data, error, message, labels, command, oids = query(runner, client, server, sql)
        assert (data, error, labels, command, oids) == (
            [list(row) for row in rows], state, list(names), tag, list(types)), (sql, message, data, error, labels, command, oids)

    check("CREATE SCHEMA matview_input", "CREATE SCHEMA")
    check("CREATE SCHEMA matview_other", "CREATE SCHEMA")
    for schema in ("matview_input", "matview_other"):
        check(f"CREATE TABLE {schema}.stock(k int PRIMARY KEY,qty bigint,note varchar(8))", "CREATE TABLE")
    check("INSERT INTO matview_input.stock VALUES (1,9007199254740993,''),(2,NULL,NULL),(3,-4,'skip')", "INSERT 0 3")
    check("INSERT INTO matview_other.stock VALUES (3,2,'other')", "INSERT 0 1")
    check("SET search_path TO matview_input, public", "SET")
    check('CREATE MATERIALIZED VIEW public.stock_summary("Code") AS '
          'SELECT s.k, s.qty+2 AS amount, s.note AS label FROM stock s WHERE qty IS NULL OR qty>0', "SELECT 2")
    output = 'SELECT "Code",amount,label FROM public.stock_summary ORDER BY "Code"'
    names, types = ("Code", "amount", "label"), (23, 20, 1043)
    before = [("1", "9007199254740995", ""), ("2", None, None)]
    check(output, "SELECT 2", rows=before, names=names, types=types)
    check("SELECT attnum,atttypid,atttypmod FROM pg_attribute "
          "WHERE attrelid='public.stock_summary'::regclass AND attnum>0 ORDER BY attnum", "SELECT 3",
          rows=[("1", "23", "-1"), ("2", "20", "-1"), ("3", "1043", "12")],
          names=("attnum", "atttypid", "atttypmod"), types=(21, 26, 23))

    check("SET search_path TO matview_other, public", "SET")
    check("UPDATE matview_input.stock SET qty=5,note='fresh' WHERE k=1", "UPDATE 1")
    check(output, "SELECT 2", rows=before, names=names, types=types)
    check("REFRESH MATERIALIZED VIEW public.stock_summary", "REFRESH MATERIALIZED VIEW")
    fresh = [("1", "7", "fresh"), ("2", None, None)]
    check(output, "SELECT 2", rows=fresh, names=names, types=types)
    check("BEGIN", "BEGIN")
    check("UPDATE matview_input.stock SET qty=13 WHERE k=1", "UPDATE 1")
    check("REFRESH MATERIALIZED VIEW public.stock_summary", "REFRESH MATERIALIZED VIEW")
    check(output, "SELECT 2", rows=[("1", "15", "fresh"), ("2", None, None)], names=names, types=types)
    check("ROLLBACK", "ROLLBACK")
    check(output, "SELECT 2", rows=fresh, names=names, types=types)

    check("CREATE MATERIALIZED VIEW public.invalid_summary AS SELECT 1 AS same, 2 AS same", state="42701")
    check("CREATE MATERIALIZED VIEW public.invalid_summary(one,two) AS SELECT 1", state="42601")
    check("CREATE MATERIALIZED VIEW public.invalid_summary AS SELECT 1/0 AS total", state="22012")
    check("CREATE MATERIALIZED VIEW public.invalid_summary AS SELECT 1/0 AS total WITH NO DATA",
          "CREATE MATERIALIZED VIEW")
    check("REFRESH MATERIALIZED VIEW public.invalid_summary", state="22012")
    check("SELECT total FROM public.invalid_summary", state="55000")
    check("DROP MATERIALIZED VIEW public.invalid_summary", "DROP MATERIALIZED VIEW")

    check("CREATE MATERIALIZED VIEW public.stock_ratio AS "
          "SELECT 100 / qty AS ratio FROM matview_input.stock WHERE k=1", "SELECT 1")
    check("UPDATE matview_input.stock SET qty=0 WHERE k=1", "UPDATE 1")
    check("REFRESH MATERIALIZED VIEW public.stock_ratio", state="22012")
    check("SELECT ratio FROM public.stock_ratio", "SELECT 1", rows=[("20",)], names=("ratio",), types=(20,))
    check("SET search_path TO public", "SET")

    check("CREATE TABLE population_input (id int, divisor int)", "CREATE TABLE")
    check("INSERT INTO population_input VALUES (1,2),(2,0)", "INSERT 0 2")
    check("BEGIN", "BEGIN")
    check("CREATE MATERIALIZED VIEW kept_population AS SELECT id,divisor FROM population_input", "SELECT 2")
    check("SAVEPOINT before_load", "SAVEPOINT")
    check("CREATE MATERIALIZED VIEW failed_population AS SELECT 10/divisor AS step FROM population_input",
          state="22012")
    check("ROLLBACK TO SAVEPOINT before_load", "ROLLBACK")
    check("SELECT oid FROM pg_class WHERE relname='failed_population' AND relkind='m'", "SELECT 0",
          names=("oid",), types=(26,))
    check("UPDATE population_input SET divisor=5 WHERE id=2", "UPDATE 1")
    check("REFRESH MATERIALIZED VIEW kept_population", "REFRESH MATERIALIZED VIEW")
    saved = "SELECT id,divisor FROM kept_population ORDER BY id"
    columns = ("id", "divisor")
    check(saved, "SELECT 2", rows=[("1", "2"), ("2", "5")], names=columns, types=(23,23))
    check("ROLLBACK TO SAVEPOINT before_load", "ROLLBACK")
    check(saved, "SELECT 2", rows=[("1", "2"), ("2", "0")], names=columns, types=(23,23))
    check("COMMIT", "COMMIT")
    check(saved, "SELECT 2", rows=[("1", "2"), ("2", "0")], names=columns, types=(23,23))

    check("BEGIN", "BEGIN")
    notices = client.simple_query(server["sock"], "DROP VIEW IF EXISTS missing_population_input")
    assert [kind for kind, _ in notices] == [b"N", b"C", b"Z"], notices
    assert notices[-2:] == [(b"C", b"DROP VIEW\0"), (b"Z", b"T")], notices
    check("INSERT INTO population_input VALUES (3,8)", "INSERT 0 1")
    check("SAVEPOINT after_insert", "SAVEPOINT")
    check("CREATE MATERIALIZED VIEW failed_population AS SELECT 10/divisor AS step FROM population_input",
          state="22012")
    check("ROLLBACK TO SAVEPOINT after_insert", "ROLLBACK")
    check("COMMIT", "COMMIT")
    check("SELECT id,divisor FROM population_input ORDER BY id", "SELECT 3",
          rows=[("1", "2"), ("2", "0"), ("3", "8")], names=columns, types=(23,23))

    large_note = "".join(Random(81).choices("0123456789abcdefghijklmnopqrstuvwxyz", k=9000))
    check("CREATE TABLE payload_input (id int PRIMARY KEY,qty bigint,note text)", "CREATE TABLE")
    check(f"INSERT INTO payload_input VALUES (1,-9223372036854775808,'{large_note}'),"
          "(2,NULL,''),(3,9007199254740993,NULL)", "INSERT 0 3")
    check("CREATE MATERIALIZED VIEW payload_saved AS SELECT note AS label,qty,id FROM payload_input", "SELECT 3")
    payload_select = "SELECT id,qty,label FROM payload_saved ORDER BY id"
    payload_names, payload_types = ("id", "qty", "label"), (23, 20, 25)
    expected_payload = [("1", "-9223372036854775808", large_note), ("2", None, ""),
                        ("3", "9007199254740993", None)]
    check(payload_select, "SELECT 3", rows=expected_payload, names=payload_names, types=payload_types)
    check("UPDATE payload_input SET note='fresh' WHERE id=2", "UPDATE 1")
    check("REFRESH MATERIALIZED VIEW payload_saved", "REFRESH MATERIALIZED VIEW")
    expected_payload[1] = ("2", None, "fresh")
    check(payload_select, "SELECT 3", rows=expected_payload, names=payload_names, types=payload_types)

    check('CREATE TABLE matview_input."InputStock" (id int PRIMARY KEY,qty bigint,note varchar(8))',
          "CREATE TABLE")
    check('CREATE TABLE matview_other."InputStock" (id int PRIMARY KEY,qty bigint,note varchar(8))',
          "CREATE TABLE")
    check('INSERT INTO matview_input."InputStock" VALUES (1,9007199254740993,\'\'),(2,NULL,NULL),(3,-4,\'last\')',
          "INSERT 0 3")
    check('INSERT INTO matview_other."InputStock" VALUES (3,23,\'other\')', "INSERT 0 1")
    check("SET search_path TO matview_input, public", "SET")
    check('CREATE MATERIALIZED VIEW public.table_snapshot("Code") AS TABLE "InputStock"', "SELECT 3")
    snapshot = 'SELECT "Code",qty,note FROM public.table_snapshot ORDER BY "Code"'
    snapshot_names, snapshot_types = ("Code", "qty", "note"), (23, 20, 1043)
    initial = [("1", "9007199254740993", ""), ("2", None, None), ("3", "-4", "last")]
    check(snapshot, "SELECT 3", rows=initial, names=snapshot_names, types=snapshot_types)
    check("SELECT atttypmod FROM pg_attribute WHERE attrelid='public.table_snapshot'::regclass "
          "AND attname='note'", "SELECT 1", rows=[("12",)], names=("atttypmod",), types=(23,))
    check('CREATE MATERIALIZED VIEW public.last_stock AS TABLE ONLY matview_input."InputStock" '
          'ORDER BY id DESC LIMIT 1 WITH NO DATA', "CREATE MATERIALIZED VIEW")
    last = "SELECT id,qty,note FROM public.last_stock"
    check(last, state="55000")

    check("SET search_path TO matview_other, public", "SET")
    check('UPDATE matview_input."InputStock" SET qty=7,note=\'fresh\' WHERE id=3', "UPDATE 1")
    check("REFRESH MATERIALIZED VIEW public.last_stock", "REFRESH MATERIALIZED VIEW")
    check(last, "SELECT 1", rows=[("3", "7", "fresh")], names=("id", "qty", "note"), types=snapshot_types)
    check("REFRESH MATERIALIZED VIEW public.table_snapshot", "REFRESH MATERIALIZED VIEW")
    initial[-1] = ("3", "7", "fresh")
    check(snapshot, "SELECT 3", rows=initial, names=snapshot_names, types=snapshot_types)

    check("BEGIN", "BEGIN")
    check("SAVEPOINT before_empty", "SAVEPOINT")
    check("REFRESH MATERIALIZED VIEW public.table_snapshot WITH NO DATA", "REFRESH MATERIALIZED VIEW")
    check(snapshot, state="55000")
    check("ROLLBACK TO SAVEPOINT before_empty", "ROLLBACK")
    check("COMMIT", "COMMIT")
    check(snapshot, "SELECT 3", rows=initial, names=snapshot_names, types=snapshot_types)
    check("REFRESH MATERIALIZED VIEW public.table_snapshot WITH NO DATA", "REFRESH MATERIALIZED VIEW")
    check(snapshot, state="55000")
    check("REFRESH MATERIALIZED VIEW public.table_snapshot WITH DATA", "REFRESH MATERIALIZED VIEW")
    check(snapshot, "SELECT 3", rows=initial, names=snapshot_names, types=snapshot_types)

    check('CREATE TABLE public.stock_history() INHERITS (matview_input."InputStock")', "CREATE TABLE")
    check("INSERT INTO public.stock_history VALUES (4,8,'older')", "INSERT 0 1")
    check('CREATE MATERIALIZED VIEW public.inherited_snapshot AS TABLE matview_input."InputStock" * '
          'UNION ALL VALUES (5,9,\'extra\')', "SELECT 5")
    check("SELECT id,qty,note FROM public.inherited_snapshot WHERE id>3 ORDER BY id", "SELECT 2",
          rows=[("4", "8", "older"), ("5", "9", "extra")], names=("id", "qty", "note"), types=(23,20,1043))
    check('REFRESH MATERIALIZED VIEW public.last_stock', "REFRESH MATERIALIZED VIEW")
    check(last, "SELECT 1", rows=[("3", "7", "fresh")], names=("id", "qty", "note"), types=snapshot_types)

    for tail, state in (("ORDER", "42601"), ('"InputStock" alias', "42601"), ('"InputStock" WHERE id=2', "42601"),
                        ('"InputStock" ORDER BY missing', "42703"), ("missing_input_stock", "42P01")):
        check(f"CREATE MATERIALIZED VIEW public.invalid_table AS TABLE {tail}", state=state)
    check("SET search_path TO public", "SET")


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "matview_refresh_pgdiff", root / "tests/compat/pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    try:
        check_create_if_not_exists(runner, client, server)
        check_projection_queries(runner, client, server)
        setup = [
            ("CREATE TABLE refresh_values ("
             "id INT, note VARCHAR(100), marker VARCHAR(100));"),
            ("CREATE MATERIALIZED VIEW refresh_values_mv AS "
             "SELECT id, note, marker FROM refresh_values;"),
            ("INSERT INTO refresh_values VALUES "
             "(1, 'hello world', ''), "
             "(2, '', NULL), "
             "(3, '  padded text  ', 'NULL'), "
             "(4, 'line one\nline two', 'two words');"),
        ]
        for sql in setup:
            _, state, message, _, _, _ = query(
                runner, client, server, sql)
            assert state is None, (sql, state, message)

        rows, state, message, headers, command_tag, type_oids = query(
            runner, client, server,
            "REFRESH MATERIALIZED VIEW refresh_values_mv;")
        assert state is None, (state, message)
        assert rows == [] and headers == [], (rows, headers)
        assert type_oids == [], type_oids
        assert command_tag == "REFRESH MATERIALIZED VIEW", command_tag

        expected = [
            ["1", "hello world", ""],
            ["2", "", None],
            ["3", "  padded text  ", "NULL"],
            ["4", "line one\nline two", "two words"],
        ]
        rows, state, message, headers, command_tag, type_oids = query(
            runner, client, server,
            "SELECT id, note, marker FROM refresh_values_mv ORDER BY id;")
        assert state is None, (state, message)
        assert rows == expected, rows
        assert headers == ["id", "note", "marker"], headers
        assert type_oids == [23, 1043, 1043], type_oids
        assert command_tag == "SELECT 4", command_tag

        # A WITH NO DATA materialized view exists but is not scannable until
        # it has been populated.  Both qualified and search_path resolution
        # must report PostgreSQL's object-not-in-prerequisite-state code.
        population_setup = [
            ("CREATE MATERIALIZED VIEW unpopulated_mv AS "
             "SELECT id, note FROM refresh_values WITH NO DATA;"),
            "CREATE SCHEMA reporting;",
            ("CREATE MATERIALIZED VIEW reporting.unpopulated_mv AS "
             "SELECT id, note FROM refresh_values WITH NO DATA;"),
        ]
        for sql in population_setup:
            _, state, message, _, _, _ = query(
                runner, client, server, sql)
            assert state is None, (sql, state, message)

        for sql in [
                "SELECT * FROM unpopulated_mv;",
                "SELECT * FROM public.unpopulated_mv;",
                "SELECT * FROM reporting.unpopulated_mv;"]:
            _, state, _, _, _, _ = query(runner, client, server, sql)
            assert state == "55000", (sql, state)

        _, state, message, _, _, _ = query(
            runner, client, server,
            "SET search_path TO reporting, public;")
        assert state is None, (state, message)
        _, state, _, _, _, _ = query(
            runner, client, server, "SELECT * FROM unpopulated_mv;")
        assert state == "55000", state

        # REFRESH uses the same namespace rules and publishes the new state
        # only after its existing atomic replacement commits.
        _, state, message, _, command_tag, _ = query(
            runner, client, server,
            "REFRESH MATERIALIZED VIEW unpopulated_mv;")
        assert state is None, (state, message)
        assert command_tag == "REFRESH MATERIALIZED VIEW", command_tag
        rows, state, message, headers, command_tag, _ = query(
            runner, client, server,
            "SELECT id, note FROM unpopulated_mv ORDER BY id;")
        assert state is None, (state, message)
        assert rows == [row[:2] for row in expected], rows
        assert headers == ["id", "note"], headers
        assert command_tag == "SELECT 4", command_tag

        _, state, message, _, _, _ = query(
            runner, client, server,
            "SET search_path TO public;")
        assert state is None, (state, message)
        _, state, message, _, _, _ = query(
            runner, client, server,
            "REFRESH MATERIALIZED VIEW unpopulated_mv;")
        assert state is None, (state, message)
        rows, state, message, _, _, _ = query(
            runner, client, server,
            "SELECT id FROM public.unpopulated_mv ORDER BY id;")
        assert state is None, (state, message)
        assert rows == [["1"], ["2"], ["3"], ["4"]], rows

        _, state, message, _, command_tag, _ = query(
            runner, client, server,
            "REFRESH MATERIALIZED VIEW public.unpopulated_mv WITH NO DATA;")
        assert state is None, (state, message)
        assert command_tag == "REFRESH MATERIALIZED VIEW", command_tag
        _, state, _, _, _, _ = query(
            runner, client, server,
            "SELECT * FROM public.unpopulated_mv;")
        assert state == "55000", state
        _, state, message, _, _, _ = query(
            runner, client, server,
            "REFRESH MATERIALIZED VIEW public.unpopulated_mv WITH DATA;")
        assert state is None, (state, message)

        _, state, message, _, _, _ = query(
            runner, client, server,
            "INSERT INTO refresh_values VALUES (5, 'new', 'row');")
        assert state is None, (state, message)
        _, state, _, _, _, _ = query(
            runner, client, server,
            "REFRESH MATERIALIZED VIEW CONCURRENTLY refresh_values_mv;")
        assert state == "0A000", state
        rows, state, message, _, _, _ = query(
            runner, client, server,
            "SELECT id, note, marker FROM refresh_values_mv ORDER BY id;")
        assert state is None, (state, message)
        assert rows == expected, rows

        failure_setup = [
            "CREATE TABLE refresh_failure_source (id INT, note TEXT);",
            "INSERT INTO refresh_failure_source VALUES (1, 'old value');",
            ("CREATE MATERIALIZED VIEW refresh_failure_mv AS "
             "SELECT id, note FROM refresh_failure_source;"),
            ("ALTER TABLE refresh_failure_source "
             "ALTER COLUMN id TYPE VARCHAR(20);"),
            ("INSERT INTO refresh_failure_source VALUES "
             "('not-an-integer', 'invalid replacement');"),
        ]
        for sql in failure_setup:
            _, state, message, _, _, _ = query(
                runner, client, server, sql)
            assert state is None, (sql, state, message)
        _, state, _, _, _, _ = query(
            runner, client, server,
            "REFRESH MATERIALIZED VIEW refresh_failure_mv;")
        assert state == "22023", state
        rows, state, message, _, command_tag, _ = query(
            runner, client, server,
            "SELECT id, note FROM refresh_failure_mv;")
        assert state is None, (state, message)
        assert rows == [["1", "old value"]], rows
        assert command_tag == "SELECT 1", command_tag

        print("[MATVIEW REFRESH PROTOCOL E2E] passed")
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
