#!/usr/bin/env python3
"""Check SQL log positions against the active WAL files and wire types."""

from contextlib import closing
import json
from pathlib import Path
import socket
import struct

from copy_protocol_e2e_test import begin_copy
from session_setting_functions_protocol_e2e_test import Wire, runner


PG_LSN = 3220
NUMERIC = 1700
MAX_LSN = (1 << 64) - 1
SEGMENT_SIZE = 16 * 1024 * 1024


def read_position(wire, ready=b"I"):
    sql = "SELECT pg_current_wal_lsn() AS written, pg_current_wal_insert_lsn() AS inserted"
    messages = wire.send_statements(sql)
    rows = wire.client.data_row_values(messages)
    assert len(rows) == 1 and len(rows[0]) == 2, messages
    written, inserted = [value.decode("ascii") for value in rows[0]]
    wire.check(sql, messages, rows=[(written, inserted)], ready=ready,
               fields=[("written", PG_LSN), ("inserted", PG_LSN)])
    fields = wire.client.row_description_fields(messages)
    assert [field[3:] for field in fields] == [(PG_LSN, 8, -1, 0)] * 2, fields
    assert written == inserted, rows
    high, low = written.split("/")
    value = int(high, 16) << 32 | int(low, 16)
    assert written == f"{value >> 32:X}/{value & 0xffffffff:X}", rows
    return value


def read_flush_position(wire, ready=b"I"):
    sql = "SELECT pg_catalog.pg_current_wal_flush_lsn() AS flushed"
    messages = wire.send_statements(sql)
    rows = wire.client.data_row_values(messages)
    assert len(rows) == 1 and len(rows[0]) == 1 and rows[0][0] is not None, messages
    position = rows[0][0].decode("ascii")
    wire.check(sql, messages, rows=[(position,)], ready=ready, fields=[("flushed", PG_LSN)])
    assert wire.client.row_description_fields(messages)[0][3:] == (PG_LSN, 8, -1, 0)
    high, low = (int(piece, 16) for piece in position.split("/"))
    assert position == f"{high:X}/{low:X}", position
    return (high << 32) | low


def active_wal_end(data_dir):
    segments = (Path(data_dir) / "info" / "pg_wal").glob("[0-9A-F]" * 24)
    return max((int(path.name[8:], 16) * SEGMENT_SIZE + path.stat().st_size
                for path in segments), default=0)


def live_positions(wire, peer, data_dir):
    empty = read_position(wire)
    assert empty == active_wal_end(data_dir)
    assert 0 <= read_flush_position(wire) <= empty
    wire.command("CREATE TABLE wal_probe(id int PRIMARY KEY, note text)", "CREATE TABLE")
    before = read_position(wire)
    assert before >= empty and before == active_wal_end(data_dir)
    before_flush = read_flush_position(wire)
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("INSERT INTO wal_probe VALUES (1, 'kept'), (2, 'also kept')",
                 "INSERT 0 2", b"T")
    inserted = read_position(wire, b"T")
    assert inserted > before and inserted == active_wal_end(data_dir)
    assert read_position(peer) == inserted
    flushed = read_flush_position(wire, b"T")
    # A background flush can advance the shared position between requests,
    # even while the transaction is open. Bracket the peer's sample with
    # the writer's and require exact agreement after the synchronous commit.
    peer_flush = read_flush_position(peer)
    observed = read_flush_position(wire, b"T")
    assert before_flush <= flushed <= peer_flush <= observed <= inserted, (
        before_flush, flushed, peer_flush, observed, inserted)
    assert read_position(peer) == inserted == active_wal_end(data_dir)
    wire.command("COMMIT", "COMMIT")
    committed = read_position(wire)
    assert committed > inserted and committed == active_wal_end(data_dir)
    assert read_position(wire) == committed
    assert read_position(peer) == committed
    assert read_flush_position(wire) == read_flush_position(peer) == committed
    start_text = f"{before >> 32:X}/{before & 0xffffffff:X}"
    wire.query(f"SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '{start_text}') AS v",
               rows=[(str(committed - before),)], fields=[("v", NUMERIC)])
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("UPDATE wal_probe SET note = 'discarded' WHERE id = 1", "UPDATE 1", b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    restored = read_position(wire)
    assert restored > committed and restored == active_wal_end(data_dir)
    wire.query("SELECT note FROM wal_probe WHERE id = 1", rows=[("kept",)],
               fields=[("note", 25)])
    wire.command("CHECKPOINT", "CHECKPOINT")
    checkpoint = read_position(wire)
    assert checkpoint > restored and checkpoint == active_wal_end(data_dir)
    assert read_flush_position(wire) == checkpoint

    # An independent Execute must actually flush a checkpoint. A transaction
    # already owned by this connection must never be committed to make room.
    extended = Wire(wire.client, wire.sock, extended=True)
    extended.command("/* standalone */ ChEcKpOiNt;", "CHECKPOINT")
    after = read_position(wire)
    assert after > checkpoint and after == active_wal_end(data_dir)
    assert read_flush_position(wire) == after
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("UPDATE wal_probe SET note = 'pending' WHERE id = 1", "UPDATE 1", b"T")
    extended.query("CHECKPOINT", state="XX000", tag=None, ready=b"E")
    wire.command("ROLLBACK", "ROLLBACK")
    wire.query("SELECT note FROM wal_probe WHERE id = 1", rows=[("kept",)], fields=[("note", 25)])
    extended.command("CHECKPOINT", "CHECKPOINT")
    assert read_flush_position(wire) == active_wal_end(data_dir)


def sql_values(wire):
    for expression, result, oid in (
        ("pg_typeof(pg_catalog.pg_current_wal_insert_lsn())::text", "pg_lsn", 25),
        ("pg_typeof(pg_catalog.pg_current_wal_flush_lsn())::text", "pg_lsn", 25),
        ("'00000001/0000000a'::pg_catalog.pg_lsn", "1/A", PG_LSN),
        ("'0/f'::text::pg_lsn", "0/F", PG_LSN),
        ("NULL::pg_lsn", None, PG_LSN),
        ("pg_wal_lsn_diff('ffffffff/ffffffff', '0/0')", str(MAX_LSN), NUMERIC),
        ("pg_wal_lsn_diff('0/0', 'FFFFFFFF/FFFFFFFF')", str(-MAX_LSN), NUMERIC),
        ("pg_wal_lsn_diff('1/0', '0/FFFFFFFF')", "1", NUMERIC),
        ("pg_wal_lsn_diff(NULL, '0/0')", None, NUMERIC),
        ("'F/0'::pg_lsn < '10/0'::pg_lsn", "t", 16),
        ("'F/0'::pg_lsn = '0000000F/00000000'", "t", 16),
        ("'F/0'::pg_lsn BETWEEN 'D/0' AND '10/0'", "t", 16),
        ("NULL::pg_lsn IS DISTINCT FROM 'F/0'::pg_lsn", "t", 16),
        ("NULL::pg_lsn IS NOT DISTINCT FROM NULL", "t", 16),
    ):
        wire.query(f"SELECT {expression} AS v", rows=[(result,)], fields=[("v", oid)])
    for expression, state in (
        ("' F/0'::pg_lsn", "22P02"),
        ("'F/0 '::pg_lsn", "22P02"),
        ("'0/100000000'::pg_lsn", "22P02"),
        ("'000000000/0'::pg_lsn", "22P02"),
        ("'-1/0'::pg_lsn", "22P02"),
        ("'0/'::pg_lsn", "22P02"),
        ("'0xF/0'::pg_lsn", "22P02"),
        ("1::pg_lsn", "42846"),
        ("(NULL::int)::pg_lsn", "42846"),
        ("NULL::pg_lsn IS DISTINCT FROM NULL::int", "42883"),
        ("pg_wal_lsn_diff('0/0'::text, '0/0')", "42883"),
        ("pg_current_wal_lsn(1)", "42883"),
        ("pg_current_wal_flush_lsn(1)", "42883"),
        ("pg_current_wal_flush_lsn() OVER ()", "42809"),
        ("pg_wal_lsn_diff('0/0', '0/0') OVER ()", "42809"),
    ):
        wire.query(f"SELECT {expression} AS v", tag=None, state=state)
    wire.query("SELECT oid,typlen,typbyval,typalign,typstorage FROM pg_catalog.pg_type WHERE typname='pg_lsn'",
               rows=[("3220", "8", "t", "d", "p")],
               fields=[("oid", 26), ("typlen", 21), ("typbyval", 16),
                       ("typalign", 18), ("typstorage", 18)])


def bind_positions(wire, sql, values, *, binary=True, binary_result=True):
    body = b"\0\0" + struct.pack("!HHH", 1, int(binary), len(values))
    for value in values:
        body += struct.pack("!i", -1 if value is None else len(value))
        if value is not None:
            body += value
    body += struct.pack("!HH", 1, int(binary_result))
    return wire.exchange(wire.parse(sql, oids=(PG_LSN,) * len(values)) +
                         wire.packet(b"B", body) + wire.describe_portal() +
                         wire.execute() + wire.packet(b"S"))


def position_casts(wire):
    for expression, value, oid in (
        ("CAST('0000/f'::name AS pg_lsn)", "0/F", PG_LSN),
        ("NULL::name::pg_catalog.pg_lsn", None, PG_LSN),
        ("'00/f'::pg_lsn::name", "0/F", 19),
        ("'00/f'::pg_lsn::varchar(2)", "0/", 1043),
        ("'00/f'::pg_lsn::char(6)", "0/F   ", 1042),
        ("CAST('00/f'::pg_lsn AS pg_catalog.bpchar)", "0/F", 1042),
    ):
        wire.query(f"SELECT {expression} AS v", rows=[(value,)], fields=[("v", oid)])
    for expression in (
        "'0/F'::pg_lsn::numeric", "CAST(NULL::pg_lsn AS numeric)", "NULL::pg_lsn::bigint",
        "NULL::pg_lsn::float8", "'0/F'::pg_lsn::bytea", "NULL::pg_lsn::json",
        "'0/F'::pg_lsn::bit(4)", "NULL::pg_lsn::uuid", 'NULL::"char"::pg_lsn',
    ):
        wire.query(f"SELECT {expression} AS v", tag=None, state="42846")
    wire.query("SELECT CAST('0/F'::char(5) AS pg_lsn) AS v", tag=None, state="22P02")

    wire.command("CREATE DOMAIN wal_position_label AS text", "CREATE DOMAIN")
    wire.query("SELECT CAST('00/f'::pg_lsn AS wal_position_label) AS v", rows=[("0/F",)])
    wire.command("CREATE TEMP TABLE wal_cast(id int PRIMARY KEY,p pg_lsn,n text)", "CREATE TABLE")
    wire.command("INSERT INTO wal_cast VALUES (1,'0000/f','00/f'),(2,NULL,NULL)", "INSERT 0 2")
    sql = ("SELECT p::name AS n, p::char(6) AS c, p::varchar(2) AS v, p::name::text AS t, "
           "p::pg_catalog.pg_lsn AS same, n::name::pg_lsn AS from_name FROM wal_cast ORDER BY id")
    expected = dict(rows=[("0/F", "0/F   ", "0/", "0/F", "0/F", "0/F"), (None,) * 6],
                    fields=[("n", 19), ("c", 1042), ("v", 1043), ("t", 25),
                            ("same", PG_LSN), ("from_name", PG_LSN)], tag="SELECT 2")
    wire.query(sql, **expected)
    Wire(wire.client, wire.sock, extended=True).query(sql, **expected)
    for sql in ("SELECT p::numeric FROM wal_cast WHERE false",
                "SELECT CAST(p AS bigint) FROM wal_cast LIMIT 0"):
        wire.query(sql, tag=None, state="42846")

    sql = "SELECT $1::name AS v"
    messages = bind_positions(wire, sql, (struct.pack("!Q", MAX_LSN),))
    assert [kind for kind, _ in messages] == [b"1", b"2", b"T", b"D", b"C", b"Z"], messages
    assert wire.client.row_description_fields(messages)[0][3:] == (19, 64, -1, 1), messages
    assert wire.client.data_row_values(messages) == [[b"FFFFFFFF/FFFFFFFF"]], messages
    invalid = wire.exchange(wire.parse("SELECT $1::numeric", oids=(PG_LSN,)) + wire.packet(b"S"))
    wire.check("invalid pg_lsn cast at Parse", invalid, tag=None, state="42846")
    assert [kind for kind, _ in invalid] == [b"E", b"Z"], invalid


def binary_values(wire):
    sql = "SELECT $1::pg_lsn AS v"
    for value, error in (
        (struct.pack("!Q", 0), None),
        (struct.pack("!Q", MAX_LSN), None),
        (struct.pack("!Q", 0x8000000100000002), None),
        (None, None),
        (b"", "08P01"),
        (bytes(7), "08P01"),
        (bytes(9), "22P03"),
    ):
        messages = bind_positions(wire, sql, (value,))
        if error:
            assert [kind for kind, _ in messages] == [b"1", b"E", b"Z"], messages
            wire.check(sql, messages, tag=None, state=error)
            continue
        assert [kind for kind, _ in messages] == [b"1", b"2", b"T", b"D", b"C", b"Z"], messages
        assert wire.client.row_description_fields(messages) == [(b"v", 0, 0, PG_LSN, 8, -1, 1)]
        assert wire.client.data_row_values(messages) == [[value]]
        assert messages[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")]

    target = read_flush_position(wire)
    written = read_position(wire)
    for call, expected in (("pg_current_wal_lsn", written), ("pg_current_wal_insert_lsn", written),
                           ("pg_current_wal_flush_lsn", target)):
        for qualifier in ("", "pg_catalog."):
            sql = f"SELECT {qualifier}{call}() AS lsn"
            statement = wire.exchange(wire.parse(sql) + wire.packet(b"D", b"S\0") + wire.packet(b"S"))
            assert [kind for kind, _ in statement] == [b"1", b"t", b"T", b"Z"], statement
            assert wire.client.row_description_fields(statement) == [(b"lsn", 0, 0, PG_LSN, 8, -1, 0)]
            messages = bind_positions(wire, sql, ())
            assert [kind for kind, _ in messages] == [b"1", b"2", b"T", b"D", b"C", b"Z"], messages
            assert wire.client.row_description_fields(messages) == [(b"lsn", 0, 0, PG_LSN, 8, -1, 1)]
            assert wire.client.data_row_values(messages) == [[struct.pack("!Q", expected)]]


def flush_under_user_role(wire):
    wire.command("CREATE ROLE wal_position_reader", "CREATE ROLE")
    expected = read_flush_position(wire)
    wire.command("SET ROLE wal_position_reader", "SET")
    assert read_flush_position(wire) == expected
    wire.command("RESET ROLE", "RESET")


def wal_position_arithmetic(wire):
    maximum = "FFFFFFFF/FFFFFFFF"
    for expression, result, oid in (
        ("'0/FFFFFF'::pg_lsn + 1", "0/1000000", PG_LSN),
        ("1::smallint + '0/FFFFFFFF'::pg_lsn", "1/0", PG_LSN),
        ("'1/0'::pg_lsn - 1::bigint", "0/FFFFFFFF", PG_LSN),
        ("'0/0'::pg_lsn + 18446744073709551615", maximum, PG_LSN),
        (f"'{maximum}'::pg_lsn - 18446744073709551615", "0/0", PG_LSN),
        (f"'0/0'::pg_lsn - '{maximum}'::pg_lsn", str(-MAX_LSN), NUMERIC),
        (f"'{maximum}'::pg_lsn - '0/0'", str(MAX_LSN), NUMERIC),
        ("'0/1' - '1/0'::pg_lsn", "-4294967295", NUMERIC),
        ("'2' + '0/1'::pg_lsn", "0/3", PG_LSN),
        ("'0/1'::pg_lsn + '2'", "0/3", PG_LSN),
        ("'0/1'::pg_lsn - 0.5", "0/1", PG_LSN),
        ("'0/1'::pg_lsn - 0.5000000000000000000001", "0/0", PG_LSN),
        ("'0/0'::pg_lsn - 0.49", "0/0", PG_LSN),
        (f"'{maximum}'::pg_lsn + 0.49", maximum, PG_LSN),
        ("'0/0'::pg_lsn + '4.294967296e9'", "1/0", PG_LSN),
        ("NULL::pg_lsn + 1", None, PG_LSN),
        ("NULL::pg_lsn - NULL", None, NUMERIC),
        ("CASE WHEN false THEN '0/0'::pg_lsn - 1 ELSE '0/F'::pg_lsn END", "0/F", PG_LSN),
    ):
        wire.query(f"SELECT {expression} AS v", rows=[(result,)], fields=[("v", oid)])
    for expression, state in (
        ("'0/0'::pg_lsn - 1", "22023"),
        ("'0/0'::pg_lsn + '-0.5'", "22023"),
        (f"'{maximum}'::pg_lsn + 0.5", "22023"),
        ("'0/0'::pg_lsn + 18446744073709551616", "22023"),
        ("'0/0'::pg_lsn + 'Infinity'", "0A000"),
        ("'0/0'::pg_lsn - 'NaN'::numeric", "0A000"),
        ("'1/0'::pg_lsn - '1'", "22P02"),
        ("NULL::pg_lsn + 'bad'", "22P02"),
        ("'bad' - NULL::pg_lsn", "22P02"),
        ("1 - '0/F'::pg_lsn", "42883"),
        ("'0/F'::pg_lsn + '0/F'::pg_lsn", "42883"),
        ("'0/F'::pg_lsn * 2", "42883"),
        ("'0/F'::pg_lsn + 1::real", "42883"),
        ("NULL::pg_lsn + '1'::varchar", "42883"),
    ):
        wire.query(f"SELECT {expression} AS v", tag=None, state=state)

    sql = "SELECT $1 + 1 AS v"
    frames = bind_positions(wire, sql, (struct.pack("!Q", 0xffffffff),))
    assert [kind for kind, _ in frames] == [b"1", b"2", b"T", b"D", b"C", b"Z"], frames
    assert wire.client.row_description_fields(frames) == [(b"v", 0, 0, PG_LSN, 8, -1, 1)]
    assert wire.client.data_row_values(frames) == [[struct.pack("!Q", 1 << 32)]]
    sql = "SELECT $1 - $2 AS v"
    frames = wire.exchange(wire.parse(sql, oids=(PG_LSN, NUMERIC)) +
                           wire.bind(arguments=(b"1/0", b"1")) + wire.describe_portal() +
                           wire.execute() + wire.packet(b"S"))
    wire.check(sql, frames, rows=[("0/FFFFFFFF",)], fields=[("v", PG_LSN)])

    for sql, oids, inferred, arguments, value, output in (
        ("SELECT '0/F'::pg_lsn + $1 AS v", (), (NUMERIC,), (b"2.5",), "0/12", PG_LSN),
        ("SELECT $1 - '1/0'::pg_lsn AS v", (), (PG_LSN,), (b"0/1",), "-4294967295", NUMERIC),
        ("SELECT $1 - $2 AS v", (PG_LSN, 0), (PG_LSN, PG_LSN), (b"1/0", b"0/F"), "4294967281", NUMERIC),
    ):
        messages = wire.exchange(wire.parse(sql, oids=oids) + wire.packet(b"D", b"S\0") + wire.packet(b"S"))
        assert [kind for kind, _ in messages] == [b"1", b"t", b"T", b"Z"], messages
        assert messages[1] == (b"t", struct.pack(f"!H{len(inferred)}I", len(inferred), *inferred))
        assert wire.client.row_description_fields(messages)[0][3] == output, messages
        bound = wire.exchange(wire.bind(arguments=arguments) + wire.describe_portal() +
                              wire.execute() + wire.packet(b"S"))
        wire.check(sql, bound, rows=[(value,)], fields=[("v", output)])

    wire.command("CREATE TABLE lsn_arithmetic(id int PRIMARY KEY, p pg_lsn, bytes numeric)", "CREATE TABLE")
    wire.command("INSERT INTO lsn_arithmetic VALUES (1,'0/FFFFFFFF',1), (2,NULL,0), (3,'0/0',-1)",
                 "INSERT 0 3")
    stored = "SELECT id, p + bytes AS shifted FROM lsn_arithmetic WHERE id < 3 ORDER BY id"
    wire.query(stored, rows=[("1", "1/0"), ("2", None)], tag="SELECT 2", fields=[("id", 23), ("shifted", PG_LSN)])
    wire.query("SELECT p + bytes AS shifted FROM lsn_arithmetic WHERE false",
               rows=[], tag="SELECT 0", fields=[("shifted", PG_LSN)])
    wire.query("WITH moved AS (SELECT p + bytes AS pos FROM lsn_arithmetic WHERE id = 1) "
               "SELECT pos - '0/FFFFFFFF'::pg_lsn AS d FROM moved",
               rows=[("1",)], fields=[("d", NUMERIC)])
    wire.query("SELECT v FROM (VALUES ('0/A'::pg_lsn + 1), ('0/1'::pg_lsn - 0.51)) AS rows(v) ORDER BY v",
               rows=[("0/0",), ("0/B",)], tag="SELECT 2", fields=[("v", PG_LSN)])
    wire.query("UPDATE lsn_arithmetic SET p = p + bytes WHERE id = 1 RETURNING p",
               rows=[("1/0",)], tag="UPDATE 1", fields=[("p", PG_LSN)])
    wire.query("UPDATE lsn_arithmetic SET p = p + bytes WHERE id = 3", tag=None, state="22023")
    wire.query("SELECT p FROM lsn_arithmetic WHERE id = 3", rows=[("0/0",)], fields=[("p", PG_LSN)])
    sql = "SELECT p + $1 AS v FROM lsn_arithmetic WHERE id = 1"
    frames = wire.exchange(wire.parse(sql) + wire.bind(arguments=(b"1",)) +
                           wire.describe_portal() + wire.execute() + wire.packet(b"S"))
    wire.check(sql, frames, rows=[("1/1",)], fields=[("v", PG_LSN)])


def resolved_input_type(wire):
    wire.command("CREATE DOMAIN public.pg_lsn AS text CHECK (VALUE = 'custom')",
                 "CREATE DOMAIN")
    wire.command("SET search_path TO public, pg_catalog", "SET")
    wire.query("SELECT 'custom'::pg_lsn::text AS v", rows=[("custom",)], fields=[("v", 25)])
    wire.query("VALUES ('0/f'), ('0/F'::pg_catalog.pg_lsn + 1)", rows=[("0/F",), ("0/10",)],
               tag="SELECT 2", fields=[("column1", PG_LSN)])

    unqualified = "SELECT pg_wal_lsn_diff('1/0', '0/FFFFFFFF') AS v"
    qualified = "SELECT pg_catalog.pg_wal_lsn_diff('1/0', '0/FFFFFFFF') AS v"
    for sql in (unqualified, qualified):
        wire.query(sql, rows=[("1",)], fields=[("v", NUMERIC)])
    wire.query("SELECT pg_catalog.pg_wal_lsn_diff(NULL, '0/0') AS v",
               rows=[(None,)], fields=[("v", NUMERIC)])
    wire.query(r"SELECT pg_wal_lsn_diff($$a/2$$, E'0/\x31') AS v",
               rows=[("42949672961",)], fields=[("v", NUMERIC)])
    wire.query("SELECT pg_catalog.pg_wal_lsn_diff('bad', '0/0') AS v",
               tag=None, state="22P02")
    wire.query("SELECT CASE WHEN true THEN 1 ELSE pg_catalog.pg_wal_lsn_diff('bad', '0/0') END AS v",
               tag=None, state="22P02")
    wire.query("SELECT pg_catalog.pg_wal_lsn_diff('bad', '0/0') OVER () AS v",
               tag=None, state="42809")

    wire.command("CREATE FUNCTION public.pg_wal_lsn_diff(a text,b text) RETURNS integer "
                 "LANGUAGE SQL AS $$ SELECT 123 $$", "CREATE FUNCTION")
    wire.query(unqualified, rows=[("123",)], fields=[("v", 23)])
    wire.query(qualified, rows=[("1",)], fields=[("v", NUMERIC)])
    wire.query("SELECT pg_wal_lsn_diff('1/0'::pg_catalog.pg_lsn,'0/FFFFFFFF'::pg_catalog.pg_lsn) AS v",
               rows=[("1",)], fields=[("v", NUMERIC)])
    wire.command("DROP FUNCTION public.pg_wal_lsn_diff(text, text)", "DROP FUNCTION")
    wire.query(unqualified, rows=[("1",)], fields=[("v", NUMERIC)])
    wire.command("DROP DOMAIN public.pg_lsn", "DROP DOMAIN")
    wire.command("RESET search_path", "RESET")


def typed_routines(wire):
    wire.command("CREATE TABLE log_positions(id int PRIMARY KEY, pos pg_lsn)", "CREATE TABLE")
    wire.command("INSERT INTO log_positions VALUES (1,'FFFFFFFF/FFFFFFFF'), (2,NULL), (3,'1/0')",
                 "INSERT 0 3")
    wire.command("CREATE DOMAIN public.pg_lsn AS text CHECK (VALUE = 'custom')",
                 "CREATE DOMAIN")
    wire.command("SET search_path TO public, pg_catalog", "SET")
    wire.command('CREATE FUNCTION public.echo_lsn(pos pg_catalog.pg_lsn) '
                 'RETURNS "pg_catalog"."pg_lsn" LANGUAGE SQL IMMUTABLE STRICT AS $$ SELECT pos $$',
                 "CREATE FUNCTION")
    wire.command("CREATE FUNCTION public.echo_lsn(pos pg_lsn) "
                 "RETURNS text LANGUAGE SQL AS $$ SELECT pos::text $$", "CREATE FUNCTION")
    wire.command("CREATE FUNCTION public.pl_echo_lsn(pos pg_catalog.pg_lsn) "
                 "RETURNS pg_catalog.pg_lsn LANGUAGE plpgsql IMMUTABLE STRICT AS $$ BEGIN RETURN pos; END $$",
                 "CREATE FUNCTION")
    wire.command("CREATE FUNCTION public.lsn_bytes(pos pg_catalog.pg_lsn) RETURNS numeric "
                 "LANGUAGE SQL IMMUTABLE STRICT AS $$ SELECT pg_catalog.pg_wal_lsn_diff(pos, '0/0') $$",
                 "CREATE FUNCTION")
    wire.query("SELECT public.echo_lsn('custom'::pg_lsn) AS v", rows=[("custom",)],
               fields=[("v", 25)])
    positive = "SELECT public.echo_lsn('1/0'::pg_catalog.pg_lsn) AS v"
    wire.query(positive, rows=[("1/0",)], fields=[("v", PG_LSN)])
    wire.query("SELECT public.echo_lsn(NULL::pg_catalog.pg_lsn) AS v", rows=[(None,)],
               fields=[("v", PG_LSN)])
    wire.query("SELECT pg_typeof(public.pl_echo_lsn('0/0'))::oid AS v",
               rows=[("3220",)], fields=[("v", 26)])
    wire.query("SELECT id, public.lsn_bytes(pos) AS bytes FROM log_positions ORDER BY id",
               rows=[("1", str(MAX_LSN)), ("2", None), ("3", "4294967296")],
               tag="SELECT 3", fields=[("id", 23), ("bytes", NUMERIC)])
    wire.query("SELECT public.lsn_bytes('bad') AS v", tag=None, state="22P02")
    wire.query("CREATE OR REPLACE FUNCTION public.echo_lsn(pos pg_catalog.pg_lsn) RETURNS bigint "
               "LANGUAGE SQL AS $$ SELECT 17::bigint $$", tag=None, state="42P13")

    sql = "SELECT pg_catalog.pg_wal_lsn_diff($1,$2) AS v"
    text = bind_positions(wire, sql, (b"FFFFFFFF/FFFFFFFF", b"0/0"),
                          binary=False, binary_result=False)
    wire.check(sql, text, rows=[(str(MAX_LSN),)], fields=[("v", NUMERIC)])
    bad = bind_positions(wire, sql + " WHERE false", (b"bad", b"0/0"),
                         binary=False, binary_result=False)
    assert [kind for kind, _ in bad] == [b"1", b"E", b"Z"], bad
    wire.check(sql, bad, tag=None, state="22P02")
    sql = "SELECT public.pl_echo_lsn($1) AS v"
    value = struct.pack("!Q", 0xFFFFFFFF00000001)
    binary = bind_positions(wire, sql, (value,))
    assert wire.client.row_description_fields(binary) == [(b"v", 0, 0, PG_LSN, 8, -1, 1)]
    assert wire.client.data_row_values(binary) == [[value]]
    assert binary[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")]

    wire.command("CREATE FUNCTION public.pg_wal_lsn_diff(a pg_catalog.pg_lsn,b pg_catalog.pg_lsn) "
                 "RETURNS integer LANGUAGE SQL AS $$ SELECT 321 $$", "CREATE FUNCTION")
    wire.query("SELECT pg_wal_lsn_diff('1/0','0/FFFFFFFF') AS v",
               rows=[("321",)], fields=[("v", 23)])
    wire.query("SELECT pg_catalog.pg_wal_lsn_diff('1/0','0/FFFFFFFF') AS v",
               rows=[("1",)], fields=[("v", NUMERIC)])
    wire.query("SELECT pg_typeof(pg_catalog.pg_current_wal_lsn())::oid AS v",
               rows=[("3220",)], fields=[("v", 26)])

    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("DROP FUNCTION public.echo_lsn(pg_catalog.pg_lsn)", "DROP FUNCTION", b"T")
    wire.query("SELECT public.echo_lsn('custom'::pg_lsn) AS v", rows=[("custom",)],
               fields=[("v", 25)], ready=b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    wire.query(positive, rows=[("1/0",)], fields=[("v", PG_LSN)])
    wire.command("RESET search_path", "RESET")


def create_sort_table(wire):
    wire.command("CREATE TABLE wal_sort(id int PRIMARY KEY, p pg_catalog.pg_lsn, q pg_catalog.pg_lsn)",
                 "CREATE TABLE")
    wire.command("INSERT INTO wal_sort VALUES "
                 "(1,'FFFFFFFF/FFFFFFFF','1/0'), (2,'0/10','0/F'), (3,'0/f','0/10'), "
                 "(4,'10/0','F/0'), (5,'F/0','10/0'), (6,'00000000/0000000F','0/F'), "
                 "(7,NULL,'0/0'), (8,'80000000/0','FFFFFFFF/FFFFFFFF'), "
                 "(9,'7FFFFFFF/FFFFFFFF','0/0'), (10,'1/0',NULL)",
                 "INSERT 0 10")


def ordered_positions(wire):
    ascending = (3, 6, 2, 10, 5, 4, 9, 8, 1, 7)
    for order, expected in (
        ("p, id", ascending),
        ("p DESC, id", (7, 1, 8, 9, 4, 5, 10, 2, 3, 6)),
        ("p DESC NULLS LAST, id LIMIT 4", (1, 8, 9, 4)),
        ("p ASC NULLS FIRST, q DESC, id OFFSET 2 LIMIT 6", (6, 2, 10, 5, 4, 9)),
        ("COALESCE(p,'0/0'), id", (7, *ascending[:-1])),
        ("p DESC NULLS LAST LIMIT 3", (1, 8, 9)),
    ):
        wire.query(f"SELECT id FROM wal_sort ORDER BY {order}",
                   rows=[(str(i),) for i in expected], tag=f"SELECT {len(expected)}",
                   fields=[("id", 23)])
    sql = "SELECT id FROM wal_sort ORDER BY p FETCH FIRST 1 ROW WITH TIES"
    messages = wire.send_statements(sql)
    assert sorted(wire.client.data_row_values(messages)) == [[b"3"], [b"6"]], messages
    assert messages[-2:] == [(b"C", b"SELECT 2\0"), (b"Z", b"I")]
    assert wire.client.row_description_fields(messages)[0][3:] == (23, 4, -1, 0)
    wire.query("SELECT id, row_number() OVER (ORDER BY p,id) AS rn FROM wal_sort ORDER BY id",
               rows=[(str(i), str(ascending.index(i) + 1)) for i in range(1, 11)],
               tag="SELECT 10", fields=[("id", 23), ("rn", 20)])
    wire.query("SELECT '10/0'::pg_catalog.pg_lsn AS p "
               "UNION ALL SELECT 'F/0'::pg_catalog.pg_lsn ORDER BY 1",
               rows=[("F/0",), ("10/0",)], tag="SELECT 2", fields=[("p", PG_LSN)])

    for order in ("position, id", "1, id"):
        sql = f"SELECT p AS position FROM wal_sort ORDER BY {order}"
        messages = wire.exchange(wire.parse(sql) + wire.bind(result_format=1) +
                                 wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        assert [kind for kind, _ in messages] == [b"1", b"2", b"T"] + [b"D"] * 10 + [b"C", b"Z"]
        assert [(field[0], *field[3:]) for field in wire.client.row_description_fields(messages)] == [
            (b"position", PG_LSN, 8, -1, 1)]
        expected = (15, 15, 16, 1 << 32, 15 << 32, 16 << 32,
                    (1 << 63) - 1, 1 << 63, MAX_LSN, None)
        assert wire.client.data_row_values(messages) == [
            [None if value is None else struct.pack("!Q", value)] for value in expected]
        assert messages[-2:] == [(b"C", b"SELECT 10\0"), (b"Z", b"I")]


def filtered_positions(wire):
    for predicate, ids in (
        ("p = '0/F'", (3, 6)),
        ("p <> '0/000F'", (1, 2, 4, 5, 8, 9, 10)),
        ("p < '0/10'", (3, 6)),
        ("p <= '0/F'", (3, 6)),
        ("p > '7FFFFFFF/FFFFFFFF'", (1, 8)),
        ("p >= '80000000/0'", (1, 8)),
        ("'0/F' = p", (3, 6)),
        (r"p = E'0/\x46'", (3, 6)),
        ("p = $$0/F$$", (3, 6)),
        ("p IN ('0/F','0/10')", (2, 3, 6)),
        ("p NOT IN ('0/F','0/10',NULL)", ()),
        ("p BETWEEN '0/F' AND '0/10'", (2, 3, 6)),
        ("p = NULL", ()),
        ("p IS NULL", (7,)),
        ("p = '0/F' OR id = 2", (2, 3, 6)),
        ("p = '0/F' AND id >= 3", (3, 6)),
        ("w.p < '0/10'", (3, 6)),
    ):
        source = "wal_sort w" if predicate.startswith("w.") else "wal_sort"
        wire.query(f"SELECT id FROM {source} WHERE {predicate} ORDER BY id",
                   rows=[(str(i),) for i in ids], tag=f"SELECT {len(ids)}", fields=[("id", 23)])

    sql = "SELECT id FROM wal_sort WHERE p = $1 ORDER BY id"
    value = struct.pack("!Q", 15)
    messages = bind_positions(wire, sql, (value,))
    assert [kind for kind, _ in messages] == [b"1", b"2", b"T", b"D", b"D", b"C", b"Z"]
    assert [field[3:] for field in wire.client.row_description_fields(messages)] == [(23, 4, -1, 1)]
    assert wire.client.data_row_values(messages) == [[struct.pack("!i", i)] for i in (3, 6)]
    assert messages[-2:] == [(b"C", b"SELECT 2\0"), (b"Z", b"I")]


def filter_input_errors(wire):
    wire.command("CREATE TABLE empty_wal_filter(p pg_catalog.pg_lsn)", "CREATE TABLE")
    for predicate, state in (("p='bad'", "22P02"), ("p=''", "22P02"),
                             ("p=1", "42883"), ("p='0/F'::text", "42883"),
                             ("p IN ('0/F','bad')", "22P02")):
        wire.query(f"SELECT p FROM empty_wal_filter WHERE {predicate}",
                   tag=None, state=state)


def explain_position_filter(wire):
    sql = "EXPLAIN (ANALYZE, FORMAT JSON) SELECT id FROM wal_sort WHERE p='0/F' ORDER BY id"
    frames = wire.send_statements(sql)
    rows = wire.client.data_row_values(frames)
    assert len(rows) == 1 and len(rows[0]) == 1, frames
    plan = json.loads(rows[0][0])
    assert plan["actualRows"] == 2, plan
    nodes = [plan["plan"]]
    while nodes:
        node = nodes.pop()
        assert node["nodeType"] != "IndexScan", plan
        nodes.extend(node["children"])
    assert frames[-2:] == [(b"C", b"EXPLAIN\0"), (b"Z", b"I")]


def distinct_positions(wire):
    positions = ("0/F", "0/10", "1/0", "F/0", "10/0",
                 "7FFFFFFF/FFFFFFFF", "80000000/0", "FFFFFFFF/FFFFFFFF", None)
    wire.query("SELECT DISTINCT p FROM wal_sort ORDER BY p",
               rows=[(p,) for p in positions], tag="SELECT 9", fields=[("p", PG_LSN)])
    wire.query("SELECT DISTINCT p FROM wal_sort WHERE p IS NOT NULL ORDER BY 1",
               rows=[(p,) for p in positions[:-1]], tag="SELECT 8", fields=[("p", PG_LSN)])
    for direction, expected in (
        ("p,id DESC", (6, 2, 10, 5, 4, 9, 8, 1, 7)),
        ("p DESC,id", (7, 1, 8, 9, 4, 5, 10, 2, 3)),
    ):
        wire.query(f"SELECT DISTINCT ON(p) id FROM wal_sort ORDER BY {direction}",
                   rows=[(str(i),) for i in expected], tag="SELECT 9", fields=[("id", 23)])
    wire.query("SELECT p,count(*) AS n FROM wal_sort GROUP BY p ORDER BY p",
               rows=[(p, "2" if p == "0/F" else "1") for p in positions],
               tag="SELECT 9", fields=[("p", PG_LSN), ("n", 20)])
    wire.query("SELECT p,count(*) AS n FROM wal_sort GROUP BY p HAVING count(*)>1 ORDER BY p",
               rows=[("0/F", "2")], fields=[("p", PG_LSN), ("n", 20)])
    wire.query("SELECT p FROM wal_sort WHERE id IN (3,6) ORDER BY id",
               rows=[("0/F",), ("0/F",)], tag="SELECT 2", fields=[("p", PG_LSN)])
    wire.query("SELECT p::text AS position FROM wal_sort WHERE id IN (3,6,7) ORDER BY id",
               rows=[("0/F",), ("0/F",), (None,)], tag="SELECT 3", fields=[("position", 25)])
    text_rows = wire.send_statements("SELECT '0/F'::text AS p UNION SELECT '0/f'::text")
    assert sorted(wire.client.data_row_values(text_rows)) == [[b"0/F"], [b"0/f"]]
    assert wire.client.row_description_fields(text_rows)[0][3:] == (25, -1, -1, 0)
    assert text_rows[-2:] == [(b"C", b"SELECT 2\0"), (b"Z", b"I")]

    left = "SELECT p FROM wal_sort WHERE id IN (3,6,7)"
    right = "SELECT q FROM wal_sort WHERE id IN (2,6,10)"
    for sql, expected in (
        (f"{left} UNION {right} ORDER BY 1", ("0/F", None)),
        (f"{left} UNION ALL {right} ORDER BY 1", ("0/F",) * 4 + (None, None)),
        (f"{left} INTERSECT {right} ORDER BY 1", ("0/F", None)),
        (f"{left} INTERSECT ALL {right} ORDER BY 1", ("0/F", "0/F", None)),
        (f"{left} EXCEPT {right} ORDER BY 1", ()),
        (f"{left} EXCEPT ALL SELECT q FROM wal_sort WHERE id IN (2,10) ORDER BY 1", ("0/F",)),
        ("SELECT p FROM wal_sort WHERE id IN (3,4,5,6,7) "
         "UNION SELECT q FROM wal_sort WHERE id IN (4,5,10) ORDER BY 1", ("0/F", "F/0", "10/0", None)),
    ):
        wire.query(sql, rows=[(p,) for p in expected], tag=f"SELECT {len(expected)}",
                   fields=[("p", PG_LSN)])

    sql = f"{left} INTERSECT ALL {right} ORDER BY 1"
    frames = wire.exchange(wire.parse(sql) + wire.bind(result_format=1) +
                           wire.describe_portal() + wire.execute() + wire.packet(b"S"))
    assert [kind for kind, _ in frames] == [b"1", b"2", b"T", b"D", b"D", b"D", b"C", b"Z"]
    assert [field[3:] for field in wire.client.row_description_fields(frames)] == [(PG_LSN, 8, -1, 1)]
    assert wire.client.data_row_values(frames) == [[struct.pack("!Q", 15)], [struct.pack("!Q", 15)], [None]]
    assert frames[-2:] == [(b"C", b"SELECT 3\0"), (b"Z", b"I")]


def write_positions(wire):
    wire.command("CREATE TABLE wal_write(id int PRIMARY KEY, p pg_catalog.pg_lsn DEFAULT '0000/f')",
                 "CREATE TABLE")
    wire.query("INSERT INTO wal_write VALUES (1,DEFAULT),(2,NULL) RETURNING id,p",
               rows=[("1", "0/F"), ("2", None)], tag="INSERT 0 2", fields=[("id", 23), ("p", PG_LSN)])

    for value, state in (
        ("'bad'", "22P02"), ("''", "22P02"), ("'0/100000000'", "22P02"),
        ("'0/F '", "22P02"), ("'NULL'", "22P02"), ("1", "42804"),
        ("'0/F'::text", "42804"), ("'0/F'::varchar", "42804"),
    ):
        wire.query(f"INSERT INTO wal_write VALUES (3,{value})", tag=None, state=state)
        wire.query(f"UPDATE wal_write SET p={value} WHERE false", tag=None, state=state)

    wire.query("INSERT INTO wal_write VALUES (3,'0/10'),(4,'bad')", tag=None, state="22P02")
    wire.query("INSERT INTO wal_write SELECT 3,'0/10'::text", tag=None, state="42804")
    wire.query("INSERT INTO wal_write VALUES (1,'0/10') ON CONFLICT (id) DO UPDATE SET p='bad'",
               tag=None, state="22P02")
    wire.query("INSERT INTO wal_write VALUES (1,'0/10') ON CONFLICT (id) DO UPDATE SET p='0/F'::text",
               tag=None, state="42804")
    wire.query("CREATE TABLE wal_bad_default(p pg_catalog.pg_lsn DEFAULT 'bad')",
               tag=None, state="22P02")
    wire.query("SELECT p FROM wal_bad_default", tag=None, state="42P01")
    wire.query("ALTER TABLE wal_write ALTER COLUMN p SET DEFAULT ''", tag=None, state="22P02")

    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("SAVEPOINT before_write", "SAVEPOINT", b"T")
    wire.query("UPDATE wal_write SET p = (CASE id WHEN 1 THEN '0/E' ELSE 'bad' END)::pg_catalog.pg_lsn",
               tag=None, state="22P02", ready=b"E")
    wire.command("ROLLBACK TO SAVEPOINT before_write", "ROLLBACK", b"T")
    wire.query("SELECT id,p FROM wal_write ORDER BY id", rows=[("1", "0/F"), ("2", None)],
               tag="SELECT 2", fields=[("id", 23), ("p", PG_LSN)], ready=b"T")
    wire.command("INSERT INTO wal_write(id) VALUES (3)", "INSERT 0 1", b"T")
    wire.command("COMMIT", "COMMIT")

    wire.query(r"UPDATE wal_write SET p=E'0/\x31' WHERE id=2 RETURNING p",
               rows=[("0/1",)], tag="UPDATE 1", fields=[("p", PG_LSN)])
    wire.query("INSERT INTO wal_write VALUES (1,$$0/10$$) ON CONFLICT (id) DO UPDATE SET p=excluded.p RETURNING p",
               rows=[("0/10",)], tag="INSERT 0 1", fields=[("p", PG_LSN)])
    sql = "INSERT INTO wal_write SELECT 4,$1 RETURNING p"
    value = struct.pack("!Q", MAX_LSN)
    frames = bind_positions(wire, sql, (value,))
    assert [kind for kind, _ in frames] == [b"1", b"2", b"T", b"D", b"C", b"Z"], frames
    assert wire.client.row_description_fields(frames)[0][3:] == (PG_LSN, 8, -1, 1), frames
    assert wire.client.data_row_values(frames) == [[value]], frames
    assert frames[-2:] == [(b"C", b"INSERT 0 1\0"), (b"Z", b"I")], frames
    wire.query("SELECT id,p FROM wal_write ORDER BY id",
               rows=[("1", "0/10"), ("2", "0/1"), ("3", "0/F"), ("4", "FFFFFFFF/FFFFFFFF")],
               tag="SELECT 4", fields=[("id", 23), ("p", PG_LSN)])
    wire.query("ALTER TABLE wal_write ADD COLUMN extra pg_catalog.pg_lsn DEFAULT 'bad'",
               tag=None, state="22P02")
    wire.command("ALTER TABLE wal_write ADD COLUMN extra pg_catalog.pg_lsn DEFAULT '0/0'", "ALTER TABLE")
    wire.query("SELECT extra FROM wal_write WHERE id=1", rows=[("0/0",)], fields=[("extra", PG_LSN)])

    wire.command("CREATE DOMAIN stored_position AS pg_catalog.pg_lsn", "CREATE DOMAIN")
    wire.query("INSERT INTO wal_write(id,p) VALUES (5,'0/2'::stored_position) RETURNING p",
               rows=[("0/2",)], tag="INSERT 0 1", fields=[("p", PG_LSN)])
    wire.query("UPDATE wal_write SET p='0/3'::stored_position WHERE id=5 RETURNING p",
               rows=[("0/3",)], tag="UPDATE 1", fields=[("p", PG_LSN)])
    wire.command("CREATE SCHEMA wal_shadow", "CREATE SCHEMA")
    wire.command("CREATE DOMAIN wal_shadow.pg_lsn AS text CHECK (VALUE = 'custom' OR VALUE = '0/F')",
                 "CREATE DOMAIN")
    wire.command("SET search_path TO wal_shadow, public, pg_catalog", "SET")
    wire.command("CREATE TABLE wal_text_domain(p pg_lsn)", "CREATE TABLE")
    wire.command("INSERT INTO wal_text_domain VALUES ('custom')", "INSERT 0 1")
    wire.query("INSERT INTO wal_write(id,p) VALUES (6,'0/F'::pg_lsn)", tag=None, state="42804")
    wire.query("SELECT p::text AS p FROM wal_text_domain", rows=[("custom",)], fields=[("p", 25)])
    wire.command("RESET search_path", "RESET")


def copy_positions(wire):
    wire.command("CREATE TABLE wal_copy(id int PRIMARY KEY, p pg_catalog.pg_lsn)", "CREATE TABLE")
    copy = "COPY wal_copy (id,p) FROM STDIN"
    for suffix, data, tag, state in (
        ("", b"10\t0000/f\n11\t\\N\n", "COPY 2", None),
        ("", b"20\t0/10\n21\tBAD\n", None, "22P02"),
        (" WITH (ON_ERROR ignore, LOG_VERBOSITY silent)", b"30\t0/10\n31\tBAD\n32\t80000000/0\n", "COPY 2", None),
    ):
        sql = copy + suffix
        begin_copy(wire.client, wire.sock, sql, columns=2)
        frames = wire.exchange(wire.packet(b"d", data) + wire.packet(b"c"))
        assert [kind for kind, _ in frames] == [b"E" if state else b"C", b"Z"], frames
        wire.check(sql, frames, tag=tag, state=state)
    wire.query("SELECT id,p FROM wal_copy ORDER BY id",
               rows=[("10", "0/F"), ("11", None), ("30", "0/10"), ("32", "80000000/0")],
               tag="SELECT 4", fields=[("id", 23), ("p", PG_LSN)])


def positions_at_low_work_mem(wire):
    wire.command("CREATE TABLE wal_sort_many(id int, p pg_catalog.pg_lsn)", "CREATE TABLE")
    positions = [(i, ((i * 2654435761) << (0 if i % 2 else 32)) & MAX_LSN)
                 for i in range(1, 513)]
    for start in range(0, len(positions), 64):
        rows = ",".join(f"({i},'{p >> 32:X}/{p & 0xffffffff:X}')" for i, p in positions[start:start + 64])
        wire.command("INSERT INTO wal_sort_many VALUES " + rows, "INSERT 0 64")
    ids = [(str(i),) for i, _ in sorted(positions, key=lambda row: (row[1], row[0]))]
    wire.command("SET work_mem='64kB'", "SET")
    wire.query("SELECT id FROM wal_sort_many ORDER BY p,id",
               rows=ids, fields=[("id", 23)], tag="SELECT 512")
    wire.query("SELECT id FROM wal_sort_many ORDER BY p DESC LIMIT 50",
               rows=ids[-50:][::-1], fields=[("id", 23)], tag="SELECT 50")
    wire.command("RESET work_mem", "RESET")


def main():
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    try:
        wire = Wire(client, server["sock"])
        sql_values(wire)
        position_casts(wire)
        binary_values(wire)
        resolved_input_type(wire)
        endpoint = ("127.0.0.1", server["port"])
        with closing(socket.create_connection(endpoint, runner.wire_timeout())) as peer:
            client.startup(peer, "alice", "info")
            live_positions(wire, Wire(client, peer), server["dir"])
        runner.reconnect_ours(server, client)
        reconnected = Wire(client, server["sock"])
        assert read_position(reconnected) == active_wal_end(server["dir"])
        flush_under_user_role(reconnected)
        wal_position_arithmetic(reconnected)
        typed_routines(reconnected)
        create_sort_table(reconnected)
        ordered_positions(reconnected)
        filtered_positions(reconnected)
        reconnected.command("CREATE INDEX wal_sort_pos ON wal_sort(p)", "CREATE INDEX")
        ordered_positions(reconnected)
        filtered_positions(reconnected)
        explain_position_filter(reconnected)
        filter_input_errors(reconnected)
        distinct_positions(reconnected)
        positions_at_low_work_mem(reconnected)
        write_positions(reconnected)
        copy_positions(reconnected)
    finally:
        runner.stop_ours(server)
    print("[WAL POSITION PROTOCOL E2E] values, sorting, filters, grouping, writes and live WAL boundaries passed")


if __name__ == "__main__":
    main()
