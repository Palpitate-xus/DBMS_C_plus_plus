#!/usr/bin/env python3
"""Check SQL log positions against the active WAL files and wire types."""

from contextlib import closing
from pathlib import Path
import socket
import struct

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


def active_wal_end(data_dir):
    segments = (Path(data_dir) / "info" / "pg_wal").glob("[0-9A-F]" * 24)
    return max((int(path.name[8:], 16) * SEGMENT_SIZE + path.stat().st_size
                for path in segments), default=0)


def live_positions(wire, peer, data_dir):
    empty = read_position(wire)
    assert empty == active_wal_end(data_dir)
    wire.command("CREATE TABLE wal_probe(id int PRIMARY KEY, note text)", "CREATE TABLE")
    before = read_position(wire)
    assert before >= empty and before == active_wal_end(data_dir)
    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("INSERT INTO wal_probe VALUES (1, 'kept'), (2, 'also kept')",
                 "INSERT 0 2", b"T")
    inserted = read_position(wire, b"T")
    assert inserted > before and inserted == active_wal_end(data_dir)
    assert read_position(peer) == inserted
    wire.command("COMMIT", "COMMIT")
    committed = read_position(wire)
    assert committed > inserted and committed == active_wal_end(data_dir)
    assert read_position(wire) == committed
    assert read_position(peer) == committed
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


def sql_values(wire):
    for expression, result, oid in (
        ("pg_typeof(pg_catalog.pg_current_wal_insert_lsn())::text", "pg_lsn", 25),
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
        ("pg_wal_lsn_diff('0/0', '0/0') OVER ()", "42809"),
    ):
        wire.query(f"SELECT {expression} AS v", tag=None, state=state)
    wire.query("SELECT oid,typlen,typbyval,typalign,typstorage FROM pg_catalog.pg_type WHERE typname='pg_lsn'",
               rows=[("3220", "8", "t", "d", "p")],
               fields=[("oid", 26), ("typlen", 21), ("typbyval", 16),
                       ("typalign", 18), ("typstorage", 18)])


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
        body = b"\0\0" + struct.pack("!HHH", 1, 1, 1)
        body += struct.pack("!i", -1 if value is None else len(value))
        if value is not None:
            body += value
        body += struct.pack("!HH", 1, 1)
        messages = wire.exchange(wire.parse(sql, oids=(PG_LSN,)) + wire.packet(b"B", body) +
                                 wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        if error:
            assert [kind for kind, _ in messages] == [b"1", b"E", b"Z"], messages
            wire.check(sql, messages, tag=None, state=error)
            continue
        assert [kind for kind, _ in messages] == [b"1", b"2", b"T", b"D", b"C", b"Z"], messages
        assert wire.client.row_description_fields(messages) == [(b"v", 0, 0, PG_LSN, 8, -1, 1)]
        assert wire.client.data_row_values(messages) == [[value]]
        assert messages[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")]


def resolved_input_type(wire):
    wire.command("CREATE DOMAIN public.pg_lsn AS text CHECK (VALUE = 'custom')",
                 "CREATE DOMAIN")
    wire.command("SET search_path TO public, pg_catalog", "SET")
    wire.query("SELECT 'custom'::pg_lsn::text AS v", rows=[("custom",)], fields=[("v", 25)])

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


def main():
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    try:
        wire = Wire(client, server["sock"])
        sql_values(wire)
        binary_values(wire)
        resolved_input_type(wire)
        endpoint = ("127.0.0.1", server["port"])
        with closing(socket.create_connection(endpoint, runner.wire_timeout())) as peer:
            client.startup(peer, "alice", "info")
            live_positions(wire, Wire(client, peer), server["dir"])
        runner.reconnect_ours(server, client)
        reconnected = Wire(client, server["sock"])
        assert read_position(reconnected) == active_wal_end(server["dir"])
    finally:
        runner.stop_ours(server)
    print("[WAL POSITION PROTOCOL E2E] SQL values, binary values and live WAL boundaries passed")


if __name__ == "__main__":
    main()
