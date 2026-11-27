#!/usr/bin/env python3
"""Check PostgreSQL pg_lsn[] values, stored rows, and binary parameters."""

import struct

from array_binary_result_protocol_e2e_test import binary_array
from copy_protocol_e2e_test import begin_copy
from session_setting_functions_protocol_e2e_test import Wire, runner


PG_LSN = 3220
PG_LSN_ARRAY = 3221


def bind_array(wire, sql, value, binary_input=True, binary_result=True):
    body = b"\0\0" + struct.pack("!HHHi", 1, int(binary_input), 1, len(value)) + value
    body += struct.pack("!HH", 1, int(binary_result))
    return wire.exchange(wire.parse(sql, oids=(PG_LSN_ARRAY,)) + wire.packet(b"B", body) +
                         wire.describe_portal() + wire.execute() + wire.packet(b"S"))


def wal_array_controls(wire):
    wire.query("SELECT oid,typname,typlen,typbyval,typalign,typstorage,typarray,typelem "
               "FROM pg_type WHERE oid IN (3220,3221) ORDER BY oid",
               rows=[("3220", "pg_lsn", "8", "t", "d", "p", "3221", "0"),
                     ("3221", "_pg_lsn", "-1", "f", "d", "x", "0", "3220")],
               tag="SELECT 2")
    for expr, expected, oid in (
        ("ARRAY['0/f'::pg_lsn,NULL,'10/0'::pg_lsn]", "{0/F,NULL,10/0}", PG_LSN_ARRAY),
        ("'[-3:-2]={00000000/f,NULL}'::pg_catalog.pg_lsn[]", "[-3:-2]={0/F,NULL}", PG_LSN_ARRAY),
        ("'{{0/f,NULL},{1/0,FFFFFFFF/FFFFFFFF}}'::pg_lsn[]", "{{0/F,NULL},{1/0,FFFFFFFF/FFFFFFFF}}", PG_LSN_ARRAY),
        ("'{}'::pg_lsn[]", "{}", PG_LSN_ARRAY),
        ("NULL::pg_lsn[]", None, PG_LSN_ARRAY),
        ("('[-1:0]={0/f,1/0}'::pg_lsn[])[-1]", "0/F", PG_LSN),
        ("'{F/0}'::pg_lsn[] < '{10/0}'::pg_lsn[]", "t", 16),
        ("'{0/f,NULL}'::pg_lsn[] = '{0000/F,NULL}'::pg_lsn[]", "t", 16),
        ("'[-2:-1]={0/f,NULL}'::pg_lsn[] = '{0/F,NULL}'::pg_lsn[]", "f", 16),
        ("'{0/f,NULL}'::pg_lsn[] @> '{0000/F}'::pg_lsn[]", "t", 16),
        ("'{0/f}'::pg_lsn[] || '{10/0}'::pg_lsn[]", "{0/F,10/0}", PG_LSN_ARRAY),
        ("ARRAY['0/f'::text,NULL]::pg_lsn[]", "{0/F,NULL}", PG_LSN_ARRAY),
        ("CAST(ARRAY['0/f'::text] AS \"pg_catalog\".\"pg_lsn\"[])", "{0/F}", PG_LSN_ARRAY),
        ("ARRAY['0/f'::text]::\"pg_catalog\".\"pg_lsn\"[]", "{0/F}", PG_LSN_ARRAY),
        ("ARRAY['0/f'::pg_lsn]::text[]", "{0/F}", 1009),
    ):
        wire.query(f"SELECT {expr} AS v", rows=[(expected,)], fields=[("v", oid)])
    for expr, state in (
        ("'{bad}'::pg_lsn[]", "22P02"), ("'{{0/f},{0/f,1/0}}'::pg_lsn[]", "22P02"),
        ("'0/f'::pg_lsn::pg_lsn[]", "42846"), ("NULL::int[]::pg_lsn[]", "42846"),
        ("'{}'::int[]::pg_lsn[]", "42846"), ("NULL::pg_lsn[]::int[]", "42846"),
    ):
        wire.query(f"SELECT {expr} AS v", state=state, tag=None)

    sql = "SELECT $1 AS v"
    low = struct.pack("!Q", 15)
    high = struct.pack("!Q", (1 << 64) - 1)
    matrix = binary_array(PG_LSN, [low, None, high, low], [(2, -1), (2, 2)])
    for value, binary_input, binary_output in (
        (matrix, True, matrix),
        (b"[-1:0][2:3]={{0/f,NULL},{ffffffff/ffffffff,0/F}}", False, matrix),
        (binary_array(PG_LSN, []), True, binary_array(PG_LSN, [])),
        (binary_array(PG_LSN, [None]), True, binary_array(PG_LSN, [None])),
    ):
        messages = bind_array(wire, sql, value, binary_input)
        assert wire.client.data_row_values(messages) == [[binary_output]], messages
        assert wire.client.row_description_fields(messages)[0][3:] == (PG_LSN_ARRAY, -1, -1, 1)
        assert messages[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")]
    for payload, state in (
        (binary_array(PG_LSN, [low[:-1]]), "08P01"),
        (binary_array(PG_LSN, [low + b"\0"]), "22P03"),
        (binary_array(20, [low]), "42804"),
        (matrix[:-1], "22P03"),
    ):
        wire.check(sql, bind_array(wire, sql, payload), tag=None, state=state)

    wire.query("CREATE TEMP TABLE pg_lsn_bad_column(a pg_lsn(3)[])", tag=None, state="42601")
    wire.command("CREATE TEMP TABLE wal_array_column(id int PRIMARY KEY,a pg_catalog.pg_lsn[])",
                 "CREATE TABLE")
    wire.command("INSERT INTO wal_array_column VALUES (1,'{f/0}'),(2,'{10/0}'),"
                 "(3,'{0000000F/0}'),(4,NULL),(5,'{}'),(6,'[-2:-1]={0/f,NULL}')",
                 "INSERT 0 6")
    wire.query("SELECT id FROM wal_array_column WHERE a < '{10/0}' ORDER BY id",
               rows=[("1",), ("3",), ("5",), ("6",)], fields=[("id", 23)], tag="SELECT 4")
    wire.query("SELECT id FROM wal_array_column ORDER BY a,id",
               rows=[(str(i),) for i in (5, 6, 1, 3, 2, 4)], fields=[("id", 23)], tag="SELECT 6")
    wire.query("SELECT DISTINCT a AS v FROM wal_array_column ORDER BY v",
               rows=[(v,) for v in ("{}", "[-2:-1]={0/F,NULL}", "{F/0}", "{10/0}", None)],
               fields=[("v", PG_LSN_ARRAY)], tag="SELECT 5")
    wire.command("CREATE INDEX wal_array_column_a_idx ON wal_array_column(a)", "CREATE INDEX")
    wire.query("SELECT id FROM wal_array_column WHERE a = '{0000000f/0}' ORDER BY id",
               rows=[("1",), ("3",)], fields=[("id", 23)], tag="SELECT 2")
    wire.query("SELECT id FROM wal_array_column WHERE a < '{10/0}' ORDER BY id",
               rows=[("1",), ("3",), ("5",), ("6",)], fields=[("id", 23)], tag="SELECT 4")
    wire.command("DROP INDEX wal_array_column_a_idx", "DROP INDEX")
    wire.query("UPDATE wal_array_column SET a='{bad}' WHERE id=3", tag=None, state="22P02")
    wire.query("INSERT INTO wal_array_column VALUES (8,'{bad}')", tag=None, state="22P02")
    copy = "COPY wal_array_column FROM STDIN WITH (ON_ERROR ignore, LOG_VERBOSITY silent)"
    begin_copy(wire.client, wire.sock, copy, columns=2)
    messages = wire.exchange(wire.packet(b"d", b"7\t{0/f}\n8\t{bad}\n9\t[-1:-1]={1/0}\n") +
                             wire.packet(b"c"))
    wire.check(copy, messages, tag="COPY 2")
    sql = "UPDATE wal_array_column SET a=$1 WHERE id=2 RETURNING a AS v"
    messages = bind_array(wire, sql, matrix)
    assert wire.client.data_row_values(messages) == [[matrix]], messages
    assert messages[-2:] == [(b"C", b"UPDATE 1\0"), (b"Z", b"I")]
    sql = "UPDATE wal_array_column SET a=$1 WHERE id=7 RETURNING a AS v"
    large = binary_array(PG_LSN, [high] * 599 + [low])
    messages = bind_array(wire, sql, large)
    assert wire.client.data_row_values(messages) == [[large]], messages
    assert messages[-2:] == [(b"C", b"UPDATE 1\0"), (b"Z", b"I")]
    wire.query("SELECT cardinality(a) AS size FROM wal_array_column WHERE id=7",
               rows=[("600",)], fields=[("size", 23)])
    medium = "{" + ",".join(["FFFFFFFF/FFFFFFFF"] * 63 + ["0/F"]) + "}"
    wire.command(f"INSERT INTO wal_array_column VALUES (10,'{medium}')", "INSERT 0 1")
    wire.query("SELECT a FROM wal_array_column WHERE id=10",
               rows=[(medium,)], fields=[("a", PG_LSN_ARRAY)])
    sql = "SELECT a FROM wal_array_column WHERE id=10"
    messages = wire.exchange(wire.parse(sql) + wire.bind(result_format=1) +
                             wire.describe_portal() + wire.execute() + wire.packet(b"S"))
    assert wire.client.data_row_values(messages) == [[binary_array(PG_LSN, [high] * 63 + [low])]]
    assert messages[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")]


if __name__ == "__main__":
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    try:
        wal_array_controls(Wire(client, server["sock"]))
    finally:
        runner.stop_ours(server)
    print("[PG LSN ARRAY PROTOCOL E2E] passed")
