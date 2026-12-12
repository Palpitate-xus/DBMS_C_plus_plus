#!/usr/bin/env python3
"""Verify stored counts and integer reductions through both query protocols."""

from contextlib import ExitStack
from decimal import Decimal
import socket
from struct import pack
import sys

from session_setting_functions_protocol_e2e_test import Wire, runner


def check_counts(wire, *, check_plan):
    client = wire.client
    wire.command("CREATE TABLE count_events(id integer PRIMARY KEY, addr inet, amount numeric, "
                 "active boolean, note text, tags integer[])", "CREATE TABLE")
    totals = ("SELECT count(*) AS rows, count(addr) AS addresses, count(amount) AS amounts, "
              "count(active) AS flags, count(note) AS notes, count(tags) AS arrays FROM count_events")

    def counts(sql, expected, ready=b"I"):
        for binary in (False, True):
            if binary:
                frames = wire.exchange(wire.parse(sql) + wire.bind(result_format=1) +
                                       wire.describe_portal() + wire.execute() + wire.packet(b"S"))
                values = [pack("!q", v) for v in expected]
            else:
                frames = wire.send_statements(sql)
                values = [str(v).encode() for v in expected]
            assert client.data_row_values(frames) == [values], (sql, frames)
            fields = client.row_description_fields(frames)
            assert [(f[3], f[4], f[6]) for f in fields] == [(20, 8, int(binary))] * len(values)
            assert frames[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", ready)]

    counts(totals, [0] * 6)
    wire.command("INSERT INTO count_events VALUES (1,'127.0.0.1',0,false,'','{}'),"
                 "(2,NULL,NULL,NULL,'NULL','{NULL}'),(3,'::1',2.5,true,NULL,NULL),"
                 "(4,NULL,NULL,false,NULL,NULL)", "INSERT 0 4")
    counts(totals, [4, 2, 2, 3, 2, 2])
    counts("SELECT count(addr) FILTER (WHERE id >= 2),count(note) FILTER (WHERE active IS NULL) "
           "FROM count_events", [1, 1])
    missing_addresses = "SELECT count(addr),count(*) FROM count_events WHERE addr IS NULL"
    counts(missing_addresses, [0, 2])
    counts("SELECT count(tags) FILTER (WHERE tags IS NOT NULL),count(*) FILTER (WHERE tags IS NULL) "
           "FROM count_events", [2, 2])
    counts("SELECT count(addr) FROM count_events WHERE id+1 >= 3", [1])
    if check_plan:
        for sql in (totals, missing_addresses, "SELECT count(*) FROM count_events"):
            frames = wire.send_statements("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + sql)
            plan = [r[0].decode() for r in client.data_row_values(frames)]
            assert any("StoredCount" in line for line in plan), plan
            assert all("retainedInputRows" not in line for line in plan), plan

    wire.command("BEGIN", "BEGIN", b"T")
    wire.command("UPDATE count_events SET addr='::1' WHERE id=2", "UPDATE 1", b"T")
    wire.command("DELETE FROM count_events WHERE id=1", "DELETE 1", b"T")
    counts(totals, [3, 2, 1, 2, 1, 1], b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    counts(totals, [4, 2, 2, 3, 2, 2])
    wire.command("CREATE TABLE count_virtual(id integer, addr inet, "
                 "q integer GENERATED ALWAYS AS (10/id) VIRTUAL)", "CREATE TABLE")
    wire.command("INSERT INTO count_virtual(id,addr) VALUES (0,NULL),(2,'::1')", "INSERT 0 2")
    counts("SELECT count(*),count(addr) FROM count_virtual", [2, 1])
    wire.query("SELECT count(q) FROM count_virtual", state="22012", tag=None)


def check_integer_reductions(wire, peer, *, check_plan):
    table = "stored_integer_rows"
    totals = ("SELECT count(*) AS n,sum(i) AS total,min(s) AS low,max(i) AS high "
              f"FROM {table}")
    fields = [("n", 20), ("total", 20), ("low", 21), ("high", 23)]
    wire.command(f'CREATE TABLE {table}(id integer PRIMARY KEY,note text COLLATE "C",s smallint,i integer,b bigint)',
                 "CREATE TABLE")
    wire.query(totals, rows=[("0", None, None, None)], fields=fields)
    wire.command(f"""INSERT INTO {table} VALUES
        (1,repeat('stored text',2000),-32768,2147483647,'9223372036854775807'),
        (2,'tag',32767,2147483647,'9223372036854775807'),
        (3,'tag',4,-2,-2),(4,NULL,NULL,NULL,NULL),
        (5,'last',NULL,NULL,'-9223372036854775808')""", "INSERT 0 5")
    initial = ("5", "4294967292", "-32768", "2147483647")
    wire.query(totals, rows=[initial], fields=fields)
    wire.query(f"""SELECT sum(b) FILTER (WHERE b>0) AS wide,min(b) AS low,
        sum(i) FILTER (WHERE i IS NULL) AS missing FROM {table}""",
        rows=[("18446744073709551614", "-9223372036854775808", None)],
        fields=[("wide", 1700), ("low", 20), ("missing", 20)])
    wire.query(totals + " WHERE note='tag'", rows=[("2", "2147483645", "4", "2147483647")],
               fields=fields)
    wire.query(totals + " WHERE i IS NULL AND i>0", rows=[("0", None, None, None)], fields=fields)
    average = wire.send_statements(f"SELECT avg(s) AS mean FROM {table}")
    row = wire.client.data_row_values(average)
    assert len(row) == 1 and Decimal(row[0][0].decode()) == 1, average
    wire.check("integer mean", average, rows=[(row[0][0].decode(),)], fields=[("mean", 1700)])
    frames = wire.exchange(wire.parse(totals) + wire.bind(result_format=1) +
                           wire.describe_portal() + wire.execute() + wire.packet(b"S"))
    assert wire.client.data_row_values(frames) == [[pack(fmt, int(value))
        for fmt, value in zip(("!q", "!q", "!h", "!i"), initial)]], frames
    described = wire.client.row_description_fields(frames)
    assert [(f[0].decode(), f[3], f[6]) for f in described] == [(n, oid, 1) for n, oid in fields]
    assert frames[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")]

    if check_plan:
        for statement in (totals, totals + " WHERE i < 10", totals + " WHERE note='tag'"):
            frames = wire.send_statements("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + statement)
            plan = [r[0].decode() for r in wire.client.data_row_values(frames)]
            assert any("StoredIntegerAggregate" in line for line in plan), plan
            assert all("Materialize" not in line for line in plan), plan

    wire.command("BEGIN", "BEGIN", b"T")
    wire.command(f"UPDATE {table} SET i=-9 WHERE id=2", "UPDATE 1", b"T")
    wire.query(totals, rows=[("5", "2147483636", "-32768", "2147483647")], fields=fields, ready=b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    wire.query(totals, rows=[initial], fields=fields)

    wire.command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
    wire.query(totals, rows=[initial], fields=fields, ready=b"T")
    peer.command(f"UPDATE {table} SET i=-9 WHERE id=2", "UPDATE 1")
    wire.query(totals, rows=[initial], fields=fields, ready=b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    wire.query(totals, rows=[("5", "2147483636", "-32768", "2147483647")], fields=fields)

    wire.command("CREATE ROLE stored_aggregate_reader", "CREATE ROLE")
    wire.command(f"GRANT SELECT ON {table} TO stored_aggregate_reader", "GRANT")
    wire.command(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY", "ALTER TABLE")
    wire.command(f"CREATE POLICY aggregate_visibility ON {table} FOR SELECT USING (id=3)", "CREATE POLICY")
    wire.command("SET ROLE stored_aggregate_reader", "SET")
    wire.query(totals, rows=[("1", "-2", "4", "-2")], fields=fields)
    wire.command("RESET ROLE", "RESET")


def main():
    reference = "--reference18" in sys.argv
    client = runner.load_protocol_client()
    with ExitStack() as stack:
        if reference:
            host, port, user, database, password = runner._reference_connection_settings()
            sock = stack.enter_context(socket.create_connection((host, port), timeout=runner.wire_timeout()))
            peer_sock = stack.enter_context(socket.create_connection((host, port), timeout=runner.wire_timeout()))
            client.startup_reference(sock, user, database, password=password)
            client.startup_reference(peer_sock, user, database, password=password)
            runner.verify_reference_version(client, sock)
        else:
            server = runner.start_ours(client)
            stack.callback(runner.stop_ours, server)
            sock = server["sock"]
            peer_sock = stack.enter_context(socket.create_connection(
                ("127.0.0.1", server["port"]), timeout=runner.wire_timeout()))
            client.startup(peer_sock, "alice", "info")
        wire = Wire(client, sock, "--extended" in sys.argv)
        check_counts(wire, check_plan=not reference)
        check_integer_reductions(wire, Wire(client, peer_sock, wire.extended), check_plan=not reference)
        print("Stored counts and integer reductions passed")


if __name__ == "__main__":
    main()
