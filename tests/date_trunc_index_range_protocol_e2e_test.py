#!/usr/bin/env python3
"""Use a timestamp index to read calendar buckets without skipping visible rows."""

from datetime import datetime, timedelta
import json
import socket
import struct
import sys
import uuid

from compat import pg_diff_runner as runner
from copy_protocol_e2e_test import begin_copy, finish_simple_copy
from date_bin_protocol_e2e_test import binary_time
from session_setting_functions_protocol_e2e_test import Wire


def main():
    reference = sys.argv[1:] == ["--reference18"]
    assert reference or not sys.argv[1:]
    client = runner.load_protocol_client()
    server = None
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server["sock"]
    wire = Wire(client, sock)
    table = "calendar_range_" + uuid.uuid4().hex[:10]
    checks = 0

    def query(sql, rows=(), fields=None, *, tag=None, state=None, ready=b"I"):
        nonlocal checks
        frames = wire.send_statements(sql)
        wire.check(sql, frames, rows=rows, fields=fields, tag=tag or (None if state else f"SELECT {len(rows)}"),
                   state=state, ready=ready)
        checks += 1

    def statement(condition, suffix=" ORDER BY id"):
        return f"SELECT id FROM {table} WHERE {condition}{suffix}"

    def ids(condition, expected, *, suffix=" ORDER BY id", ready=b"I"):
        query(statement(condition, suffix), [(str(i),) for i in expected], [("id", 23)], ready=ready)

    def plan(condition, scan=None, count=None, *, suffix=" ORDER BY id", ready=b"I"):
        nonlocal checks
        if not server:
            return
        sql = "EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) " + statement(condition, suffix)
        frames = wire.send_statements(sql)
        rows, state, message, *_ = runner.decode_wire_result(frames)
        assert state is None and len(rows) == 1 and frames[-1] == (b"Z", ready), (sql, state, message)

        def nodes(node):
            yield node
            for child in node.get("children", []):
                yield from nodes(child)

        tree = list(nodes(json.loads(rows[0][0])["plan"]))
        used = [node for node in tree if node.get("usedIndex") == "true"]
        if scan:
            assert len(used) == 1 and used[0]["nodeType"] == scan and used[0]["actualRows"] == count, (sql, tree)
        else:
            assert not used and any(node["nodeType"] == "TableScan" for node in tree), (sql, tree)
        checks += 1

    try:
        query("SET TIME ZONE 'UTC'", tag="SET")
        # Keep the ordinary heap large enough that its cost model favors
        # the index for a few candidates. The query never selects the pad.
        query(f"CREATE TABLE {table} (id int, ts timestamp(6), instant timestamptz, "
              "pad char(900) NOT NULL DEFAULT 'p')", tag="CREATE TABLE")
        fixed = [
            (1, "1999-12-31 23:58:59.999999"), (2, "1999-12-31 23:59:00"),
            (3, "1999-12-31 23:59:59.999999"), (4, "2000-01-01 00:00:00"),
            (5, "2000-01-01 00:00:59.999999"), (6, "2000-01-01 00:01:00"),
            (7, "2000-01-02 23:59:59.999999"), (8, "2000-01-03 00:00:00"),
            (9, "2024-03-31 23:59:59.999999"), (10, "2024-04-01 00:00:00"),
            (11, "2024-06-30 23:59:59.999999"), (12, "2024-07-01 00:00:00"),
            (13, "-infinity"), (14, "infinity"), (15, None),
            (16, "0001-01-01 01:20:30.000006"), (17, "9999-12-31 23:59:59.999999"),
        ]
        filler = [(100 + i, (datetime(2090, 1, 1) + timedelta(days=i)).isoformat(sep=" ")) for i in range(320)]
        data = fixed + filler
        null = r"\N"
        payload = "".join(f"{i}\t{text or null}\t{null if i == 16 else text or null}\n" for i, text in data)
        begin_copy(client, sock, f"COPY {table}(id,ts,instant) FROM STDIN", columns=3)
        sock.sendall(wire.packet(b"d", payload.encode()) + wire.packet(b"c"))
        wire.check("seed calendar rows", finish_simple_copy(client, sock), tag=f"COPY {len(data)}")
        checks += 1
        query(f"CREATE INDEX {table}_ts_idx ON {table}(ts)", tag="CREATE INDEX")
        query(f"CREATE INDEX {table}_instant_idx ON {table}(instant)", tag="CREATE INDEX")
        query(f"ANALYZE {table}", tag="ANALYZE")

        minute = "date_trunc('minute',ts)"
        equal = f"{minute} = timestamp '1999-12-31 23:59:00'"
        ids(equal, [2, 3])
        plan(equal, "TemporalRangeScan", 2)
        ids("timestamp '1999-12-31 23:59:00' = pg_catalog.date_trunc('MIN',ts)", [2, 3])
        plan("timestamp '1999-12-31 23:59:00' = pg_catalog.date_trunc('MIN',ts)", "TemporalRangeScan", 2)
        ids(f"{minute} = '1999-12-31 23:59:00.000001'", [])
        plan(f"{minute} = '1999-12-31 23:59:00.000001'", "TemporalRangeScan", 0)
        ids("date_trunc('milliseconds',ts) = timestamp '1999-12-31 23:59:59.999'", [3])
        ids("date_trunc('microseconds',ts) = timestamp '1999-12-31 23:59:59.999999'", [3])
        ids("date_trunc('week',ts) = timestamp '1999-12-27'", [1, 2, 3, 4, 5, 6, 7])
        ids("date_trunc('week',ts) = timestamp '0001-01-01'", [16])
        ids("date_trunc('quarter',ts) = timestamp '2024-04-01'", [10, 11])
        plan("date_trunc('quarter',ts) = timestamp '2024-04-01'", "TemporalRangeScan", 2)
        ids("date_trunc('century',ts) = timestamp '9901-01-01'", [17])
        ids("date_trunc('millennium',ts) = timestamp '9001-01-01'", [17])
        ids(f"{minute} = timestamp 'infinity'", [14])
        ids(f"{minute} = timestamp '-infinity'", [13])
        plan(f"{minute} = timestamp '-infinity'", "TemporalRangeScan", 1)
        ids(f"{minute} = NULL::timestamp", [])
        ids(f"{minute} >= '1999-12-31 23:58:01' AND {minute} <= '2000-01-01 00:00:10'", [2, 3, 4, 5])
        plan(f"{minute} >= '1999-12-31 23:58:01' AND {minute} <= '2000-01-01 00:00:10'", "TemporalRangeScan", 4)
        ids(f"'1999-12-31 23:58:00' < {minute} AND '2000-01-01 00:00:00' > {minute}", [2, 3])
        ids(f"{minute} >= '2000-01-01 00:00:00' AND {minute} < '2000-01-01 00:00:00'", [])
        ids(f"{minute} > timestamp 'infinity'", [])
        ids(f"{minute} < timestamp '-infinity'", [])
        ids(f"{minute} < '2000-01-01 00:00:01' AND ts >= '1999-12-31 23:59:59'", [3, 4, 5])
        query(statement("date_trunc('invalid unit',ts) = timestamp '1999-12-31 23:59:00'"), state="22023")
        ids(equal, [3], suffix=" ORDER BY ts DESC LIMIT 1")
        plan(equal, "TemporalIndexPage", 1, suffix=" ORDER BY ts DESC LIMIT 1")

        utc = "date_trunc('day',instant,'UTC') = timestamptz '2000-01-01 00:00:00+00'"
        ids(utc, [4, 5, 6])
        plan(utc, "TemporalRangeScan", 3)
        query("SET TIME ZONE 'America/New_York'", tag="SET")
        ids(utc, [4, 5, 6])
        plan(utc, "TemporalRangeScan", 3)
        local = "date_trunc('day',instant) = timestamptz '2000-01-02 00:00:00-05'"
        ids(local, [7, 8])
        plan(local)
        named = "date_trunc('day',instant,'America/New_York') = timestamptz '2000-01-02 00:00:00-05'"
        ids(named, [7, 8])
        plan(named)
        mixed = "date_trunc('day',instant,'UTC') = timestamp '2000-01-01 00:01:00'"
        ids(mixed, [])
        plan(mixed)
        query("SET TIME ZONE 'UTC'", tag="SET")

        prepared = statement("date_trunc($1,ts) = $2")
        name = b"minute_bucket"
        frames = wire.exchange(wire.parse(prepared, name, (25, 1114)) +
                               wire.packet(b"D", b"S" + name + b"\0") + wire.packet(b"S"))
        assert [body for kind, body in frames if kind == b"t"] == [struct.pack("!HII", 2, 25, 1114)], frames
        checks += 1
        for units, text, expected in (("minute", "1999-12-31 23:59:00", [2, 3]),
                                      ("seconds", "2000-01-01 00:00:00", [4]),
                                      ("minute", "2000-01-01 00:00:00.000001", [])):
            bind = wire.bind(name, (units.encode(), binary_time(text)), input_formats=(1,))
            frames = wire.exchange(bind + wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            wire.check(prepared, frames, rows=[(str(i),) for i in expected], fields=[("id", 23)],
                       tag=f"SELECT {len(expected)}")
            checks += 1

        # A new definition with the same spelling may select a stored routine.
        schema = table + "_fn"
        query(f"CREATE SCHEMA {schema}", tag="CREATE SCHEMA")
        query(f"CREATE FUNCTION {schema}.date_trunc(text,timestamp) RETURNS timestamp LANGUAGE SQL IMMUTABLE "
              "AS $$SELECT timestamp '2100-01-01'$$", tag="CREATE FUNCTION")
        query(f"SET search_path TO {schema},pg_catalog,public", tag="SET")
        ids(equal, [])
        plan(equal)
        ids("pg_catalog." + equal, [2, 3])
        plan("pg_catalog." + equal, "TemporalRangeScan", 2)
        query("SET search_path TO pg_catalog,public", tag="SET")

        query("BEGIN ISOLATION LEVEL REPEATABLE READ", tag="BEGIN", ready=b"T")
        ids(equal, [2, 3], ready=b"T")
        address = ("127.0.0.1", server["port"]) if server else (host, port)
        with socket.create_connection(address, timeout=runner.wire_timeout()) as writer:
            if server:
                client.startup(writer, "alice", "info")
            else:
                client.startup_reference(writer, user, database, password)
            Wire(client, writer).command(f"UPDATE {table} SET ts='2001-01-01' WHERE id=2", "UPDATE 1")
            checks += 1
        ids(equal, [2, 3], ready=b"T")
        plan(equal, ready=b"T")
        query("COMMIT", tag="COMMIT")
        ids(equal, [3])
        plan(equal, "TemporalRangeScan", 1)
        query(f"UPDATE {table} SET ts='1999-12-31 23:59:00' WHERE id=2", tag="UPDATE 1")
        query("BEGIN ISOLATION LEVEL SERIALIZABLE", tag="BEGIN", ready=b"T")
        ids(equal, [2, 3], ready=b"T")
        plan(equal, ready=b"T")
        query("ROLLBACK", tag="ROLLBACK")

        query("BEGIN", tag="BEGIN", ready=b"T")
        query("SAVEPOINT before_move", tag="SAVEPOINT", ready=b"T")
        query(f"UPDATE {table} SET ts='1999-12-31 23:59:10' WHERE id=1", tag="UPDATE 1", ready=b"T")
        query(f"DELETE FROM {table} WHERE id=2", tag="DELETE 1", ready=b"T")
        ids(equal, [1, 3], ready=b"T")
        plan(equal, ready=b"T")
        query("ROLLBACK TO before_move", tag="ROLLBACK", ready=b"T")
        ids(equal, [2, 3], ready=b"T")
        query("COMMIT", tag="COMMIT")
        query(f"INSERT INTO {table}(id,ts) VALUES (18,'1999-12-31 23:59:00')", tag="INSERT 0 1")
        ids(equal, [2, 3, 18])
        plan(equal, "TemporalRangeScan", 3)
        query(f"DELETE FROM {table} WHERE id=18", tag="DELETE 1")
        query(f"UPDATE {table} SET ts='1999-12-31 23:59:30' WHERE id=1", tag="UPDATE 1")
        query(f"REINDEX INDEX {table}_ts_idx", tag="REINDEX")
        ids(equal, [1, 2, 3])
        plan(equal, "TemporalRangeScan", 3)
        query("BEGIN", tag="BEGIN", ready=b"T")
        query(f"DELETE FROM {table} WHERE id=3", tag="DELETE 1", ready=b"T")
        ids(equal, [1, 2], ready=b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            query("ROLLBACK", tag="ROLLBACK")
        ids(equal, [1, 2, 3])
        plan(equal, "TemporalRangeScan", 3)
        query(f"DROP INDEX {table}_ts_idx", tag="DROP INDEX")
        ids(equal, [1, 2, 3])
        plan(equal)
        print(f"{checks} calendar range checks passed ({'PostgreSQL 18.6' if reference else 'local forced recovery'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
