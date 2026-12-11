#!/usr/bin/env python3
"""Read date indexes by civil day, including comparisons to absolute instants."""

from datetime import date, timedelta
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
    table = "calendar_index_" + uuid.uuid4().hex[:10]
    checks = 0

    def query(sql, rows=(), fields=None, *, tag=None, ready=b"I", state=None):
        nonlocal checks
        frames = wire.send_statements(sql)
        wire.check(sql, frames, rows=rows, fields=fields, ready=ready, state=state,
                   tag=tag if tag or state else f"SELECT {len(rows)}")
        checks += 1

    def command(sql, tag, ready=b"I"):
        query(sql, tag=tag, ready=ready)

    def ids(condition, expected, *, relation=table, suffix=" ORDER BY id", ready=b"I"):
        sql = f"SELECT id FROM {relation} WHERE {condition}{suffix}"
        query(sql, [(str(i),) for i in expected], [("id", 23)], ready=ready)
        return sql

    def plan(sql, kind=None, rows=None, ready=b"I"):
        nonlocal checks
        if reference:
            return
        frames = wire.send_statements("EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) " + sql)
        result, state, message, *_ = runner.decode_wire_result(frames)
        assert state is None and len(result) == 1 and frames[-1] == (b"Z", ready), (sql, state, message)

        def flatten(node):
            yield node
            for child in node.get("children", []):
                yield from flatten(child)

        tree = list(flatten(json.loads(result[0][0])["plan"]))
        used = [(n["nodeType"], n["actualRows"]) for n in tree if n.get("usedIndex") == "true"]
        if kind:
            assert used == [(kind, rows)], (sql, tree)
        else:
            assert not used and any(n["nodeType"] == "TableScan" for n in tree), (sql, tree)
        checks += 1

    january_day = "date '2000-01-01'"
    january_clock = "timestamp '2000-01-01 00:00:00'"
    january_instant = "timestamptz '2000-01-01 05:00:00+00'"
    january = f"d = {january_instant}"

    try:
        command("SET TIME ZONE 'America/New_York'", "SET")
        command(f"CREATE TABLE {table}(id int, d date, pad char(900) NOT NULL DEFAULT 'x')", "CREATE TABLE")
        # Build the index first so unpadded COPY fields exercise index writes.
        command(f"CREATE INDEX {table}_d_idx ON {table}(d)", "CREATE INDEX")
        seed = [
            (1, "2000-1-1"), (2, "1999-12-31"), (3, "2000-1-2"), (4, "2000-01-01"),
            (5, "2000-01-10"), (6, None), (7, "0001-01-01"), (8, "9999-12-31"),
            (9, "1880-01-01"), (10, "2011-12-29"), (11, "2011-12-30"),
            (12, "2011-12-31"), (13, "2012-01-01"), (14, "2018-11-04"),
        ]
        seed.extend((100+i, str(date(2060, 1, 1) + timedelta(days=i))) for i in range(240))
        null = r"\N"
        payload = "".join(f"{i}\t{day or null}\n" for i, day in seed)
        begin_copy(client, sock, f"COPY {table}(id,d) FROM STDIN", columns=2)
        sock.sendall(wire.packet(b"d", payload.encode()) + wire.packet(b"c"))
        wire.check("copy dates", finish_simple_copy(client, sock), tag=f"COPY {len(seed)}")
        checks += 1
        command(f"ANALYZE {table}", "ANALYZE")
        if reference:
            # A skipped day can share its instant with a second date. The
            # heap scan gives an independent oracle for equality and order.
            for setting in ("enable_indexscan", "enable_indexonlyscan", "enable_bitmapscan"):
                command(f"SET {setting} = off", "SET")

        exact = (
            (f"d = {january_day}", [1, 4]),
            (f"d = {january_clock}", [1, 4]),
            (f"{january_clock} = d", [1, 4]),
            (january, [1, 4]),
            (f"{january_instant} = d", [1, 4]),
            ("d = timestamp '1999-12-31 23:59:59.999999'", []),
            ("d = timestamptz '2000-01-01 05:00:00.000001+00'", []),
            ("d = timestamp '0001-01-01 00:00:00'", [7]),
            ("d = timestamp '9999-12-31 00:00:00'", [8]),
            ("d = timestamptz '1880-01-01 04:56:02+00'", [9]),
            ("d > timestamptz 'infinity'", []),
            ("d <= timestamp '-infinity'", []),
            (f"d >= {january_day} AND d <= timestamp '2000-01-01 23:59:59.999999'", [1, 4]),
            (f"{january_instant} < d AND d < timestamp '2000-01-10 00:00:00'", [3]),
            (f"d >= {january_clock} AND d < timestamp '2000-01-02 00:00:00'", [1, 4]),
            (f"d > timestamp '1999-12-31 23:59:59.999999' AND d <= {january_clock}", [1, 4]),
            (f"d > timestamp '1999-12-30 23:59:59.999999' AND d < {january_clock}", [2]),
            ("d >= timestamp '2000-01-01 00:00:00.000001' AND "
             "d <= timestamp '2000-01-01 23:59:59.999999'", []),
        )
        for condition, expected in exact:
            plan(ids(condition, expected), "TemporalRangeScan", len(expected))

        query(f"SELECT d FROM {table} WHERE {january} ORDER BY id",
              [("2000-01-01",), ("2000-01-01",)], [("d", 1082)])
        plan(ids(f"d >= {january_clock}", [1, 4], suffix=" ORDER BY d,id LIMIT 2"), "TemporalIndexPage", 3)
        plan(ids(f"d < {january_clock}", [2], suffix=" ORDER BY d DESC LIMIT 1"), "TemporalIndexPage", 1)
        plan(ids(f"d > {january_day} AND d <= date '2000-01-10'", [3, 5]),
             "TemporalRangeScan", 2)

        command("SET TIME ZONE 'Pacific/Apia'", "SET")
        apia = "d = timestamptz '2011-12-30 10:00:00+00'"
        plan(ids(apia, [11, 12]), "TemporalRangeScan", 2)
        order = "d + 0" if reference else "d"
        plan(ids(apia, [12, 11], suffix=f" ORDER BY {order} DESC LIMIT 2"), "TemporalRangeScan", 2)
        apia_after = "d = timestamptz '2011-12-30 10:00:00.000001+00'"
        plan(ids(apia_after, [], suffix=" ORDER BY d LIMIT 1"), "TemporalRangeScan", 2)
        command("SET TIME ZONE 'America/Sao_Paulo'", "SET")
        plan(ids("d = timestamptz '2018-11-04 03:00:00+00'", [14]), "TemporalRangeScan", 1)

        sql = f"SELECT id FROM {table} WHERE d = $1 ORDER BY id"
        name = b"date_at"
        frames = wire.exchange(wire.parse(sql, name, (1184,)) +
                               wire.packet(b"D", b"S" + name + b"\0") + wire.packet(b"S"))
        assert [body for kind, body in frames if kind == b"t"] == [struct.pack("!HI", 1, 1184)], frames
        checks += 1
        for zone, expected in (("America/New_York", [1, 4]), ("UTC", []), ("America/New_York", [1, 4])):
            command(f"SET TIME ZONE '{zone}'", "SET")
            plan(ids(january, expected), "TemporalRangeScan", len(expected))
            for fmt in (0, 1):
                text = "2000-01-01 05:00:00"
                value = binary_time(text) if fmt else (text + "+00").encode()
                frames = wire.exchange(wire.bind(name, (value,), input_formats=(fmt,)) +
                                       wire.describe_portal() + wire.execute() + wire.packet(b"S"))
                wire.check(sql, frames, rows=[(str(i),) for i in expected], fields=[("id", 23)],
                           tag=f"SELECT {len(expected)}")
                checks += 1

        pk = table + "_pk"
        command(f"CREATE TABLE {pk}(id int, d date PRIMARY KEY)", "CREATE TABLE")
        command(f"INSERT INTO {pk} VALUES (1, '2000-1-1'), (2, '2000-1-10')", "INSERT 0 2")
        query(f"INSERT INTO {pk} VALUES (3, date '2000-01-01')", state="23505")
        plan(ids(january, [1], relation=pk), "TemporalRangeScan", 1)
        plan(ids("d > date '1999-12-31'", [1], relation=pk, suffix=" ORDER BY d LIMIT 1"),
             "TemporalIndexPage", 1)

        unique = table + "_unique"
        command(f"CREATE TABLE {unique}(id int, d date)", "CREATE TABLE")
        command(f"CREATE UNIQUE INDEX {unique}_d_idx ON {unique}(d)", "CREATE INDEX")
        command(f"INSERT INTO {unique} VALUES (1,'2000-01-01')", "INSERT 0 1")
        begin_copy(client, sock, f"COPY {unique} FROM STDIN", columns=2)
        sock.sendall(wire.packet(b"d", b"2\t2000-1-1\n") + wire.packet(b"c"))
        wire.check("duplicate date with unpadded fields", finish_simple_copy(client, sock), tag=None, state="23505")
        checks += 1
        plan(ids(january, [1], relation=unique), "TemporalRangeScan", 1)

        partial = table + "_partial"
        command(f"CREATE TABLE {partial}(id int, d date)", "CREATE TABLE")
        command(f"INSERT INTO {partial} VALUES (1,'2000-01-01'), (2,'2000-01-01')", "INSERT 0 2")
        command(f"CREATE INDEX {partial}_d_idx ON {partial}(d) WHERE id=1", "CREATE INDEX")
        command(f"REINDEX INDEX {partial}_d_idx", "REINDEX")
        plan(ids(january, [1, 2], relation=partial))

        command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
        ids(january, [1, 4], ready=b"T")
        address = (host, port) if reference else ("127.0.0.1", server["port"])
        with socket.create_connection(address, timeout=runner.wire_timeout()) as peer:
            if reference:
                client.startup_reference(peer, user, database, password)
            else:
                client.startup(peer, "alice", "info")
            Wire(client, peer).command(f"UPDATE {table} SET d='2000-1-3' WHERE id=1", "UPDATE 1")
        plan(ids(january, [1, 4], ready=b"T"), ready=b"T")
        command("COMMIT", "COMMIT")
        plan(ids(january, [4]), "TemporalRangeScan", 1)
        plan(ids("d = timestamp '2000-01-03 00:00:00'", [1]), "TemporalRangeScan", 1)

        command("BEGIN", "BEGIN", b"T")
        command("SAVEPOINT date_change", "SAVEPOINT", b"T")
        command(f"DELETE FROM {table} WHERE id=4", "DELETE 1", b"T")
        plan(ids(january, [], ready=b"T"), ready=b"T")
        command("ROLLBACK TO date_change", "ROLLBACK", b"T")
        ids(january, [4], ready=b"T")
        command(f"DELETE FROM {table} WHERE id=4", "DELETE 1", b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            command("ROLLBACK", "ROLLBACK")
        command("SET TIME ZONE 'America/New_York'", "SET")
        plan(ids(january, [4]), "TemporalRangeScan", 1)
        command(f"REINDEX INDEX {table}_d_idx", "REINDEX")
        plan(ids(january, [4]), "TemporalRangeScan", 1)
        command(f"DROP INDEX {table}_d_idx", "DROP INDEX")
        plan(ids(january, [4]))
        print(f"{checks} date index checks passed ({'PostgreSQL 18.6' if reference else 'local forced recovery'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
