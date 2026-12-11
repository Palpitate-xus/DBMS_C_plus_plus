#!/usr/bin/env python3
"""Test cross-type timestamp index bounds and rechecks at clock transitions."""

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
    table = "zoned_index_" + uuid.uuid4().hex[:10]
    checks = 0

    def query(sql, rows=(), fields=None, *, command_tag=None, ready=b"I"):
        nonlocal checks
        frames = wire.send_statements(sql)
        wire.check(sql, frames, rows=rows, fields=fields, ready=ready,
                   tag=command_tag or f"SELECT {len(rows)}")
        checks += 1

    def statement(condition, suffix=" ORDER BY id"):
        return f"SELECT id FROM {table} WHERE {condition}{suffix}"

    def ids(condition, expected, *, suffix=" ORDER BY id", ready=b"I"):
        query(statement(condition, suffix), [(str(i),) for i in expected], [("id", 23)], ready=ready)

    def plan(condition, scan, count=None, *, suffix=" ORDER BY id", ready=b"I"):
        nonlocal checks
        if reference:
            return
        sql = "EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) " + statement(condition, suffix)
        frames = wire.send_statements(sql)
        rows, state, message, *_ = runner.decode_wire_result(frames)
        assert state is None and len(rows) == 1 and frames[-1] == (b"Z", ready), (sql, state, message)

        def flatten(node):
            yield node
            for child in node.get("children", []):
                yield from flatten(child)

        tree = list(flatten(json.loads(rows[0][0])["plan"]))
        used = [node for node in tree if node.get("usedIndex") == "true"]
        if scan is None:
            assert not used and any(node["nodeType"] == "TableScan" for node in tree), (sql, tree)
        else:
            assert len(used) == 1 and used[0]["nodeType"] == scan, (sql, tree)
            if count is not None:
                assert used[0]["actualRows"] == count, (sql, tree)
        checks += 1

    winter = "z = timestamp '2000-01-01 00:00:00'"
    reverse = "timestamptz '2000-01-01 05:00:00+00' = t"
    gap = "t = timestamptz '2024-03-10 07:30:00+00'"
    gap_range = ("t >= timestamptz '2024-03-10 07:30:00+00' AND "
                 "t <= timestamptz '2024-03-10 07:30:00+00'")
    overlap = "t = timestamptz '2024-11-03 06:30:00+00'"
    overlap_early = "t = timestamptz '2024-11-03 05:30:00+00'"
    try:
        query("SET TIME ZONE 'America/New_York'", command_tag="SET")
        query(f"CREATE TABLE {table}(id int, t timestamp(6), z timestamptz, "
              "pad char(900) NOT NULL DEFAULT 'x')", command_tag="CREATE TABLE")
        seed = [
            (1, "2000-01-01 00:00:00", "2000-01-01 05:00:00+00"),
            (2, "2000-01-01 05:00:00", "2000-01-01 00:00:00+00"),
            (3, "1999-12-31 23:59:59.999999", "2000-01-01 04:59:59.999999+00"),
            (4, "2000-01-01 00:00:00.000001", "2000-01-01 05:00:00.000001+00"),
            (5, None, None),
            (6, "-infinity", "-infinity"),
            (7, "infinity", "infinity"),
            (10, "2024-03-10 02:29:59.999999", "2024-03-10 07:29:59.999999+00"),
            (11, "2024-03-10 02:30:00", "2024-03-10 07:30:00+00"),
            (12, "2024-03-10 02:30:00.000001", "2024-03-10 07:30:00.000001+00"),
            (13, "2024-03-10 03:29:59.999999", "2024-03-10 07:29:59.999999+00"),
            (14, "2024-03-10 03:30:00", "2024-03-10 07:30:00+00"),
            (15, "2024-03-10 03:30:00.000001", "2024-03-10 07:30:00.000001+00"),
            (20, "2024-11-03 01:29:59.999999", "2024-11-03 06:29:59.999999+00"),
            (21, "2024-11-03 01:30:00", "2024-11-03 06:30:00+00"),
            (22, "2024-11-03 01:30:00.000001", "2024-11-03 06:30:00.000001+00"),
            (30, "1880-01-01 00:00:00", "1880-01-01 04:56:02+00"),
            (31, "1883-11-18 12:02:00", "1883-11-18 17:02:00+00"),
            (40, "2011-12-30 12:00:00", "2011-12-30 22:00:00+00"),
            (41, "2011-12-31 12:00:00", "2011-12-30 22:00:00+00"),
            (50, "2000-01-01 01:00:00", "2000-01-01 05:45:00+00"),
        ]
        for index in range(320):
            text = (datetime(2060, 1, 1) + timedelta(hours=index)).isoformat(sep=" ")
            seed.append((1000 + index, text, text + "+00"))
        null = r"\N"
        payload = "".join(f"{i}\t{local or null}\t{utc or null}\n" for i, local, utc in seed)
        begin_copy(client, sock, f"COPY {table}(id,t,z) FROM STDIN", columns=3)
        sock.sendall(wire.packet(b"d", payload.encode()) + wire.packet(b"c"))
        wire.check("copy times", finish_simple_copy(client, sock), tag=f"COPY {len(seed)}")
        checks += 1
        query(f"CREATE INDEX {table}_plain ON {table}(t)", command_tag="CREATE INDEX")
        query(f"CREATE INDEX {table}_zoned ON {table}(z)", command_tag="CREATE INDEX")
        query(f"ANALYZE {table}", command_tag="ANALYZE")
        if reference:
            # Cross-type ordering on a local timestamp is not monotone
            # around a forward jump. Use a heap scan as the result oracle.
            for setting in ("enable_indexscan", "enable_indexonlyscan", "enable_bitmapscan"):
                query(f"SET {setting} = off", command_tag="SET")

        for condition, expected in (
            (winter, [1]), (reverse, [1]), ("z = date '2000-01-01'", [1]),
            ("z = timestamp '1880-01-01 00:00:00'", [30]),
            ("t = timestamptz '1880-01-01 04:56:02+00'", [30]),
            ("z = timestamp '1883-11-18 12:02:00'", [31]),
            ("z = timestamp '2024-03-10 02:30:00'", [11, 14]),
            ("z = timestamp '2024-11-03 01:30:00'", [21]),
            ("z <= timestamp '-infinity'", [6]), ("t >= timestamptz 'infinity'", [7]),
            ("z >= date '2000-01-01' AND z < timestamp '2000-01-01 00:00:00.000001'", [1]),
            ("z <= timestamp '2000-01-01 00:00:00' AND timestamp '1999-12-31 23:59:59' < z", [1, 3]),
        ):
            ids(condition, expected)
            plan(condition, "TemporalRangeScan", len(expected))

        for condition, expected in ((gap, [11, 14]), (gap_range, [11, 14]), (overlap, [21]), (overlap_early, [])):
            ids(condition, expected)
            plan(condition, "TemporalRangeScan")
        # 03:29:59.999999 is inside the candidate interval, but doesn't match.
        # Force a real sort on the reference as its equality class treats
        # t as a constant even with sequential scans at this transition.
        sort_key = "t + interval '0 seconds'" if reference else "t"
        ids(gap, [14, 11], suffix=f" ORDER BY {sort_key} DESC LIMIT 2")
        plan(gap, "TemporalRangeScan", suffix=" ORDER BY t DESC LIMIT 2")
        ids(overlap_early, [], suffix=" ORDER BY t DESC LIMIT 1")
        plan(overlap_early, "TemporalRangeScan", suffix=" ORDER BY t DESC LIMIT 1")
        ids(winter, [1], suffix=" ORDER BY z LIMIT 1")
        plan(winter, "TemporalIndexPage", 1, suffix=" ORDER BY z LIMIT 1")
        near_gap = ("t < timestamptz '2024-03-10 07:30:00+00' AND "
                    "t >= timestamp '2024-03-10 02:29:59.999999'")
        ids(near_gap, [10, 13])
        plan(near_gap, "TemporalRangeScan")
        greater = ("t > timestamptz '2024-03-10 07:30:00+00' AND "
                   "t <= timestamp '2024-03-10 03:30:00.000001'")
        ids(greater, [12, 15])
        plan(greater, "TemporalRangeScan")
        query("SET TIME ZONE 'Pacific/Apia'", command_tag="SET")
        apia = "t = timestamptz '2011-12-30 22:00:00+00'"
        ids(apia, [40, 41])
        plan(apia, "TemporalRangeScan")
        query("SET TIME ZONE '+05:45'", command_tag="SET")
        ids(winter, [50])
        plan(winter, "TemporalRangeScan", 1)
        fixed_offset = "t = timestamp with time zone '2000-01-01 05:45:00+00'"
        ids(fixed_offset, [1])
        plan(fixed_offset, "TemporalRangeScan", 1)

        name = b"instant_lookup"
        sql = statement("z = $1")
        frames = wire.exchange(wire.parse(sql, name, (1114,)) +
                               wire.packet(b"D", b"S" + name + b"\0") + wire.packet(b"S"))
        assert [body for kind, body in frames if kind == b"t"] == [struct.pack("!HI", 1, 1114)], frames
        checks += 1
        for zone, expected in (("America/New_York", [1]), ("UTC", [2]), ("America/New_York", [1])):
            query(f"SET TIME ZONE '{zone}'", command_tag="SET")
            ids(winter, expected)
            plan(winter, "TemporalRangeScan", 1)
            for fmt in (0, 1):
                instant = "2000-01-01 00:00:00"
                args = (binary_time(instant) if fmt else instant.encode(),)
                frames = wire.exchange(wire.bind(name, args, input_formats=(fmt,)) +
                                       wire.describe_portal() + wire.execute() + wire.packet(b"S"))
                wire.check(sql, frames, rows=[(str(i),) for i in expected], tag="SELECT 1", fields=[("id", 23)])
                checks += 1

        query("BEGIN ISOLATION LEVEL REPEATABLE READ", command_tag="BEGIN", ready=b"T")
        ids(winter, [1], ready=b"T")
        peer_address = (host, port) if reference else ("127.0.0.1", server["port"])
        with socket.create_connection(peer_address, timeout=runner.wire_timeout()) as peer:
            if reference:
                client.startup_reference(peer, user, database, password)
            else:
                client.startup(peer, "alice", "info")
            Wire(client, peer).command(f"UPDATE {table} SET z='2000-01-02 00:00:00+00' WHERE id=1", "UPDATE 1")
        ids(winter, [1], ready=b"T")
        plan(winter, None, ready=b"T")
        query("COMMIT", command_tag="COMMIT")
        ids(winter, [])
        plan(winter, "TemporalRangeScan", 0)
        query(f"UPDATE {table} SET z='2000-01-01 05:00:00+00' WHERE id=1", command_tag="UPDATE 1")
        query("BEGIN", command_tag="BEGIN", ready=b"T")
        query("SAVEPOINT before_move", command_tag="SAVEPOINT", ready=b"T")
        query(f"DELETE FROM {table} WHERE id=1", command_tag="DELETE 1", ready=b"T")
        ids(winter, [], ready=b"T")
        plan(winter, None, ready=b"T")
        query("ROLLBACK TO before_move", command_tag="ROLLBACK", ready=b"T")
        ids(winter, [1], ready=b"T")
        query(f"DELETE FROM {table} WHERE id=1", command_tag="DELETE 1", ready=b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            query("ROLLBACK", command_tag="ROLLBACK")
        query("SET TIME ZONE 'America/New_York'", command_tag="SET")
        ids(winter, [1])
        plan(winter, "TemporalRangeScan", 1)
        query(f"REINDEX INDEX {table}_plain", command_tag="REINDEX")
        ids(gap, [11, 14])
        plan(gap, "TemporalRangeScan")
        query(f"DROP INDEX {table}_plain", command_tag="DROP INDEX")
        ids(gap, [11, 14])
        plan(gap, None)
        print(f"{checks} mixed timestamp index checks passed ({'PostgreSQL 18.6' if reference else 'local forced recovery'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
