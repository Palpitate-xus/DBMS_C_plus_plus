#!/usr/bin/env python3
"""Compare local calendar times and absolute instants through SQL and the wire."""

import socket
import struct
import sys
import uuid

from compat import pg_diff_runner as runner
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
    table = "mixed_clock_" + uuid.uuid4().hex[:12]
    checks = 0

    def query(sql, rows=(), fields=None, *, tag=None, state=None, ready=b"I"):
        nonlocal checks
        frames = wire.send_statements(sql)
        wire.check(sql, frames, rows=rows, fields=fields, state=state, ready=ready,
                   tag=tag or (None if state else f"SELECT {len(rows)}"))
        checks += 1

    def flag(expression, expected):
        query("SELECT " + expression + " AS v", [(expected,)], [("v", 16)])

    def ids(condition, expected, ready=b"I"):
        query(f"SELECT id FROM {table} WHERE {condition} ORDER BY id", [(str(i),) for i in expected],
              [("id", 23)], ready=ready)

    instant = "timestamptz '2000-01-01 05:00:00+00'"
    wall = "timestamp '2000-01-01 00:00:00'"
    epoch = "timestamptz '2000-01-01 00:00:00+00'"
    date = "date '2000-01-01'"
    local_matches = f"t = {instant}"
    try:
        query("SET TIME ZONE 'America/New_York'", tag="SET")
        for expression, expected in (
            (f"{wall} = {instant}", "t"), (f"{instant} = {wall}", "t"),
            (f"{date} = {instant}", "t"), (f"{instant} = {date}", "t"),
            (f"{wall} <> {epoch}", "t"), (f"{epoch} < {wall}", "t"),
            (f"{wall} > {epoch}", "t"), (f"{wall} <= {instant}", "t"),
            (f"{instant} >= {wall}", "t"), (f"{date} = {wall}", "t"),
            (f"{date} < timestamp '2000-01-01 00:00:00.000001'", "t"),
            (f"{wall} is distinct from {epoch}", "t"),
            (f"{instant} is not distinct from {wall}", "t"),
            (f"{wall} between {instant} and {instant}", "t"),
            (f"{wall} between symmetric {instant} and {epoch}", "t"),
            (f"CASE {wall} WHEN {instant} THEN true ELSE false END", "t"),
            (f"row({wall},1) = row({instant},1)", "t"),
            (f"row({wall},1) in (row({instant},1),row({epoch},1))", "t"),
            (f"row({instant},2) > row({wall},1)", "t"),
            (f"{wall} in ({epoch},{instant})", "t"),
            (f"{wall} = any(array[{epoch},{instant}])", "t"),
            (f"{epoch} < all(array[{wall},timestamp '2000-01-01 01:00:00'])", "t"),
            (f"{instant} = '2000-01-01 00:00:00'", "t"),
            (f"{wall} = '2000-01-01 00:00:00+05'", "t"),
            (f"{wall} = NULL::timestamptz", None),
            ("NULL::timestamp is not distinct from NULL::timestamptz", "t"),
            ("timestamp '-infinity' = timestamptz '-infinity'", "t"),
            ("date 'infinity' = timestamptz 'infinity'", "t"),
            (f"timestamp '-infinity' < {epoch}", "t"),
            ("timestamp '1999-12-31 23:59:59.999999' < timestamptz '2000-01-01 05:00:00+00'", "t"),
            ("timestamp '2024-03-10 02:30:00.123456' = timestamptz '2024-03-10 07:30:00.123456+00'", "t"),
            ("timestamp '2024-11-03 01:30:00' = timestamptz '2024-11-03 06:30:00+00'", "t"),
            ("timestamp '2024-11-03 01:30:00' = timestamptz '2024-11-03 05:30:00+00'", "f"),
            ("timestamp '1880-01-01 00:00:00' = timestamptz '1880-01-01 04:56:02+00'", "t"),
            ("timestamp '1883-11-18 12:02:00' = timestamptz '1883-11-18 17:02:00+00'", "t"),
        ):
            flag(expression, expected)

        query("SET TIME ZONE 'Asia/Kathmandu'", tag="SET")
        flag(f"{date} = timestamptz '1999-12-31 18:15:00+00'", "t")
        query("SET TIME ZONE '+05:45'", tag="SET")
        flag(f"{wall} = timestamptz '2000-01-01 05:45:00+00'", "t")
        query("SET TIME ZONE 'America/New_York'", tag="SET")

        query(f"CREATE TABLE {table}_bad(t timestamp,z timestamptz, "
              "eq boolean GENERATED ALWAYS AS (t=z) STORED)", state="42P17")
        query(f"CREATE TABLE {table}_bad(d date,z timestamptz, "
              "eq boolean GENERATED ALWAYS AS (d IS DISTINCT FROM z) VIRTUAL)", state="42P17")
        query(f"CREATE TABLE {table}_valid(t timestamp,z timestamptz, "
              "eq boolean GENERATED ALWAYS AS ((t AT TIME ZONE 'America/New_York') = z) STORED)",
              tag="CREATE TABLE")
        query(f"INSERT INTO {table}_valid(t,z) VALUES ({wall},{instant}), ({wall},{epoch})", tag="INSERT 0 2")
        query(f"SELECT eq FROM {table}_valid ORDER BY eq", [("f",), ("t",)], [("eq", 16)])

        query(f"CREATE TABLE {table}(id int PRIMARY KEY,t timestamp,z timestamptz,d date)", tag="CREATE TABLE")
        query(f"INSERT INTO {table} VALUES "
              f"(1,{wall},{instant},{date}), (2,'2000-01-01 05:00:00',{epoch},{date}), "
              f"(3,'1999-12-31 23:59:59.999999',NULL,NULL)", tag="INSERT 0 3")
        query(f"CREATE INDEX {table}_t_idx ON {table}(t)", tag="CREATE INDEX")
        query(f"CREATE INDEX {table}_z_idx ON {table}(z)", tag="CREATE INDEX")
        ids(local_matches, [1])
        ids(f"z = {wall}", [1])
        ids(f"{instant} = d", [1, 2])
        ids("t = z", [1])
        ids(f"t between {instant} and {instant}", [1])
        ids(f"t in ({instant})", [1])
        ids(f"case t when {instant} then true else false end", [1])
        query(f"SELECT id,t=z AS same FROM {table} ORDER BY same DESC NULLS LAST,id",
              [("1", "t"), ("2", "f"), ("3", None)], [("id", 23), ("same", 16)])
        query(f"SELECT same,count(*) FROM (SELECT t=z AS same FROM {table}) g GROUP BY same ORDER BY same DESC NULLS LAST",
              [("t", "1"), ("f", "1"), (None, "1")], [("same", 16), ("count", 20)])
        grouped = f"SELECT t=z AS same,count(*) FROM {table} GROUP BY same ORDER BY same DESC NULLS LAST"
        query(grouped, [("t", "1"), ("f", "1"), (None, "1")], [("same", 16), ("count", 20)])
        query(f"SELECT t+interval '1 day'=z+interval '1 day' AS same,count(*) "
              f"FROM {table} GROUP BY same ORDER BY same DESC NULLS LAST",
              [("t", "1"), ("f", "1"), (None, "1")], [("same", 16), ("count", 20)])
        group_name = b"clock_groups"
        frames = wire.exchange(wire.parse(grouped, group_name) +
                               wire.packet(b"D", b"S" + group_name + b"\0") + wire.packet(b"S"))
        assert b"".join(kind for kind, _ in frames) == b"1tTZ", frames
        assert client.row_description_fields(frames) == [
            (b"same", 0, 0, 16, 1, -1, 0), (b"count", 0, 0, 20, 8, -1, 0)], frames
        checks += 1
        frames = wire.exchange(wire.bind(group_name, result_format=1) + wire.describe_portal() +
                               wire.execute() + wire.packet(b"S"))
        assert b"".join(kind for kind, _ in frames) == b"2TDDDCZ", frames
        assert client.row_description_fields(frames) == [
            (b"same", 0, 0, 16, 1, -1, 1), (b"count", 0, 0, 20, 8, -1, 1)], frames
        assert client.data_row_values(frames) == [[value, struct.pack("!q", 1)]
                                                  for value in (b"\x01", b"\x00", None)], frames
        checks += 1
        query(f"SELECT a.id AS a,b.id AS b FROM {table} a JOIN {table} b ON a.t=b.z ORDER BY a.id,b.id",
              [("1", "1")], [("a", 23), ("b", 23)])
        ids(f"z = '2000-01-01 00:00:00'", [1])
        ids(f"t = {wall}", [1])
        ids(f"date_trunc('day',z,'UTC') = {wall}", [])

        name = b"clock_compare"
        sql = "SELECT $1 = $2 AS v"
        frames = wire.exchange(wire.parse(sql,name,(1114,1184)) + wire.packet(b"D", b"S" + name + b"\0") + wire.packet(b"S"))
        assert [body for kind, body in frames if kind == b"t"] == [struct.pack("!HII",2,1114,1184)], frames
        assert client.row_description_fields(frames) == [(b"v",0,0,16,1,-1,0)], frames
        checks += 1
        for zone, expected in (("America/New_York", True), ("UTC", False), ("America/New_York", True)):
            query(f"SET TIME ZONE '{zone}'", tag="SET")
            for fmt in (0,1):
                local_time, utc_time = "1999-12-31 23:59:59.999999", "2000-01-01 04:59:59.999999"
                args = (binary_time(local_time),binary_time(utc_time)) if fmt else (local_time.encode(), (utc_time+"+00").encode())
                frames = wire.exchange(wire.bind(name,args,result_format=fmt,input_formats=(fmt,)) +
                                       wire.describe_portal() + wire.execute() + wire.packet(b"S"))
                assert b"".join(kind for kind, _ in frames) == b"2TDCZ", frames
                value = bytes((int(expected),)) if fmt else b"t" if expected else b"f"
                assert client.data_row_values(frames) == [[value]], (zone,frames)
                checks += 1

        query("BEGIN", tag="BEGIN", ready=b"T")
        query("SAVEPOINT before_change", tag="SAVEPOINT", ready=b"T")
        query(f"UPDATE {table} SET t='2000-01-02' WHERE {local_matches}", tag="UPDATE 1", ready=b"T")
        ids(local_matches, [], ready=b"T")
        query("ROLLBACK TO before_change", tag="ROLLBACK", ready=b"T")
        ids(local_matches, [1], ready=b"T")
        query(f"DELETE FROM {table} WHERE {local_matches}", tag="DELETE 1", ready=b"T")
        ids(local_matches, [], ready=b"T")
        if server:
            runner.restart_ours_after_crash(server,client)
            wire.sock = server["sock"]
        else:
            query("ROLLBACK", tag="ROLLBACK")
        query("SET TIME ZONE 'America/New_York'", tag="SET")
        ids(local_matches, [1])
        ids("t = z", [1])
        query("SET TIME ZONE 'UTC'", tag="SET")
        ids(local_matches, [2])
        ids("t = z", [])
        print(f"{checks} mixed timestamp checks passed ({'PostgreSQL 18.6' if reference else 'local forced recovery'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
