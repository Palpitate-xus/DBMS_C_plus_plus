#!/usr/bin/env python3
"""Compare calendar truncation on stored values and wire parameters."""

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
    table = "trunc_events_" + uuid.uuid4().hex[:12]
    generated = table + "_generated"
    checks = 0

    def query(sql, rows=(), fields=None, *, tag=None, state=None, ready=b"I", error_frames=b"EZ"):
        nonlocal checks
        frames = wire.send_statements(sql)
        wire.check(sql, frames, rows=rows, fields=fields, state=state, ready=ready,
                   tag=tag or (None if state else "SELECT " + str(len(rows))))
        if state:
            assert b"".join(kind for kind, _ in frames) == error_frames, (sql, frames)
        checks += 1

    def value(expr, expected, oid=1114):
        query(f"SELECT {expr} AS v", [(expected,)], [("v", oid)])

    def describe(name, sql, declared, inferred, fields):
        nonlocal checks
        frames = wire.exchange(wire.parse(sql, name, declared) +
                               wire.packet(b"D", b"S" + name + b"\0") + wire.packet(b"S"))
        assert [kind for kind, _ in frames] == [b"1", b"t", b"T", b"Z"], (sql, frames)
        assert frames[1][1] == struct.pack("!H" + "I" * len(inferred), len(inferred), *inferred), (sql, frames)
        assert client.row_description_fields(frames) == [
            (label.encode(), 0, 0, oid, size, -1, 0) for label, oid, size in fields], (sql, frames)
        checks += 1

    def binary(name, args, rows, fields, input_formats=()):
        nonlocal checks
        frames = wire.exchange(wire.bind(name, args, result_format=1, input_formats=input_formats) +
                               wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        assert b"".join(kind for kind, _ in frames) == b"2T" + b"D" * len(rows) + b"CZ", (name, frames)
        assert client.row_description_fields(frames) == [
            (label.encode(), 0, 0, oid, size, -1, 1) for label, oid, size in fields], (name, frames)
        assert client.data_row_values(frames) == rows, (name, frames)
        checks += 1

    try:
        query("SET TIME ZONE 'UTC'", tag="SET")
        stamp = "timestamp '2026-05-06 12:34:56.123456'"
        for unit, boundary in (
            ("microseconds", "2026-05-06 12:34:56.123456"), ("ms", "2026-05-06 12:34:56.123"),
            ("SECOND", "2026-05-06 12:34:56"), ("min", "2026-05-06 12:34:00"),
            ("hours", "2026-05-06 12:00:00"), ("day", "2026-05-06 00:00:00"),
            ("week", "2026-05-04 00:00:00"), ("month", "2026-05-01 00:00:00"),
            ("qtr", "2026-04-01 00:00:00"), ("year", "2026-01-01 00:00:00"),
            ("decade", "2020-01-01 00:00:00"), ("century", "2001-01-01 00:00:00"),
            ("millennium", "2001-01-01 00:00:00"),
        ):
            value(f"pg_catalog.date_trunc('{unit}',{stamp})", boundary)
        value("date_trunc('week', timestamp '2021-01-01')", "2020-12-28 00:00:00")
        value("date_trunc('milliseconds', timestamp '1999-12-31 23:59:59.999999')", "1999-12-31 23:59:59.999")
        value("date_trunc('quarter', date '2026-05-06')", "2026-04-01 00:00:00+00", 1184)
        value("date_trunc('milliseconds', interval '-1.234567 seconds')", "-00:00:01.234", 1186)
        value("date_trunc('month', interval '-14 months 2 days 03:04:00')", "-1 years -2 mons", 1186)
        value("date_trunc('hour', interval '1 day -25:32:00')", "1 day -25:00:00", 1186)
        value("date_trunc('year', interval 'infinity')", "infinity", 1186)
        value("date_trunc('hour', timestamp '-infinity')", "-infinity")
        value("date_trunc('hour', timestamptz 'infinity', 'America/New_York')", "infinity", 1184)
        value(f"date_trunc(NULL,{stamp})", None)
        value("date_trunc('nonsense', NULL::interval)", None, 1186)
        value("date_trunc('nonsense', timestamptz 'infinity', NULL)", None, 1184)

        for expr, state in (
            (f"date_trunc(' day',{stamp})", "22023"),
            ("date_trunc('day', '2026-05-06 12:34:56')", "42725"),
            ("date_trunc('nonsense',timestamp '-infinity')", "22023"),
            ("date_trunc('timezone',timestamp 'infinity')", "0A000"),
            ("date_trunc('week',interval '1 month')", "0A000"),
            ("date_trunc('week',interval 'infinity')", "0A000"),
            ("date_trunc('minute',true)", "42883"),
            (f"date_trunc(1,{stamp})", "42883"),
            (f"date_trunc({stamp})", "42883"),
            ("date_trunc('day',timestamptz 'infinity','Bad/Zone')", "22023"),
            (f"date_trunc('second',{stamp}) OVER ()", "42809"),
        ):
            query(f"SELECT {expr} AS v", state=state)

        summer = "timestamptz '2024-03-10 03:45:56.123456-04'"
        query(f"SELECT date_trunc('bad',{summer}) AS v", state="22023", error_frames=b"TEZ")
        query(f"SELECT date_trunc('bad',{summer},'UTC') AS v", state="22023")
        value(f"date_trunc('day',{summer},'America/New_York')", "2024-03-10 05:00:00+00", 1184)
        value(f"date_trunc('hour',{summer},'Asia/Kathmandu')", "2024-03-10 07:15:00+00", 1184)
        value("date_trunc('hour',timestamptz '2024-11-03 01:42:00-04','America/New_York')",
              "2024-11-03 05:00:00+00", 1184)
        value("date_trunc('hour',timestamptz '2024-11-03 01:42:00-05','America/New_York')",
              "2024-11-03 06:00:00+00", 1184)
        query("SET TIME ZONE 'America/New_York'", tag="SET")
        local_day = f"date_trunc('day',{summer})"
        value(local_day, "2024-03-10 00:00:00-05", 1184)
        value(f"date_trunc('day',{summer},'UTC')", "2024-03-09 19:00:00-05", 1184)
        query("SET TIME ZONE 'UTC'", tag="SET")
        value(local_day, "2024-03-10 00:00:00+00", 1184)

        query(f"CREATE TABLE {table}(id int PRIMARY KEY, ts timestamp)", tag="CREATE TABLE")
        query(f"SELECT date_trunc('bad',{stamp}) FROM {table}", state="22023")
        query(f"SELECT date_trunc('bad',{summer},'UTC') FROM {table}", state="22023")
        query(f"SELECT date_trunc('bad',{summer}) AS v FROM {table}", fields=[("v", 1184)])
        query(f"SELECT date_trunc('bad',{stamp},'UTC') AS v FROM {table}", fields=[("v", 1184)])
        query(f"SELECT date_trunc('bad',CAST({stamp} AS timestamptz),'UTC') AS v FROM {table}",
              fields=[("v", 1184)])
        query(f"INSERT INTO {table} VALUES (2,'1999-12-31 23:59:59.999999'), (1,'2026-05-06 12:34:56.123456'),"
              " (3,NULL), (4,'2026-05-06 12:34:46')", tag="INSERT 0 4")
        direct = f"SELECT date_trunc('minute',ts) AS v FROM {table} ORDER BY id"
        rows = [("2026-05-06 12:34:00",), ("1999-12-31 23:59:00",), (None,), ("2026-05-06 12:34:00",)]
        query(direct, rows, [("v", 1114)])
        query(f"SELECT CASE WHEN false THEN date_trunc('bad',{stamp}) ELSE {stamp} END AS v "
              f"FROM {table} WHERE id=1", [("2026-05-06 12:34:56.123456",)], [("v", 1114)])
        query(f"SELECT id FROM {table} ORDER BY date_trunc('minute',ts), id",
              [("2",), ("1",), ("4",), ("3",)], [("id", 23)])
        query(f"SELECT id FROM {table} WHERE date_trunc('minute',ts) = timestamp '2026-05-06 12:34:00' ORDER BY id",
              [("1",), ("4",)], [("id", 23)])
        query(f"SELECT date_trunc('minute',ts) AS v FROM {table} WHERE id = -1", fields=[("v", 1114)])
        grouped = f"SELECT date_trunc('minute',ts) AS b, count(*) FROM {table} GROUP BY b ORDER BY b"
        buckets = [("1999-12-31 23:59:00", "1"), ("2026-05-06 12:34:00", "2"), (None, "1")]
        query(grouped, buckets, [("b", 1114), ("count", 20)])
        grouped_fields = [("b", 1114, 8), ("count", 20, 8)]
        describe(b"grouped", grouped, (), (), grouped_fields)
        binary(b"grouped", (), [[binary_time(key) if key else None, struct.pack("!q", int(count))]
                                for key, count in buckets], grouped_fields)

        param = "SELECT date_trunc($1,$2,$3) AS v"
        field = [("v", 1184, 8)]
        describe(b"zoned", param, (0, 0, 0), (25, 1184, 25), field)
        binary(b"zoned", (b"day", binary_time("2024-03-10 07:45:56.123456"), b"America/New_York"),
               [[binary_time("2024-03-10 05:00:00")]], field, (1,))
        binary(b"zoned", (b"day", binary_time("2024-03-10 07:45:56.123456"), None), [[None]], field, (1,))
        explicit = "SELECT date_trunc($1,$2) AS v"
        field = [("v", 1114, 8)]
        describe(b"plain", explicit, (0, 1114), (25, 1114), field)
        binary(b"plain", (b"ms", binary_time("1999-12-31 23:59:59.999999")),
               [[binary_time("1999-12-31 23:59:59.999")]], field, (1,))
        field = [("v", 1186, 16)]
        describe(b"duration", explicit, (0, 1186), (25, 1186), field)
        binary(b"duration", (b"ms", struct.pack("!qii", -1234567, 2, -14)),
               [[struct.pack("!qii", -1234000, 2, -14)]], field, (1,))

        for source_type, formula in (
            ("timestamptz", "date_trunc('day',ts)"), ("date", "date_trunc('day',ts)"),
            ("timestamp", "date_trunc('day',ts,'UTC')"),
            ("timestamp", "date_trunc('day',ts::timestamptz,'UTC')"),
            ("timestamp", "date_trunc('day',CAST(ts AS timestamptz),'UTC')"),
        ):
            query(f"CREATE TABLE {generated}_bad (ts {source_type}, "
                  f"v timestamptz GENERATED ALWAYS AS ({formula}) STORED)", state="42P17")
        query(f"CREATE TABLE {generated} (id int PRIMARY KEY, ts timestamp, instant timestamptz, duration interval, "
              "minute timestamp GENERATED ALWAYS AS (date_trunc('minute', ts)) VIRTUAL, "
              "midnight timestamptz GENERATED ALWAYS AS (date_trunc('day', instant, 'America/New_York')) STORED, "
              "elapsed interval GENERATED ALWAYS AS (date_trunc('minute', duration)) STORED)", tag="CREATE TABLE")
        query(f"INSERT INTO {generated}(id,ts,instant,duration) VALUES (1,{stamp},{summer},interval '61.5 seconds'), (2,NULL,NULL,NULL)",
              tag="INSERT 0 2")
        saved = f"SELECT minute,midnight,elapsed FROM {generated} ORDER BY id"
        saved_fields = [("minute", 1114), ("midnight", 1184), ("elapsed", 1186)]
        saved_rows = [("2026-05-06 12:34:00", "2024-03-10 05:00:00+00", "00:01:00"), (None, None, None)]
        query(saved, saved_rows, saved_fields)
        query("SET TIME ZONE 'America/New_York'", tag="SET")
        query(saved, [("2026-05-06 12:34:00", "2024-03-10 00:00:00-05", "00:01:00"), (None, None, None)], saved_fields)
        query("SET TIME ZONE 'UTC'", tag="SET")

        schema = table + "_fn"
        query(f"CREATE SCHEMA {schema}", tag="CREATE SCHEMA")
        query(f"CREATE FUNCTION {schema}.date_trunc(text,timestamp) RETURNS timestamp LANGUAGE SQL IMMUTABLE "
              "AS $$SELECT timestamp '2030-01-01 11:22:33'$$", tag="CREATE FUNCTION")
        query(f"SET search_path TO {schema},pg_catalog,public", tag="SET")
        value(f"date_trunc('bad',{stamp})", "2030-01-01 11:22:33")
        query(f"SELECT pg_catalog.date_trunc('bad',{stamp}) AS v", state="22023")
        query("SET search_path TO pg_catalog,public", tag="SET")

        query("BEGIN", tag="BEGIN", ready=b"T")
        query("SAVEPOINT before_error", tag="SAVEPOINT", ready=b"T")
        query(f"INSERT INTO {table} VALUES (5,'2026-05-07')", tag="INSERT 0 1", ready=b"T")
        query(f"SELECT date_trunc('nonsense',ts) FROM {table} WHERE id=5", state="22023", ready=b"E",
              error_frames=b"TEZ")
        query("ROLLBACK TO before_error", tag="ROLLBACK", ready=b"T")
        query(direct, rows, [("v", 1114)], ready=b"T")
        query(f"INSERT INTO {table} VALUES (6,'2026-05-08')", tag="INSERT 0 1", ready=b"T")
        query(f"UPDATE {generated} SET instant=timestamptz '2024-12-21 08:00:00+00' WHERE id=1", tag="UPDATE 1", ready=b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            query("ROLLBACK", tag="ROLLBACK")
        query(direct, rows, [("v", 1114)])
        query(grouped, buckets, [("b", 1114), ("count", 20)])
        query(saved, saved_rows, saved_fields)
        print(f"{checks} date_trunc checks passed ({'PostgreSQL 18.6' if reference else 'local forced recovery'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
