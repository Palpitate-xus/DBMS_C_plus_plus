#!/usr/bin/env python3
"""DATE_BIN overloads, bucket boundaries, raw protocol values and recovery."""

from datetime import datetime, timezone
import os
import socket
import struct
import sys
import uuid

from session_setting_functions_protocol_e2e_test import Wire, runner


def binary_time(value):
    if value in ("infinity", "-infinity"):
        return struct.pack("!q", (1 << 63) - 1 if value == "infinity" else -(1 << 63))
    stamp = datetime.fromisoformat(value)
    if stamp.tzinfo:
        stamp = stamp.astimezone(timezone.utc).replace(tzinfo=None)
    elapsed = stamp - datetime(2000, 1, 1)
    return struct.pack("!q", (elapsed.days * 86400 + elapsed.seconds) * 1000000 + elapsed.microseconds)


def main():
    reference = sys.argv[1:] == ["--reference18"]
    assert reference or not sys.argv[1:]
    client = runner.load_protocol_client()
    server = None
    if reference:
        assert all(os.environ.get(k) for k in ("PGREF_HOST", "PGREF_PORT", "PGREF_PASSWORD"))
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server["sock"]
    wire = Wire(client, sock)
    owner = "date_bin_" + uuid.uuid4().hex[:12]
    table, empty = owner + ".events", owner + ".empty_"
    epoch = "timestamp '2000-01-01'"
    source = "timestamp '2000-01-01 00:00:03'"
    checks = 0

    def query(sql, rows=(), oids=None, state=None, kinds=None, tag=None, ready=b"I", message=None):
        nonlocal checks
        frames = wire.send_statements(sql)
        wire.check(sql, frames, rows=rows, tag=tag or (None if state else "SELECT " + str(len(rows))),
                   state=state, ready=ready)
        if oids is not None:
            fields = client.row_description_fields(frames)
            assert [field[3] for field in fields] == oids, (sql, frames)
        if kinds is not None:
            assert b"".join(kind for kind, _ in frames) == kinds, (sql, frames, kinds)
        if message is not None:
            actual = runner.decode_wire_result(frames)[2]
            assert actual.removesuffix(f" (SQLSTATE {state})") == message, (sql, actual, message)
        checks += 1

    def value(expression, result, oid=1114):
        query("SELECT " + expression + " AS v", [(result,)], [oid], kinds=b"TDCZ")

    def error(expression, state, message=None, suffix=""):
        query("SELECT " + expression + " AS v" + suffix, state=state, kinds=b"EZ", message=message)

    try:
        query("SET TIME ZONE 'UTC'", tag="SET")
        query("CREATE SCHEMA " + owner, tag="CREATE SCHEMA")
        query(f"CREATE TABLE {empty} (ts timestamp)", tag="CREATE TABLE")
        query(f"CREATE TABLE {table} (id int PRIMARY KEY, ts timestamp DEFAULT {source}, "
              f"bucket timestamp GENERATED ALWAYS AS (date_bin('2 seconds',ts,{epoch})) STORED)",
              tag="CREATE TABLE")
        for expr, result, oid in (
            ("date_bin('15 minutes',timestamp '2020-02-11 15:44:17',timestamp '2001-01-01')",
             "2020-02-11 15:30:00", 1114),
            ("date_bin('15 minutes',timestamp '2020-02-11 15:44:17',timestamp '2001-01-01 00:02:30')",
             "2020-02-11 15:32:30", 1114),
            (f"date_bin('2 seconds',{source},{epoch})", "2000-01-01 00:00:02", 1114),
            (f"date_bin('2 seconds',{epoch},{epoch})", "2000-01-01 00:00:00", 1114),
            (f"date_bin('2 seconds',timestamp '1999-12-31 23:59:58',{epoch})",
             "1999-12-31 23:59:58", 1114),
            (f"date_bin('2 seconds',timestamp '1999-12-31 23:59:59.999999',{epoch})",
             "1999-12-31 23:59:58", 1114),
            (f"date_bin('3 microseconds',timestamp '1999-12-31 23:59:59.999998',{epoch})",
             "1999-12-31 23:59:59.999997", 1114),
            ("date_bin('2 microseconds',timestamp '2000-01-01 00:00:00.000002',"
             "timestamp '2000-01-01 00:00:00.000003')", "2000-01-01 00:00:00.000001", 1114),
            (f"pg_catalog.date_bin('1 day -23 hours',timestamp '2000-02-29 12:11:00',{epoch})",
             "2000-02-29 12:00:00", 1114),
            (f"date_bin('1 year -12 months 2 seconds',{source},{epoch})", "2000-01-01 00:00:02", 1114),
            (f"date_bin('500 milliseconds',timestamp '2000-01-01 00:00:00.999999',{epoch})",
             "2000-01-01 00:00:00.5", 1114),
            ("date_bin('2 seconds','2000-01-01 00:00:03','2000-01-01')", "2000-01-01 00:00:02+00", 1184),
            (f"date_bin('1 day',date '2000-01-02',{epoch})", "2000-01-02 00:00:00", 1114),
            ("date_bin('1 day',date '2000-01-02',date '2000-01-01')", "2000-01-02 00:00:00+00", 1184),
            ("date_bin('1 hour',timestamptz '2024-03-10 03:45:00-04',timestamptz '2024-03-09 23:10:00-05')",
             "2024-03-10 07:10:00+00", 1184),
            (f"date_bin('1 month',timestamp 'infinity',{epoch})", "infinity", 1114),
            ("date_bin(interval 'infinity',timestamptz '-infinity',timestamptz 'infinity')", "-infinity", 1184),
            (f"date_bin(NULL,{source},{epoch})", None, 1114),
            (f"date_bin('0 seconds',NULL::timestamp,{epoch})", None, 1114),
            (f"date_bin(interval 'infinity',{source},NULL::timestamp)", None, 1114),
        ):
            value(expr, result, oid)

        query("SET TIME ZONE 'America/New_York'", tag="SET")
        value("date_bin('1 hour',timestamptz '2024-03-10 03:45:00-04',timestamptz '2024-03-09 23:10:00-05')",
              "2024-03-10 03:10:00-04", 1184)
        value("date_bin('1 hour',timestamp '2024-03-10 03:45:00',timestamptz '2024-03-09 23:10:00-05')",
              "2024-03-10 03:10:00-04", 1184)
        value("date_bin('1 day',timestamptz '2024-03-11 09:00:00-04',timestamptz '2024-03-09 00:00:00-05')",
              "2024-03-11 01:00:00-04", 1184)
        query("SET TIME ZONE 'UTC'", tag="SET")
        for expr, state, message in (
            (f"date_bin('0 seconds',{source},{epoch})", "22008", "stride must be greater than zero"),
            (f"date_bin('-1 minute',{source},{epoch})", "22008", "stride must be greater than zero"),
            (f"date_bin('1 day -24 hours',{source},{epoch})", "22008", "stride must be greater than zero"),
            (f"date_bin('1 month',{source},{epoch})", "0A000",
             "timestamps cannot be binned into intervals containing months or years"),
            (f"date_bin('2147483647 days',{source},{epoch})", "22008", "interval out of range"),
            (f"date_bin(interval 'infinity',{source},{epoch})", "22008",
             "timestamps cannot be binned into infinite intervals"),
            (f"date_bin(interval 'infinity',{source},timestamp 'infinity')", "22008", "origin out of range"),
            (f"date_bin('1 hour',{source},timestamp '-infinity')", "22008", "origin out of range"),
        ):
            for suffix in ("", f" FROM {empty} LIMIT 0"):
                error(expr, state, message, suffix)
        for expr, state in (
            (f"date_bin('15 minutes',{source})", "42883"),
            (f"date_bin('15 minutes'::text,{source},{epoch})", "42883"),
            (f"date_bin('15 minutes',42,{epoch})", "42883"),
            (f"date_bin('not an interval',{source},{epoch}) OVER ()", "42809"),
            (f"date_bin('not an interval',{source},{epoch})", "22007"),
            (f"date_bin('1 second','not a timestamp',{epoch})", "22007"),
        ):
            error(expr, state)
        value(f"CASE WHEN false THEN date_bin('1 month',{source},{epoch}) ELSE {source} END",
              "2000-01-01 00:00:03")
        value(f"COALESCE({source},date_bin('0 seconds',{source},{epoch}))", "2000-01-01 00:00:03")

        query(f"INSERT INTO {table}(id,ts) VALUES (1,DEFAULT),(2,'1999-12-31 23:59:59.75'),(3,NULL),(4,'2000-01-01 00:00:02.99')",
              tag="INSERT 0 4")
        rows = [("1", "2000-01-01 00:00:02"), ("2", "1999-12-31 23:59:58"), ("3", None), ("4", "2000-01-01 00:00:02")]
        query(f"SELECT id,date_bin('2 seconds',ts,{epoch}) AS b FROM {table} ORDER BY id", rows, [23, 1114])
        grouped = f"SELECT date_bin('2 seconds',ts,{epoch}) AS b,count(*) FROM {table} GROUP BY b ORDER BY b"
        query(grouped, [("1999-12-31 23:59:58", "1"), ("2000-01-01 00:00:02", "2"), (None, "1")], [1114, 20])
        name = b"grouped_bin"
        frames = wire.exchange(wire.parse(grouped, name) + wire.packet(b"D", b"S" + name + b"\0") +
                               wire.bind(name, result_format=1) + wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        assert b"".join(kind for kind, _ in frames) == b"1tT2TDDDCZ", frames
        assert [client.row_description_fields([frame]) for frame in frames if frame[0] == b"T"] == [
            [(b"b", 0, 0, 1114, 8, -1, fmt), (b"count", 0, 0, 20, 8, -1, fmt)] for fmt in (0, 1)], frames
        assert client.data_row_values(frames) == [
            [binary_time("1999-12-31 23:59:58"), struct.pack("!q", 1)],
            [binary_time("2000-01-01 00:00:02"), struct.pack("!q", 2)],
            [None, struct.pack("!q", 1)]], frames
        checks += 1
        query(f"SELECT id FROM {table} WHERE date_bin('2 seconds',ts,{epoch})={epoch} - interval '2 seconds'",
              [("2",)], [23])
        query(f"SELECT date_bin('2 seconds',ts,{epoch}) AS v FROM {empty}", oids=[1114], kinds=b"TCZ")
        value(f"date_bin('4 seconds',{source},{epoch})", "2000-01-01 00:00:00")
        value(f"date_bin('2 seconds',{source},timestamp '2000-01-01 00:00:01')", "2000-01-01 00:00:03")

        for name, sql, oids, out, args, expected in (
            (b"all", "SELECT date_bin($1,$2,$3) AS v", (1186, 1184, 1184), 1184,
             ("2 seconds", "1999-12-31 23:59:59.75+00", "2000-01-01 00:00:00+00"), "1999-12-31 23:59:58+00"),
            (b"direct", f"SELECT date_bin('2 seconds',$1,{epoch}) AS v", (1114,), 1114,
             ("2000-01-01 00:00:03.75",), "2000-01-01 00:00:02"),
            (b"stride", f"SELECT date_bin($1,{source},{epoch}) AS v", (1186,), 1114,
             ("2 seconds",), "2000-01-01 00:00:02"),
        ):
            frames = wire.exchange(wire.parse(sql, name, (0,) * len(oids)) +
                                   wire.packet(b"D", b"S" + name + b"\0") + wire.packet(b"S"))
            assert b"".join(kind for kind, _ in frames) == b"1tTZ", (sql, frames)
            assert frames[1][1] == struct.pack("!H" + "I" * len(oids), len(oids), *oids), (sql, frames)
            assert client.row_description_fields(frames) == [(b"v", 0, 0, out, 8, -1, 0)], (sql, frames)
            checks += 1
            for format_code in (0, 1):
                items = tuple((struct.pack("!qii", 2000000, 0, 0) if oid == 1186 else binary_time(text))
                              if format_code else text.encode() for oid, text in zip(oids, args))
                frames = wire.exchange(wire.bind(name, items, result_format=format_code, input_formats=(format_code,)) +
                                       wire.describe_portal() + wire.execute() + wire.packet(b"S"))
                assert b"".join(kind for kind, _ in frames) == b"2TDCZ", (sql, frames)
                assert client.row_description_fields(frames) == [(b"v", 0, 0, out, 8, -1, format_code)], (sql, frames)
                assert client.data_row_values(frames) == [[binary_time(expected) if format_code else expected.encode()]], (sql, frames)
                checks += 1

        query(f"CREATE FUNCTION {owner}.date_bin(interval,timestamp,timestamp) RETURNS text "
              "LANGUAGE SQL IMMUTABLE AS $$SELECT 'user function'::text$$", tag="CREATE FUNCTION")
        query(f"SET search_path TO {owner},pg_catalog", tag="SET")
        value(f"date_bin('1 month',{source},{epoch})", "user function", 25)
        error(f"pg_catalog.date_bin('1 month',{source},{epoch})", "0A000")
        query("SET search_path TO pg_catalog,public", tag="SET")
        query("BEGIN", tag="BEGIN", ready=b"T")
        query("SAVEPOINT before_bin_error", tag="SAVEPOINT", ready=b"T")
        query(f"INSERT INTO {table}(id) VALUES (5)", tag="INSERT 0 1", ready=b"T")
        query(f"SELECT date_bin('0 seconds',{source},{epoch}) AS v", state="22008", kinds=b"EZ", ready=b"E")
        query("ROLLBACK TO before_bin_error", tag="ROLLBACK", ready=b"T")
        query(f"SELECT id,bucket FROM {table} ORDER BY id", rows, [23, 1114], ready=b"T")
        query(f"INSERT INTO {table}(id) VALUES (6)", tag="INSERT 0 1", ready=b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            query("ROLLBACK", tag="ROLLBACK")
        query(f"SELECT id,bucket FROM {table} ORDER BY id", rows, [23, 1114])
        query(f"INSERT INTO {table}(id) VALUES (7)", tag="INSERT 0 1")
        query(f"SELECT ts,bucket FROM {table} WHERE id=7", [("2000-01-01 00:00:03", "2000-01-01 00:00:02")],
              [1114, 1114])
        print(f"{checks} date_bin checks passed ({'PostgreSQL 18.6' if reference else 'local forced recovery'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
