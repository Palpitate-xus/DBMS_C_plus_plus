#!/usr/bin/env python3
"""Degree-based trigonometry, exact values, protocol types and recovery."""

import math
import os
import socket
import struct
import sys
import uuid

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire


def main():
    reference = sys.argv[1:] == ["--reference18"]
    assert reference or not sys.argv[1:]
    client = runner.load_protocol_client()
    server = None
    if reference:
        assert all(os.environ.get(k) for k in ("PGREF_HOST", "PGREF_PORT", "PGREF_PASSWORD"))
        h, p, u, d, pw = runner._reference_connection_settings()
        sock = socket.create_connection((h, p), timeout=runner.wire_timeout())
        client.startup_reference(sock, u, d, pw)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server["sock"]
    wire = Wire(client, sock)
    owner = "degree_trig_" + uuid.uuid4().hex[:12]
    angles, empty, defaults = [f"{owner}.{name}" for name in ("angles", "empty_", "defaults_")]
    checks = 0

    def query(sql, rows=(), fields=None, tag=None, state=None, kinds=None, ready=b"I"):
        nonlocal checks
        frames = wire.send_statements(sql)
        wire.check(sql, frames, rows=rows, fields=fields, tag=tag or (None if state else "SELECT " + str(len(rows))),
                   state=state, ready=ready)
        if kinds is not None:
            assert b"".join(kind for kind, _ in frames) == kinds, (sql, frames, kinds)
        checks += 1

    float_field = [("v", 701)]

    def value(expr, expected):
        query(f"SELECT {expr} AS v", [(expected,)], float_field, kinds=b"TDCZ")

    def close(name):
        frames = wire.exchange(wire.packet(b"C", b"S" + name + b"\0") + wire.packet(b"S"))
        assert frames == [(b"3", b""), (b"Z", b"I")], frames

    try:
        query(f"CREATE SCHEMA {owner}", tag="CREATE SCHEMA")
        query(f"CREATE TABLE {angles} (id int, x double precision)", tag="CREATE TABLE")
        query(f"CREATE TABLE {empty} (x double precision)", tag="CREATE TABLE")
        query(f"INSERT INTO {angles} VALUES (1,0),(2,2),(3,1),(4,NULL)", tag="INSERT 0 4")

        for sql, expected in (
            ("sind(30)", "0.5"), ("sind(150)", "0.5"), ("sind(-150)", "-0.5"),
            ("sind(270)", "-1"), ("sind(-270)", "1"), ("sind(720)", "0"),
            ("cosd(60::numeric)", "0.5"), ("cosd(120)", "-0.5"), ("cosd(180)", "-1"),
            ("cosd(90)", "0"), ("cosd(270)", "0"), ("COSD(-360)", "1"),
            ("tand(45::smallint)", "1"), ("tand(135)", "-1"), ("tand(225)", "1"),
            ("tand(315)", "-1"), ("tand(180)", "0"), ("tand(90)", "Infinity"),
            ("tand(270)", "-Infinity"), ("tand(-90)", "-Infinity"),
            ("cotd(45)", "1"), ("cotd(135)", "-1"), ("cotd(90)", "0"),
            ("cotd(0)", "Infinity"), ("cotd(180)", "-Infinity"), ("cotd(-180)", "Infinity"),
            ("cotd('-0'::float8)", "-Infinity"), ("sind('-0'::float8)", "-0"),
            ("tand('-0'::float8)", "0"),
            ("asind(0.5)", "30"), ("asind(-0.5)", "-30"), ("asind(1)", "90"),
            ("asind('-0'::float8)", "-0"), ("asind(-1)", "-90"), ("acosd(0.5)", "60"),
            ("acosd(-0.5)", "120"), ("acosd(-1)", "180"), ("acosd(0)", "90"), ("acosd(1)", "0"),
            ("atand(1)", "45"), ("atand(-1)", "-45"),
            ("atand('Infinity'::float8)", "90"), ("atand('-Infinity'::float8)", "-90"),
            ("atan2d(1,1)", "45"), ("atan2d(1,-1)", "135"), ("atan2d(-1,-1)", "-135"),
            ("atan2d(1,0)", "90"), ("atan2d('-0'::float8,-1)", "-180"),
            ("atan2d('Infinity','Infinity')", "45"), ("atan2d('0','-Infinity')", "180"),
            ("atan2d('-0','-0')", "-180"), ("atan2d(0,-1)", "180"),
            ("atan2d(NULL,1)", None), ("atan2d('NaN',2)", "NaN"), ("atan2d(1,NULL)", None),
            ('"pg_catalog"."sind"(390::bigint)', "0.5"), ("tand('45')", "1"),
        ):
            value(sql, expected)

        # Non-cardinal finite answers depend on libm. Compare to independent
        # radian expressions with a tight relative tolerance, not text equality.
        for sql, expect in (
            ("sind(1.25)", math.sin(math.radians(1.25))),
            ("sind('1e300'::float8)", math.sin(math.radians(math.fmod(1e300, 360.0)))),
            ("cosd(89.999999)", math.sin(math.radians(90.0 - 89.999999))),
            ("cosd(90.000001)", -math.sin(math.radians(90.000001 - 90.0))),
            ("tand(89.999999)", 1.0 / math.tan(math.radians(90.0 - 89.999999))),
            ("tand(90.000001)", -1.0 / math.tan(math.radians(90.000001 - 90.0))),
            ("cotd(-0.000001)", 1.0 / math.tan(math.radians(-0.000001))),
            ("asind(0.999999)", math.degrees(math.asin(0.999999))),
            ("acosd(0.999999)", math.degrees(math.acos(0.999999))),
            ("atand('2e-310'::float8)", math.degrees(math.atan(2e-310))),
            ("sind('1e-310'::float8)", math.sin(math.radians(1e-310))),
            ("atan2d(-2,13)", math.degrees(math.atan2(-2, 13))),
        ):
            frames = wire.send_statements(f"SELECT {sql} AS v")
            rows, error, _, _, _, _ = runner.decode_wire_result(frames, include_types=True)
            assert error is None and len(rows) == 1 and len(rows[0]) == 1, (sql, frames)
            wire.check(sql, frames, rows=rows, fields=float_field)
            assert math.isclose(float(rows[0][0]), expect, rel_tol=4e-15, abs_tol=math.ulp(0.0) * 2), (sql, rows, expect)
            checks += 1

        for name in ("sind", "cosd", "tand", "cotd", "asind", "acosd", "atand"):
            value(f"{name}(NULL)", None)
            value(f"{name}('NaN')", "NaN")
            query(f"SELECT {name}('not a number') AS v", state="22P02", kinds=b"EZ")
            query(f"SELECT {name}('1'::text) AS v FROM {empty}", state="42883", kinds=b"EZ")
            query(f"SELECT {name}(1) OVER () AS v", state="42809", kinds=b"EZ")
        query('SELECT "Sind"(30) AS v', state="42883", kinds=b"EZ")
        query("SELECT atan2d(1) AS v", state="42883", kinds=b"EZ")
        query("SELECT atan2d(1,true) AS v", state="42883", kinds=b"EZ")
        for expr in ("asind(2)", "acosd(-2)", "sind('Infinity')", "cosd('-Infinity')",
                     "tand('Infinity')", "cotd('Infinity')"):
            for clause in ("", f" FROM {empty}", f" FROM {angles} WHERE false", f" FROM {angles} LIMIT 0"):
                query(f"SELECT {expr} AS v" + clause, state="22003", kinds=b"EZ")
        value("CASE WHEN false THEN asind(2) ELSE cosd(60) END", "0.5")
        query(f"SELECT id,asind(x) AS v FROM {angles}", [("1", "0")], [("id", 23), ("v", 701)],
              state="22003", kinds=b"TDEZ")
        query(f"SELECT asind(x) AS v FROM {angles} LIMIT 0", fields=float_field, kinds=b"TCZ")
        query(f"SELECT cosd(x*60) AS v FROM {angles} WHERE sind(x*30)>=0.5 ORDER BY cosd(x*60)",
              [("-0.5",), ("0.5",)], float_field)
        query(f"WITH a AS (SELECT cosd(x*60) AS v FROM {angles} WHERE id=3) SELECT abs(v) AS v FROM a",
              [("0.5",)], float_field)

        for name, sql, expected_oids, payloads, expected in (
            (b"unary", "SELECT sind($1) AS v", (701,), (30.0,), 0.5),
            (b"binary", "SELECT atan2d($1,$2) AS v", (701, 701), (-0.0, -1.0), -180.0),
            (b"mixed", "SELECT atan2d($1,1) AS v", (701,), (1.0,), 45.0),
            (b"cast", "SELECT cosd(CAST($1 AS smallint)) AS v", (21,), (60,), 0.5),
            (b"signed_zero", "SELECT asind($1) AS v", (701,), (-0.0,), -0.0),
            (b"pole", "SELECT tand($1) AS v", (701,), (270.0,), -math.inf),
        ):
            frames = wire.exchange(wire.parse(sql, name, (0,) * len(expected_oids)) +
                                   wire.packet(b"D", b"S" + name + b"\0") + wire.packet(b"S"))
            assert b"".join(kind for kind, _ in frames) == b"1tTZ", (sql, frames)
            assert frames[1][1] == struct.pack("!H" + "I" * len(expected_oids), len(expected_oids), *expected_oids)
            assert client.row_description_fields(frames) == [(b"v", 0, 0, 701, 8, -1, 0)], (sql, frames)
            checks += 1
            for mode in (0, 1):
                args = tuple(struct.pack("!d" if oid == 701 else "!h", arg) if mode else str(arg).encode()
                             for oid, arg in zip(expected_oids, payloads))
                frames = wire.exchange(wire.bind(name, args, result_format=1, input_formats=(mode,)) +
                                       wire.describe_portal() + wire.execute() + wire.packet(b"S"))
                assert b"".join(kind for kind, _ in frames) == b"2TDCZ", (sql, frames)
                assert client.row_description_fields(frames) == [(b"v", 0, 0, 701, 8, -1, 1)], (sql, frames)
                assert client.data_row_values(frames) == [[struct.pack("!d", expected)]], (sql, frames)
                checks += 1
            close(name)

        query(f"CREATE FUNCTION {owner}.sind(double precision) RETURNS text LANGUAGE SQL IMMUTABLE "
              "AS $$ SELECT 'user routine'::text $$", tag="CREATE FUNCTION")
        query(f"SET search_path TO {owner},pg_catalog", tag="SET")
        query("SELECT sind(30::float8) AS v", [("user routine",)], [("v", 25)])
        value("pg_catalog.sind(30::float8)", "0.5")
        query("SET search_path TO pg_catalog,public", tag="SET")
        query(f"CREATE TABLE {defaults} (id int PRIMARY KEY, a float8 DEFAULT sind(30), "
              "b float8 GENERATED ALWAYS AS (cosd(a*180)) STORED)", tag="CREATE TABLE")
        query(f"INSERT INTO {defaults} (id) VALUES (1)", tag="INSERT 0 1")
        query("BEGIN", tag="BEGIN", ready=b"T")
        query("SAVEPOINT before_error", tag="SAVEPOINT", ready=b"T")
        query(f"INSERT INTO {defaults} (id) VALUES (2)", tag="INSERT 0 1", ready=b"T")
        query("SELECT asind(2) AS v", state="22003", kinds=b"EZ", ready=b"E")
        query("ROLLBACK TO before_error", tag="ROLLBACK", ready=b"T")
        query(f"SELECT a,b FROM {defaults} ORDER BY id", [("0.5", "0")], [("a", 701), ("b", 701)], ready=b"T")
        query(f"INSERT INTO {defaults} (id) VALUES (3)", tag="INSERT 0 1", ready=b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            query("ROLLBACK", tag="ROLLBACK")
        query(f"SELECT id,a,b FROM {defaults} ORDER BY id", [("1", "0.5", "0")],
              [("id", 23), ("a", 701), ("b", 701)])
        query(f"INSERT INTO {defaults} (id,a) VALUES (4,1),(5,DEFAULT)", tag="INSERT 0 2")
        query(f"SELECT id,a,b FROM {defaults} ORDER BY id",
              [("1", "0.5", "0"), ("4", "1", "-1"), ("5", "0.5", "0")],
              [("id", 23), ("a", 701), ("b", 701)])
        print(f"{checks} degree trigonometry checks passed ({'PG 18.6' if reference else 'local, with forced restart'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
