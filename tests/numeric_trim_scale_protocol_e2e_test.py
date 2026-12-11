#!/usr/bin/env python3
"""Exact trim_scale results, declaration, wire scale and recovered defaults."""
import struct
import uuid

from compat.numeric_type_review import Review
from quoted_unqualified_scalar_projection_protocol_e2e_test import MODES, WIDTHS
from tsvector_concat_protocol_e2e_test import Wire


def binary_numeric(text):
    if text is None:
        return None
    special = {"NaN": 0xc000, "Infinity": 0xd000, "-Infinity": 0xf000}
    if text in special:
        return struct.pack("!HhHH", 0, 0, special[text], 0 if text == "NaN" else 32)
    negative = text.startswith("-")
    whole, _, fraction = text.lstrip("-").partition(".")
    left = whole.zfill((len(whole) + 3) // 4 * 4)
    right = fraction.ljust((len(fraction) + 3) // 4 * 4, "0")
    digits = left + right
    groups = [int(digits[i:i + 4]) for i in range(0, len(digits), 4)]
    weight = len(left) // 4 - 1
    while groups and groups[0] == 0:
        weight -= 1
        groups.pop(0)
    while groups and groups[-1] == 0:
        groups.pop()
    return (struct.pack("!HhHH", len(groups), weight if groups else 0,
                        0x4000 if negative and groups else 0, len(fraction))
            + b"".join(struct.pack("!H", part) for part in groups))


class NumericWire(Wire):
    def result_ok(self, messages, values, oid, state=None, binary=False, *flags, **kwargs):
        if binary and oid == 1700 and not state:
            values = tuple(binary_numeric(value) for value in values)
        return super().result_ok(messages, values, oid, state, binary, *flags, **kwargs)


def main():
    WIDTHS[1700] = -1
    review = Review("NUMERIC_TRIM_SCALE")
    wire = NumericWire(review)
    schema = "trim_scale_" + uuid.uuid4().hex[:12]
    table, empty, defaults = schema + ".amounts", schema + ".empty_", schema + ".defaults_"
    runner = review.runner
    try:
        wire.command("CREATE SCHEMA " + schema, "CREATE SCHEMA")
        wire.command("CREATE TABLE " + table + "(id int PRIMARY KEY,n numeric,fixed numeric(12,6))", "CREATE TABLE")
        wire.command("CREATE TABLE " + empty + "(n numeric)", "CREATE TABLE")
        wire.command("INSERT INTO " + table + " VALUES (1,8.4100,8.4100),(2,NULL,0),"
                     "(3,-1200.003400,-1200.003400),(4,'NaN',1.20),(5,'Infinity',NULL)", "INSERT 0 5")

        controls = (
            ("8.4100", "8.41"), ("-1200.003400", "-1200.0034"), ("1200.00", "1200"),
            ("-0.000", "0"), ("0", "0"), ("-12.005", "-12.005"),
            ("1.1200e3", "1120"), ("1.1200e-3", "0.00112"), ("'1.2500'", "1.25"),
            ("7::smallint", "7"), ("-2147483648::bigint", "-2147483648"),
            ("9223372036854775807::bigint", "9223372036854775807"),
            ("0.00::numeric(12,6)", "0"), ("'01.200'::decimal", "1.2"),
            ("NULL", None), ("NULL::numeric", None), ("'NaN'::numeric", "NaN"),
            ("'Infinity'::numeric", "Infinity"), ("'-Infinity'::numeric", "-Infinity"),
            ("'0." + "0" * 998 + "10'::numeric", "0." + "0" * 998 + "1"),
            ("'0." + "0" * 1000 + "'::numeric", "0"),
        )
        for mode in MODES:
            for arg, result in controls:
                wire.query(mode, f"SELECT trim_scale({arg}) AS v", (result,), 1700)
            for label in ("TRIM_SCALE", '"trim_scale"', "pg_catalog.trim_scale", '"pg_catalog"."trim_scale"'):
                wire.query(mode, f"SELECT {label}(12.340000) AS v", ("12.34",), 1700)
            wire.query(mode, "SELECT pg_typeof(trim_scale(NULL))::text AS v", ("numeric",), 25)
            wire.query(mode, "SELECT scale(trim_scale(100.02000)) AS v", (2,), 23)
            wire.query(mode, "SELECT trim_scale(1.2300)+0.001 AS v", ("1.231",), 1700)
            wire.query(mode, 'SELECT "trim_scale"(1.2300)+0.001 AS v', ("1.231",), 1700)
            wire.query(mode, "SELECT pg_catalog.trim_scale(1.2300)+0.001 AS v", ("1.231",), 1700)
            wire.query(mode, f"SELECT trim_scale(n) AS v FROM {table} ORDER BY id",
                       ("8.41", None, "-1200.0034", "NaN", "Infinity"), 1700)
            wire.query(mode, f"SELECT trim_scale(fixed) AS v FROM {table} ORDER BY id",
                       ("8.41", "0", "-1200.0034", "1.2", None), 1700)
            wire.query(mode, f"SELECT trim_scale(n) AS v FROM {empty}", (), 1700)
            wire.query(mode, f"SELECT trim_scale(n) AS v FROM {table} WHERE trim_scale(n) < 0 ORDER BY id",
                       ("-1200.0034",), 1700)
            for clause in ("", f" FROM {empty} WHERE false", f" FROM {empty} LIMIT 0"):
                for expression, state in (("trim_scale('bad')", "22P02"), ("trim_scale('1.2'::text)", "42883"),
                                          ("trim_scale(1::double precision)", "42883"), ('"TRIM_SCALE"(1)', "42883"),
                                          ("trim_scale(1,2)", "42883"), ("trim_scale(n=>1)", "42883"),
                                          ("trim_scale(1) OVER ()", "42809"), ("trim_scale(1 ORDER BY 2)", "42809"),
                                          ("trim_scale(DISTINCT 'bad')", "42809"),
                                          ("trim_scale(1) FILTER (WHERE true)", "42809")):
                    wire.query(mode, "SELECT " + expression + " AS v" + clause, oid=1700, state=state)
            wire.query(mode, "SELECT CASE WHEN false THEN trim_scale('bad') ELSE 1.20 END AS v", oid=1700,
                       state="22P02")
            wire.query(mode, "SELECT CASE WHEN false THEN trim_scale((1/0)::numeric) ELSE 1.20 END AS v",
                       ("1.20",), 1700)

        name = b"trim_inferred"
        wire.collect("infer numeric parameter without evaluation",
                     lambda: wire.exchange(wire.parse(name, "SELECT trim_scale($1) AS v", (0,))),
                     lambda messages: messages == [(b"1", b""), (b"t", wire.parameters((1700,))),
                                                   (b"T", wire.description(1700)), (b"Z", b"I")], 1700)
        for inbound in (False, True):
            for outbound in (False, True):
                for original, expected in (("-1200.003400000", "-1200.0034"), ("0.000000", "0"),
                                           ("0.000000000000001020000", "0.00000000000000102"),
                                           ("NaN", "NaN"), ("Infinity", "Infinity"),
                                           ("-Infinity", "-Infinity"), (None, None)):
                    argument = binary_numeric(original) if inbound else original
                    wire.execute(name, 1700, (expected,), (1700,), (argument,), inbound, outbound)
        wire.close(name)
        for oid, pack in ((21, "!h"), (23, "!i"), (20, "!q")):
            name = b"trim_integer"
            wire.describe(name, "SELECT trim_scale($1) AS v", 1700, (oid,))
            wire.execute(name, 1700, ("-200",), (oid,), (struct.pack(pack, -200),), True, True)
            wire.close(name)
        wire.describe(b"trim_bad_type", "SELECT trim_scale($1) AS v", 1700, (25,), state="42883")

        wire.command(f"CREATE DOMAIN {schema}.price AS numeric(10,4) CHECK (VALUE >= 0)", "CREATE DOMAIN")
        for mode in MODES:
            wire.query(mode, f"SELECT trim_scale(12.3000::{schema}.price) AS v", ("12.3",), 1700)
        wire.command(f"CREATE FUNCTION {schema}.trim_scale(numeric) RETURNS numeric LANGUAGE SQL IMMUTABLE "
                     "AS $$ SELECT $1 + 100 $$", "CREATE FUNCTION")
        wire.command(f"CREATE FUNCTION {schema}.trim_scale(integer) RETURNS text LANGUAGE SQL IMMUTABLE "
                     "AS $$ SELECT 'overload'::text $$", "CREATE FUNCTION")
        wire.command(f"SET search_path TO {schema},pg_catalog", "SET", parameter_status=f"{schema}, pg_catalog")
        for mode in MODES:
            wire.query(mode, "SELECT trim_scale(1.200)::numeric AS v", ("101.200",), 1700)
            wire.query(mode, "SELECT pg_catalog.trim_scale(1.200) AS v", ("1.2",), 1700)
            wire.query(mode, "SELECT trim_scale(7) || '!' AS v", ("overload!",), 25)
            wire.query(mode, "SELECT trim_scale(7)+0.01 AS v", oid=1700, state="42883")
        wire.command("SET search_path TO pg_catalog,public", "SET", parameter_status="pg_catalog, public")

        wire.command(f"CREATE TABLE {defaults}(id int PRIMARY KEY,n numeric DEFAULT trim_scale(1200.340000))",
                     "CREATE TABLE")
        wire.command(f"INSERT INTO {defaults}(id) VALUES (1)", "INSERT 0 1")
        wire.query("simple", f"SELECT n::text AS v FROM {defaults} ORDER BY id", ("1200.34",), 25)
        wire.collect("begin pending write", lambda: review.client.simple_query(wire.sock, "BEGIN"),
                     lambda messages: messages == [(b"C", b"BEGIN\0"), (b"Z", b"T")], "BEGIN")
        wire.collect("pending row", lambda: review.client.simple_query(wire.sock,
                     f"INSERT INTO {defaults} VALUES (2,trim_scale(0.111000))"),
                     lambda messages: messages == [(b"C", b"INSERT 0 1\0"), (b"Z", b"T")], "INSERT 0 1")
        if review.server:
            runner.restart_ours_after_crash(review.server, review.client)
            wire.sock = review.sock = review.server["sock"]
        else:
            wire.command("ROLLBACK", "ROLLBACK")
        wire.query("binary", f"SELECT n::text AS v FROM {defaults} ORDER BY id", ("1200.34",), 25)
        wire.command(f"INSERT INTO {defaults}(id) VALUES (3)", "INSERT 0 1")
        wire.query("binary", f"SELECT n::text AS v FROM {defaults} ORDER BY id", ("1200.34", "1200.34"), 25)
        wire.command("DROP SCHEMA " + schema + " CASCADE", "DROP SCHEMA", notices=True)
        review.complete(271 if review.server else 272)
    finally:
        review.close()


if __name__ == "__main__":
    main()
