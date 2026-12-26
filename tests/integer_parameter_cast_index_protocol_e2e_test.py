#!/usr/bin/env python3
"""Rebind integer primary-key probes with postfix casts and inspect actual scans."""

import struct

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire, runner


def scan_counts(wire, table):
    rows, state, message, _, _ = runner.decode_wire_result(wire.send_statements("SELECT * FROM pg_stat_tables"))
    assert state is None, message
    row = next(row for row in rows if row[0] == table)
    return tuple(map(int, row[1:5]))


def assert_probe(wire, table, before, hit, label):
    after = scan_counts(wire, table)
    # A miss probes the index but must not visit a data row.
    delta = tuple(new - old for old, new in zip(before, after))
    assert delta == (0, 0, 1, int(hit)), (label, delta)


def prepare(wire, name, sql, oid):
    messages = wire.exchange(wire.parse(sql, name, (oid,)) + wire.packet(b"S"))
    assert messages == [(b"1", b""), (b"Z", b"I")], (sql, messages)


def execute(wire, name, parameter, fmt):
    return wire.exchange(wire.bind(name, arguments=(parameter,), input_formats=(fmt,), result_format=fmt) +
                         wire.describe_portal() + wire.execute() + wire.packet(b"S"))


def check_probe(wire, name, parameter, fmt, expected, table=None):
    before = scan_counts(wire, table) if table else None
    messages = execute(wire, name, parameter, fmt)
    label = name, parameter, fmt
    hit = expected is not None
    assert b"".join(kind for kind, _ in messages) == (b"2TDCZ" if hit else b"2TCZ"), (label, messages)
    field, = wire.client.row_description_fields(messages)
    assert field[0] == b"n" and field[1] > 0 and field[2:] == (2, 23, 4, -1, fmt), (label, field)
    rows = [[struct.pack("!i", expected) if fmt else str(expected).encode()]] if hit else []
    assert wire.client.data_row_values(messages) == rows, (label, messages)
    assert messages[-2:] == [(b"C", b"SELECT 1\0" if hit else b"SELECT 0\0"), (b"Z", b"I")], (label, messages)
    if before is not None:
        assert_probe(wire, table, before, hit, label)


def check_width(wire, local, keyword, typname, oid, encoding):
    table = "probe_" + typname
    limit = 1 << (8 * struct.calcsize(encoding) - 1)
    values = {-limit: 10, -5: 20, 0: 30, 1: 40, limit - 1: 50}
    wire.command(f"CREATE TABLE {table} (id {keyword} PRIMARY KEY,n integer)", "CREATE TABLE")
    tuples = ",".join(f"('{key}',{n})" for key, n in values.items())
    wire.command(f"INSERT INTO {table} VALUES {tuples}", "INSERT 0 5")
    # Plain literals have no CAST(...) wrapper from Bind. Verify the actual
    # execution path of the simple query, independent of EXPLAIN.
    for predicate, key in ((f"id=1::{keyword}", 1), (f"4::pg_catalog.{typname}=id", 4),
                           (f"id='{-limit}'::{keyword}::{keyword}", -limit)):
        sql = f"SELECT n FROM {table} WHERE {predicate}"
        before = scan_counts(wire, table) if local else None
        rows = [(str(values[key]),)] if key in values else []
        wire.query(sql, rows=rows, tag=f"SELECT {len(rows)}", fields=[("n", 23)])
        if local:
            assert_probe(wire, table, before, bool(rows), sql)
    for value, state in (("bad", "22P02"), (str(limit), "22003")):
        wire.query(f"SELECT n FROM {table} WHERE id='{value}'::{keyword}", state=state, tag=None)
    predicates = (f"id=$1::{keyword}", f'$1::"pg_catalog"."{typname}"=id', f"id=$1::{keyword}::{keyword}")
    for i, predicate in enumerate(predicates):
        name = f"{table}_{i}".encode()
        prepare(wire, name, f"SELECT n FROM {table} WHERE {predicate}", oid)
        for fmt in (0, 1):
            for key in (1, 4, -limit, None, 0, -5, limit - 1, 1):
                parameter = None if key is None else struct.pack(encoding, key) if fmt else str(key).encode()
                check_probe(wire, name, parameter, fmt, values.get(key), table if local and key is not None else None)


def check_domain(wire):
    wire.command("CREATE SCHEMA probe_shadow", "CREATE SCHEMA")
    wire.command("CREATE DOMAIN probe_shadow.int4 AS integer CHECK (VALUE < 0)", "CREATE DOMAIN")
    wire.command("SET search_path=probe_shadow,public,pg_catalog", "SET")
    wire.query("SELECT n FROM probe_int4 WHERE id=1::int4", state="23514", tag=None)
    wire.query("SELECT n FROM probe_int4 WHERE id=1::integer", rows=[("40",)], fields=[("n", 23)])
    sql = "SELECT n FROM probe_int4 WHERE id=$1::"
    prepare(wire, b"domain", sql + "int4", 23)
    messages = execute(wire, b"domain", b"1", 0)
    wire.check("domain rejects a matching key", messages, state="23514", tag=None)
    check_probe(wire, b"domain", b"-5", 0, 20)
    prepare(wire, b"builtin", sql + "pg_catalog.int4", 23)
    check_probe(wire, b"builtin", b"1", 0, 40)


def main():
    review = Review("integer_parameter_cast_index")
    try:
        wire = Wire(review.client, review.sock)
        for family in (("smallint", "int2", 21, "!h"), ("integer", "int4", 23, "!i"), ("bigint", "int8", 20, "!q")):
            check_width(wire, bool(review.server), *family)
        check_domain(wire)
    finally:
        review.close()


if __name__ == "__main__":
    main()
