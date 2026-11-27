#!/usr/bin/env python3
"""Compare builtin range arrays with their subtype and boundary ordering."""

from datetime import datetime
import struct

from array_binary_result_protocol_e2e_test import binary_array, numeric
from session_setting_functions_protocol_e2e_test import Wire, runner


def array_text(values):
    return "{" + ",".join(
        "NULL" if value is None else "empty" if value == "empty"
        else '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'
        for value in values
    ) + "}"


def range_bytes(flags, *bounds):
    return bytes([flags]) + b"".join(struct.pack("!i", len(bound)) + bound for bound in bounds)


def timestamp_bytes(text):
    difference = datetime.fromisoformat(text) - datetime(2000, 1, 1)
    micros = (difference.days * 86400 + difference.seconds) * 1000000 + difference.microseconds
    return struct.pack("!q", micros)


def numeric_infinity(text):
    return numeric(text)[:-2] + struct.pack("!h", 32)


def binary_bind(wire, data):
    return wire.packet(b"B", b"\0\0" + struct.pack("!HHHi", 1, 1, 1, len(data)) +
                       data + struct.pack("!HH", 1, 1))


def range_controls(wire):
    def int4(n):
        return struct.pack("!i", n)

    def int8(n):
        return struct.pack("!q", n)
    samples = (
        ("int4range", 3904, 3905, [
            ("empty", range_bytes(1)),
            ("(,2)", range_bytes(8, int4(2))),
            ("[2,6)", range_bytes(2, int4(2), int4(6))),
            ("[2,)", range_bytes(18, int4(2))),
            ("[10,12)", range_bytes(2, int4(10), int4(12))),
        ]),
        ("int8range", 3926, 3927, [
            ("[-9223372036854775808,-9223372036854775807)", range_bytes(2, int8(-2**63), int8(-2**63+1))),
            ("[2147483647,2147483649)", range_bytes(2, int8(2147483647), int8(2147483649))),
        ]),
        ("numrange", 3906, 3907, [
            ("(,)", range_bytes(24)),
            ("[-Infinity,Infinity]", range_bytes(6, numeric_infinity("-Infinity"), numeric_infinity("Infinity"))),
            ("[1,3)", range_bytes(2, numeric("1"), numeric("3"))),
            ("[1,3]", range_bytes(6, numeric("1"), numeric("3"))),
            ("(1,3)", range_bytes(0, numeric("1"), numeric("3"))),
            ("(1,3]", range_bytes(4, numeric("1"), numeric("3"))),
            ("[NaN,NaN]", range_bytes(6, numeric("NaN"), numeric("NaN"))),
        ]),
        ("daterange", 3912, 3913, [
            ("(,2000-01-03)", range_bytes(8, int4(2))),
            ("[-infinity,2000-01-02)", range_bytes(2, int4(-2**31), int4(1))),
            ("[2000-01-01,infinity]", range_bytes(6, int4(0), int4(2**31-1))),
            ("[2000-01-01,)", range_bytes(18, int4(0))),
        ]),
        ("tsrange", 3908, 3909, [
            ('(,"2000-01-01 00:00:01")', range_bytes(8, timestamp_bytes("2000-01-01 00:00:01"))),
            ('["1999-12-31 23:59:59.999999",infinity)', range_bytes(2, int8(-1), int8(2**63-1))),
            ('["2000-01-01 00:00:00.001",infinity)', range_bytes(2, int8(1000), int8(2**63-1))),
        ]),
        ("tstzrange", 3910, 3911, [
            ('(,"2000-01-01 01:00:00+00")', range_bytes(8, timestamp_bytes("2000-01-01 01:00:00"))),
            ('["2000-01-01 02:00:00.001+00",infinity)', range_bytes(2, int8(7200001000), int8(2**63-1))),
        ]),
    )
    for name, oid, array_oid, ordered in samples:
        texts, cells = zip(*ordered)
        size = len(cells) + 1
        lower = -2
        prefix = f"[{lower}:{lower + size - 1}]="
        input_text = prefix + array_text([None, *reversed(texts)])
        wire.query(f"SELECT array_sort('{input_text}'::{name}[]) AS v",
                   rows=[(prefix + array_text([*texts, None]),)], fields=[("v", array_oid)])

        data = binary_array(oid, [None, *reversed(cells)], [(size, lower)])
        bind = binary_bind(wire, data)
        sql = "SELECT array_sort($1,descending=>true,nulls_first=>false) AS v"
        messages = wire.exchange(wire.parse(sql, oids=(array_oid,)) + bind + wire.describe_portal() +
                                 wire.execute() + wire.packet(b"S"))
        assert wire.client.data_row_values(messages) == [
            [binary_array(oid, [*reversed(cells), None], [(size, lower)])]
        ], (name, messages)
        assert wire.client.row_description_fields(messages)[0][3:] == (array_oid, -1, -1, 1)
        assert messages[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")]

        messages = wire.exchange(wire.parse("SELECT $1 AS v", oids=(oid,)) +
                                 binary_bind(wire, cells[-1]) + wire.describe_portal() +
                                 wire.execute() + wire.packet(b"S"))
        assert wire.client.data_row_values(messages) == [[cells[-1]]], (name, messages)
        assert wire.client.row_description_fields(messages)[0][3:] == (oid, -1, -1, 1)
        assert messages[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")]

    data = binary_array(3904, [range_bytes(4, int4(1), int4(3)), range_bytes(1)])
    messages = wire.exchange(wire.parse("SELECT array_sort($1) AS v", oids=(3905,)) +
                             binary_bind(wire, data) + wire.describe_portal() +
                             wire.execute() + wire.packet(b"S"))
    assert wire.client.data_row_values(messages) == [
        [binary_array(3904, [range_bytes(1), range_bytes(2, int4(2), int4(4))])]
    ], messages

    wire.query("""SELECT array_sort('[0:1][-2:-1]={{"[10,12)",empty},{"[2,6)",NULL}}'::int4range[]) AS v""",
               rows=[('[0:1][-2:-1]={{"[2,6)",NULL},{"[10,12)",empty}}',)], fields=[("v", 3905)])
    wire.command("CREATE TEMP TABLE range_arrays(id int PRIMARY KEY,r int4range[])", "CREATE TABLE")
    wire.command("""INSERT INTO range_arrays VALUES (1,'{"[10,12)","[2,6)",empty}'),(2,'{}'),(3,NULL)""",
                 "INSERT 0 3")
    wire.query("SELECT array_sort(r) AS v FROM range_arrays ORDER BY id",
               rows=[('{empty,"[2,6)","[10,12)"}',), ("{}",), (None,)], fields=[("v", 3905)], tag="SELECT 3")
    wire.query("UPDATE range_arrays SET r=array_sort(r) WHERE id=1 RETURNING r AS v",
               rows=[('{empty,"[2,6)","[10,12)"}',)], fields=[("v", 3905)], tag="UPDATE 1")

    for state, bad in (
        ("08P01", b""),
        ("08P01", bytes([2]) + struct.pack("!i", 4) + b"\0\0"),
        ("08P01", b"\x01\0"),
    ):
        data = binary_array(3904, [bad])
        bind = binary_bind(wire, data)
        sql = "SELECT array_sort($1) AS v"
        messages = wire.exchange(wire.parse(sql, oids=(3905,)) + bind + wire.packet(b"S"))
        wire.check(sql, messages, state=state, tag=None)


if __name__ == "__main__":
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    try:
        range_controls(Wire(client, server["sock"]))
    finally:
        runner.stop_ours(server)
    print("[RANGE ARRAY SORT PROTOCOL E2E] passed")
