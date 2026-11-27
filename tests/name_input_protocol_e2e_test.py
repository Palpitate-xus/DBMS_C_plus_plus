#!/usr/bin/env python3
"""Check NAME text conversion and NAME/NAME[] binary parameter input."""

import struct

from array_binary_result_protocol_e2e_test import binary_array
from session_setting_functions_protocol_e2e_test import Wire, runner


NAME = 19
NAME_ARRAY = 1003


def bind_value(wire, sql, oid, value, input_format=1, result_format=1):
    bind = b"\0\0" + struct.pack("!HHHi", 1, input_format, 1, len(value)) + value
    bind += struct.pack("!HH", 1, result_format)
    return wire.exchange(wire.parse(sql, oids=(oid,)) + wire.packet(b"B", bind) +
                         wire.describe_portal() + wire.execute() + wire.packet(b"S"))


def name_input(wire):
    sql = "SELECT $1 AS v"
    for value, expected in ((b"", b""), (b"A ", b"A "), (b"x" * 63, b"x" * 63)):
        messages = bind_value(wire, sql, NAME, value)
        assert wire.client.data_row_values(messages) == [[expected]], messages
        assert wire.client.row_description_fields(messages)[0][3:] == (NAME, 64, -1, 1)
        assert messages[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")]
    messages = bind_value(wire, sql, NAME, ("x" * 62 + "界").encode(), input_format=0)
    assert wire.client.data_row_values(messages) == [[b"x" * 62]], messages
    for value, state in ((b"x" * 64, "42622"), (b"bad\0name", "22021"), (b"bad\xff", "22021")):
        messages = bind_value(wire, sql, NAME, value)
        wire.check(sql, messages, tag=None, state=state)
        assert [kind for kind, _ in messages] == [b"1", b"E", b"Z"]

    arr = binary_array(NAME, [b"A ", None, b""], [(3, -2)])
    messages = bind_value(wire, sql, NAME_ARRAY, arr)
    assert wire.client.data_row_values(messages) == [[arr]], messages
    assert wire.client.row_description_fields(messages)[0][3:] == (NAME_ARRAY, -1, -1, 1)
    messages = bind_value(wire, sql, NAME_ARRAY, binary_array(NAME, [b"x" * 64]))
    wire.check(sql, messages, tag=None, state="42622")

    wire.query("SELECT CAST(' A ' AS char(8))::name AS v", rows=[(" A",)], fields=[("v", NAME)])
    wire.query("SELECT ' A '::name AS v", rows=[(" A ",)], fields=[("v", NAME)])
    wire.query("SELECT true::name AS v", rows=[("t",)], fields=[("v", NAME)])
    wire.query("SELECT 12::name AS v", rows=[("12",)], fields=[("v", NAME)])
    wire.query("SELECT repeat('界',40)::name AS v", rows=[("界" * 21,)], fields=[("v", NAME)])
    wire.query("SELECT (repeat('x',62)||'界')::name AS v", rows=[("x" * 62,)], fields=[("v", NAME)])
    wire.query("SELECT ARRAY[repeat('x',64),NULL,'']::name[] AS v",
               rows=[("{" + "x" * 63 + ',NULL,""}',)], fields=[("v", NAME_ARRAY)])
    messages = bind_value(wire, sql, NAME_ARRAY,
                          ('[-2:-1]={"' + "x" * 64 + '",""}').encode(), input_format=0)
    expected = binary_array(NAME, [b"x" * 63, b""], [(2, -2)])
    assert wire.client.data_row_values(messages) == [[expected]], messages

    wire.query("SELECT NULL::name AS v", rows=[(None,)], fields=[("v", NAME)])
    wire.query("SELECT CAST('0/f'::pg_lsn AS name) AS v", rows=[("0/F",)], fields=[("v", NAME)])


if __name__ == "__main__":
    client = runner.load_protocol_client()
    server = runner.start_ours(client)
    try:
        name_input(Wire(client, server["sock"]))
    finally:
        runner.stop_ours(server)
    print("[NAME INPUT PROTOCOL E2E] passed")
