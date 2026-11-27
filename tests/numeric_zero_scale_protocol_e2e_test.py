#!/usr/bin/env python3
"""Zero magnitude must not erase numeric display scale."""

import importlib.util
from pathlib import Path
import struct

from session_setting_functions_protocol_e2e_test import Wire


def binary_numeric_controls(client, sock):
    wire = Wire(client, sock)

    def numeric(weight, scale, groups=(), sign=0):
        return struct.pack("!HhHH", len(groups), weight, sign, scale) + b"".join(
            struct.pack("!H", group) for group in groups)

    dense = numeric(0, 999, (1,) + (9999,) * 249 + (9990,))
    tiny = numeric(-250, 1000, (1,), 0x4000)
    sql = "SELECT $1 AS v"
    for raw, text, canonical in (
        (dense, "1." + "9" * 999, dense),
        (tiny, "-0." + "0" * 999 + "1", tiny),
        (numeric(-1, 1000, (5000,)), "0.5" + "0" * 999, numeric(-1, 1000, (5000,))),
        (numeric(-1, 2, (1299, 9999), 0x4000), "-0.12", numeric(-1, 2, (1200,), 0x4000)),
        (numeric(-32768, 3, (1,), 0x4000), "0.000", numeric(0, 3)),
        (numeric(280, 1, (0,) * 280 + (6, 7000)), "6.7", numeric(0, 1, (6, 7000))),
        (numeric(32767, 16383, (1,), 0xC000), "NaN", numeric(0, 0, sign=0xC000)),
        (numeric(0, 32, (1, 2), 0xD000), "Infinity", numeric(0, 32, sign=0xD000)),
        (numeric(0, 16384, sign=0xD000), None, None),
        (numeric(0, 32, (10000,), 0xD000), None, None),
        (numeric(-32768, 3, (10000,)), None, None),
    ):
        for result_format in (0, 1):
            bind = b"\0\0" + struct.pack("!HHHi", 1, 1, 1, len(raw)) + raw
            bind += struct.pack("!HH", 1, result_format)
            messages = wire.exchange(wire.parse(sql, oids=(1700,)) + wire.packet(b"B", bind) +
                                     wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            if text is None:
                wire.check(sql, messages, state="22P03", tag=None)
                assert [kind for kind, _ in messages] == [b"1", b"E", b"Z"], messages
            else:
                expected = canonical if result_format else text.encode()
                assert client.data_row_values(messages) == [[expected]], (result_format, text, messages)
                assert [kind for kind, _ in messages] == [b"1", b"2", b"T", b"D", b"C", b"Z"]
                assert client.row_description_fields(messages)[0][3:] == (1700, -1, -1, result_format)
                assert messages[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")]


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "numeric_zero_pgdiff", root / "tests" / "compat" / "pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    server = runner.start_ours(client)

    def query(sql):
        rows, state, message, _, _ = runner.decode_wire_result(
            client.simple_query(server["sock"], sql))
        assert state is None, (sql, state, message)
        return rows

    try:
        assert query("SELECT '-0.00'::numeric AS a,'0.000'::numeric AS b,-'0.000'::numeric AS c;") == [["0.00", "0.000", "0.000"]]
        assert query("SELECT '0.00'::numeric+'1.0'::numeric AS a,'0.00'::numeric*'1.0'::numeric AS b,'1.25'::numeric-'1.25'::numeric AS c;") == [["1.00", "0.000", "0.00"]]
        assert query("SELECT round('0.001'::numeric,2);") == [["0.00"]]
        query("CREATE TABLE numeric_zero_values(id INT,v NUMERIC);")
        query("INSERT INTO numeric_zero_values VALUES (1,-0.00),(2,0.000);")
        assert query("SELECT id,v FROM numeric_zero_values ORDER BY id;") == [["1", "0.00"], ["2", "0.000"]]
        assert query("SELECT count(DISTINCT v) FROM numeric_zero_values;") == [["1"]]
        assert query("SELECT 42;") == [["42"]]
        boundary_spec = importlib.util.spec_from_file_location(
            "numeric_zero_boundary", root / "tests/compat/numeric_zero_scale_boundary.py")
        boundary = importlib.util.module_from_spec(boundary_spec)
        boundary_spec.loader.exec_module(boundary)
        boundary.run(client, runner, server=server)
        binary_numeric_controls(client, server["sock"])
        print("[NUMERIC ZERO SCALE PROTOCOL E2E] passed")
    finally:
        runner.stop_ours(server)


if __name__ == "__main__":
    main()
