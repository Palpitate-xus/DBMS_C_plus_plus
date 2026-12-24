#!/usr/bin/env python3
"""Exercise binary array parameters against the PostgreSQL 18 wire format."""
from struct import pack

from array_binary_result_protocol_e2e_test import binary_array, examples
from compat.binary_copy import BinaryCopy
from compat.numeric_type_review import Review


def samples():
    for oid, element, _, values in examples():
        yield oid, element, values
    yield 1270, 1266, [pack("!qi", 1234567, 2700), None, pack("!qi", 86400000000, -7)]
    yield 1187, 1186, [pack("!qii", 333, 4, 5), None]
    yield 3221, 3220, [bytes(8), None, b"\xff" * 8]
    yield 3807, 3802, [b'\1[1, 2]', None]
    yield 1028, 26, [pack("!I", 55), None, pack("!I", 4294967295)]


def main():
    r = Review("ARRAY_BINARY_ROUNDTRIP")
    c = r.client
    sql = BinaryCopy(r, "tickets").command
    checks = 0

    def request(params, *, query="SELECT $1 AS a", output=None, state=None, ready=b"I",
                tag=b"SELECT 1", name=b"", reuse=False, binary=True):
        nonlocal checks
        message = b""
        if not reuse:
            parse = name + b"\0" + query.encode() + b"\0" + pack("!H", len(params))
            parse += b"".join(pack("!I", oid) for oid, _ in params)
            message = c.typed(b"P", parse)
        bind = b"\0" + name + b"\0" + pack("!HHH", 1, 1, len(params))
        for _, data in params:
            bind += pack("!i", -1 if data is None else len(data)) + (data or b"")
        bind += pack("!HH", 1, int(binary))
        r.sock.sendall(message + c.typed(b"B", bind) + c.typed(b"D", b"P\0") +
                       c.typed(b"E", bytes(5)) + c.typed(b"S", b""))
        reply = c.read_until_ready(r.sock)
        kinds = b"".join(k for k, _ in reply)
        context = (checks, query, [oid for oid, _ in params], kinds,
                   [v[:120] for k, v in reply if k == b"E"])
        assert kinds == (b"" if reuse else b"1") + (b"EZ" if state else b"2TDCZ"), context
        assert reply[-1] == (b"Z", ready), context
        if state:
            assert c.diagnostic_fields(reply[-2][1])[b"C"] == state.encode(), context
        else:
            if output is None:
                output = params
            fields = c.row_description_fields(reply)
            assert [(f[3], f[4], f[5], f[6]) for f in fields] == [
                (oid, -1, -1, int(binary)) for oid, _ in output], (context, fields)
            rows = c.data_row_values(reply)
            assert rows == [[v for _, v in output]], (context, str(rows)[:160])
            assert reply[-2] == (b"C", tag + b"\0"), context
        checks += 1

    try:
        sql("SET lc_monetary TO 'C'")
        sql("SET TIME ZONE 'UTC'")
        for oid, element, values in samples():
            first = next(v for v in values if v is not None)
            request([(oid, binary_array(element, []))])
            request([(oid, None)])
            request([(oid, binary_array(element, [first, None, first, first], [(2, 0), (2, -4)]))])
            request([(oid, binary_array(element, values))])
            # Truncation, trailing bytes and zero-length elements are legal
            # for some receivers. Verify both error precedence and valid bytes.
            for value, state in [(first[:-1], "08P01"), (first + b"\0", "22P03"), (b"", "08P01")]:
                if element == 17:
                    state = None
                elif element in (25, 1042, 1043):
                    state = "22021" if value.endswith(b"\0") else None
                elif element == 3802 and value:
                    state = "22021" if value.endswith(b"\0") else "22P02"
                request([(oid, binary_array(element, [value]))], state=state)
        assert checks == 245

        for oid, element, value, state in (
            (1270, 1266, pack("!q", -1), "22008"),
            (1270, 1266, pack("!qi", 0, 57600) + b"x", "22009"),
            (1270, 1266, pack("!qi", 0, -57600), "22009"),
            (1183, 1083, pack("!q", 86400000001) + b"x", "22008"),
            (1563, 1562, pack("!i", -1), "22P03"),
            (1041, 869, b"\x09", "22P03"),
            (651, 650, b"\x02\x18\x01\x04\xc0\x00\x02\x01", "22P03"),
            (3807, 3802, b"\2{}", "XX000"),
            (1231, 1700, pack("!hhHHH", 1, 0, 0, 0, 10000), "22P03"),
        ):
            request([(oid, binary_array(element, [None, value]))], state=state)

        # Unused bits in a partial byte are cleared. Nonzero boolean bytes
        # become true. Both requests have canonical output distinct from input.
        request([(1563, binary_array(1562, [pack("!i", 3) + b"\xbf"]))],
                output=[(1563, binary_array(1562, [pack("!i", 3) + b"\xa0"]))])
        request([(1000, binary_array(16, [b"\x7f"]))], output=[(1000, binary_array(16, [b"\1"]))])
        slot = binary_array(1266, [pack("!qi", 45296123456, -19800), None], [(2, -1)])
        request([(1270, slot)], binary=False, output=[(1270, b"[-1:0]={12:34:56.123456+05:30,NULL}")])
        # Reuse one named statement through several Bind attempts and rollback.
        sql("CREATE TABLE tickets(id int PRIMARY KEY, slots timetz[], payload bytea[])")
        parts = binary_array(17, [b"\0\xff", None, b""])
        values = [(1270, slot), (1001, parts)]
        insert = "INSERT INTO tickets VALUES (1,$1,$2) RETURNING slots,payload"
        sql("BEGIN", ready=b"T")
        sql("SAVEPOINT retry", ready=b"T")
        request([(1270, slot), (1001, binary_array(23, []))], query=insert,
                name=b"reserve", state="42804", ready=b"E")
        sql("ROLLBACK TO retry", ready=b"T")
        request(values, name=b"reserve", reuse=True, tag=b"INSERT 0 1", ready=b"T")
        sql("COMMIT")
        read = "SELECT slots,payload FROM tickets WHERE id=1"
        request([], query=read, output=values)
        sql("BEGIN", ready=b"T")
        empty = [(1270, binary_array(1266, []))]
        request(empty, query="UPDATE tickets SET slots=$1 WHERE id=1 RETURNING slots",
                tag=b"UPDATE 1", ready=b"T")
        if r.server:
            r.runner.restart_ours_after_crash(r.server, c)
            r.sock = r.server["sock"]
        else:
            sql("ROLLBACK")
        request([], query=read, output=values)
        if r.server:
            # Each parameter fits by itself. Together the bit strings expand
            # beyond the local message budget before entering SQL execution.
            bits = pack("!i", 1 << 24) + bytes(1 << 21)
            request([(1563, binary_array(1562, [bits]))] * 2,
                    query="SELECT $1 AS a, $2 AS b", state="54000")
            request(values[:1])
        print(f"Binary array parameter checks passed: {checks}")
    finally:
        r.close()


if __name__ == "__main__":
    main()
