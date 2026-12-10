#!/usr/bin/env python3
"""Expand a composite value where VALUES or ROW accepts an expression list."""
import socket
import struct
import sys
import uuid

from compat import pg_diff_runner as runner


def main():
    client = runner.load_protocol_client()
    schema = "list_expansion_" + uuid.uuid4().hex[:10]
    server = None
    created = False
    if "--reference18" in sys.argv:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server["sock"]

    def sql_text(sql):
        return sql.replace("list_fixture", schema)

    send = client.typed

    def simple(sql, tag=None, error=None, ready=b"I"):
        packets = client.simple_query(sock, sql_text(sql))
        rows, state, _, names, actual, oids = runner.decode_wire_result(packets, include_types=True)
        assert (state, packets[-1]) == (error, (b"Z", ready)), (sql, packets)
        if tag is not None:
            assert actual == tag, (sql, actual, packets)
        return rows, names, oids, packets

    def descriptor(payload, fields, fmt):
        assert payload[:2] == struct.pack("!H", len(fields)), (fields, payload)
        offset = 2
        for name, oid, size, modifier in fields:
            end = payload.index(b"\0", offset)
            assert payload[offset:end].decode() == name, (fields, payload)
            offset = end + 1
            assert struct.unpack_from("!IhIhiH", payload, offset) == (0, 0, oid, size, modifier, fmt), (fields, payload)
            offset += 18
        assert offset == len(payload), (fields, payload)

    def parse(sql, args=()):
        types = struct.pack("!H", len(args)) + b"".join(struct.pack("!I", oid) for oid, _ in args)
        return send(b"P", b"\0" + sql_text(sql).encode() + b"\0" + types), types

    def query(sql, fields, expected, binary, args=()):
        if not args:
            rows, names, oids, packets = simple(sql, f"SELECT {len(expected)}")
            assert (rows, names, oids) == (expected, [f[0] for f in fields], [f[1] for f in fields]), (sql, packets)
            descriptor(packets[0][1], fields, 0)
        head, types = parse(sql, args)
        values = b"".join(struct.pack("!i", len(value)) + value for _, value in args)
        request = (head + send(b"D", b"S\0")
                   + send(b"B", b"\0\0" + struct.pack("!HH", 0, len(args)) + values + struct.pack("!HH", 1, 1))
                   + send(b"D", b"P\0") + send(b"E", b"\0\0\0\0\0") + send(b"S", b""))
        sock.sendall(request)
        packets = client.read_until_ready(sock)
        kinds = [kind for kind, _ in packets]
        assert kinds == [b"1", b"t", b"T", b"2", b"T"] + [b"D"] * len(binary) + [b"C", b"Z"], (sql, packets)
        assert packets[1][1] == types, (sql, packets)
        descriptor(packets[2][1], fields, 0)
        descriptor(packets[4][1], fields, 1)
        for (_, payload), row in zip(packets[5:-2], binary):
            assert len(row) == len(fields)
            wire = struct.pack("!H", len(row)) + b"".join(field_bytes(cell) for cell in row)
            assert payload == wire, (sql, payload.hex(), wire.hex())
        assert packets[-2:] == [(b"C", f"SELECT {len(binary)}\0".encode()), (b"Z", b"I")], (sql, packets)

    def field_bytes(cell):
        return struct.pack("!i", -1 if cell is None else len(cell)) + (cell or b"")

    def int4(value):
        return struct.pack("!i", value)

    def record(*fields):
        return struct.pack("!i", len(fields)) + b"".join(struct.pack("!I", oid) + field_bytes(cell) for oid, cell in fields)

    def parse_error(sql, state):
        head, _ = parse(sql)
        sock.sendall(head + send(b"S", b""))
        packets = client.read_until_ready(sock)
        assert [kind for kind, _ in packets] == [b"E", b"Z"], (sql, packets)
        assert runner.decode_wire_result(packets)[1] == state and packets[-1] == (b"Z", b"I"), (sql, packets)

    item = "list_fixture.item"
    as_int = ("column1", 23, 4, -1)
    as_label = ("column2", 1043, -1, 8)
    unnamed = [("row", 2249, -1, -1)]
    try:
        simple("CREATE SCHEMA list_fixture", "CREATE SCHEMA")
        created = True
        simple(f"CREATE TYPE {item} AS (id integer, obsolete integer, label varchar(4))", "CREATE TYPE")
        simple(f"ALTER TYPE {item} DROP ATTRIBUTE obsolete", "ALTER TYPE")
        identity = f"SELECT '{item}'::regtype::oid"
        item_oid = int(simple(identity, "SELECT 1")[0][0][0])
        typed = [("row", item_oid, -1, -1)]

        query("VALUES ((ROW(1,2)).*), (3,4)", [as_int, ("column2", 23, 4, -1)],
              [["1", "2"], ["3", "4"]], [[int4(1), int4(2)], [int4(3), int4(4)]])
        query("VALUES (1), ((ROW()).*,2)", [as_int], [["1"], ["2"]], [[int4(1)], [int4(2)]])
        query("VALUES ((ROW()).*), ((ROW()).*)", [], [[], []], [[], []])
        query(f"VALUES ((ROW(7,'longer')::{item}).*), ((NULL::{item}).*) ORDER BY 1 NULLS LAST",
              [as_int, as_label], [["7", "long"], [None, None]], [[int4(7), b"long"], [None, None]])
        query(f"VALUES ((ROW($1,'label')::{item}).*)", [as_int, as_label], [["8", "labe"]],
              [[int4(8), b"labe"]], ((23, b"8"),))
        rows, names, oids, _ = simple("VALUES ((ROW(1)).*), (2.25)", "SELECT 2")
        assert (rows, names, oids) == ([["1"], ["2.25"]], ["column1"], [1700]), (rows, names, oids)
        subquery = "SELECT s.y,s.x FROM (VALUES ((ROW(9,10)).*), (3,4)) AS s(x,y) ORDER BY s.x"
        assert simple(subquery, "SELECT 2")[:3] == ([["4", "3"], ["10", "9"]], ["y", "x"], [23, 23])
        mismatch = "VALUES (1,2), ((ROW(3)).*)"
        simple(mismatch, error="42601")
        parse_error(mismatch, "42601")
        simple("VALUES ((1).*)", error="42809")
        first_error = "VALUES ((1).*), (2), (3,4)"
        simple(first_error, error="42809")
        parse_error(first_error, "42809")
        simple("VALUES ((ROW(1,2)).*), (2), ((1).*)", error="42601")
        simple("VALUES ((ROW(1,'unknown')).*)", error="XX000")

        query("SELECT ROW((ROW(5,6)).*,7)", unnamed, [["(5,6,7)"]],
              [[record((23, int4(5)), (23, int4(6)), (23, int4(7)))]])
        assert simple("SELECT ROW((ROW(5,'z')).*,7)", "SELECT 1")[0] == [["(5,z,7)"]]
        query("SELECT (ROW((ROW(5,6)).*,7)).f3", [("f3", 23, 4, -1)], [["7"]], [[int4(7)]])
        for cast in (f"ROW((ROW(7,'abcdef'::text)).*)::{item}", f"CAST(ROW((ROW(7,'abcdef'::text)).*) AS {item})"):
            query("SELECT " + cast, typed, [["(7,abcd)"]], [[record((23, int4(7)), (1043, b"abcd"))]])
        query(f"SELECT ROW((ROW(7,'abcdef')::{item}).*)::{item}", typed, [["(7,abcd)"]],
              [[record((23, int4(7)), (1043, b"abcd"))]])
        query(f"SELECT ROW((ROW(7,'abcdef'::varchar(8))).*)::{item}", typed, [["(7,abcd)"]],
              [[record((23, int4(7)), (1043, b"abcd"))]])
        simple(f"SELECT ROW((ROW(1)).*)::{item}", error="42846")
        simple(f"SELECT ROW((ROW('8','x')).*)::{item}", error="XX000")
        simple(f"SELECT ROW((ROW('bad'::text,'x')).*)::{item}", error="22P02")
        query(f"SELECT ROW((ROW(7,'abc')).*)::{item}", typed,
              [["(7,abc)"]], [[record((23, int4(7)), (1043, b"abc"))]])
        simple("SELECT pg_typeof((ROW(1,2)).*)", error="0A000")

        simple(f"CREATE FUNCTION list_fixture.pass_item(p {item}) RETURNS {item} LANGUAGE SQL "
               "IMMUTABLE STRICT AS $$SELECT p$$", "CREATE FUNCTION")
        query(f"SELECT ROW((list_fixture.pass_item(ROW($1,'note')::{item})).*)::{item}", typed,
              [["(8,note)"]], [[record((23, int4(8)), (1043, b"note"))]], ((23, b"8"),))
        simple("CREATE SEQUENCE list_fixture.calls", "CREATE SEQUENCE")
        stmt = "VALUES ((ROW(nextval('list_fixture.calls'),nextval('list_fixture.calls'))).*)"
        request, _ = parse(stmt)
        sock.sendall(request + send(b"D", b"S\0") + send(b"S", b""))
        packets = client.read_until_ready(sock)
        assert [kind for kind, _ in packets] == [b"1", b"t", b"T", b"Z"], packets
        descriptor(packets[2][1], [("column1", 20, 8, -1), ("column2", 20, 8, -1)], 0)
        assert simple(stmt, "SELECT 1")[0] == [["1", "2"]]
        assert simple("SELECT ROW((ROW(nextval('list_fixture.calls'),nextval('list_fixture.calls'))).*)", "SELECT 1")[0] == [["(3,4)"]]
        assert simple("SELECT currval('list_fixture.calls')", "SELECT 1")[0] == [["4"]]

        shape = f"VALUES ((NULL::{item}).*)"
        simple("BEGIN", "BEGIN", ready=b"T")
        simple("SAVEPOINT before_shape", "SAVEPOINT", ready=b"T")
        simple(f"ALTER TYPE {item} ADD ATTRIBUTE extra integer", "ALTER TYPE", ready=b"T")
        assert simple(shape, "SELECT 1", ready=b"T")[:3] == ([[None, None, None]], ["column1", "column2", "column3"], [23, 1043, 23])
        simple("ROLLBACK TO SAVEPOINT before_shape", "ROLLBACK", ready=b"T")
        assert simple(shape, "SELECT 1", ready=b"T")[:3] == ([[None, None]], ["column1", "column2"], [23, 1043])
        simple("COMMIT", "COMMIT")
        simple(f"ALTER TYPE {item} ADD ATTRIBUTE extra integer", "ALTER TYPE")
        def check_shape():
            query(f"VALUES ((ROW(7,'note',9)::{item}).*)", [as_int, as_label, ("column3", 23, 4, -1)],
                  [["7", "note", "9"]], [[int4(7), b"note", int4(9)]])
        check_shape()
        if server:
            pid = server["process"].pid
            runner.restart_ours_after_crash(server, client)
            sock = server["sock"]
            assert server["process"].pid != pid and int(simple(identity, "SELECT 1")[0][0][0]) == item_oid
            check_shape()

        simple("DROP SCHEMA list_fixture CASCADE", "DROP SCHEMA")
        created = False
        print("VALUES and ROW expansion, changed widths and restart verified")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            if created:
                simple("DROP SCHEMA IF EXISTS list_fixture CASCADE", "DROP SCHEMA")
            sock.close()


if __name__ == "__main__":
    main()
