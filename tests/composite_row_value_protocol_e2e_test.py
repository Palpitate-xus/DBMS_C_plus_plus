#!/usr/bin/env python3
"""Named ROW coercion, real field bytes, and SQL routine value ownership."""
import socket
import struct
import sys
import uuid

from compat import pg_diff_runner as runner


def main():
    client = runner.load_protocol_client()
    schema = "row_value_" + uuid.uuid4().hex[:12]
    reference = "--reference18" in sys.argv
    server = None
    created = False
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server["sock"]

    def simple(sql, tag=None, error=None, ready=b"I"):
        packets = client.simple_query(sock, sql.replace("example_row", schema))
        rows, state, _, _, actual_tag, oids = runner.decode_wire_result(packets, include_types=True)
        assert (state, packets[-1]) == (error, (b"Z", ready)), (sql, packets)
        if tag is not None:
            assert actual_tag == tag, (sql, actual_tag, rows)
        return rows, oids

    def value(sql, oid, expected, binary=None):
        rows, oids = simple(sql, "SELECT 1")
        assert rows == [[expected]] and oids == [oid], (sql, rows, oids)
        if binary is None:
            return
        send = client.typed
        request = (send(b"P", b"\0" + sql.replace("example_row", schema).encode() + b"\0\0\0")
                   + send(b"D", b"S\0")
                   + send(b"B", b"\0\0" + struct.pack("!HHHH", 0, 0, 1, 1))
                   + send(b"D", b"P\0") + send(b"E", b"\0" + struct.pack("!I", 0))
                   + send(b"S", b""))
        sock.sendall(request)
        packets = client.read_until_ready(sock)
        assert [kind for kind, _ in packets] == [b"1", b"t", b"T", b"2", b"T", b"D", b"C", b"Z"], (sql, packets)
        assert packets[1][1] == b"\0\0", (sql, packets)
        for index, expected_format in ((2, 0), (4, 1)):
            description = packets[index][1]
            assert description[:2] == b"\0\1", (sql, description)
            name_end = description.index(b"\0", 2)
            assert struct.unpack("!IhIhiH", description[name_end + 1:]) == (0, 0, oid, -1, -1, expected_format), (sql, description)
        data = packets[5][1]
        assert data == struct.pack("!Hi", 1, len(binary)) + binary, (sql, data.hex(), binary.hex())
        assert packets[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")], (sql, packets)

    def record(*fields):
        return struct.pack("!i", len(fields)) + b"".join(
            struct.pack("!Ii", oid, -1 if data is None else len(data)) + (data or b"") for oid, data in fields)

    def int4(value):
        return struct.pack("!i", value)

    def type_oid(name):
        rows, _ = simple(f"SELECT 'example_row.{name}'::regtype::oid")
        return int(rows[0][0])

    try:
        simple("CREATE SCHEMA example_row", "CREATE SCHEMA")
        created = True
        simple("CREATE TYPE example_row.pair AS (n int, label varchar(4))", "CREATE TYPE")
        simple("CREATE TYPE example_row.wrapper AS (payload example_row.pair, live boolean)", "CREATE TYPE")
        simple("CREATE TYPE example_row.lookalike AS (n int, label varchar(4))", "CREATE TYPE")
        simple("CREATE TYPE example_row.with_drop AS (n int, obsolete text, label text)", "CREATE TYPE")
        simple("ALTER TYPE example_row.with_drop DROP ATTRIBUTE obsolete", "ALTER TYPE")
        pair = type_oid("pair")
        wrapper = type_oid("wrapper")
        with_drop = type_oid("with_drop")
        basic = record((23, int4(7)), (1043, b"abcd"))
        value("SELECT ROW(7,'abcdef')::example_row.pair", pair, "(7,abcd)", basic)
        value("SELECT CAST(ROW(7,NULL) AS example_row.pair)", pair, "(7,)", record((23, int4(7)), (1043, None)))
        value("SELECT ROW(NULL,'')::example_row.pair", pair, '(,"")', record((23, None), (1043, b"")))
        value("SELECT ROW(ROW(7,'abcdef'),true)::example_row.wrapper", wrapper, '("(7,abcd)",t)',
              record((pair, basic), (16, b"\x01")))
        value("SELECT ROW(8,'kept')::example_row.with_drop", with_drop, "(8,kept)", record((23, int4(8)), (25, b"kept")))
        value("SELECT ROW(7,'a\"b')::example_row.pair", pair, '(7,"a""b")', record((23, int4(7)), (1043, b'a"b')))
        simple("SELECT ROW(1)::example_row.pair", error="42846")
        simple("SELECT ROW(ROW(1),'bad')::example_row.pair", error="42846")
        simple("SELECT CASE WHEN true THEN NULL::example_row.pair ELSE ROW(1,'two',3)::example_row.pair END", error="42846")

        simple("CREATE TABLE example_row.inputs(n integer, label text)", "CREATE TABLE")
        simple("INSERT INTO example_row.inputs VALUES (2,'longer'),(1,'a'),(3,NULL)", "INSERT 0 3")
        assert simple("SELECT ROW(n,label)::example_row.pair FROM example_row.inputs ORDER BY n", "SELECT 3") == (
            [["(1,a)"], ["(2,long)"], ["(3,)"]], [pair])

        simple("BEGIN", "BEGIN", ready=b"T")
        simple("SAVEPOINT before_shape", "SAVEPOINT", ready=b"T")
        simple("ALTER TYPE example_row.with_drop ADD ATTRIBUTE extra integer", "ALTER TYPE", ready=b"T")
        assert simple("SELECT ROW(8,'kept',9)::example_row.with_drop", "SELECT 1", ready=b"T") == (
            [["(8,kept,9)"]], [with_drop])
        simple("ROLLBACK TO SAVEPOINT before_shape", "ROLLBACK", ready=b"T")
        simple("COMMIT", "COMMIT")
        value("SELECT ROW(8,'kept')::example_row.with_drop", with_drop, "(8,kept)", record((23, int4(8)), (25, b"kept")))

        simple("CREATE SEQUENCE example_row.once", "CREATE SEQUENCE")
        volatile_row = "SELECT ROW(nextval('example_row.once'),'t')::example_row.pair"
        sock.sendall(client.typed(b"P", b"\0" + volatile_row.replace("example_row", schema).encode() + b"\0\0\0")
                     + client.typed(b"D", b"S\0") + client.typed(b"S", b""))
        description = client.read_until_ready(sock)
        assert [kind for kind, _ in description] == [b"1", b"t", b"T", b"Z"], description
        value("SELECT ROW(nextval('example_row.once'),'t')::example_row.pair", pair, "(1,t)")
        value("SELECT nextval('example_row.once')", 20, "2")

        simple("CREATE FUNCTION example_row.pass(p example_row.pair) RETURNS example_row.pair "
               "LANGUAGE SQL IMMUTABLE STRICT AS $$SELECT p$$", "CREATE FUNCTION")
        simple("CREATE FUNCTION example_row.maker(n integer, s text) RETURNS example_row.pair "
               "LANGUAGE SQL IMMUTABLE AS $$SELECT ROW(n,s)::example_row.pair$$", "CREATE FUNCTION")
        simple("CREATE FUNCTION example_row.pl_maker(n integer, s text) RETURNS example_row.pair "
               "LANGUAGE plpgsql IMMUTABLE AS $$BEGIN RETURN ROW(n,s)::example_row.pair; END;$$", "CREATE FUNCTION")
        value("SELECT example_row.pass(ROW(7,'abcdef')::example_row.pair)", pair, "(7,abcd)", basic)
        value("SELECT example_row.pass(ROW(NULL,'')::example_row.pair)", pair, '(,"")',
              record((23, None), (1043, b"")))
        value("SELECT example_row.maker(7,'abcdef')", pair, "(7,abcd)", basic)
        value("SELECT example_row.pl_maker(7,'abcdef')", pair, "(7,abcd)", basic)
        value("SELECT example_row.pass(NULL::example_row.pair)", pair, None)
        simple("SELECT example_row.pass(ROW(7,'abc')::example_row.lookalike)", error="42883")

        if server:
            pid = server["process"].pid
            runner.restart_ours_after_crash(server, client)
            sock = server["sock"]
            assert server["process"].pid != pid and type_oid("pair") == pair
            value("SELECT example_row.pass(ROW(7,'abcdef')::example_row.pair)", pair, "(7,abcd)", basic)
            value("SELECT example_row.maker(7,'abcdef')", pair, "(7,abcd)", basic)
            value("SELECT example_row.pl_maker(7,'abcdef')", pair, "(7,abcd)", basic)
            assert simple("SELECT ROW(n,label)::example_row.pair FROM example_row.inputs ORDER BY n", "SELECT 3") == (
                [["(1,a)"], ["(2,long)"], ["(3,)"]], [pair])

        simple("DROP SCHEMA example_row CASCADE", "DROP SCHEMA")
        created = False
        print("Named ROW fields, exact binary record bytes and SQL function round trips verified")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            if created:
                simple("DROP SCHEMA IF EXISTS example_row CASCADE", "DROP SCHEMA")
            sock.close()


if __name__ == "__main__":
    main()
