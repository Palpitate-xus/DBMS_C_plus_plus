#!/usr/bin/env python3
"""Read fields from real typed records through SQL and the client protocol."""
import socket
import struct
import sys
import uuid

from compat import pg_diff_runner as runner


def main():
    client = runner.load_protocol_client()
    schema = "field_value_" + uuid.uuid4().hex[:12]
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
        return sql.replace("field_fixture", schema)

    def simple(sql, tag=None, error=None, ready=b"I"):
        packets = client.simple_query(sock, sql_text(sql))
        rows, state, _, _, actual_tag, oids = runner.decode_wire_result(packets, include_types=True)
        assert (state, packets[-1]) == (error, (b"Z", ready)), (sql, packets)
        if tag is not None:
            assert actual_tag == tag, (sql, actual_tag, packets)
        return rows, oids, packets

    def descriptor(payload, expected):
        name, oid, size, mod, fmt = expected
        assert payload[:2] == b"\0\1", payload
        end = payload.index(b"\0", 2)
        assert payload[2:end].decode() == name, (expected, payload)
        assert struct.unpack("!IhIhiH", payload[end + 1:]) == (0, 0, oid, size, mod, fmt), (expected, payload)

    def parse_describe(sql):
        send = client.typed
        return send(b"P", b"\0" + sql_text(sql).encode() + b"\0\0\0") + send(b"D", b"S\0")

    def field(sql, name, oid, size, mod, text, binary):
        rows, oids, simple_packets = simple(sql, "SELECT 1")
        assert (rows, oids) == ([[text]], [oid]), (sql, rows, oids)
        assert [kind for kind, _ in simple_packets] == [b"T", b"D", b"C", b"Z"], (sql, simple_packets)
        descriptor(simple_packets[0][1], (name, oid, size, mod, 0))
        send = client.typed
        sock.sendall(parse_describe(sql)
                     + send(b"B", b"\0\0" + struct.pack("!HHHH", 0, 0, 1, 1))
                     + send(b"D", b"P\0") + send(b"E", b"\0" + struct.pack("!I", 0)) + send(b"S", b""))
        packets = client.read_until_ready(sock)
        assert [kind for kind, _ in packets] == [b"1", b"t", b"T", b"2", b"T", b"D", b"C", b"Z"], (sql, packets)
        assert packets[1][1] == b"\0\0" and packets[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")], packets
        descriptor(packets[2][1], (name, oid, size, mod, 0))
        descriptor(packets[4][1], (name, oid, size, mod, 1))
        wire = struct.pack("!Hi", 1, -1 if binary is None else len(binary)) + (binary or b"")
        assert packets[5][1] == wire, (sql, wire.hex(), packets)

    def int4(value):
        return struct.pack("!i", value)

    pair = "field_fixture.item"
    routine = "field_fixture.pass_item"
    identity = f"SELECT '{pair}'::regtype::oid"

    def check_renamed():
        field(f"SELECT ({routine}(ROW(8,'note',ARRAY[10])::{pair})).\"Item ID\"",
              "Item ID", 23, 4, -1, "8", int4(8))
        simple(f"SELECT (NULL::{pair}).n", error="42703")
        simple(f"SELECT (NULL::{pair}).obsolete", error="42703")

    try:
        simple("CREATE SCHEMA field_fixture", "CREATE SCHEMA")
        created = True
        simple(f'CREATE TYPE {pair} AS (n integer, obsolete text, "Label" varchar(4), items integer[])', "CREATE TYPE")
        simple(f"ALTER TYPE {pair} DROP ATTRIBUTE obsolete", "ALTER TYPE")
        simple(f'CREATE TYPE field_fixture.wrapper AS ("Item.Detail" {pair}, ready boolean)', "CREATE TYPE")
        simple(f"CREATE FUNCTION {routine}(p {pair}) RETURNS {pair} LANGUAGE SQL IMMUTABLE STRICT AS $$SELECT p$$",
               "CREATE FUNCTION")
        original_id = simple(identity, "SELECT 1")[0]
        field("SELECT (ROW(7,'typed'::text)).f2", "f2", 25, -1, -1, "typed", b"typed")
        field(f"SELECT (ROW(7,'abcdef',ARRAY[10,20])::{pair}).N", "n", 23, 4, -1, "7", int4(7))
        field(f'SELECT ({routine}(ROW(7,\'abcdef\',ARRAY[10,20])::{pair}))."Label"',
              "Label", 1043, -1, 8, "abcd", b"abcd")
        field(f'SELECT ({routine}(ROW(7,\'\',ARRAY[10])::{pair}))."Label"', "Label", 1043, -1, 8, "", b"")
        field(f'SELECT (ROW(7,NULL,ARRAY[10])::{pair})."Label"', "Label", 1043, -1, 8, None, None)
        field(f'SELECT ({routine}(NULL::{pair}))."Label"', "Label", 1043, -1, 8, None, None)
        field(f"SELECT ({routine}(ROW(7,'x',ARRAY[10,20])::{pair})).items",
              "items", 1007, -1, -1, "{10,20}", struct.pack("!9i", 1, 0, 23, 2, 1, 4, 10, 4, 20))
        field('SELECT (ROW(ROW(9,\'x\',ARRAY[1]),true)::field_fixture.wrapper)."Item.Detail".n',
              "n", 23, 4, -1, "9", int4(9))
        field('SELECT (NULL::field_fixture.wrapper)."Item.Detail".n', "n", 23, 4, -1, None, None)
        field(f"SELECT (ROW(7,'x',ARRAY[10,20])::{pair}).items[2]", "items", 23, 4, -1, "20", int4(20))
        field(f"SELECT (src.item).n FROM (SELECT ROW(7,'x',ARRAY[1])::{pair} AS item) AS src",
              "n", 23, 4, -1, "7", int4(7))
        simple(f"CREATE FUNCTION field_fixture.item_id(p {pair}) RETURNS integer LANGUAGE SQL "
               "IMMUTABLE STRICT AS $$SELECT (p).n$$", "CREATE FUNCTION")
        field(f"SELECT field_fixture.item_id(ROW(7,'x',ARRAY[1])::{pair})",
              "item_id", 23, 4, -1, "7", int4(7))
        simple(f"DROP FUNCTION field_fixture.item_id({pair})", "DROP FUNCTION")
        simple(f"SELECT (NULL::{pair}).label", error="42703")
        simple("SELECT (ROW(1,2)).f3", error="42703")
        simple("SELECT (1).n", error="42809")
        simple(f"SELECT {routine}(NULL::{pair}).n", error="42601")

        simple("CREATE TABLE field_fixture.inputs(n integer, label text)", "CREATE TABLE")
        simple("INSERT INTO field_fixture.inputs VALUES (2,'longer'),(1,'a'),(3,NULL)", "INSERT 0 3")
        result = simple(f'SELECT n,(ROW(n,label,ARRAY[n])::{pair})."Label" FROM field_fixture.inputs '
                        f"WHERE (ROW(n,label,ARRAY[n])::{pair}).n >= 2 ORDER BY n DESC", "SELECT 2")
        assert result[:2] == ([["3", None], ["2", "long"]], [23, 1043]), result

        simple("CREATE SEQUENCE field_fixture.calls", "CREATE SEQUENCE")
        once = f"SELECT (ROW(nextval('field_fixture.calls'),'x',ARRAY[1])::{pair}).n"
        sock.sendall(parse_describe(once) + client.typed(b"S", b""))
        packets = client.read_until_ready(sock)
        assert [kind for kind, _ in packets] == [b"1", b"t", b"T", b"Z"], packets
        descriptor(packets[2][1], ("n", 23, 4, -1, 0))
        assert simple(once, "SELECT 1")[:2] == ([["1"]], [23])
        assert simple("SELECT nextval('field_fixture.calls')", "SELECT 1")[:2] == ([["2"]], [20])

        simple("DROP TYPE field_fixture.wrapper", "DROP TYPE")
        simple("BEGIN", "BEGIN", ready=b"T")
        simple("SAVEPOINT rename_item", "SAVEPOINT", ready=b"T")
        simple(f'ALTER TYPE {pair} RENAME ATTRIBUTE n TO "Item ID"', "ALTER TYPE", ready=b"T")
        simple(f'ALTER TYPE {pair} ADD ATTRIBUTE "Extra Note" varchar(4)', "ALTER TYPE", ready=b"T")
        assert simple(f'SELECT (ROW(8,\'note\',ARRAY[1],\'added\')::{pair})."Extra Note"',
                      "SELECT 1", ready=b"T")[:2] == ([["adde"]], [1043])
        simple(f'ALTER TYPE {pair} DROP ATTRIBUTE "Extra Note"', "ALTER TYPE", ready=b"T")
        assert simple(f'SELECT (ROW(8,\'note\',ARRAY[1])::{pair})."Item ID"', "SELECT 1", ready=b"T")[:2] == ([["8"]], [23])
        simple("ROLLBACK TO SAVEPOINT rename_item", "ROLLBACK", ready=b"T")
        assert simple(f"SELECT (ROW(8,'note',ARRAY[1])::{pair}).n", "SELECT 1", ready=b"T")[:2] == ([["8"]], [23])
        simple("COMMIT", "COMMIT")
        simple(f'ALTER TYPE {pair} RENAME ATTRIBUTE n TO "Item ID"', "ALTER TYPE")
        check_renamed()
        if server:
            pid = server["process"].pid
            runner.restart_ours_after_crash(server, client)
            sock = server["sock"]
            assert server["process"].pid != pid and simple(identity, "SELECT 1")[0] == original_id
            check_renamed()

        simple("DROP SCHEMA field_fixture CASCADE", "DROP SCHEMA")
        created = False
        print("Composite fields, exact descriptors and binary values, once-only evaluation and renamed fields verified")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            if created:
                simple("DROP SCHEMA IF EXISTS field_fixture CASCADE", "DROP SCHEMA")
            sock.close()


if __name__ == "__main__":
    main()
