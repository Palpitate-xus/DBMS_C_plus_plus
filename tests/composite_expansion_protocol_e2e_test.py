#!/usr/bin/env python3
"""SELECT (expression).* expands actual field names, types and evaluation sites."""
import socket
import struct
import sys
import uuid

from compat import pg_diff_runner as runner


def main():
    client = runner.load_protocol_client()
    schema = "record_expansion_" + uuid.uuid4().hex[:10]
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
        return sql.replace("expand_fixture", schema)

    send = client.typed

    def simple(sql, tag=None, error=None, ready=b"I"):
        packets = client.simple_query(sock, sql_text(sql))
        rows, state, _, names, actual_tag, oids = runner.decode_wire_result(packets, include_types=True)
        assert (state, packets[-1]) == (error, (b"Z", ready)), (sql, packets)
        if tag is not None:
            assert actual_tag == tag, (sql, actual_tag, packets)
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

    def parse_describe(sql, args=()):
        types = struct.pack("!H", len(args)) + b"".join(struct.pack("!I", oid) for oid, _ in args)
        return send(b"P", b"\0" + sql_text(sql).encode() + b"\0" + types) + send(b"D", b"S\0"), types

    def expand(sql, fields, expected, binary, args=()):
        if not args:
            rows, names, oids, packets = simple(sql, f"SELECT {len(expected)}")
            assert (rows, names, oids) == (expected, [f[0] for f in fields], [f[1] for f in fields]), (sql, packets)
            descriptor(packets[0][1], fields, 0)
        parse, types = parse_describe(sql, args)
        values = b"".join(struct.pack("!i", len(value)) + value for _, value in args)
        request = (parse + send(b"B", b"\0\0" + struct.pack("!HH", 0, len(args)) + values + struct.pack("!HH", 1, 1))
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
            wire = struct.pack("!H", len(row)) + b"".join(
                struct.pack("!i", -1 if cell is None else len(cell)) + (cell or b"") for cell in row)
            assert payload == wire, (sql, payload.hex(), wire.hex())
        assert packets[-2:] == [(b"C", f"SELECT {len(binary)}\0".encode()), (b"Z", b"I")], (sql, packets)

    def int4(value):
        return struct.pack("!i", value)

    info = "expand_fixture.product_info"
    identity = f"SELECT '{info}'::regtype::oid"
    fields = [("id", 23, 4, -1), ("Stock Label", 1043, -1, 8)]

    try:
        simple("CREATE SCHEMA expand_fixture", "CREATE SCHEMA")
        created = True
        simple(f'CREATE TYPE {info} AS (id int, obsolete text, "Stock Label" varchar(4))', "CREATE TYPE")
        simple(f"ALTER TYPE {info} DROP ATTRIBUTE obsolete", "ALTER TYPE")
        type_id = simple(identity, "SELECT 1")[0]
        simple(f'CREATE TYPE expand_fixture.pack AS ("item.info" {info}, ready boolean)', "CREATE TYPE")
        simple(f"CREATE FUNCTION expand_fixture.pass_item(p {info}) RETURNS {info} LANGUAGE SQL "
               "IMMUTABLE STRICT AS $$SELECT p$$", "CREATE FUNCTION")

        expand(f"SELECT (ROW(7,'longer')::{info}).* AS ignored", fields, [["7", "long"]], [[int4(7), b"long"]])
        expand(f"SELECT (NULL::{info}).*", fields, [[None, None]], [[None, None]])
        expand(f"SELECT (ROW(NULL,'')::{info}).*", fields, [[None, ""]], [[None, b""]])
        expand('SELECT (ROW(ROW(9,\'x\'),true)::expand_fixture.pack)."item.info".*',
               fields, [["9", "x"]], [[int4(9), b"x"]])
        expand(f"SELECT (expand_fixture.pass_item(ROW(8,'abc')::{info})).*",
               fields, [["8", "abc"]], [[int4(8), b"abc"]])
        expand(f"SELECT (SELECT ROW(8,'abc')::{info}).*",
               fields, [["8", "abc"]], [[int4(8), b"abc"]])
        expand(f"SELECT (expand_fixture.pass_item(ROW($1,'abc')::{info})).*",
               fields, [["8", "abc"]], [[int4(8), b"abc"]], ((23, b"8"),))
        expand(f"SELECT 0 AS marker,(ROW(8,'a')::{info}).*,1 AS trailing",
               [("marker", 23, 4, -1), *fields, ("trailing", 23, 4, -1)],
               [["0", "8", "a", "1"]], [[int4(0), int4(8), b"a", int4(1)]])
        expand("SELECT (ROW(4,'text'::text)::record).*", [("f1", 23, 4, -1), ("f2", 25, -1, -1)],
               [["4", "text"]], [[int4(4), b"text"]])
        expand("SELECT (ROW(1,2)).* UNION ALL SELECT 3,4", [("f1", 23, 4, -1), ("f2", 23, 4, -1)],
               [["1", "2"], ["3", "4"]], [[int4(1), int4(2)], [int4(3), int4(4)]])
        expand("SELECT (ROW()).*", [], [[]], [[]])
        expand("SELECT (ROW()).*, 7 AS n", [("n", 23, 4, -1)], [["7"]], [[int4(7)]])
        simple("SELECT (1).*", error="42809")
        simple("SELECT (NULL::record).*", error="42809")
        simple("SELECT (ROW(1,2)).*.name", error="42601")
        simple("SELECT (ROW(1,2)).* + 1", error="0A000")
        simple("SELECT (ROW(1,'untyped')).*", error="XX000")
        simple("SELECT (ROW(1,2)).*,3 AS f2 ORDER BY f2", error="42702")

        simple("CREATE TABLE expand_fixture.inputs(n integer, label text)", "CREATE TABLE")
        simple("INSERT INTO expand_fixture.inputs VALUES (2,'zeta'),(1,'alpha'),(3,NULL)", "INSERT 0 3")
        ordered = f'SELECT (ROW(n,label)::{info}).* FROM expand_fixture.inputs ORDER BY "Stock Label" NULLS LAST'
        expected = [["1", "alph"], ["2", "zeta"], ["3", None]]
        expand(ordered, fields, expected, [[int4(1), b"alph"], [int4(2), b"zeta"], [int4(3), None]])
        rows, names, oids, _ = simple(f"SELECT (x.p).* FROM (SELECT ROW(n,label)::{info} AS p "
                                     "FROM expand_fixture.inputs) AS x ORDER BY 2 NULLS LAST", "SELECT 3")
        assert (rows, names, oids) == (expected, ["id", "Stock Label"], [23, 1043]), (rows, names, oids)

        simple("CREATE SEQUENCE expand_fixture.calls", "CREATE SEQUENCE")
        simple(f"CREATE FUNCTION expand_fixture.counted() RETURNS {info} LANGUAGE plpgsql VOLATILE AS $$"
               f"BEGIN RETURN ROW(nextval('expand_fixture.calls'),currval('expand_fixture.calls')::text)::{info}; END$$",
               "CREATE FUNCTION")
        count = "SELECT (expand_fixture.counted()).*"
        request, _ = parse_describe(count)
        sock.sendall(request + send(b"S", b""))
        packets = client.read_until_ready(sock)
        assert [kind for kind, _ in packets] == [b"1", b"t", b"T", b"Z"], packets
        descriptor(packets[2][1], fields, 0)
        assert simple(count, "SELECT 1")[0] == [["1", "2"]]
        assert simple("SELECT currval('expand_fixture.calls')", "SELECT 1")[0] == [["2"]]
        assert simple("SELECT (ROW(nextval('expand_fixture.calls'),nextval('expand_fixture.calls'))).*", "SELECT 1")[0] == [["3", "4"]]
        assert simple("SELECT currval('expand_fixture.calls')", "SELECT 1")[0] == [["4"]]

        simple("DROP TYPE expand_fixture.pack", "DROP TYPE")
        simple("BEGIN", "BEGIN", ready=b"T")
        simple("SAVEPOINT restore_names", "SAVEPOINT", ready=b"T")
        simple(f'ALTER TYPE {info} RENAME ATTRIBUTE "Stock Label" TO "Temporary Note"', "ALTER TYPE", ready=b"T")
        renamed = simple(f"SELECT (ROW(8,'abc')::{info}).*", "SELECT 1", ready=b"T")
        assert renamed[:3] == ([["8", "abc"]], ["id", "Temporary Note"], [23, 1043]), renamed
        simple("ROLLBACK TO SAVEPOINT restore_names", "ROLLBACK", ready=b"T")
        restored = simple(f"SELECT (ROW(8,'abc')::{info}).*", "SELECT 1", ready=b"T")
        assert restored[:3] == ([["8", "abc"]], ["id", "Stock Label"], [23, 1043]), restored
        simple("COMMIT", "COMMIT")
        simple(f'ALTER TYPE {info} RENAME ATTRIBUTE "Stock Label" TO "Stock Note"', "ALTER TYPE")
        updated = [("id", 23, 4, -1), ("Stock Note", 1043, -1, 8)]
        expand(f"SELECT (expand_fixture.pass_item(ROW(8,'abc')::{info})).*",
               updated, [["8", "abc"]], [[int4(8), b"abc"]])
        if server:
            pid = server["process"].pid
            runner.restart_ours_after_crash(server, client)
            sock = server["sock"]
            assert server["process"].pid != pid and simple(identity, "SELECT 1")[0] == type_id
            expand(f"SELECT (expand_fixture.pass_item(ROW(8,'abc')::{info})).*",
                   updated, [["8", "abc"]], [[int4(8), b"abc"]])
        simple('CREATE TYPE expand_fixture.literal_star AS ("*" int, label varchar(4))', "CREATE TYPE")
        simple("CREATE VIEW expand_fixture.item_view AS SELECT (ROW(n,label)::expand_fixture.literal_star).* "
               "FROM expand_fixture.inputs", "CREATE VIEW")
        view = simple('SELECT * FROM expand_fixture.item_view ORDER BY "*"', "SELECT 3")
        assert view[:3] == (expected, ["*", "label"], [23, 1043]), view
        expand('SELECT (ROW(9,\'x\')::expand_fixture.literal_star)."*"', [("*", 23, 4, -1)], [["9"]], [[int4(9)]])
        simple("DROP SCHEMA expand_fixture CASCADE", "DROP SCHEMA")
        created = False
        print("Composite expansion descriptors, independent field evaluation and restart verified")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            if created:
                simple("DROP SCHEMA IF EXISTS expand_fixture CASCADE", "DROP SCHEMA")
            sock.close()


if __name__ == "__main__":
    main()
