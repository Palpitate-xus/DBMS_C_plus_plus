#!/usr/bin/env python3
"""Round-trip named table fields through text, binary, statements and crash recovery."""
import socket
import struct
import sys

from compat import pg_diff_runner as runner


def field_text(value):
    if value is None:
        return ""
    if not value or any(ch in ',()"\\' or ch.isspace() for ch in value):
        return '"' + value.replace('\\', '\\\\').replace('"', '""') + '"'
    return value


def record_text(*fields):
    return '(' + ','.join(map(field_text, fields)) + ')'


def binary_field(data):
    return struct.pack("!i", -1 if data is None else len(data)) + (data or b"")


def binary_record(*fields):
    return struct.pack("!i", len(fields)) + b"".join(
        struct.pack("!I", oid) + binary_field(data) for oid, data in fields)


def int4(value):
    return struct.pack("!i", value)


def int_array(values):
    return (struct.pack("!iiiii", 1, int(None in values), 23, len(values), 1) +
            b"".join(binary_field(None if i is None else int4(i)) for i in values))


def main():
    client = runner.load_protocol_client()
    server = None
    if "--reference18" in sys.argv:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server["sock"]

    def simple(sql, tag=None, error=None, state=b"I"):
        packets = client.simple_query(sock, sql)
        rows, code, _, names, received, oids = runner.decode_wire_result(packets, include_types=True)
        assert (code, packets[-1]) == (error, (b"Z", state)), (sql, packets)
        if tag:
            assert received == tag, (sql, packets)
        return rows, names, oids

    def binary(sql, expected, fields, tag, origins=None):
        send = client.typed
        sock.sendall(send(b"P", b"\0" + sql.encode() + b"\0\0\0") + send(b"D", b"S\0") +
                     send(b"B", b"\0\0" + struct.pack("!HHHH", 0, 0, 1, 1)) +
                     send(b"D", b"P\0") + send(b"E", b"\0\0\0\0\0") + send(b"S", b""))
        packets = client.read_until_ready(sock)
        assert [kind for kind, _ in packets] == [b"1", b"t", b"T", b"2", b"T"] + [b"D"] * len(expected) + [b"C", b"Z"], (sql, packets)
        assert packets[1][1] == b"\0\0", (sql, packets)
        for offset, fmt in ((2, 0), (4, 1)):
            actual = client.row_description_fields([packets[offset]])
            assert [(name, oid, length, modifier, wire) for name, _, _, oid, length, modifier, wire in actual] == [
                (name, oid, length, -1, fmt) for name, oid, length in fields], (sql, actual)
            if origins is not None:
                assert [(table, attnum) for _, table, attnum, *_ in actual] == origins, (sql, actual)
        for (_, actual), cells in zip(packets[5:-2], expected):
            wanted = struct.pack("!H", len(cells)) + b"".join(binary_field(cell) for cell in cells)
            assert actual == wanted, (sql, actual.hex(), wanted.hex())
        assert packets[-2:] == [(b"C", tag.encode() + b"\0"), (b"Z", b"I")], (sql, packets)

    leaf = '  café, "q"\\x\\\\  '
    leaf_expr = "'  café, \"q\"' || chr(92) || 'x' || chr(92) || chr(92) || '  '"
    made = False
    try:
        simple("CREATE TYPE stored_pair_detail_v40 AS (weight integer, bins integer[])", "CREATE TYPE")
        made = True
        simple("CREATE TYPE stored_pair_v40 AS (id integer, removed integer, note text, detail stored_pair_detail_v40)", "CREATE TYPE")
        simple("ALTER TYPE stored_pair_v40 DROP ATTRIBUTE removed", "ALTER TYPE")
        simple("CREATE TABLE stored_pairs_v40 (k integer PRIMARY KEY, info stored_pair_v40)", "CREATE TABLE")
        identity = "SELECT 'stored_pairs_v40'::regclass::oid, 'stored_pair_v40'::regtype::oid, 'stored_pair_detail_v40'::regtype::oid"
        table_oid, pair_oid, detail_oid = map(int, simple(identity, "SELECT 1")[0][0])
        assert min(table_oid, pair_oid, detail_oid) > 0
        def value(id, note, detail):
            return (f"ROW({id},{note},{detail})::stored_pair_v40")

        nested = "ROW(7,ARRAY[1,NULL,3])::stored_pair_detail_v40"
        second = value(2, "''", "NULL")
        first = value(10, leaf_expr, nested)
        simple(f"INSERT INTO stored_pairs_v40 VALUES (1,{first}),(2,{second}),(3,NULL),"
               f"(4,{value(2,'NULL','NULL')}),(5,{value('NULL','NULL','NULL')})", "INSERT 0 5")
        first_shape = record_text('10', leaf, record_text('7', '{1,NULL,3}'))
        second_shape = record_text('2', '', None)
        rows = [["1", first_shape], ["2", second_shape], ["3", None],
                ["4", "(2,,)"], ["5", "(,,)"]]
        full = "SELECT k,info FROM stored_pairs_v40 ORDER BY k"
        first_bytes = binary_record((23, int4(10)), (25, leaf.encode()),
                                    (detail_oid, binary_record((23, int4(7)), (1007, int_array([1, None, 3])))))
        second_bytes = binary_record((23, int4(2)), (25, b""), (detail_oid, None))
        expected = [[int4(1), first_bytes], [int4(2), second_bytes], [int4(3), None],
                    [int4(4), binary_record((23, int4(2)), (25, None), (detail_oid, None))],
                    [int4(5), binary_record((23, None), (25, None), (detail_oid, None))]]
        def check_saved():
            assert simple(full, "SELECT 5") == (rows, ["k", "info"], [23, pair_oid])
            binary(full, expected, [(b"k", 23, 4), (b"info", pair_oid, -1)], "SELECT 5",
                   [(table_oid, 1), (table_oid, 2)])
            selected = simple("SELECT k,(info).id,(info).note,((info).detail).bins FROM stored_pairs_v40 ORDER BY k", "SELECT 5")
            assert selected == ([['1','10',leaf,'{1,NULL,3}'], ['2','2','',None], ['3',None,None,None],
                                 ['4','2',None,None], ['5',None,None,None]], ['k','id','note','bins'], [23,23,25,1007])
            assert simple("SELECT (info).* FROM stored_pairs_v40 WHERE k=1", "SELECT 1") == (
                [["10", leaf, record_text('7', '{1,NULL,3}')]], ["id", "note", "detail"], [23,25,detail_oid])
            assert simple("SELECT k FROM stored_pairs_v40 ORDER BY info ASC NULLS LAST,k", "SELECT 5")[0] == [[n] for n in ('2','4','1','5','3')]
            assert simple(f"SELECT k FROM stored_pairs_v40 WHERE info<{first} ORDER BY k", "SELECT 2")[0] == [["2"],["4"]]

        check_saved()
        simple("BEGIN", "BEGIN", state=b"T")
        simple("SAVEPOINT before_shape", "SAVEPOINT", state=b"T")
        update = "UPDATE stored_pairs_v40 SET info=ROW(9,'changed',NULL)::stored_pair_v40 WHERE k=2 RETURNING k,info"
        assert simple(update, "UPDATE 1", state=b"T") == ([['2','(9,changed,)']], ['k','info'], [23,pair_oid])
        simple("ROLLBACK TO SAVEPOINT before_shape", "ROLLBACK", state=b"T")
        simple("COMMIT", "COMMIT")
        if server:
            old_pid = server["process"].pid
            runner.restart_ours_after_crash(server, client)
            sock = server["sock"]
            assert server["process"].pid != old_pid
        assert list(map(int, simple(identity, "SELECT 1")[0][0])) == [table_oid, pair_oid, detail_oid]
        check_saved()

        binary(update, [[int4(2), binary_record((23,int4(9)), (25,b"changed"), (detail_oid,None))]],
               [(b"k",23,4),(b"info",pair_oid,-1)], "UPDATE 1")
        binary("DELETE FROM stored_pairs_v40 WHERE k=1 RETURNING k,info", [[int4(1), first_bytes]],
               [(b"k",23,4),(b"info",pair_oid,-1)], "DELETE 1")
        assert simple("SELECT k,(info).note FROM stored_pairs_v40 WHERE k=2", "SELECT 1")[0] == [["2","changed"]]
        print("Stored composite text, fields, wire bytes, rollback and restart verified")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            try:
                if made:
                    simple("ROLLBACK")
                    simple("DROP TABLE IF EXISTS stored_pairs_v40")
                    simple("DROP TYPE IF EXISTS stored_pair_v40")
                    simple("DROP TYPE stored_pair_detail_v40")
            finally:
                sock.close()


if __name__ == "__main__":
    main()
