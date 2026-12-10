#!/usr/bin/env python3
"""Named composite SQL text input, compared without involving Bind input codecs."""
import socket
import struct
import sys

from compat import pg_diff_runner as runner
from stored_composite_protocol_e2e_test import binary_field, binary_record, int_array, record_text


def literal(value):
    return "'" + value.replace("'", "''") + "'"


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

    def simple(sql, tag=None, rows=None, types=None, error=None, tx=b"I"):
        packets = client.simple_query(sock, sql)
        actual, state, msg, names, received, oids = runner.decode_wire_result(packets, include_types=True)
        assert (state, received, packets[-1]) == (error, tag, (b"Z", tx)), (sql, state, msg, received, packets)
        if rows is not None:
            assert actual == rows, (sql, actual, rows)
        if types is not None:
            assert oids == types, (sql, names, oids, types)
        return actual

    def binary(sql, record_oid, value):
        send = client.typed
        sock.sendall(send(b"P", b"\0" + sql.encode() + b"\0\0\0") + send(b"D", b"S\0") +
                     send(b"B", b"\0\0" + struct.pack("!HHHH", 0, 0, 1, 1)) + send(b"D", b"P\0") +
                     send(b"E", b"\0\0\0\0\0") + send(b"S", b""))
        packets = client.read_until_ready(sock)
        assert [kind for kind, _ in packets] == [b"1", b"t", b"T", b"2", b"T", b"D", b"C", b"Z"], (sql, packets)
        for i, fmt in ((2, 0), (4, 1)):
            desc = client.row_description_fields([packets[i]])
            assert [(label, oid, width, modifier, mode) for label, _, _, oid, width, modifier, mode in desc] == [
                (b"result", record_oid, -1, -1, fmt)], (sql, desc)
        wanted = struct.pack("!H", 1) + binary_field(value)
        assert packets[5][1] == wanted, (sql, packets[5][1].hex(), wanted.hex())
        assert packets[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")]

    def parse_only(sql, error=None):
        sock.sendall(client.typed(b"P", b"\0" + sql.encode() + b"\0\0\0") + client.typed(b"S", b""))
        packets = client.read_until_ready(sock)
        assert [kind for kind, _ in packets] == [b"E" if error else b"1", b"Z"], (sql, packets)
        assert runner.decode_wire_result(packets)[1] == error and packets[-1] == (b"Z", b"I"), (sql, packets)

    definitions = [
        ("CREATE TYPE input_item_v42 AS (n smallint, removed integer, note varchar(5), ok boolean)", "TYPE", "input_item_v42"),
        ("CREATE TYPE input_extra_v42 AS (cost numeric(8,2), scores integer[])", "TYPE", "input_extra_v42"),
        ("CREATE TYPE input_state_v42 AS ENUM ('z','a')", "TYPE", "input_state_v42"),
        ("CREATE TYPE input_box_v42 AS (item input_item_v42, extra input_extra_v42, memo text, state input_state_v42)", "TYPE", "input_box_v42"),
        ("CREATE TABLE input_dst_v42 (k integer PRIMARY KEY, info input_item_v42)", "TABLE", "input_dst_v42"),
        ("CREATE TABLE input_src_v42 (k integer PRIMARY KEY, line text)", "TABLE", "input_src_v42"),
    ]
    made = []
    try:
        for ddl, kind, name in definitions:
            simple(ddl, "CREATE " + kind)
            made.append((kind, name))
            if name == "input_item_v42":
                simple("ALTER TYPE input_item_v42 DROP ATTRIBUTE removed", "ALTER TYPE")
        identity = ("SELECT 'input_item_v42'::regtype::oid,'input_extra_v42'::regtype::oid,"
                    "'input_state_v42'::regtype::oid,'input_box_v42'::regtype::oid,'input_dst_v42'::regclass::oid")
        item, extra, state_type, box, relation = map(int, simple(identity, "SELECT 1")[0])
        assert min(item, extra, state_type, box, relation) > 0
        ticket = '(+00002," hi ",YES)'
        normalized = '(2," hi ",t)'
        second = '(3,"",f)'
        third = '(4,,f)'
        memo = ' café, "q"\\x\\\\ and it\'s ok '
        whole = record_text(ticket, record_text('1.235', '{1,NULL,2}'), memo, 'z')
        expected = record_text(normalized, record_text('1.24', '{1,NULL,2}'), memo, 'z')
        simple(f"SELECT {literal(ticket)}::input_item_v42", "SELECT 1", [[normalized]], [item])
        simple("SELECT CAST(' (3,\"\",off) ' AS input_item_v42), NULL::input_item_v42",
               "SELECT 1", [[second, None]], [item, item])
        simple(f"SELECT {literal(whole)}::input_box_v42", "SELECT 1", [[expected]], [box])
        item_bytes = binary_record((21, struct.pack("!h", 2)), (1043, b" hi "), (16, b"\1"))
        numeric_bytes = struct.pack("!hhhhhh", 2, 0, 0, 2, 1, 2400)
        extra_bytes = binary_record((1700, numeric_bytes), (1007, int_array([1, None, 2])))
        box_bytes = binary_record((item, item_bytes), (extra, extra_bytes), (25, memo.encode()), (state_type, b'z'))
        binary(f"SELECT {literal(whole)}::input_box_v42 AS result", box, box_bytes)
        binary("SELECT NULL::input_box_v42 AS result", box, None)

        simple(f"INSERT INTO input_src_v42 VALUES (1,{literal(ticket)}),(2,{literal(second)}),(3,NULL)", "INSERT 0 3")
        simple("SELECT k,line::input_item_v42 FROM input_src_v42 ORDER BY k", "SELECT 3",
               [['1', normalized], ['2', second], ['3', None]], [23, item])
        simple("SELECT (CAST(line AS input_item_v42)).* FROM input_src_v42 ORDER BY k", "SELECT 3",
               [['2', ' hi ', 't'], ['3', '', 'f'], [None, None, None]], [21, 1043, 16])
        # Quote-free escaped punctuation and whitespace are parsed by the
        # record input rules, independently of SQL's string-quote syntax.
        simple("SELECT '(10,x\\,y,t)'::input_item_v42", "SELECT 1", [['(10,"x,y",t)']], [item])
        for text, sqlstate in [('(32768,abc,t)', '22003'), ('(32768)', '22003'),
                               ('(2, abcde,t)', '22001'), ('(2,abc,maybe)', '22P02'),
                               ('(2)', '22P02'), ('(2,abc,t,x)', '22P02'),
                               ('(2,abc,t)junk', '22P02'), ('2,abc,t', '22P02')]:
            simple(f"SELECT {literal(text)}::input_item_v42", error=sqlstate)
        simple("SELECT '(bad,,t)'::input_item_v42", error="22P02")
        simple("SELECT '(2,,t)'::record", error="0A000")
        simple("SELECT 1::input_item_v42", error="42846")
        wrong_label = record_text(ticket, None, None, 'unknown')
        simple(f"SELECT {literal(wrong_label)}::input_box_v42", error="22P02")
        parse_only("SELECT '(2,abc,maybe)'::input_item_v42", "22P02")
        parse_only("SELECT ('(2,abc,maybe)'::text)::input_item_v42")
        parse_only("UPDATE input_dst_v42 SET info='(4,,invalid)' WHERE false", "22P02")
        parse_only("INSERT INTO input_dst_v42 (k,info) VALUES (9,'(4,,invalid)') RETURNING info", "22P02")

        simple(f"INSERT INTO input_dst_v42 VALUES (1,{literal(ticket)}),(2,{literal(second)}) RETURNING k,info",
               "INSERT 0 2", [['1', normalized], ['2', second]], [23, item])
        simple("INSERT INTO input_dst_v42 VALUES (3,'(2,abc,maybe)')", error="22P02")
        simple("INSERT INTO input_dst_v42 VALUES (3,'(2,abc,t)'::text)", error="42804")
        simple("UPDATE input_dst_v42 SET info='(4,,invalid)' WHERE false", error="22P02")
        simple("UPDATE input_dst_v42 SET info='(4,,off)' WHERE k=2 RETURNING info", "UPDATE 1", [[third]], [item])
        simple("BEGIN", "BEGIN", tx=b"T")
        simple("SAVEPOINT before_input", "SAVEPOINT", tx=b"T")
        simple("UPDATE input_dst_v42 SET info=CAST('(11,other,yes)' AS input_item_v42) WHERE k=1", "UPDATE 1", tx=b"T")
        simple("ROLLBACK TO before_input", "ROLLBACK", tx=b"T")
        simple("COMMIT", "COMMIT")
        if server:
            runner.restart_ours_after_crash(server, client)
            sock = server["sock"]
        simple(identity, "SELECT 1", [[str(n) for n in [item, extra, state_type, box, relation]]])
        simple("SELECT k,info FROM input_dst_v42 ORDER BY k", "SELECT 2", [['1', normalized], ['2', third]], [23, item])
        print("Named SQL text input, nested types, binary output, assignments and recovery verified.")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            try:
                client.simple_query(sock, "ROLLBACK")
                for kind, name in reversed(made):
                    simple(f"DROP {kind} {name}", f"DROP {kind}")
            finally:
                sock.close()


if __name__ == "__main__":
    main()
