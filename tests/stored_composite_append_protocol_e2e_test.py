#!/usr/bin/env python3
"""Old heap prefixes acquire new NULL fields, but obsolete SQL input is invalid."""
import csv
import io
import os
import socket
import struct
import sys

from compat import pg_diff_runner as runner
from stored_composite_protocol_e2e_test import binary_field, binary_record, int4, record_text


def main():
    c = runner.load_protocol_client()
    server = None
    upgrade = os.environ.get("DBMS_COMPOSITE_APPEND_UPGRADE_FROM")
    destination = runner.DBMS_MAIN
    if "--reference18" in sys.argv:
        assert not upgrade
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        c.startup_reference(sock, user, database, password)
        runner.verify_reference_version(c, sock)
    else:
        if upgrade:
            runner.DBMS_MAIN = os.path.abspath(upgrade)
        server = runner.start_ours(c)
        sock = server["sock"]

    rec, table = "append_pair_v45", "append_rows_v45"
    alter = f"ALTER TYPE {rec} "
    selection = f"SELECT k,p FROM {table} ORDER BY k"
    created = []

    def sql(statement, tag, rows=None, oids=None, error=None, tx=b"I"):
        packets = c.simple_query(sock, statement)
        values, state, message, _, actual, types = runner.decode_wire_result(packets, include_types=True)
        assert (state, actual, packets[-1]) == (error, tag, (b"Z", tx)), (statement, state, message, packets)
        if rows is not None:
            assert values == rows, (statement, values, rows)
        if oids is not None:
            assert types == oids, (statement, types, oids)
        return values

    def create(kind, name, definition):
        sql(f"CREATE {kind} {name} {definition}", f"CREATE {kind}")
        created.append((kind, name))

    def drop(kind, name):
        sql(f"DROP {kind} {name}", f"DROP {kind}")
        created.remove((kind, name))

    def restart():
        nonlocal sock
        runner.restart_ours_after_crash(server, c)
        sock = server["sock"]

    def check_binary():
        statement = f"SELECT p FROM {table} WHERE k=1"
        send = c.typed
        sock.sendall(send(b"P", b"\0" + statement.encode() + b"\0\0\0") +
                     send(b"B", b"\0\0" + struct.pack("!HHHH", 0, 0, 1, 1)) +
                     send(b"D", b"P\0") + send(b"E", b"\0\0\0\0\0") + send(b"S", b""))
        packets = c.read_until_ready(sock)
        assert [k for k, _ in packets] == [b"1", b"2", b"T", b"D", b"C", b"Z"], packets
        assert c.row_description_fields([packets[2]]) == [(b"p", table_oid, 2, rec_oid, -1, -1, 1)]
        payload = binary_record((23, int4(7)), (25, escaped.encode()), (20, None), (16, None))
        assert packets[3:] == [(b"D", struct.pack("!H", 1) + binary_field(payload)),
                               (b"C", b"SELECT 1\0"), (b"Z", b"I")], packets

    def check_export(expected):
        packets = c.simple_query(sock, f"COPY (SELECT k,p FROM {table} ORDER BY k) TO STDOUT WITH (FORMAT csv)")
        assert packets[0][0] == b"H" and packets[-2:] == [(b"C", f"COPY {len(expected)}\0".encode()), (b"Z", b"I")], packets
        data = b"".join(payload for kind, payload in packets if kind == b"d").decode()
        assert list(csv.reader(io.StringIO(data))) == [[key, val or ""] for key, val in expected]

    escaped = '  café, "x"\\  '
    text_expr = "'  café, \"x\"' || chr(92) || '  '"
    long_note = "r" * 980
    try:
        create("TYPE", rec, 'AS (n integer, removed integer, note text)')
        sql(alter + "DROP ATTRIBUTE removed", "ALTER TYPE")
        create("TABLE", table, f"(k integer PRIMARY KEY,p {rec})")
        identity = f"SELECT '{table}'::regclass::oid,'{rec}'::regtype::oid"
        table_oid, rec_oid = map(int, sql(identity, "SELECT 1")[0])
        sql(f"INSERT INTO {table} VALUES (1,ROW(7,{text_expr})::{rec}),"
            f"(2,ROW(8,repeat('r',980))::{rec}),(3,NULL),(4,ROW(NULL,'')::{rec})", "INSERT 0 4")
        before = [['1', record_text('7', escaped)], ['2', record_text('8', long_note)], ['3', None],
                  ['4', record_text(None, '')]]
        sql(selection, "SELECT 4", before, [23, rec_oid])
        if upgrade:
            server["process"].args[0] = destination
            restart()

        # Read the old shape first in the same transaction, so stale derived
        # schema caches cannot accidentally make this test pass after DDL.
        sql("BEGIN", "BEGIN", tx=b"T")
        sql(selection, "SELECT 4", before, [23, rec_oid], tx=b"T")
        sql("SAVEPOINT prior_to_append", "SAVEPOINT", tx=b"T")
        add = 'ADD ATTRIBUTE amount bigint, ADD ATTRIBUTE active boolean'
        sql(alter + add, "ALTER TYPE", tx=b"T")
        after = [['1', record_text('7', escaped, None, None)],
                 ['2', record_text('8', long_note, None, None)], ['3', None],
                 ['4', record_text(None, '', None, None)]]
        sql(selection, "SELECT 4", after, [23, rec_oid], tx=b"T")
        sql("ROLLBACK TO prior_to_append", "ROLLBACK", tx=b"T")
        sql(selection, "SELECT 4", before, [23, rec_oid], tx=b"T")
        sql(alter + add, "ALTER TYPE", tx=b"T")
        sql("COMMIT", "COMMIT")
        sql(selection, "SELECT 4", after, [23, rec_oid])
        sql("SELECT attnum,attname,atttypid FROM pg_attribute "
            f"WHERE attrelid=(SELECT typrelid FROM pg_type WHERE oid={rec_oid}::oid) "
            "AND attnum>0 AND NOT attisdropped ORDER BY attnum", "SELECT 4",
            [['1','n','23'],['3','note','25'],['4','amount','20'],['5','active','16']])
        check_binary()
        check_export(after)
        sql(f"SELECT '(1,short)'::{rec}", None, error="22P02")
        sql(f"SELECT '(1,short,2)'::{rec}", None, error="22P02")
        sql(f"INSERT INTO {table} VALUES (5,ROW(9,'new',41,true)::{rec})", "INSERT 0 1")
        sql(f"UPDATE {table} SET p.amount=42 WHERE k=4 RETURNING (p).note,(p).amount", "UPDATE 1", [['','42']], [25,20])
        after[3][1] = record_text(None, '', '42', None)
        after.append(['5', record_text('9','new','41','t')])
        sql(selection, "SELECT 5", after, [23, rec_oid])
        sql(f"SELECT k,(p).amount FROM {table} WHERE (p).amount IS NOT NULL ORDER BY k", "SELECT 2", [['4','42'],['5','41']], [23,20])

        sql(alter + "ADD ATTRIBUTE note2 text", "ALTER TYPE")
        final = [[key, value[:-1] + ',)' if value else None] for key, value in after]
        sql(selection, "SELECT 5", final, [23, rec_oid])
        if server:
            restart()
            sql("BEGIN", "BEGIN", tx=b"T")
            sql(alter + "ADD ATTRIBUTE abandoned int", "ALTER TYPE", tx=b"T")
            sql(f"SELECT (p).abandoned FROM {table} WHERE k=1", "SELECT 1", [[None]], [23], tx=b"T")
            restart()
        sql(identity, "SELECT 1", [[str(table_oid), str(rec_oid)]])
        sql(selection, "SELECT 5", final, [23, rec_oid])
        sql(f"SELECT (p).abandoned FROM {table}", None, error="42703")

        create("TYPE", "append_empty_v45", "AS ()")
        create("TABLE", "append_empty_rows_v45", "(k int, p append_empty_v45)")
        sql("INSERT INTO append_empty_rows_v45 VALUES (1,'()'),(2,NULL)", "INSERT 0 2")
        sql("ALTER TYPE append_empty_v45 ADD ATTRIBUTE tag text, ADD ATTRIBUTE weight int", "ALTER TYPE")
        sql("SELECT k,p FROM append_empty_rows_v45 ORDER BY k", "SELECT 2", [['1','(,)'],['2',None]])
        if server:
            # Unsupported variants must not touch either the older rows or
            # any widths already approved for the plain heap column.
            sql(alter + "ALTER ATTRIBUTE note TYPE varchar(20), ADD ATTRIBUTE extra text", None, error="0A000")
            create("VIEW", "append_dependent_v45", f"AS SELECT (p).* FROM {table}")
            sql(alter + "ADD ATTRIBUTE after_view int", None, error="0A000")
            drop("VIEW", "append_dependent_v45")
            create("TABLE", "append_array_rows_v45", f"(p {rec}[])")
            sql(f"INSERT INTO append_array_rows_v45 VALUES (ARRAY[ROW(9,'array',NULL,NULL,NULL)::{rec}])",
                "INSERT 0 1")
            sql(alter + "ADD ATTRIBUTE after_array int", "ALTER TYPE")
            sql("SELECT (p[1]).n,(p[1]).after_array FROM append_array_rows_v45", "SELECT 1",
                [['9', None]], [23, 23])
            drop("TABLE", "append_array_rows_v45")
            sql(alter + "DROP ATTRIBUTE after_array", "ALTER TYPE")
            sql(selection, "SELECT 5", final, [23, rec_oid])
        print("Stored prefixes, SQL input, binary output, COPY and crash recovery verified.")
    finally:
        if server:
            runner.stop_ours(server)
            runner.DBMS_MAIN = destination
        else:
            try:
                c.simple_query(sock, "ROLLBACK")
                while created:
                    drop(*created[-1])
            finally:
                sock.close()


if __name__ == "__main__":
    main()
