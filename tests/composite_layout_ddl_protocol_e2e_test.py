#!/usr/bin/env python3
"""Exercise safe composite DDL with live data and real catalog identities."""
import socket
import struct
import sys

from compat import pg_diff_runner as runner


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

    def sql(statement, tag=None, rows=None, types=None, names=None, error=None, tx=b"I"):
        packets = client.simple_query(sock, statement)
        values, state, msg, labels, actual, oids = runner.decode_wire_result(packets, include_types=True)
        assert (state, actual, packets[-1]) == (error, tag, (b"Z", tx)), (statement, state, msg, packets)
        for got, wanted in ((values, rows), (oids, types), (labels, names)):
            if wanted is not None:
                assert got == wanted, (statement, got, wanted)
        return values

    created = []

    def create(kind, name, definition):
        sql(f"CREATE {kind} {name} {definition}", f"CREATE {kind}")
        created.append((kind, name))

    def drop(kind, name):
        sql(f"DROP {kind} {name}", f"DROP {kind}")
        created.remove((kind, name))

    def identity(name):
        return sql("SELECT oid,typrelid,typarray FROM pg_catalog.pg_type "
                   f"WHERE oid='{name}'::regtype::oid", "SELECT 1")[0]

    def fields(identity, expected):
        sql("SELECT attname,attnum,atttypid FROM pg_catalog.pg_attribute "
            f"WHERE attrelid={identity[1]}::oid AND attnum>0 AND NOT attisdropped ORDER BY attnum",
            f"SELECT {len(expected)}", expected)

    def binary_empty(oid):
        statement = b"SELECT '()'::layout_empty_v43 AS result"
        send = client.typed
        sock.sendall(send(b"P", b"\0" + statement + b"\0\0\0") + send(b"D", b"S\0") +
                     send(b"B", b"\0\0" + struct.pack("!HHHH", 0, 0, 1, 1)) + send(b"D", b"P\0") +
                     send(b"E", b"\0\0\0\0\0") + send(b"S", b""))
        packets = client.read_until_ready(sock)
        assert [k for k, _ in packets] == [b"1", b"t", b"T", b"2", b"T", b"D", b"C", b"Z"], packets
        assert client.row_description_fields([packets[4]]) == [(b"result", 0, 0, oid, -1, -1, 1)]
        assert packets[5:] == [(b"D", struct.pack("!Hii", 1, 4, 0)), (b"C", b"SELECT 1\0"), (b"Z", b"I")]

    try:
        create("TYPE", "layout_pair_v43", "AS (n integer,note text)")
        pair = identity("layout_pair_v43")
        create("TABLE", "layout_rows_v43", "(k integer PRIMARY KEY,info layout_pair_v43)")
        sql("INSERT INTO layout_rows_v43 VALUES (1,ROW(7,'original')::layout_pair_v43),(2,NULL)", "INSERT 0 2")
        create("VIEW", "layout_view_v43", "AS SELECT k,(info).n,(info).note AS note FROM layout_rows_v43")
        create("VIEW", "layout_view_chain_v43", "AS SELECT k,n FROM layout_view_v43")
        create("VIEW", "layout_star_v43", "AS SELECT (info).* FROM layout_rows_v43")
        sql("CREATE MATERIALIZED VIEW layout_materialized_v43 AS SELECT k,(info).n FROM layout_rows_v43", "SELECT 2")
        created.append(("MATERIALIZED VIEW", "layout_materialized_v43"))
        sql("ALTER TYPE layout_pair_v43 ALTER ATTRIBUTE n SET DATA TYPE bigint CASCADE", error="0A000")
        sql("ALTER TYPE layout_pair_v43 ADD ATTRIBUTE n bogus_v43", error="42701")
        sql("ALTER TYPE layout_pair_v43 DROP ATTRIBUTE IF EXISTS missing_v43", "ALTER TYPE")
        fields(pair, [['n','1','23'], ['note','2','25']])
        raw = "SELECT k,info FROM layout_rows_v43 ORDER BY k"
        data = [['1','(7,original)'], ['2',None]]
        sql(raw, "SELECT 2", data, [23, int(pair[0])])

        sql("BEGIN", "BEGIN", tx=b"T")
        sql("SAVEPOINT before_rename", "SAVEPOINT", tx=b"T")
        sql("ALTER TYPE layout_pair_v43 RENAME ATTRIBUTE n TO temporary_v43", "ALTER TYPE", tx=b"T")
        sql("SELECT (info).temporary_v43 FROM layout_rows_v43 WHERE k=1", "SELECT 1", [['7']], [23], tx=b"T")
        sql("SELECT k,n FROM layout_view_chain_v43 ORDER BY k", "SELECT 2", [['1','7'],['2',None]], [23,23], tx=b"T")
        sql("ROLLBACK TO before_rename", "ROLLBACK", tx=b"T")
        sql("SELECT (info).n FROM layout_rows_v43 WHERE k=1", "SELECT 1", [['7']], [23], tx=b"T")
        sql('ALTER TYPE layout_pair_v43 RENAME ATTRIBUTE n TO "item.id" CASCADE', "ALTER TYPE", tx=b"T")
        sql("COMMIT", "COMMIT")
        assert identity("layout_pair_v43") == pair
        fields(pair, [['item.id','1','23'], ['note','2','25']])
        sql('SELECT k,(info)."item.id" FROM layout_rows_v43 ORDER BY k', "SELECT 2", [['1','7'],['2',None]], [23,23])
        sql("SELECT (info).n FROM layout_rows_v43", error="42703")
        sql("SELECT * FROM layout_view_v43 ORDER BY k", "SELECT 2", [['1','7','original'],['2',None,None]], [23,23,25], ['k','n','note'])
        sql("SELECT * FROM layout_star_v43 ORDER BY n NULLS LAST", "SELECT 2", [['7','original'],[None,None]], [23,25], ['n','note'])
        sql("REFRESH MATERIALIZED VIEW layout_materialized_v43", "REFRESH MATERIALIZED VIEW")
        sql("SELECT k,n FROM layout_materialized_v43 ORDER BY k", "SELECT 2", [['1','7'],['2',None]], [23,23])
        sql(raw, "SELECT 2", data, [23, int(pair[0])])

        create("TYPE", "layout_leaf_v43", "AS (value integer)")
        leaf = identity("layout_leaf_v43")
        create("TYPE", "layout_middle_v43", "AS (leaf layout_leaf_v43)")
        create("TYPE", "layout_outer_v43", "AS (middle layout_middle_v43)")
        create("DOMAIN", "layout_domain_v43", "AS layout_leaf_v43")
        sql("ALTER TYPE layout_leaf_v43 ADD ATTRIBUTE text_value text", "ALTER TYPE")
        sql("ALTER TYPE layout_leaf_v43 ALTER ATTRIBUTE value TYPE bigint", "ALTER TYPE")
        create("TABLE", "layout_nested_rows_v43", "(k integer PRIMARY KEY,p layout_outer_v43)")
        sql("INSERT INTO layout_nested_rows_v43 VALUES (1,ROW(ROW(ROW(11,'keep')::layout_leaf_v43)::layout_middle_v43)::layout_outer_v43)", "INSERT 0 1")
        sql("ALTER TYPE layout_leaf_v43 ALTER ATTRIBUTE value TYPE integer", error="0A000")
        sql("ALTER TYPE layout_leaf_v43 RENAME ATTRIBUTE value TO units", "ALTER TYPE")
        sql("SELECT (((p).middle).leaf).units FROM layout_nested_rows_v43", "SELECT 1", [['11']], [20])
        drop("TABLE", "layout_nested_rows_v43")

        create("TABLE", "layout_domain_rows_v43", "(v layout_domain_v43)")
        sql("ALTER TYPE layout_leaf_v43 ALTER ATTRIBUTE units TYPE integer", error="0A000")
        drop("TABLE", "layout_domain_rows_v43")
        create("TABLE", "layout_array_rows_v43", "(v layout_leaf_v43[])")
        sql("ALTER TYPE layout_leaf_v43 ALTER ATTRIBUTE units TYPE integer", error="0A000")
        drop("TABLE", "layout_array_rows_v43")
        sql("ALTER TYPE layout_leaf_v43 ALTER ATTRIBUTE units TYPE integer", "ALTER TYPE")
        fields(leaf, [['units','1','23'], ['text_value','2','25']])

        create("TYPE", "layout_empty_v43", "AS ()")
        empty = identity("layout_empty_v43")
        fields(empty, [])
        binary_empty(int(empty[0]))
        create("TABLE", "layout_empty_rows_v43", "(id int PRIMARY KEY,p layout_empty_v43)")
        sql("INSERT INTO layout_empty_rows_v43 VALUES (1,'()'),(2,NULL)", "INSERT 0 2")
        empty_scan = "SELECT id,p FROM layout_empty_rows_v43 ORDER BY id"
        sql(empty_scan, "SELECT 2", [['1','()'], ['2',None]], [23, int(empty[0])])
        create("TYPE", "layout_tomb_v43", "AS (old int)")
        tomb = identity("layout_tomb_v43")
        sql("ALTER TYPE layout_tomb_v43 DROP ATTRIBUTE old", "ALTER TYPE")
        fields(tomb, [])
        sql("SELECT '()'::layout_tomb_v43", "SELECT 1", [['()']], [int(tomb[0])])
        sql("ALTER TYPE layout_tomb_v43 ADD ATTRIBUTE first_new text", "ALTER TYPE")
        fields(tomb, [['first_new','2','25']])

        if server:
            runner.restart_ours_after_crash(server, client)
            sock = server['sock']
        for name, expected in [("layout_pair_v43",pair),("layout_leaf_v43",leaf),("layout_empty_v43",empty),("layout_tomb_v43",tomb)]:
            assert identity(name) == expected, name
        fields(pair, [['item.id','1','23'], ['note','2','25']])
        fields(tomb, [['first_new','2','25']])
        sql(raw, "SELECT 2", data, [23, int(pair[0])])
        sql("SELECT k,n FROM layout_view_chain_v43 ORDER BY k", "SELECT 2", [['1','7'],['2',None]], [23,23])
        sql("REFRESH MATERIALIZED VIEW layout_materialized_v43", "REFRESH MATERIALIZED VIEW")
        sql("SELECT * FROM layout_star_v43 ORDER BY n NULLS LAST", "SELECT 2", [['7','original'],[None,None]], [23,25], ['n','note'])
        sql(empty_scan, "SELECT 2", [['1','()'], ['2',None]], [23, int(empty[0])])
        print("Composite shape guards, field rename, view labels, empty records and recovery verified.")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            try:
                client.simple_query(sock, "ROLLBACK")
                while created:
                    drop(*created[-1])
            finally:
                sock.close()


if __name__ == "__main__":
    main()
