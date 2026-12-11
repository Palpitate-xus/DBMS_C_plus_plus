#!/usr/bin/env python3
"""Compare owning ROW and ARRAY-of-ROW datums in SELECT DISTINCT and sets."""
import socket
import struct
import sys

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire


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
    wire = Wire(client, sock)
    count = 0

    def query(sql, rows=(), fields=None, tag=None, state=None, ready=b"I"):
        nonlocal count
        wire.check(sql, wire.send_statements(sql), rows=rows, fields=fields,
                   tag=tag if tag is not None or state else f"SELECT {len(rows)}",
                   state=state, ready=ready)
        count += 1

    def total(source, value):
        query("SELECT count(*) AS n FROM (" + source + ") q",
              [(str(value),)], [("n", 20)])

    table = " FROM compound_set_rows"
    try:
        query("CREATE TABLE compound_set_rows(id int PRIMARY KEY,n numeric,a int[],side int)",
              tag="CREATE TABLE")
        # Same value with different displayed scale, different lower bound,
        # repeated null fields, and repeated rows on both sides.
        query("INSERT INTO compound_set_rows VALUES "
              "(1,1.0,'{2}',0),(2,1.00,'{2}',0),(3,1.0,'[0:0]={2}',0),"
              "(4,2.0,'{2}',0),(5,NULL,NULL,0),(6,NULL,NULL,0),"
              "(7,1.000,'{2}',1),(8,1.00,'{2}',1),(9,1.0,'{2}',1),"
              "(10,NULL,NULL,1),(11,4.0,'{}',1)", tag="INSERT 0 11")
        for budget in ("64kB", "16MB"):
            query(f"SET work_mem='{budget}'", tag="SET")
            for key, oid in (("ROW(n,a)", 2249), ("ARRAY[ROW(n,a)]", 2287)):
                selected = f"SELECT {key} AS k" + table
                for op, size in (("UNION", 5), ("UNION ALL", 11),
                                 ("INTERSECT", 2), ("INTERSECT ALL", 3),
                                 ("EXCEPT", 2), ("EXCEPT ALL", 3)):
                    total(selected + " WHERE side=0 " + op + " " +
                          selected + " WHERE side=1", size)
                total("SELECT DISTINCT " + key + table, 5)
                total("SELECT DISTINCT side," + key + table, 7)
                query(selected + " WHERE id=1 INTERSECT " + selected +
                      " WHERE id=7 ORDER BY k",
                      [('(1.0,{2})' if oid == 2249 else '{"(1.0,{2})"}',)],
                      [("k", oid)])

        # Distinguish outer SQL NULL, an array containing a NULL composite,
        # a non-NULL record whose fields are NULL, and the empty array.
        total("SELECT DISTINCT x FROM (VALUES "
              "(NULL::record[]),(NULL::record[]),"
              "(ARRAY[NULL::record]),(ARRAY[NULL::record]),"
              "(ARRAY[ROW(NULL::int,0)]),(ARRAY[ROW(NULL::int,0)]),"
              "(ARRAY[]::record[]),(ARRAY[]::record[])) v(x)", 4)
        total("SELECT DISTINCT x,n FROM (VALUES (ARRAY[ROW(1,0)],1),"
              "(ARRAY[ROW(1,0)],2),(ARRAY[ROW(1,0)],2),"
              "(NULL::record[],2),(NULL::record[],2)) v(x,n)", 3)
        total("VALUES (NULL::record[],1),(ARRAY[ROW(1,0)],1),"
              "(ARRAY[ROW(1,0)],2),(ARRAY[ROW(1,0)],2) EXCEPT ALL "
              "VALUES (NULL::record[],1),(ARRAY[ROW(1,0)],2)", 2)

        query("SELECT DISTINCT x FROM (VALUES (ARRAY[ROW(2)]),"
              "(ARRAY[ROW(2::bigint)])) v(x)", state="42804")
        query("SELECT ARRAY[ROW(2)] AS x UNION SELECT ARRAY[ROW(2,0)]",
              state="42804")
        total("SELECT ARRAY[ROW(2)] UNION SELECT ARRAY[ROW(10,0)]", 2)

        # A group key uses the same SQL equality, including nested bounds.
        query("SELECT count(*) AS n FROM compound_set_rows WHERE side=0 "
              "GROUP BY ARRAY[ROW(n,a)] ORDER BY n", [("1",), ("1",), ("2",), ("2",)],
              [("n", 20)])
        query("SELECT count(*) AS n FROM compound_set_rows WHERE side=0 "
              "GROUP BY ROW(n,a) ORDER BY n", [("1",), ("1",), ("2",), ("2",)], [("n", 20)])
        total("SELECT ARRAY[ROW(n,a)] AS k,count(*)" + table + " WHERE side=0 GROUP BY 1", 4)

        # Retained rows are still owning datums after de-duplication. Verify
        # complete nested binary values instead of the rendered ROW strings.
        binary_key = "ARRAY[ROW(side,side::bigint)]"
        for sql in (f"SELECT DISTINCT {binary_key} AS k" + table + " ORDER BY k",
                    f"SELECT {binary_key} AS k" + table + f" UNION SELECT {binary_key}" + table + " ORDER BY k"):
            messages = wire.exchange(wire.parse(sql) + wire.bind(result_format=1) +
                                     wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            assert [(f[0], f[3], f[-1]) for f in client.row_description_fields(messages)] == [(b"k", 2287, 1)]
            expected = []
            for side in range(2):
                field_values = struct.pack("!iIiiIiq", 2, 23, 4, side, 20, 8, side)
                expected.append([struct.pack("!6i", 1, 0, 2249, 1, 1, len(field_values)) + field_values])
            assert client.data_row_values(messages) == expected, messages
            assert not any(kind == b"E" for kind, _ in messages), messages
            assert [(kind, body) for kind, body in messages if kind in {b"C", b"Z"}] == [
                (b"C", b"SELECT 2\0"), (b"Z", b"I")]
            count += 1

        if server:
            query("BEGIN", tag="BEGIN", ready=b"T")
            query("INSERT INTO compound_set_rows VALUES (12,30,'{2}',0)",
                  tag="INSERT 0 1", ready=b"T")
            runner.restart_ours_after_crash(server, client)
            sock = server["sock"]
            wire = Wire(client, sock)
            total("SELECT DISTINCT ARRAY[ROW(n,a)]" + table, 5)
            total("SELECT ARRAY[ROW(n,a)]" + table + " WHERE side=0 EXCEPT ALL "
                  "SELECT ARRAY[ROW(n,a)]" + table + " WHERE side=1", 3)
        print(f"{count} checks passed for anonymous compound set equality.")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
