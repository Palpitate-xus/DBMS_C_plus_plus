#!/usr/bin/env python3
"""Order real temporal values in memory, sorted runs and set results."""
from datetime import datetime, timedelta
import json
import socket
import sys

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire


def main():
    client = runner.load_protocol_client()
    server = None
    if "--reference18" in sys.argv:
        host, port, user, db, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, db, password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server["sock"]
    wire = Wire(client, sock)
    count = 0

    def query(sql, rows=(), fields=None, tag=None, ready=b"I"):
        nonlocal count
        wire.check(sql, wire.send_statements(sql), rows=rows, fields=fields,
                   tag=tag or f"SELECT {len(rows)}", ready=ready)
        count += 1

    def ids(sql, expected, ready=b"I"):
        query(sql, [(str(i),) for i in expected], [("id", 23)], ready=ready)

    table = " FROM temporal_order_rows"
    try:
        query("SET TIME ZONE 'UTC'", tag="SET")
        query("CREATE TABLE temporal_order_rows(id int PRIMARY KEY,d date,t timestamp,z timestamptz,c time,w timetz)",
              tag="CREATE TABLE")
        query("INSERT INTO temporal_order_rows VALUES"
              "(4,'2001-11-03','2000-01-01 00:00:00.01','2000-01-01 00:00:00.01+00:00','00:00:00.01','10:00:00.000001+01'),"
              "(3,'2000-02-29','2000-01-01 00:00:00.1','2000-01-01 00:00:00.1+00:00','00:00:00.1','23:59:59.999999+15:59'),"
              "(1,'2001-11-03','2000-01-01 00:00:00','2000-01-01 05:30:00+05:30','00:00:00','10:00+01'),"
              "(2,'1999-12-31','1999-12-31 23:59:59.999999','1999-12-31 23:59:59.999999+00:00','23:59:59.999999','09:00+00'),"
              "(7,NULL,NULL,NULL,NULL,NULL),(5,'2024-01-01','infinity','infinity','24:00:00','22:00-02'),"
              "(6,'0001-01-01','-infinity','-infinity','00:00:00.000001','01:00+14'),"
              "(8,'2001-11-03','2000-01-01 00:00:00','1999-12-31 19:00:00-05:00','00:00:00','10:00:00+01')",
              tag="INSERT 0 8")
        orders = {"d": [6, 2, 3, 1, 4, 8, 5, 7], "t": [6, 2, 1, 8, 4, 3, 5, 7],
                  "z": [6, 2, 1, 8, 4, 3, 5, 7], "c": [1, 8, 6, 4, 3, 2, 5, 7],
                  "w": [6, 3, 1, 8, 2, 4, 5, 7]}
        for col, wanted in orders.items():
            ids("SELECT id" + table + f" ORDER BY {col},id", wanted)
            ids("SELECT id" + table + f" ORDER BY {col} DESC NULLS LAST,id DESC LIMIT 5 OFFSET 1",
                list(reversed(wanted[:-1]))[1:6])
        ids("SELECT id FROM (SELECT id" + table + " WHERE id IN (1,2,4,8) "
            "ORDER BY z FETCH FIRST 2 ROWS WITH TIES) tied ORDER BY id", [1, 2, 8])
        ids("SELECT DISTINCT ON (z) id" + table + " ORDER BY z,id DESC", [6, 2, 8, 4, 3, 5, 7])
        ids("SELECT DISTINCT ON (w) id" + table + " ORDER BY w,id DESC", [6, 3, 8, 2, 4, 5, 7])
        query("SELECT string_agg(id::text,',' ORDER BY t,id) AS ids" + table,
              [("6,2,1,8,4,3,5,7",)], [("ids", 25)])
        query("SELECT id FROM (SELECT id,z" + table + " WHERE id<=4 UNION ALL SELECT id,z" + table +
              " WHERE id>4 ORDER BY z,id) s ORDER BY z,id", [(str(i),) for i in orders["z"]], [("id", 23)])
        ids("SELECT id FROM (SELECT id,z" + table + " WHERE id IN (1,2) UNION ALL SELECT id,z" + table +
            " WHERE id IN (4,8) ORDER BY z FETCH FIRST 2 ROWS WITH TIES) tied ORDER BY id", [1, 2, 8])
        for low in (2, 5):
            statement = "SELECT id" + table + " WHERE id >= $1 ORDER BY t DESC NULLS FIRST,id DESC"
            parse = wire.parse(statement, name=b"temporal_order", oids=(23,)) if low == 2 else b""
            frames = wire.exchange(parse + wire.bind(b"temporal_order", (str(low).encode(),)) +
                                   wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            expected = [(str(i),) for i in reversed(orders["t"]) if i >= low]
            wire.check("rebind the time sort", frames, rows=expected, fields=[("id", 23)], tag=f"SELECT {len(expected)}")
            count += 1

        query("CREATE TABLE temporal_order_wide(id int PRIMARY KEY,t timestamp,payload text)", tag="CREATE TABLE")
        start = datetime(1999, 12, 31, 23, 59, 59, 999800)
        for batch in range(0, 384, 64):
            values = ",".join(f"({i},'{start + timedelta(microseconds=i)}',repeat('x',650)||'{i:03d}')"
                              for j in range(batch, batch + 64) for i in [(j * 53) % 384])
            query("INSERT INTO temporal_order_wide VALUES " + values, tag="INSERT 0 64")
        ordinary = "SELECT id,payload FROM temporal_order_wide ORDER BY t DESC"
        distinct = "SELECT DISTINCT ON (t) id,payload FROM temporal_order_wide ORDER BY t DESC,payload DESC,id DESC"
        set_sort = ("SELECT id,t,payload FROM temporal_order_wide WHERE id%2=0 UNION ALL "
                    "SELECT id,t,payload FROM temporal_order_wide WHERE id%2=1 ORDER BY t DESC")
        wide_expected = [(str(i), "x" * 650 + f"{i:03d}") for i in reversed(range(384))]
        wide_fields = [("id", 23), ("payload", 25)]
        for_sort = [(row[0], (start + timedelta(microseconds=int(row[0]))).strftime("%Y-%m-%d %H:%M:%S.%f")
                     .rstrip("0").rstrip("."), row[1]) for row in wide_expected]
        for memory in ("16MB", "64kB"):
            query(f"SET work_mem='{memory}'", tag="SET")
            query(ordinary, wide_expected, wide_fields)
            query(distinct, wide_expected, wide_fields)
            query(set_sort, for_sort, [("id", 23), ("t", 1114), ("payload", 25)])
            if server:
                frames = wire.send_statements("EXPLAIN (ANALYZE,FORMAT JSON,TIMING OFF) " + distinct)
                rows, state, message, _, _ = runner.decode_wire_result(frames)
                assert state is None and len(rows) == 1, (state, message)

                def nodes(plan):
                    yield plan
                    for child in plan.get("children", []):
                        yield from nodes(child)

                sorts = [n for n in nodes(json.loads(rows[0][0])["plan"]) if n.get("distinctOnKeys") == "1"]
                assert len(sorts) == 1 and sorts[0]["actualRows"] == len(wide_expected), sorts
                assert sorts[0]["sortMethod"] == ("memory" if memory == "16MB" else "external merge"), sorts
                count += 1
        if server:
            query("BEGIN", tag="BEGIN", ready=b"T")
            query("INSERT INTO temporal_order_wide VALUES (384,'2000-01-01 00:00:00.01','uncommitted')",
                  tag="INSERT 0 1", ready=b"T")
            ids("SELECT id FROM temporal_order_wide ORDER BY t DESC LIMIT 1", [384], b"T")
            runner.restart_ours_after_crash(server, client)
            wire = Wire(client, server["sock"])
            query(ordinary, wide_expected, wide_fields)
        print(f"{count} checks passed for temporal ORDER BY.")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
