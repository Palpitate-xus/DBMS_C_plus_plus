#!/usr/bin/env python3
"""Check indexed window frame boundaries, exclusions, and member access."""
import json
import socket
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
    checks = 0

    def query(sql, rows=(), fields=None, tag=None, state=None, ready=b"I"):
        nonlocal checks
        wire.check(sql, wire.send_statements(sql), rows=rows, fields=fields,
                   tag=tag if tag is not None or state else f"SELECT {len(rows)}", state=state, ready=ready)
        checks += 1

    records = [(1, 1, 1, 10), (2, 1, 1, None), (3, 1, 2, 30), (4, 1, 4, 40), (5, 1, 4, 50),
               (6, 1, None, 60), (7, 2, 0, None), (8, 2, 0, 80), (9, 2, 3, 90), (10, 2, None, 100)]

    def select_frame(mode, asc, first_null, exclude):
        expected = []
        for row in records:
            partition = [r for r in records if r[1] == row[1]]
            if mode == "ROWS":
                # A unique ordering makes positions deterministic on both engines.
                partition.sort(key=lambda r: r[0], reverse=not asc)
                p = partition.index(row)
                members = partition[max(0, p-2):p+2]
                same_peer = lambda r: r[0] == row[0]
            else:
                partition.sort(key=lambda r: ((r[2] is None) != first_null,
                                               (r[2] if asc else -r[2]) if r[2] is not None else 0))
                keys = list(dict.fromkeys(r[2] for r in partition))
                p = keys.index(row[2])
                same_peer = lambda r: r[2] == row[2]
                if mode == "GROUPS":
                    chosen = keys[max(0, p-1):p+2]
                    members = [r for r in partition if r[2] in chosen]
                elif row[2] is None:
                    members = [r for r in partition if same_peer(r)]
                else:
                    lo, hi = (row[2]-1, row[2]+2) if asc else (row[2]-2, row[2]+1)
                    members = [r for r in partition if r[2] is not None and lo <= r[2] <= hi]
            if exclude == "CURRENT ROW":
                members = [r for r in members if r[0] != row[0]]
            elif exclude == "GROUP":
                members = [r for r in members if not same_peer(r)]
            elif exclude == "TIES":
                members = [r for r in members if not same_peer(r) or r[0] == row[0]]
            values = [r[0] if mode == "ROWS" else r[2] for r in members]
            text = lambda x: None if x is None else str(x)
            expected.append((str(row[0]), str(len(members)), str(sum(r[3] is not None for r in members)),
                             text(values[0] if values else None), text(values[-1] if values else None),
                             text(values[1] if len(values) >= 2 else None)))
        order_key = 'id' if mode == 'ROWS' else 'k'
        # RANGE uses the integer ordering's typed in_range operation. Large
        # bigint and floating keys are exercised separately below.
        frame = {"ROWS": "2 PRECEDING AND 1 FOLLOWING", "GROUPS": "1 PRECEDING AND 1 FOLLOWING",
                 "RANGE": "1 PRECEDING AND 2 FOLLOWING"}[mode]
        sql = (f"SELECT id,count(*) OVER w AS n,count(v) OVER w AS nonnull,first_value({order_key}) OVER w AS fst,"
               f"last_value({order_key}) OVER w AS lst,nth_value({order_key},2) OVER w AS second "
               f"FROM indexed_window_rows WINDOW w AS (PARTITION BY g ORDER BY {order_key} "
               f"{'ASC' if asc else 'DESC'} NULLS {'FIRST' if first_null else 'LAST'} "
               f"{mode} BETWEEN {frame} EXCLUDE {exclude}) ORDER BY id")
        query(sql, expected, [("id", 23), ("n", 20), ("nonnull", 20), ("fst", 23), ("lst", 23), ("second", 23)])

    try:
        query("CREATE TABLE indexed_window_rows(id int PRIMARY KEY,g int,k int,v int)", tag="CREATE TABLE")
        data = ",".join("(" + ",".join("NULL" if x is None else str(x) for x in row) + ")" for row in records)
        query("INSERT INTO indexed_window_rows VALUES " + data, tag="INSERT 0 10")
        for mode in ("ROWS", "GROUPS", "RANGE"):
            for asc, first_null in ((True, False), (False, True), (False, False)):
                for exclusion in ("NO OTHERS", "CURRENT ROW", "GROUP", "TIES"):
                    select_frame(mode, asc, first_null, exclusion)

        query("SELECT id,count(*) OVER (ORDER BY k GROUPS BETWEEN 9223372036854775807 PRECEDING "
              "AND 9223372036854775807 FOLLOWING) AS n FROM indexed_window_rows ORDER BY id",
              [(str(i), "10") for i in range(1, 11)], [("id", 23), ("n", 20)])
        query("SELECT id,nth_value(v,2147483647) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING "
              "AND CURRENT ROW EXCLUDE CURRENT ROW) AS nth FROM indexed_window_rows ORDER BY id",
              [(str(i), None) for i in range(1, 11)], [("id", 23), ("nth", 23)])
        query("SELECT count(*) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING "
              "EXCLUDE GROUP) AS n FROM indexed_window_rows", [("0",)]*10, [("n", 20)])
        query("SELECT id,count(*) OVER w AS n,count(*) FILTER (WHERE v>=30) OVER w AS filtered "
              "FROM indexed_window_rows WHERE id<=5 WINDOW w AS (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING "
              "AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) ORDER BY id",
              [(str(i),"4","3" if i<3 else "2") for i in range(1,6)],
              [("id",23),("n",20),("filtered",20)])

        query("CREATE TABLE indexed_window_numeric(id int PRIMARY KEY,x numeric,f double precision)", tag="CREATE TABLE")
        query("INSERT INTO indexed_window_numeric VALUES (1,9007199254740992,-1), (2,9007199254740993,0),"
              "(3,9007199254740994,0),(4,9007199254740997,'Infinity'),(5,NULL,'NaN'),(6,NULL,NULL)", tag="INSERT 0 6")
        query("SELECT id,count(*) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS n "
              "FROM indexed_window_numeric ORDER BY id",
              [(str(i), str(v)) for i,v in enumerate((2,3,2,1,2,2),1)], [("id", 23), ("n", 20)])
        query("SELECT id,count(*) OVER (ORDER BY f DESC NULLS LAST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS n "
              "FROM indexed_window_numeric ORDER BY id",
              [(str(i), str(v)) for i,v in enumerate((3,3,3,1,1,1),1)], [("id", 23), ("n", 20)])
        query("SELECT count(*) OVER (ORDER BY x RANGE BETWEEN -1 PRECEDING AND CURRENT ROW) "
              "FROM indexed_window_numeric", state="22013")

        query("CREATE SEQUENCE indexed_window_effects", tag="CREATE SEQUENCE")
        query("SELECT id,count(*) OVER w AS n,sum(nextval('indexed_window_effects')) OVER w AS s "
              "FROM indexed_window_rows WHERE id <= 3 WINDOW w AS (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING "
              "AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) ORDER BY id",
              [("1","2","3"),("2","2","7"),("3","2","11")], [("id",23),("n",20),("s",1700)])
        query("SELECT currval('indexed_window_effects') AS c", [("6",)], [("c",20)])

        stmt = ("SELECT id,count(*) OVER w AS n,nth_value(id,2) OVER w AS s FROM indexed_window_rows "
                "WHERE id >= $1 WINDOW w AS (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING "
                "AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) ORDER BY id")
        for threshold in (6, 10, 11):
            name = b"indexed_window"
            parse = wire.parse(stmt, name=name, oids=(23,)) if threshold == 6 else b""
            frames = wire.exchange(parse + wire.bind(name, (str(threshold).encode(),)) + wire.describe_portal() +
                                   wire.execute() + wire.packet(b"S"))
            expected = []
            selected = list(range(threshold, 11))
            for i in selected:
                others = [j for j in selected if j != i]
                expected.append((str(i), str(len(others)), str(others[1]) if len(others) >= 2 else None))
            wire.check("bound indexed frame", frames, rows=expected, fields=[("id",23),("n",20),("s",23)],
                       tag=f"SELECT {len(expected)}")
            checks += 1

        query("CREATE TABLE indexed_window_wide(id int PRIMARY KEY,payload text)", tag="CREATE TABLE")
        for start in range(0, 384, 64):
            rows = ",".join(f"({i},repeat('x',700)||'{i:03d}')" for i in range(start, start + 64))
            query("INSERT INTO indexed_window_wide VALUES " + rows, tag="INSERT 0 64")
        wide = ("SELECT id,count(*) OVER w AS n,nth_value(payload,192) OVER w AS pick "
                "FROM indexed_window_wide WINDOW w AS (ORDER BY id GROUPS BETWEEN UNBOUNDED PRECEDING "
                "AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) ORDER BY id")
        fields = [("id",23),("n",20),("pick",25)]
        expected = [(str(i),"383","x"*700 + ("192" if i<192 else "191")) for i in range(384)]
        for memory in ("16MB", "64kB"):
            query(f"SET work_mem='{memory}'", tag="SET")
            query(wide, expected, fields)
            if server:
                response = wire.send_statements("EXPLAIN (ANALYZE,FORMAT JSON,TIMING OFF) " + wide)
                rows,state,message,*_ = runner.decode_wire_result(response)
                assert state is None and len(rows) == 1, (state,message)

                def nodes(node):
                    yield node
                    for child in node.get("children", []):
                        yield from nodes(child)

                plans = [p for p in nodes(json.loads(rows[0][0])["plan"]) if p["nodeType"] == "WindowAgg"]
                assert len(plans)==1 and plans[0]["windowRowStorage"] == ("disk" if memory=="64kB" else "memory"), plans
                checks += 1
        if server:
            query("BEGIN", tag="BEGIN", ready=b"T")
            query("INSERT INTO indexed_window_wide VALUES(384,'uncommitted')", tag="INSERT 0 1", ready=b"T")
            runner.restart_ours_after_crash(server, client)
            wire = Wire(client, server["sock"])
            query(wide, expected, fields)
        print(f"{checks} checks passed for indexed window frames.")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
