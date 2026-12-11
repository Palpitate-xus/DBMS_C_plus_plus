#!/usr/bin/env python3
"""DISTINCT ON keeps the first typed row in each ordered peer group."""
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
    count = 0

    def query(statement, rows=(), fields=None, tag=None, state=None, ready=b"I"):
        nonlocal count
        wire.check(statement, wire.send_statements(statement), rows=rows, fields=fields,
                   tag=tag if tag is not None or state else f"SELECT {len(rows)}",
                   state=state, ready=ready)
        count += 1

    table = " FROM distinct_on_rows"

    def ids(statement, expected):
        query(statement, [(str(i),) for i in expected], [("id", 23)])

    try:
        query("CREATE TABLE distinct_on_rows(k int,p int,id int PRIMARY KEY)", tag="CREATE TABLE")
        query("INSERT INTO distinct_on_rows VALUES (1,2,10),(1,2,12),(2,1,13),(2,1,14),"
              "(1,1,15),(NULL,2,16),(NULL,2,17)", tag="INSERT 0 7")
        ids("SELECT DISTINCT ON (k) id" + table + " ORDER BY k,id DESC", [15, 14, 17])
        ids("SELECT DISTINCT ON (ARRAY[ROW(k,p)]) id" + table +
            " ORDER BY ARRAY[ROW(k,p)],id DESC", [15, 12, 14, 17])
        ids("SELECT DISTINCT ON (k,k,p) id" + table +
            " ORDER BY p,k,id DESC,k DESC", [15, 14, 12, 17])
        ids("SELECT DISTINCT ON (k) id" + table +
            " ORDER BY k DESC NULLS FIRST,id LIMIT 2 OFFSET 1", [13, 10])
        for key in ("x", "1"):
            query(f"SELECT DISTINCT ON ({key}) k+1 AS x,id" + table + " ORDER BY x,id DESC",
                  [("2", "15"), ("3", "14"), (None, "17")], [("x", 23), ("id", 23)])
        query("SELECT DISTINCT ON (k) p AS k,id" + table + " ORDER BY k,id DESC",
              [("1", "15"), ("2", "17")], [("k", 23), ("id", 23)])
        query("SELECT DISTINCT ON (k) p AS k,id" + table +
              " ORDER BY distinct_on_rows.k,id DESC", state="42P10")
        for bad in ("ORDER BY id,k", "ORDER BY k,id", "ORDER BY k,id,p"):
            query("SELECT DISTINCT ON (k,p) id" + table + " " + bad + " LIMIT 0", state="42P10")
        query("SELECT DISTINCT ON (0) id" + table, state="42P10")
        query("SELECT DISTINCT ON (-1) id" + table, state="42P10")
        query("SELECT DISTINCT ON (2147483648) id" + table, state="42601")
        query("SELECT DISTINCT ON ('word') id" + table, state="42601")
        query("SELECT DISTINCT ON () id" + table, state="42601")
        query("SELECT DISTINCT ON (k,) id" + table, state="42601")
        query("SELECT DISTINCT ON (k) id" + table + " FOR UPDATE", state="0A000")
        query("SELECT DISTINCT ON (a) k AS a,id AS a" + table, state="42702")
        query("SELECT DISTINCT ON (a) k AS a,k AS b" + table + " ORDER BY b", state="42P10")
        query("SELECT k,p FROM (SELECT DISTINCT ON (k,p) k,p" + table +
              " ORDER BY k FETCH FIRST 1 ROW WITH TIES) first_groups ORDER BY p",
              [("1", "1"), ("1", "2")], [("k", 23), ("p", 23)])
        # Without ORDER BY the picked id is not part of the contract.
        query("SELECT count(*) AS n FROM (SELECT DISTINCT ON (k) id" + table + ") unique_k",
              [("3",)], [("n", 20)])
        query("SELECT DISTINCT ON (count(*)) k,count(*) AS n" + table +
              " GROUP BY k ORDER BY n,k", [("2", "2"), ("1", "3")],
              [("k", 23), ("n", 20)])
        query("SELECT DISTINCT ON (k) k,sum(id) OVER (PARTITION BY k ORDER BY id) AS total" +
              table + " ORDER BY k,id DESC", [("1", "37"), ("2", "27"), (None, "33")],
              [("k", 23), ("total", 20)])
        query("SELECT DISTINCT ON (k,row_number() OVER (ORDER BY id)%2) k" + table + " ORDER BY k",
              [("1",), ("1",), ("2",), ("2",), (None,), (None,)], [("k", 23)])
        ids("(SELECT DISTINCT ON (k) id" + table + " ORDER BY k,id DESC) "
            "UNION ALL SELECT 21 ORDER BY 1 DESC", [21, 17, 15, 14])
        query("CREATE SEQUENCE distinct_on_calls", tag="CREATE SEQUENCE")
        query("SELECT DISTINCT ON (nextval('distinct_on_calls')%2) "
              "nextval('distinct_on_calls')%2 AS d,id" + table + " ORDER BY d,id",
              [("0", "12"), ("1", "10")], [("d", 20), ("id", 23)])
        query("SELECT currval('distinct_on_calls') AS n", [("7",)], [("n", 20)])
        query("SELECT DISTINCT ON (k) k,nextval('distinct_on_calls') AS n" + table +
              " ORDER BY k,id DESC LIMIT 2", [("1", "8"), ("2", "9")],
              [("k", 23), ("n", 20)])
        query("SELECT DISTINCT ON (a) nextval('distinct_on_calls')%2 AS a,"
              "nextval('distinct_on_calls')%2 AS b" + table + " ORDER BY b LIMIT 0",
              state="42P10")
        query("SELECT currval('distinct_on_calls') AS n", [("9",)], [("n", 20)])

        query("CREATE ROLE distinct_on_reader", tag="CREATE ROLE")
        query("GRANT SELECT (id) ON distinct_on_rows TO distinct_on_reader", tag="GRANT")
        query("SET ROLE distinct_on_reader", tag="SET")
        ids("SELECT DISTINCT ON (id) id" + table + " ORDER BY id", [10, 12, 13, 14, 15, 16, 17])
        query("SELECT DISTINCT ON (k) id" + table, state="42501")
        query("RESET ROLE", tag="RESET")

        bad = "SELECT DISTINCT ON (k) id" + table + " ORDER BY id"
        messages = wire.exchange(wire.parse(bad) + wire.packet(b"D", b"S\0") + wire.packet(b"S"))
        wire.check("Parse and Describe reject the wrong prefix", messages, tag=None, state="42P10")
        count += 1
        prepared = "SELECT DISTINCT ON (k) id" + table + " WHERE id >= $1 ORDER BY k,id DESC"
        for threshold, expected in ((10, [15, 14, 17]), (16, [17]), (99, [])):
            parse = wire.parse(prepared, name=b"distinct_on", oids=(23,)) if threshold == 10 else b""
            messages = wire.exchange(parse + wire.bind(b"distinct_on", (str(threshold).encode(),)) +
                                     wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            wire.check("bind threshold", messages, rows=[(str(i),) for i in expected],
                       fields=[("id", 23)], tag=f"SELECT {len(expected)}")
            count += 1

        query("CREATE TABLE distinct_on_wide(k int,id int PRIMARY KEY,payload text)", tag="CREATE TABLE")
        for start in range(0, 512, 64):
            data = ",".join(f"({i % 16},{i},repeat('x',{512 + i}))"
                            for j in range(start, start + 64) for i in [(j * 53) % 512])
            query("INSERT INTO distinct_on_wide VALUES " + data, tag="INSERT 0 64")
        statement = "SELECT DISTINCT ON (k) id FROM distinct_on_wide ORDER BY k,payload DESC,id DESC"
        wanted = list(range(496, 512))
        for memory in ("16MB", "64kB"):
            query(f"SET work_mem='{memory}'", tag="SET")
            ids(statement + " LIMIT 7 OFFSET 3", wanted[3:10])
            if server:
                frames = wire.send_statements("EXPLAIN (ANALYZE,FORMAT JSON,TIMING OFF) " + statement)
                rows, state, message, _, _ = runner.decode_wire_result(frames)
                assert state is None and len(rows) == 1, (state, message, rows)

                def nodes(root):
                    yield root
                    for child in root.get("children", []):
                        yield from nodes(child)

                plans = [item for item in nodes(json.loads(rows[0][0])["plan"]) if item.get("distinctOnKeys") == "1"]
                assert len(plans) == 1 and plans[0]["actualRows"] == len(wanted), plans
                assert plans[0]["sortMethod"] == ("memory" if memory == "16MB" else "external merge"), plans
                count += 1
        if server:
            query("BEGIN", tag="BEGIN", ready=b"T")
            query("INSERT INTO distinct_on_wide VALUES(0,512,repeat('x',1200))",
                  tag="INSERT 0 1", ready=b"T")
            query(statement + " LIMIT 1", [("512",)], [("id", 23)], ready=b"T")
            runner.restart_ours_after_crash(server, client)
            sock = server["sock"]
            wire = Wire(client, sock)
            ids(statement, wanted)
        print(f"{count} checks passed for ordered DISTINCT ON groups.")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
