#!/usr/bin/env python3
"""Calendar and clock RANGE offsets on retained window plans."""
from datetime import date, timedelta
import json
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
    checks = 0

    def query(sql, rows=(), fields=None, tag=None, state=None, ready=b"I"):
        nonlocal checks
        wire.check(sql, wire.send_statements(sql), rows=rows, fields=fields,
                   tag=tag if tag is not None or state else f"SELECT {len(rows)}",
                   state=state, ready=ready)
        checks += 1

    id_count = [("id", 23), ("n", 20)]

    def counts(counts_by_id):
        return [(str(i), str(n)) for i,n in enumerate(counts_by_id,1)]

    try:
        query("CREATE TABLE temporal_frames(id int PRIMARY KEY,d date,t timestamp)", tag="CREATE TABLE")
        query("INSERT INTO temporal_frames VALUES (1,'2023-01-30','2023-01-30 12:00:00'),"
              "(2,'2023-01-31','2023-01-31 01:00:00'),(3,'2023-02-28','2023-02-28 00:00:00'),"
              "(4,'2023-02-28','2023-02-28 05:00:00'),(5,'2023-02-28','2023-02-28 12:00:00'),"
              "(6,'2023-03-01','2023-03-01 00:00:00'),(7,NULL,NULL),"
              "(8,'2023-03-30','2023-03-30 12:00:00'),(9,'2023-03-31','2023-03-31 01:00:00')", tag="INSERT 0 9")
        for key, order, expected in (("d", "ASC NULLS LAST", (5,5,6,6,6,6,1,6,6)),
                                     ("t", "ASC NULLS LAST", (5,5,6,6,6,6,1,4,4)),
                                     ("t", "DESC NULLS FIRST", (3,3,6,6,6,6,1,5,5))):
            query(f"SELECT id,count(*) OVER (ORDER BY {key} {order} RANGE BETWEEN '1 month' PRECEDING "
                  "AND '1 month' FOLLOWING) AS n FROM temporal_frames ORDER BY id", counts(expected), id_count)

        # Jan 30 at noon and Jan 31 at 01:00 both advance to February 28.
        # PostgreSQL's already advanced boundary is not moved backward.
        query("SELECT id,count(*) OVER w AS n,first_value(id) OVER w AS fst,last_value(id) OVER w AS lst "
              "FROM temporal_frames WINDOW w AS (ORDER BY t RANGE BETWEEN '1 month' FOLLOWING "
              "AND '1 month' FOLLOWING) ORDER BY id",
              [(str(i), "1", "5", "5") if i in (1,2) else ("7","1","7","7") if i==7
               else (str(i), "0",None,None) for i in range(1,10)],
              [("id",23),("n",20),("fst",23),("lst",23)])
        query("SELECT id,count(*) OVER (ORDER BY t DESC NULLS FIRST RANGE BETWEEN '1 month' FOLLOWING "
              "AND '1 month' FOLLOWING) AS n FROM temporal_frames ORDER BY id",
              counts((0,0,0,0,0,0,1,0,0)),id_count)
        query("SELECT id,count(*) OVER w AS n FROM temporal_frames WINDOW ordered AS (ORDER BY t),"
              "w AS (ordered RANGE BETWEEN INTERVAL '12 hours' PRECEDING AND '1 day' FOLLOWING EXCLUDE TIES) ORDER BY id",
              counts((2,1,4,4,4,2,1,2,1)),id_count)
        query("SELECT id,count(*) OVER (ORDER BY d RANGE BETWEEN '1 month -30 days' PRECEDING AND CURRENT ROW) "
              "AS n FROM temporal_frames ORDER BY id", counts((1,2,3,3,3,0,1,1,2)),id_count)
        query("SELECT id,count(*) OVER (PARTITION BY id%2 ORDER BY d RANGE BETWEEN '1 day' PRECEDING "
              "AND CURRENT ROW) AS n FROM temporal_frames ORDER BY id",
              counts((1,1,2,1,2,2,1,1,1)),id_count)

        query("SELECT count(*) OVER (ORDER BY d RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM temporal_frames",
              state="0A000")
        query("SELECT count(*) OVER (ORDER BY d RANGE BETWEEN '-1 day' PRECEDING AND CURRENT ROW) FROM temporal_frames",
              state="22013")
        query("SELECT count(*) OVER (ORDER BY d RANGE BETWEEN '1 month -31 days' PRECEDING AND CURRENT ROW) FROM temporal_frames",
              state="22013")
        query("SELECT count(*) OVER (ORDER BY d RANGE BETWEEN NULL::interval PRECEDING AND CURRENT ROW) FROM temporal_frames",
              state="22004")
        query("SELECT count(*) OVER (ORDER BY d RANGE BETWEEN '-1 day' PRECEDING AND CURRENT ROW) AS n "
              "FROM temporal_frames WHERE d IS NULL", [("1",)], [("n",20)])
        query("SELECT count(*) OVER (ORDER BY d RANGE BETWEEN '-1 day' PRECEDING AND CURRENT ROW) AS n "
              "FROM temporal_frames WHERE id=99", (), [("n",20)])

        query("SELECT id,count(*) OVER (ORDER BY t RANGE BETWEEN '1 microsecond' PRECEDING AND CURRENT ROW) AS n FROM "
              "(VALUES(1,'1999-12-31 23:59:59.999998'::timestamp),(2,'1999-12-31 23:59:59.999999'::timestamp),"
              "(3,'2000-01-01 00:00:00'::timestamp),(4,'2000-01-01 00:00:00.000002'::timestamp)) s(id,t) ORDER BY id",
              counts((1,2,2,1)),id_count)
        query("SELECT id,count(*) OVER (ORDER BY t RANGE BETWEEN '1 day' PRECEDING AND '1 day' FOLLOWING) AS n FROM "
              "(VALUES (1,'0001-01-01'::timestamp),(2,'9999-12-31'::timestamp)) s(id,t) ORDER BY id",
              counts((1,1)),id_count)
        query("SELECT id,count(*) OVER (ORDER BY t RANGE BETWEEN '1 day' PRECEDING AND CURRENT ROW) AS n FROM "
              "(VALUES(1,'infinity'::timestamp),(2,'-infinity'::timestamp),(3,'2024-01-01'::timestamp)) s(id,t) ORDER BY id",
              counts((1,1,1)),id_count)

        for distance,expected in (("1 hour", (2,1,1,2)), ("1 day", (1,1,1,1)), ("-1 day 1 hour", (2,1,1,2))):
            query(f"SELECT id,count(*) OVER (ORDER BY t RANGE BETWEEN '{distance}' PRECEDING AND CURRENT ROW) AS n "
                  "FROM (VALUES(1,'23:30'::time),(2,'00:01'::time),(3,'22:45'::time),(4,'24:00'::time)) s(id,t) ORDER BY id",
                  counts(expected),id_count)
        query("SELECT count(*) OVER (ORDER BY t RANGE BETWEEN '1 day -1 hour' PRECEDING AND CURRENT ROW) "
              "FROM (VALUES('00:01'::time)) s(t)", state="22013")

        statement = ("SELECT id,count(*) OVER (ORDER BY t RANGE BETWEEN $1 PRECEDING AND CURRENT ROW) AS n "
                     "FROM temporal_frames WHERE id <= 5 ORDER BY id")
        name = b"temporal_window"
        info = wire.exchange(wire.parse(statement,name=name) + wire.packet(b"D",b"S"+name+b"\0") + wire.packet(b"S"))
        assert [body for kind,body in info if kind==b"t"] == [struct.pack("!HI",1,1186)], info
        checks += 1
        named = ("SELECT count(*) OVER w FROM temporal_frames "
                 "WINDOW w AS (ORDER BY d RANGE BETWEEN $1 PRECEDING AND CURRENT ROW)")
        name2 = b"temporal_named_window"
        info = wire.exchange(wire.parse(named,name=name2) + wire.packet(b"D",b"S"+name2+b"\0") + wire.packet(b"S"))
        assert [body for kind,body in info if kind==b"t"] == [struct.pack("!HI",1,1186)], info
        checks += 1
        for bound,expected in ((b"1 day",(1,2,1,2,3)),(b"1 microsecond",(1,1,1,1,1))):
            response = wire.exchange(wire.bind(name,(bound,)) + wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            wire.check("retained interval offset",response,rows=counts(expected),fields=id_count,tag="SELECT 5")
            checks += 1

        query("CREATE TABLE temporal_frames_wide(id int PRIMARY KEY,d date,payload text)", tag="CREATE TABLE")
        for start in range(0,384,64):
            rows=",".join(f"({i},'{date(2024,1,1) + timedelta(days=i)}',repeat('z',700)||'{i:03d}')"
                          for i in range(start,start+64))
            query("INSERT INTO temporal_frames_wide VALUES " + rows,tag="INSERT 0 64")
        wide = ("SELECT id,count(*) OVER w AS n,first_value(payload) OVER w AS fst FROM temporal_frames_wide "
                "WINDOW w AS (ORDER BY d RANGE BETWEEN '2 days' PRECEDING AND CURRENT ROW) ORDER BY id")
        expected = [(str(i),str(min(3,i+1)),"z"*700 + f"{max(0,i-2):03d}") for i in range(384)]
        fields = [("id",23),("n",20),("fst",25)]
        for mem in ("16MB","64kB"):
            query(f"SET work_mem='{mem}'",tag="SET")
            query(wide,expected,fields)
            if server:
                result = wire.send_statements("EXPLAIN (ANALYZE,FORMAT JSON,TIMING OFF) " + wide)
                rows,state,message,*_ = runner.decode_wire_result(result)
                assert state is None and len(rows)==1,(state,message)

                def nodes(node):
                    yield node
                    for child in node.get("children",[]): yield from nodes(child)

                plans=[n for n in nodes(json.loads(rows[0][0])["plan"]) if n["nodeType"]=="WindowAgg"]
                assert len(plans)==1 and plans[0]["windowRowStorage"]==("disk" if mem=="64kB" else "memory"),plans
                checks += 1
        if server:
            query("BEGIN",tag="BEGIN",ready=b"T")
            query("INSERT INTO temporal_frames_wide VALUES (384,'2024-01-01','uncommitted')",tag="INSERT 0 1",ready=b"T")
            runner.restart_ours_after_crash(server,client)
            wire = Wire(client,server["sock"])
            query(wide,expected,fields)
        print(f"{checks} checks passed for temporal window RANGE.")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
