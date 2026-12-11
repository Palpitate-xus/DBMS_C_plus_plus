#!/usr/bin/env python3
"""Calendar, elapsed and zoned-clock RANGE bounds on the typed window host."""
from datetime import datetime, timedelta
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
        host, port, user, db, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, db, password)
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

    def counts(values):
        return [(str(i), str(n)) for i,n in enumerate(values,1)]

    fields = [("id",23),("n",20)]
    civil = (1,2,3,3,1,1,2,3,4,1,2,2,3,4,1,2,3,3)
    elapsed = (1,2,3,4,1,1,2,3,3,1,2,3,4,4,1,2,2,3)
    try:
        query("SET TIME ZONE 'America/New_York'",tag="SET")
        query("CREATE TABLE zoned_window_rows(id int PRIMARY KEY,g int,t timestamptz)",tag="CREATE TABLE")
        query("INSERT INTO zoned_window_rows VALUES (1,1,'2024-03-09 17:00:00+00:00'),(2,1,'2024-03-09 18:00:00+00:00'),"
              "(3,1,'2024-03-10 16:00:00+00:00'),(4,1,'2024-03-10 17:00:00+00:00'),(5,1,NULL),"
              "(6,2,'2024-11-02 16:00:00+00:00'),(7,2,'2024-11-02 17:00:00+00:00'),(8,2,'2024-11-03 16:00:00+00:00'),"
              "(9,2,'2024-11-03 17:00:00+00:00'),(10,3,'2024-03-09 07:30:00+00:00'),(11,3,'2024-03-10 06:59:59.999999+00:00'),"
              "(12,3,'2024-03-10 07:00:00+00:00'),(13,3,'2024-03-10 07:30:00+00:00'),(14,3,'2024-03-10 07:30:00.000001+00:00'),"
              "(15,4,'2024-11-02 05:30:00+00:00'),(16,4,'2024-11-03 05:30:00+00:00'),(17,4,'2024-11-03 06:30:00+00:00'),"
              "(18,4,'2024-11-03 06:30:00.000001+00:00')",tag="INSERT 0 18")
        for order,frame,wanted in (("ASC NULLS LAST","'1 day' PRECEDING AND CURRENT ROW",civil),
                                   ("ASC NULLS LAST","'24 hours' PRECEDING AND CURRENT ROW",elapsed),
                                   ("DESC NULLS FIRST","CURRENT ROW AND '1 day' FOLLOWING",civil),
                                   ("DESC NULLS FIRST","'1 day' PRECEDING AND CURRENT ROW",(3,3,2,1,1,4,3,2,1,4,4,3,2,1,3,3,2,1)),
                                   ("DESC NULLS FIRST","'24 hours' PRECEDING AND CURRENT ROW",(4,3,2,1,1,3,3,2,1,4,4,3,2,1,2,3,2,1))):
            query(f"SELECT id,count(*) OVER (PARTITION BY g ORDER BY t {order} RANGE BETWEEN {frame}) AS n "
                  "FROM zoned_window_rows ORDER BY id",counts(wanted),fields)
        query("SELECT id,last_value(id) OVER (PARTITION BY g ORDER BY t RANGE BETWEEN CURRENT ROW AND "
              "'1 day' FOLLOWING) AS chosen FROM zoned_window_rows ORDER BY id",
              [(str(i),str(pos)) for i,pos in enumerate((3,4,4,4,5,9,9,9,9,13,14,14,14,14,17,18,18,18),1)],
              [("id",23),("chosen",23)])
        # The month lands in a skipped local time. Normalize that instant
        # before applying the day, rather than shifting both in one clock.
        query("SELECT id,count(*) OVER (ORDER BY t RANGE BETWEEN CURRENT ROW AND '1 month 1 day' FOLLOWING) AS n FROM "
              "(VALUES (1,'2024-02-10 07:30:00+00:00'::timestamptz),(2,'2024-03-11 06:30:00+00:00'::timestamptz),"
              "(3,'2024-03-11 07:30:00+00:00'::timestamptz),(4,'2024-03-11 07:30:00.000001+00:00'::timestamptz)) s(id,t) ORDER BY id",
              counts((3,3,2,1)),fields)
        query("SELECT count(*) OVER (ORDER BY t RANGE BETWEEN '-1 day 1 hour' PRECEDING AND CURRENT ROW) "
              "FROM zoned_window_rows",state="22013")

        prepared = ("SELECT id,count(*) OVER w AS n FROM zoned_window_rows WHERE g<=2 "
                    "WINDOW w AS (PARTITION BY g ORDER BY t RANGE BETWEEN $1 PRECEDING AND CURRENT ROW) ORDER BY id")
        name=b"zoned_window"
        frames=wire.exchange(wire.parse(prepared,name=name)+wire.packet(b"D",b"S"+name+b"\0")+wire.packet(b"S"))
        assert [body for kind,body in frames if kind==b"t"]==[struct.pack("!HI",1,1186)],frames
        checks += 1
        for zone,interval,wanted in ((None,b"1 day",civil[:9]),(None,b"24 hours",elapsed[:9]),
                                     ("UTC",b"1 day",elapsed[:9]),("America/New_York",b"1 day",civil[:9])):
            if zone: query(f"SET TIME ZONE '{zone}'",tag="SET")
            frames=wire.exchange(wire.bind(name,(interval,))+wire.describe_portal()+wire.execute()+wire.packet(b"S"))
            wire.check("zoned frame rebind",frames,rows=counts(wanted),fields=fields,tag="SELECT 9")
            checks += 1
        query("SET TIME ZONE 5.5",tag="SET")
        query("SELECT id,count(*) OVER (PARTITION BY g ORDER BY t RANGE BETWEEN '1 day' PRECEDING AND CURRENT ROW) AS n "
              "FROM zoned_window_rows WHERE g<=2 ORDER BY id",counts(elapsed[:9]),fields)
        query("SET TIME ZONE 'Australia/Lord_Howe'",tag="SET")
        query("SELECT id,count(*) OVER (ORDER BY t RANGE BETWEEN '1 day' PRECEDING AND CURRENT ROW) AS n FROM "
              "(VALUES(1,'2024-10-05 01:30:00+00:00'::timestamptz),(2,'2024-10-05 02:00:00+00:00'::timestamptz),"
              "(3,'2024-10-06 01:30:00+00:00'::timestamptz)) s(id,t) ORDER BY id",counts((1,2,2)),fields)
        # Both sides of this political clock change are standard time.
        query("SET TIME ZONE 'Europe/Moscow'",tag="SET")
        query("SELECT id,last_value(id) OVER (ORDER BY t RANGE BETWEEN CURRENT ROW AND '1 day' FOLLOWING) AS chosen "
              "FROM (VALUES(1,'2014-10-24 21:30:00+00:00'::timestamptz),(2,'2014-10-25 21:30:00+00:00'::timestamptz),"
              "(3,'2014-10-25 22:30:00+00:00'::timestamptz),(4,'2014-10-25 22:30:00.000001+00:00'::timestamptz)) s(id,t) ORDER BY id",
              [("1","3"),("2","4"),("3","4"),("4","4")],[("id",23),("chosen",23)])

        # Identical UTC clocks with distinct retained offsets are not peers.
        clocks = ("FROM (VALUES(1,'10:00+01'::timetz),(2,'09:00+00'::timetz),(3,'09:59:59+00'::timetz),"
                  "(4,'10:00+00'::timetz),(5,'22:00-02'::timetz),(6,'01:00+14'::timetz),(7,NULL::timetz)) s(id,t)")
        for delta,wanted in (("1 hour",(1,2,3,3,1,1,1)),("0 hours",(1,1,1,1,1,1,1)),
                             ("-4 days 1 hour",(1,2,3,3,1,1,1))):
            query(f"SELECT id,count(*) OVER (ORDER BY t RANGE BETWEEN '{delta}' PRECEDING AND CURRENT ROW) AS n "
                  + clocks + " ORDER BY id",counts(wanted),fields)
        query("SELECT count(*) OVER (ORDER BY t RANGE BETWEEN '1 day -1 hour' PRECEDING AND CURRENT ROW) "
              + clocks,state="22013")

        query("SET TIME ZONE 'America/New_York'",tag="SET")
        query("CREATE TABLE zoned_window_wide(id int PRIMARY KEY,t timestamptz,payload text)",tag="CREATE TABLE")
        start=datetime(2024,3,8,0,0)
        for offset in range(0,384,64):
            rows=",".join(f"({i},'{start + timedelta(minutes=i*30)}+00:00',repeat('z',700)||'{i:03d}')"
                          for i in range(offset,offset+64))
            query("INSERT INTO zoned_window_wide VALUES " + rows,tag="INSERT 0 64")
        wide = ("SELECT id,count(*) OVER w AS n,first_value(payload) OVER w AS fst FROM zoned_window_wide "
                "WINDOW w AS (ORDER BY t RANGE BETWEEN '5 hours' PRECEDING AND CURRENT ROW) ORDER BY id")
        expected=[(str(i),str(min(i+1,11)),"z"*700+f"{max(0,i-10):03d}") for i in range(384)]
        wide_fields=[("id",23),("n",20),("fst",25)]
        for memory in ("16MB","64kB"):
            query(f"SET work_mem='{memory}'",tag="SET")
            query(wide,expected,wide_fields)
            if server:
                result=wire.send_statements("EXPLAIN (ANALYZE,FORMAT JSON,TIMING OFF) " + wide)
                rows,state,message,*_=runner.decode_wire_result(result)
                assert state is None and len(rows)==1,(state,message)

                def nodes(node):
                    yield node
                    for child in node.get("children",[]): yield from nodes(child)

                plans=[n for n in nodes(json.loads(rows[0][0])["plan"]) if n["nodeType"]=="WindowAgg"]
                assert len(plans)==1 and plans[0]["windowRowStorage"]==("disk" if memory=="64kB" else "memory"),plans
                checks += 1
        if server:
            query("BEGIN",tag="BEGIN",ready=b"T")
            query("INSERT INTO zoned_window_wide VALUES (384,'2024-03-08 00:00:00+00:00','uncommitted')",tag="INSERT 0 1",ready=b"T")
            runner.restart_ours_after_crash(server,client)
            wire=Wire(client,server["sock"])
            query("SET TIME ZONE 'America/New_York'",tag="SET")
            query(wide,expected,wide_fields)
        print(f"{checks} checks passed for zoned window RANGE.")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
