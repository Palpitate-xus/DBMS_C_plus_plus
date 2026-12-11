#!/usr/bin/env python3
"""A rejected index candidate never counts toward a filtered page."""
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
                   tag=tag if tag or state else f"SELECT {len(rows)}", state=state, ready=ready)
        checks += 1

    def check_plan(sql, rows_fetched, emitted=None, frames=None, cursor=False):
        nonlocal checks
        if not server:
            return
        if frames is None:
            frames = wire.send_statements("EXPLAIN (ANALYZE,FORMAT JSON,TIMING OFF) " + sql)
        rows, state, msg, *_ = runner.decode_wire_result(frames)
        assert state is None and len(rows) == 1, (sql, state, msg)

        def nodes(node):
            yield node
            for child in node.get("children", []):
                yield from nodes(child)

        tree = list(nodes(json.loads(rows[0][0])["plan"]))
        pages = [n for n in tree if n["nodeType"] == "TemporalIndexPage" and n.get("usedIndex") == "true"]
        heap = [n for n in tree if n["nodeType"] == "TableScan"]
        if rows_fetched is None:
            assert not pages and heap, (sql, tree)
        else:
            assert len(pages) == 1 and not heap, (sql, tree)
            page = pages[0]
            fetched = int(page["heapRowsFetched"])
            assert fetched in rows_fetched and page["actualRows"] == emitted and \
                int(page["rowsRemovedByIndexFilter"]) == fetched - emitted and \
                (page.get("indexCursor") == "true") == cursor, (sql, page)
        checks += 1

    def ids(sql, wanted, fetched, emitted=None, ready=b"I", cursor=False):
        query(sql, [(str(i),) for i in wanted], [("id", 23)], ready=ready)
        check_plan(sql, fetched, emitted=emitted, cursor=cursor)

    try:
        query("SET TIME ZONE 'UTC'", tag="SET")
        query("CREATE TABLE filter_events(id int PRIMARY KEY,t timestamptz,device int,payload text)", tag="CREATE TABLE")
        query("INSERT INTO filter_events VALUES (31,'2000-01-01 00:00:00.000003+00:00',1,'log 31'),"
              "(33,'2000-01-01 00:00:00.000003+00:00',2,'log 33'),(32,'2000-01-01 00:00:00.000003+00:00',1,'log 32'),"
              "(30,'2000-01-01 00:00:00.000003+00:00',2,'log 30'),(21,'2000-01-01 00:00:00.000002+00:00',NULL,'log 21'),"
              "(20,'2000-01-01 00:00:00.000002+00:00',1,'log 20'),(11,'2000-01-01 00:00:00.000001+00:00',2,'log 11'),"
              "(10,'2000-01-01 00:00:00.000001+00:00',1,'log 10'),(1,NULL,1,'undated')", tag="INSERT 0 9")
        query("CREATE INDEX filter_events_time ON filter_events(t)", tag="CREATE INDEX")
        base = "SELECT id FROM filter_events WHERE "
        suffix = " ORDER BY t DESC NULLS LAST,id DESC LIMIT 2"
        latest = base + "device=1" + suffix
        ids(latest, [32, 31], (5, 6), 3)
        cursor = base + "(t,id)<('2000-01-01 00:00:00.000003+00:00',31) AND device=1" + suffix
        ids(cursor, [20, 10], (8,), 4, cursor=True)
        ids(base + "t IS NOT NULL AND device BETWEEN 1 AND 1 ORDER BY t DESC,id DESC LIMIT 1 OFFSET 1", [31], (5, 6), 3)
        ids(base + "t IS NOT NULL AND device IS NULL ORDER BY t DESC,id DESC LIMIT 1", [21], (8,), 1)
        ids(base + "t IS NOT NULL AND device >= 98" + suffix, [], (8,), 0)
        ids(base + "device=1 ORDER BY t DESC,id DESC LIMIT 1", [1], None)
        ids(base + "device=1 OR device IS NULL" + suffix, [32, 31], (5,), 3)
        ids(base + "payload = 'log 31'" + suffix, [31], None)
        query(base + "device=1 AND 1/(id-id)>0" + suffix, state="22012")

        query("CREATE SEQUENCE filtered_probe", tag="CREATE SEQUENCE")
        ties = ("SELECT nextval('filtered_probe') AS v FROM filter_events WHERE device=1 "
                "ORDER BY t DESC NULLS LAST FETCH FIRST ROW WITH TIES")
        query(ties, [("1",), ("2",)], [("v", 20)])
        query("SELECT currval('filtered_probe') AS v", [("3",)], [("v", 20)])

        statement = base + "device=$1" + suffix
        name = b"device_page"
        text = wire.bind(name, (b"1",))
        binary = wire.packet(b"B", b"\0device_page\0" + struct.pack("!HHHiiH", 1, 1, 1, 4, 2, 0))
        for i, bind, wanted in ((0, text, [32, 31]), (1, binary, [33, 30])):
            parse = wire.parse(statement, name=name, oids=(23,)) if i == 0 else b""
            frames = wire.exchange(parse + bind + wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            wire.check("bound device", frames, rows=[(str(n),) for n in wanted], fields=[("id", 23)], tag="SELECT 2")
            checks += 1
        if server:
            name = b"device_explain"
            examined = "EXPLAIN (ANALYZE,FORMAT JSON,TIMING OFF) " + statement
            bind = wire.packet(b"B", b"\0device_explain\0" + struct.pack("!HHHiiH", 1, 1, 1, 4, 1, 0))
            frames = wire.exchange(wire.parse(examined, name=name, oids=(23,)) + bind + wire.execute() + wire.packet(b"S"))
            check_plan(examined, (5, 6), 3, frames=frames)

        query("BEGIN ISOLATION LEVEL REPEATABLE READ", tag="BEGIN", ready=b"T")
        query(latest, [("32",), ("31",)], [("id", 23)], ready=b"T")
        address = ("127.0.0.1", server["port"]) if server else (host, port)
        with socket.create_connection(address, timeout=runner.wire_timeout()) as writer:
            if server:
                client.startup(writer, "alice", "info")
            else:
                client.startup_reference(writer, user, db, password)
            other = Wire(client, writer)
            sql = "INSERT INTO filter_events VALUES (40,'2000-01-01 00:00:00.000004+00:00',1,'new')"
            other.check(sql, other.send_statements(sql), rows=(), tag="INSERT 0 1")
            checks += 1
        ids(latest, [32, 31], None, ready=b"T")
        query("COMMIT", tag="COMMIT")
        ids(latest, [40, 32], (6, 7), 4)
        if server:
            query("BEGIN", tag="BEGIN", ready=b"T")
            query("INSERT INTO filter_events VALUES (41,'2000-01-01 00:00:00.000005+00:00',1,'pending')",
                  tag="INSERT 0 1", ready=b"T")
            ids(latest, [41, 40], None, ready=b"T")
            runner.restart_ours_after_crash(server, client)
            wire = Wire(client, server["sock"])
            ids(latest, [40, 32], (6, 7), 4)

        query("CREATE TABLE batch_filter(id int PRIMARY KEY,t timestamp NOT NULL,device int,payload text)", tag="CREATE TABLE")
        for batch in (0, 64):
            values = ",".join(f"({i},'2000-01-01 00:00:00.{i:06d}',{7 if i in (112,115,118) else 1},repeat('x',1100))"
                              for i in range(batch, batch + 64))
            query("INSERT INTO batch_filter VALUES " + values, tag="INSERT 0 64")
        query("CREATE INDEX batch_filter_time ON batch_filter(t)", tag="CREATE INDEX")
        # The first eight index entries all fail. The second prefix must
        # fetch only the unread RIDs and keep the real qualified lookahead.
        ids("SELECT id FROM batch_filter WHERE device=7 ORDER BY t DESC,id DESC LIMIT 2", [118, 115], (16,), 3)

        query("CREATE TABLE sparse_filter(id int PRIMARY KEY,t timestamp NOT NULL,device int)", tag="CREATE TABLE")
        query("INSERT INTO sparse_filter VALUES (0,'2000-01-01 00:00:00',7)", tag="INSERT 0 1")
        for batch in range(0, 520, 104):
            values = ",".join(f"({i+1},'2000-01-01 00:00:00.000001',1)" for i in range(batch, batch + 104))
            query("INSERT INTO sparse_filter VALUES " + values, tag="INSERT 0 104")
        query("CREATE INDEX sparse_filter_time ON sparse_filter(t)", tag="CREATE INDEX")
        ids("SELECT id FROM sparse_filter WHERE device=7 ORDER BY t DESC,id DESC LIMIT 2", [0], None)
        print(f"{checks} checks passed for filtered B-tree pages.")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
