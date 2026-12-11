#!/usr/bin/env python3
"""A single-column index supplies every boundary peer to the full page sort."""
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
    checks = 0

    def query(sql, rows=(), fields=None, tag=None, state=None, ready=b"I"):
        nonlocal checks
        wire.check(sql, wire.send_statements(sql), rows=rows, fields=fields,
                   tag=tag if tag or state else f"SELECT {len(rows)}", state=state, ready=ready)
        checks += 1

    def plan(sql, fetched, emitted=None):
        nonlocal checks
        if not server:
            return
        result = wire.send_statements("EXPLAIN (ANALYZE,FORMAT JSON,TIMING OFF) " + sql)
        rows, state, message, *_ = runner.decode_wire_result(result)
        assert state is None and len(rows) == 1, (sql, state, message)

        def nodes(root):
            yield root
            for child in root.get("children", []):
                yield from nodes(child)

        tree = list(nodes(json.loads(rows[0][0])["plan"]))
        pages = [n for n in tree if n["nodeType"] == "TemporalIndexPage" and n.get("usedIndex") == "true"]
        scans = [n for n in tree if n["nodeType"] == "TableScan"]
        if fetched is None:
            assert not pages and scans, (sql, tree)
        else:
            assert len(pages) == 1 and not scans, (sql, tree)
            assert pages[0]["orderedPrefixKeys"] == "1" and pages[0]["actualRows"] == (fetched if emitted is None else emitted) and \
                pages[0]["heapRowsFetched"] == str(fetched), (sql, pages, fetched)
        checks += 1

    def ids(sql, expected, fetched, ready=b"I"):
        query(sql, [(str(i),) for i in expected], [("id", 23)], ready=ready)
        plan(sql, fetched)

    try:
        query("SET TIME ZONE 'UTC'", tag="SET")
        query("CREATE TABLE prefix_events(id int PRIMARY KEY,t timestamptz, rank_key int, label text)",
              tag="CREATE TABLE")
        query("INSERT INTO prefix_events VALUES"
              "(30,'2000-01-01 00:00:00.000003+00:00',1,'z'),(31,'1999-12-31 19:00:00.000003-05:00',1,'a'),"
              "(32,'2000-01-01 05:30:00.000003+05:30',2,'a'),(33,'2000-01-01 00:00:00.000003+00:00',1,'a'),"
              "(20,'2000-01-01 00:00:00.000002+00:00',2,'t'),(22,'2000-01-01 00:00:00.000002+00:00',2,'c'),"
              "(23,'2000-01-01 00:00:00.000002+00:00',NULL,'b'),(21,'2000-01-01 00:00:00.000002+00:00',NULL,'s'),"
              "(10,'2000-01-01 00:00:00.000001+00:00',3,'f'),(11,'2000-01-01 00:00:00.000001+00:00',3,'d'),"
              "(2,NULL,NULL,'r'),(1,NULL,NULL,'x')", tag="INSERT 0 12")
        query("CREATE INDEX prefix_time ON prefix_events(t)", tag="CREATE INDEX")
        base = "SELECT id FROM prefix_events"
        latest = base + " ORDER BY t DESC NULLS LAST,id DESC LIMIT 1"
        ids(latest, [33], 5)
        ids(base + " ORDER BY t DESC NULLS LAST,id ASC LIMIT 2 OFFSET 1", [31, 32], 5)
        ids(base + " ORDER BY t,id DESC LIMIT 2", [11, 10], 3)
        ids(base + " ORDER BY t DESC NULLS LAST,label,id DESC LIMIT 2", [33, 32], 5)
        ids(base + " WHERE t<'2000-01-01 00:00:00.000003+00:00' ORDER BY t DESC,id DESC LIMIT 2", [23, 22], 5)
        ids(base + " WHERE t < '2000-01-01 00:00:00.000003+00:00' "
            "ORDER BY t DESC,rank_key NULLS FIRST,id DESC LIMIT 2", [23, 21], 5)
        ids(base + " ORDER BY t DESC,id DESC LIMIT 2", [2, 1], None)
        ids(base + " ORDER BY t DESC NULLS LAST,id DESC LIMIT 2 OFFSET 9", [10, 2], None)
        filtered = base + " WHERE id < 32 ORDER BY t DESC NULLS LAST,id DESC LIMIT 1"
        query(filtered, [("31",)], [("id", 23)])
        plan(filtered, 5, emitted=3)
        ids(base + " ORDER BY t DESC NULLS LAST,id + 0 ASC LIMIT 1", [30], None)
        query(base + " ORDER BY t DESC NULLS LAST,1/(id-10) LIMIT 1", state="22012")

        alias = "SELECT t AS tick,id FROM prefix_events ORDER BY tick DESC NULLS LAST,2 DESC LIMIT 1"
        query(alias, [("2000-01-01 00:00:00.000003+00", "33")], [("tick", 1184), ("id", 23)])
        plan(alias, 5)
        ranked = "SELECT rank_key FROM prefix_events ORDER BY t DESC NULLS LAST,rank_key "
        query(ranked + "FETCH FIRST ROW WITH TIES", [("1",)] * 3, [("rank_key", 23)])
        plan(ranked + "FETCH FIRST ROW WITH TIES", 5)
        query(ranked + "OFFSET 1 ROW FETCH NEXT ROW WITH TIES", [("1",)] * 2, [("rank_key", 23)])
        plan(ranked + "OFFSET 1 ROW FETCH NEXT ROW WITH TIES", 5)
        ids(base + " ORDER BY t DESC NULLS LAST,id DESC FETCH FIRST 1 ROW WITH TIES", [33], 5)

        statement = base + " WHERE t < $1 ORDER BY t DESC,id DESC LIMIT 2"
        name = b"before_prefix"
        for stamp, expected in ((b"2000-01-01 00:00:00.000003+00:00", [23, 22]),
                                (b"2000-01-01 00:00:00.000002+00:00", [11, 10])):
            parse = wire.parse(statement, name=name, oids=(1184,)) if expected[0] == 23 else b""
            frames = wire.exchange(parse + wire.bind(name, (stamp,)) + wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            wire.check("rebind page", frames, rows=[(str(i),) for i in expected], fields=[("id", 23)], tag="SELECT 2")
            checks += 1

        query("BEGIN ISOLATION LEVEL REPEATABLE READ", tag="BEGIN", ready=b"T")
        query(latest, [("33",)], [("id", 23)], ready=b"T")
        address = ("127.0.0.1", server["port"]) if server else (host, port)
        with socket.create_connection(address, timeout=runner.wire_timeout()) as writer:
            if server:
                client.startup(writer, "alice", "info")
            else:
                client.startup_reference(writer, user, db, password)
            other = Wire(client, writer)
            insert = "INSERT INTO prefix_events VALUES (34,'2000-01-01 00:00:00.000003+00:00',1,'a')"
            other.check(insert, other.send_statements(insert), rows=(), tag="INSERT 0 1")
            checks += 1
        ids(latest, [33], None, ready=b"T")
        query("COMMIT", tag="COMMIT")
        ids(latest, [34], 6)
        if server:
            query("BEGIN", tag="BEGIN", ready=b"T")
            query("INSERT INTO prefix_events VALUES (35,'2000-01-01 00:00:00.000003+00:00',1,'a')",
                  tag="INSERT 0 1", ready=b"T")
            ids(latest, [35], None, ready=b"T")
            runner.restart_ours_after_crash(server, client)
            wire = Wire(client, server["sock"])
            ids(latest, [34], 6)

        query("CREATE TABLE dense_prefix(id int PRIMARY KEY,t timestamp NOT NULL)", tag="CREATE TABLE")
        for batch in range(0, 520, 104):
            values = ",".join(f"({i},'2000-01-01 00:00:00.000003')" for i in range(batch, batch + 104))
            query("INSERT INTO dense_prefix VALUES " + values, tag="INSERT 0 104")
        query("CREATE INDEX dense_prefix_time ON dense_prefix(t)", tag="CREATE INDEX")
        ids("SELECT id FROM dense_prefix ORDER BY t DESC,id DESC LIMIT 2", [519, 518], None)
        print(f"{checks} checks passed for ordered index prefixes.")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
