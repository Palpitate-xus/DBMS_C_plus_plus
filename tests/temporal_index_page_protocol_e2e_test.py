#!/usr/bin/env python3
"""Read chronological pages from a complete, visible scalar B-tree."""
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
    count = 0

    def query(sql, rows=(), fields=None, tag=None, state=None, ready=b"I"):
        nonlocal count
        wire.check(sql, wire.send_statements(sql), rows=rows, fields=fields,
                   tag=tag if tag or state else f"SELECT {len(rows)}", state=state, ready=ready)
        count += 1

    def plan(sql, fetched):
        nonlocal count
        if not server:
            return
        frames = wire.send_statements("EXPLAIN (ANALYZE,FORMAT JSON,TIMING OFF) " + sql)
        rows, state, message, _, _ = runner.decode_wire_result(frames)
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
            assert len(pages) == 1 and not scans and pages[0]["actualRows"] == fetched and \
                pages[0]["heapRowsFetched"] == str(fetched), (sql, tree, fetched)
        count += 1

    def ids(sql, expected, fetched, ready=b"I"):
        query(sql, [(str(i),) for i in expected], [("id", 23)], ready=ready)
        plan(sql, fetched)

    try:
        query("SET TIME ZONE 'UTC'", tag="SET")
        query("CREATE TABLE indexed_ticks(t timestamp(6) PRIMARY KEY, id int)", tag="CREATE TABLE")
        query("INSERT INTO indexed_ticks VALUES ('2000-01-01 00:00:00.000002',4),('-infinity',1),"
              "('1999-12-31 23:59:59.999999',2),('2000-01-01 00:00:00',3),('infinity',6),"
              "('2000-01-01 00:00:00.000003',5)", tag="INSERT 0 6")
        base = "SELECT id FROM indexed_ticks"
        ids(base + " ORDER BY t DESC LIMIT 2", [6, 5], 2)
        ids(base + " ORDER BY t ASC NULLS FIRST LIMIT 2 OFFSET 1", [2, 3], 3)
        ids(base + " WHERE t < '2000-01-01 00:00:00.000003' ORDER BY t DESC LIMIT 2", [4, 3], 2)
        ids(base + " WHERE timestamp '2000-01-01 00:00:00.000001' < t AND t < 'infinity' ORDER BY t LIMIT 2", [4, 5], 2)
        ids(base + " WHERE t BETWEEN '1999-12-31 23:59:59.999999' AND '2000-01-01 00:00:00' ORDER BY t DESC LIMIT 4",
            [3, 2], 2)
        ids(base + " WHERE t > 'infinity' ORDER BY t LIMIT 2", [], 0)
        ids(base + " WHERE t < '-infinity' ORDER BY t LIMIT 2", [], 0)
        ids(base + " ORDER BY t FETCH FIRST 2 ROWS WITH TIES", [1, 2], 3)
        ids(base + " ORDER BY t,id DESC LIMIT 2", [1, 2], None)
        ids(base + " ORDER BY t LIMIT 700", [1, 2, 3, 4, 5, 6], None)

        statement = base + " WHERE t < $1 ORDER BY t DESC LIMIT 2"
        name = b"ticks"
        frames = wire.exchange(wire.parse(statement, name=name, oids=(1114,)) +
                               wire.packet(b"D", b"S" + name + b"\0") + wire.packet(b"S"))
        assert [body for kind, body in frames if kind == b"t"] == [struct.pack("!HI", 1, 1114)], frames
        count += 1
        for stamp, expected in ((b"2000-01-01 00:00:00.000003", [("4",), ("3",)]),
                                (b"2000-01-01 00:00:00", [("2",), ("1",)])):
            frames = wire.exchange(wire.bind(name, (stamp,)) + wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            wire.check("new timestamp bound", frames, rows=expected, fields=[("id", 23)], tag="SELECT 2")
            count += 1
        binary = wire.packet(b"B", b"\0ticks\0" + struct.pack("!HHHiqH", 1, 1, 1, 8, 2, 0))
        frames = wire.exchange(binary + wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        wire.check("binary timestamp bound", frames, rows=[("3",), ("2",)], fields=[("id", 23)], tag="SELECT 2")
        count += 1

        query("CREATE TABLE indexed_events(id int PRIMARY KEY,t timestamptz)", tag="CREATE TABLE")
        query("INSERT INTO indexed_events VALUES (1,'2000-01-01 05:30:00+05:30'),(2,NULL),"
              "(3,'2000-01-01 00:00:00.000001+00:00'),(4,'1999-12-31 19:00:00-05:00'),"
              "(5,'2000-01-01 00:00:00.000002+00:00')", tag="INSERT 0 5")
        query("CREATE INDEX events_partial ON indexed_events(t) WHERE id=5", tag="CREATE INDEX")
        log = "SELECT id FROM indexed_events"
        ids(log + " ORDER BY t DESC NULLS LAST LIMIT 2", [5, 3], None)
        query("DROP INDEX events_partial", tag="DROP INDEX")
        query("CREATE INDEX events_by_time ON indexed_events(t DESC)", tag="CREATE INDEX")
        ids(log + " ORDER BY t DESC NULLS LAST LIMIT 2", [5, 3], 2)
        ids(log + " ORDER BY t DESC LIMIT 2", [2, 5], None)
        ids(log + " WHERE t IS NOT NULL ORDER BY t DESC LIMIT 2", [5, 3], 2)
        ids(log + " WHERE t > '1999-12-31 19:00:00-05:00' ORDER BY t DESC LIMIT 3", [5, 3], 2)
        ids(log + " WHERE id > 2 ORDER BY t DESC NULLS LAST LIMIT 2", [5, 3], None)
        ids(log + " WHERE t > timestamp '2000-01-01 00:00:00' ORDER BY t DESC LIMIT 2", [5, 3], None)
        all_times = "SELECT t FROM indexed_events ORDER BY t LIMIT 8"
        query(all_times, [("2000-01-01 00:00:00+00",)] * 2 +
              [("2000-01-01 00:00:00.000001+00",), ("2000-01-01 00:00:00.000002+00",), (None,)],
              [("t", 1184)])
        plan(all_times, None)
        ties = "SELECT t FROM indexed_events WHERE t IS NOT NULL ORDER BY t FETCH FIRST ROW WITH TIES"
        query(ties, [("2000-01-01 00:00:00+00",)] * 2, [("t", 1184)])
        plan(ties, 3)
        query("SET TIME ZONE 'America/New_York'", tag="SET")
        ids(log + " WHERE t > '1999-12-31 19:00:00' ORDER BY t DESC LIMIT 2", [5, 3], 2)
        query("SET TIME ZONE 'UTC'", tag="SET")

        query("CREATE TABLE indexed_clock(t time(6) PRIMARY KEY,id int)", tag="CREATE TABLE")
        query("INSERT INTO indexed_clock VALUES ('24:00:00',4),('00:00:00.000002',3),"
              "('00:00:00.000001',2),('00:00:00',1)", tag="INSERT 0 4")
        clock = "SELECT id FROM indexed_clock"
        ids(clock + " ORDER BY t DESC LIMIT 2", [4, 3], 2)
        ids(clock + " WHERE t < '00:00:00.000002'::time ORDER BY t DESC LIMIT 2", [2, 1], 2)
        ids(clock + " WHERE t > '24:00:00' ORDER BY t LIMIT 2", [], 0)

        query("CREATE TABLE indexed_millis(t timestamp(3) PRIMARY KEY,id int)", tag="CREATE TABLE")
        query("INSERT INTO indexed_millis VALUES ('2000-01-01 00:00:00.123',1),('2000-01-01 00:00:00.124',2)",
              tag="INSERT 0 2")
        ids("SELECT id FROM indexed_millis WHERE t < '2000-01-01 00:00:00.1234' ORDER BY t DESC LIMIT 1", [1], 1)

        query("BEGIN ISOLATION LEVEL SERIALIZABLE", tag="BEGIN", ready=b"T")
        ids(log + " ORDER BY t DESC NULLS LAST LIMIT 2", [5, 3], None, ready=b"T")
        query("ROLLBACK", tag="ROLLBACK")
        query("UPDATE indexed_events SET t='2000-01-01 00:00:00.000006+00:00' WHERE id=3", tag="UPDATE 1")
        query("DELETE FROM indexed_events WHERE id=5", tag="DELETE 1")
        query("REINDEX TABLE indexed_events", tag="REINDEX")
        latest = log + " ORDER BY t DESC NULLS LAST LIMIT 1"
        ids(latest, [3], 1)
        query("BEGIN ISOLATION LEVEL REPEATABLE READ", tag="BEGIN", ready=b"T")
        query(latest, [("3",)], [("id", 23)], ready=b"T")
        address = ("127.0.0.1", server["port"]) if server else (host, port)
        with socket.create_connection(address, timeout=runner.wire_timeout()) as writer:
            if server:
                client.startup(writer, "alice", "info")
            else:
                client.startup_reference(writer, user, db, password)
            writable = Wire(client, writer)
            newer = "UPDATE indexed_events SET t='2000-01-01 00:00:00.000010+00:00' WHERE id=4"
            writable.check(newer, writable.send_statements(newer), rows=(), tag="UPDATE 1")
            count += 1
        ids(latest, [3], None, ready=b"T")
        query("COMMIT", tag="COMMIT")
        ids(latest, [4], 1)
        if server:
            query("BEGIN", tag="BEGIN", ready=b"T")
            query("INSERT INTO indexed_events VALUES (6,'2000-01-01 00:00:00.000011+00:00')",
                  tag="INSERT 0 1", ready=b"T")
            ids(latest, [6], None, ready=b"T")
            runner.restart_ours_after_crash(server, client)
            wire = Wire(client, server["sock"])
            ids(latest, [4], 1)
        print(f"{count} checks passed for temporal index pages.")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
