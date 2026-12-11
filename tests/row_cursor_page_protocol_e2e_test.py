#!/usr/bin/env python3
"""Seek to a tuple cursor without counting rows rejected at its first key."""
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

    def query(sql, rows=(), fields=None, tag=None, ready=b"I"):
        nonlocal checks
        wire.check(sql, wire.send_statements(sql), rows=rows, fields=fields,
                   tag=tag or f"SELECT {len(rows)}", ready=ready)
        checks += 1

    def plan(sql, fetched, seek=True, frames=None, emitted=None):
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
        pages = [n for n in tree if n["nodeType"] in ("TemporalIndexPage", "OidIndexPage", "ZonedClockIndexPage")
                 and n.get("usedIndex") == "true"]
        heap = [n for n in tree if n["nodeType"] == "TableScan"]
        if fetched is None:
            assert not pages and heap, (sql, tree)
        else:
            assert len(pages) == 1 and not heap, (sql, tree)
            assert (pages[0].get("indexCursor") == "true") == seek and \
                pages[0]["heapRowsFetched"] == str(fetched) and \
                pages[0]["actualRows"] == (fetched if emitted is None else emitted), (sql, tree)
        checks += 1

    def ids(sql, expected, fetched, ready=b"I", seek=True):
        query(sql, [(str(i),) for i in expected], [("id", 23)], ready=ready)
        plan(sql, fetched, seek)

    try:
        query("SET TIME ZONE 'UTC'", tag="SET")
        query("CREATE TABLE cursor_events(id int PRIMARY KEY,t timestamptz,score int)", tag="CREATE TABLE")
        query("INSERT INTO cursor_events VALUES (30,'2000-01-01 00:00:00.000003+00:00',1),"
              "(31,'1999-12-31 19:00:00.000003-05:00',1),(32,'2000-01-01 05:30:00.000003+05:30',2),"
              "(33,'2000-01-01 00:00:00.000003+00:00',2),(20,'2000-01-01 00:00:00.000002+00:00',NULL),"
              "(21,'2000-01-01 00:00:00.000002+00:00',3),(11,'2000-01-01 00:00:00.000001+00:00',3),"
              "(10,'2000-01-01 00:00:00.000001+00:00',3),(1,NULL,NULL)", tag="INSERT 0 9")
        query("CREATE INDEX cursor_time ON cursor_events(t)", tag="CREATE INDEX")

        base = "SELECT id FROM cursor_events WHERE "
        desc = " ORDER BY t DESC,id DESC LIMIT 2"
        third = "'2000-01-01 00:00:00.000003+00:00'"
        second = "'2000-01-01 00:00:00.000002+00:00'"
        first = "'2000-01-01 00:00:00.000001+00:00'"
        ids(base + f"(t,id)<({third},32)" + desc, [31, 30], 7)
        ids(base + f"(t,id)<({third},32) ORDER BY t DESC,id ASC LIMIT 2", [30, 31], 7)
        past = base + f"(t,id)<({third},30)" + desc
        ids(past, [21, 20], 7)  # All four cursor peers failed. Do not cut the page short.
        ids(base + f"(t,id)<=({third},30)" + desc, [30, 21], 7)
        ids(base + "(t,id)<('2000-01-01 00:00:00.000004+00:00',1)" + desc, [33, 32], 5)
        ids(base + f"({third},32)>(t,id)" + desc, [31, 30], 7)
        ids(base + f"(t,id)>({first},10) ORDER BY t,id LIMIT 2", [11, 20], 5)
        ids(base + f"(t,id)>({third},33) ORDER BY t,id LIMIT 2", [], 4)
        ids(base + f"(t,id)<({third},32) AND t>={second}" + desc, [31, 30], 6)
        ids(base + f"(t,id)<({third},30) AND t<{third}" + desc, [21, 20], 3, seek=False)
        ids(base + f"t IS NOT NULL AND (t,id)<({third},32) ORDER BY t DESC,id DESC LIMIT 1 OFFSET 1", [30], 7)
        filtered = base + f"(t,id)<({third},32) AND score IS NOT NULL" + desc
        query(filtered, [("31",), ("30",)], [("id", 23)])
        plan(filtered, 8, emitted=7)
        ids(base + f"(t,id)<({third},NULL)" + desc, [21, 20], None)
        ids(base + f"(t,id)<({third},32) ORDER BY t,id LIMIT 2", [10, 11], None)
        ties = ("SELECT score FROM cursor_events WHERE " + f"(t,score)<({third},2) "
                "ORDER BY t DESC,score DESC FETCH FIRST ROW WITH TIES")
        query(ties, [("1",), ("1",)], [("score", 23)])
        plan(ties, 7)

        statement = base + "(t,id)<($1,$2)" + desc
        name = b"row_cursor"
        for i, (t, id_, wanted) in enumerate(((b"2000-01-01 00:00:00.000003+00:00", b"32", [31, 30]),
                                              (b"2000-01-01 00:00:00.000002+00:00", b"20", [11, 10]))):
            parse = wire.parse(statement, name=name, oids=(1184, 23)) if i == 0 else b""
            frames = wire.exchange(parse + wire.bind(name, (t, id_)) + wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            wire.check("text cursor rebind", frames, rows=[(str(n),) for n in wanted], fields=[("id", 23)], tag="SELECT 2")
            checks += 1
        value = struct.pack("!HHH", 1, 1, 2) + struct.pack("!iqiiH", 8, 3, 4, 30, 0)
        frames = wire.exchange(wire.packet(b"B", b"\0row_cursor\0" + value) +
                               wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        wire.check("binary cursor", frames, rows=[("21",), ("20",)], fields=[("id", 23)], tag="SELECT 2")
        checks += 1
        if server:
            explained = "EXPLAIN (ANALYZE,FORMAT JSON,TIMING OFF) " + statement
            plan_name = b"row_cursor_plan"
            text_bind = wire.bind(plan_name, (b"2000-01-01 00:00:00.000003+00:00", b"30"))
            parse = wire.parse(explained, name=plan_name, oids=(1184, 23))
            plan(explained, 7, frames=wire.exchange(parse + text_bind + wire.execute() + wire.packet(b"S")))
            params = struct.pack("!HHHiqiiH", 1, 1, 2, 8, 2, 4, 20, 0)
            binary_bind = wire.packet(b"B", b"\0row_cursor_plan\0" + params)
            plan(explained, 4, frames=wire.exchange(binary_bind + wire.execute() + wire.packet(b"S")))

        query("CREATE TABLE cursor_oids(id int PRIMARY KEY,k oid NOT NULL)", tag="CREATE TABLE")
        query("INSERT INTO cursor_oids VALUES (1,2147483648),(3,2147483648),(2,2147483647),"
              "(4,4294967295),(5,4294967294)", tag="INSERT 0 5")
        query("CREATE INDEX cursor_oid_idx ON cursor_oids(k)", tag="CREATE INDEX")
        ids("SELECT id FROM cursor_oids WHERE (k,id)>(2147483648::oid,3) ORDER BY k,id LIMIT 2", [5, 4], 4)
        query("CREATE TABLE cursor_clocks(id int PRIMARY KEY,t timetz NOT NULL)", tag="CREATE TABLE")
        query("INSERT INTO cursor_clocks VALUES (1,'10:00+01'),(2,'09:00+00'),(3,'10:00+01'),"
              "(4,'11:00+02'),(5,'11:00+00')", tag="INSERT 0 5")
        query("CREATE INDEX cursor_clock_idx ON cursor_clocks(t)", tag="CREATE INDEX")
        ids("SELECT id FROM cursor_clocks WHERE (t,id)>('10:00+01',3) ORDER BY t,id LIMIT 2", [2, 5], 4)

        query("BEGIN ISOLATION LEVEL REPEATABLE READ", tag="BEGIN", ready=b"T")
        query(past, [("21",), ("20",)], [("id", 23)], ready=b"T")
        address = ("127.0.0.1", server["port"]) if server else (host, port)
        with socket.create_connection(address, timeout=runner.wire_timeout()) as writer:
            if server:
                client.startup(writer, "alice", "info")
            else:
                client.startup_reference(writer, user, db, password)
            other = Wire(client, writer)
            sql = "INSERT INTO cursor_events VALUES (22,'2000-01-01 00:00:00.000002+00:00',1)"
            other.check(sql, other.send_statements(sql), rows=(), tag="INSERT 0 1")
            checks += 1
        ids(past, [21, 20], None, ready=b"T")
        query("COMMIT", tag="COMMIT")
        ids(past, [22, 21], 8)
        if server:
            query("BEGIN", tag="BEGIN", ready=b"T")
            query("INSERT INTO cursor_events VALUES (23,'2000-01-01 00:00:00.000002+00:00',1)",
                  tag="INSERT 0 1", ready=b"T")
            ids(past, [23, 22], None, ready=b"T")
            runner.restart_ours_after_crash(server, client)
            wire = Wire(client, server["sock"])
            ids(past, [22, 21], 8)

        query("CREATE TABLE dense_cursor(id int PRIMARY KEY,t timestamp NOT NULL)", tag="CREATE TABLE")
        query("INSERT INTO dense_cursor VALUES (0,'2000-01-01 00:00:00')", tag="INSERT 0 1")
        for batch in range(0, 520, 104):
            values = ",".join(f"({i+1},'2000-01-01 00:00:00.000001')" for i in range(batch, batch + 104))
            query("INSERT INTO dense_cursor VALUES " + values, tag="INSERT 0 104")
        query("CREATE INDEX dense_cursor_time ON dense_cursor(t)", tag="CREATE INDEX")
        ids("SELECT id FROM dense_cursor WHERE (t,id)<('2000-01-01 00:00:00.000001',1) "
            "ORDER BY t DESC,id DESC LIMIT 2", [0], None)
        print(f"{checks} checks passed for row cursor pages.")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
