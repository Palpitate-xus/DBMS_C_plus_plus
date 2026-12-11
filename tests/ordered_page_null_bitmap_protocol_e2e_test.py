#!/usr/bin/env python3
"""Keep an ordered row's payload and NULL bits on the same visible version."""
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

    def query(sql, rows=(), fields=None, tag=None, ready=b"I", connection=None):
        nonlocal checks
        connection = connection or wire
        connection.check(sql, connection.send_statements(sql), rows=rows, fields=fields,
                         tag=tag or f"SELECT {len(rows)}", ready=ready)
        checks += 1

    def plan(sql, fetched=None, ready=b"I"):
        nonlocal checks
        if not server:
            return
        frames = wire.send_statements("EXPLAIN (ANALYZE,FORMAT JSON,TIMING OFF) " + sql)
        rows, state, message, *_ = runner.decode_wire_result(frames)
        assert frames[-1] == (b"Z", ready) and state is None and len(rows) == 1, (sql, state, message)

        def recurse(node):
            yield node
            for child in node.get("children", []):
                yield from recurse(child)

        nodes = list(recurse(json.loads(rows[0][0])["plan"]))
        pages = [n for n in nodes if n["nodeType"] == "TemporalIndexPage" and n.get("usedIndex") == "true"]
        heap = any(n["nodeType"] == "TableScan" for n in nodes)
        if fetched is None:
            assert not pages and heap, (sql, nodes)
        else:
            assert len(pages) == 1 and not heap, (sql, nodes)
            assert int(pages[0]["heapRowsFetched"]) in fetched, (sql, pages)
        checks += 1

    def value(i, n):
        if (i, n) in ((12, 6), (11, 14)):
            return -2147483648
        return None if (i + n) % 4 == 0 else i * 100 + n

    def txt(value):
        return None if value is None else str(value)

    def expected(i):
        note = None if i % 3 == 0 else "" if i % 3 == 1 else "NULL"
        return (str(i), *(txt(value(i, n)) for n in (5, 6, 13, 14, 18)), note)

    fields = [(name, 23) for name in ("id", "p5", "p6", "p13", "p14", "p18")] + [("note", 25)]
    try:
        query("CREATE TABLE bitmap_events (id int PRIMARY KEY,t timestamptz,"
              + ",".join(f"p{j} int" for j in range(19)) + ",note text,body text)", tag="CREATE TABLE")
        values = []
        for i in (10, 6, 2, 4, 15, 9, 8, 3, 5, 11, 7, 12, 13, 16, 14, 1):
            time = f"'2025-01-01 09:00:00.{(i - 1) // 2:06d}+00'" if i != 1 else "NULL"
            nullables = ",".join(txt(value(i, n)) or "NULL" for n in range(19))
            note = "NULL" if i % 3 == 0 else "''" if i % 3 == 1 else "'NULL'"
            values.append(f"({i},{time},{nullables},{note},repeat('x',8192)||'{i}')")
        query("INSERT INTO bitmap_events VALUES " + ",".join(values), tag="INSERT 0 16")
        query("CREATE INDEX bitmap_events_t ON bitmap_events(t)", tag="CREATE INDEX")
        out = "SELECT id,p5,p6,p13,p14,p18,note FROM bitmap_events"
        order = " ORDER BY t DESC NULLS LAST,id DESC"
        latest = out + order + " LIMIT 4"
        latest_rows = [expected(i) for i in (16, 15, 14, 13)]
        query(latest, latest_rows, fields)
        plan(latest, (5,))
        offset = out + order + " LIMIT 2 OFFSET 4"
        query(offset, [expected(12), expected(11)], fields)
        plan(offset, (7,))
        # p5/p6 and p13/p14 straddle two distinct byte boundaries.
        is_null = out + " WHERE t IS NOT NULL AND p5 IS NULL AND p6 IS NOT NULL" + order + " LIMIT 1"
        query(is_null, [expected(15)], fields)
        plan(is_null, (5, 6))
        null_first = out + " ORDER BY t DESC NULLS FIRST,id DESC LIMIT 2"
        query(null_first, [expected(1), expected(16)], fields)
        plan(null_first)
        full_text = "SELECT id,length(body) AS n,right(body,2) AS ending FROM bitmap_events" + order + " LIMIT 2"
        text_fields = [("id", 23), ("n", 23), ("ending", 25)]
        text_rows = [("16", "8194", "16"), ("15", "8194", "15")]
        query(full_text, text_rows, text_fields)
        plan(full_text, (3,))

        statement = out + " WHERE t IS NOT NULL AND p6 >= $1" + order + " LIMIT 2"
        name = b"bitmap_min"
        for first, bind in ((True, wire.bind(name, (b"1500",))),
                            (False, wire.packet(b"B", b"\0bitmap_min\0" + struct.pack("!HHHiiH", 1, 1, 1, 4, 1500, 0)))):
            parse = wire.parse(statement, name=name, oids=(23,)) if first else b""
            frames = wire.exchange(parse + bind + wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            wire.check("bound ordering and NULL bitmap", frames, rows=latest_rows[:2], fields=fields, tag="SELECT 2")
            checks += 1

        query("BEGIN ISOLATION LEVEL REPEATABLE READ", tag="BEGIN", ready=b"T")
        query(latest, latest_rows, fields, ready=b"T")
        address = ("127.0.0.1", server["port"]) if server else (host, port)
        with socket.create_connection(address, timeout=runner.wire_timeout()) as writer:
            if server:
                client.startup(writer, "alice", "info")
            else:
                client.startup_reference(writer, user, database, password)
            query("UPDATE bitmap_events SET p5=NULL,p6=0,p13=NULL,p14=0,p18=NULL,note='' WHERE id=16",
                  tag="UPDATE 1", connection=Wire(client, writer))
        query(latest, latest_rows, fields, ready=b"T")
        plan(latest, ready=b"T")
        query("COMMIT", tag="COMMIT")
        committed = [("16", None, "0", None, "0", None, ""), *latest_rows[1:]]
        query(latest, committed, fields)
        plan(latest, (5,))
        if server:
            query("BEGIN", tag="BEGIN", ready=b"T")
            query("UPDATE bitmap_events SET p6=NULL,p14=-1,note=NULL,body=repeat('q',8192) WHERE id=16",
                  tag="UPDATE 1", ready=b"T")
            pending = [("16", None, None, None, "-1", None, None), *committed[1:]]
            query(latest, pending, fields, ready=b"T")
            plan(latest, ready=b"T")
            runner.restart_ours_after_crash(server, client)
            wire = Wire(client, server["sock"])
            query(latest, committed, fields)
            plan(latest, (5,))
            query(full_text, text_rows, text_fields)
            plan(full_text, (3,))
        print(f"{checks} checks passed for ordered-page NULL bitmaps.")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
