#!/usr/bin/env python3
"""Small ordered pages read only the large values required by the query."""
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

    def query(sql, rows=(), fields=None, tag=None, ready=b"I"):
        nonlocal checks
        wire.check(sql, wire.send_statements(sql), rows=rows, fields=fields,
                   tag=tag or f"SELECT {len(rows)}", ready=ready)
        checks += 1

    def plan(sql, node_type="TemporalIndexPage", fetched=4, retained=(1, 1024)):
        nonlocal checks
        if not server:
            return
        frames = wire.send_statements("EXPLAIN (ANALYZE,FORMAT JSON,TIMING OFF) " + sql)
        rows, state, message, *_ = runner.decode_wire_result(frames)
        assert state is None and len(rows) == 1, (sql, state, message)

        def nodes(node):
            yield node
            for child in node.get("children", []):
                yield from nodes(child)

        tree = list(nodes(json.loads(rows[0][0])["plan"]))
        pages = [n for n in tree if n.get("usedIndex") == "true" and n["nodeType"].endswith("IndexPage")]
        heap = any(n["nodeType"] == "TableScan" for n in tree)
        if fetched is None:
            assert not pages and heap, (sql, tree)
        else:
            assert len(pages) == 1 and not heap, (sql, tree)
            page = pages[0]
            assert page["nodeType"] == node_type and int(page["heapRowsFetched"]) == fetched, (sql, page)
            assert retained[0] <= int(page["retainedTupleBytes"]) <= retained[1], (sql, page)
        checks += 1

    try:
        query("SET work_mem='64kB'", tag="SET")
        # A secondary time index does not require a primary key on the table.
        query("CREATE TABLE page_text(id int NOT NULL,t timestamp NOT NULL,device int NOT NULL,"
              "clock timetz NOT NULL,object_id oid NOT NULL,summary text,body text)", tag="CREATE TABLE")
        summaries = {10: "'NULL'", 11: "''", 12: "NULL"}
        rows = []
        for i in (7, 12, 1, 11, 4, 5, 10, 2, 9, 3, 8, 6):
            synopsis = summaries.get(i, f"repeat('a',12000) || '{i}'")
            rows.append(f"({i},'2000-01-01 00:00:00.{min(i, 11):06d}',{i % 2},'00:00:{i:02d}+00',{i},"
                        f"{synopsis},repeat('b',45000) || '{i}')")
        query("INSERT INTO page_text VALUES " + ",".join(rows), tag="INSERT 0 12")
        for col in ("t", "clock", "object_id"):
            query(f"CREATE INDEX page_text_{col} ON page_text({col})", tag="CREATE INDEX")
        order = " ORDER BY t DESC,id DESC LIMIT 3"
        meta = "SELECT id FROM page_text" + order
        ids = [("12",), ("11",), ("10",)]
        id_field = [("id", 23)]
        query(meta, ids, id_field)
        plan(meta)
        stamp = "SELECT id,t FROM page_text" + order
        query(stamp, [("12", "2000-01-01 00:00:00.000011"), ("11", "2000-01-01 00:00:00.000011"),
                      ("10", "2000-01-01 00:00:00.00001")], id_field + [("t", 1114)])
        plan(stamp)
        for key, node in (("clock", "ZonedClockIndexPage"), ("object_id", "OidIndexPage")):
            sql = f"SELECT id FROM page_text ORDER BY {key} DESC LIMIT 3"
            query(sql, ids, id_field)
            plan(sql, node_type=node, fetched=3)
        ties = "SELECT t FROM page_text ORDER BY t DESC FETCH FIRST ROW WITH TIES"
        query(ties, [("2000-01-01 00:00:00.000011",)] * 2, [("t", 1114)])
        plan(ties, fetched=3)

        summary = "SELECT id,length(summary) AS n,right(summary,2) AS ending FROM page_text" + order
        summary_fields = id_field + [("n", 23), ("ending", 25)]
        summary_rows = [("12", None, None), ("11", "0", ""), ("10", "4", "LL")]
        query(summary, summary_rows, summary_fields)
        plan(summary, retained=(12001, 16000))  # included lookahead has a long summary
        read_summary = ("SELECT id,length(summary) AS n,right(summary,2) AS ending FROM page_text "
                        "ORDER BY t ASC LIMIT 1")
        query(read_summary, [("1", "12001", "a1")], summary_fields)
        plan(read_summary, fetched=1, retained=(12001, 16000))

        # A large selected input still consumes the budget, and an expression
        # that executes outside the page must not see a placeholder as a value.
        length_fields = id_field + [("n", 23), ("m", 23)]
        length_rows = [("12", None, "45002"), ("11", "0", "45002"), ("10", "4", "45002")]
        wide = "SELECT id,length(summary) AS n,length(body) AS m FROM page_text" + order
        query(wide, length_rows, length_fields)
        plan(wide, fetched=None)
        filtered = "SELECT id FROM page_text WHERE body=repeat('b',45000)||'8'" + order
        query(filtered, [("8",)], id_field)
        plan(filtered, fetched=None)
        sorted_summary = "SELECT id,length(summary) AS n FROM page_text ORDER BY t DESC,n NULLS LAST LIMIT 2"
        query(sorted_summary, [("11", "0"), ("12", None)], id_field + [("n", 23)])
        hidden_key = "SELECT id FROM page_text ORDER BY t,summary LIMIT 1"
        query(hidden_key, [("1",)], id_field)
        plan(hidden_key, fetched=2, retained=(24002, 25000))
        hidden_null = "SELECT id FROM page_text ORDER BY t DESC,summary NULLS LAST LIMIT 1"
        query(hidden_null, [("11",)], id_field)
        plan(hidden_null, fetched=3)
        correlated = "SELECT id,(SELECT length(p.body)) AS n FROM page_text p" + order
        query(correlated, [(i, "45002") for (i,) in ids], id_field + [("n", 23)])

        statement = "SELECT id FROM page_text WHERE device=$1" + order
        name = b"narrow_page"
        for first, bind in ((True, wire.bind(name, (b"1",))),
                            (False, wire.packet(b"B", b"\0narrow_page\0" + struct.pack("!HHHiiH", 1, 1, 1, 4, 1, 0)))):
            parse = wire.parse(statement, name=name, oids=(23,)) if first else b""
            frames = wire.exchange(parse + bind + wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            wire.check("bound narrow page", frames, rows=[("11",), ("9",), ("7",)], fields=id_field, tag="SELECT 3")
            checks += 1

        query("SET work_mem='16MB'", tag="SET")
        query(wide, length_rows, length_fields)
        plan(wide, retained=(190000, 200000))
        star = "SELECT * FROM page_text ORDER BY t ASC LIMIT 1"
        query(star, [("1", "2000-01-01 00:00:00.000001", "1", "00:00:01+00", "1", "a" * 12000 + "1", "b" * 45000 + "1")],
              id_field + [("t", 1114), ("device", 23), ("clock", 1266), ("object_id", 26),
                          ("summary", 25), ("body", 25)])
        plan(star, fetched=1, retained=(57002, 58000))

        if server:
            query("BEGIN", tag="BEGIN", ready=b"T")
            query("INSERT INTO page_text VALUES (13,'2000-01-01 00:00:01',1,'00:00:13+00',13,'new',repeat('u',45000))",
                  tag="INSERT 0 1", ready=b"T")
            query(meta, [("13",), ("12",), ("11",)], id_field, ready=b"T")
            runner.restart_ours_after_crash(server, client)
            wire = Wire(client, server["sock"])
            query("SET work_mem='64kB'", tag="SET")
            query(meta, ids, id_field)
            plan(meta)
            query(summary, summary_rows, summary_fields)
            plan(summary, retained=(12001, 16000))
            query("SET work_mem='16MB'", tag="SET")
            query(wide, length_rows, length_fields)
            plan(wide, retained=(190000, 200000))
        print(f"{checks} checks passed for ordered pages with large fields.")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
