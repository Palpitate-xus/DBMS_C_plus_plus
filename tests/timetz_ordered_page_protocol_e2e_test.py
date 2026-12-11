#!/usr/bin/env python3
"""An ordered TIMETZ page uses only checked index entries where possible."""

import json
import struct

from compat.numeric_type_review import Review


def main():
    review = Review("TIMETZ_ORDERED_PAGE")
    client, sock = review.client, review.sock
    reference = review.server is None
    plans = 0

    def command(sql, tag):
        frames = client.simple_query(sock, sql)
        expected = [(b"C", tag.encode() + b"\0"), (b"Z", b"I")]
        review.record(sql, frames == expected, frames, expected)

    def nodes(node):
        yield node
        for child in node["children"]:
            yield from nodes(child)

    def page(sql, candidates):
        nonlocal plans
        if reference:
            return
        plans += 1
        label = "EXPLAIN (ANALYZE, FORMAT JSON) " + sql
        reply = review.runner.decode_wire_result(client.simple_query(sock, label))
        tree = list(nodes(json.loads(reply[0][0][0])["plan"])) if not reply[1] else []
        used = [node for node in tree if node["nodeType"] == "ZonedClockIndexPage"
                and node.get("usedIndex") == "true"]
        table = any(node["nodeType"] == "TableScan" for node in tree)
        if candidates is None:
            valid = table and not used
        else:
            valid = (not table and len(used) == 1 and used[0].get("column") == "t"
                     and used[0].get("heapRowsFetched") == str(candidates)
                     and used[0].get("actualRows") == candidates)
        seen = [(node["nodeType"], node.get("actualRows"), node.get("heapRowsFetched"))
                for node in tree]
        review.record(label, valid, seen, candidates)

    def ids(sql, expected, candidates=None):
        review.query(sql, rows=[[str(item)] for item in expected], oids=[23])
        page(sql, candidates)

    try:
        command("CREATE TABLE tp_pk(t timetz(6) PRIMARY KEY, id integer)", "CREATE TABLE")
        command("INSERT INTO tp_pk VALUES "
                "('10:00:00.124001+02',1),('09:00:00.124001+01',2),"
                "('01:00:00+15:59:59',3),('24:00:00-15:59:59',4),('11:00:00+00',5),('00:01:00+00',6)",
                "INSERT 0 6")
        base = "SELECT id AS v FROM tp_pk"
        ids(base + " ORDER BY t LIMIT 2", [3, 6], 2)
        ids(base + " ORDER BY t DESC LIMIT 3", [4, 5, 2], 3)
        ids(base + " ORDER BY t LIMIT 2 OFFSET 2", [1, 2], 4)
        ids(base + " ORDER BY t ASC NULLS FIRST FETCH FIRST 2 ROWS ONLY", [3, 6], 2)
        ids("SELECT id+0 AS v FROM tp_pk WHERE t>='10:00:00.124001+02'"
            " ORDER BY t DESC LIMIT 2 OFFSET 1", [5, 2], 3)
        ids(base + " WHERE t>'24:00:00-15:59:59' ORDER BY t LIMIT 3", [], 0)
        ids(base + " WHERE t BETWEEN '11:00:00+00' AND '11:00:00+00' ORDER BY t LIMIT 3", [5], 1)
        ids(base + " ORDER BY t FETCH FIRST 2 ROWS WITH TIES", [3, 6], 3)
        ids(base + " ORDER BY t,id LIMIT 2", [3, 6], 3)
        review.query(base + " ORDER BY t LIMIT 0", rows=[], oids=[23])

        for ordering in ("clock", "1"):
            sql = f"SELECT t AS clock,id AS v FROM tp_pk ORDER BY {ordering} DESC LIMIT 2"
            review.query(sql, rows=[["24:00:00-15:59:59", "4"], ["11:00:00+00", "5"]], oids=[1266, 23])
            page(sql, 2)

        origin_query = "SELECT t AS clock,id AS v FROM tp_pk ORDER BY clock DESC LIMIT 1"
        catalog = client.simple_query(sock, "SELECT oid FROM pg_catalog.pg_class WHERE relname='tp_pk'")
        relation_oid = int(client.data_row_values(catalog)[0][0])
        assert relation_oid > 0
        fields = [(b"clock", relation_oid, 1, 1266, 12, 6, 0), (b"v", relation_oid, 2, 23, 4, -1, 0)]
        simple = client.simple_query(sock, origin_query)
        simple_result = client.row_description_fields(simple), client.data_row_values(simple)
        simple_values = [[b"24:00:00-15:59:59", b"4"]]
        review.record("simple query column origins", simple_result == (fields, simple_values)
                      and b"".join(k for k, _ in simple) == b"TDCZ"
                      and simple[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")],
                      simple_result, (fields, simple_values))

        parse = b"page_origin\0" + origin_query.encode() + b"\0" + struct.pack("!H", 0)
        bind = b"\0page_origin\0" + struct.pack("!HHHH", 0, 0, 1, 1)
        sock.sendall(client.typed(b"P", parse) + client.typed(b"B", bind) + client.typed(b"D", b"P\0")
                     + client.typed(b"E", b"\0" + struct.pack("!I", 0)) + client.typed(b"S"))
        binary = client.read_until_ready(sock)
        binary_result = client.row_description_fields(binary), client.data_row_values(binary)
        binary_fields = [(*field[:-1], 1) for field in fields]
        binary_values = [[struct.pack("!qi", 86_400_000_000, 57_599), struct.pack("!i", 4)]]
        review.record("binary portal column origins", binary_result == (binary_fields, binary_values)
                      and b"".join(k for k, _ in binary) == b"12TDCZ"
                      and binary[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")],
                      binary_result, (binary_fields, binary_values))

        query = "SELECT id+0 AS v FROM tp_pk WHERE t>=$1 ORDER BY t LIMIT 2"
        review.parameter(query, ["10:00:00.124001+02"], [1266], [["1"], ["2"]], [23])

        command("CREATE TABLE tp_log(id integer PRIMARY KEY,t timetz(6))", "CREATE TABLE")
        command("INSERT INTO tp_log VALUES (1,'10:00:00.124001+02'),(2,NULL),"
                "(3,'24:00:00-15:59:59'),(4,'00:01:00+00')", "INSERT 0 4")
        command("CREATE INDEX tp_partial ON tp_log(t) WHERE id=1", "CREATE INDEX")
        base = "SELECT id AS v FROM tp_log"
        ids(base + " ORDER BY t LIMIT 2", [4, 1])
        command("DROP INDEX tp_partial", "DROP INDEX")
        command("CREATE INDEX tp_all ON tp_log(t DESC)", "CREATE INDEX")
        ids(base + " ORDER BY t LIMIT 2", [4, 1], 2)
        ids(base + " ORDER BY t DESC LIMIT 2", [2, 3])
        ids(base + " ORDER BY t DESC NULLS LAST LIMIT 2", [3, 1], 2)
        ids(base + " ORDER BY t LIMIT 4", [4, 1, 3, 2])
        ids(base + " WHERE t IS NOT NULL ORDER BY t DESC LIMIT 4", [3, 1, 4], 3)
        ids(base + " WHERE t>'00:01:00+00' ORDER BY t DESC LIMIT 3", [3, 1], 2)
        ids(base + " ORDER BY t LIMIT 700", [4, 1, 3, 2])
        review.query("SELECT id+0 AS v FROM tp_log ORDER BY id LIMIT 2", rows=[["1"], ["2"]], oids=[23])
        command("REINDEX TABLE tp_log", "REINDEX")
        ids(base + " ORDER BY t ASC LIMIT 2", [4, 1], 2)
        command("DROP INDEX tp_all", "DROP INDEX")
        ids(base + " ORDER BY t ASC LIMIT 2", [4, 1])

        command("CREATE TABLE tp_ties(id integer PRIMARY KEY,t timetz(6))", "CREATE TABLE")
        command("INSERT INTO tp_ties VALUES (1,'00:00:00+00'),(2,'09:00:00+01'),"
                "(3,'09:00:00+01'),(4,'09:00:00+01'),(5,'10:00:00+02'),(6,'12:00:00+00'),(7,NULL),(8,NULL)",
                "INSERT 0 8")
        command("CREATE INDEX tp_ties_time ON tp_ties(t)", "CREATE INDEX")
        base = "SELECT t AS v FROM tp_ties"
        peer_rows = [["09:00:00+01"]] * 3
        cases = (
            (" ORDER BY t FETCH FIRST 3 ROWS WITH TIES", [["00:00:00+00"], ["10:00:00+02"]] + peer_rows, 6),
            (" ORDER BY v DESC NULLS LAST OFFSET 1 ROW FETCH NEXT ROW WITH TIES", peer_rows, 5),
            (" ORDER BY t OFFSET 3 ROWS FETCH NEXT ROW WITH TIES", peer_rows[1:], 6),
            (" WHERE t>='09:00:00+01' AND t<='09:00:00+01' ORDER BY 1 FETCH FIRST ROW WITH TIES", peer_rows, 3),
            (" ORDER BY t ASC NULLS FIRST FETCH FIRST ROW WITH TIES", [[None], [None]], None),
            (" ORDER BY t OFFSET 5 ROWS FETCH NEXT ROW WITH TIES", [["12:00:00+00"]], None),
            (" ORDER BY t OFFSET 6 ROWS FETCH NEXT ROW WITH TIES", [[None], [None]], None),
        )
        for suffix, expected, candidates in cases:
            review.query(base + suffix, rows=expected, oids=[1266])
            page(base + suffix, candidates)

        command("CREATE SEQUENCE tp_ties_probe", "CREATE SEQUENCE")
        review.query("SELECT nextval('tp_ties_probe') AS v FROM tp_ties ORDER BY t FETCH FIRST 3 ROWS WITH TIES",
                     rows=[[str(value)] for value in range(1, 6)], oids=[20])
        review.query("SELECT currval('tp_ties_probe') AS v", rows=[["6"]], oids=[20])

        bound = base + " WHERE t >= $1 ORDER BY t FETCH FIRST ROW WITH TIES"
        review.parameter(bound, ["09:00:00+01"], [1266], peer_rows, [1266])
        parse = b"time_peers\0" + bound.encode() + b"\0" + struct.pack("!HI", 1, 1266)
        value = struct.pack("!qi", 32_400_000_000, -3_600)
        bind = b"\0time_peers\0" + struct.pack("!HHHi", 1, 1, 1, len(value)) + value + struct.pack("!HH", 1, 1)
        sock.sendall(client.typed(b"P", parse) + client.typed(b"B", bind) + client.typed(b"D", b"P\0")
                     + client.typed(b"E", b"\0" + struct.pack("!I", 0)) + client.typed(b"S"))
        frames = client.read_until_ready(sock)
        desc = client.row_description_fields(frames)
        rows = client.data_row_values(frames)
        review.record("binary time peers", b"".join(kind for kind, _ in frames) == b"12TDDDCZ"
                      and len(desc) == 1 and desc[0][3:] == (1266, 12, 6, 1)
                      and rows == [[value]] * 3 and frames[-2:] == [(b"C", b"SELECT 3\0"), (b"Z", b"I")],
                      (desc, rows), (1266, [[value]] * 3))

        command("INSERT INTO tp_ties VALUES " + ",".join(f"({i},'20:00:00+00')" for i in range(9, 522)), "INSERT 0 513")
        sql = base + " WHERE t IS NOT NULL ORDER BY t DESC FETCH FIRST ROW WITH TIES"
        review.query(sql, rows=[["20:00:00+00"]] * 513, oids=[1266])
        page(sql, None)
        assert plans == (0 if reference else 29), plans
        review.complete(52 + plans)
    finally:
        review.close()


if __name__ == "__main__":
    main()
