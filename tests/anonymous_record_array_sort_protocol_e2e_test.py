#!/usr/bin/env python3
"""Sort real anonymous record-array datums without comparing their display text."""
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
    count = 0

    def query(label, sql, rows=(), fields=None, tag=None, state=None, ready=b"I"):
        nonlocal count
        wire.check(label, wire.send_statements(sql), rows=rows, fields=fields,
                   tag=tag if tag is not None or state else f"SELECT {len(rows)}",
                   state=state, ready=ready)
        count += 1

    def ids(label, sql, expected):
        query(label, sql, [(str(i),) for i in expected], [("id", 23)])

    # The explicit order of these array literals also checks numeric vs
    # lexical sorting, lower bounds, whole NULL and NULL inside an array.
    literals = ["'{}'", "'[0:0]={2}'", "'{2}'", "'[3:3]={2}'",
                "'{2,0}'", "'{2,NULL}'", "'{10}'", "NULL"]
    keys = [-10, 2, 10, None]
    data = {i: ((i * 7) % 4, (i * 5 + i // 4) % len(literals))
            for i in range(1, 129)}
    base = "FROM anonymous_sort_rows"
    key = "ARRAY[ROW(k,a)]"
    groups = sorted(set(data.values()))
    ascending = sorted(data, key=lambda i: (data[i], i))
    descending = sorted(data, key=lambda i: (-data[i][0], -data[i][1], i))

    try:
        query("create", "CREATE TABLE anonymous_sort_rows "
              "(id integer PRIMARY KEY,k integer,a integer[],note text)", tag="CREATE TABLE")
        for start in range(1, 129, 32):
            values = ",".join(
                f"({i},{keys[k] if keys[k] is not None else 'NULL'},"
                f"{literals[a]},repeat('x',{512 + i}))"
                for i in range(start, start + 32) for k, a in [data[i]]
            )
            query("insert", "INSERT INTO anonymous_sort_rows VALUES " + values, tag="INSERT 0 32")
        for memory in ("16MB", "64kB"):
            query(memory, f"SET work_mem='{memory}'", tag="SET")
            ids("ascending", f"SELECT id {base} ORDER BY {key},id", ascending)
            ids("descending", f"SELECT id {base} ORDER BY {key} DESC,id", descending)
            ids("nested in record", f"SELECT id {base} ORDER BY ROW({key}),id", ascending)
            ids("bounded sort", f"SELECT id {base} ORDER BY {key},id LIMIT 7 OFFSET 23",
                ascending[23:30])
            ids("ordinary ties", "SELECT id FROM ("
                f"SELECT id {base} ORDER BY {key} FETCH FIRST 1 ROW WITH TIES"
                ") selected ORDER BY id", [i for i in ascending if data[i] == groups[0]])

        ids("array key across union", "SELECT id FROM ("
            f"SELECT id,{key} AS parts {base} WHERE id % 2 = 0 UNION ALL "
            f"SELECT id,{key} AS parts {base} WHERE id % 2 = 1 ORDER BY parts,id"
            ") selected", ascending)
        ids("union ties", "SELECT id FROM ("
            f"SELECT id,{key} AS parts {base} WHERE id % 2 = 0 UNION ALL "
            f"SELECT id,{key} AS parts {base} WHERE id % 2 = 1 ORDER BY parts FETCH FIRST 1 ROW WITH TIES"
            ") selected ORDER BY id", [i for i in ascending if data[i] == groups[0]])
        grouped = [(None if k is None else str(k),
                    str(sum(index == j for index, _ in data.values())))
                   for j, k in enumerate(keys)]
        query("grouped array key", "SELECT k,count(*) AS n "
              f"{base} GROUP BY k ORDER BY ARRAY[ROW(k)]", grouped, [("k", 23), ("n", 20)])
        query("grouped array key by alias", "SELECT k,count(*) AS n,ARRAY[ROW(k,0)] AS parts "
              f"{base} GROUP BY k ORDER BY parts",
              [(k, n, '{"(' + (k or "") + ',0)"}') for k, n in grouped],
              [("k", 23), ("n", 20), ("parts", 2287)])
        query("ungrouped field in array key", f"SELECT k,count(*) {base} GROUP BY k "
              f"ORDER BY {key}", state="42803")
        grouped_sql = f"SELECT k,count(*) AS n {base} WHERE id >= $1 GROUP BY k ORDER BY ARRAY[ROW(k)]"
        statement = b"array_group_sort"
        for minimum in (1, 129, 65):
            expected = []
            for j, k in enumerate(keys):
                n = sum(i >= minimum and index == j for i, (index, _) in data.items())
                if n:
                    expected.append((None if k is None else str(k), str(n)))
            parse = wire.parse(grouped_sql, name=statement, oids=(23,)) if minimum == 1 else b""
            messages = wire.exchange(parse + wire.bind(statement, (str(minimum).encode(),)) +
                                     wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            wire.check("grouped array key with bound threshold", messages, rows=expected,
                       fields=[("k", 23), ("n", 20)], tag=f"SELECT {len(expected)}")
            count += 1
        query("window peers", f"SELECT id,dense_rank() OVER(ORDER BY {key}) AS ranking "
              f"{base} ORDER BY id",
              [(str(i), str(groups.index(data[i]) + 1)) for i in data],
              [("id", 23), ("ranking", 20)])
        query("window partitions", f"SELECT id,count(*) OVER(PARTITION BY {key}) AS n "
              f"{base} ORDER BY id",
              [(str(i), str(list(data.values()).count(data[i]))) for i in data],
              [("id", 23), ("n", 20)])

        vids = "SELECT id FROM (VALUES "
        ids("order by weight inside a record array", vids +
            "(1,10),(2,2),(3,NULL)) AS parcels(id,weight) "
            "ORDER BY ARRAY[ROW(weight,id)]", [2, 1, 3])
        ids("array NULLs, empty and NULL fields", vids +
            "(1,ARRAY[NULL::record]),(2,ARRAY[ROW(NULL::integer)]),"
            "(3,ARRAY[ROW(2)]),(4,ARRAY[]::record[]),(5,NULL::record[])"
            ") AS v(id,k) ORDER BY k NULLS LAST", [4, 3, 2, 1, 5])
        ids("unreached width mismatch", vids +
            "(1,ARRAY[ROW(2)]),(2,ARRAY[ROW(10,0)])) AS v(id,k) ORDER BY k", [1, 2])
        for right in ("ROW(2,0)", "ROW(2::bigint)"):
            query("reached incompatible record", vids +
                  f"(1,ARRAY[ROW(2)]),(2,ARRAY[{right}])) AS v(id,k) ORDER BY k", state="42804")

        # Check nested field OIDs, exact binary integers and an array with
        # a single, non-NULL record. The sort projects its original result.
        sql = f"SELECT id,ARRAY[ROW(id,id::bigint)] AS pair {base} ORDER BY {key},id LIMIT 3"
        messages = wire.exchange(wire.parse(sql) + wire.bind(result_format=1) +
                                 wire.describe_portal() + wire.execute() + wire.packet(b"S"))
        types = client.row_description_fields(messages)
        assert [(f[0], f[3], f[-1]) for f in types] == [(b"id", 23, 1), (b"pair", 2287, 1)], types
        wanted = []
        for i in ascending[:3]:
            record = struct.pack("!iIiiIiq", 2, 23, 4, i, 20, 8, i)
            array = struct.pack("!6i", 1, 0, 2249, 1, 1, len(record)) + record
            wanted.append([struct.pack("!i", i), array])
        assert client.data_row_values(messages) == wanted, messages
        assert not any(kind == b"E" for kind, _ in messages), messages
        assert [(kind, data) for kind, data in messages if kind in {b"C", b"Z"}] == [
            (b"C", b"SELECT 3\0"), (b"Z", b"I")]
        count += 1

        if server:
            query("begin", "BEGIN", tag="BEGIN", ready=b"T")
            query("uncommitted row", "INSERT INTO anonymous_sort_rows VALUES (129,-11,'{}','rollback')",
                  tag="INSERT 0 1", ready=b"T")
            runner.restart_ours_after_crash(server, client)
            sock = server["sock"]
            wire = Wire(client, sock)
            ids("cold ordering and rollback", f"SELECT id {base} ORDER BY {key},id", ascending)
        print(f"{count} checks passed for ordering anonymous record arrays.")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
