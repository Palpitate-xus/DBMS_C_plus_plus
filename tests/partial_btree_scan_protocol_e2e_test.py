#!/usr/bin/env python3
"""Prove partial B-tree coverage and check the resulting visibility rules."""

from datetime import date, timedelta
import json
import socket
import sys
import uuid

from compat import pg_diff_runner as runner
from copy_protocol_e2e_test import begin_copy, finish_simple_copy
from session_setting_functions_protocol_e2e_test import Wire


def main():
    reference = sys.argv[1:] == ["--reference18"]
    assert reference or not sys.argv[1:]
    client = runner.load_protocol_client()
    server = None
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server["sock"]
        host, port = "127.0.0.1", server["port"]
    wire = Wire(client, sock)
    table = "partial_btree_" + uuid.uuid4().hex[:8]
    by_key, by_date, by_clock = (table + suffix for suffix in ("_key", "_date", "_clock"))
    threshold = 9007199254740992
    key = -9007199254740993
    clock = "timestamp '2024-03-10 13:00:00'"
    local = f"local_time = {clock}"
    zoned = "date_trunc('day', zoned_time, 'America/New_York')"
    zone = f"{zoned} = timestamptz '2024-03-10 05:00:00+00'"
    qualifying = f"event_key = {key} AND severity >= {threshold + 1} AND active AND reviewed IS NULL"
    checks = 0

    def command(sql, tag, ready=b"I"):
        nonlocal checks
        wire.command(sql, tag, ready)
        checks += 1

    def ids(where, expected, index=None, *, ready=b"I", source=None,
            check_reference_plan=False, check_local_plan=True, extended=False, candidates=None):
        nonlocal checks
        sql = f"SELECT id FROM {source or table} WHERE {where} ORDER BY id"
        mode = Wire(client, wire.sock, extended=extended)
        mode.query(sql, rows=[(str(i),) for i in expected], fields=[("id", 23)],
                   tag=f"SELECT {len(expected)}", ready=ready)
        checks += 1
        if (reference and not check_reference_plan) or (not reference and not check_local_plan):
            return
        explain = "EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) " + sql
        frames = wire.send_statements(explain)
        rows, state, message, *_ = runner.decode_wire_result(frames)
        assert state is None and len(rows) == 1 and frames[-1] == (b"Z", ready), (sql, state, message)
        result = json.loads(rows[0][0])
        nodes = [result[0]["Plan"] if reference else result["plan"]]
        assert nodes[0]["Actual Rows" if reference else "actualRows"] == len(expected), (sql, nodes[0])
        for node in nodes:
            nodes.extend(node.get("Plans" if reference else "children", []))
        if reference:
            names = [node["Index Name"] for node in nodes if "Index Name" in node]
            if index:
                assert names == [index], (sql, nodes)
            else:
                assert by_key not in names, (sql, nodes)
        else:
            reads = [(node["nodeType"], node["actualRows"]) for node in nodes if node.get("usedIndex") == "true"]
            candidates = len(expected) if candidates is None else candidates
            assert reads == ([("PartialBtreeScan", candidates)] if index else []), (sql, nodes)
        checks += 1

    try:
        command("SET TIME ZONE 'UTC'", "SET")
        command(f"CREATE TABLE {table}(id int, event_key bigint, severity bigint, active boolean, "
                "reviewed boolean, local_time timestamp, zoned_time timestamptz, pad char(900) DEFAULT 'x')", "CREATE TABLE")
        command(f"CREATE INDEX {by_key} ON {table}(event_key) "
                f"WHERE severity > {threshold} AND active AND reviewed IS NULL", "CREATE INDEX")
        seed = [
            (1, key, threshold + 1, "t", None),
            (2, key, threshold, "t", None),
            (3, key, threshold + 2, "f", None),
            (4, key, threshold + 2, None, None),
            (5, key, threshold + 2, "t", "t"),
            (6, key + 1, threshold + 2, "t", None),
            (7, key, None, "t", None),
            (8, key, threshold + 3, "t", "f"),
            (9, key, threshold + 1, "t", None),
        ]
        null = r"\N"
        payload = []
        for ident, event_key, severity, active, reviewed in seed:
            payload.append((ident, event_key, severity, active, reviewed,
                            "2024-03-10 13:00:00", "2024-03-10 17:00:00+00"))
        for i in range(240):
            day = date(2040, 1, 1) + timedelta(days=i)
            payload.append((100 + i, -i, i, "t", "f", f"{day} 13:00:00", f"{day} 17:00:00+00"))
        data = "".join("\t".join(null if value is None else str(value) for value in row) + "\n" for row in payload)
        begin_copy(client, sock, f"COPY {table}(id,event_key,severity,active,reviewed,local_time,zoned_time) "
                   "FROM STDIN", columns=7)
        sock.sendall(wire.packet(b"d", data.encode()) + wire.packet(b"c"))
        wire.check("seed partial indexes", finish_simple_copy(client, sock), tag=f"COPY {len(payload)}")

        # Manually built expression and clock indexes read existing rows.
        command(f"CREATE INDEX {by_date} ON {table} ({zoned}) "
                f"WHERE severity > {threshold} AND (active OR reviewed)", "CREATE INDEX")
        command(f"CREATE INDEX {by_clock} ON {table} (local_time) "
                "WHERE active IS NOT NULL AND reviewed = false", "CREATE INDEX")
        command(f"ANALYZE {table}", "ANALYZE")
        if reference:
            command("SET enable_seqscan = off", "SET")

        ids(qualifying, [1, 9], by_key, check_reference_plan=True)
        ids(f"{qualifying} AND severity < {threshold + 2}", [1, 9], by_key, extended=True)
        ids(f"{key} = q.event_key AND {threshold} < q.severity AND q.active = true AND q.reviewed IS NULL",
            [1, 9], by_key, source=table + " AS q")
        ids(qualifying.replace(f"event_key = {key}", f"event_key >= {key} AND event_key <= {key}"),
            [1, 9], by_key)
        ids(qualifying.replace(f"event_key = {key}", f"event_key = {key - 2}"), [], by_key)
        ids(qualifying.replace(f">= {threshold + 1}", f">= {threshold}"), [1, 2, 9], check_reference_plan=True)
        ids(qualifying.replace(" AND active", ""), [1, 3, 4, 9], check_reference_plan=True)
        ids(qualifying.replace(" AND reviewed IS NULL", ""), [1, 5, 8, 9], check_reference_plan=True)
        ids(qualifying.replace("reviewed IS NULL", "reviewed = false"), [8])
        ids(qualifying.replace("active AND reviewed", "(active OR active IS NULL) AND reviewed"), [1, 4, 9])
        ids(qualifying.replace("AND active", "AND active IS NOT NULL"), [1, 3, 9])
        ids(qualifying.replace("AND active", "AND NOT active"), [3])
        ids(f"event_key = {key} AND severity IS NULL AND active AND reviewed IS NULL", [7])

        ids(f"{zone} AND severity > {threshold} AND (active OR reviewed)", [1, 5, 6, 8, 9], by_date,
            check_reference_plan=True)
        ids(f"{zone} AND severity > {threshold} AND active", [1, 5, 6, 8, 9], by_date)
        ids(f"{zone} AND severity > {threshold} AND reviewed", [5], by_date, candidates=5)
        ids(f"{zone} AND severity > {threshold}", [1, 3, 4, 5, 6, 8, 9])
        ids(f"{zone} AND severity > {threshold} AND (active OR id=3)", [1, 3, 5, 6, 8, 9])
        ids(f"(event_key = {key} OR event_key = {key + 1}) AND severity > {threshold} "
            "AND active AND reviewed IS NULL", [1, 6, 9])
        ids(f"{zoned} >= timestamptz '2024-03-10 05:00:00+00' AND "
            f"{zoned} < timestamptz '2024-03-11 04:00:00+00' AND severity > {threshold} AND active",
            [1, 5, 6, 8, 9], by_date)
        ids(f"{local} AND active AND reviewed = false", [8], by_clock)
        ids(f"{clock} <= local_time AND local_time < timestamp '2024-03-10 13:00:00.000001' "
            "AND active IS NOT NULL AND NOT reviewed", [8], by_clock)
        ids(f"{local} AND NOT reviewed", [8])

        command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
        ids(qualifying, [1, 9], by_key, ready=b"T")
        with socket.create_connection((host, port), timeout=runner.wire_timeout()) as peer:
            if reference:
                client.startup_reference(peer, user, database, password)
            else:
                client.startup(peer, "alice", "info")
            other = Wire(client, peer)
            other.command(f"UPDATE {table} SET severity={threshold + 5} WHERE id=2", "UPDATE 1")
            other.command(f"UPDATE {table} SET active=false WHERE id=1", "UPDATE 1")
        ids(qualifying, [1, 9], ready=b"T")
        command("COMMIT", "COMMIT")
        ids(qualifying, [2, 9], by_key)

        command("BEGIN", "BEGIN", b"T")
        command("SAVEPOINT predicate_change", "SAVEPOINT", b"T")
        command(f"UPDATE {table} SET reviewed=true WHERE id=2", "UPDATE 1", b"T")
        ids(qualifying, [9], ready=b"T")
        command("ROLLBACK TO predicate_change", "ROLLBACK", b"T")
        ids(qualifying, [2, 9], ready=b"T", check_local_plan=False)
        command(f"DELETE FROM {table} WHERE id=9", "DELETE 1", b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            command("ROLLBACK", "ROLLBACK")
        ids(qualifying, [2, 9], by_key)
        command(f"REINDEX INDEX {by_key}", "REINDEX")
        command(f"REINDEX TABLE {table}", "REINDEX")
        ids(qualifying, [2, 9], by_key)
        command(f"DROP INDEX {by_key}", "DROP INDEX")
        ids(qualifying, [2, 9])

        simple = table + "_simple"
        simple_index = simple + "_key"
        command(f"CREATE TABLE {simple}(id int, event_key int, shipped boolean)", "CREATE TABLE")
        command(f"INSERT INTO {simple} VALUES (1,44,false),(2,44,true),(3,44,NULL),(4,45,false)",
                "INSERT 0 4")
        command(f"CREATE INDEX {simple_index} ON {simple}(event_key) WHERE shipped = false", "CREATE INDEX")
        ids("event_key = 44 AND NOT shipped", [1], simple_index, source=simple)
        # The legacy EXPLAIN equality scan used the partial tree without
        # checking its coverage and counted only one of these three rows.
        ids("event_key = 44", [1, 2, 3], source=simple)

        print(f"{checks} partial B-tree checks passed ({'PostgreSQL 18.6' if reference else 'local forced recovery'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
