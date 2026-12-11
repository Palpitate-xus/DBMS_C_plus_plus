#!/usr/bin/env python3
"""Check unique partial B-trees across key membership, writes and recovery."""

from concurrent.futures import ThreadPoolExecutor, TimeoutError
import json
import socket
import sys
from threading import Event
import uuid

from compat import pg_diff_runner as runner
from copy_protocol_e2e_test import begin_copy, finish_simple_copy
from pg_get_indexdef_protocol_e2e_test import definition, relation_oid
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
    table = "partial_unique_" + uuid.uuid4().hex[:8]
    index = table + "_current"
    checks = 0

    def query(sql, *, rows=(), fields=None, tag=None, state=None, ready=b"I", mode=None):
        nonlocal checks
        receiver = mode or wire
        receiver.query(sql, rows=rows, fields=fields, tag=tag if tag or state else f"SELECT {len(rows)}",
                       state=state, ready=ready)
        checks += 1

    def command(sql, tag, ready=b"I"):
        query(sql, tag=tag, ready=ready)

    def ids(where, expected, relation=table, ready=b"I"):
        sql = f"SELECT id FROM {relation} WHERE {where} ORDER BY id"
        query(sql, rows=[(str(i),) for i in expected], fields=[("id", 23)], ready=ready)
        return sql

    def explain(sql, rows):
        nonlocal checks
        if reference:
            return
        frames = wire.send_statements("EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) " + sql)
        cells, state, error, *_ = runner.decode_wire_result(frames)
        assert state is None and len(cells) == 1, (sql, state, error)
        nodes = [json.loads(cells[0][0])["plan"]]
        for node in nodes:
            nodes.extend(node.get("children", []))
        assert [(n["nodeType"], n["actualRows"]) for n in nodes if n.get("usedIndex") == "true"] == [
            ("PartialBtreeScan", rows)
        ], (sql, nodes)
        checks += 1

    def wait_for_key(sql, finish_tag, *, state=None, expected_tag=None):
        nonlocal checks
        with socket.create_connection((host, port), timeout=runner.wire_timeout()) as peer:
            if reference:
                client.startup_reference(peer, user, database, password)
            else:
                client.startup(peer, "alice", "info")
            waiter = Wire(client, peer)
            waiter.command("SET lock_timeout = '8s'", "SET")
            sent = Event()

            def wait():
                packet = waiter.packet(b"Q", sql.encode() + b"\0")
                peer.sendall(packet)
                sent.set()
                return client.read_until_ready(peer)

            with ThreadPoolExecutor(1) as pool:
                future = pool.submit(wait)
                assert sent.wait(timeout=5), sql
                try:
                    early = future.result(timeout=0.15)
                except TimeoutError:
                    early = None
                command(finish_tag, finish_tag)
                assert early is None, (sql, early)
                frames = future.result(timeout=10)
                waiter.check(sql, frames, tag=expected_tag, state=state)
                checks += 1

    try:
        command(f"CREATE TABLE {table}(id int, order_no int, shipped boolean, note text)", "CREATE TABLE")
        command(f"INSERT INTO {table} VALUES (1,44,false,'keep'),(2,44,true,'shipped'),"
                "(3,44,NULL,'unknown'),(4,44,true,'also shipped'),(5,45,false,'other')", "INSERT 0 5")
        command(f"CREATE INDEX {table}_all ON {table}(order_no)", "CREATE INDEX")
        command(f"CREATE UNIQUE INDEX {index} ON {table}(order_no) INCLUDE (note) WHERE shipped = false",
                "CREATE INDEX")
        oid = relation_oid(wire, index)
        query(f"SELECT indisunique, indnatts, indnkeyatts FROM pg_catalog.pg_index WHERE indexrelid='{oid}'",
              rows=[("t", "2", "1")], fields=[("indisunique", 16), ("indnatts", 21), ("indnkeyatts", 21)])
        definition(wire, oid, f"CREATE UNIQUE INDEX {index} ON public.{table} USING btree (order_no) "
                   "INCLUDE (note) WHERE (shipped = false)")
        explain(ids("order_no=44 AND NOT shipped", [1]), 1)
        ids("order_no=44", [1, 2, 3, 4])

        query(f"INSERT INTO {table} VALUES (6,44,false,'duplicate')", state="23505")
        query(f"UPDATE {table} SET shipped=false WHERE id=2", state="23505")
        query(f"UPDATE {table} SET order_no=44 WHERE id=5", state="23505")
        command(f"INSERT INTO {table} VALUES (6,44,true,'shipped'),(7,44,NULL,'unknown'),"
                "(8,NULL,false,'null key'),(9,NULL,false,'null key')", "INSERT 0 4")
        command(f"UPDATE {table} SET note='new payload' WHERE id=1", "UPDATE 1")
        command(f"UPDATE {table} SET shipped=true WHERE id=1", "UPDATE 1")
        command(f"UPDATE {table} SET shipped=false WHERE id=2", "UPDATE 1")
        explain(ids("order_no=44 AND NOT shipped", [2]), 1)
        extended = Wire(client, wire.sock, extended=True)
        query(f"INSERT INTO {table} VALUES (20,44,false,'extended duplicate')", state="23505", mode=extended)
        command(f"INSERT INTO {table} VALUES (20,44,false,'ignored') ON CONFLICT DO NOTHING", "INSERT 0 0")
        query(f"INSERT INTO {table} VALUES (20,44,false,'missing inference predicate') "
              "ON CONFLICT(order_no) DO NOTHING", state="42P10")
        query(f"INSERT INTO {table} VALUES (20,999,true,'target checked before writing') "
              "ON CONFLICT(order_no) DO UPDATE SET note='ignored'", state="42P10", mode=extended)
        command(f"INSERT INTO {table} VALUES (20,44,false,'skip'),(20,44,true,'keep') "
                "ON CONFLICT DO NOTHING", "INSERT 0 1")
        ids("id=20 AND shipped", [20])
        command(f"DELETE FROM {table} WHERE id=20", "DELETE 1")

        command("BEGIN", "BEGIN", b"T")
        command("SAVEPOINT membership", "SAVEPOINT", b"T")
        command(f"UPDATE {table} SET shipped=true WHERE id=2", "UPDATE 1", b"T")
        command(f"INSERT INTO {table} VALUES (20,44,false,'replacement')", "INSERT 0 1", b"T")
        ids("order_no=44 AND NOT shipped", [20], ready=b"T")
        command("ROLLBACK TO membership", "ROLLBACK", b"T")
        ids("order_no=44 AND NOT shipped", [2], ready=b"T")
        command("COMMIT", "COMMIT")

        command("BEGIN", "BEGIN", b"T")
        command(f"INSERT INTO {table} VALUES (20,700,false,'first writer')", "INSERT 0 1", b"T")
        wait_for_key(f"INSERT INTO {table} VALUES (21,700,false,'conflict after commit')", "COMMIT", state="23505")
        command("BEGIN", "BEGIN", b"T")
        command(f"INSERT INTO {table} VALUES (22,701,false,'will roll back')", "INSERT 0 1", b"T")
        wait_for_key(f"INSERT INTO {table} VALUES (23,701,false,'wins after rollback')", "ROLLBACK",
                     expected_tag="INSERT 0 1")
        command(f"INSERT INTO {table} VALUES (24,700,true,'move to indexed set')", "INSERT 0 1")
        command("BEGIN", "BEGIN", b"T")
        command(f"UPDATE {table} SET shipped=true WHERE id=20", "UPDATE 1", b"T")
        wait_for_key(f"UPDATE {table} SET shipped=false WHERE id=24", "COMMIT", expected_tag="UPDATE 1")
        ids("order_no=700 AND NOT shipped", [24])
        command("BEGIN", "BEGIN", b"T")
        command(f"UPDATE {table} SET shipped=true WHERE id=24", "UPDATE 1", b"T")
        wait_for_key(f"UPDATE {table} SET shipped=false WHERE id=20", "ROLLBACK", state="23505")

        doomed = table + "_history"
        command(f"CREATE TABLE {doomed}(id int, order_no int, shipped boolean)", "CREATE TABLE")
        command(f"INSERT INTO {doomed} VALUES (1,50,false),(2,50,false),(3,50,true),(4,50,NULL)",
                "INSERT 0 4")
        query(f"CREATE UNIQUE INDEX {doomed}_unique ON {doomed}(order_no) WHERE NOT shipped", state="23505")
        query(f"SELECT oid FROM pg_catalog.pg_class WHERE relname='{doomed}_unique'", fields=[("oid", 26)])
        command(f"INSERT INTO {doomed} VALUES (5,50,false)", "INSERT 0 1")
        command(f"UPDATE {doomed} SET shipped=true WHERE id=2 OR id=5", "UPDATE 2")
        command(f"CREATE UNIQUE INDEX {doomed}_unique ON {doomed}(order_no) WHERE NOT shipped", "CREATE INDEX")
        ids("order_no=50 AND NOT shipped", [1], doomed)

        multi = table + "_multi"
        command(f"CREATE TABLE {multi}(id int, customer int, reference text, enabled boolean)", "CREATE TABLE")
        command(f"CREATE UNIQUE INDEX {multi}_unique ON {multi}(customer,reference) WHERE enabled", "CREATE INDEX")
        command(f"INSERT INTO {multi} VALUES (1,10,'',true),(2,10,'',false),(3,20,'',true),"
                "(4,10,NULL,true),(5,10,NULL,true)", "INSERT 0 5")
        query(f"INSERT INTO {multi} VALUES (6,10,'',true)", state="23505")
        query(f"UPDATE {multi} SET enabled=true WHERE id=2", state="23505")
        query(f"INSERT INTO {multi} VALUES (6,10,'',true) "
              "ON CONFLICT(reference,customer) DO NOTHING", state="42P10")
        begin_copy(client, wire.sock, f"COPY {multi} FROM STDIN", columns=4)
        wire.sock.sendall(wire.packet(b"d", b"6\t10\tdifferent\tt\n7\t10\t\tt\n") + wire.packet(b"c"))
        wire.check("COPY rolls back the duplicate batch", finish_simple_copy(client, wire.sock), tag=None, state="23505")
        ids("id>=6", [], multi)

        command("BEGIN", "BEGIN", b"T")
        command(f"UPDATE {table} SET shipped=true WHERE id=2", "UPDATE 1", b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            command("ROLLBACK", "ROLLBACK")
        ids("order_no=44 AND NOT shipped", [2])
        ids("order_no=700 AND NOT shipped", [24])
        ids("order_no=701 AND NOT shipped", [23])
        query(f"INSERT INTO {table} VALUES (25,44,false,'duplicate after recovery')", state="23505")
        command(f"REINDEX INDEX {index}", "REINDEX")
        command(f"REINDEX TABLE {table}", "REINDEX")
        command(f"REINDEX TABLE {multi}", "REINDEX")
        explain(ids("order_no=44 AND NOT shipped", [2]), 1)
        query(f"INSERT INTO {multi} VALUES (6,10,'',true)", state="23505")

        command(f"ALTER TABLE {table} RENAME COLUMN shipped TO sent", "ALTER TABLE")
        query(f"INSERT INTO {table} VALUES (25,44,false,'duplicate after rename')", state="23505")
        explain(ids("order_no=44 AND NOT sent", [2]), 1)
        command(f"ALTER TABLE {table} DROP COLUMN sent", "ALTER TABLE")
        definition(wire, oid, None)
        command(f"INSERT INTO {table}(id,order_no) VALUES (25,44)", "INSERT 0 1")
        ids("order_no=44 AND id=25", [25])
        print(f"{checks} unique partial index checks passed "
              f"({'PostgreSQL 18.6' if reference else 'local forced recovery'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
