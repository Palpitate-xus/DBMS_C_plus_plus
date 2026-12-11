#!/usr/bin/env python3
"""Exercise predicate-qualified ON CONFLICT against PostgreSQL 18.6."""

from concurrent.futures import ThreadPoolExecutor, TimeoutError
import socket
import sys
from threading import Event
import uuid

from compat import pg_diff_runner as runner
from session_setting_functions_protocol_e2e_test import Wire


def main():
    reference = sys.argv[1:] == ["--reference18"]
    assert reference or not sys.argv[1:]
    client = runner.load_protocol_client()
    server = None
    if reference:
        host, port, user, database, password = runner._reference_connection_settings()
    else:
        server = runner.start_ours(client)
        host, port = "127.0.0.1", server["port"]

    def connect():
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        if reference:
            client.startup_reference(sock, user, database, password)
        else:
            client.startup(sock, "alice", "info")
        return sock

    wire = Wire(client, connect() if reference else server["sock"])
    if reference:
        runner.verify_reference_version(client, wire.sock)
    table = "upsert_" + uuid.uuid4().hex[:8]
    checks = 0

    def query(sql, *, rows=(), tag=None, fields=None, state=None, ready=b"I", extended=False):
        nonlocal checks
        Wire(client, wire.sock, extended).query(sql, rows=rows, fields=fields,
            tag=None if state else (tag or f"SELECT {len(rows)}"), state=state, ready=ready)
        checks += 1

    def command(sql, tag, ready=b"I"):
        query(sql, tag=tag, ready=ready)

    def upsert(values, target="NOT shipped", action="DO UPDATE SET note=excluded.note"):
        return f"INSERT INTO {table} VALUES {values} ON CONFLICT(order_no) WHERE {target} {action}"

    def accepted(values, expected, *, target="NOT shipped", ready=b"I", extended=False):
        query(upsert(values, target) + " RETURNING id,note", rows=expected,
              fields=[("id", 23), ("note", 25)], tag=f"INSERT 0 {len(expected)}", ready=ready,
              extended=extended)

    def wait_for(sql, finish_tag, expected):
        nonlocal checks
        with connect() as peer:
            waiter = Wire(client, peer)
            waiter.command("SET lock_timeout='8s'", "SET")
            sent = Event()

            def run():
                peer.sendall(waiter.packet(b"Q", sql.encode() + b"\0"))
                sent.set()
                return client.read_until_ready(peer)

            with ThreadPoolExecutor(1) as pool:
                future = pool.submit(run)
                assert sent.wait(timeout=5), sql
                try:
                    early = future.result(timeout=0.15)
                except TimeoutError:
                    early = None
                command(finish_tag, finish_tag)
                assert early is None, (sql, early)
                waiter.check(sql, future.result(timeout=10), rows=expected,
                             tag="INSERT 0 1", fields=[("id", 23), ("note", 25)])
                checks += 1

    try:
        command(f"CREATE TABLE {table}(id int PRIMARY KEY, order_no int, shipped boolean, score int, note text)",
                "CREATE TABLE")
        command(f"CREATE UNIQUE INDEX {table}_waiting ON {table}(order_no) WHERE NOT shipped", "CREATE INDEX")
        command(f"CREATE UNIQUE INDEX {table}_ranked ON {table}(order_no) WHERE score >= 10", "CREATE INDEX")
        command(f"INSERT INTO {table} VALUES (1,40,false,0,'waiting'),(2,40,true,12,'ranked')", "INSERT 0 2")
        accepted("(10,40,false,1,'first')", [("1", "first")], target="NOT shipped AND score < 0")
        accepted("(10,40,true,15,'second')", [("2", "second")], target="NOT shipped AND score > 10", extended=True)
        accepted("(10,40,false,1,'extra condition')", [("1", "extra condition")],
                 target="NOT shipped AND note='unrelated'")
        accepted("(10,40,false,15,'both')", [("1", "both")], target="NOT shipped AND score > 10")
        query(upsert("(10,40,true,15,'other index')", action="DO NOTHING"), state="23505")
        query(upsert("(10,40,false,15,'wrong target')", "NOT shipped OR score > 10", "DO NOTHING"), state="42P10")
        query(upsert("(10,40,false,15,'unknown column')", "missing_column", "DO NOTHING"), state="42703")
        query(upsert("(10,40,false,15,'no proof')", "score", "DO NOTHING"), state="42P10")
        query(upsert("(10,40,false,15,'invalid cast')", "score > 10 AND score >= CAST('bad' AS integer)",
                     "DO NOTHING"), state="22P02")
        query(upsert("(10,40,false,15,'bad scope')", "NOT excluded.shipped"), state="42P01")
        command(upsert("(10,40,false,1,'skip')", "NOT shipped", "DO NOTHING"), "INSERT 0 0")
        command(upsert("(10,40,false,1,'action filter')", "NOT shipped",
                       "DO UPDATE SET note=excluded.note WHERE excluded.score > 1"), "INSERT 0 0")
        accepted("(10,40,true,2,'outside index')", [("10", "outside index")], target="NOT shipped")
        command(f"INSERT INTO {table} VALUES(10,43,false,0,'primary') "
                "ON CONFLICT(id) WHERE false DO NOTHING", "INSERT 0 0")
        accepted("(11,NULL,false,1,'null key'),(12,NULL,false,1,'null key')",
                 [("11", "null key"), ("12", "null key")])

        command("BEGIN", "BEGIN", b"T")
        command("SAVEPOINT before_upsert", "SAVEPOINT", b"T")
        query(upsert("(13,40,false,0,'first change'),(14,40,false,0,'same row')"), state="21000", ready=b"E")
        command("ROLLBACK TO before_upsert", "ROLLBACK", b"T")
        query(f"SELECT id,note FROM {table} WHERE order_no=40 ORDER BY id",
              rows=[("1", "both"), ("2", "second"), ("10", "outside index")], ready=b"T")
        command("COMMIT", "COMMIT")

        command("BEGIN", "BEGIN", b"T")
        command(f"INSERT INTO {table} VALUES(20,50,false,0,'in progress')", "INSERT 0 1", b"T")
        wait_for(upsert("(21,50,false,0,'after commit')") + " RETURNING id,note", "COMMIT", [("20", "after commit")])
        command("BEGIN", "BEGIN", b"T")
        command(f"UPDATE {table} SET shipped=true WHERE id=20", "UPDATE 1", b"T")
        wait_for(upsert("(22,50,false,0,'replacement')") + " RETURNING id,note", "COMMIT", [("22", "replacement")])
        command("BEGIN", "BEGIN", b"T")
        command(f"UPDATE {table} SET shipped=true WHERE id=22", "UPDATE 1", b"T")
        wait_for(upsert("(23,50,false,0,'after rollback')") + " RETURNING id,note", "ROLLBACK", [("22", "after rollback")])
        command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
        query(f"SELECT id FROM {table} WHERE order_no=51", fields=[("id", 23)], ready=b"T")
        with connect() as peer:
            Wire(client, peer).command(f"INSERT INTO {table} VALUES (24,51,false,0,'new snapshot')", "INSERT 0 1")
        query(upsert("(25,51,false,0,'conflict after snapshot')", action="DO NOTHING"), state="40001", ready=b"E")
        command("ROLLBACK", "ROLLBACK")

        extra = table + "_multi"
        command(f"CREATE TABLE {extra}(a int DEFAULT 4, b int DEFAULT 9, active boolean DEFAULT true, v int DEFAULT 8)",
                "CREATE TABLE")
        command(f"CREATE UNIQUE INDEX {extra}_active ON {extra}(a,b) WHERE active", "CREATE INDEX")
        command(f"INSERT INTO {extra} VALUES(4,9,true,1),(4,9,false,2)", "INSERT 0 2")
        query(f"INSERT INTO {extra} DEFAULT VALUES ON CONFLICT(b,a) WHERE active "
              "DO UPDATE SET v=excluded.v RETURNING v", rows=[("8",)], fields=[("v", 23)], tag="INSERT 0 1")
        query(f"INSERT INTO {extra} SELECT 4,9,true,15 ON CONFLICT(a,b) WHERE active "
              "DO UPDATE SET v=excluded.v RETURNING v", rows=[("15",)], fields=[("v", 23)], tag="INSERT 0 1")

        role = table + "_reader"
        command(f"CREATE ROLE {role}", "CREATE ROLE")
        command(f"GRANT INSERT ON {table} TO {role}", "GRANT")
        command(f"GRANT SELECT (order_no) ON {table} TO {role}", "GRANT")
        command(f"SET ROLE {role}", "SET")
        query(upsert("(99,40,false,0,'restricted')", action="DO NOTHING"), state="42501")
        command("RESET ROLE", "RESET")
        command(f"GRANT SELECT (shipped) ON {table} TO {role}", "GRANT")
        command(f"SET ROLE {role}", "SET")
        command(upsert("(99,40,false,0,'permission granted')", action="DO NOTHING"), "INSERT 0 0")
        command("RESET ROLE", "RESET")

        command("BEGIN", "BEGIN", b"T")
        accepted("(14,40,false,1,'discard on restart')", [("1", "discard on restart")], ready=b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            command("ROLLBACK", "ROLLBACK")
        query(f"SELECT note FROM {table} WHERE id=1", rows=[("both",)], fields=[("note", 25)])
        command(f"REINDEX INDEX {table}_waiting", "REINDEX")
        accepted("(14,40,false,1,'after recovery')", [("1", "after recovery")])
        accepted("(14,40,true,15,'second')", [("2", "second")], target="score >= 11::integer")
        for name, value, target, oid, match, miss, record in (
            (b"ranked_target", "(14,40,true,15,'second')", "score >= $1", 23, b"11", b"9", ("2", "second")),
            (b"waiting_target", "(14,40,false,1,'after recovery')", "shipped = $1", 16, b"f", b"t", ("1", "after recovery")),
        ):
            sql = upsert(value, target) + " RETURNING id,note"
            frames = wire.exchange(wire.parse(sql, name, (oid,)) + wire.packet(b"S"))
            assert frames == [(b"1", b""), (b"Z", b"I")], frames
            for argument in (match, miss):
                frames = wire.exchange(wire.bind(name, (argument,)) + wire.describe_portal() +
                                       wire.execute() + wire.packet(b"S"))
                if argument == match:
                    wire.check(sql, frames, rows=[record], fields=[("id", 23), ("note", 25)], tag="INSERT 0 1")
                else:
                    wire.check(sql, frames, state="42P10", tag=None)
                checks += 1
        command(f"DROP INDEX {table}_waiting", "DROP INDEX")
        query(upsert("(14,40,false,1,'no matching index')", action="DO NOTHING"), state="42P10")
        print(f"{checks} partial conflict target checks passed ({'PostgreSQL 18.6' if reference else 'local'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            wire.sock.close()


if __name__ == "__main__":
    main()
