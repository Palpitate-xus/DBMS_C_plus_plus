#!/usr/bin/env python3
"""Check fresh-key insertion, the partial index's coverage, and recovery."""

from concurrent.futures import ThreadPoolExecutor, TimeoutError
from pathlib import Path
import socket
import struct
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
    table = "unique_probe_" + uuid.uuid4().hex[:8]
    index = table + "_active"
    prepared = table + "_pending"
    checks = 0

    def command(sql, tag, ready=b"I"):
        nonlocal checks
        wire.command(sql, tag, ready)
        checks += 1

    def error(sql, state, ready=b"I"):
        nonlocal checks
        wire.query(sql, tag=None, state=state, ready=ready)
        checks += 1

    def ids(condition, expected, ready=b"I"):
        nonlocal checks
        wire.query(f"SELECT id FROM {table} WHERE {condition} ORDER BY id",
                   rows=[(str(value),) for value in expected], fields=[("id", 23)],
                   tag=f"SELECT {len(expected)}", ready=ready)
        checks += 1

    def index_path(relation, index_name):
        paths = list(Path(server["dir"]).rglob(f"{relation}.idx_{index_name}"))
        assert len(paths) == 1, paths
        return paths[0]

    def coverage(path, ordinal, oid, predicate):
        nonlocal checks
        with path.open("rb") as index_file:
            header = index_file.read(4096)
        assert struct.unpack_from("=H", header, 10)[0] == 0xC559, path
        relation_id, column, key_oid, length = struct.unpack_from("=QIHH", header, 12)
        assert relation_id and (column, key_oid) == (ordinal, oid), (path, relation_id, column, key_oid)
        assert header[28:28 + length].decode().lower() == predicate, (path, header[28:28 + length])
        checks += 1
        return relation_id

    def wait_for_insert(sql, finish, finish_tag, *, state=None, tag=None):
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
                command(finish, finish_tag)
                assert early is None, (sql, early)
                waiter.check(sql, future.result(timeout=10), tag=tag, state=state)
                checks += 1

    eldest = -9223372036854775808
    newest = 9223372036854775807
    exact = 9007199254740993
    duplicate = f"INSERT INTO {table} VALUES(90,{exact},true)"
    try:
        command(f"CREATE TABLE {table}(id int, n bigint, active boolean)", "CREATE TABLE")
        command(f"INSERT INTO {table} VALUES(1,{eldest},true),(2,{exact},true),"
                f"(3,{exact},false),(4,{exact},NULL),(5,NULL,true)", "INSERT 0 5")
        command(f"CREATE UNIQUE INDEX {index} ON {table}(n) WHERE active", "CREATE INDEX")
        if server:
            path = index_path(table, index)
            relation_id = coverage(path, 1, 20, "active")

        command(f"INSERT INTO {table} VALUES(6,{newest},true)", "INSERT 0 1")
        command(f"INSERT INTO {table} VALUES(7,{exact + 1},true) ON CONFLICT(n) WHERE active DO NOTHING", "INSERT 0 1")
        command(f"INSERT INTO {table} VALUES(8,{exact + 2},true) ON CONFLICT(n) WHERE active "
                "DO UPDATE SET id=excluded.id", "INSERT 0 1")
        command(f"INSERT INTO {table} VALUES(9,NULL,true)", "INSERT 0 1")
        error(duplicate, "23505")
        error(f"INSERT INTO {table} VALUES(91,{eldest},true)", "23505")
        command(f"INSERT INTO {table} VALUES(91,{newest},true) ON CONFLICT(n) WHERE active DO NOTHING", "INSERT 0 0")
        ids(f"n={exact}", [2, 3, 4])
        ids("n IS NULL", [5, 9])

        command("BEGIN", "BEGIN", b"T")
        command("SAVEPOINT before_batch", "SAVEPOINT", b"T")
        error(f"INSERT INTO {table} VALUES(10,600,true),(11,600,true)", "23505", b"E")
        command("ROLLBACK TO before_batch", "ROLLBACK", b"T")
        ids("n=600", [], b"T")
        command(f"INSERT INTO {table} VALUES(10,600,true)", "INSERT 0 1", b"T")
        command("ROLLBACK", "ROLLBACK")
        command(f"INSERT INTO {table} VALUES(11,600,true)", "INSERT 0 1")

        command("BEGIN", "BEGIN", b"T")
        command(f"UPDATE {table} SET active=false WHERE id=11", "UPDATE 1", b"T")
        wait_for_insert(f"INSERT INTO {table} VALUES(12,600,true)", "ROLLBACK", "ROLLBACK", state="23505")
        command("BEGIN", "BEGIN", b"T")
        command(f"DELETE FROM {table} WHERE id=11", "DELETE 1", b"T")
        wait_for_insert(f"INSERT INTO {table} VALUES(13,600,true)", "COMMIT", "COMMIT", tag="INSERT 0 1")
        ids("n=600 AND active", [13])

        command("BEGIN", "BEGIN", b"T")
        command(f"INSERT INTO {table} VALUES(14,601,true)", "INSERT 0 1", b"T")
        command(f"PREPARE TRANSACTION '{prepared}'", "PREPARE TRANSACTION")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        wait_for_insert(f"INSERT INTO {table} VALUES(15,601,true)", f"COMMIT PREPARED '{prepared}'",
                        "COMMIT PREPARED", state="23505")
        ids("n=601 AND active", [14])

        command("BEGIN", "BEGIN", b"T")
        command(f"UPDATE {table} SET active=false WHERE id=2", "UPDATE 1", b"T")
        if server:
            runner.restart_ours_after_crash(server, client)
            wire.sock = server["sock"]
        else:
            command("ROLLBACK", "ROLLBACK")
        error(duplicate, "23505")
        command(f"REINDEX INDEX {index}", "REINDEX")

        if server:
            coverage(path, 1, 20, "active")
            other = table + "_other"
            other_index = other + "_active"
            wrong_column = table + "_id"
            wrong_predicate = table + "_inactive"
            legacy = other + "_legacy"
            command(f"CREATE TABLE {other}(id int, n bigint, active boolean)", "CREATE TABLE")
            command(f"CREATE UNIQUE INDEX {other_index} ON {other}(n) WHERE active", "CREATE INDEX")
            assert coverage(index_path(other, other_index), 1, 20, "active") != relation_id
            command(f"CREATE UNIQUE INDEX {wrong_column} ON {table}(id) WHERE active", "CREATE INDEX")
            command(f"CREATE UNIQUE INDEX {wrong_predicate} ON {table}(n) WHERE NOT active", "CREATE INDEX")
            command(f"CREATE INDEX {legacy} ON {other}(n, id)", "CREATE INDEX")
            for alternate, alternate_index in ((other, other_index), (table, wrong_column),
                                                (table, wrong_predicate), (other, legacy)):
                # Swap a readable but inapplicable tree into a disposable database.
                # A miss must still find the duplicate in the real table.
                temporary = path.with_suffix(".probe-swap")
                temporary.write_bytes(index_path(alternate, alternate_index).read_bytes())
                temporary.replace(path)
                error(f"INSERT INTO {table} VALUES(90,{eldest},true)", "23505")
                command(f"REINDEX INDEX {index}", "REINDEX")
                coverage(path, 1, 20, "active")

        command(f"ALTER TABLE {table} RENAME COLUMN active TO pending", "ALTER TABLE")
        error(duplicate, "23505")
        command(f"REINDEX TABLE {table}", "REINDEX")
        if server:
            coverage(path, 1, 20, "pending")
        command(f"INSERT INTO {table} VALUES(16,602,true) ON CONFLICT(n) WHERE pending DO NOTHING", "INSERT 0 1")
        command(f"TRUNCATE {table}", "TRUNCATE TABLE")
        command(duplicate, "INSERT 0 1")
        error(duplicate, "23505")
        ids(f"n={exact}", [90])

        snapshot_table = table + "_snapshot"
        snapshot_index = snapshot_table + "_active"
        command(f"CREATE TABLE {snapshot_table}(id int, n int, active boolean)", "CREATE TABLE")
        command("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", b"T")
        wire.query(f"SELECT id FROM {snapshot_table}", tag="SELECT 0", fields=[("id", 23)], ready=b"T")
        checks += 1
        with connect() as peer:
            Wire(client, peer).command(f"INSERT INTO {snapshot_table} VALUES(1,42,true)", "INSERT 0 1")
            checks += 1
        command(f"CREATE UNIQUE INDEX {snapshot_index} ON {snapshot_table}(n) WHERE active", "CREATE INDEX", b"T")
        command("COMMIT", "COMMIT")
        wire.query(f"SELECT id FROM {snapshot_table} WHERE active AND n=42", rows=[("1",)], fields=[("id", 23)])
        checks += 1
        error(f"INSERT INTO {snapshot_table} VALUES(2,42,true)", "23505")
        if server:
            coverage(index_path(snapshot_table, snapshot_index), 1, 23, "active")
        print(f"{checks} partial unique integer probe checks passed ({'PostgreSQL 18.6' if reference else 'local'})")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            wire.sock.close()


if __name__ == "__main__":
    main()
