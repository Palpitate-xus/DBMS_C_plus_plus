#!/usr/bin/env python3
"""Check inherited batch DELETE, nullable returned values and crash recovery."""
from contextlib import ExitStack, closing
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


def exercise(check, owner, peer, restart):
    def q(wire, sql, tag, rows=(), **kw):
        check.query(wire, sql, tag, rows, **kw)

    q(owner, "CREATE TABLE batches(id int PRIMARY KEY, qty int, note varchar(1600))", "CREATE TABLE")
    q(owner, "CREATE TABLE batch_child(extra int, note varchar(1600), qty int, id int PRIMARY KEY)", "CREATE TABLE")
    q(owner, "ALTER TABLE batch_child INHERIT batches", "ALTER TABLE")
    q(owner, "CREATE INDEX batches_qty ON batches(qty)", "CREATE INDEX")
    q(owner, "CREATE INDEX batch_child_qty ON batch_child(qty)", "CREATE INDEX")

    def note(i):
        if i % 7 == 0:
            return None
        if i % 7 == 1:
            return "NULL"
        return chr(97 + i % 23) * 1300

    def literal(text):
        return f"'{text}'" if text is not None else "NULL"

    for target, identifiers in (("batches", range(18)), ("batch_child", range(18, 36))):
        values = ",".join(f"({i},{i % 3},{literal(note(i))})" for i in identifiers)
        q(owner, f"INSERT INTO {target}(id,qty,note) VALUES {values}", "INSERT 0 18")

    all_rows = [(i, i % 3, note(i)) for i in range(36)]
    removed = [row for row in all_rows if row[1] != 1]
    kept = [row for row in all_rows if row[1] == 1]
    fields = [("id", 23), ("qty", 23), ("note", 1043)]
    query = "SELECT id,qty,note FROM batches ORDER BY id"
    deletion = "DELETE FROM batches WHERE qty<>1 RETURNING id,qty,note"

    for end in ("ROLLBACK TO before_delete", "ROLLBACK", "COMMIT"):
        q(owner, "BEGIN", "BEGIN", ready=b"T")
        q(owner, "SAVEPOINT before_delete", "SAVEPOINT", ready=b"T")
        q(owner, deletion, "DELETE 24", removed, fields=fields, fmt=1, unordered=True, ready=b"T")
        q(owner, query, "SELECT 12", kept, ready=b"T")
        q(peer, query, "SELECT 36", all_rows)
        if end == "ROLLBACK TO before_delete":
            q(owner, end, "ROLLBACK", ready=b"T")
            q(owner, query, "SELECT 36", all_rows, ready=b"T")
            q(owner, "COMMIT", "COMMIT")
        elif end == "ROLLBACK" and restart:
            owner, peer = restart()
        else:
            q(owner, end, end)
            if restart:
                owner, peer = restart()
        visible = kept if end == "COMMIT" else all_rows
        q(peer, query, f"SELECT {len(visible)}", visible)
    q(owner, "SELECT id FROM ONLY batches WHERE id=3", "SELECT 0")
    q(owner, "SELECT id FROM ONLY batch_child WHERE id=19", "SELECT 1", [(19,)])
    q(owner, "INSERT INTO batches VALUES (3,1,'back')", "INSERT 0 1")
    q(owner, "SELECT id,qty,note FROM ONLY batches WHERE id=3", "SELECT 1", [(3, 1, "back")])


if __name__ == "__main__":
    assert sys.argv[1:] in (["--reference18"], [])
    reference = bool(sys.argv[1:])
    client = runner.load_protocol_client()
    checks = Checks(client)
    with ExitStack() as scope:
        if reference:
            host, port, user, database, pw = runner._reference_connection_settings()

            def connect():
                conn = scope.enter_context(closing(socket.create_connection((host, port), timeout=runner.wire_timeout())))
                client.startup_reference(conn, user, database, pw)
                return Wire(client, conn)

            owner, peer = connect(), connect()
            runner.verify_reference_version(client, owner.sock)
            restart = None
        else:
            service = runner.start_ours(client)
            scope.callback(runner.stop_ours, service)

            def connect():
                conn = scope.enter_context(closing(socket.create_connection(("127.0.0.1", service["port"]),
                                                                           timeout=runner.wire_timeout())))
                client.startup(conn, "alice", "info")
                return Wire(client, conn)

            def restart():
                runner.restart_ours_after_crash(service, client)
                return Wire(client, service["sock"]), connect()

            owner, peer = Wire(client, service["sock"]), connect()
        exercise(checks, owner, peer, restart)
    print("[DELETE PAGE RECOVERY]", checks.cases, "checks passed", flush=True)
