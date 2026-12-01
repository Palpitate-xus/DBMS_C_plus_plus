#!/usr/bin/env python3
"""Check candidate discovery across table inheritance, ALTER, savepoints and restart."""
from contextlib import ExitStack, closing
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


def exercise(check, owner, peer, restart):
    def q(sql, tag=None, rows=(), **kw):
        check.query(owner, sql, tag, rows, **kw)

    for sql, tag in [
        ("CREATE TABLE batches_fk(id int PRIMARY KEY, qty int)", "CREATE TABLE"),
        ("CREATE TABLE east_fk(extra int, qty int, id int PRIMARY KEY)", "CREATE TABLE"),
        ("ALTER TABLE east_fk INHERIT batches_fk", "ALTER TABLE"),
        ("CREATE TABLE west_fk(PRIMARY KEY(id)) INHERITS(batches_fk)", "CREATE TABLE"),
        ("CREATE TABLE cascade_fk(id int PRIMARY KEY, k int REFERENCES east_fk(id) "
         "ON UPDATE CASCADE ON DELETE CASCADE)", "CREATE TABLE"),
        ("CREATE TABLE nullable_fk(id int PRIMARY KEY, k int REFERENCES east_fk(id) "
         "ON UPDATE CASCADE ON DELETE SET NULL)", "CREATE TABLE"),
        ("CREATE TABLE guarded_fk(id int PRIMARY KEY, k int)", "CREATE TABLE"),
        ("INSERT INTO batches_fk VALUES(0,10),(1,20)", "INSERT 0 2"),
        ("INSERT INTO east_fk(id,qty) VALUES(2,30)", "INSERT 0 1"),
        ("INSERT INTO west_fk VALUES(3,40)", "INSERT 0 1"),
        ("INSERT INTO cascade_fk VALUES(100,2),(101,2)", "INSERT 0 2"),
        ("INSERT INTO nullable_fk VALUES(100,2),(101,NULL)", "INSERT 0 2"),
        ("INSERT INTO guarded_fk VALUES(100,2)", "INSERT 0 1"),
    ]:
        q(sql, tag)
    for i in range(8):
        q(f"CREATE TABLE padding_fk{i}(id int, note text)", "CREATE TABLE")

    root_query = "SELECT id,qty FROM batches_fk ORDER BY id"
    old = [(0,10),(1,20),(2,30),(3,40)]
    q("BEGIN", "BEGIN", ready=b"T")
    q("SAVEPOINT before_warm", "SAVEPOINT", ready=b"T")
    q("DELETE FROM batches_fk WHERE id=0", "DELETE 1", ready=b"T")
    q("ROLLBACK TO before_warm", "ROLLBACK", ready=b"T")
    q(root_query, "SELECT 4", old, ready=b"T")

    q("SAVEPOINT before_fk", "SAVEPOINT", ready=b"T")
    q("ALTER TABLE guarded_fk ADD CONSTRAINT new_fk FOREIGN KEY(k) REFERENCES east_fk(id)",
      "ALTER TABLE", ready=b"T")
    q("SAVEPOINT guarded_attempt", "SAVEPOINT", ready=b"T")
    q("DELETE FROM batches_fk WHERE id IN (0,2)", state="23503", ready=b"E")
    q("ROLLBACK TO guarded_attempt", "ROLLBACK", ready=b"T")
    q(root_query, "SELECT 4", old, ready=b"T")
    q("SELECT k FROM cascade_fk ORDER BY id", "SELECT 2", [(2,),(2,)], ready=b"T")
    q("SAVEPOINT guarded_update", "SAVEPOINT", ready=b"T")
    q("UPDATE batches_fk SET id=id+10 WHERE id IN (0,2)", state="23503", ready=b"E")
    q("ROLLBACK TO guarded_update", "ROLLBACK", ready=b"T")
    q(root_query, "SELECT 4", old, ready=b"T")
    q("SELECT k FROM nullable_fk ORDER BY id", "SELECT 2", [(2,),(None,)], ready=b"T")

    q("ROLLBACK TO before_fk", "ROLLBACK", ready=b"T")
    q("UPDATE batches_fk SET id=12 WHERE id=2 RETURNING id,qty", "UPDATE 1", [(12,30)],
      fields=[("id",23),("qty",23)], fmt=1, ready=b"T")
    q("SELECT k FROM cascade_fk ORDER BY id", "SELECT 2", [(12,),(12,)], ready=b"T")
    q("SELECT k FROM nullable_fk ORDER BY id", "SELECT 2", [(12,),(None,)], ready=b"T")
    q("COMMIT", "COMMIT")
    if restart:
        owner, peer = restart()
    q(root_query, "SELECT 4", [(0,10),(1,20),(3,40),(12,30)])

    q("BEGIN", "BEGIN", ready=b"T")
    q("DELETE FROM batches_fk WHERE id=12 RETURNING id", "DELETE 1", [(12,)], ready=b"T")
    q("SELECT id FROM cascade_fk", "SELECT 0", ready=b"T")
    q("SELECT k FROM nullable_fk ORDER BY id", "SELECT 2", [(None,),(None,)], ready=b"T")
    q("SELECT k FROM guarded_fk", "SELECT 1", [(2,)], ready=b"T")
    check.query(peer, root_query, "SELECT 4", [(0,10),(1,20),(3,40),(12,30)])
    check.query(peer, "SELECT k FROM cascade_fk ORDER BY id", "SELECT 2", [(12,),(12,)])
    q("COMMIT", "COMMIT")
    if restart:
        owner, peer = restart()
    q(root_query, "SELECT 3", [(0,10),(1,20),(3,40)])
    q("SELECT id FROM cascade_fk", "SELECT 0")
    q("SELECT k FROM nullable_fk ORDER BY id", "SELECT 2", [(None,),(None,)])

    q("CREATE TABLE self_fk(id int PRIMARY KEY, k int REFERENCES self_fk(id) ON DELETE SET NULL)",
      "CREATE TABLE")
    q("INSERT INTO self_fk VALUES (1,NULL),(2,1)", "INSERT 0 2")
    q("DELETE FROM self_fk WHERE id=1", "DELETE 1")
    q("SELECT id,k FROM self_fk", "SELECT 1", [(2,None)])
    return owner


def constraint_rename_and_replacement(check, owner, restart):
    parent = "SELECT id FROM fk_rename_parent ORDER BY id"
    child = "SELECT id,k FROM fk_rename_child"
    catalog = ("SELECT conname FROM pg_catalog.pg_constraint "
               "WHERE conname IN ('fk_original_rule','fk_renamed_rule') ORDER BY conname")
    both = [(1,), (2,)]

    def q(sql, tag=None, rows=(), **kw):
        check.query(owner, sql, tag, rows, **kw)

    def guarded(statement):
        q("SAVEPOINT guarded", "SAVEPOINT", ready=b"T")
        q(statement, state="23503", ready=b"E")
        q("ROLLBACK TO guarded", "ROLLBACK", ready=b"T")
        q("RELEASE guarded", "RELEASE", ready=b"T")
        q(parent, "SELECT 2", both, ready=b"T")
        q(child, "SELECT 1", [(10, 1)], ready=b"T")

    def replace_with_cascade(name):
        q(f"ALTER TABLE fk_rename_child DROP CONSTRAINT {name}", "ALTER TABLE", ready=b"T")
        q("ALTER TABLE fk_rename_child ADD CONSTRAINT fk_renamed_rule FOREIGN KEY(k) "
          "REFERENCES fk_rename_parent(id) ON UPDATE CASCADE ON DELETE SET NULL",
          "ALTER TABLE", ready=b"T")
        q(catalog, "SELECT 1", [("fk_renamed_rule",)], ready=b"T")

    update = "UPDATE fk_rename_parent SET id=11 WHERE id=1 RETURNING id"
    delete = "DELETE FROM fk_rename_parent WHERE id=1 RETURNING id"
    q("CREATE TABLE fk_rename_parent(id int PRIMARY KEY)", "CREATE TABLE")
    q("CREATE TABLE fk_rename_child(id int PRIMARY KEY, k int, "
      "CONSTRAINT fk_original_rule FOREIGN KEY(k) REFERENCES fk_rename_parent(id))",
      "CREATE TABLE")
    q("INSERT INTO fk_rename_parent VALUES(1),(2)", "INSERT 0 2")
    q("INSERT INTO fk_rename_child VALUES(10,1)", "INSERT 0 1")
    q("BEGIN", "BEGIN", ready=b"T")
    q("SAVEPOINT warm", "SAVEPOINT", ready=b"T")
    q("DELETE FROM fk_rename_parent WHERE id=2", "DELETE 1", ready=b"T")
    q("ROLLBACK TO warm", "ROLLBACK", ready=b"T")
    q("SAVEPOINT before_rename", "SAVEPOINT", ready=b"T")
    q("ALTER TABLE fk_rename_child RENAME CONSTRAINT fk_original_rule TO fk_renamed_rule",
      "ALTER TABLE", ready=b"T")
    q(catalog, "SELECT 1", [("fk_renamed_rule",)], ready=b"T")
    guarded(delete)
    guarded(update)

    # Reuse the renamed constraint's exact name for rules with different
    # actions. Both mutations must see the new rules without a reconnect.
    replace_with_cascade("fk_renamed_rule")
    q(update, "UPDATE 1", [(11,)], ready=b"T")
    q(child, "SELECT 1", [(10, 11)], ready=b"T")
    q("DELETE FROM fk_rename_parent WHERE id=11 RETURNING id", "DELETE 1", [(11,)], ready=b"T")
    q(child, "SELECT 1", [(10, None)], ready=b"T")
    q(parent, "SELECT 1", [(2,)], ready=b"T")
    q("ROLLBACK TO before_rename", "ROLLBACK", ready=b"T")
    q(catalog, "SELECT 1", [("fk_original_rule",)], ready=b"T")
    guarded(delete)
    guarded(update)

    replace_with_cascade("fk_original_rule")
    q(update, "UPDATE 1", [(11,)], ready=b"T")
    q(child, "SELECT 1", [(10, 11)], ready=b"T")
    q("COMMIT", "COMMIT")
    if restart:
        owner, _ = restart()
    q(catalog, "SELECT 1", [("fk_renamed_rule",)])
    q(parent, "SELECT 2", [(2,), (11,)])
    q(child, "SELECT 1", [(10, 11)])
    q("DELETE FROM fk_rename_parent WHERE id=11 RETURNING id", "DELETE 1", [(11,)])
    if restart:
        owner, _ = restart()
    q(parent, "SELECT 1", [(2,)])
    q(child, "SELECT 1", [(10, None)])


if __name__ == "__main__":
    args = set(sys.argv[1:])
    assert args <= {"--reference18"}
    reference = "--reference18" in args
    client = runner.load_protocol_client()
    check = Checks(client)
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
        owner = exercise(check, owner, peer, restart)
        constraint_rename_and_replacement(check, owner, restart)
    print("[INCOMING FOREIGN KEY DISCOVERY]", check.cases, "checks passed", flush=True)
