#!/usr/bin/env python3
"""Check batched UPDATE and the physical Bloom contents across reentrant DDL."""
from contextlib import ExitStack, closing
from pathlib import Path
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from insert_bloom_batch_protocol_e2e_test import check_index
from session_setting_functions_protocol_e2e_test import Wire

FIELDS = [("id", 23), ("note", 25)]


def ordinary(check, owner, peer, directory, restart):
    def q(sql, tag, rows=(), **kwargs):
        check.query(owner, sql, tag, rows, **kwargs)

    def contents(wire, rows, ready=b"I"):
        check.query(wire, "SELECT id,note FROM update_batch ORDER BY id", f"SELECT {len(rows)}",
                    rows, fields=FIELDS, fmt=1, ready=ready)

    def index(rows):
        if directory:
            check_index(directory, "update_batch", "note", rows)

    q("CREATE TABLE update_batch(id int PRIMARY KEY,note text)", "CREATE TABLE")
    q("INSERT INTO update_batch VALUES (1,NULL),(2,'NULL'),(3,''),(4,'秦'),(5,repeat('qπ',700))", "INSERT 0 5")
    original = [(1, None), (2, "NULL"), (3, ""), (4, "秦"), (5, "qπ" * 700)]
    changed = [(1, ""), (2, None), (3, "NULL"), (4, "new"), (5, original[-1][1])]
    method = "bloom" if directory else "btree"
    q(f"CREATE INDEX batch_note ON update_batch USING {method}(note)", "CREATE INDEX")
    index(original)
    q("UPDATE update_batch SET note='never' WHERE id<0 RETURNING id,note", "UPDATE 0", fields=FIELDS, fmt=1)
    statement = ("UPDATE update_batch SET note=CASE WHEN id=1 THEN '' WHEN id=2 THEN NULL "
                 "WHEN id=3 THEN 'NULL' WHEN id=4 THEN 'new' ELSE note END RETURNING id,note")
    q("BEGIN", "BEGIN", ready=b"T")
    q("SAVEPOINT original_values", "SAVEPOINT", ready=b"T")
    q(statement, "UPDATE 5", changed, fields=FIELDS, fmt=1, ready=b"T", unordered=True)
    contents(owner, changed, b"T")
    contents(peer, original)
    check.query(peer, "SET lock_timeout=80", "SET")
    check.query(peer, "DROP INDEX batch_note", state="55P03")
    q("ROLLBACK TO original_values", "ROLLBACK", ready=b"T")
    q("COMMIT", "COMMIT")
    contents(owner, original)
    index(original)
    q(statement, "UPDATE 5", changed, fields=FIELDS, fmt=1, unordered=True)
    index(changed)
    if restart:
        owner, peer = restart()
    contents(peer, changed)
    index(changed)

    q("BEGIN", "BEGIN", ready=b"T")
    q("UPDATE update_batch SET note='uncommitted'", "UPDATE 5", ready=b"T")
    contents(peer, changed)
    if restart:
        owner, peer = restart()
    else:
        q("ROLLBACK", "ROLLBACK")
    contents(owner, changed)
    index(changed)
    q("SELECT id FROM update_batch WHERE note='NULL'", "SELECT 1", [(3,)])
    q("DROP TABLE update_batch", "DROP TABLE")


def nested_ddl(check, wire, directory, restart):
    def q(sql, tag, rows=(), **kwargs):
        check.query(wire, sql, tag, rows, **kwargs)

    q("CREATE TABLE bloom_update_live(id int PRIMARY KEY,note text)", "CREATE TABLE")
    q("INSERT INTO bloom_update_live VALUES (1,'first'),(2,'during'),(3,'last')", "INSERT 0 3")
    q("CREATE FUNCTION edit_bloom_in_update() RETURNS integer LANGUAGE plpgsql AS $$ BEGIN "
      "IF NEW.id=2 AND NEW.note='changed' THEN CREATE INDEX update_live_note ON bloom_update_live USING bloom(note); END IF; "
      "IF NEW.id=2 AND NEW.note='drop' THEN DROP INDEX update_live_note; END IF; RETURN 0; END $$", "CREATE FUNCTION")
    q("CREATE TRIGGER edit_bloom_in_update BEFORE UPDATE ON bloom_update_live FOR EACH ROW "
      "EXECUTE FUNCTION edit_bloom_in_update()", "CREATE TRIGGER")
    statement = "UPDATE bloom_update_live SET note='{}' RETURNING id,note"
    changed = [(i, "changed") for i in range(1, 4)]

    q("BEGIN", "BEGIN", ready=b"T")
    q("SAVEPOINT before_create", "SAVEPOINT", ready=b"T")
    q(statement.format("changed"), "UPDATE 3", changed, fields=FIELDS, fmt=1, unordered=True, ready=b"T")
    q("ROLLBACK TO before_create", "ROLLBACK", ready=b"T")
    q("COMMIT", "COMMIT")
    q("SELECT id,note FROM bloom_update_live ORDER BY id", "SELECT 3",
      [(1, "first"), (2, "during"), (3, "last")], fields=FIELDS, fmt=1)
    check_index(directory, "bloom_update_live", "note", None)

    q(statement.format("changed"), "UPDATE 3", changed, fields=FIELDS, fmt=1, unordered=True)
    # Building the index from the second row's BEFORE trigger finds the old
    # 'during' key. After the update it must no longer exist on disk.
    check_index(directory, "bloom_update_live", "note", changed)

    q("BEGIN", "BEGIN", ready=b"T")
    q("SAVEPOINT before_drop", "SAVEPOINT", ready=b"T")
    q(statement.format("drop"), "UPDATE 3", [(i, "drop") for i in range(1, 4)],
      fields=FIELDS, fmt=1, unordered=True, ready=b"T")
    check_index(directory, "bloom_update_live", "note", None)
    q("ROLLBACK TO before_drop", "ROLLBACK", ready=b"T")
    q("COMMIT", "COMMIT")
    wire, _ = restart()
    q("SELECT id,note FROM bloom_update_live ORDER BY id", "SELECT 3", changed, fields=FIELDS, fmt=1)
    check_index(directory, "bloom_update_live", "note", changed)


def reference_ddl(check, wire):
    # PostgreSQL's active-relation rule differs from the module's existing
    # local trigger DDL, independent of Bloom's physical implementation.
    check.query(wire, "CREATE TABLE bloom_update_reference(id int PRIMARY KEY,note text)", "CREATE TABLE")
    check.query(wire, "INSERT INTO bloom_update_reference VALUES(1,'first'),(2,'during')", "INSERT 0 2")
    check.query(wire, "CREATE FUNCTION reject_live_index() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
                "IF NEW.id=2 THEN CREATE INDEX live_btree ON bloom_update_reference(note); END IF; "
                "RETURN NEW; END $$", "CREATE FUNCTION")
    check.query(wire, "CREATE TRIGGER reject_live_index BEFORE UPDATE ON bloom_update_reference "
                "FOR EACH ROW EXECUTE FUNCTION reject_live_index()", "CREATE TRIGGER")
    check.query(wire, "UPDATE bloom_update_reference SET note='changed'", state="55006")
    check.query(wire, "SELECT id,note FROM bloom_update_reference ORDER BY id", "SELECT 2",
                [(1, "first"), (2, "during")], fields=FIELDS, fmt=1)


def main():
    assert sys.argv[1:] in ([], ["--reference18"])
    client = runner.load_protocol_client()
    check = Checks(client)
    with ExitStack() as scope:
        if sys.argv[1:]:
            host, port, user, database, password = runner._reference_connection_settings()

            def connect():
                sock = scope.enter_context(closing(socket.create_connection((host, port), timeout=runner.wire_timeout())))
                client.startup_reference(sock, user, database, password)
                return Wire(client, sock)

            owner, peer = connect(), connect()
            runner.verify_reference_version(client, owner.sock)
            ordinary(check, owner, peer, None, None)
            reference_ddl(check, owner)
        else:
            service = runner.start_ours(client)
            scope.callback(runner.stop_ours, service)

            def peer():
                sock = scope.enter_context(closing(socket.create_connection(
                    ("127.0.0.1", service["port"]), timeout=runner.wire_timeout())))
                client.startup(sock, "alice", "info")
                return Wire(client, sock)

            def restart():
                runner.restart_ours_after_crash(service, client)
                return Wire(client, service["sock"]), peer()

            directory = Path(service["dir"]) / "info"
            ordinary(check, Wire(client, service["sock"]), peer(), directory, restart)
            nested_ddl(check, Wire(client, service["sock"]), directory, restart)
    print(f"[UPDATE BLOOM BATCH] {check.cases} protocol checks passed")


if __name__ == "__main__":
    main()
