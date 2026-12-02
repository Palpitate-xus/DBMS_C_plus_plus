#!/usr/bin/env python3
"""Batched heap changes must keep specialized indexes and their marker correct."""
from contextlib import ExitStack, closing
from pathlib import Path
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire

FIELDS = [("id", 23), ("note", 25)]


def exercise(check, owner, peer, directory, restart):
    q = lambda sql, tag, rows=(), **kw: check.query(owner, sql, tag, rows, **kw)
    table = "marker_orders"
    marker = directory / (table + ".specialized_index_dirty") if directory else None

    def dirty(expected):
        if marker is not None:
            if expected:
                assert marker.read_bytes() == b"DBMS_SPECIALIZED_INDEX_DIRTY_V1\n"
            else:
                assert not marker.exists(), marker

    original = [(1, None), (2, "NULL"), (3, "")]
    insert = f"INSERT INTO {table} VALUES(1,NULL),(2,'NULL'),(3,'') RETURNING id,note"
    read_back = f"SELECT id,note FROM {table} ORDER BY id"
    update = f"UPDATE {table} SET note='new' WHERE id<>2 RETURNING id,note"
    returned = [(1, "new"), (3, "new")]
    q(f"CREATE TABLE {table}(id int NOT NULL,note text)", "CREATE TABLE")
    q(f"CREATE INDEX marker_nr ON {table} USING brin(id)", "CREATE INDEX")
    dirty(False)
    q("BEGIN", "BEGIN", ready=b"T")
    q("SAVEPOINT before_new", "SAVEPOINT", ready=b"T")
    q(insert, "INSERT 0 3", original, fields=FIELDS, fmt=1, ready=b"T")
    dirty(True)
    check.query(peer, read_back, "SELECT 0", fields=FIELDS, fmt=1)
    q("ROLLBACK TO before_new", "ROLLBACK", ready=b"T")
    q("COMMIT", "COMMIT")
    dirty(False)
    q(read_back, "SELECT 0", fields=FIELDS, fmt=1)

    q(insert, "INSERT 0 3", original, fields=FIELDS, fmt=1)
    dirty(False)
    q(f"SELECT id,note FROM {table} WHERE id>=2 ORDER BY id", "SELECT 2", original[1:], fields=FIELDS, fmt=1)

    q("BEGIN", "BEGIN", ready=b"T")
    q(update, "UPDATE 2", returned, fields=FIELDS, fmt=1, unordered=True, ready=b"T")
    dirty(True)
    check.query(peer, read_back, "SELECT 3", original, fields=FIELDS, fmt=1)
    if restart:
        owner, peer = restart()
    else:
        q("ROLLBACK", "ROLLBACK")
    q(read_back, "SELECT 3", original, fields=FIELDS, fmt=1)
    dirty(False)
    q(update, "UPDATE 2", returned, fields=FIELDS, fmt=1, unordered=True)
    dirty(False)
    if restart:
        owner, peer = restart()
    check.query(peer, read_back, "SELECT 3", [(1, "new"), (2, "NULL"), (3, "new")], fields=FIELDS, fmt=1)
    dirty(False)
    q(f"DELETE FROM {table} WHERE id>=2 RETURNING id,note", "DELETE 2",
      [(2, "NULL"), (3, "new")], fields=FIELDS, fmt=1, unordered=True)
    q(f"SELECT id,note FROM {table} WHERE id>=1", "SELECT 1", [(1, "new")])
    dirty(False)
    q(f"DROP TABLE {table}", "DROP TABLE")


def index_created_by_trigger(check, wire, directory):
    q = lambda sql, tag, rows=(), **kw: check.query(wire, sql, tag, rows, **kw)
    marker = directory / "marker_live.specialized_index_dirty"
    index = directory / "marker_live_id.brin"
    q("CREATE TABLE marker_live(id int PRIMARY KEY,note text)", "CREATE TABLE")
    q("CREATE FUNCTION build_marker_index() RETURNS integer LANGUAGE plpgsql AS $$ BEGIN "
      "IF NEW.id=2 THEN CREATE INDEX marker_live_nr ON marker_live USING brin(id); END IF; "
      "RETURN 0; END $$", "CREATE FUNCTION")
    q("CREATE TRIGGER build_marker_index BEFORE INSERT ON marker_live FOR EACH ROW "
      "EXECUTE FUNCTION build_marker_index()", "CREATE TRIGGER")
    rows = [(1, "first"), (2, None), (3, "last")]
    statement = "INSERT INTO marker_live VALUES(1,'first'),(2,NULL),(3,'last') RETURNING id,note"
    read_back = "SELECT id,note FROM marker_live ORDER BY id"
    q("BEGIN", "BEGIN", ready=b"T")
    q("SAVEPOINT no_index", "SAVEPOINT", ready=b"T")
    q(statement, "INSERT 0 3", rows, fields=FIELDS, fmt=1, ready=b"T")
    assert index.is_file() and marker.read_bytes() == b"DBMS_SPECIALIZED_INDEX_DIRTY_V1\n"
    q("ROLLBACK TO no_index", "ROLLBACK", ready=b"T")
    q("COMMIT", "COMMIT")
    assert not index.exists() and not marker.exists()
    q(read_back, "SELECT 0", fields=FIELDS, fmt=1)

    q(statement, "INSERT 0 3", rows, fields=FIELDS, fmt=1)
    assert index.is_file() and not marker.exists()
    q(read_back, "SELECT 3", rows, fields=FIELDS, fmt=1)
    q("DROP TABLE marker_live", "DROP TABLE")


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
            exercise(check, owner, peer, None, None)
        else:
            service = runner.start_ours(client)
            scope.callback(runner.stop_ours, service)

            def connect():
                sock = scope.enter_context(closing(socket.create_connection(
                    ("127.0.0.1", service["port"]), timeout=runner.wire_timeout())))
                client.startup(sock, "alice", "info")
                return Wire(client, sock)

            def restart():
                runner.restart_ours_after_crash(service, client)
                return Wire(client, service["sock"]), connect()

            directory = Path(service["dir"]) / "info"
            exercise(check, Wire(client, service["sock"]), connect(), directory, restart)
            index_created_by_trigger(check, Wire(client, service["sock"]), directory)
    print(f"[SPECIALIZED INDEX BATCH] {check.cases} protocol checks passed")


if __name__ == "__main__":
    main()
