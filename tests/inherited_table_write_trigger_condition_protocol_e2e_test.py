"""Compare inherited AFTER UPDATE conditions and rollback with PostgreSQL."""
from contextlib import ExitStack, closing
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


def exercise(client, sock, reference):
    wire = Wire(client, sock)
    checks = Checks(client)
    def q(sql, tag=None, rows=(), **kwargs):
        checks.query(wire, sql, tag, rows, **kwargs)
    q("CREATE TABLE audit_ancestor(id int,qty int,note text)", "CREATE TABLE")
    q("CREATE TABLE audit_child(extra text, note text, qty int, id int)", "CREATE TABLE")
    q("ALTER TABLE audit_child INHERIT audit_ancestor", "ALTER TABLE")
    q("CREATE TABLE audit_row_keys(id int)", "CREATE TABLE")
    q("INSERT INTO audit_ancestor VALUES(1,10,'NULL')", "INSERT 0 1")
    q("INSERT INTO audit_child VALUES('child',NULL,10,2),('child','NEW.qty',20,3)", "INSERT 0 2")
    rettype, value = ("trigger", "NEW") if reference else ("integer", "0")
    q(f"CREATE FUNCTION queue_old() RETURNS {rettype} LANGUAGE plpgsql AS $$ BEGIN "
      f"INSERT INTO audit_row_keys VALUES(OLD.id); RETURN {value}; END $$", "CREATE FUNCTION")

    def install(condition):
        for table in ("audit_ancestor", "audit_child"):
            q(f"CREATE TRIGGER match_old AFTER UPDATE ON {table} FOR EACH ROW WHEN ({condition}) "
              "EXECUTE FUNCTION queue_old()", "CREATE TRIGGER", ready=b"T")

    for condition, ids in (
        ("OLD.qty=10", [1, 2]),
        ("OLD.qty=10 AND NEW.qty=11", [1, 2]),
        ("OLD.note IS NULL", [2]),
        ("OLD.note='NULL'", [1]),
        ("OLD.note='NEW.qty'", [3]),
        ("OLD.note <> OLD.note", []),
    ):
        q("BEGIN", "BEGIN", ready=b"T")
        install(condition)
        q("UPDATE audit_ancestor SET qty=qty+1 WHERE id>0", "UPDATE 3", ready=b"T")
        q("SELECT id FROM audit_row_keys ORDER BY id", f"SELECT {len(ids)}",
          [(id,) for id in ids], ready=b"T")
        q("ROLLBACK", "ROLLBACK")

    q("BEGIN", "BEGIN", ready=b"T")
    install("CASE WHEN OLD.id=2 THEN 1/(OLD.id-2)>0 ELSE true END")
    q("SAVEPOINT before_update", "SAVEPOINT", ready=b"T")
    q("UPDATE audit_ancestor SET qty=qty+1 WHERE id>0", state="22012", ready=b"E")
    q("SELECT qty FROM audit_ancestor", state="25P02", ready=b"E")
    q("ROLLBACK TO before_update", "ROLLBACK", ready=b"T")
    q("SELECT id,qty FROM audit_ancestor ORDER BY id", "SELECT 3",
      [(1, 10), (2, 10), (3, 20)], ready=b"T")
    q("SELECT id FROM audit_row_keys", "SELECT 0", ready=b"T")
    q("ROLLBACK", "ROLLBACK")

    # Each assignment consumes one sequence value; its own WHEN consumes the
    # next value before the following assignment. Trigger bodies execute
    # afterward, but deciding at the end of each table gives different rows.
    q("BEGIN", "BEGIN", ready=b"T")
    q("CREATE SEQUENCE audit_row_clock", "CREATE SEQUENCE", ready=b"T")
    install("nextval('audit_row_clock') % 2 = 0")
    q("UPDATE audit_ancestor SET qty=nextval('audit_row_clock') WHERE id>0", "UPDATE 3", ready=b"T")
    q("SELECT qty FROM audit_ancestor ORDER BY qty", "SELECT 3", [(1,), (3,), (5,)], ready=b"T")
    q("SELECT id FROM audit_row_keys ORDER BY id", "SELECT 3", [(1,), (2,), (3,)], ready=b"T")
    q("SELECT nextval('audit_row_clock')", "SELECT 1", [(7,)], ready=b"T")
    q("ROLLBACK", "ROLLBACK")

    print("[INHERITED OLD TRIGGER CONDITION]",checks.cases,"checks passed",flush=True)


if __name__ == "__main__":
    client = runner.load_protocol_client()
    reference = sys.argv[1:] == ["--reference18"]
    assert reference or not sys.argv[1:]
    with ExitStack() as owner:
        if reference:
            host, port, user, database, password = runner._reference_connection_settings()
            sock = owner.enter_context(closing(socket.create_connection((host,port), timeout=runner.wire_timeout())))
            client.startup_reference(sock, user, database, password)
            runner.verify_reference_version(client, sock)
        else:
            server = runner.start_ours(client)
            owner.callback(runner.stop_ours, server)
            sock = server["sock"]
        exercise(client, sock, reference)
