#!/usr/bin/env python3
"""An AFTER ROW trigger can read the full change set, not just its own row."""
from contextlib import ExitStack, closing
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


def exercise(wire, check, reference, inherited=False, restart=None):
    def q(sql, tag=None, rows=(), **kwargs):
        check.query(wire, sql, tag, rows, **kwargs)

    q("CREATE TABLE row_trigger_orders(id int PRIMARY KEY)", "CREATE TABLE")
    q("CREATE TABLE row_trigger_removed(id int PRIMARY KEY)", "CREATE TABLE")
    q("CREATE TABLE row_trigger_audit(id int, n int)", "CREATE TABLE")
    q("INSERT INTO row_trigger_orders VALUES (1),(2),(3),(4)", "INSERT 0 4")
    if inherited:
        q("CREATE TABLE row_trigger_child () INHERITS (row_trigger_orders)", "CREATE TABLE")
        q("INSERT INTO row_trigger_child VALUES(0)", "INSERT 0 1")
    q("INSERT INTO row_trigger_removed VALUES(99)", "INSERT 0 1")
    typ, ret = ("trigger", "NULL") if reference else ("integer", "0")
    q(f"CREATE FUNCTION row_transition() RETURNS {typ} LANGUAGE plpgsql AS $$ DECLARE c integer; "
      "BEGIN SELECT count(*) INTO c FROM row_trigger_removed; "
      f"INSERT INTO row_trigger_audit VALUES(OLD.id,c); RETURN {ret}; END $$", "CREATE FUNCTION")
    q("CREATE TRIGGER capture_row_transition AFTER DELETE ON row_trigger_orders REFERENCING "
      "OLD TABLE AS row_trigger_removed FOR EACH ROW WHEN (OLD.id<>2) EXECUTE FUNCTION row_transition()",
      "CREATE TRIGGER")
    q(f"CREATE FUNCTION statement_transition() RETURNS {typ} LANGUAGE plpgsql AS $$ DECLARE c integer; "
      "BEGIN SELECT count(*) INTO c FROM row_trigger_removed; "
      f"INSERT INTO row_trigger_audit VALUES(-1,c); RETURN {ret}; END $$", "CREATE FUNCTION")
    q("CREATE TRIGGER capture_statement_transition AFTER DELETE ON row_trigger_orders REFERENCING "
      "OLD TABLE AS row_trigger_removed FOR EACH STATEMENT EXECUTE FUNCTION statement_transition()",
      "CREATE TRIGGER")
    q("BEGIN", "BEGIN", ready=b"T")
    q("DELETE FROM row_trigger_orders WHERE id=99", "DELETE 0", ready=b"T")
    q("SELECT id,n FROM row_trigger_audit", "SELECT 1", [(-1,0)], ready=b"T")
    total = 4 if inherited else 3
    q("DELETE FROM row_trigger_orders WHERE id<4", f"DELETE {total}", ready=b"T")
    q("SELECT id,n FROM row_trigger_audit ORDER BY id,n", "SELECT 4",
      [(-1,0),(-1,total),(1,total),(3,total)], ready=b"T")
    q("SELECT id FROM row_trigger_orders", "SELECT 1", [(4,)], ready=b"T")
    q("SELECT id FROM row_trigger_removed", "SELECT 1", [(99,)], ready=b"T")
    q("ROLLBACK", "ROLLBACK")
    values = [(0,)] if inherited else []
    q("SELECT id FROM row_trigger_orders ORDER BY id", f"SELECT {total+1}", values+[(1,),(2,),(3,),(4,)])
    q("SELECT id FROM row_trigger_audit", "SELECT 0")
    q("DELETE FROM row_trigger_orders WHERE id<4", f"DELETE {total}")
    if restart:
        wire = restart()
    q("SELECT id,n FROM row_trigger_audit ORDER BY id", "SELECT 3",
      [(-1,total),(1,total),(3,total)])
    q("SELECT id FROM row_trigger_orders", "SELECT 1", [(4,)])
    q("SELECT id FROM row_trigger_removed", "SELECT 1", [(99,)])


def main(argv):
    args = set(argv)
    assert args <= {"--reference18", "--inherited"}
    reference = "--reference18" in args
    client = runner.load_protocol_client()
    check = Checks(client)
    with ExitStack() as scope:
        restart = None
        if reference:
            host, port, user, db, password = runner._reference_connection_settings()
            sock = scope.enter_context(closing(socket.create_connection((host,port), timeout=runner.wire_timeout())))
            client.startup_reference(sock,user,db,password)
            runner.verify_reference_version(client,sock)
        else:
            service = runner.start_ours(client)
            scope.callback(runner.stop_ours,service)
            sock = service["sock"]
            def restart():
                runner.restart_ours_after_crash(service, client)
                return Wire(client, service["sock"])
        exercise(Wire(client,sock),check,reference,"--inherited" in args,restart)
    print(check.cases, "row-trigger transition checks passed")


if __name__ == "__main__":
    if sys.argv[1:]:
        main(sys.argv[1:])
    else:
        main([])
        main(['--inherited'])
