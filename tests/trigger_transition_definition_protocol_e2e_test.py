#!/usr/bin/env python3
"""Reject invalid transition table definitions before a trigger is stored."""
from contextlib import ExitStack, closing
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


def exercise(wire, check, reference):
    def q(sql, tag=None, rows=(), **kwargs):
        check.query(wire, sql, tag, rows, **kwargs)

    for name in ("tt_base", "tt_independent"):
        q(f"CREATE TABLE {name}(id int)", "CREATE TABLE")
    q("CREATE TABLE tt_child () INHERITS (tt_base)", "CREATE TABLE")
    q("CREATE VIEW tt_view AS SELECT id FROM tt_base", "CREATE VIEW")
    q("CREATE TABLE tt_audit(n int)", "CREATE TABLE")
    typ, ret = ("trigger", "NULL") if reference else ("integer", "0")
    q(f"CREATE FUNCTION tt_capture() RETURNS {typ} LANGUAGE plpgsql AS $$ DECLARE n int; "
      "BEGIN SELECT count(*) INTO n FROM pulled; INSERT INTO tt_audit VALUES(n); "
      f"RETURN {ret}; END $$", "CREATE FUNCTION")

    suffix = " EXECUTE FUNCTION tt_capture()"
    for ddl, state in (
        ("BEFORE DELETE ON tt_base REFERENCING OLD TABLE AS pulled FOR EACH STATEMENT", "42P17"),
        ("AFTER DELETE ON tt_base REFERENCING NEW TABLE AS pulled FOR EACH STATEMENT", "42P17"),
        ("AFTER INSERT ON tt_base REFERENCING OLD TABLE AS pulled FOR EACH STATEMENT", "42P17"),
        ("AFTER DELETE ON tt_base REFERENCING OLD TABLE AS a OLD TABLE AS b FOR EACH STATEMENT", "42P17"),
        ("AFTER UPDATE ON tt_base REFERENCING NEW TABLE AS a NEW TABLE AS b FOR EACH STATEMENT", "42P17"),
        ('AFTER UPDATE ON tt_base REFERENCING OLD TABLE AS pulled NEW TABLE AS "pulled" FOR EACH STATEMENT', "42P17"),
        ("AFTER UPDATE OF id ON tt_base REFERENCING OLD TABLE AS pulled FOR EACH STATEMENT", "0A000"),
        ("AFTER TRUNCATE ON tt_base REFERENCING OLD TABLE AS pulled FOR EACH STATEMENT", "0A000"),
        ("AFTER DELETE ON tt_child REFERENCING OLD TABLE AS pulled FOR EACH ROW", "0A000"),
        ("INSTEAD OF DELETE ON tt_view REFERENCING OLD TABLE AS pulled FOR EACH ROW", "42809"),
    ):
        q("CREATE TRIGGER rejected " + ddl + suffix, state=state)

    q("BEGIN", "BEGIN", ready=b"T")
    q("SAVEPOINT validation", "SAVEPOINT", ready=b"T")
    q("CREATE TRIGGER rejected AFTER DELETE ON tt_child REFERENCING OLD TABLE AS pulled FOR EACH ROW" +
      suffix, state="0A000", ready=b"E")
    q("ROLLBACK TO SAVEPOINT validation", "ROLLBACK", ready=b"T")
    q("CREATE TRIGGER top_transition AFTER DELETE ON tt_independent REFERENCING OLD TABLE AS pulled FOR EACH ROW" +
      suffix, "CREATE TRIGGER", ready=b"T")
    q("COMMIT", "COMMIT")
    q("ALTER TABLE tt_independent INHERIT tt_base", state="0A000")

    # A statement-level transition table on an inheritance child remains legal.
    q("CREATE TRIGGER rejected AFTER DELETE ON tt_child REFERENCING OLD TABLE AS pulled FOR EACH STATEMENT" +
      suffix, "CREATE TRIGGER")
    q("INSERT INTO tt_child VALUES(2),(3)", "INSERT 0 2")
    q("INSERT INTO tt_independent VALUES(1)", "INSERT 0 1")
    q("DELETE FROM tt_base WHERE id=1", "DELETE 0")
    q("SELECT id FROM tt_independent", "SELECT 1", [(1,)])
    q("DELETE FROM tt_independent", "DELETE 1")
    q("DELETE FROM tt_child", "DELETE 2")
    q("SELECT n FROM tt_audit ORDER BY n", "SELECT 2", [(1,),(2,)])


def main():
    assert sys.argv[1:] in ([], ["--reference18"])
    reference = "--reference18" in sys.argv[1:]
    client = runner.load_protocol_client()
    check = Checks(client)
    with ExitStack() as scope:
        if reference:
            host, port, user, db, password = runner._reference_connection_settings()
            sock = scope.enter_context(closing(socket.create_connection((host, port), timeout=runner.wire_timeout())))
            client.startup_reference(sock, user, db, password)
            runner.verify_reference_version(client, sock)
        else:
            service = runner.start_ours(client)
            scope.callback(runner.stop_ours, service)
            sock = service["sock"]
        exercise(Wire(client, sock), check, reference)
    print(check.cases, "trigger definition checks passed")


if __name__ == "__main__":
    main()
