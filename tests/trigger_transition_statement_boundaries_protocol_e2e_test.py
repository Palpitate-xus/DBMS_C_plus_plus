#!/usr/bin/env python3
"""Separate genuine physical targets from the trigger's named row source."""
from contextlib import ExitStack, closing
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


def exercise(wire, check, reference):
    def q(sql, tag=None, rows=(), **kwargs):
        check.query(wire, sql, tag, rows, **kwargs)

    q("CREATE TABLE scope_probe(id int PRIMARY KEY)", "CREATE TABLE")
    q("CREATE TABLE scope_old(id int PRIMARY KEY)", "CREATE TABLE")
    q("CREATE TABLE scope_audit(id int)", "CREATE TABLE")
    q("CREATE TABLE scope_real_feed(id int PRIMARY KEY)", "CREATE TABLE")
    q("INSERT INTO scope_probe VALUES(1)", "INSERT 0 1")
    q("INSERT INTO scope_old VALUES(99)", "INSERT 0 1")
    q("INSERT INTO scope_real_feed VALUES(707)", "INSERT 0 1")
    typ, value = ("trigger", "NULL") if reference else ("integer", "0")
    for operation, (action, reject, audit, physical) in enumerate((
        ("SELECT id INTO got FROM scope_old FOR UPDATE; INSERT INTO scope_audit VALUES(got)",
         False, [(1,)], [(99,)]),
        ("SELECT id INTO got FROM scope_old AS named_rows FOR SHARE OF named_rows",
         True, [], [(99,)]),
        ("SELECT count(*) INTO got FROM scope_old FOR UPDATE",
         True, [], [(99,)]),
        ("MERGE INTO scope_old AS old USING (VALUES (99)) AS k(id) ON old.id=k.id "
         "WHEN MATCHED THEN DELETE", True, [], [(99,)]),
        ("MERGE INTO scope_audit AS d USING scope_old AS s(k) ON d.id=s.k "
         "WHEN NOT MATCHED THEN INSERT VALUES(s.k)", False, [(1,)], [(99,)]),
        ("MERGE INTO scope_audit AS d USING (SELECT id+10 AS id FROM scope_old) AS s ON d.id=s.id "
         "WHEN NOT MATCHED THEN INSERT VALUES(s.id)", False, [(11,)], [(99,)]),
        ("MERGE INTO scope_audit AS d USING scope_old AS s JOIN scope_real_feed AS f ON f.id=707 "
         "ON d.id=s.id WHEN NOT MATCHED THEN INSERT VALUES(s.id)", False, [(1,)], [(99,)]),
        ("MERGE INTO public.scope_old AS d USING scope_old AS s ON d.id=s.id "
         "WHEN NOT MATCHED THEN INSERT VALUES(s.id)", False, [], [(1,),(99,)]),
        ("MERGE INTO scope_audit AS d USING scope_real_feed AS s ON d.id=s.id "
         "WHEN NOT MATCHED THEN INSERT VALUES(s.id)", False, [(707,)], [(99,)]),
    )):
        function = f"probe_transition_{operation}"
        q(f"CREATE FUNCTION {function}() RETURNS {typ} LANGUAGE plpgsql AS $$ DECLARE got integer; "
          f"BEGIN {action}; RETURN {value}; END $$", "CREATE FUNCTION")
        q("CREATE TRIGGER check_scope AFTER DELETE ON scope_probe REFERENCING OLD TABLE "
          f"AS scope_old FOR EACH STATEMENT EXECUTE FUNCTION {function}()", "CREATE TRIGGER")
        q("BEGIN", "BEGIN", ready=b"T")
        if reject:
            q("DELETE FROM scope_probe WHERE id=1", state="0A000", ready=b"E")
        else:
            q("DELETE FROM scope_probe WHERE id=1", "DELETE 1", ready=b"T")
            q("SELECT id FROM scope_audit ORDER BY id", f"SELECT {len(audit)}", audit, ready=b"T")
            q("SELECT id FROM scope_old ORDER BY id", f"SELECT {len(physical)}", physical, ready=b"T")
        q("ROLLBACK", "ROLLBACK")
        q("SELECT id FROM scope_probe", "SELECT 1", [(1,)])
        q("SELECT id FROM scope_old", "SELECT 1", [(99,)])
        q("SELECT id FROM scope_audit", "SELECT 0")
        q("DROP TRIGGER check_scope ON scope_probe", "DROP TRIGGER")


if __name__ == "__main__":
    assert sys.argv[1:] in ([], ["--reference18"])
    reference = bool(sys.argv[1:])
    client = runner.load_protocol_client()
    check = Checks(client)
    with ExitStack() as scope:
        if reference:
            host, port, user, db, pw = runner._reference_connection_settings()
            conn = scope.enter_context(closing(socket.create_connection((host, port), timeout=runner.wire_timeout())))
            client.startup_reference(conn, user, db, pw)
            runner.verify_reference_version(client, conn)
        else:
            service = runner.start_ours(client)
            scope.callback(runner.stop_ours, service)
            conn = service["sock"]
        exercise(Wire(client, conn), check, reference)
    print(check.cases, "transition statement boundary checks passed")
