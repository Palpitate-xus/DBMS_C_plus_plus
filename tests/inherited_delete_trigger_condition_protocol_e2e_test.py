#!/usr/bin/env python3
"""Compare inherited DELETE predicate values, timing, and statement rollback."""
from contextlib import ExitStack, closing
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


def exercise(wire, client, reference, timing_only):
    checks = Checks(client)

    def q(sql, tag=None, rows=(), **kwargs):
        checks.query(wire, sql, tag, rows, **kwargs)

    q("CREATE TABLE dispatch(id int,qty int,note text)", "CREATE TABLE")
    q("CREATE TABLE district(extra text,note text,qty int,id int)", "CREATE TABLE")
    q("ALTER TABLE district INHERIT dispatch", "ALTER TABLE")
    q("CREATE TABLE dispatch_audit(id int)", "CREATE TABLE")
    q("INSERT INTO dispatch VALUES(1,10,'NULL')", "INSERT 0 1")
    q("INSERT INTO district VALUES('local',NULL,10,2),('local','OLD.qty',20,3),"
      "('local','',30,4)", "INSERT 0 3")
    rettype, value = ("trigger", "OLD") if reference else ("integer", "0")
    q(f"CREATE FUNCTION log_dispatch() RETURNS {rettype} LANGUAGE plpgsql AS $$ BEGIN "
      f"INSERT INTO dispatch_audit VALUES(OLD.id); RETURN {value}; END $$", "CREATE FUNCTION")
    cases = () if timing_only else (
        ("AFTER", "OLD.qty=10", [1, 2]),
        ("AFTER", "OLD.note IS NULL", [2]),
        ("AFTER", "OLD.note='NULL'", [1]),
        ("AFTER", "OLD.note='OLD.qty'", [3]),
        ("AFTER", "OLD.note=''", [4]),
        ("AFTER", "CASE WHEN OLD.note IS NULL THEN true ELSE OLD.qty>20 END", [2, 4]),
        ("BEFORE", "OLD.note IS NULL OR OLD.note=''", [2, 4]),
    )
    for phase, predicate, ids in cases:
        q("BEGIN", "BEGIN", ready=b"T")
        for target in ("dispatch", "district"):
            q(f"CREATE TRIGGER match_old {phase} DELETE ON {target} FOR EACH ROW WHEN ({predicate}) "
              "EXECUTE FUNCTION log_dispatch()", "CREATE TRIGGER", ready=b"T")
        q("DELETE FROM dispatch WHERE id>0", "DELETE 4", ready=b"T")
        q("SELECT id FROM dispatch_audit ORDER BY id", f"SELECT {len(ids)}",
          [(id,) for id in ids], ready=b"T")
        q("ROLLBACK", "ROLLBACK")

    q("CREATE SEQUENCE dispatch_clock", "CREATE SEQUENCE")
    q("CREATE TABLE dispatch_before(id int, pos bigint)", "CREATE TABLE")
    q(f"CREATE FUNCTION record_before() RETURNS {rettype} LANGUAGE plpgsql AS $$ BEGIN "
      f"INSERT INTO dispatch_before VALUES(OLD.id,nextval('dispatch_clock')); RETURN {value}; END $$",
      "CREATE FUNCTION")

    def install(after):
        for target in ("dispatch", "district"):
            q(f"CREATE TRIGGER record_before BEFORE DELETE ON {target} FOR EACH ROW "
              "EXECUTE FUNCTION record_before()", "CREATE TRIGGER", ready=b"T")
            q(f"CREATE TRIGGER record_after AFTER DELETE ON {target} FOR EACH ROW WHEN ({after}) "
              "EXECUTE FUNCTION log_dispatch()", "CREATE TRIGGER", ready=b"T")

    q("BEGIN", "BEGIN", ready=b"T")
    install("nextval('dispatch_clock') % 2 = 0")
    q("DELETE FROM dispatch WHERE id>0", "DELETE 4", ready=b"T")
    q("SELECT id FROM dispatch_audit ORDER BY id", "SELECT 4", [(1,), (2,), (3,), (4,)], ready=b"T")
    q("SELECT pos FROM dispatch_before ORDER BY pos", "SELECT 4", [(1,), (3,), (5,), (7,)], ready=b"T")
    q("SELECT nextval('dispatch_clock')", "SELECT 1", [(9,)], ready=b"T")
    q("ROLLBACK", "ROLLBACK")

    q("BEGIN", "BEGIN", ready=b"T")
    install("CASE WHEN OLD.id=3 THEN 1/(OLD.id-3)>0 ELSE true END")
    q("SAVEPOINT before_delete", "SAVEPOINT", ready=b"T")
    q("DELETE FROM dispatch WHERE id>0", state="22012", ready=b"E")
    q("SELECT id FROM dispatch", state="25P02", ready=b"E")
    q("ROLLBACK TO before_delete", "ROLLBACK", ready=b"T")
    q("SELECT id,qty,note FROM dispatch ORDER BY id", "SELECT 4",
      [(1,10,"NULL"), (2,10,None), (3,20,"OLD.qty"), (4,30,"")], ready=b"T")
    q("SELECT id FROM dispatch_audit", "SELECT 0", ready=b"T")
    q("SELECT id FROM dispatch_before", "SELECT 0", ready=b"T")
    q("ROLLBACK", "ROLLBACK")
    print("[INHERITED AFTER DELETE CONDITION]", checks.cases, "checks passed", flush=True)


if __name__ == "__main__":
    client = runner.load_protocol_client()
    args = set(sys.argv[1:])
    assert args <= {"--reference18", "--timing-only"}
    reference = "--reference18" in args
    with ExitStack() as owner:
        if reference:
            host, port, user, database, password = runner._reference_connection_settings()
            sock = owner.enter_context(closing(socket.create_connection((host, port), timeout=runner.wire_timeout())))
            client.startup_reference(sock, user, database, password)
            runner.verify_reference_version(client, sock)
        else:
            server = runner.start_ours(client)
            owner.callback(runner.stop_ours, server)
            sock = server["sock"]
        exercise(Wire(client, sock), client, reference, "--timing-only" in args)
