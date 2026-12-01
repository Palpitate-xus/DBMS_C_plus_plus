#!/usr/bin/env python3
"""Check statement timing, transition rows, and binary RETURNING for single-table DELETE."""
from contextlib import ExitStack, closing
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


def exercise(wire, check, is_only, is_reference, restart=None,
             transition=True, only_populated=False):
    def q(sql, tag=None, rows=(), **kw):
        check.query(wire, sql, tag, rows, **kw)

    q("CREATE TABLE statement_orders(id int PRIMARY KEY, note text)", "CREATE TABLE")
    if is_only:
        q("CREATE TABLE statement_branch () INHERITS(statement_orders)", "CREATE TABLE")
        q("INSERT INTO statement_branch VALUES (3, 'branch')", "INSERT 0 1")
    q("CREATE TABLE statement_audit(seq bigserial,event text,n int)", "CREATE TABLE")
    q("INSERT INTO statement_orders VALUES (1,NULL),(2,'NULL')", "INSERT 0 2")
    rettype = "trigger" if is_reference else "integer"
    null_result = "NULL" if is_reference else "0"
    tail_source = "statement_old" if transition else "ONLY statement_orders"
    for name, action, value, declare in (
        ("record_head", "INSERT INTO statement_audit(event,n) VALUES('first',NULL); "
         "INSERT INTO statement_orders VALUES (7,NULL)", null_result, ""),
        ("record_second", "INSERT INTO statement_audit(event,n) VALUES('second',NULL)", null_result, ""),
        ("record_old", "INSERT INTO statement_audit(event,n) VALUES('row',OLD.id)", null_result, ""),
        ("record_tail", f"SELECT count(*) INTO count_deleted FROM {tail_source}; "
         "INSERT INTO statement_audit(event,n) VALUES('last',count_deleted)",
         null_result, "DECLARE count_deleted integer;"),
    ):
        q(f"CREATE FUNCTION {name}() RETURNS {rettype} LANGUAGE plpgsql AS $$ {declare} "
          f"BEGIN {action}; RETURN {value}; END $$", "CREATE FUNCTION")
    for cmd in (
        "CREATE TRIGGER z_second BEFORE DELETE ON statement_orders FOR EACH STATEMENT EXECUTE FUNCTION record_second()",
        "CREATE TRIGGER a_first BEFORE DELETE ON statement_orders FOR EACH STATEMENT EXECUTE FUNCTION record_head()",
        "CREATE TRIGGER log_row AFTER DELETE ON statement_orders FOR EACH ROW "
        "WHEN (OLD.note IS NULL) EXECUTE FUNCTION record_old()",
        "CREATE TRIGGER log_all AFTER DELETE ON statement_orders " +
        ("REFERENCING OLD TABLE AS statement_old " if transition else "") +
        "FOR EACH STATEMENT EXECUTE FUNCTION record_tail()",
    ):
        q(cmd, "CREATE TRIGGER")

    rows = "SELECT id,note FROM ONLY statement_orders ORDER BY id"
    original = [(1,None),(2,"NULL")]
    audit = "SELECT event,n FROM statement_audit ORDER BY seq"
    del_prefix = "DELETE FROM " + ("ONLY " if is_only else "") + "statement_orders"
    result = [("id",23),("note",25)]
    if not only_populated:
        q("BEGIN", "BEGIN", ready=b"T")
        q(del_prefix + " WHERE id=99 RETURNING id,note", "DELETE 0", fields=result, fmt=1, ready=b"T")
        q(audit, "SELECT 3", [("first",None),("second",None),("last",0 if transition else 3)], ready=b"T")
        q(rows, "SELECT 3", original+[(7,None)], ready=b"T")
        q("ROLLBACK", "ROLLBACK")
        q(rows, "SELECT 2", original)
        q("SELECT count(*) FROM statement_audit", "SELECT 1", [(0,)])

    # The BEFORE statement's INSERT is committed by DELETE's transaction but
    # cannot add a target to the already established outer statement snapshot.
    q(del_prefix + " WHERE id<20 RETURNING id,note", "DELETE 2", original,
      fields=result, fmt=1, unordered=True)
    expected_audit = [("first",None),("second",None),("row",1),("last",2 if transition else 1)]
    q(audit, "SELECT 4", expected_audit)
    q(rows, "SELECT 1", [(7,None)])
    if is_only:
        q("SELECT id,note FROM statement_orders ORDER BY id", "SELECT 2", [(3,"branch"),(7,None)])
    if restart:
        wire = restart()
        q(rows, "SELECT 1", [(7,None)])
        q(audit, "SELECT 4", expected_audit)
        if is_only:
            q("SELECT id,note FROM statement_orders ORDER BY id", "SELECT 2", [(3,"branch"),(7,None)])


def main(argv):
    args = set(argv)
    assert args <= {"--only", "--reference18", "--no-transition", "--populated-only"}
    reference = "--reference18" in args
    client = runner.load_protocol_client()
    check = Checks(client)
    with ExitStack() as scope:
        restart = None
        if reference:
            host, port, user, database, password = runner._reference_connection_settings()
            sock = scope.enter_context(closing(socket.create_connection((host,port), timeout=runner.wire_timeout())))
            client.startup_reference(sock,user,database,password)
            runner.verify_reference_version(client, sock)
        else:
            instance = runner.start_ours(client)
            scope.callback(runner.stop_ours, instance)
            sock = instance["sock"]

            def restart():
                runner.restart_ours_after_crash(instance,client)
                return Wire(client,instance["sock"])

        exercise(Wire(client,sock), check, "--only" in args, reference, restart,
                 "--no-transition" not in args, "--populated-only" in args)
    print("single DELETE statement", "ONLY" if "--only" in args else "ordinary", check.cases, "checks passed")


if __name__ == "__main__":
    if sys.argv[1:]:
        main(sys.argv[1:])
    else:
        main([])
        main(['--only'])
