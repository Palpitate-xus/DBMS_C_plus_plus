#!/usr/bin/env python3
"""A plain INSERT SELECT in a trigger owns its own batch and row sets."""
from contextlib import ExitStack, closing
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


def exercise(wire, check, reference, restart=None):
    def q(sql, tag=None, rows=(), **kwargs):
        check.query(wire, sql, tag, rows, **kwargs)

    for table in ("pending_orders", "removed", "newly_filed", "filed_orders", "stored_history"):
        q(f"CREATE TABLE {table}(id int PRIMARY KEY, note text)", "CREATE TABLE")
    q("CREATE TABLE filing_events(seq bigserial,event text,id int,rows_seen int,outer_seen int)", "CREATE TABLE")
    q("INSERT INTO pending_orders VALUES(1,NULL),(2,'NULL'),(3,''),(4,repeat('xπ',4096))", "INSERT 0 4")
    q("INSERT INTO removed VALUES(89,'real'),(90,'real')", "INSERT 0 2")
    q("INSERT INTO newly_filed VALUES(99,'real')", "INSERT 0 1")
    typ, ret = ("trigger", "NULL") if reference else ("integer", "0")
    for fn, body in (
        ("start_filing", "INSERT INTO filing_events(event,id,rows_seen,outer_seen) VALUES ('inner before',NULL,NULL,NULL)"),
        ("each_filing", "SELECT count(*) INTO c FROM newly_filed; "
         "INSERT INTO filing_events(event,id,rows_seen,outer_seen) VALUES ('inner row',NEW.id,c,NULL)"),
        ("end_filing", "SELECT count(*) INTO c FROM newly_filed; SELECT count(*) INTO outer_count FROM removed; "
         "INSERT INTO filing_events(event,id,rows_seen,outer_seen) VALUES ('inner after',NULL,c,outer_count); "
         "INSERT INTO stored_history SELECT id,note FROM newly_filed"),
        ("file_deleted", "SELECT count(*) INTO c FROM removed; "
         "INSERT INTO filing_events(event,id,rows_seen,outer_seen) VALUES ('outer start',NULL,c,NULL); "
         "INSERT INTO filed_orders SELECT id,note FROM removed; SELECT count(*) INTO c FROM removed; "
         "INSERT INTO filing_events(event,id,rows_seen,outer_seen) VALUES ('outer end',NULL,c,NULL)"),
    ):
        q(f"CREATE FUNCTION {fn}() RETURNS {typ} LANGUAGE plpgsql AS $$ "
          f"DECLARE c integer; outer_count integer; BEGIN {body}; RETURN {ret}; END $$", "CREATE FUNCTION")
    for ddl in (
        "CREATE TRIGGER start_filing BEFORE INSERT ON filed_orders FOR EACH STATEMENT EXECUTE FUNCTION start_filing()",
        "CREATE TRIGGER a_end AFTER INSERT ON filed_orders REFERENCING NEW TABLE AS newly_filed "
        "FOR EACH STATEMENT EXECUTE FUNCTION end_filing()",
        "CREATE TRIGGER z_each AFTER INSERT ON filed_orders REFERENCING NEW TABLE AS newly_filed "
        "FOR EACH ROW WHEN (NEW.note IS NULL OR NEW.note='') EXECUTE FUNCTION each_filing()",
        "CREATE TRIGGER file_deleted AFTER DELETE ON pending_orders REFERENCING OLD TABLE AS removed "
        "FOR EACH STATEMENT EXECUTE FUNCTION file_deleted()",
    ):
        q(ddl, "CREATE TRIGGER")

    events = "SELECT event,id,rows_seen,outer_seen FROM filing_events ORDER BY seq"
    pending = "SELECT id,note FROM pending_orders ORDER BY id"
    audit = "SELECT id,note FROM filed_orders ORDER BY id"
    copied = "SELECT id,note FROM stored_history ORDER BY id"
    cells = [(1,None),(2,"NULL"),(3,""),(4,"xπ"*4096)]
    columns = [("id",23),("note",25)]
    delete = "DELETE FROM pending_orders WHERE id<5 RETURNING id,note"
    for_target = [("outer start",None,4,None),("inner before",None,None,None),
                  ("inner row",1,4,None),("inner row",3,4,None),
                  ("inner after",None,4,2),("outer end",None,4,None)]
    for_empty = [("outer start",None,0,None),("inner before",None,None,None),
                 ("inner after",None,0,2),("outer end",None,0,None)]

    q("BEGIN", "BEGIN", ready=b"T")
    q(delete, "DELETE 4", cells, fields=columns, fmt=1, unordered=True, ready=b"T")
    q(events, "SELECT 6", for_target, ready=b"T")
    q(audit, "SELECT 4", cells, fields=columns, fmt=1, ready=b"T")
    q(copied, "SELECT 4", cells, fields=columns, fmt=1, ready=b"T")
    q(delete, "DELETE 0", fields=columns, fmt=1, ready=b"T")
    q(events, "SELECT 10", for_target+for_empty, ready=b"T")
    q("SELECT id FROM newly_filed", "SELECT 1", [(99,)], ready=b"T")
    q("ROLLBACK", "ROLLBACK")
    q(pending, "SELECT 4", cells)
    for sql in (events,audit,copied):
        q(sql, "SELECT 0")

    q(f"CREATE FUNCTION no_filing() RETURNS {typ} LANGUAGE plpgsql AS $$ DECLARE c integer; "
      f"BEGIN SELECT count(*) INTO c FROM newly_filed; c := 1/(c-c); RETURN {ret}; END $$", "CREATE FUNCTION")
    q("CREATE TRIGGER zz_fail AFTER INSERT ON filed_orders REFERENCING NEW TABLE AS newly_filed "
      "FOR EACH STATEMENT EXECUTE FUNCTION no_filing()", "CREATE TRIGGER")
    q("BEGIN", "BEGIN", ready=b"T")
    q("SAVEPOINT s_before", "SAVEPOINT", ready=b"T")
    q(delete, state="22012", ready=b"E", allow_prefix=True)
    q("ROLLBACK TO s_before", "ROLLBACK", ready=b"T")
    q(pending, "SELECT 4", cells, ready=b"T")
    for sql in (events,audit,copied):
        q(sql, "SELECT 0", ready=b"T")
    q("COMMIT", "COMMIT")
    q("DROP TRIGGER zz_fail ON filed_orders", "DROP TRIGGER")
    q(delete, "DELETE 4", cells, fields=columns, fmt=1, unordered=True)
    if restart:
        wire = restart()
    q(pending, "SELECT 0")
    q(audit, "SELECT 4", cells, fields=columns, fmt=1)
    q(copied, "SELECT 4", cells, fields=columns, fmt=1)
    q(events, "SELECT 6", for_target)


if __name__ == "__main__":
    assert sys.argv[1:] in ([], ["--reference18"])
    reference = "--reference18" in sys.argv
    client = runner.load_protocol_client()
    check = Checks(client)
    with ExitStack() as scope:
        restart = None
        if reference:
            host, port, user, db, password = runner._reference_connection_settings()
            sock = scope.enter_context(closing(socket.create_connection((host,port),timeout=runner.wire_timeout())))
            client.startup_reference(sock,user,db,password)
            runner.verify_reference_version(client,sock)
        else:
            service = runner.start_ours(client)
            scope.callback(runner.stop_ours,service)
            sock = service["sock"]

            def restart():
                runner.restart_ours_after_crash(service,client)
                return Wire(client,service["sock"])

        exercise(Wire(client,sock),check,reference,restart)
    print(check.cases, "nested INSERT transition checks passed")
