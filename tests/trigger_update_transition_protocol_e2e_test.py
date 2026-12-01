#!/usr/bin/env python3
"""Standalone UPDATE statement timing, exact old/new rows, and recovery."""
from contextlib import ExitStack, closing
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


def exercise(wire, check, reference, only, restart):
    def q(sql, tag=None, rows=(), **kwargs):
        check.query(wire, sql, tag, rows, **kwargs)

    q("CREATE TABLE update_orders(id int PRIMARY KEY, qty int, note text, "
      "total int GENERATED ALWAYS AS (qty*3) STORED)", "CREATE TABLE")
    if only:
        q("CREATE TABLE update_child (branch int) INHERITS (update_orders)", "CREATE TABLE")
        q("INSERT INTO update_child (id,qty,note,branch) VALUES (8,6,'child',10)", "INSERT 0 1")
    q("CREATE TABLE before_write(id int)", "CREATE TABLE")
    q("INSERT INTO before_write VALUES (99)", "INSERT 0 1")
    q("CREATE TABLE after_write(id int)", "CREATE TABLE")
    q("INSERT INTO after_write VALUES (100)", "INSERT 0 1")
    q("CREATE TABLE update_audit(seq bigserial,event text,id int,n int)", "CREATE TABLE")
    q("CREATE TABLE update_history(id int,a int,b int,old_note text,new_note text,old_total int,new_total int)", "CREATE TABLE")
    q("INSERT INTO update_orders(id,qty,note) VALUES (1,2,NULL),(2,3,'NULL'),(3,4,''),(4,5,repeat('qπ',4096))",
      "INSERT 0 4")
    typ, ret = ("trigger", "NULL") if reference else ("integer", "0")
    for name, body in (
        ("log_first", "INSERT INTO update_audit(event,id,n) VALUES('first',NULL,NULL)"),
        ("log_second", "INSERT INTO update_audit(event,id,n) VALUES('second',NULL,NULL)"),
        ("log_row", "SELECT count(*) INTO c FROM after_write; "
         "INSERT INTO update_audit(event,id,n) VALUES('row',OLD.id,c)"),
        ("log_table", "SELECT count(*) INTO c FROM before_write; "
         "INSERT INTO update_audit(event,id,n) VALUES('after',NULL,c); "
         "INSERT INTO update_history SELECT o.id,o.qty,n.qty,o.note,n.note,o.total,n.total "
         "FROM before_write o JOIN after_write n ON o.id=n.id"),
    ):
        q(f"CREATE FUNCTION {name}() RETURNS {typ} LANGUAGE plpgsql AS $$ DECLARE c integer; "
          f"BEGIN {body}; RETURN {ret}; END $$", "CREATE FUNCTION")
    for ddl in (
        "CREATE TRIGGER b_begin BEFORE UPDATE ON update_orders FOR EACH STATEMENT EXECUTE FUNCTION log_second()",
        "CREATE TRIGGER a_begin BEFORE UPDATE ON update_orders FOR EACH STATEMENT EXECUTE FUNCTION log_first()",
        "CREATE TRIGGER a_after AFTER UPDATE ON update_orders REFERENCING OLD TABLE AS before_write "
        "NEW TABLE AS after_write FOR EACH STATEMENT EXECUTE FUNCTION log_table()",
        "CREATE TRIGGER z_rows AFTER UPDATE ON update_orders REFERENCING NEW TABLE AS after_write FOR EACH ROW "
        "WHEN (OLD.note IS NULL OR OLD.note='') EXECUTE FUNCTION log_row()",
    ):
        q(ddl, "CREATE TRIGGER")
    table = "ONLY update_orders" if only else "update_orders"
    audit = "SELECT event,id,n FROM update_audit ORDER BY seq"
    history = "SELECT id,a,b,old_note,new_note,old_total,new_total FROM update_history ORDER BY id"
    rows = "SELECT id,qty,note,total FROM ONLY update_orders ORDER BY id"
    old_notes = [None, "NULL", "", "qπ"*4096]
    old_rows = [(i+1, i+2, note, 3*(i+2)) for i,note in enumerate(old_notes)]
    new_rows = [(i+1, i+3, (note or "")+"!", 3*(i+3)) for i,note in enumerate(old_notes)]
    snapshots = [(o[0],o[1],n[1],o[2],n[2],o[3],n[3]) for o,n in zip(old_rows,new_rows)]
    fields = [("id",23),("qty",23),("note",25),("total",23)]
    hist_fields = [("id",23),("a",23),("b",23),("old_note",25),("new_note",25),("old_total",23),("new_total",23)]
    empty_events = [("first",None,None),("second",None,None),("after",None,0)]
    full_events = [("first",None,None),("second",None,None),("row",1,4),("row",3,4),("after",None,4)]
    mutate = f"UPDATE {table} SET qty=qty+1,note=coalesce(note,'')||'!' RETURNING id,qty,note,total"

    q("BEGIN", "BEGIN", ready=b"T")
    q(f"UPDATE {table} SET qty=-1 WHERE id=98 RETURNING id,qty,note,total", "UPDATE 0",
      fields=fields, fmt=1, ready=b"T")
    q(audit, "SELECT 3", empty_events, ready=b"T")
    q(history, "SELECT 0", ready=b"T")
    q(mutate, "UPDATE 4", new_rows, fields=fields, fmt=1, unordered=True, ready=b"T")
    q(audit, "SELECT 8", empty_events+full_events, ready=b"T")
    q(history, "SELECT 4", snapshots, fields=hist_fields, fmt=1, ready=b"T")
    q("SELECT id FROM before_write", "SELECT 1", [(99,)], ready=b"T")
    q("SELECT id FROM after_write", "SELECT 1", [(100,)], ready=b"T")
    q("ROLLBACK", "ROLLBACK")
    q(rows, "SELECT 4", old_rows)
    q(audit, "SELECT 0")
    q(history, "SELECT 0")

    q(f"CREATE FUNCTION fail_update() RETURNS {typ} LANGUAGE plpgsql AS $$ DECLARE c integer; "
      "BEGIN SELECT count(*) INTO c FROM after_write; c := 1/(c-c); "
      f"RETURN {ret}; END $$", "CREATE FUNCTION")
    q("CREATE TRIGGER zz_fail AFTER UPDATE ON update_orders REFERENCING NEW TABLE AS after_write "
      "FOR EACH STATEMENT EXECUTE FUNCTION fail_update()", "CREATE TRIGGER")
    q("BEGIN", "BEGIN", ready=b"T")
    q("SAVEPOINT before_bad_update", "SAVEPOINT", ready=b"T")
    q(mutate, state="22012", ready=b"E", allow_prefix=True)
    q("ROLLBACK TO before_bad_update", "ROLLBACK", ready=b"T")
    q(rows, "SELECT 4", old_rows, ready=b"T")
    q(audit, "SELECT 0", ready=b"T")
    q(history, "SELECT 0", ready=b"T")
    q("COMMIT", "COMMIT")
    q("DROP TRIGGER zz_fail ON update_orders", "DROP TRIGGER")
    q(mutate, "UPDATE 4", new_rows, fields=fields, fmt=1, unordered=True)
    if restart:
        wire = restart()
    q(rows, "SELECT 4", new_rows, fields=fields, fmt=1)
    q(audit, "SELECT 5", full_events)
    q(history, "SELECT 4", snapshots, fields=hist_fields, fmt=1)
    if only:
        q("SELECT id,qty,note,branch FROM ONLY update_child", "SELECT 1", [(8,6,"child",10)])


def main(args):
    assert set(args) <= {"--reference18", "--only"}
    reference, only = "--reference18" in args, "--only" in args
    client = runner.load_protocol_client()
    check = Checks(client)
    with ExitStack() as scope:
        restart = None
        if reference:
            host, port, user, db, password = runner._reference_connection_settings()
            sock = scope.enter_context(closing(socket.create_connection((host, port), timeout=runner.wire_timeout())))
            client.startup_reference(sock, user, db, password)
            runner.verify_reference_version(client, sock)
        else:
            service = runner.start_ours(client)
            scope.callback(runner.stop_ours, service)
            sock = service["sock"]

            def restart():
                runner.restart_ours_after_crash(service, client)
                return Wire(client, service["sock"])

        exercise(Wire(client, sock), check, reference, only, restart)
    print("UPDATE transition", "ONLY" if only else "ordinary", check.cases, "checks passed")


if __name__ == "__main__":
    if sys.argv[1:]:
        main(sys.argv[1:])
    else:
        main([])
        main(["--only"])
