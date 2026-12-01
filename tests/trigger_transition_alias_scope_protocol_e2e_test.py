#!/usr/bin/env python3
"""Check the transition alias shadows a real table only inside the firing."""
from contextlib import ExitStack, closing
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


def exercise(check, wire, reference):
    def q(sql, tag=None, rows=(), **kwargs):
        check.query(wire, sql, tag, rows, **kwargs)

    q("CREATE TABLE alias_source(id int PRIMARY KEY, note text)", "CREATE TABLE")
    q("INSERT INTO alias_source VALUES(1,NULL),(2,'NULL'),(3,'')", "INSERT 0 3")
    q("CREATE TABLE visible_old(id int PRIMARY KEY, note text)", "CREATE TABLE")
    q("INSERT INTO visible_old VALUES(99,'permanent')", "INSERT 0 1")
    q("CREATE TABLE alias_audit(transition_rows int, null_rows int, qualified_rows int, nested_rows int)", "CREATE TABLE")
    q("CREATE TABLE copied_old(id int PRIMARY KEY, note text)", "CREATE TABLE")
    q("CREATE FUNCTION nested_visible_old() RETURNS integer LANGUAGE plpgsql AS $$ "
      "DECLARE got integer; BEGIN SELECT count(*) INTO got FROM visible_old; RETURN got; END $$",
      "CREATE FUNCTION")
    rettype, result = ("trigger", "NULL") if reference else ("integer", "0")
    q(f"CREATE FUNCTION report_alias_old() RETURNS {rettype} LANGUAGE plpgsql AS $$ "
      "DECLARE n integer; nn integer; np integer; nd integer; BEGIN "
      "SELECT count(*) INTO n FROM visible_old; "
      "SELECT count(*) INTO nn FROM visible_old WHERE note IS NULL; "
      "SELECT count(*) INTO np FROM public.visible_old; "
      "nd := nested_visible_old(); "
      "INSERT INTO copied_old SELECT id,note FROM visible_old; "
      f"INSERT INTO alias_audit VALUES(n,nn,np,nd); RETURN {result}; END $$", "CREATE FUNCTION")
    q("CREATE TRIGGER report_alias_old AFTER DELETE ON alias_source "
      "REFERENCING OLD TABLE AS visible_old FOR EACH STATEMENT EXECUTE FUNCTION report_alias_old()", "CREATE TRIGGER")
    q("DELETE FROM alias_source WHERE id<4", "DELETE 3")
    q("SELECT transition_rows,null_rows,qualified_rows,nested_rows FROM alias_audit",
      "SELECT 1", [(3,1,1,1)])
    q("DELETE FROM alias_source WHERE id<4", "DELETE 0")
    q("SELECT transition_rows,null_rows,qualified_rows,nested_rows FROM alias_audit ORDER BY transition_rows",
      "SELECT 2", [(0,0,1,1), (3,1,1,1)])
    q("SELECT id,note FROM visible_old", "SELECT 1", [(99,"permanent")])
    q("SELECT id,note FROM copied_old ORDER BY id", "SELECT 3", [(1,None), (2,"NULL"), (3,"")],
      fields=[("id",23),("note",25)], fmt=1)

    # A real, otherwise writable table has the same name. Reject the
    # unqualified transition target without rewriting it to that table.
    q("INSERT INTO alias_source VALUES(4,'keep')", "INSERT 0 1")
    q(f"CREATE FUNCTION reject_alias_write() RETURNS {rettype} LANGUAGE plpgsql AS $$ "
      f"BEGIN DELETE FROM visible_old; RETURN {result}; END $$", "CREATE FUNCTION")
    q("CREATE TRIGGER z_forbid_write AFTER DELETE ON alias_source REFERENCING OLD TABLE "
      "AS visible_old FOR EACH STATEMENT EXECUTE FUNCTION reject_alias_write()", "CREATE TRIGGER")
    q("BEGIN", "BEGIN", ready=b"T")
    q("SAVEPOINT before_delete", "SAVEPOINT", ready=b"T")
    q("DELETE FROM alias_source WHERE id=4", state="0A000", ready=b"E")
    q("ROLLBACK TO before_delete", "ROLLBACK", ready=b"T")
    q("SELECT id,note FROM alias_source", "SELECT 1", [(4,"keep")], ready=b"T")
    q("SELECT id,note FROM visible_old", "SELECT 1", [(99,"permanent")], ready=b"T")
    q("SELECT id,note FROM copied_old ORDER BY id", "SELECT 3",
      [(1,None), (2,"NULL"), (3,"")], ready=b"T")
    q("SELECT count(*) FROM alias_audit", "SELECT 1", [(2,)], ready=b"T")
    q("COMMIT", "COMMIT")


if __name__ == "__main__":
    assert sys.argv[1:] in ([], ["--reference18"])
    reference = bool(sys.argv[1:])
    client = runner.load_protocol_client()
    check = Checks(client)
    with ExitStack() as scope:
        if reference:
            host, port, user, database, password = runner._reference_connection_settings()
            sock = scope.enter_context(closing(socket.create_connection((host,port), timeout=runner.wire_timeout())))
            client.startup_reference(sock,user,database,password)
            runner.verify_reference_version(client,sock)
        else:
            server = runner.start_ours(client)
            scope.callback(runner.stop_ours,server)
            sock = server["sock"]
        exercise(check, Wire(client,sock), reference)
    print(check.cases, "transition alias scope checks passed")
