#!/usr/bin/env python3
"""Trigger transition relations contain stored fields, not virtual results."""
from contextlib import ExitStack, closing
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


def exercise(wire, check, reference, inherited):
    def q(sql, tag=None, rows=(), **kwargs):
        check.query(wire, sql, tag, rows, **kwargs)

    q("CREATE TABLE orders_generated(id int PRIMARY KEY, qty int, "
      "v int GENERATED ALWAYS AS(qty*2) VIRTUAL, s int GENERATED ALWAYS AS(qty*3) STORED)", "CREATE TABLE")
    if inherited:
        q("CREATE TABLE more_generated (branch int) INHERITS (orders_generated)", "CREATE TABLE")
    q("CREATE TABLE captured_generated(event text,id int,v int,s int)", "CREATE TABLE")
    typ, value = ("trigger", "NULL") if reference else ("integer", "0")
    q(f"CREATE FUNCTION save_inserted() RETURNS {typ} LANGUAGE plpgsql AS $$ BEGIN "
      "INSERT INTO captured_generated SELECT 'insert',id,v,s FROM new_orders; "
      f"RETURN {value}; END $$", "CREATE FUNCTION")
    q(f"CREATE FUNCTION save_updated() RETURNS {typ} LANGUAGE plpgsql AS $$ BEGIN "
      "INSERT INTO captured_generated SELECT 'update new',id,v,s FROM new_orders; "
      "INSERT INTO captured_generated SELECT 'update old',id,v,s FROM old_orders; "
      f"RETURN {value}; END $$", "CREATE FUNCTION")
    q(f"CREATE FUNCTION save_deleted() RETURNS {typ} LANGUAGE plpgsql AS $$ BEGIN "
      "INSERT INTO captured_generated SELECT 'delete',id,v,s FROM old_orders; "
      f"RETURN {value}; END $$", "CREATE FUNCTION")
    for sql in (
        "CREATE TRIGGER save_inserted AFTER INSERT ON orders_generated REFERENCING NEW TABLE AS new_orders "
        "FOR EACH STATEMENT EXECUTE FUNCTION save_inserted()",
        "CREATE TRIGGER save_updated AFTER UPDATE ON orders_generated REFERENCING NEW TABLE AS new_orders "
        "OLD TABLE AS old_orders FOR EACH STATEMENT EXECUTE FUNCTION save_updated()",
        "CREATE TRIGGER save_deleted AFTER DELETE ON orders_generated REFERENCING OLD TABLE AS old_orders "
        "FOR EACH STATEMENT EXECUTE FUNCTION save_deleted()",
    ):
        q(sql, "CREATE TRIGGER")

    q("BEGIN", "BEGIN", ready=b"T")
    q("INSERT INTO orders_generated(id,qty) VALUES (1,2),(2,NULL)", "INSERT 0 2", ready=b"T")
    if inherited:
        q("INSERT INTO more_generated(id,qty,branch) VALUES (3,4,8)", "INSERT 0 1", ready=b"T")
    n = 3 if inherited else 2
    originals = [(1,4,6),(2,None,None)] + ([(3,8,12)] if inherited else [])
    changed = [(1,6,9),(2,2,3)] + ([(3,10,15)] if inherited else [])
    rows = "SELECT id,v,s FROM orders_generated ORDER BY id"
    audit = "SELECT event,id,v,s FROM captured_generated ORDER BY event,id"
    fields = [("id",23),("v",23),("s",23)]
    afields = [("event",25),*fields]
    q(rows, f"SELECT {n}", originals, fields=fields, fmt=1, ready=b"T")
    q("UPDATE orders_generated SET qty=coalesce(qty,0)+1 RETURNING id,v,s", f"UPDATE {n}", changed,
      fields=fields, fmt=1, unordered=True, ready=b"T")
    q(rows, f"SELECT {n}", changed, fields=fields, fmt=1, ready=b"T")
    q("DELETE FROM orders_generated RETURNING id,v,s", f"DELETE {n}", changed, fields=fields, fmt=1,
      unordered=True, ready=b"T")
    expected=[]
    for event, data in (("delete",changed),("insert",originals[:2]),("update new",changed),("update old",originals)):
        expected.extend((event,id_,None,s) for id_,_,s in data)
    q(audit,f"SELECT {len(expected)}",expected,fields=afields,fmt=1,ready=b"T")
    q("ROLLBACK","ROLLBACK")
    q(rows,"SELECT 0")
    q(audit,"SELECT 0")


def main(args):
    assert set(args) <= {"--reference18","--inherited"}
    reference, inherited = "--reference18" in args, "--inherited" in args
    client = runner.load_protocol_client()
    check = Checks(client)
    with ExitStack() as scope:
        if reference:
            host, port, user, db, pw = runner._reference_connection_settings()
            sock=scope.enter_context(closing(socket.create_connection((host,port),timeout=runner.wire_timeout())))
            client.startup_reference(sock,user,db,pw)
            runner.verify_reference_version(client,sock)
        else:
            service=runner.start_ours(client)
            scope.callback(runner.stop_ours,service)
            sock=service["sock"]
        exercise(Wire(client,sock),check,reference,inherited)
    print(check.cases,"transition generated-column checks passed","inherited" if inherited else "direct")


if __name__ == "__main__":
    if sys.argv[1:]:
        main(sys.argv[1:])
    else:
        main([])
        main(["--inherited"])
