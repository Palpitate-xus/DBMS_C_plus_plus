#!/usr/bin/env python3
"""Read typed OLD/NEW TABLE from a statement affecting inherited tables."""
from contextlib import ExitStack, closing
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


def exercise(wire, check, reference, restart=None, update_case="join", new_first=False):
    def q(sql, tag=None, rows=(), **kwargs):
        check.query(wire, sql, tag, rows, **kwargs)

    for sql, tag in (
        ("CREATE TABLE shipment_roots(id int PRIMARY KEY, qty int, note text)", "CREATE TABLE"),
        ("CREATE TABLE shipment_child(note text, extra int, id int PRIMARY KEY, qty int)", "CREATE TABLE"),
        ("ALTER TABLE shipment_child INHERIT shipment_roots", "ALTER TABLE"),
        ("INSERT INTO shipment_roots VALUES(1,10,NULL),(2,20,'NULL')", "INSERT 0 2"),
        ("INSERT INTO shipment_child VALUES('',90,3,30),('π',91,4,40)", "INSERT 0 2"),
        ("CREATE TABLE transition_updated(id int, orig int, changed int, note text)", "CREATE TABLE"),
        ("CREATE TABLE transition_deleted(id int, qty int, note text)", "CREATE TABLE"),
        ("CREATE TABLE transition_totals(n int)", "CREATE TABLE"),
    ):
        q(sql, tag)
    typ, ret = ("trigger", "NULL") if reference else ("integer", "0")
    update_body = (
        "INSERT INTO transition_updated SELECT n.id,o.qty,n.qty,n.note FROM before_set o JOIN after_set n ON o.id=n.id"
        if update_case == "join" else
        "INSERT INTO transition_updated SELECT id,qty-1,qty,note FROM after_set"
    )
    q(f"CREATE FUNCTION collect_update() RETURNS {typ} LANGUAGE plpgsql AS $$ BEGIN "
      f"{update_body}; RETURN {ret}; END $$", "CREATE FUNCTION")
    q(f"CREATE FUNCTION collect_delete() RETURNS {typ} LANGUAGE plpgsql AS $$ DECLARE c integer; BEGIN "
      "SELECT count(*) INTO c FROM taken; INSERT INTO transition_totals VALUES(c); "
      f"INSERT INTO transition_deleted SELECT id,qty,note FROM taken; RETURN {ret}; END $$", "CREATE FUNCTION")
    transition_order = ("NEW TABLE AS after_set OLD TABLE AS before_set" if new_first else
                        "OLD TABLE AS before_set NEW TABLE AS after_set")
    q("CREATE TRIGGER collect_update AFTER UPDATE ON shipment_roots REFERENCING " +
      transition_order + " FOR EACH STATEMENT EXECUTE FUNCTION collect_update()",
      "CREATE TRIGGER")
    q("CREATE TRIGGER collect_delete AFTER DELETE ON shipment_roots REFERENCING "
      "OLD TABLE AS taken FOR EACH STATEMENT EXECUTE FUNCTION collect_delete()", "CREATE TRIGGER")
    whole = "SELECT id,qty,note FROM shipment_roots ORDER BY id"
    full = [(1,10,None),(2,20,"NULL"),(3,30,""),(4,40,"π")]
    cols = [("id",23),("qty",23),("note",25)]
    upd = "SELECT id,orig,changed,note FROM transition_updated ORDER BY id"
    deleted = "SELECT id,qty,note FROM transition_deleted ORDER BY id"
    totals = "SELECT n FROM transition_totals ORDER BY n"
    q("BEGIN", "BEGIN", ready=b"T")
    if update_case != "skip":
        q("UPDATE shipment_roots SET qty=qty+1 WHERE id IN (1,3) RETURNING id,qty,note",
          "UPDATE 2", [(1,11,None),(3,31,"")], fields=cols, fmt=1, unordered=True, ready=b"T")
        q(upd, "SELECT 2", [(1,10,11,None),(3,30,31,"")], ready=b"T")
    q("DELETE FROM shipment_roots WHERE id<0", "DELETE 0", ready=b"T")
    q(totals, "SELECT 1", [(0,)], ready=b"T")
    q("DELETE FROM shipment_roots WHERE id IN (2,4)", "DELETE 2", ready=b"T")
    q(deleted, "SELECT 2", [(2,20,"NULL"),(4,40,"π")], ready=b"T")
    q(totals, "SELECT 2", [(0,),(2,)], ready=b"T")
    q("ROLLBACK", "ROLLBACK")
    q(whole, "SELECT 4", full)
    q(upd, "SELECT 0")
    q(deleted, "SELECT 0")
    q(totals, "SELECT 0")
    q("DELETE FROM shipment_roots RETURNING id,qty,note", "DELETE 4", full,
      fields=cols, fmt=1, unordered=True)
    if restart:
        wire = restart()
    q(whole, "SELECT 0")
    q(deleted, "SELECT 4", full, fields=cols, fmt=1)
    q(totals, "SELECT 1", [(4,)])


def main(argv):
    args = set(argv)
    assert args <= {"--reference18", "--skip-update", "--single-update-source", "--new-first"}
    reference = "--reference18" in args
    client = runner.load_protocol_client()
    check = Checks(client)
    with ExitStack() as scope:
        restart = None
        if reference:
            host, port, user, db, pw = runner._reference_connection_settings()
            conn = scope.enter_context(closing(socket.create_connection((host, port), timeout=runner.wire_timeout())))
            client.startup_reference(conn, user, db, pw)
            runner.verify_reference_version(client, conn)
        else:
            service = runner.start_ours(client)
            scope.callback(runner.stop_ours, service)
            conn = service["sock"]

            def restart():
                runner.restart_ours_after_crash(service, client)
                return Wire(client, service["sock"])

        exercise(Wire(client, conn), check, reference, restart,
                 "skip" if "--skip-update" in args else
                 "single" if "--single-update-source" in args else "join", "--new-first" in args)
    print("inherited trigger transition relations", check.cases, "checks passed")


if __name__ == "__main__":
    if sys.argv[1:]:
        main(sys.argv[1:])
    else:
        main([])
        main(['--new-first'])
